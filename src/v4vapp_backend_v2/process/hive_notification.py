from decimal import Decimal
from typing import Any
from uuid import uuid4

from nectar.amount import Amount

from v4vapp_backend_v2.accounting.account_balances import keepsats_balance
from v4vapp_backend_v2.actions.tracked_models import ReplyType
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import convert_decimals_for_mongodb
from v4vapp_backend_v2.hive.hive_extras import (
    CustomJsonSendError,
    HiveTransferError,
    get_hive_amount_from_trx_reply,
    get_verified_hive_client,
    get_verified_hive_client_for_accounts,
    pending_transfer_unique_key,
    send_custom_json,
    send_transfer,
)
from v4vapp_backend_v2.hive_models.account_name_type import AccName
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.magi_json_data import VSCCall
from v4vapp_backend_v2.hive_models.op_transfer import TransferBase
from v4vapp_backend_v2.hive_models.pending_transaction_class import (
    PendingCustomJson,
    PendingTransaction,
)
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.magi.magi_balances import get_magi_btc_balance_by_account
from v4vapp_backend_v2.models.tracked_forward_models import TrackedForwardEvent
from v4vapp_backend_v2.process.lock_str_class import CustIDType, LockStr

MEMO_FOOTER = " | Thank you for using v4v.app"


async def check_for_outstanding_hive_balance(cust_id: CustIDType, amount: Amount) -> Amount:
    """
    Asynchronously checks for outstanding HIVE or HBD balance for a given customer.

    This function retrieves the customer's account balance and calculates the net amount
    by subtracting the relevant balance (HIVE or HBD) from the provided amount. If the net
    amount is negative, it returns a minimum amount of 0.001 for the respective symbol.
    Otherwise, it returns the net amount formatted to 3 decimal places. If the symbol
    is neither HIVE nor HBD, it returns the original amount unchanged.

    Parameters:
        cust_id (CustIDType): The customer ID to check the balance for.
        amount (Amount): The amount we are sending to be reduced if the account is in deficit.

    Returns:
        Amount: The outstanding amount after adjustment, or the original amount if symbol is invalid.
    """
    _, account_balance = await keepsats_balance(cust_id)
    # looking for a positive hive or hbd balance.

    # Override checks for sending to the app's own account, we want to allow sending the full amount back to the app even if it looks like they have a negative balance, because this is likely just them paying back a previous transfer.
    if cust_id == "v4vapp.sus":
        return amount
    to_send = amount
    if amount.symbol == "HIVE":
        net = account_balance.hive_amount - amount
        if net < Amount("0.000 HIVE"):
            to_send = amount + net

    elif amount.symbol == "HBD":
        net = account_balance.hbd_amount - amount
        if net < Amount("0.000 HBD"):
            to_send = amount + net

    to_send = max(to_send, Amount(f"0.001 {amount.symbol}"))

    return to_send


async def leftover_transfer_already_queued(
    from_account: str,
    to_account: str,
    amount: Amount,
    memo: str,
    is_private: bool = False,
) -> bool:
    """True when send_transfer already stored this exact transfer for resend."""
    stored_memo = f"#{memo}" if is_private else memo
    key = pending_transfer_unique_key(from_account, to_account, amount, stored_memo)
    try:
        return await PendingTransaction.find(unique_key=key) is not None
    except Exception:
        logger.exception(
            f"Could not check the pending Hive transfer {from_account} -> {to_account}",
            extra={"notification": False},
        )
        return False


async def record_leftover_transfer_pending(
    tracked_op: Any, error: BaseException | None = None
) -> None:
    """Mark a booked recovery whose leftover Hive transfer is waiting to be resent.

    A later follow-on sees this reply and does not send the deposit again.
    The pending resend loop delivers the one leftover transfer.
    """
    reply_id = f"{getattr(tracked_op, 'group_id', '') or 'receipt'}_leftover_pending"
    message = (
        "Keepsats recovery is booked; the leftover Hive or HBD transfer "
        "is queued and will be resent"
    )
    try:
        tracked_op.add_reply(
            reply_id=reply_id,
            reply_type=ReplyType.HIVE_ERROR,
            reply_error=str(error) if error else message,
            reply_message=message,
        )
        await tracked_op.save()
    except ValueError:
        logger.info(
            f"Leftover-pending reply already recorded § {getattr(tracked_op, 'short_id', '')}",
            extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
        )
    except Exception:
        logger.exception(
            f"Could not record that the leftover Hive transfer is queued "
            f"§ {getattr(tracked_op, 'short_id', '')}",
            extra={"notification": True, **getattr(tracked_op, "log_extra", {})},
        )


def _refund_returns_the_receipt(details: HiveReturnDetails) -> bool:
    """True when this refund is sending the Hive or HBD deposit back.

    A failed-payment reply that carries no receipt amount stays at 0.001 and
    must not be treated as the deposit. Recovering against the deposit in that
    case would replace the dust reply with the leftover of the whole receipt.
    """
    refund = details.amount
    deposit = getattr(details.tracked_op, "amount", None)
    if refund is None or deposit is None:
        return False
    if not isinstance(details.tracked_op, TransferBase):
        return False
    refund_symbol = str(getattr(refund, "symbol", "") or "").upper()
    deposit_symbol = str(getattr(deposit, "symbol", "") or "").upper()
    if refund_symbol not in {"HIVE", "HBD"} or refund_symbol != deposit_symbol:
        return False
    try:
        refund_decimal = Decimal(str(refund.amount_decimal))
        deposit_decimal = Decimal(str(deposit.amount_decimal))
    except Exception:
        return False
    return refund_decimal == deposit_decimal


async def reply_with_hive(details: HiveReturnDetails, nobroadcast: bool = False) -> dict[str, str]:
    """
    Processes a Hive return or notification based on the provided details.

    Depending on the action specified in `details`, this function either sends a Hive transfer or a custom JSON notification.
    It verifies the recipient's Hive account, constructs the memo, executes the transfer or notification, updates conversion
    information, and attaches a reply to the original tracked operation.

    Args:
        details (HiveReturnDetails): The details of the Hive return or notification, including recipient, amount, reason, and tracked operation.
        nobroadcast (bool, optional): If True, the transaction will not be broadcast to the Hive network. Defaults to False.

    Returns:
        dict[str, str]: The transaction result dictionary, containing information such as transaction ID and operation details.

    Side Effect:
        Adds a reply to the original transaction

    Raises:
        HiveTransferError: If the recipient customer ID is not a valid Hive account.
    """
    logger.debug(
        f"Replying with Hive details: {details.original_memo}", extra={"notification": False}
    )
    # decide whether we are allowed to send a Hive transfer at all

    if isinstance(details.tracked_op, TrackedForwardEvent):
        return {}

    if not LockStr(details.pay_to_cust_id).is_hive:
        logger.warning(
            f"Tracked operation customer ID {details.pay_to_cust_id} is not a valid Hive account.",
            extra={"notification": False, **details.tracked_op.log_extra},
        )
        send_hive = False
    else:
        send_hive = True

    # callers may explicitly request that we always use a custom_json instead of
    # a direct Hive transfer (useful for very small amounts where the transfer
    # fee would eat the value or when we simply want a notification).
    if details.force_custom_json:
        logger.debug(
            "force_custom_json flag set, will send custom_json instead of Hive transfer",
            extra={"notification": False, **details.tracked_op.log_extra},
        )
        send_hive = False

    # raise HiveNotHiveAccount(
    #     f"Tracked operation customer ID {details.pay_to_cust_id} is not a valid Hive account."
    # )

    logger.debug(
        f"Processing return/change for: {details.tracked_op.group_id}",
        extra={"notification": False, **details.tracked_op.log_extra},
    )
    # This is where we will deal with the inbound memo for # clean need to do this.

    amount = Amount("0.001 HIVE")

    # A returned Hive or HBD receipt clears a negative keepsats balance before
    # the leftover goes back. Skip this when the reply is a custom_json: that
    # path does not send change_amount, so the leftover Hive would stay here.
    # Imported here: process_payment imports this module.
    if (
        details.action == ReturnAction.REFUND
        and send_hive
        and not details.force_custom_json
        and _refund_returns_the_receipt(details)
    ):
        try:
            from v4vapp_backend_v2.conversion.hive_to_keepsats import HiveConversionPaused
            from v4vapp_backend_v2.process.process_payment import (
                ReceiptRecoveryBooked,
                record_receipt_recovery_booked,
                recover_negative_keepsats_from_receipt,
            )

            cust_id = getattr(details.tracked_op, "cust_id", None) or details.pay_to_cust_id
            await recover_negative_keepsats_from_receipt(
                tracked_op=details.tracked_op,
                cust_id=cust_id or "",
                nobroadcast=nobroadcast,
            )
        except HiveConversionPaused:
            # The closed-gateway path already sent the one refund.
            return {}
        except ReceiptRecoveryBooked as exc:
            # Ledger rows exist. Sending the original deposit would pay it twice.
            await record_receipt_recovery_booked(details.tracked_op, exc)
            return {}
        if details.reason_str and getattr(details.tracked_op, "change_amount", None):
            # The conversion memo would otherwise replace the reason the Hive
            # is coming back. The keepsats custom_json already explains the sats.
            details.tracked_op.change_memo = details.reason_str

    if details.action in [ReturnAction.REFUND, ReturnAction.CHANGE]:
        if details.amount:
            amount = Amount(str(details.amount)) or Amount("0.001 HIVE")
        if details.tracked_op and getattr(details.tracked_op, "change_amount", None):
            change_amount = getattr(details.tracked_op, "change_amount", None)
            if change_amount and change_amount.beam:
                amount = change_amount.beam
            else:
                amount = Amount("0.001 HIVE")
        else:
            logger.debug(
                "No change amount found in tracked operation, using default amount.",
                extra={"notification": False, **details.tracked_op.log_extra},
            )

    if details.action == ReturnAction.CONVERSION:
        amount = Amount(str(details.amount))

    if getattr(details.tracked_op, "change_memo", None):
        memo = str(details.tracked_op.change_memo)
    else:
        memo = details.reason_str if details.reason_str else "No reason provided"

    memo += f" | § {details.tracked_op.short_id}"

    if not details.clean:
        memo += f"{MEMO_FOOTER}"

    hive_client, server_account_name = await get_verified_hive_client(nobroadcast=nobroadcast)

    # NORMALLY we send Hive transfers back but if this was initiated by a custom JSON, we send
    # a custom JSON back to the original sender.
    # TODO: #151 Important: this Hive transfer needs to be stored and reprocessed later if it fails for balance or network issues
    # We Override for conversions because those will be set off by custom_json
    return_amount_msat = 0
    trx: dict[str, Any] = {}
    reply_type = ReplyType.UNKNOWN
    error_message = ""

    # Only send a Hive transfer if we're allowed (send_hive True), the tracked
    # operation isn't already a custom_json, and we're not requesting a custom
    # json reply via the force flag.  conversions always go out as transfers even
    # though they may originate as custom_json.
    if send_hive and (
        details.tracked_op.op_type != "custom_json" or details.action == ReturnAction.CONVERSION
    ):
        reply_type = ReplyType.TRANSFER
        trx = {}
        # For CONVERSION actions the CONV_CUSTOMER ledger entry has already been
        # written with the exact amount owed. Applying the outstanding-balance
        # check can incorrectly truncate the payout if the VSC Liability HIVE
        # balance is stale (cache timing) or has accumulated a discrepancy from
        # prior truncated payouts.  Skip it for conversions.
        if details.action == ReturnAction.CONVERSION:
            adjusted_amount = amount
        else:
            adjusted_amount = await check_for_outstanding_hive_balance(
                cust_id=details.pay_to_cust_id, amount=amount
            )
        # send_transfer stores this row before it broadcasts, and the pending
        # resend loop retries it. A second send of a booked leftover would pay
        # the Hive again. TODO #151 still covers recording the reply when that
        # resend succeeds.
        leftover_booked = bool(getattr(details.tracked_op, "change_amount", None))
        if leftover_booked and await leftover_transfer_already_queued(
            from_account=server_account_name,
            to_account=details.pay_to_cust_id,
            amount=adjusted_amount,
            memo=memo,
        ):
            await record_leftover_transfer_pending(details.tracked_op)
            return {}
        try:
            trx = await send_transfer(
                hive_client=hive_client,
                from_account=server_account_name,
                to_account=details.pay_to_cust_id,  # Repay to the original sender
                amount=adjusted_amount,
                memo=memo,
            )
        except HiveTransferError as e:
            if leftover_booked and await leftover_transfer_already_queued(
                from_account=server_account_name,
                to_account=details.pay_to_cust_id,
                amount=adjusted_amount,
                memo=memo,
            ):
                logger.error(
                    f"Leftover Hive transfer queued for resend: {e}",
                    extra={"notification": True, **details.tracked_op.log_extra},
                )
                await record_leftover_transfer_pending(details.tracked_op, e)
                return {}
            error_message = f"Failed to send Hive transfer: {e}"
            logger.error(
                error_message,
                extra={"notification": True, **details.tracked_op.log_extra},
            )
        if not error_message:
            return_amount = get_hive_amount_from_trx_reply(trx)
            await TransferBase.update_quote()
            # pick a valid currency name (lowercase) based on the returned symbol
            sym = (return_amount.symbol or "").upper()
            if sym not in {"HIVE", "HBD"}:
                sym = "HIVE"
            # Currency enum uses lowercase values
            return_amount_symbol = Currency(sym.lower())
            details.tracked_op.change_conv = CryptoConversion(
                conv_from=return_amount_symbol,
                amount=return_amount,
                quote=TransferBase.last_quote,
            ).conversion
            return_amount_msat = int(details.tracked_op.change_conv.msats)

    # Custom JSONs are used for notifications and do not have a sats amount
    elif details.tracked_op.op_type == "custom_json" or not send_hive:
        reply_type = ReplyType.CUSTOM_JSON
        notification = KeepsatsTransfer(
            from_account=server_account_name,
            memo=memo,
            to_account=details.pay_to_cust_id,
            msats=details.msats,
            invoice_message=details.original_memo,
            parent_id=details.tracked_op.group_id,
            notification=True,
        )
        if details.msats and details.msats > 0:
            custom_json_id = InternalConfig().config.hive_config.custom_json_prefix + "_transfer"
        else:
            custom_json_id = (
                InternalConfig().config.hive_config.custom_json_prefix + "_notification"
            )
        try:
            trx = await send_custom_json(
                json_data=notification.model_dump(exclude_none=True, exclude_unset=True),
                send_account=server_account_name,
                active=True,
                id=custom_json_id,
                hive_client=hive_client,
            )
            return_amount_msat = 0  # Custom JSON does not have a return amount in msats
            logger.info(
                f"Notification {details.tracked_op.short_id} (forced: {details.force_custom_json}) {notification.log_str}",
                extra={"notification": False, **notification.log_extra},
            )
        except CustomJsonSendError as e:
            error_message = f"Failed to send Hive custom_json: {e}"
            logger.error(
                error_message,
                extra={"notification": True, **notification.log_extra},
            )

    if details.tracked_op and trx:
        reason = f"Reply for operation {details.tracked_op.group_id}: {trx.get('trx_id', '')}"
        details.tracked_op.add_reply(
            reply_id=trx.get("trx_id", ""),
            reply_type=reply_type,
            reply_msat=return_amount_msat,
            reply_error=None,
            reply_message=reason,
        )
        await details.tracked_op.save()

        logger.debug(
            "Updated tracked_op with reply",
            extra={"notification": False, **details.tracked_op.log_extra},
        )
        return trx
    elif details.tracked_op and error_message:
        details.tracked_op.add_reply(
            reply_id="",
            reply_type=ReplyType.HIVE_ERROR,
            reply_msat=0,
            reply_error=error_message,
            reply_message="Error sending Hive reply",
        )
        await details.tracked_op.save()
    return {}


# async def send_notification_custom_json(
#     tracked_op: TrackedAny,
#     notification: KeepsatsTransfer,
# ) -> dict[str, str]:
#     """
#     Sends a custom JSON notification for a Keepsats transfer using the Hive blockchain.

#     Args:
#         notification (KeepsatsTransfer): The Keepsats transfer notification data to be sent.

#     Returns:
#         dict[str, str]: The transaction result if successful, otherwise an empty dictionary.

#     Raises:
#         Exception: Logs and handles any exceptions that occur during the notification process.
#     """
#     try:
#         hive_client = await get_verified_hive_client_for_accounts([notification.from_account])
#         trx = await send_custom_json(
#             json_data=notification.model_dump(exclude_none=True, exclude_unset=True),
#             send_account=notification.from_account,
#             active=True,
#             id="v4vapp_dev_notification",
#             hive_client=hive_client,
#         )
#         logger.debug(
#             f"Sent custom_json notification for: {notification.log_str} {trx.get('trx_id', '')}",
#             extra={"notification": True, **notification.log_extra},
#         )
#         reason = f"Custom Json reply for operation {tracked_op.group_id}: {trx.get('trx_id', '')}"
#         tracked_op.add_reply(
#             reply_id=trx.get("trx_id", ""),
#             reply_type=ReplyType.CUSTOM_JSON,
#             reply_msat=0,
#             reply_error=None,
#             reply_message=reason,
#         )
#         await tracked_op.save()
#         reply = tracked_op.replies[-1] if tracked_op.replies else ""
#         logger.debug(
#             f"Updated tracked_op with reply: {reply}",
#             extra={"notification": False, **tracked_op.log_extra},
#         )
#         return trx
#     except Exception as e:
#         logger.error(
#             f"Error sending custom_json notification: {e}",
#             extra={"notification": False, **notification.log_extra},
#         )
#         return {}

# History
# Last active use was in commit 64f40893.
# In that commit, src/v4vapp_backend_v2/actions/custom_json_to_lnd.py imported and called send_notification_custom_json.
# By commit 441c0a91, the call had been removed/disabled and only a commented-out invocation remained:
# # trx = await send_notification_custom_json(...)


async def send_transfer_custom_json(
    transfer: KeepsatsTransfer,
    nobroadcast: bool = False,
) -> dict[str, str]:
    """
    Sends a custom JSON transfer on the Hive blockchain.
    The get_verified_hive_client function will handle the account verification and use Server keys if
    this is a customer to customer or customer to server transfer.

    Args:
        transfer (KeepsatsTransfer): The Keepsats transfer data to be sent as a custom JSON.
        nobroadcast (bool, optional): If True, the transaction will not be broadcasted. Defaults to False.

    Returns:
        dict[str, str]: The transaction result if successful, otherwise an empty dictionary.
    """
    try:
        hive_client = await get_verified_hive_client_for_accounts(
            [transfer.from_account, transfer.to_account],
            nobroadcast=nobroadcast,
        )
        # ALWAYS SEND FROM THE SERVER ACCOUNT, because other accounts won't have the correct keys.
        send_from = InternalConfig().server_id
        # TODO: #169 add pending for custom_json
        json_data = transfer.model_dump(exclude_none=True, exclude_unset=True)
        json_data_converted = convert_decimals_for_mongodb(json_data)
        id = InternalConfig().config.hive_config.custom_json_prefix + "_transfer"
        trx = await send_custom_json(
            json_data=json_data_converted,
            send_account=send_from,
            active=True,
            id=id,
            hive_client=hive_client,
            nobroadcast=nobroadcast,
        )
        logger.debug(
            f"Sent custom_json transfer: {transfer.log_str} {trx.get('trx_id', '')}",
            extra={"notification": False, **transfer.log_extra},
        )
        return trx
    # TODO: #151 Important: this Hive transfer needs to be stored and reprocessed later if it fails for balance or network issues
    except Exception as e:
        logger.exception(
            f"Error sending custom_json transfer: {e} {transfer.log_str}",
            extra={"notification": False, **transfer.log_extra},
        )
        return {}


async def send_magi_transfer_custom_json(
    vsc_call: VSCCall,
    nobroadcast: bool = False,
    caller: str | None = None,
    no_pending: bool = False,
) -> tuple[dict[str, str], PendingCustomJson | None]:
    """
    Sends a custom JSON transfer on the Hive blockchain.
    The get_verified_hive_client function will handle the account verification and use Server keys if
    this is a customer to customer or customer to server transfer.

    Args:
        vsc_call: VSCCall object containing the transfer details.
        nobroadcast (bool, optional): If True, the transaction will not be broadcasted. Defaults to False.
        caller (str | None, optional): The caller of the transfer. Defaults to None.

    Returns:
        dict[str, str]: The transaction result if successful, otherwise an empty dictionary.
    """
    id = "vsc.call"
    server_id = InternalConfig().server_id
    if caller:
        caller_acc_name = AccName(caller)  # Remove hive: prefix if present
    else:
        caller_acc_name = AccName(f"hive:{server_id}")

    try:
        send_from = caller_acc_name.no_prefix
        json_data = vsc_call.model_dump(exclude_none=True, exclude_unset=True, by_alias=True)
        json_data_converted = convert_decimals_for_mongodb(json_data)
    except Exception as e:
        logger.exception(
            f"Error preparing custom_json transfer data: {e} {vsc_call.log_str}",
            extra={"notification": False, "id": id, **vsc_call.log_extra},
        )
        return {"error": "Failed to prepare custom JSON data for transfer."}, None

    # Server balance:
    server_id = InternalConfig().server_id
    server_balance = await get_magi_btc_balance_by_account(server_id)
    if server_balance.balance_sats < vsc_call.payload.sats:
        logger.error(
            f"Insufficient Magi balance for transaction: required {vsc_call.payload.sats:,.0f} sats, available {server_balance.balance_sats:,.0f} sats.",
            extra={"notification": True, **vsc_call.payload.log_extra},
        )
    uuid4_str = vsc_call.payload.parent_id or str(uuid4().hex)[:18]
    pending_custom_json = PendingCustomJson(
        unique_key=f"{caller_acc_name.no_prefix}:{id}:{uuid4_str}",
        cj_id=id,
        send_account=AccName(server_id),
        json_data=json_data_converted,
        active=True,
        pending_type="pending_custom_json",
    )
    if not no_pending:
        await pending_custom_json.save()

    hive_client = await get_verified_hive_client_for_accounts(
        [caller_acc_name.no_prefix], nobroadcast=nobroadcast
    )  # verify caller account exists and keys if needed

    try:
        trx = await send_custom_json(
            json_data=json_data_converted,
            send_account=send_from,
            active=True,
            id=id,
            hive_client=hive_client,
            nobroadcast=nobroadcast,
        )
        logger.info(
            f"Sent custom_json magi transfer: {vsc_call.log_str} {trx.get('trx_id', '')}",
            extra={"notification": False, **vsc_call.log_extra},
        )

        return trx, pending_custom_json
    # TODO: #151 Important: this Hive transfer needs to be stored and reprocessed later if it fails for balance or network issues
    except Exception as e:
        logger.exception(
            f"Error sending custom_json transfer: {e} {vsc_call.log_str}",
            extra={"notification": False, "id": id, **vsc_call.log_extra},
        )
        return {"error": str(e)}, pending_custom_json

from decimal import Decimal

from colorama import Fore, Style
from nectar.amount import Amount

from v4vapp_backend_v2.accounting.account_balances import (
    check_hive_conversion_limits,
    keepsats_balance,
    one_account_balance,
)
from v4vapp_backend_v2.actions.lnurl_decode import LnurlException, decode_any_lightning_string
from v4vapp_backend_v2.actions.tracked_any import TrackedTransfer, TrackedTransferWithCustomJson
from v4vapp_backend_v2.actions.tracked_models import ReplyType
from v4vapp_backend_v2.config.setup import ICON, InternalConfig, logger
from v4vapp_backend_v2.conversion.hive_to_keepsats import conversion_hive_to_keepsats
from v4vapp_backend_v2.conversion.keepsats_to_hive import conversion_keepsats_to_hive
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.lightning_memo_class import LightningMemo
from v4vapp_backend_v2.helpers.service_fees import (
    V4VMaximumInvoice,
    V4VMinimumInvoice,
    limit_test,
)
from v4vapp_backend_v2.hive.hive_extras import (
    HiveAccountNameOnExchangesList,
    HiveConversionLimits,
    HiveNotEnoughHiveInAccount,
    HiveTransferError,
    account_hive_balances_async,
    perform_transfer_checks,
)
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.account_name_type import AccName
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.op_all import OpAllTransfers
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.lnd_grpc.lnd_client import LNDClient
from v4vapp_backend_v2.lnd_grpc.lnd_errors import LNDConnectionError, LNDInvoiceError
from v4vapp_backend_v2.lnd_grpc.lnd_functions import (
    LNDPaymentError,
    LNDPaymentExpired,
    LNDPaymentStreamError,
    send_lightning_to_pay_req,
)
from v4vapp_backend_v2.magi.magi_classes import (
    MagiBTCTransferEvent,
    MagiSatsInboundFollowOnTransferError,
)
from v4vapp_backend_v2.models.pay_req import PayReq
from v4vapp_backend_v2.process.hive_notification import reply_with_hive, send_transfer_custom_json
from v4vapp_backend_v2.process.hold_release_keepsats import hold_keepsats, release_keepsats
from v4vapp_backend_v2.process.process_errors import CustomJsonToLightningError

# Intentional local/dev test hook for Replay Hive Deposit recovery drills.
# Must stay False in production. Flip True only while inducing a stuck cust_h_in.
# copilot:ignore — deliberate temporary failure injection for admin recovery testing.
_TEMP_DEV_FORCE_FOLLOW_ON_PAY_FAIL = False

# Customer-facing memo when closed_get_lnd blocks a Hive/HBD → Lightning payment.
HIVE_TO_LIGHTNING_PAUSED_REASON = "Conversions to Lightning Sats are temporarily paused"


def hive_to_lightning_gateway_closed() -> bool:
    """True when the admin flag closes payments from Hive to Lightning."""
    return bool(V4VConfig().data.closed_get_lnd)


def is_hive_or_hbd_transfer(tracked_op: TrackedTransferWithCustomJson) -> bool:
    """True for an inbound Hive or HBD transfer. Custom JSON and Magi are excluded."""
    if not isinstance(tracked_op, OpAllTransfers):
        return False
    symbol = str(getattr(tracked_op.amount, "symbol", "") or "").upper()
    return symbol in {"HIVE", "HBD"}


def memo_requests_lightning(tracked_op: TrackedTransferWithCustomJson) -> bool:
    """True when the memo is a Lightning invoice, address, or LNURL."""
    memo = str(getattr(tracked_op, "d_memo", None) or getattr(tracked_op, "memo", None) or "")
    if not memo:
        return False
    if LightningMemo(memo).is_lightning:
        return True
    lowered = memo.lower()
    return "lnurl" in lowered or "lnbc" in lowered or "lntb" in lowered or "lnbcrt" in lowered


def refuse_closed_hive_to_lightning(
    tracked_op: TrackedTransferWithCustomJson,
    return_details: HiveReturnDetails,
    *,
    pay_req_present: bool = False,
) -> bool:
    """Mark a full Hive or HBD refund when this deposit would pay Lightning.

    Returns True when the caller must stop and let the refund reply run.
    Plain Hive deposits, Keepsats custom_json spends, and the Lightning → Hive
    path are not affected. `closed_get_hive` is not read here.
    """
    if not hive_to_lightning_gateway_closed():
        return False
    if not is_hive_or_hbd_transfer(tracked_op):
        return False
    if not pay_req_present and not memo_requests_lightning(tracked_op):
        return False
    return_details.action = ReturnAction.REFUND
    return_details.amount = tracked_op.amount
    return_details.reason_str = HIVE_TO_LIGHTNING_PAUSED_REASON
    logger.warning(
        f"{HIVE_TO_LIGHTNING_PAUSED_REASON} {tracked_op.short_id}",
        extra={"notification": True, **tracked_op.log_extra},
    )
    return True


async def follow_on_transfer(
    tracked_op: TrackedTransferWithCustomJson, nobroadcast: bool = False
) -> None:
    """
    Processes a tracked Hive-to-Lightning transfer operation, handling payment attempts and error scenarios.
    Also handles MagiBTCTransferEvent follow-on transfers with specific error handling for insufficient balance.

    This function performs the following steps:
    1. Checks if the operation already has replies (e.g., a Lightning payment transaction) and skips processing if so.
    2. Validates required Hive and LND configuration details.
    3. Ensures the operation is directed to the server account before proceeding.
    4. When closed_get_lnd is set, returns a Hive or HBD deposit that would pay Lightning
       and does not send the payment. The return memo says conversions are paused.
    5. Attempts to decode and pay a Lightning invoice if present, optionally holding Keepsats if requested.
    6. Handles various error scenarios:
        - HiveTransferError: Returns the full Hive amount to the sender.
        - LNDPaymentExpired: Returns the full Hive amount to the sender.
        - LNDPaymentError: Returns the full Hive amount to the sender.
        - LNDPaymentStreamError: Holds funds; payment may still complete via lnd_monitor_v2.
        - Other exceptions: Logs the error and holds the transfer.
    7. Releases Keepsats hold if appropriate and returns Hive to the sender in case of payment failure.

    Args:
        tracked_op (TrackedTransferWithCustomJson): The tracked transfer operation containing all relevant details.
        nobroadcast (bool): If True, prevents broadcasting the Hive return transaction.

    Raises:
        HiveTransferError: If the operation already has replies or configuration is missing.

    """

    # MARK: 1. Checks
    # Check if the operation already has a lightning payment transaction
    # If it does, we skip processing
    # if this was a Fee memo from a conversion, don't follow on process.
    reply_messages = []
    if getattr(tracked_op, "fee_memo", 0) > 0:
        logger.debug(f"Operation is a fee memo, skipping processing. {tracked_op.memo}")
        return

    if tracked_op.replies:
        for reply in tracked_op.replies:
            if reply.reply_type not in [ReplyType.LEDGER_ERROR, ReplyType.CUSTOM_JSON]:
                message = f"Operation has a {reply.reply_type} reply, skipping processing."
                logger.debug(
                    message,
                    extra={"notification": False, **tracked_op.log_extra},
                )
                reply_messages.append(message)
            else:
                logger.debug(f"Ignoring {reply.reply_type} {reply.reply_id}.")
        if reply_messages:
            logger.warning(
                f"Operation {tracked_op.short_id} {tracked_op.group_id} already has replies: {', '.join(reply_messages)}",
                extra={"notification": False, **tracked_op.log_extra},
            )
            raise HiveTransferError(f"Operation already has replies: {', '.join(reply_messages)}")

    if not tracked_op.conv:
        await tracked_op.update_conv()
        if not tracked_op.conv or tracked_op.conv.is_unset():
            raise HiveTransferError("Conversion not set in operation.")

    hive_config = InternalConfig().config.hive_config
    lnd_config = InternalConfig().config.lnd_config

    if (
        not hive_config
        or not lnd_config
        or not lnd_config.default
        or not hive_config.server_account
        or not hive_config.server_account.name
    ):
        # Log a warning if the configuration is missing
        return_hive_message = (
            f"Missing configuration details for Hive or LND: {hive_config}, {lnd_config}"
        )
        logger.warning(return_hive_message, extra={"notification": False})
        raise HiveTransferError(return_hive_message)

    server_id = InternalConfig().server_id

    # MARK: Server is the receiver
    # Only process if the operation is directed to the server account
    if tracked_op.to_account != server_id:
        logger.info(
            f"Operation is not directed to the server account: {server_id} {tracked_op.short_id}",
            extra={"notification": False},
        )
        return
    cust_id = tracked_op.cust_id

    amount = Amount("0.001 HIVE")

    return_details = HiveReturnDetails(
        tracked_op=tracked_op,
        original_memo=tracked_op.d_memo,
        reason_str="",
        action=ReturnAction.IN_PROGRESS,
        amount=AmountPyd(amount=amount),
        pay_to_cust_id=cust_id,
        nobroadcast=nobroadcast,
    )
    release_hold = True  # Default to releasing the hold at the end.
    pay_req: PayReq | None = None
    lnd_config = InternalConfig().config.lnd_config
    lnd_client = LNDClient(connection_name=lnd_config.default)
    try:
        # Check if the customer is on the bad accounts list

        await perform_transfer_checks(
            from_account=AccName(tracked_op.cust_id),
            to_account=AccName(tracked_op.to_account),
            # amount=amount,
            # nobroadcast=nobroadcast,
        )

        user_limits_text = await check_user_limits(
            extra_spend_msats=tracked_op.conv.msats, cust_id=tracked_op.cust_id
        )

        # MARK: Conversion Hive/HBD to Keepsats
        if (
            not isinstance(tracked_op, MagiBTCTransferEvent)
            and tracked_op.keepsats
            and not isinstance(tracked_op, CustomJson)
        ):
            # This is a conversion of Hive/HBD and deposit Lightning Keepsats
            # use msats=0 to use all the funds sent (leaving only the amount for the return transaction)
            logger.debug(
                f"Detected keepsats operation in memo: {tracked_op.d_memo}",
                extra={"notification": False, **tracked_op.log_extra},
            )
            if user_limits_text:
                raise HiveTransferError(f"{user_limits_text}")
            await conversion_hive_to_keepsats(
                server_id=server_id,
                cust_id=cust_id,
                tracked_op=tracked_op,
                msats=Decimal(0),
                nobroadcast=nobroadcast,
            )
            return

        # Only skip decoding when this is a KeepsatsTransfer explicitly marked do_not_pay.
        # Also deal with Magisats inbound follow on transfer here.
        if isinstance(tracked_op, CustomJson) and tracked_op.do_not_pay:
            logger.warning(
                f"CustomJson contains a KeepsatsTransfer with do_not_pay=True, skipping payment. {tracked_op.short_id} Memo: {tracked_op.d_memo}",
                extra={"notification": False, **tracked_op.log_extra},
            )
            pay_req = None
        else:
            # MARK: Closed Hive → Lightning gateway
            # Refund the original Hive or HBD before decode, so a closed gateway
            # does not pay Lightning and does not hold funds when LND is down.
            if refuse_closed_hive_to_lightning(tracked_op, return_details):
                release_hold = False
                return
            # MARK: Attempt to decode and pay a Lightning invoice if present
            # This also checks the balance for paywithsats.
            pay_req = await decode_incoming_and_checks(
                tracked_op=tracked_op, lnd_client=lnd_client
            )
        # Important: we ignore Keepsats status for now, first we check amounts and try to pay a lightning invoice.
        # If there is no invoice we will skip to just depositing all the Hive.

        # MARK: No invoice, custom json with keepsats transfer to server, convert to Hive/HBD (looking in memo for #HBD)
        if not pay_req and (
            isinstance(tracked_op, CustomJson)
            and isinstance(tracked_op.json_data, KeepsatsTransfer)
        ):
            # if we arrived here because of a network failure processing the pay_req,
            # check if it really was a lightning address or LNURL that failed, if it was,
            # Just return do not convert.
            if tracked_op.json_data.lightning_memo.is_lightning:
                release_hold = True
                logger.warning(
                    "Failed to process Lightning invoice in custom_json, likely due to a network error. No invoice found on retry, skipping conversion and releasing hold.",
                    extra={"notification": True, **tracked_op.log_extra},
                )
                raise CustomJsonToLightningError(
                    "Failed to process Lightning invoice in custom_json, likely due to a network error. No invoice found on retry, skipping conversion."
                )
                # We also need to reverse the original ledger entry to send sats back to the customer.

            # This is a keepsats to Hive conversion
            to_currency = Currency.HBD if tracked_op.detect_hbd else Currency.HIVE
            if user_limits_text:
                raise HiveTransferError(f"{user_limits_text}")
            await conversion_keepsats_to_hive(
                server_id=server_id,
                cust_id=cust_id,
                tracked_op=tracked_op,
                nobroadcast=nobroadcast,
                to_currency=to_currency,
                msats=tracked_op.json_data.msats,
            )
            release_hold = False  #   There is no hold to release
            return
        # MARK: No invoice, if this is an OpAllTransfers with paywithsats_amount and paywithsats_to, this is a transfer instruction, so we send the transfer and skip the conversion.
        if not pay_req and isinstance(tracked_op, OpAllTransfers):
            # Check if we're giving a transfer instruction
            if tracked_op.paywithsats_amount and tracked_op.paywithsats_to:
                # extract the hive name from the start of the memo up to the first space
                transfer = KeepsatsTransfer(
                    from_account=tracked_op.from_account,
                    to_account=tracked_op.paywithsats_to,
                    sats=tracked_op.paywithsats_amount,
                    memo=tracked_op.memo,
                )
                await send_transfer_custom_json(transfer, nobroadcast=nobroadcast)
                release_hold = False  # No hold was created for this path
                return

            # Deposit the full amount of Hive as sats
            await conversion_hive_to_keepsats(
                server_id=server_id,
                cust_id=cust_id,
                tracked_op=tracked_op,
                nobroadcast=nobroadcast,
                msats=Decimal(0),  # Use all the funds sent
            )
            return
        # MARK: Handle no pay_req for a MagiBTCTransferEvent, this means the invoice decoding failed, deposit as Keepsats.
        if not pay_req and isinstance(tracked_op, MagiBTCTransferEvent):
            logger.info(
                f"No Lightning invoice found in memo for MagiBTCTransferEvent, Depositing as Keepsats. {tracked_op.short_id} Memo: {tracked_op.d_memo}",
                extra={"notification": True, **tracked_op.log_extra},
            )

        # MARK: We have a pay_req, we will pay it
        if pay_req and isinstance(pay_req, PayReq):
            # Safety net when the memo did not look like Lightning but decode succeeded.
            if refuse_closed_hive_to_lightning(tracked_op, return_details, pay_req_present=True):
                release_hold = False
                return
            # At this stage we need to know if they payment came from  UI or via a custom_json/hive transfer with a memo.

            # Check if the account has enough balance if it is a MagiBTCTransferEvent, otherwise we will check the balance in the decode function and raise an error before we get here.
            if isinstance(tracked_op, MagiBTCTransferEvent):
                account_balance = await one_account_balance(account=tracked_op.cust_id)
                if account_balance.msats < (
                    Decimal(pay_req.value_msat) + Decimal(pay_req.fee_estimate)
                ):
                    raise MagiSatsInboundFollowOnTransferError(
                        f"Not enough balance to pay the invoice. Balance: {account_balance.sats:,.0f} sats, Invoice amount: {pay_req.value_msat} msats"
                    )

            if tracked_op.paywithsats:
                await hold_keepsats(
                    amount_msats=Decimal(pay_req.value_msat) + pay_req.fee_estimate,
                    cust_id=cust_id,
                    tracked_op=tracked_op,
                )
            chat_message = f"Sending sats from v4v.app § {tracked_op.short_id} | "
            if invoice_message := getattr(tracked_op, "invoice_message", None):
                chat_message += invoice_message
            if memo := getattr(tracked_op, "memo", None):
                lightning_memo = LightningMemo(memo)
                if lightning_memo.short_memo:
                    chat_message += lightning_memo.short_memo + " | "
                if lightning_memo.after_text:
                    chat_message += lightning_memo.after_text
            chat_message = chat_message.strip(" |")
            # copilot:ignore — see _TEMP_DEV_FORCE_FOLLOW_ON_PAY_FAIL above.
            if _TEMP_DEV_FORCE_FOLLOW_ON_PAY_FAIL:
                raise RuntimeError(
                    "TEMP DEV: deliberate follow_on pay failure after deposit "
                    f"(short_id={tracked_op.short_id}). "
                    "Set _TEMP_DEV_FORCE_FOLLOW_ON_PAY_FAIL=False before retrying pay."
                )
            payment = await send_lightning_to_pay_req(
                pay_req=pay_req,
                lnd_client=lnd_client,
                chat_message=chat_message,
                group_id=tracked_op.group_id_p,
                cust_id=tracked_op.cust_id,
                paywithsats=tracked_op.paywithsats,
                amount_msat=tracked_op.conv.msats - tracked_op.conv.msats_fee,
                fee_limit_ppm=lnd_config.lightning_fee_limit_ppm,
            )
            logger.info(
                f"{ICON} Lightning payment sent for § {tracked_op.short_id}  {payment.value_sat_rounded:,.0f} sats, Payment: {payment.short_id}",
                extra={
                    "notification": InternalConfig().noisy_mode,
                    **tracked_op.log_extra,
                    **payment.log_extra,
                },
            )
            release_hold = False
            return

    except HiveNotEnoughHiveInAccount as e:
        server_balance = await account_hive_balances_async()
        sending_amount = e.sending_amount
        server_has = server_balance[sending_amount.symbol]
        shortfall = sending_amount - server_has
        logger.warning(
            f"🚨🚨🚨 Not enough {sending_amount.symbol}: {server_id} Shortfall: {shortfall} {tracked_op.short_id} 🚨🚨🚨",
            extra={
                "notification": True,
                "server_balance": server_balance,
                "error": str(e),
                **tracked_op.log_extra,
            },
        )
        pending_list = await PendingTransaction.list_all()
        for pending in pending_list:
            logger.warning(pending)

    # Special case: treat as a refund and send to the special v4vapp.sus account
    # if the sender is on the Hive account name on exchanges list.
    # This is to prevent abuse from stolen accounts on exchanges.
    # This error is a sub-class of HiveTransferError so it needs to be before the general HiveTransferError exception.
    except HiveAccountNameOnExchangesList as e:
        return_details.action = ReturnAction.REFUND
        return_details.pay_to_cust_id = "v4vapp.sus"
        if tracked_op.op_type == "custom_json" and (
            json_data := getattr(tracked_op, "json_data", None)
        ):
            return_details.msats = json_data.msats
        else:
            original_amount = getattr(tracked_op, "amount", AmountPyd(amount=Amount("0.001 HIVE")))
            return_details.amount = original_amount
        return_details.reason_str = f"Suspicious account transaction: {e} {tracked_op.short_id}"
        logger.warning(
            return_details.reason_str, extra={"notification": True, **tracked_op.log_extra}
        )
        # We now want to correct the ledger to move the liability from the cust_id to the v4vapp.sus account.
        # This will be done in the #process_hive.py file when we process the server to v4vapp.sus transfer

    except LNDPaymentStreamError as e:
        return_details.action = ReturnAction.HOLD
        return_details.reason_str = f"Lightning payment status uncertain after stream disconnect: {e} {tracked_op.short_id}"
        logger.warning(
            return_details.reason_str,
            extra={"notification": True, **tracked_op.log_extra},
        )
        release_hold = False

    except (LNDPaymentError, LNDPaymentExpired, HiveTransferError) as e:
        return_details.action = ReturnAction.REFUND
        if tracked_op.op_type == "custom_json" and (
            json_data := getattr(tracked_op, "json_data", None)
        ):
            return_details.msats = json_data.msats
        elif isinstance(tracked_op, MagiBTCTransferEvent):
            return_details.msats = tracked_op.amount * Decimal(1000)
        else:
            return_details.amount = getattr(
                tracked_op, "amount", AmountPyd(amount=Amount("0.001 HIVE"))
            )
        return_details.reason_str = f"Processing error: {e} {tracked_op.short_id}"
        logger.error(
            return_details.reason_str,
            extra={"notification": False, **tracked_op.log_extra},
        )

    except CustomJsonToLightningError:
        raise

    except LNDConnectionError as e:
        return_details.action = ReturnAction.HOLD
        return_details.reason_str = (
            f"Lightning node unavailable while decoding invoice: {e} {tracked_op.short_id}"
        )
        logger.warning(
            return_details.reason_str,
            extra={"notification": False, **tracked_op.log_extra},
        )
        release_hold = False

    except MagiSatsInboundFollowOnTransferError as e:
        logger.error(
            "Error processing Magi sats inbound follow on transfer",
            extra={"notification": True, "error": str(e), **tracked_op.log_extra},
        )
        return_details.reason_str = f"Error processing Magi sats inbound follow on transfer: {e}"
        return_details.action = ReturnAction.REFUND

    except Exception as e:
        # Unexpected error, log it but will not return Hive.
        return_details.action = ReturnAction.HOLD
        return_details.reason_str = f"Unexpected error occurred: {e} {tracked_op.short_id}"
        logger.exception(
            return_details.reason_str,
            extra={
                "notification": True,
                **tracked_op.log_extra,
                **return_details.log_extra,
            },
        )
        # we don't release a keepsats hold if an unknown error occurred
        release_hold = False

    finally:
        if tracked_op.paywithsats and release_hold:
            logger.info(f"Releasing keepsats hold for {tracked_op.short_id}")
            await release_keepsats(tracked_op=tracked_op)

        if return_details.reason_str:
            if not isinstance(tracked_op, MagiBTCTransferEvent):
                try:
                    # Arriving here we are usually returning the full amount sent.
                    trx = await reply_with_hive(details=return_details, nobroadcast=nobroadcast)
                    logger.info(
                        f"{Fore.WHITE}Reply with Hive transfer successful after payment failure {tracked_op.short_id} {Style.RESET_ALL}",
                        extra={
                            "notification": False,
                            "trx": trx,
                            **tracked_op.log_extra,
                            **return_details.log_extra,
                        },
                    )
                # MARK: Server Balance
                # This is where we handle not enough Hive in the server account
                except HiveNotEnoughHiveInAccount as e:
                    server_balance = await account_hive_balances_async()
                    if return_details.amount:
                        return_amount = Amount(return_details.amount.amount)
                        server_has = server_balance[return_amount.symbol]
                        shortfall = return_amount - server_has
                        logger.warning(
                            f"🚨🚨🚨 Not enough {return_amount.symbol}: {server_id} {tracked_op.short_id} Shortfall: {shortfall} 🚨🚨🚨",
                            extra={
                                "notification": True,
                                "error": str(e),
                                "server_balance": server_balance,
                                **tracked_op.log_extra,
                            },
                        )
                        pending_list = await PendingTransaction.list_all()
                        for pending in pending_list:
                            logger.warning(pending)

                except Exception as e:
                    logger.exception(
                        f"Error returning Hive transfer: {e} {tracked_op.short_id}",
                        extra={
                            "notification": False,
                            **tracked_op.log_extra,
                            **return_details.log_extra,
                        },
                    )
            else:  # MagiBTCTransferEvent follow on transfer, we return the Magisats via a custom_json transfer to the customer.
                try:
                    from v4vapp_backend_v2.process.process_magi import return_magisats

                    if not return_details.msats:
                        sats_to_return = tracked_op.amount
                    else:
                        sats_to_return = (return_details.msats / Decimal(1000)).quantize(
                            Decimal("1."), rounding="ROUND_DOWN"
                        )
                    _ = await return_magisats(
                        initiating_op=tracked_op,
                        remainder_msat=sats_to_return * Decimal(1000),
                        reason_str=return_details.reason_str,
                    )
                except Exception as e:
                    logger.exception(
                        f"Error returning Magisats transfer: {e} {tracked_op.short_id}",
                        extra={
                            "notification": False,
                            **tracked_op.log_extra,
                            **return_details.log_extra,
                        },
                    )
        await lnd_client.disconnect()


def invoice_principal_msats(pay_req: PayReq, max_send_msats: Decimal) -> Decimal:
    """
    Amount used for min/max invoice payment limits.

    Fixed-amount invoices: BOLT11 / LNURL invoice principal (`value_msat`).
    Zero-value invoices: the amount we will attach/send (`max_send_msats`), which is
    already net of service and estimated routing fees — not the Hive deposit conversion.
    """
    if pay_req.is_zero_value:
        return Decimal(max_send_msats)
    return Decimal(pay_req.value_msat)


async def decode_incoming_and_checks(
    tracked_op: TrackedTransferWithCustomJson, lnd_client: LNDClient
) -> PayReq | None:
    """
    This asynchronous function processes a Lightning payment request contained in the `d_memo` field of a `TrackedTransfer` object.
    It performs the following steps:
    - Ensures conversion details are present; attempts to update them if missing.
    - Decodes the Lightning payment request and validates its structure.
    - Checks min/max invoice limits against the invoice principal (not the Hive deposit).
    - Checks amount-sent surplus / Keepsats balance and user rolling conversion limits.
    - Raises a `HiveTransferError` if any validation or decoding step fails.

    Args:
        hive_transfer (TrackedTransfer): The transfer operation containing the Lightning payment request in `d_memo`.
    Returns:
        PayReq: The decoded Lightning payment request.
    Raises:
        HiveTransferError: If conversion details are missing, invoice decoding fails, or limits are exceeded.
    hive_transfer (TrackedTransfer): The transfer operation containing the Lightning payment request in `d_memo`.

    """
    if tracked_op.conv is None or tracked_op.conv.is_unset():
        logger.warning(
            f"Conversion details missing for operation: {tracked_op.short_id} {tracked_op.d_memo}",
            extra={"notification": False, **tracked_op.log_extra},
        )
        await tracked_op.update_conv()
    if not tracked_op.conv:
        logger.error(
            f"Conversion details not found for operation {tracked_op.short_id}, failed to update conversion.",
            extra={"notification": False, **tracked_op.log_extra},
        )
        raise HiveTransferError("Conversion details not found for operation")

    try:
        max_send_msats = tracked_op.max_send_amount_msats()

        invoice_comment = ""
        if isinstance(tracked_op, CustomJson):
            invoice_comment = str(getattr(tracked_op.json_data, "invoice_message", ""))

        pay_req = await decode_any_lightning_string(
            input=tracked_op.d_memo,
            lnd_client=lnd_client,
            zero_amount_invoice_send_msats=Decimal(max_send_msats),
            comment=invoice_comment,
            # TODO: THIS NEEDS TO BE TAKEN FROM THE MEMO
        )
        if not pay_req:
            if isinstance(tracked_op, CustomJson):
                # If we don't have a pay_req handle the case of a custom_json which has a conversion
                return None
            else:
                raise HiveTransferError("Failed to decode Lightning invoice")
    except LnurlException as e:
        if tracked_op.paywithsats_amount:
            pass

        message = f"Lightning Invoice not found or error, processing as a Keepsats withdrawal or rejecting Lightning decode error: {e} {tracked_op.short_id}"
        logger.warning(
            f"{message}",
            extra={"notification": False, **tracked_op.log_extra},
        )
        return None

    except LNDInvoiceError as e:
        # Permanent. A bad checksum must not fall through as a 0 sat invoice.
        raise HiveTransferError(f"Lightning invoice could not be decoded: {e}") from e

    except LNDConnectionError:
        # Transient. The caller holds instead of quoting a minimum-invoice limit.
        raise

    except Exception as e:
        message = f"Unexpected error decoding Lightning invoice: {e} {tracked_op.short_id}"
        logger.exception(
            f"{message}",
            extra={"notification": False, **tracked_op.log_extra},
        )
        raise HiveTransferError(message)

    # Min/max invoice limits apply to Lightning principal only — not Hive deposit conversion
    # (deposit must exceed principal to cover service + routing fees).
    try:
        principal_msats = invoice_principal_msats(pay_req, Decimal(max_send_msats))
        limit_test(principal_msats)
    except (V4VMinimumInvoice, V4VMaximumInvoice) as e:
        logger.error(
            f"Lightning invoice principal limits exceeded for operation {tracked_op.short_id} {tracked_op.group_id_p}: {e}",
            extra={"notification": False, **tracked_op.log_extra},
        )
        raise HiveTransferError(f"Invoice payment limits: {e}")

    if (
        tracked_op.paywithsats
    ):  # Custom Json operations are always paywithsats if they have a memo.
        # get the sats balance for the sending account
        if not pay_req or not pay_req.value_msat:
            check_msats = Decimal(tracked_op.paywithsats_amount)
        else:
            check_msats = Decimal(pay_req.value_msat)
        result = await check_keepsats_balance(check_msats, tracked_op.cust_id)
    else:  # both these tests are for conversions not paywithsats
        result = await check_amount_sent(pay_req=pay_req, tracked_op=tracked_op)  # type: ignore[assignment]
        if not result:
            extra_spend_msats = Decimal(pay_req.value_msat)
            result = await check_user_limits(
                extra_spend_msats=extra_spend_msats, cust_id=tracked_op.cust_id
            )

    if result:
        raise HiveConversionLimits(result)

    return pay_req


async def check_amount_sent(
    pay_req: PayReq,
    tracked_op: TrackedTransfer,
) -> str:
    """
    Asynchronously checks whether a payment attempt can be made for a given payment request.

    This function verifies the status of the invoice associated with the provided payment request
    by querying the database. If the invoice does not exist in the database, it is assumed that
    a payment attempt can be made. If the invoice exists but its status is not "open", payment
    cannot be attempted. Otherwise, payment can be attempted.

    Args:
        pay_req (PayReq): The payment request object containing the payment request string and logging context.

    Returns:
        bool: True if payment can be attempted, False otherwise.

    Raises:
        AssertionError: If the database client is not initialized.
    """
    if not tracked_op.conv or tracked_op.conv.is_unset():
        await tracked_op.update_conv()
        if not tracked_op.conv or tracked_op.conv.is_unset():
            raise HiveTransferError("Conversion not set in operation.")

    if pay_req.is_zero_value:
        # Min/max invoice limits for zero-value invoices are enforced in
        # decode_incoming_and_checks against max_send (principal), not deposit conv.
        return ""

    surplus_msats = tracked_op.max_send_amount_msats() - pay_req.value_msat
    if surplus_msats < -5_000:  # Allow a 5 sat buffer for rounding errors (5,000 msats, 5 sats)
        if tracked_op.unit == Currency.HIVE:
            surplus_hive = abs(
                round(surplus_msats / Decimal(1_000) / tracked_op.conv.sats_hive, 3)
            )
            failure_reason = (
                f"Not enough sent to process this payment request: {surplus_hive:,.3f} HIVE"
            )
        elif tracked_op.unit == Currency.HBD:
            surplus_hbd = abs(round(surplus_msats / Decimal(1_000) / tracked_op.conv.sats_hbd, 3))
            failure_reason = (
                f"Not enough sent to process this payment request: {surplus_hbd:,.3f} HBD"
            )
        else:
            failure_reason = f"Not enough sent to process this payment request: {surplus_msats / Decimal(1_000):,.0f} sats"

        return failure_reason
    return ""


async def check_user_limits(extra_spend_msats: Decimal, cust_id: str) -> str:
    """
    Asynchronously checks if the user associated with a Hive transfer has sufficient limits to process a Lightning payment request.

        pay_req (PayReq): The payment request object containing details of the Lightning payment.
        hive_transfer (TrackedTransfer): The Hive transfer object representing the user's transfer details.

        str: An empty string if the user has sufficient limits; otherwise, a message describing the limit violation.

    """
    limit_check = await check_hive_conversion_limits(
        cust_id=cust_id, extra_spend_msats=extra_spend_msats
    )
    if not limit_check:
        return "User limits could not be determined."

    for period_key, period_result in limit_check.periods.items():
        if not period_result.limit_ok:
            logger.warning(
                period_result.limit_text(period_key, limit_check.cust_id),
                extra={"notification": False},
            )
            next_limit_expiry = (
                f". {limit_check.next_limit_expiry}" if limit_check.next_limit_expiry else ""
            )
            answer = (
                f"{period_result.limit_text(period_key, limit_check.cust_id)}{next_limit_expiry}"
            )
            return answer
    return ""


async def check_keepsats_balance(extra_spend_msats: Decimal, cust_id: str) -> str:
    """
    Asynchronously checks whether the user has sufficient Keepsats balance for a payment request.
    """
    net_msats, balance = await keepsats_balance(cust_id=cust_id)
    if not balance.balances.get(Currency.MSATS):
        raise HiveTransferError(
            f"Insufficient Keepsats balance ({int(net_msats / Decimal(1000)):,.0f} sats) to cover payment request: {int(extra_spend_msats / Decimal(1000)):,.0f} sats"
        )
    if net_msats < extra_spend_msats:
        raise HiveTransferError(
            f"Insufficient Keepsats balance ({int(net_msats / Decimal(1000)):,.0f} sats) to cover payment request: {int(extra_spend_msats / Decimal(1000)):,.0f} sats"
        )
    return ""

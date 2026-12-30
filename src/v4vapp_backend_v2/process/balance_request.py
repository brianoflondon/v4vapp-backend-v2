import json
from datetime import UTC, datetime
from decimal import Decimal

from colorama import Fore, Style
from nectar.amount import Amount

from v4vapp_backend_v2.accounting.account_balances import keepsats_balance
from v4vapp_backend_v2.actions.tracked_any import TrackedTransfer
from v4vapp_backend_v2.actions.tracked_models import ReplyType
from v4vapp_backend_v2.config.setup import logger
from v4vapp_backend_v2.hive.hive_extras import (
    HiveTransferError,
    get_verified_hive_client,
    send_transfer,
)
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.process.hive_notification import (
    check_for_outstanding_hive_balance,
    leftover_transfer_already_queued,
    record_leftover_transfer_pending,
)
from v4vapp_backend_v2.process.settle_negative_balance import (
    recover_negative_balance_from_hive_receipt,
)


async def reply_with_balance_request(transfer: TrackedTransfer, nobroadcast: bool = False) -> None:
    """
    Reply to a balance request transfer with the current balance of the sender.
    The sender will be the customer because we only get here from a transfer to the
    server account with the balance request memo, which is only sent by the customer.

    Args:
        transfer (TrackedTransfer): The transfer operation to reply to.

    Returns:
        None
    """

    amount = Amount(str(transfer.amount))
    if await recover_negative_balance_from_hive_receipt(transfer, nobroadcast=nobroadcast):
        return
    net_msats, account_balance = await keepsats_balance(
        cust_id=transfer.cust_id, line_items=False, notifications=False
    )
    # A previous attempt may already have stored the leftover or the
    # outstanding-adjusted amount. Running the check again would shrink it.
    prior_change = getattr(transfer, "change_amount", None)
    prior_change_set = bool(prior_change and getattr(prior_change, "beam", None))
    recovered_msats = Decimal(0)
    try:
        # Lazy import: process_payment imports reply_with_hive.
        from v4vapp_backend_v2.conversion.hive_to_keepsats import HiveConversionPaused
        from v4vapp_backend_v2.process.process_payment import (
            ReceiptRecoveryBooked,
            record_receipt_recovery_booked,
            recover_negative_keepsats_from_receipt,
        )

        recovered_msats = await recover_negative_keepsats_from_receipt(
            tracked_op=transfer,
            cust_id=transfer.cust_id,
            nobroadcast=nobroadcast,
            balance_msats=account_balance.msats,
        )
    except HiveConversionPaused:
        # The closed gateway already returned the deposit.
        return
    except ReceiptRecoveryBooked as exc:
        # Ledger rows exist. Sending the original deposit would pay it twice.
        await record_receipt_recovery_booked(transfer, exc)
        return
    change_amount = getattr(transfer, "change_amount", None)
    change_from_this_call = bool(
        not prior_change_set and change_amount and getattr(change_amount, "beam", None)
    )
    if change_from_this_call:
        amount = change_amount.beam
    elif prior_change_set:
        amount = prior_change.beam

    # The keepsats credit lands when the custom_json is processed. Show the
    # balance after that credit. A sub-sat debt is zeroed on net_msats, so a
    # recovery uses the raw msats figure.
    reported_msats = account_balance.msats + recovered_msats if recovered_msats else net_msats
    net_sats = reported_msats / Decimal(1000)

    stamp = datetime.now(tz=UTC).isoformat()
    return_details_str = (
        f"Current balance is {net_sats:,.0f} sats | timestamp {stamp} | "
        f"{reported_msats} msats | {net_sats:.3f} sats | § {transfer.short_id}"
    )
    return_details_dict = {
        "return_details_str": return_details_str,
        "msats": int(reported_msats),
        "sats": f"{net_sats:.3f}",
        "reply_to": transfer.short_id,
        "original_memo": transfer.d_memo,
    }
    logger.info(
        f"{return_details_str}",
        extra={
            "notification": False,
            "return_details_dict": return_details_dict,
            **transfer.log_extra,
        },
    )
    # A retry must keep the memo that was stored with the failed send.
    # Rebuilding it changes the pending key, and the resend would pay twice.
    stored_memo = getattr(transfer, "change_memo", None) if prior_change_set else None
    if stored_memo:
        transfer.change_memo = str(stored_memo)
    else:
        transfer.change_memo = json.dumps(return_details_dict, ensure_ascii=False)
    if prior_change_set:
        adjusted_amount = amount
    else:
        adjusted_amount = await check_for_outstanding_hive_balance(
            cust_id=transfer.cust_id, amount=amount
        )
    transfer.change_amount = AmountPyd(amount=adjusted_amount)
    await transfer.save()
    server_account_name = ""
    try:
        hive_client, server_account_name = await get_verified_hive_client(nobroadcast=nobroadcast)
        if await leftover_transfer_already_queued(
            from_account=server_account_name,
            to_account=transfer.cust_id,
            amount=adjusted_amount,
            memo=transfer.change_memo,
            is_private=transfer.balance_request_private,
        ):
            await record_leftover_transfer_pending(transfer)
            return
        trx = await send_transfer(
            hive_client=hive_client,
            from_account=server_account_name,
            to_account=transfer.cust_id,  # Repay to the original sender
            amount=adjusted_amount,
            memo=transfer.change_memo,
            is_private=transfer.balance_request_private,
        )
    except HiveTransferError as e:
        if await leftover_transfer_already_queued(
            from_account=server_account_name,
            to_account=transfer.cust_id,
            amount=adjusted_amount,
            memo=transfer.change_memo,
            is_private=transfer.balance_request_private,
        ):
            logger.error(
                f"Balance reply queued for resend: {e}",
                extra={"notification": True, **transfer.log_extra},
            )
            await record_leftover_transfer_pending(transfer, e)
            return
        error_message = f"Failed to send Hive transfer: {e}"
        logger.error(
            error_message,
            extra={"notification": True, **transfer.log_extra},
        )
        return
    except Exception as e:
        error_message = f"Unexpected error during balance reply Hive transfer: {e}"
        logger.error(
            error_message,
            extra={"notification": True, **transfer.log_extra},
        )
        return

    trx_id = trx.get("trx_id", "unknown")
    logger.info(
        f"{Fore.WHITE}Reply with Hive transfer to {transfer.cust_id} {transfer.short_id} {trx_id}{Style.RESET_ALL}",
        extra={
            "notification": False,
            "trx": trx,
            **transfer.log_extra,
        },
    )
    msats = int(transfer.conv.msats) if transfer.conv else 0
    transfer.add_reply(
        reply_id=trx_id,
        reply_type=ReplyType.TRANSFER,
        reply_message=transfer.change_memo,
        reply_msat=msats,
    )
    await transfer.save()

from datetime import UTC, datetime
from decimal import Decimal

from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount, LiabilityAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.keepsats_to_hive import conversion_keepsats_to_hive
from v4vapp_backend_v2.helpers.bad_actors_list import check_bad_hive_accounts
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import received_lightning_message
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.models.invoice_models import Invoice, InvoiceState
from v4vapp_backend_v2.process.hive_notification import reply_with_hive, send_transfer_custom_json
from v4vapp_backend_v2.process.process_magi import forward_magisats
from v4vapp_backend_v2.process.process_transfer import check_user_limits
from v4vapp_backend_v2.process.settle_negative_balance import (
    recover_negative_balance_from_lightning,
)


async def process_lightning_receipt(
    invoice: Invoice, nobroadcast: bool = False
) -> list[LedgerEntry]:
    """
    Process a Lightning invoice which is inbound.
    All inbound invoices will be first deposited as Keepsats.
    After they have been deposited, the funds will be moved around according to the original
    invoice.memo within the `process.process_hive.process_custom_json` function

    Args:
        invoice (Invoice): The Lightning invoice to be processed.
        nobroadcast (bool): If True, Hive response won't be broadcast (testing mostly)

    Returns:
        Tuple[list[LedgerEntry], str, Amount]:
            - list[LedgerEntry]: The ledger entries for the transfer operation.
            - str: The message to be sent back to the customer as change.
            - Amount: The amount to be returned to the customer after fees (Hive or HBD).
    """
    if invoice.state != InvoiceState.SETTLED:
        logger.warning(f"Invoice {invoice.short_id} is not settled.")
        return []

    server_id = InternalConfig().server_id
    node_name = InternalConfig().node_name

    fixed_quote = invoice.fixed_quote
    if fixed_quote:
        quote = fixed_quote.quote_response
    else:
        quote = await Invoice.nearest_quote(timestamp=invoice.timestamp)

    if not invoice.conv or invoice.conv.is_unset():
        await invoice.update_conv(quote=quote)

    ledger_entries_list = []
    # MARK: 1 Deposit Lightning
    ledger_type = LedgerType.DEPOSIT_LIGHTNING
    incoming_ledger_entry = LedgerEntry(
        cust_id=server_id,
        short_id=invoice.short_id,
        ledger_type=ledger_type,
        group_id=f"{invoice.group_id}_{ledger_type.value}",
        op_type=invoice.op_type,
        timestamp=datetime.now(tz=UTC),
        description=f"Receive incoming Lightning {invoice.value_msat / 1000:,.0f} sats {invoice.memo}",
        credit=LiabilityAccount(
            name="VSC Liability",
            sub=server_id,
        ),
        debit_unit=Currency.MSATS,
        debit_amount=invoice.value_msat,
        debit_conv=invoice.conv,
        debit=AssetAccount(name="External Lightning Payments", sub=node_name, contra=True),
        credit_unit=Currency.MSATS,
        credit_amount=invoice.value_msat,
        credit_conv=invoice.conv,
    )
    await incoming_ledger_entry.save()
    ledger_entries_list.append(incoming_ledger_entry)

    if invoice.is_magisats:
        logger.info(
            f"Invoice {invoice.short_id} is marked as MAGISATS, treating as MAGI BTC balance update rather than a conversion. {invoice.log_str}",
            extra={"notification": False, **invoice.log_extra},
        )
        try:
            await forward_magisats(invoice=invoice)
            # We need to return from here but for tests we will do nothing.
        except Exception as e:
            logger.error(
                f"Error forwarding MAGISATS: {e}",
                extra={"notification": False, **invoice.log_extra},
            )
        return ledger_entries_list
    # Now we send it to the customer (if there is one) and the custom_json receiver needs to process.

    if invoice.cust_id and invoice.is_lndtohive:
        # Clear negative Hive, HBD, or sats before the payout. The surplus is
        # what continues, including a bad-actor hold of that surplus.
        debt_leftover_msats = await recover_negative_balance_from_lightning(invoice)
        if debt_leftover_msats is not None:
            if debt_leftover_msats <= 0:
                return ledger_entries_list
            # Leftover still to convert, not the amount that cleared the debt.
            invoice.debt_recovery_msats = debt_leftover_msats
            await invoice.save()
        pay_msats = (
            debt_leftover_msats
            if debt_leftover_msats is not None
            else int(invoice.value_msat or 0)
        )

        # check if cust_id is on the bad accounts list and if so, send to the v4vapp.sus account instead of the customer
        try:
            bad_account = await check_bad_hive_accounts([invoice.cust_id])
            if bad_account:
                raise ValueError(f"Customer ID {invoice.cust_id} is on the bad accounts list.")
        except Exception:
            incoming_ledger_entry.user_memo += (
                f"Suspicious account transaction: {invoice.cust_id} is on the bad accounts list"
            )
            incoming_ledger_entry.description += (
                f" | Suspicious account transaction: {invoice.cust_id} is on the bad accounts list"
            )
            await incoming_ledger_entry.save(upsert=True)
            logger.warning(
                f"Customer ID {invoice.cust_id} is on the bad accounts taking no further action {invoice.log_str}",
                extra={"notification": True, **invoice.log_extra},
            )
            invoice.cust_id = "v4vapp.sus"
            invoice.memo = f"v4vapp.sus account transaction: {invoice.cust_id} is on the bad accounts list #sats | {invoice.memo}"
            await invoice.save()

        # For now we will treat any inbound amount as Keepsats.
        # MARK: Sats in to Keepsats
        transfer = KeepsatsTransfer(
            from_account=server_id,
            to_account=invoice.cust_id,
            msats=pay_msats,
            memo=invoice.memo,
            parent_id=invoice.group_id,  # This is the group_id of the original transfer
        )
        trx = await send_transfer_custom_json(transfer=transfer, nobroadcast=nobroadcast)
        logger.info(f"Sent custom_json: {trx['trx_id']}", extra={"trx": trx, **transfer.log_extra})

        return ledger_entries_list

    logger.warning(
        f"Invoice {invoice.short_id} received but no further actions. {invoice.log_str}",
        extra={"notification": False, **invoice.log_extra},
    )
    return ledger_entries_list


async def process_lightning_receipt_stage_2(invoice: Invoice, nobroadcast: bool = False) -> None:
    """
    Process the second part of a Lightning invoice which is inbound.
    This function is called after the initial deposit has been made by custom_json transfer
    from the server_id to the cust_id within the VSC Liability accounts.

    This is called from the `process_custom_json` function whenever the server is the sender.

    Args:
        invoice (Invoice): The Lightning invoice to be processed.
        nobroadcast (bool): If True, Hive response won't be broadcast (testing mostly)

    Returns:
        list[LedgerEntry]: The ledger entries for the transfer operation.
    """

    # MARK: Sats to Hive or HBD
    server_id = InternalConfig().server_id

    force_keepsats_limit_fail = False
    if invoice.cust_id and invoice.is_lndtohive:
        if invoice.debt_recovery_msats is None:
            process_msats = Decimal(invoice.value_msat or 0)
        else:
            process_msats = Decimal(invoice.debt_recovery_msats)
        if process_msats <= 0:
            logger.info(
                f"Lightning receipt {invoice.short_id} was used to clear a negative balance",
                extra={"notification": False, **invoice.log_extra},
            )
            return
        check_user_limits_result = await check_user_limits(
            extra_spend_msats=process_msats, cust_id=invoice.cust_id
        )

        if check_user_limits_result:
            if invoice.recv_currency in {Currency.HIVE, Currency.HBD}:
                logger.warning(
                    f"User limits exceeded for customer ID: {invoice.cust_id}, not processing Lightning to Hive conversion. {invoice.short_id} converting to Keepsats",
                    extra={"notification": True, **invoice.log_extra},
                )
            else:
                logger.info(
                    f"User limits exceeded for customer ID: {invoice.cust_id}, {invoice.short_id} sending to Keepsats anyway.",
                    extra={"notification": False, **invoice.log_extra},
                )
            force_keepsats_limit_fail = True

        if (
            invoice.recv_currency in {Currency.HIVE, Currency.HBD}
            and not force_keepsats_limit_fail
        ):
            # For now we will treat any inbound amount as Keepsats.
            # Not sure this is right... need to think about the custom_json use in the LND to Hive loop.
            logger.info(
                f"Processing Lightning to Hive conversion for customer ID: {invoice.cust_id}"
            )
            # This will send Hive or a custom_json at the end.
            # Check for fixed quote in the conversion to Hive/HBD
            # Failure in the conversion (i.e. for a small amount) will prevent follow on processes

            try:
                await conversion_keepsats_to_hive(
                    server_id=server_id,
                    cust_id=invoice.cust_id,
                    tracked_op=invoice,
                    msats=process_msats,
                    to_currency=invoice.recv_currency,
                    nobroadcast=nobroadcast,
                )
                return
            except Exception as e:
                logger.warning(
                    f"Error during conversion of Lightning to Hive for invoice {invoice.short_id}: {e}",
                    extra={"notification": False, **invoice.log_extra},
                )
                raise
        elif invoice.recv_currency in {Currency.SATS, Currency.MSATS} or force_keepsats_limit_fail:
            logger.info(
                f"Lightning to Keepsats deposit transfer for customer ID: {invoice.cust_id}",
                extra={"notification": False},
            )

            if invoice.cust_id == "v4vapp.sus":
                logger.info(
                    f"Received Lightning invoice from v4vapp.sus account, no further action will be taken. {invoice.log_str}",
                    extra={"notification": False, **invoice.log_extra},
                )
                return

            sats = process_msats / Decimal(1000)
            threshold = V4VConfig().data.force_custom_json_payment_sats
            force_flag = sats < threshold

            details = HiveReturnDetails(
                tracked_op=invoice,
                original_memo=invoice.memo,
                reason_str=received_lightning_message(invoice.memo, sats),
                action=ReturnAction.CHANGE,
                pay_to_cust_id=invoice.cust_id,
                nobroadcast=nobroadcast,
                force_custom_json=force_flag,
            )
            await reply_with_hive(details=details, nobroadcast=nobroadcast)
            return

    # MARK: No further action (not a conversion)
    else:
        logger.error(
            f"Unsupported currency for Lightning to Hive transfer: {invoice.recv_currency}",
            extra={"notification": False, **invoice.log_extra},
        )
        raise NotImplementedError(
            f"Unsupported currency for Lightning to Hive transfer: {invoice.recv_currency}"
        )

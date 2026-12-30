from datetime import UTC, datetime
from decimal import Decimal

from v4vapp_backend_v2.accounting.account_balances import keepsats_balance
from v4vapp_backend_v2.accounting.ledger_account_classes import (
    AssetAccount,
    ExpenseAccount,
    LiabilityAccount,
)
from v4vapp_backend_v2.accounting.ledger_entry_class import (
    LedgerEntry,
    LedgerEntryDuplicateException,
    LedgerType,
)
from v4vapp_backend_v2.actions.tracked_any import TrackedAny
from v4vapp_backend_v2.actions.tracked_models import ReplyType, TrackedBaseModel
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.calculate import net_msats_recovering_negative_balance
from v4vapp_backend_v2.conversion.hive_to_keepsats import (
    HiveConversionPaused,
    conversion_hive_to_keepsats,
    hive_to_lightning_gateway_closed,
)
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.crypto_prices import QuoteResponse
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import (
    ProcessedMemo,
    is_clean_memo,
    process_clean_memo,
)
from v4vapp_backend_v2.helpers.service_fees import calculate_fee_msats
from v4vapp_backend_v2.hive.hive_extras import HiveNotHiveAccount
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson
from v4vapp_backend_v2.hive_models.op_transfer import TransferBase
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.magi.magi_classes import MagiBTCTransferEvent
from v4vapp_backend_v2.models.payment_models import Payment
from v4vapp_backend_v2.models.tracked_forward_models import TrackedForwardEvent
from v4vapp_backend_v2.process.hive_notification import reply_with_hive
from v4vapp_backend_v2.process.hold_release_keepsats import release_keepsats
from v4vapp_backend_v2.process.process_errors import HiveToLightningError
from v4vapp_backend_v2.process.process_magi import (
    magisats_fee_ledger_entry,
    return_magisats,
)


class ReceiptRecoveryBooked(Exception):
    """The receipt conversion is already on the ledger, so the full deposit must not be refunded."""


async def record_receipt_recovery_booked(tracked_op: TransferBase, error: BaseException) -> None:
    """Mark the operation so a stuck receipt is visible without reading the logs.

    A later follow-on sees this Hive error and does not refund the deposit again.
    A second attempt keeps the existing reply.
    """
    reply_id = f"{getattr(tracked_op, 'group_id', '') or 'receipt'}_recovery_booked"
    message = (
        "Keepsats recovery is already on the ledger; "
        "the Hive or HBD receipt was not refunded"
    )
    try:
        tracked_op.add_reply(
            reply_id=reply_id,
            reply_type=ReplyType.HIVE_ERROR,
            reply_error=str(error),
            reply_message=message,
        )
        await tracked_op.save()
    except ValueError:
        logger.info(
            f"Recovery-booked reply already recorded § {getattr(tracked_op, 'short_id', '')}",
            extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
        )
    except Exception:
        logger.exception(
            f"Could not record that keepsats recovery is booked "
            f"§ {getattr(tracked_op, 'short_id', '')}",
            extra={"notification": True, **getattr(tracked_op, "log_extra", {})},
        )


def _recovery_ledger_group_ids(group_id: str) -> list[str]:
    """Group ids written while converting part of a receipt to keepsats."""
    suffixes = (
        f"{LedgerType.HOLD_KEEPSATS.value}_fee",
        LedgerType.CONV_HIVE_TO_KEEPSATS.value,
        LedgerType.CONTRA_HIVE_TO_KEEPSATS.value,
        LedgerType.CONV_CUSTOMER.value,
    )
    return [f"{group_id}_{suffix}" for suffix in suffixes]


async def receipt_recovery_ledger_started(tracked_op: TransferBase) -> bool:
    """True when this receipt already has a recovery hold or conversion entry."""
    group_id = getattr(tracked_op, "group_id", "") or ""
    if not group_id:
        return False
    existing = await LedgerEntry.collection().find_one(
        {"group_id": {"$in": _recovery_ledger_group_ids(group_id)}}
    )
    return existing is not None


async def hive_payment_conversion_msats(
    payment_cost_msats: Decimal,
    cust_id: str,
    tracked_op: TransferBase,
    quote: QuoteResponse | None,
) -> Decimal:
    """Msats of this Hive or HBD deposit to convert after a Lightning payment.

    The payment cost is always converted. When the customer already has a
    negative keepsats balance, extra msats are taken from the change so that
    debt is credited back. A balance lookup failure still returns the payment
    cost: the Lightning payment has already been sent and must be booked.
    """
    if not cust_id or quote is None:
        return payment_cost_msats

    try:
        _, account_balance = await keepsats_balance(cust_id)
        # Use the raw msats. keepsats_balance() zeros a sub-sat deficit, which
        # would leave that debt in place.
        recovery = net_msats_recovering_negative_balance(
            payment_cost_msats=payment_cost_msats,
            balance_msats=account_balance.msats,
            amount_minus_minimum=tracked_op.amount.minus_minimum,
            quote=quote,
            from_currency=Currency(tracked_op.amount.symbol_lower),
            original=Decimal(str(tracked_op.amount.amount_decimal)),
        )
    except Exception:
        logger.exception(
            f"Could not recover a negative keepsats balance for {cust_id} "
            f"from change on § {tracked_op.short_id}",
            extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
        )
        return payment_cost_msats

    if recovery.recovered_msats <= 0:
        return payment_cost_msats

    symbol = tracked_op.amount.symbol
    logger.info(
        f"Recovering negative keepsats for {cust_id}: "
        f"balance {account_balance.msats:,.0f} msats, "
        f"converting an extra {recovery.recovered_msats:,.0f} msats from change "
        f"({recovery.change_before:.3f} -> {recovery.change_after:.3f} {symbol}) "
        f"§ {tracked_op.short_id}",
        extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
    )
    return recovery.net_msats


def _receipt_server_id(tracked_op: TransferBase) -> str:
    """Server account that holds this Hive or HBD deposit.

    A deposit is booked on ``to_account`` only when that account is one of the
    configured servers, including a server that is not this process's primary
    account. A customer account is not used as the server side of the liability.
    """
    to_account = str(getattr(tracked_op, "to_account", "") or "")
    configured = InternalConfig().config.hive_config.server_account_names
    if to_account and to_account in configured:
        return to_account
    return InternalConfig().server_id or ""


async def recover_negative_keepsats_from_receipt(
    tracked_op: TransferBase,
    cust_id: str,
    nobroadcast: bool = False,
    quote: QuoteResponse | None = None,
    balance_msats: Decimal | None = None,
) -> Decimal:
    """Clear a negative keepsats balance from a Hive or HBD receipt being returned.

    Converts enough of the deposit that the customer is credited the debt, and
    leaves at least 0.001 of the deposit symbol. The caller then returns
    ``tracked_op.change_amount``, which this conversion sets to the leftover.
    The keepsats custom_json is marked so processing it does not send that
    leftover a second time.

    A Lightning payment that already succeeded recovers from its own change in
    ``hive_payment_conversion_msats`` and must not run this again: an existing
    ``change_amount`` means that conversion already ran. A closed Hive to
    Lightning gateway cannot convert, so this returns 0 and the receipt is
    returned in full. ``HiveConversionPaused`` is re-raised so the caller does
    not send a second refund. ``balance_msats`` skips a second keepsats lookup
    when the caller already has the raw balance.

    A failure before any recovery ledger row is written returns 0, and the
    original Hive or HBD still goes back. A failure after a row is written,
    including a duplicate group id on retry, raises ``ReceiptRecoveryBooked``
    so the caller does not refund the full deposit on top of the conversion.
    If ``change_amount`` was saved first, this returns 0 and the caller sends
    that leftover.
    """
    if hive_to_lightning_gateway_closed():
        return Decimal(0)
    if not cust_id:
        return Decimal(0)

    symbol = str(getattr(tracked_op.amount, "symbol", "") or "").upper()
    if symbol not in {"HIVE", "HBD"}:
        return Decimal(0)
    if getattr(tracked_op, "change_amount", None):
        return Decimal(0)

    if quote is None:
        try:
            quote = await TrackedBaseModel.nearest_quote(tracked_op.timestamp)
        except Exception:
            logger.exception(
                f"Could not quote a negative keepsats recovery for {cust_id} "
                f"§ {getattr(tracked_op, 'short_id', '')}",
                extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
            )
            return Decimal(0)
    if quote is None:
        return Decimal(0)

    try:
        if balance_msats is None:
            _, account_balance = await keepsats_balance(cust_id)
            balance_msats = account_balance.msats
        recovery = net_msats_recovering_negative_balance(
            payment_cost_msats=Decimal(0),
            balance_msats=balance_msats,
            amount_minus_minimum=tracked_op.amount.minus_minimum,
            quote=quote,
            from_currency=Currency(tracked_op.amount.symbol_lower),
            original=Decimal(str(tracked_op.amount.amount_decimal)),
        )
    except Exception:
        logger.exception(
            f"Could not recover a negative keepsats balance for {cust_id} "
            f"from Hive receipt § {tracked_op.short_id}",
            extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
        )
        return Decimal(0)

    if recovery.recovered_msats <= 0:
        return Decimal(0)

    server_id = _receipt_server_id(tracked_op)
    if not server_id:
        logger.warning(
            f"No server account on § {tracked_op.short_id}, "
            f"skipping negative keepsats recovery for {cust_id}",
            extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
        )
        return Decimal(0)

    logger.info(
        f"Recovering negative keepsats for {cust_id} from Hive receipt: "
        f"balance {balance_msats:,.0f} msats, "
        f"converting {recovery.recovered_msats:,.0f} msats "
        f"({recovery.change_before:.3f} -> {recovery.change_after:.3f} {symbol}) "
        f"§ {tracked_op.short_id}",
        extra={"notification": False, **getattr(tracked_op, "log_extra", {})},
    )
    try:
        await conversion_hive_to_keepsats(
            server_id=server_id,
            cust_id=cust_id,
            tracked_op=tracked_op,
            msats=recovery.net_msats,
            nobroadcast=nobroadcast,
            quote=quote,
            caller_returns_hive_change=True,
        )
    except HiveConversionPaused:
        raise
    except Exception as exc:
        await _raise_if_recovery_already_booked(tracked_op, cust_id, exc)
        return Decimal(0)
    return recovery.recovered_msats


async def _raise_if_recovery_already_booked(
    tracked_op: TransferBase, cust_id: str, exc: Exception
) -> None:
    """Return only when the failed conversion wrote nothing.

    The caller refunds the whole receipt when this returns. Once a hold or
    conversion row exists, that refund would pay the Hive again.
    """
    extra = {"notification": False, **getattr(tracked_op, "log_extra", {})}
    if getattr(tracked_op, "change_amount", None):
        logger.exception(
            f"Negative keepsats recovery for {cust_id} § {tracked_op.short_id} "
            f"failed after the leftover was recorded; returning that leftover",
            extra=extra,
        )
        return

    booked = isinstance(exc, LedgerEntryDuplicateException)
    if not booked:
        try:
            booked = await receipt_recovery_ledger_started(tracked_op)
        except Exception:
            logger.exception(
                f"Could not check recovery ledger rows for {cust_id} "
                f"§ {tracked_op.short_id}; not refunding the full receipt",
                extra={**extra, "notification": True},
            )
            raise ReceiptRecoveryBooked(
                f"Recovery ledger status unknown for § {tracked_op.short_id}"
            ) from exc
    if booked:
        logger.exception(
            f"Negative keepsats recovery for {cust_id} § {tracked_op.short_id} "
            f"is already on the ledger; not refunding the full receipt",
            extra={**extra, "notification": True},
        )
        raise ReceiptRecoveryBooked(
            f"Recovery already booked for § {tracked_op.short_id}"
        ) from exc

    logger.exception(
        f"Negative keepsats recovery failed for {cust_id} "
        f"§ {tracked_op.short_id}; returning the Hive receipt unchanged",
        extra=extra,
    )


async def process_payment_success(
    payment: Payment, initiating_op: TrackedAny, nobroadcast: bool = False
) -> list[LedgerEntry]:
    """
    Processes a successful payment by handling both Keepsats and Hive transfers.

    This function treats all payments as Keepsats payments. If the initiating operation is a Hive transfer,
    it first converts Hive to Keepsats before proceeding. The function updates conversion rates for both the
    initiating operation and the payment, records the payment in the ledger, and returns the list of resulting
    ledger entries.

    Args:
        payment (Payment): The payment object containing details of the successful payment.
        old_ledger_entry (LedgerEntry): The original ledger entry associated with the payment.
        nobroadcast (bool, optional): If True, prevents broadcasting certain operations. Defaults to False.

    Returns:
        list[LedgerEntry]: A list of ledger entries resulting from processing the payment.

    Raises:
        HiveToLightningError: If the initiating operation cannot be loaded or Hive to Keepsats conversion fails.

    """
    logger.info(
        f"Processing payment: {payment.short_id} {payment.value_msat / 1000:,.0f} sats, fee: {payment.fee_msat / 1000:,.0f} sats",
        extra={"notification": False},
    )

    # if initiating_op is None:
    #     raise HiveToLightningError(
    #         f"Could not load initiating operation for group_id: {old_ledger_entry.group_id}"
    #     )
    # Find existing ledger entries for this payment
    existing_ledger_entries = (
        await LedgerEntry.collection()
        .find(filter={"group_id": {"$regex": f"{payment.group_id}"}})
        .to_list()
    )
    if existing_ledger_entries:
        message = f"Payment {payment.group_id} already processed with existing {len(existing_ledger_entries)} ledger entries."
        logger.warning(message)
        raise LedgerEntryDuplicateException(message)

    if isinstance(initiating_op, TrackedForwardEvent):
        raise HiveToLightningError(
            f"Cannot process payment for forwarding event: {initiating_op.short_id}"
        )

    # TODO: #249 Implement the system for expense accounts

    cust_id = payment.cust_id or ""
    ledger_entries_list: list[LedgerEntry] = []
    quote = await TrackedBaseModel.nearest_quote(timestamp=initiating_op.timestamp)
    if initiating_op.conv is None or initiating_op.conv.is_unset():
        await initiating_op.update_conv(quote=quote)
    if payment.conv is None or payment.conv.is_unset():
        await payment.update_conv(quote=quote)

    if isinstance(initiating_op, TransferBase) and not initiating_op.paywithsats:
        # First we must convert the correct amount of Hive to Keepsats
        # This will also send the answer reply (either a hive transfer or custom_json)
        cost_of_payment_msat = Decimal(payment.value_msat) + Decimal(payment.fee_msat)
        msats_to_convert = await hive_payment_conversion_msats(
            payment_cost_msats=cost_of_payment_msat,
            cust_id=cust_id,
            tracked_op=initiating_op,
            quote=quote,
        )
        try:
            await conversion_hive_to_keepsats(
                server_id=initiating_op.to_account,
                cust_id=cust_id,
                tracked_op=initiating_op,
                msats=msats_to_convert,
                nobroadcast=nobroadcast,
                value_sat_rounded=payment.value_sat_rounded,
                fee_sat_rounded=payment.fee_sat_rounded,
                payment_already_sent=True,
            )
        except HiveConversionPaused as e:
            # The refund was already sent. Booking the withdrawal as well would
            # charge the customer for a payment we also returned. Fail loudly
            # instead of dropping the ledger with an empty result.
            logger.error(
                f"Hive to Lightning conversions paused after payment {payment.short_id} succeeded",
                extra={"notification": True, **getattr(initiating_op, "log_extra", {})},
            )
            raise HiveToLightningError(
                f"Hive conversions paused after payment {payment.short_id} already succeeded"
            ) from e
        except Exception as e:
            raise HiveToLightningError(f"Failed to convert Hive to Keepsats for payment: {e}")

    # At this point we can record the payment using Keepsats
    payment_ledger_entries = await record_payment(payment=payment, quote=quote)
    ledger_entries_list.extend(payment_ledger_entries)
    logger.info(f"Releasing keepsats hold for {initiating_op.short_id}")
    await release_keepsats(tracked_op=initiating_op)

    if isinstance(initiating_op, CustomJson):
        initiating_op.change_memo = process_clean_memo(initiating_op.d_memo)
        end_memo = f" | {initiating_op.lightning_memo}" if initiating_op.lightning_memo else ""

        if not is_clean_memo(initiating_op.lightning_memo):
            initiating_op.change_memo = f"Paid Invoice with Keepsats{end_memo}"
        await initiating_op.save()

        reply_details = HiveReturnDetails(
            tracked_op=initiating_op,
            original_memo=initiating_op.memo,
            action=ReturnAction.CUSTOM_JSON,
            pay_to_cust_id=cust_id,
        )
        try:
            _ = await reply_with_hive(details=reply_details)

        except HiveNotHiveAccount as e:
            logger.info(f"Not sending to a non-Hive Account: {e}")

    if isinstance(initiating_op, MagiBTCTransferEvent):
        # Here we should create the fee ledger entry for the fee for the payment.
        net_sent_inc_fees_msat = Decimal(payment.value_msat) + Decimal(payment.fee_msat)
        fee_msats = calculate_fee_msats(net_sent_inc_fees_msat)
        fee_conv = CryptoConversion(
            conv_from=Currency.MSATS,
            value=fee_msats,
            quote=quote,
        ).conversion
        initiating_op.fee_conv = fee_conv
        await initiating_op.save()
        processed_memo = ProcessedMemo(initiating_op.d_memo)
        fee_ledger_entry = await magisats_fee_ledger_entry(
            magi_transfer=initiating_op,
            net_fee_msats=fee_msats,
            cust_id=cust_id,
            processed_memo=processed_memo,
            quote=quote,
        )
        await fee_ledger_entry.save()
        ledger_entries_list.append(fee_ledger_entry)

        if initiating_op.conv is None or initiating_op.fee_conv is None:
            logger.warning(
                f"Missing conversion data for Magisats transfer {initiating_op.short_id}. Cannot calculate net received or log payment details."
            )
            net_received_msat = Decimal(0)
        else:
            net_received_msat = initiating_op.conv.msats - initiating_op.fee_conv.msats

        remainder_msat = net_received_msat - net_sent_inc_fees_msat
        logger.info(
            f"Magisats {payment.short_id} payment processed for {initiating_op.short_id}. "
            f"Net received sat: {net_received_msat / 1000:,.3f}, "
            f"net sent inc fees sat: {net_sent_inc_fees_msat / 1000:,.3f}, "
            f"remainder sat: {remainder_msat / 1000:,.3f}"
        )

        if remainder_msat > Decimal(1999):
            ledger_entry_change = await return_magisats(
                initiating_op=initiating_op,
                payment=payment,
                remainder_msat=remainder_msat,
                quote=quote,
            )
            if ledger_entry_change:
                ledger_entries_list.append(ledger_entry_change)

        # TODO: if we're going to return Magisats change to the user, we do it here.

    initiating_op.add_reply(
        reply_id=payment.group_id_p,
        reply_type=ReplyType.PAYMENT,
        reply_msat=payment.value_msat,
        reply_message="",
        reply_error="",
    )
    await initiating_op.save()
    return ledger_entries_list


async def record_payment(payment: Payment, quote: QuoteResponse) -> list[LedgerEntry]:
    """
    Lightning payment settlement flow (customer spends sats via node).

    Operates by moving value from the VSC Liability (owed to user) out through the
    node’s external payment channel, recording any network fee as an expense.

        Context (earlier steps handled elsewhere):
            - Customer previously acquired sats (liability created).
            - This function applies the spend and (optionally) the network fee.

    Step 1 (Withdraw Lightning)  LedgerType.WITHDRAW_LIGHTNING
        Reclassify the customer's balance to an external payment in flight.
            Debit: Liability VSC Liability (customer) - MSATS  (reduce what we owe user)
            Credit: Asset External Lightning Payments (node / contra) - MSATS (allocate outbound)
        Net effect: Decreases Liabilities, decreases (contra) Asset bucket → value leaves platform control.
        Amount: payment.value_msat + payment.fee_msat (principal + expected fee)

    Step 2 (Lightning Network Fee, optional)  LedgerType.FEE_EXPENSE (only if fee_msat > 0)
        Recognize the actual network routing fee as an expense.
            Debit: Expense Fee Expenses Lightning (node) - MSATS
            Credit: Asset Treasury Lightning (server) - MSATS
        Net effect: Increases Expenses, reduces Treasury Lightning Asset (economic outflow).
        Amount: payment.fee_msat

    Notes:
        - If fee_msat is zero, only the withdrawal entry is recorded.
        - The principal portion (value_msat) is implicitly consumed by the external payment path.
        - Conversion object (payment.conv) supplies fiat or cross-asset valuation.
        - MSATS used for precision; display may convert to SATS (÷1000).

    Args:
        payment: Lightning payment domain object (includes value_msat, fee_msat, cust_id, conv, destination).
        quote: QuoteResponse used to build conversion for fee entry (if present).

    Returns:
        list[LedgerEntry]: Persisted ledger entries (1 or 2 items).

    Accounting Summary:
        - VSC liability reduced by (value_msat + fee_msat).
        - External payment allocated (principal + fee expectation).
        - Actual fee recognized as expense (if > 0).
        - Economic impact: Expense increases by fee; equity decreases accordingly.

    """

    # TODO: #249 Implement the system for expense accounts
    # An expense payment should credit an Expense account (non contra) instead of an Asset Contra account

    ledger_entries_list = []
    node_name = InternalConfig().node_name
    cust_id = payment.cust_id or ""

    debit_cust_id = cust_id
    # if this is a custom_json initiated payment we need to debit the server account instead of the customer, since the customer never actually had control of the funds
    # if payment. == "custom_json":
    #     debit_cust_id = InternalConfig().server_id

    ledger_type = LedgerType.WITHDRAW_LIGHTNING
    cost_of_payment_msat = Decimal(payment.value_msat) + Decimal(payment.fee_msat)
    outgoing_conv = payment.conv
    keysend_message = getattr(payment.custom_records, "keysend_message", None)
    if payment.invoice_description == "Not set":
        user_memo = keysend_message or ""
    else:
        user_memo = f"Send {payment.value_sat_rounded} sats to Node {payment.destination} (fee: {payment.fee_sat_rounded}) {keysend_message or ''}".strip()

    outgoing_ledger_entry = LedgerEntry(
        cust_id=cust_id,
        short_id=payment.short_id,
        ledger_type=ledger_type,
        group_id=f"{payment.group_id}_{ledger_type.value}",
        op_type=payment.op_type,
        timestamp=datetime.now(tz=UTC),
        description=f"Send {payment.value_sat_rounded} sats to Node {payment.destination} (fee: {payment.fee_sat_rounded})",
        debit=LiabilityAccount(
            name="VSC Liability",
            sub=debit_cust_id,  # This is the CUSTOMER or server if via server
        ),
        debit_unit=Currency.MSATS,
        debit_amount=cost_of_payment_msat,
        debit_conv=outgoing_conv,
        credit=AssetAccount(name="External Lightning Payments", sub=node_name, contra=True),
        credit_unit=Currency.MSATS,
        credit_amount=cost_of_payment_msat,
        credit_conv=payment.conv,
        link=payment.link,
        user_memo=user_memo,
    )
    await outgoing_ledger_entry.save()
    ledger_entries_list.append(outgoing_ledger_entry)

    if payment.custom_records and getattr(payment.custom_records, "v4vapp_group_id", None):
        original_group_id = payment.custom_records.v4vapp_group_id
        c_j_transfer_group_id = f"{original_group_id}_{LedgerType.CUSTOM_JSON_TRANSFER.value}"
        previous_ledger_entry = await LedgerEntry.load(c_j_transfer_group_id)
        # This reverses the ledger entry transfer to the server for a custom json payment of a lightning invoice,
        # which is created when the invoice is paid and the custom json is processed.
        # This makes it so that the ledger entries for a custom json initiated payment of a lightning invoice are
        # cleaner and just show the payment to the node and not a transfer to the server and then a payment to the node.
        if previous_ledger_entry:
            await previous_ledger_entry.save(upsert=True, reverse=True)

    # Still unsure if this is how we want to do this.
    # Also need to set special characteristics for Expense payments based on destination or other
    # factors

    if cust_id in InternalConfig().config.expense_config.all_lnd_rule_hive_accounts(
        InternalConfig().config.hive_config
    ):
        expense_rule = InternalConfig().config.expense_config.lnd_expense_rules.get(
            payment.destination_p
        )
        if not expense_rule:
            logger.warning(
                f"No expense rule found for payment {payment.destination_p} despite being in expense accounts list."
            )
        else:
            logger.info(f"Processing expense payment for account: {cust_id}")
            pay_dest = payment.destination_p or "Unknown Destination"
            description = f"{expense_rule.description} {payment.value_sat_rounded} sats to Node {pay_dest} (fee: {payment.fee_sat_rounded})"
            ledger_type = expense_rule.ledger_type
            expense_ledger_entry = LedgerEntry(
                cust_id=cust_id,
                short_id=payment.short_id,
                ledger_type=ledger_type,
                group_id=f"{payment.group_id}_{ledger_type.value}",
                op_type=payment.op_type,
                timestamp=datetime.now(tz=UTC),
                description=description,
                debit=ExpenseAccount(
                    name=expense_rule.expense_account_name, sub=pay_dest, contra=False
                ),
                debit_unit=Currency.MSATS,
                debit_amount=cost_of_payment_msat,
                debit_conv=outgoing_conv,
                credit=AssetAccount(name="Treasury Hive", sub=node_name, contra=False),
                credit_unit=Currency.MSATS,
                credit_amount=cost_of_payment_msat,
                credit_conv=payment.conv,
                link=payment.link,
                user_memo=payment.invoice_description or "",
            )
            await expense_ledger_entry.save()
            ledger_entries_list.append(expense_ledger_entry)

    # MARK: 2: Lightning Network Fee
    # Only record the Lightning fee if it is greater than 0 msats
    if payment.fee_msat > 0:
        lightning_fee_conv = CryptoConversion(
            conv_from=Currency.MSATS,
            value=payment.fee_msat,
            quote=quote,
        ).conversion
        ledger_type = LedgerType.FEE_EXPENSE
        fee_ledger_entry_sats = LedgerEntry(
            cust_id=cust_id,
            short_id=payment.short_id,
            ledger_type=ledger_type,
            group_id=f"{payment.group_id}_{ledger_type.value}",
            op_type=payment.op_type,
            timestamp=datetime.now(tz=UTC),
            description=f"Lightning Fee: {payment.fee_msat / 1000:,.0f} sats to {payment.destination_p}",
            debit=ExpenseAccount(
                name="Fee Expenses Lightning",
                sub=node_name,  # This is paid from the node
            ),
            debit_unit=Currency.MSATS,
            debit_amount=payment.fee_msat,
            debit_conv=lightning_fee_conv,
            credit=AssetAccount(
                name="Treasury Lightning",
                sub=node_name,  # This is the SERVER
            ),
            credit_unit=Currency.MSATS,
            credit_amount=payment.fee_msat,
            credit_conv=lightning_fee_conv,
            link=payment.link,
        )
        await fee_ledger_entry_sats.save()
        ledger_entries_list.append(fee_ledger_entry_sats)

    return ledger_entries_list

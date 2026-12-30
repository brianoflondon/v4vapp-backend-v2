"""Apply an incoming receipt to a customer's negative balances before anything else.

A Hive or HBD deposit is already on the customer card when this runs. Enough of
it is kept to clear negative Hive, HBD, and sats. Only the surplus is sent back,
and the invoice or conversion that would have followed does not run.

Incoming Lightning sats are not on the customer card yet. The debt portion is
credited to the customer, and only the surplus continues to the usual payout.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_DOWN, Decimal

from nectar.amount import Amount

from v4vapp_backend_v2.accounting.account_balances import keepsats_balance
from v4vapp_backend_v2.accounting.ledger_account_classes import LiabilityAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.actions.tracked_models import TrackedBaseModel
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.crypto_conversion import (
    CryptoConv,
    CryptoConversion,
    PricingUnavailableError,
)
from v4vapp_backend_v2.helpers.crypto_prices import QuoteResponse
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_all import OpAllTransfers
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.models.invoice_models import Invoice
from v4vapp_backend_v2.process.hive_notification import reply_with_hive

HIVE_QUANTUM = Decimal("0.001")
MSATS_QUANTUM = Decimal(1)
# A sats debt smaller than this is dust against a Hive or HBD receipt.
DUST_MSATS = Decimal(1000)

_CLEAR_ORDER = (Currency.HBD, Currency.HIVE, Currency.MSATS)


@dataclass(frozen=True)
class DebtClear:
    """One negative balance a receipt pays down."""

    unit: Currency
    native_amount: Decimal
    cost: Decimal


@dataclass(frozen=True)
class SettlementPlan:
    """How much of a receipt stays, and how much may continue or be returned."""

    handled: bool
    retained: Decimal
    leftover: Decimal
    clears: tuple[DebtClear, ...] = ()
    # A real cross-currency debt could not be priced. Keep the whole receipt.
    unpriced: bool = False


def _quantum(unit: Currency) -> Decimal:
    if unit == Currency.MSATS:
        return MSATS_QUANTUM
    return HIVE_QUANTUM


def _ceil(amount: Decimal, quantum: Decimal) -> Decimal:
    if amount <= 0:
        return Decimal(0)
    return amount.quantize(quantum, rounding=ROUND_CEILING)


def _floor(amount: Decimal, quantum: Decimal) -> Decimal:
    if amount <= 0:
        return Decimal(0)
    return amount.quantize(quantum, rounding=ROUND_DOWN)


def _native_is_dust(unit: Currency, amount: Decimal) -> bool:
    if amount <= 0:
        return True
    if unit == Currency.MSATS:
        return amount < DUST_MSATS
    return amount < HIVE_QUANTUM


def _has_material_debt(
    *,
    receipt: Decimal,
    receipt_unit: Currency,
    hive: Decimal,
    hbd: Decimal,
    msats: Decimal,
    receipt_on_card: bool,
) -> bool:
    """True when a balance is large enough, in its own unit, to act on."""
    balances = {Currency.HIVE: hive, Currency.HBD: hbd, Currency.MSATS: msats}
    pre_same = balances[receipt_unit] - receipt if receipt_on_card else balances[receipt_unit]
    if pre_same <= -_quantum(receipt_unit):
        return True
    for unit, balance in balances.items():
        if unit == receipt_unit:
            continue
        debt = max(Decimal(0), -balance)
        if debt > 0 and not _native_is_dust(unit, debt):
            return True
    return False


def plan_debt_settlement(
    *,
    receipt: Decimal,
    receipt_unit: Currency,
    hive: Decimal,
    hbd: Decimal,
    msats: Decimal,
    receipt_on_card: bool,
    cross_cost: dict[Currency, Decimal | None],
) -> SettlementPlan:
    """Split a receipt into the part that clears debt and the surplus.

    ``hive``, ``hbd``, and ``msats`` are the customer balances at the moment of
    the check. For a Hive or HBD deposit, ``receipt_on_card`` is true because
    that deposit is already included. For Lightning it is false.

    ``cross_cost`` maps each other-currency debt to its price in the receipt
    unit. ``None`` means the price is unavailable. Debts whose price is below
    one quantum of the receipt are ignored, so a 1 msat balance does not stop
    an HBD payment.
    """
    nothing = SettlementPlan(handled=False, retained=Decimal(0), leftover=receipt)
    if receipt <= 0 or receipt_unit not in {Currency.HIVE, Currency.HBD, Currency.MSATS}:
        return nothing

    balances = {
        Currency.HIVE: hive,
        Currency.HBD: hbd,
        Currency.MSATS: msats,
    }
    quantum = _quantum(receipt_unit)
    pre_same = balances[receipt_unit] - receipt if receipt_on_card else balances[receipt_unit]
    debt_same = max(Decimal(0), -pre_same)

    available = receipt
    clears: list[DebtClear] = []
    if debt_same >= quantum:
        keep = min(available, _ceil(debt_same, quantum))
        native = min(debt_same, keep)
        clears.append(DebtClear(unit=receipt_unit, native_amount=native, cost=keep))
        available -= keep

    unpriced = False
    order = [receipt_unit]
    for unit in _CLEAR_ORDER:
        if unit not in order:
            order.append(unit)
    for unit in order:
        if unit == receipt_unit:
            continue
        debt_native = max(Decimal(0), -balances[unit])
        if debt_native <= 0 or _native_is_dust(unit, debt_native):
            continue
        if available < quantum:
            unpriced = unpriced or cross_cost.get(unit) is None
            continue
        if unit not in cross_cost or cross_cost[unit] is None:
            unpriced = True
            continue
        full_cost = cross_cost[unit]
        assert full_cost is not None
        if full_cost < quantum:
            continue
        spend = min(available, _ceil(full_cost, quantum))
        if spend >= full_cost:
            native = debt_native
        else:
            native = _floor(debt_native * spend / full_cost, _quantum(unit))
            if native <= 0:
                continue
        clears.append(DebtClear(unit=unit, native_amount=native, cost=spend))
        available -= spend

    retained = receipt - available
    if unpriced:
        return SettlementPlan(
            handled=True,
            retained=receipt,
            leftover=Decimal(0),
            clears=tuple(clear for clear in clears if clear.unit == receipt_unit),
            unpriced=True,
        )
    if retained < quantum:
        return nothing
    leftover = _floor(available, quantum)
    if leftover < quantum:
        leftover = Decimal(0)
        retained = receipt
    return SettlementPlan(
        handled=True,
        retained=retained,
        leftover=leftover,
        clears=tuple(clears),
    )


def _format_amount(amount: Decimal, unit: Currency) -> str:
    if unit == Currency.MSATS:
        return f"{amount / Decimal(1000):,.3f} sats"
    return f"{amount:.3f} {unit.value.upper()}"


def _debt_kept_text(retained: Decimal, leftover: Decimal, unit: Currency) -> str:
    """Customer-facing note for a receipt that paid down a negative balance."""
    text = f"Kept {_format_amount(retained, unit)} to clear a negative balance."
    if leftover >= HIVE_QUANTUM:
        text += f" Returning {_format_amount(leftover, unit)}."
    return text


def _unpriced_hold_text(amount: Decimal, unit: Currency) -> str:
    """Note for a receipt held because another balance had no price."""
    return (
        f"Held {_format_amount(amount, unit)}. "
        "A negative balance could not be priced, so this deposit was not converted."
    )


async def _annotate_hive_deposit(tracked_op: OpAllTransfers, memo: str) -> None:
    """Replace the invoice text on the deposit row that is already saved.

    process_hive writes Customer Hive In before this recovery runs, so the
    card still shows the Lightning memo unless that row is updated. The same
    group id is the deposit, not a new debt journal.
    """
    group_id = str(getattr(tracked_op, "group_id", "") or "")
    if not group_id:
        return
    loaded = await LedgerEntry.load(group_id)
    if not isinstance(loaded, LedgerEntry):
        return
    if loaded.ledger_type is not LedgerType.CUSTOMER_HIVE_IN:
        return
    amount_str = str(getattr(tracked_op, "amount_str", "") or "")
    from_account = str(getattr(tracked_op, "from_account", "") or "")
    to_account = str(getattr(tracked_op, "to_account", "") or "")
    if amount_str and from_account and to_account:
        loaded.description = f"{memo} Deposit: {amount_str} from {from_account} to {to_account}."
    else:
        loaded.description = memo
    loaded.user_memo = memo
    await loaded.save(upsert=True)


async def _complete_lightning_debt_recovery(invoice: Invoice) -> None:
    """Close the Lightning payout flows when the receipt was used up."""
    short_id = str(getattr(invoice, "short_id", "") or "")
    try:
        from v4vapp_backend_v2.process.process_overwatch import Overwatch

        await Overwatch().complete_debt_recovery(
            str(getattr(invoice, "group_id", "") or ""),
            short_id,
            flow_name="lightning_debt_recovery",
        )
    except Exception:
        logger.exception(f"Could not complete the Lightning debt-recovery flow for {short_id}")


async def _record_hive_debt_recovery(tracked_op: OpAllTransfers, memo: str) -> None:
    """Note the recovery on the deposit and close the open Overwatch flows."""
    short_id = str(getattr(tracked_op, "short_id", "") or "")
    try:
        await _annotate_hive_deposit(tracked_op, memo)
    except Exception:
        logger.exception(f"Could not note debt recovery on {short_id}")
    try:
        from v4vapp_backend_v2.process.process_overwatch import Overwatch

        await Overwatch().complete_debt_recovery(
            str(getattr(tracked_op, "group_id", "") or ""),
            short_id,
        )
    except Exception:
        logger.exception(f"Could not complete the debt-recovery flow for {short_id}")


async def _customer_balances(cust_id: str) -> tuple[Decimal, Decimal, Decimal]:
    _net_msats, details = await keepsats_balance(
        cust_id=cust_id, line_items=False, notifications=False
    )
    return Decimal(details.hive), Decimal(details.hbd), Decimal(details.msats)


async def _quote_for(tracked_op: object) -> QuoteResponse | None:
    timestamp = getattr(tracked_op, "timestamp", None) or datetime.now(tz=UTC)
    try:
        quote = await TrackedBaseModel.nearest_quote(timestamp=timestamp)
    except Exception:
        logger.exception("No quote for negative-balance recovery")
        return None
    if quote is None or getattr(quote, "error", ""):
        return None
    return quote


def _cross_costs(
    *,
    receipt_unit: Currency,
    hive: Decimal,
    hbd: Decimal,
    msats: Decimal,
    quote: QuoteResponse | None,
) -> dict[Currency, Decimal | None]:
    """Price each negative balance other than the receipt currency."""
    debts = {
        Currency.HIVE: max(Decimal(0), -hive),
        Currency.HBD: max(Decimal(0), -hbd),
        Currency.MSATS: max(Decimal(0), -msats),
    }
    costs: dict[Currency, Decimal | None] = {}
    for unit, native in debts.items():
        if unit == receipt_unit or native <= 0 or _native_is_dust(unit, native):
            continue
        if quote is None:
            costs[unit] = None
            continue
        try:
            priced = CryptoConversion(value=native, conv_from=unit, quote=quote)
        except PricingUnavailableError:
            costs[unit] = None
            continue
        cost = Decimal(getattr(priced, receipt_unit.value))
        costs[unit] = cost if cost > 0 else None
    return costs


async def _book_clear(
    *,
    tracked_op: object,
    cust_id: str,
    debit_sub: str,
    credit_sub: str,
    clear: DebtClear,
    receipt_unit: Currency,
    quote: QuoteResponse | None,
) -> None:
    """Move the kept slice from the receipt currency onto the debt currency."""
    if clear.unit == receipt_unit:
        # The Hive deposit is already on the card. Lightning sats are booked
        # by the caller when the whole retained amount stays as sats.
        if receipt_unit != Currency.MSATS:
            return
        if debit_sub == credit_sub:
            return
    group_id = f"{getattr(tracked_op, 'group_id', '')}_debt_{clear.unit.value}"
    if await LedgerEntry.load(group_id):
        return
    if clear.unit == Currency.MSATS and receipt_unit == Currency.MSATS:
        conv = CryptoConv(
            msats=clear.cost,
            sats=clear.cost / Decimal(1000),
            conv_from=Currency.MSATS,
            value=clear.cost,
            source="debt_set",
        )
    else:
        if quote is None:
            raise PricingUnavailableError("pricing temporarily unavailable")
        conversion = CryptoConversion(value=clear.cost, conv_from=receipt_unit, quote=quote)
        conv = conversion.conversion
    credit_amount = clear.native_amount
    entry = LedgerEntry(
        cust_id=cust_id,
        short_id=getattr(tracked_op, "short_id", ""),
        op_type=getattr(tracked_op, "op_type", "ledger_entry"),
        ledger_type=LedgerType.DEBT_SETTLE,
        group_id=group_id,
        timestamp=datetime.now(tz=UTC),
        description=(
            f"Clear negative {clear.unit.value.upper()} "
            f"{_format_amount(clear.native_amount, clear.unit)} "
            f"from {_format_amount(clear.cost, receipt_unit)} "
            f"§ {getattr(tracked_op, 'short_id', '')}"
        ),
        debit=LiabilityAccount(name="VSC Liability", sub=debit_sub),
        debit_unit=receipt_unit,
        debit_amount=clear.cost,
        debit_conv=conv,
        credit=LiabilityAccount(name="VSC Liability", sub=credit_sub),
        credit_unit=clear.unit,
        credit_amount=credit_amount,
        credit_conv=conv,
        link=getattr(tracked_op, "link", "") or "",
    )
    await entry.save()


async def recover_negative_balance_from_hive_receipt(
    tracked_op: OpAllTransfers, nobroadcast: bool = False
) -> bool:
    """Keep a Hive or HBD deposit against debt and send only the surplus back.

    Returns True when normal follow-on processing must stop.
    """
    if not isinstance(tracked_op, OpAllTransfers):
        return False
    amount = getattr(tracked_op, "amount", None)
    if amount is None:
        return False
    symbol = str(getattr(amount, "symbol", "") or "").upper()
    if symbol not in {"HIVE", "HBD"}:
        return False
    cust_id = str(getattr(tracked_op, "cust_id", "") or "")
    server_id = InternalConfig().server_id
    if not cust_id or cust_id in {server_id, "v4vapp.sus"}:
        return False

    receipt = Decimal(str(amount.amount_decimal))
    receipt_unit = Currency(symbol.lower())
    hive, hbd, msats = await _customer_balances(cust_id)
    if not _has_material_debt(
        receipt=receipt,
        receipt_unit=receipt_unit,
        hive=hive,
        hbd=hbd,
        msats=msats,
        receipt_on_card=True,
    ):
        return False
    quote = await _quote_for(tracked_op)
    plan = plan_debt_settlement(
        receipt=receipt,
        receipt_unit=receipt_unit,
        hive=hive,
        hbd=hbd,
        msats=msats,
        receipt_on_card=True,
        cross_cost=_cross_costs(
            receipt_unit=receipt_unit, hive=hive, hbd=hbd, msats=msats, quote=quote
        ),
    )
    if not plan.handled:
        return False

    for clear in plan.clears:
        if clear.unit == receipt_unit:
            # Customer Hive In already credited this deposit. Booking it again
            # would double-count. An unpriced Hive, HBD, or sats debt is not in
            # this list: it has no price to journal, so the receipt stays put.
            continue
        await _book_clear(
            tracked_op=tracked_op,
            cust_id=cust_id,
            debit_sub=cust_id,
            credit_sub=cust_id,
            clear=clear,
            receipt_unit=receipt_unit,
            quote=quote,
        )

    if plan.unpriced:
        memo = _unpriced_hold_text(plan.retained, receipt_unit)
        log_text = f"{memo} {cust_id}"
    else:
        memo = _debt_kept_text(plan.retained, plan.leftover, receipt_unit)
        log_text = (
            f"Kept {_format_amount(plan.retained, receipt_unit)} from {cust_id} "
            f"to clear a negative balance. "
            f"Returning {_format_amount(plan.leftover, receipt_unit)}."
        )
    await _record_hive_debt_recovery(tracked_op, memo)
    logger.warning(
        f"{log_text} § {tracked_op.short_id}",
        extra={"notification": True, **getattr(tracked_op, "log_extra", {})},
    )
    if plan.leftover < HIVE_QUANTUM or plan.leftover >= receipt:
        return True

    details = HiveReturnDetails(
        tracked_op=tracked_op,
        original_memo=str(getattr(tracked_op, "d_memo", "") or ""),
        action=ReturnAction.CHANGE,
        reason_str=f"Recovering previous overpayment. {memo}",
        amount=AmountPyd(amount=Amount(f"{plan.leftover:.3f} {symbol}")),
        pay_to_cust_id=cust_id,
        nobroadcast=nobroadcast,
    )
    await reply_with_hive(details=details, nobroadcast=nobroadcast)
    return True


async def recover_negative_balance_from_lightning(invoice: Invoice) -> int | None:
    """Use incoming Lightning millisatoshis to clear debt before any payout.

    Returns None when the customer has nothing material to clear. Returns the
    surplus millisatoshis otherwise. Zero means the receipt was used up and
    the caller must not convert it or pass it on.
    """
    cust_id = str(invoice.cust_id or "")
    server_id = InternalConfig().server_id
    if not cust_id or cust_id in {server_id, "v4vapp.sus"}:
        return None
    receipt = Decimal(int(invoice.value_msat or 0))
    if receipt <= 0:
        return None

    hive, hbd, msats = await _customer_balances(cust_id)
    if not _has_material_debt(
        receipt=receipt,
        receipt_unit=Currency.MSATS,
        hive=hive,
        hbd=hbd,
        msats=msats,
        receipt_on_card=False,
    ):
        return None
    quote = await _quote_for(invoice)
    plan = plan_debt_settlement(
        receipt=receipt,
        receipt_unit=Currency.MSATS,
        hive=hive,
        hbd=hbd,
        msats=msats,
        receipt_on_card=False,
        cross_cost=_cross_costs(
            receipt_unit=Currency.MSATS, hive=hive, hbd=hbd, msats=msats, quote=quote
        ),
    )
    if not plan.handled:
        return None

    if plan.unpriced:
        # Deposit Lightning credited the server, not the customer. A missing
        # price drops every partial clear. Move the whole receipt from the
        # server onto the customer as sats and stop. That is the one customer
        # credit for this deposit, and it is not a payout.
        await _book_clear(
            tracked_op=invoice,
            cust_id=cust_id,
            debit_sub=server_id,
            credit_sub=cust_id,
            clear=DebtClear(unit=Currency.MSATS, native_amount=receipt, cost=receipt),
            receipt_unit=Currency.MSATS,
            quote=quote,
        )
        logger.warning(
            f"Lightning receipt {invoice.short_id} kept as sats for {cust_id}; "
            "a negative Hive or HBD balance could not be priced",
            extra={"notification": True, **invoice.log_extra},
        )
        await _complete_lightning_debt_recovery(invoice)
        return 0

    for clear in plan.clears:
        await _book_clear(
            tracked_op=invoice,
            cust_id=cust_id,
            debit_sub=server_id,
            credit_sub=cust_id,
            clear=clear,
            receipt_unit=Currency.MSATS,
            quote=quote,
        )
    logger.warning(
        f"Kept {_format_amount(plan.retained, Currency.MSATS)} from Lightning "
        f"for {cust_id} to clear a negative balance. "
        f"{_format_amount(plan.leftover, Currency.MSATS)} continues. § {invoice.short_id}",
        extra={"notification": True, **invoice.log_extra},
    )
    if plan.leftover <= 0:
        await _complete_lightning_debt_recovery(invoice)
    return int(plan.leftover)

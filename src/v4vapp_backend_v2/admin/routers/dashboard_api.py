"""
Dashboard API Router

Provides JSON endpoints for progressive loading of admin dashboard sections.
Each endpoint returns data for a specific dashboard section, allowing the
browser to fetch them in parallel and render as they arrive.
"""

import asyncio
import json
from asyncio import TaskGroup
from datetime import UTC, datetime
from decimal import ROUND_FLOOR, ROUND_HALF_UP, Decimal
from typing import Any

from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from v4vapp_backend_v2.accounting.account_balances import one_account_balance
from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount
from v4vapp_backend_v2.accounting.ledger_checkpoints import (
    PeriodType,
    latest_period_create_checkpoint,
)
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.accounting.profit_and_loss import generate_profit_and_loss_report
from v4vapp_backend_v2.accounting.sanity_checks import (
    SanityCheckResult,
    SanityCheckResults,
    log_all_sanity_checks,
)
from v4vapp_backend_v2.accounting.trading_pnl import generate_trading_pnl_report
from v4vapp_backend_v2.admin.routers.transaction_reports import load_recent_report_cards
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.exchange_process import (
    ManualNetRefusal,
    automatic_trading_state,
    development_mode,
    execute_manual_net_trade,
)
from v4vapp_backend_v2.conversion.exchange_protocol import (
    SATS_PER_BTC,
    ExchangeConnectionError,
    format_base_asset,
    format_quote_asset,
    get_exchange_adapter,
)
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    UNNETTED_PAIR_NOTE,
    PendingRebalance,
    RebalanceResult,
    customer_hive_btc,
)
from v4vapp_backend_v2.dash.amounts import DUFFS_PER_DASH
from v4vapp_backend_v2.dash.settings import dash_connection
from v4vapp_backend_v2.database.db_tools import convert_decimal128_to_decimal
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive.hive_extras import account_hive_balances_async, get_transfer_cust_id
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction
from v4vapp_backend_v2.magi.magi_balances import get_magi_btc_balance_by_account
from v4vapp_backend_v2.models.lnd_balance_models import NodeBalances
from v4vapp_backend_v2.process.process_dash import treasury_sub

router = APIRouter()


def _msat_to_sats_int(msat_val) -> int | None:
    try:
        return int(
            (Decimal(msat_val) / Decimal(1000)).quantize(Decimal(1), rounding=ROUND_HALF_UP)
        )
    except Exception:
        return None


def _fmt_sats(n) -> str:
    try:
        return f"{int(n):,}"
    except Exception:
        return "N/A"


@router.get("/hive-balances")
async def dashboard_hive_balances() -> JSONResponse:
    """Fetch Hive balances for all highlight_users."""
    highlight_users = InternalConfig().config.admin_config.highlight_users

    async def _safe_balance(acc: str):
        try:
            balances = await account_hive_balances_async(acc)
            return balances
        except Exception as e:
            logger.warning(
                f"Hive balance for {acc} failed: {e}",
                extra={"notification": False},
            )
            return {"error": str(e)}

    tasks = {}
    async with TaskGroup() as tg:
        for acc in highlight_users:
            tasks[acc] = tg.create_task(_safe_balance(acc))

    balances = {}
    for acc, task in tasks.items():
        try:
            result = task.result()
            if "error" in result:
                balances[acc] = result
            else:
                balances[acc] = {
                    "HIVE_fmt": result.get("HIVE_fmt", "0.000"),
                    "HBD_fmt": result.get("HBD_fmt", "0.000"),
                }
        except Exception as e:
            balances[acc] = {"error": str(e)}

    return JSONResponse({"balances": balances})


@router.get("/magi-balances")
async def dashboard_magi_balances() -> JSONResponse:
    """
    Fetch Magi Sats balances for all highlight_users.
    """

    async def _safe_magi_balance(acc: str) -> dict[str, str] | None:
        try:
            balance = await get_magi_btc_balance_by_account(acc)
            if balance.error:
                return {"error": balance.error}

            return {
                "Magi Sats": f"{int(balance.balance_sats):,}",
            }
        except Exception as e:
            logger.warning(
                f"Magi balance for {acc} failed: {e}",
                extra={"notification": False},
            )
            return {"error": str(e)}

    highlight_users = InternalConfig().config.admin_config.highlight_users
    tasks = {}
    async with TaskGroup() as tg:
        for acc in highlight_users:
            tasks[acc] = tg.create_task(_safe_magi_balance(acc))

    balances = {}
    for acc, task in tasks.items():
        try:
            balances[acc] = task.result()
        except Exception as e:
            logger.warning(
                f"Magi balance task for {acc} failed: {e}",
                extra={"notification": False},
            )
            balances[acc] = {"error": str(e)}

    return JSONResponse({"balances": balances})


async def magi_exchange_rows() -> list[dict[str, str | None]]:
    """HIVE, HBD, and Magi sats for each account on the Magi exchange provider."""
    accounts = list(InternalConfig().config.exchange_config.magi.hive_accounts)

    async def _one(account: str) -> dict[str, str | None]:
        row: dict[str, str | None] = {
            "account": account,
            "HIVE": "N/A",
            "HBD": "N/A",
            "SATS": "N/A",
            "error": None,
        }
        errors: list[str] = []
        try:
            balances = await account_hive_balances_async(account)
            row["HIVE"] = str(balances.get("HIVE_fmt", "0.000"))
            row["HBD"] = str(balances.get("HBD_fmt", "0.000"))
        except Exception as exc:
            logger.warning(
                f"Magi exchange Hive balance for {account} failed: {exc}",
                extra={"notification": False},
            )
            errors.append(str(exc))
        try:
            magi_balance = await get_magi_btc_balance_by_account(account)
            if magi_balance.error:
                errors.append(magi_balance.error)
            else:
                row["SATS"] = f"{int(magi_balance.balance_sats):,}"
        except Exception as exc:
            logger.warning(
                f"Magi exchange sats for {account} failed: {exc}",
                extra={"notification": False},
            )
            errors.append(str(exc))
        if errors:
            row["error"] = "; ".join(errors)
        return row

    if not accounts:
        return []
    async with TaskGroup() as tg:
        tasks = [tg.create_task(_one(account)) for account in accounts]
    return [task.result() for task in tasks]


@router.get("/lnd-info")
async def dashboard_lnd_info() -> JSONResponse:
    """Fetch LND node balances and ledger details."""
    node_name = InternalConfig().node_name
    nb = NodeBalances(node=node_name)

    # @async_time_decorator
    async def _safe_fetch(nb_obj):
        try:
            await nb_obj.fetch_balances()
        except Exception as e:
            logger.warning(f"LND fetch failed: {e}", extra={"notification": False})
        return nb_obj

    # @async_time_decorator
    async def _safe_ledger(asset: AssetAccount):
        try:
            await latest_period_create_checkpoint(account=asset, period_type=PeriodType.DAILY)
            return await one_account_balance(account=asset, as_of_date=datetime.now(UTC))
        except Exception as e:
            logger.warning(f"Ledger lookup failed: {e}", extra={"notification": False})
            return None

    async with TaskGroup() as tg:
        fetch_task = tg.create_task(_safe_fetch(nb))
        ext_task = tg.create_task(
            _safe_ledger(AssetAccount(name="External Lightning Payments", sub=node_name))
        )
        treasury_task = tg.create_task(
            _safe_ledger(AssetAccount(name="Treasury Lightning", sub=node_name))
        )

    await fetch_task
    ext_details = ext_task.result()
    treasury_details = treasury_task.result()

    info = {
        "node": node_name,
        "node_balance_fmt": "N/A",
        "external_sats_fmt": "N/A",
        "treasury_sats_fmt": "N/A",
        "delta_fmt": "N/A",
    }

    try:
        node_sats = None
        if nb.channel and nb.channel.local_balance:
            node_sats = int(nb.channel.local_balance.sat)
            info["node_balance_fmt"] = _fmt_sats(node_sats)

        ext_msat = (
            int(ext_details.msats) if ext_details and ext_details.msats is not None else None
        )
        treasury_msat = (
            int(treasury_details.msats)
            if treasury_details and treasury_details.msats is not None
            else None
        )

        if ext_msat is not None:
            ext_sats = _msat_to_sats_int(ext_msat)
            info["external_sats_fmt"] = _fmt_sats(ext_sats)
        if treasury_msat is not None:
            treasury_sats = _msat_to_sats_int(treasury_msat)
            info["treasury_sats_fmt"] = _fmt_sats(treasury_sats)

        node_msat = node_sats * 1000 if node_sats is not None else None
        if node_msat is not None and ext_msat is not None and treasury_msat is not None:
            delta_msat = node_msat - (ext_msat + treasury_msat)
            info["delta_fmt"] = f"{delta_msat / Decimal(1000):,.3f}"
    except Exception as e:
        logger.warning(f"LND info computation failed: {e}", extra={"notification": False})

    return JSONResponse({"lnd_info": info})


@router.get("/exchange-balances")
async def dashboard_exchange_balances() -> JSONResponse:
    """Binance wallet snapshot plus Treasury Dash ledger balance."""
    info: dict[str, Any] = {
        "BTC": "N/A",
        "HIVE": "N/A",
        "DASH": "N/A",
        "SATS": "N/A",
        "USDT": "N/A",
        "treasury_dash": "N/A",
        "treasury_dash_sub": "",
        "error": None,
    }
    try:
        adapter = get_exchange_adapter()
        balances = adapter.get_balances(["BTC", "HIVE", "DASH", "USDT"])
        info["BTC"] = f"{float(balances.get('BTC', 0)):.8f}"
        info["HIVE"] = f"{float(balances.get('HIVE', 0)):,.3f}"
        info["DASH"] = f"{float(balances.get('DASH', 0)):,.3f}"
        info["USDT"] = f"{float(balances.get('USDT', 0)):,.2f}"
        info["SATS"] = f"{int(balances.get('SATS', 0)):,}"
    except ExchangeConnectionError as e:
        info["error"] = str(e)
    except Exception as e:
        logger.warning(f"Exchange balances failed: {e}", extra={"notification": False})
        info["error"] = str(e)

    try:
        conn = dash_connection()
        sub = treasury_sub(conn.network if conn else None)
        info["treasury_dash_sub"] = sub
        details = await one_account_balance(
            account=AssetAccount(name="Treasury Dash", sub=sub),
            as_of_date=datetime.now(UTC),
        )
        dash_amt = getattr(details, "dash", None) if details else None
        if dash_amt is None and details and getattr(details, "duffs", None):
            dash_amt = details.duffs / DUFFS_PER_DASH
        if dash_amt is not None:
            info["treasury_dash"] = f"{float(dash_amt):,.3f}"
    except Exception as e:
        logger.warning(f"Treasury Dash lookup failed: {e}", extra={"notification": False})

    try:
        info["magi"] = await magi_exchange_rows()
    except Exception as e:
        logger.warning(f"Magi exchange balances failed: {e}", extra={"notification": False})
        info["magi"] = [
            {"account": "", "HIVE": "N/A", "HBD": "N/A", "SATS": "N/A", "error": str(e)}
        ]

    return JSONResponse({"exchange": info})


@router.get("/financial-summary")
async def dashboard_financial_summary() -> JSONResponse:
    """Fetch P&L and Trading PnL summaries in parallel."""
    profit_loss_usd = None
    trading_pnl_usd = None

    async def _safe_pl():
        try:
            report = await generate_profit_and_loss_report()
            report = convert_decimal128_to_decimal(report)
            return float(report.get("Net Income", {}).get("Total", {}).get("usd", 0))
        except Exception as e:
            logger.warning(f"P&L failed: {e}", extra={"notification": False})
            return None

    async def _safe_trading():
        try:
            report = await generate_trading_pnl_report()
            report = convert_decimal128_to_decimal(report)
            return float(report.get("totals", {}).get("total_trading_pnl_usd", 0))
        except Exception as e:
            logger.warning(f"Trading PnL failed: {e}", extra={"notification": False})
            return None

    async with TaskGroup() as tg:
        pl_task = tg.create_task(_safe_pl())
        tp_task = tg.create_task(_safe_trading())

    profit_loss_usd = pl_task.result()
    trading_pnl_usd = tp_task.result()

    return JSONResponse(
        {
            "profit_loss_usd": profit_loss_usd,
            "trading_pnl_usd": trading_pnl_usd,
        }
    )


@router.get("/sanity")
async def dashboard_sanity() -> JSONResponse:
    """Fetch sanity check results and pending transactions."""
    try:
        async with asyncio.timeout(20):
            async with TaskGroup() as tg:
                sanity_task = tg.create_task(
                    log_all_sanity_checks(
                        local_logger=logger,
                        log_only_failures=True,
                        notification=False,
                        cache_failures=True,
                    )
                )
                pending_task = tg.create_task(PendingTransaction.list_all_str())

        sanity_results: SanityCheckResults = sanity_task.result()
        pending_transactions = pending_task.result()
    except Exception as e:
        logger.exception(
            f"dashboard_sanity endpoint failed to gather data: {e}",
            extra={"notification": False},
        )
        failure_result = SanityCheckResult(
            name="dashboard_sanity",
            is_valid=False,
            details=f"Failed to load sanity data: {e}",
        )
        sanity_results = SanityCheckResults(
            passed=[],
            failed=[("dashboard_sanity", failure_result)],
            results=[("dashboard_sanity", failure_result)],
        )
        pending_transactions = []

    # Determine server balance check status
    server_balance_check = {"status": "unknown", "icon": "❓"}

    # Check if hive balance sanity passed/failed
    try:
        if "server_account_hive_balances" in [name for name, _ in sanity_results.failed]:
            server_balance_check = {"status": "mismatch", "icon": "❌"}
        else:
            server_balance_check = {"status": "match", "icon": "✅"}
    except Exception:
        server_balance_check = {"status": "error", "icon": "⚠️"}

    # Serialize sanity results
    results_data = []
    for name, result in sanity_results.results:
        results_data.append(
            {
                "name": name,
                "is_valid": result.is_valid,
                "details": result.details,
            }
        )

    failed_data = []
    for name, result in sanity_results.failed:
        failed_data.append(
            {
                "name": name,
                "details": result.details,
            }
        )

    return JSONResponse(
        {
            "server_balance_check": server_balance_check,
            "sanity_results": results_data,
            "sanity_failed": failed_data,
            "pending_transactions": pending_transactions,
        }
    )


def _ratio_pct(amount: Decimal, minimum: Decimal) -> Decimal | None:
    """Percent of a minimum already accumulated. None when that minimum is unset."""
    if minimum <= 0:
        return None
    if amount <= 0:
        return Decimal(0)
    return (amount / minimum) * Decimal(100)


def _binding_pct(record: PendingRebalance) -> Decimal:
    """Progress toward execution. Both minimums must be met, so the smaller one binds."""
    measured = [
        pct
        for pct in (
            _ratio_pct(record.pending_qty, record.min_qty_threshold),
            _ratio_pct(record.pending_quote_value, record.min_notional_threshold),
        )
        if pct is not None
    ]
    if not measured:
        return Decimal(100) if record.pending_qty > 0 else Decimal(0)
    return min(measured)


def _pct_number(value: Decimal | None) -> float | None:
    if value is None:
        return None
    return round(float(value), 1)


def _needs_text(record: PendingRebalance) -> str:
    can_execute, reason = record.can_execute()
    if can_execute:
        return "Ready to execute"
    if record.pending_qty <= 0:
        return "Nothing accumulated"
    shortfalls: list[str] = []
    if record.min_qty_threshold > 0 and record.pending_qty < record.min_qty_threshold:
        shortfalls.append(
            format_base_asset(record.min_qty_threshold - record.pending_qty, record.base_asset)
        )
    if (
        record.min_notional_threshold > 0
        and record.pending_quote_value < record.min_notional_threshold
    ):
        shortfalls.append(
            format_quote_asset(
                record.min_notional_threshold - record.pending_quote_value,
                record.quote_asset,
            )
        )
    if shortfalls:
        return "Needs " + " and ".join(shortfalls)
    return reason


# Conversion rows share the pending rebalance short id and carry the customer account
# plus the amount that was added to the buy or sell.
_ORDER_LEDGER_RANK = {
    LedgerType.CONV_HIVE_TO_KEEPSATS: 0,
    LedgerType.CONV_KEEPSATS_TO_HIVE: 0,
    LedgerType.CONV_DASH_TO_SATS: 0,
    LedgerType.CONV_CUSTOMER: 1,
}
_HIVE_UNITS = {Currency.HIVE, Currency.HBD, Currency.DASH, Currency.DUFFS}


def _format_order_amount(amount: Decimal, unit: Currency) -> str:
    if unit == Currency.MSATS:
        sats = (amount / Decimal(1000)).quantize(Decimal(1), rounding=ROUND_HALF_UP)
        return f"{int(sats):,} sats"
    if unit == Currency.SATS:
        return f"{int(amount):,} sats"
    if unit == Currency.DUFFS:
        return f"{amount / DUFFS_PER_DASH:,.3f} DASH"
    if unit in (Currency.HIVE, Currency.HBD, Currency.DASH):
        return f"{amount:,.3f} {unit.value.upper()}"
    return f"{amount} {unit.value}"


def _ledger_order_amount(entry: LedgerEntry) -> tuple[Decimal, Currency]:
    """Amount of the customer order that was added to this rebalance."""
    if entry.ledger_type == LedgerType.CONV_HIVE_TO_KEEPSATS:
        return entry.credit_amount, entry.credit_unit
    if entry.ledger_type in (LedgerType.CONV_KEEPSATS_TO_HIVE, LedgerType.CONV_DASH_TO_SATS):
        return entry.debit_amount, entry.debit_unit
    for amount, unit in (
        (entry.debit_amount, entry.debit_unit),
        (entry.credit_amount, entry.credit_unit),
    ):
        if unit in _HIVE_UNITS and amount:
            return amount, unit
    if entry.debit_unit in (Currency.MSATS, Currency.SATS) and entry.debit_amount:
        return entry.debit_amount, entry.debit_unit
    return entry.credit_amount, entry.credit_unit


def _ledger_account(entry: LedgerEntry) -> str:
    for value in (entry.cust_id, entry.cust_id_to, entry.cust_id_from):
        text = str(value or "").strip()
        if text:
            return text
    return ""


def choose_order_entry(entries: list[LedgerEntry]) -> LedgerEntry | None:
    """Prefer the conversion row over the later customer deposit for the same short id."""
    ranked = [
        entry
        for entry in entries
        if entry.reversed is None and entry.ledger_type in _ORDER_LEDGER_RANK
    ]
    if not ranked:
        return None
    return min(ranked, key=lambda entry: _ORDER_LEDGER_RANK[entry.ledger_type])


def _as_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith(("Z", "z")):
            text = f"{text[:-1]}+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed


def _format_order_age(when: datetime | None, *, now: datetime | None = None) -> str:
    """Age of an order as hours and minutes, for example '2h 14m' or '45m'."""
    if when is None:
        return ""
    current = now or datetime.now(tz=UTC)
    if current.tzinfo is None:
        current = current.replace(tzinfo=UTC)
    minutes = int((current - when).total_seconds() // 60)
    if minutes < 1:
        return "<1m"
    hours, mins = divmod(minutes, 60)
    if hours == 0:
        return f"{mins}m"
    if mins == 0:
        return f"{hours}h"
    return f"{hours}h {mins}m"


def _format_sats_per_base(rate: Decimal, asset: str = "HIVE") -> str:
    if rate <= 0:
        return ""
    quantized = rate.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)
    text = f"{quantized:,.3f}".rstrip("0").rstrip(".")
    return f"{text} sats/{asset.upper()}"


def _format_sats_per_hive(rate: Decimal) -> str:
    return _format_sats_per_base(rate, "HIVE")


def _format_average_rate(
    qty: Decimal, quote_value: Decimal, quote_asset: str, base_asset: str
) -> str:
    """Quantity-weighted sats per base, shown to one decimal place."""
    if qty <= 0 or quote_value <= 0 or quote_asset.upper() != "BTC":
        return ""
    rate = (quote_value / qty) * SATS_PER_BTC
    quantized = rate.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return f"{quantized:,.1f} sats/{base_asset.upper()}"


def _decimal_or_zero(value: Any) -> Decimal:
    if value is None or value == "":
        return Decimal(0)
    try:
        return Decimal(str(value))
    except Exception:
        return Decimal(0)


def _conv_sats_per_hive(entry: LedgerEntry) -> Decimal:
    """Sats per HIVE from the quote stored on the conversion that booked this order."""
    for conv in (entry.debit_conv, entry.credit_conv):
        if conv is not None and conv.sats_hive > 0:
            return conv.sats_hive
    return Decimal(0)


def _format_whole_sats(sats: Decimal) -> str:
    if sats <= 0:
        return ""
    whole = sats.quantize(Decimal(1), rounding=ROUND_HALF_UP)
    return f"{int(whole):,} sats"


def _order_detail(
    *,
    account: str,
    value_fmt: str,
    when: datetime | None,
    sats_per_hive: Decimal,
    hive_qty: Decimal = Decimal(0),
    sats: Decimal = Decimal(0),
    now: datetime | None = None,
    rate_asset: str = "HIVE",
) -> dict[str, str]:
    whole = sats.quantize(Decimal(1), rounding=ROUND_HALF_UP) if sats > 0 else Decimal(0)
    return {
        "account": account,
        "value_fmt": value_fmt,
        "age": _format_order_age(when, now=now),
        "rate_fmt": _format_sats_per_base(sats_per_hive, rate_asset),
        "sats_per_hive": f"{sats_per_hive}" if sats_per_hive > 0 else "",
        "hive_qty": f"{hive_qty}" if hive_qty > 0 else "",
        "sats": f"{int(whole)}" if whole > 0 else "",
        "sats_fmt": _format_whole_sats(sats),
    }


def _ledger_sats(entry: LedgerEntry) -> Decimal:
    """Sats the customer paid or received, from the other leg of the conversion."""
    for amount, unit in (
        (entry.debit_amount, entry.debit_unit),
        (entry.credit_amount, entry.credit_unit),
    ):
        if not amount:
            continue
        if unit == Currency.MSATS:
            return amount / Decimal(1000)
        if unit == Currency.SATS:
            return amount
    for conv in (entry.debit_conv, entry.credit_conv):
        if conv is not None and conv.sats > 0:
            return conv.sats
    return Decimal(0)


def _entry_hive_qty(entry: LedgerEntry, amount: Decimal, unit: Currency) -> Decimal:
    """Base quantity of one order, for weighting the side's average rate.

    The field name is historical. A Dash order contributes Dash, not the
    Hive equivalent stored on the same conversion.
    """
    if unit in (Currency.DASH, Currency.DUFFS):
        for conv in (entry.debit_conv, entry.credit_conv):
            if conv is not None and conv.dash > 0:
                return conv.dash
        if unit == Currency.DASH and amount > 0:
            return amount
        if unit == Currency.DUFFS and amount > 0:
            return amount / DUFFS_PER_DASH
        return Decimal(0)
    for conv in (entry.debit_conv, entry.credit_conv):
        if conv is not None and conv.hive > 0:
            return conv.hive
    if unit == Currency.HIVE and amount > 0:
        return amount
    return Decimal(0)


def _order_rate(entry: LedgerEntry, unit: Currency) -> tuple[Decimal, str]:
    """Sats per base asset recorded on the conversion, and that asset's name."""
    if unit in (Currency.DASH, Currency.DUFFS):
        for conv in (entry.debit_conv, entry.credit_conv):
            if conv is not None and conv.sats_dash > 0:
                return conv.sats_dash, "DASH"
        return Decimal(0), "DASH"
    return _conv_sats_per_hive(entry), "HIVE"


def describe_ledger_order(entry: LedgerEntry, *, now: datetime | None = None) -> dict[str, str]:
    amount, unit = _ledger_order_amount(entry)
    value_fmt = _format_order_amount(amount, unit) if amount else ""
    sats = Decimal(0) if unit in (Currency.MSATS, Currency.SATS) else _ledger_sats(entry)
    rate, rate_asset = _order_rate(entry, unit)
    return _order_detail(
        account=_ledger_account(entry),
        value_fmt=value_fmt,
        when=_as_datetime(entry.timestamp),
        sats_per_hive=rate,
        hive_qty=_entry_hive_qty(entry, amount, unit),
        sats=sats,
        now=now,
        rate_asset=rate_asset,
    )


def _doc_sats_per_hive(doc: dict[str, Any]) -> Decimal:
    for key in ("conv", "debit_conv", "credit_conv"):
        conv = doc.get(key)
        if isinstance(conv, dict):
            rate = _decimal_or_zero(conv.get("sats_hive"))
            if rate > 0:
                return rate
    return Decimal(0)


def _doc_sats(doc: dict[str, Any]) -> Decimal:
    for key in ("conv", "debit_conv", "credit_conv"):
        conv = doc.get(key)
        if isinstance(conv, dict):
            sats = _decimal_or_zero(conv.get("sats"))
            if sats > 0:
                return sats
    return Decimal(0)


def _doc_hive_qty(doc: dict[str, Any]) -> Decimal:
    for key in ("conv", "debit_conv", "credit_conv"):
        conv = doc.get(key)
        if isinstance(conv, dict):
            hive = _decimal_or_zero(conv.get("hive"))
            if hive > 0:
                return hive
    amount = doc.get("amount")
    if isinstance(amount, dict) and str(amount.get("nai") or "") == "@@000000021":
        try:
            parsed = AmountPyd.model_validate(amount)
            if parsed.symbol == "HIVE" and parsed.amount_decimal > 0:
                return parsed.amount_decimal
        except Exception:
            return Decimal(0)
    return Decimal(0)


def describe_hive_op(doc: dict[str, Any], *, now: datetime | None = None) -> dict[str, str]:
    """Hive account and amount from a hive_ops document when no ledger row exists."""
    when = _as_datetime(doc.get("timestamp"))
    sats_per_hive = _doc_sats_per_hive(doc)
    op_type = str(doc.get("type") or doc.get("op_type") or "")
    if op_type == "custom_json":
        payload = doc.get("json") or {}
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception:
                payload = {}
        if not isinstance(payload, dict):
            payload = {}
        account = str(
            payload.get("from_account") or payload.get("to_account") or doc.get("cust_id") or ""
        )
        if payload.get("msats") is not None:
            value_fmt = _format_order_amount(Decimal(str(payload["msats"])), Currency.MSATS)
        elif payload.get("sats") is not None:
            value_fmt = _format_order_amount(Decimal(str(payload["sats"])), Currency.SATS)
        else:
            value_fmt = ""
        return _order_detail(
            account=account,
            value_fmt=value_fmt,
            when=when,
            sats_per_hive=sats_per_hive,
            hive_qty=_doc_hive_qty(doc),
            now=now,
        )

    value_fmt = ""
    amount = doc.get("amount")
    if isinstance(amount, dict) and amount.get("amount") is not None:
        try:
            parsed = AmountPyd.model_validate(amount)
            value_fmt = f"{parsed.amount_decimal:,.3f} {parsed.symbol}"
        except Exception:
            value_fmt = ""
    from_acc = str(doc.get("from") or "")
    to_acc = str(doc.get("to") or "")
    account = from_acc or to_acc
    if from_acc and to_acc:
        try:
            account = str(get_transfer_cust_id(from_acc, to_acc))
        except Exception:
            account = from_acc
    return _order_detail(
        account=account,
        value_fmt=value_fmt,
        when=when,
        sats_per_hive=sats_per_hive,
        hive_qty=_doc_hive_qty(doc),
        sats=_doc_sats(doc),
        now=now,
    )


def _orders_payload(
    transaction_ids: list[str],
    order_details: dict[str, dict[str, str]] | None,
) -> list[dict[str, str]]:
    details = order_details or {}
    orders: list[dict[str, str]] = []
    for short_id in transaction_ids:
        detail = details.get(short_id) or {}
        orders.append(
            {
                "short_id": short_id,
                "account": detail.get("account") or "",
                "value_fmt": detail.get("value_fmt") or "",
                "age": detail.get("age") or "",
                "rate_fmt": detail.get("rate_fmt") or "",
                "sats_per_hive": detail.get("sats_per_hive") or "",
                "hive_qty": detail.get("hive_qty") or "",
                "sats": detail.get("sats") or "",
                "sats_fmt": detail.get("sats_fmt") or "",
            }
        )
    return orders


def _customer_average_rate(
    orders: list[dict[str, str]], record: PendingRebalance, quote_value: Decimal
) -> str:
    rate = _orders_customer_rate(orders)
    if rate is not None and rate > 0:
        quantized = rate.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
        return f"{quantized:,.1f} sats/{record.base_asset.upper()}"
    return _format_average_rate(
        record.pending_qty,
        quote_value,
        record.quote_asset,
        record.base_asset,
    )


def _orders_customer_rate(orders: list[dict[str, str]]) -> Decimal | None:
    """Sats per HIVE across the orders, from the recorded sats and HIVE amounts."""
    if not orders:
        return None
    total_sats = Decimal(0)
    total_hive = Decimal(0)
    for order in orders:
        sats = _decimal_or_zero(order.get("sats"))
        hive_qty = _decimal_or_zero(order.get("hive_qty"))
        if sats <= 0 or hive_qty <= 0:
            return None
        total_sats += sats
        total_hive += hive_qty
    if total_hive <= 0:
        return None
    return total_sats / total_hive


def _orders_sats(orders: list[dict[str, str]]) -> Decimal | None:
    """Sum of the sats recorded on each customer order. None if any order lacks them."""
    if not orders:
        return None
    total = Decimal(0)
    for order in orders:
        sats = _decimal_or_zero(order.get("sats"))
        if sats <= 0:
            return None
        total += sats
    return total if total > 0 else None


def _customer_quote_btc(orders: list[dict[str, str]], pending_qty: Decimal) -> Decimal | None:
    """BTC value of the pending quantity at the customers' sats-per-HIVE rates.

    The saved exchange estimate can be the stale HIVEBTC last price. The order
    rate is the quote the customer actually received.
    """
    if pending_qty <= 0 or not orders:
        return None
    weighted = Decimal(0)
    weight = Decimal(0)
    bare_rates: list[Decimal] = []
    for order in orders:
        rate = _decimal_or_zero(order.get("sats_per_hive"))
        if rate <= 0:
            return None
        hive_qty = _decimal_or_zero(order.get("hive_qty"))
        if hive_qty > 0:
            weighted += hive_qty * rate
            weight += hive_qty
        else:
            bare_rates.append(rate)
    if weight > 0 and not bare_rates:
        rate = weighted / weight
    elif not weight and len(bare_rates) == 1 and len(orders) == 1:
        rate = bare_rates[0]
    else:
        return None
    return pending_qty * rate / SATS_PER_BTC


def _empty_side(direction: str, base_asset: str, quote_asset: str) -> dict[str, Any]:
    return {
        "present": False,
        "direction": direction,
        "pending_qty_fmt": format_base_asset(Decimal(0), base_asset),
        "pending_quote_fmt": format_quote_asset(Decimal(0), quote_asset),
        "min_qty_fmt": "—",
        "min_notional_fmt": "—",
        "qty_pct": None,
        "notional_pct": None,
        "progress_pct": 0.0,
        "transaction_count": 0,
        "transaction_ids": [],
        "orders": [],
        "avg_rate_fmt": "",
        "can_execute": False,
        "status": "No orders",
    }


def _side_payload(
    record: PendingRebalance,
    order_details: dict[str, dict[str, str]] | None = None,
) -> dict[str, Any]:
    can_execute, _reason = record.can_execute()
    transaction_ids = list(record.transaction_ids)
    orders = _orders_payload(transaction_ids, order_details)
    quote_value = record.pending_quote_value
    order_sats = _orders_sats(orders) if record.quote_asset.upper() == "BTC" else None
    quote_fmt = ""
    if order_sats is not None:
        quote_fmt = _format_whole_sats(order_sats)
        quote_value = order_sats / SATS_PER_BTC
    elif record.quote_asset.upper() == "BTC":
        customer_quote = _customer_quote_btc(orders, record.pending_qty)
        if customer_quote is not None:
            quote_value = customer_quote
    return {
        "present": True,
        "direction": record.direction.value,
        "pending_qty_fmt": format_base_asset(record.pending_qty, record.base_asset),
        "pending_quote_fmt": quote_fmt or format_quote_asset(quote_value, record.quote_asset),
        "min_qty_fmt": format_base_asset(record.min_qty_threshold, record.base_asset),
        "min_notional_fmt": format_quote_asset(record.min_notional_threshold, record.quote_asset),
        "qty_pct": _pct_number(_ratio_pct(record.pending_qty, record.min_qty_threshold)),
        "notional_pct": _pct_number(
            _ratio_pct(quote_value, record.min_notional_threshold)
        ),
        "progress_pct": _pct_number(_binding_pct(record)),
        "transaction_count": record.transaction_count,
        "transaction_ids": transaction_ids,
        "orders": orders,
        "avg_rate_fmt": _customer_average_rate(orders, record, quote_value),
        "can_execute": can_execute,
        "status": _needs_text(record),
    }


def _merged_side(records: list[PendingRebalance]) -> PendingRebalance | None:
    """Sum every pending document for one side of a pair."""
    if not records:
        return None
    if len(records) == 1:
        return records[0]
    latest = max(records, key=lambda record: record.updated_at)
    return PendingRebalance(
        base_asset=latest.base_asset,
        quote_asset=latest.quote_asset,
        direction=latest.direction,
        exchange=latest.exchange,
        pending_qty=sum((record.pending_qty for record in records), Decimal(0)),
        pending_quote_value=sum(
            (record.pending_quote_value for record in records),
            Decimal(0),
        ),
        min_qty_threshold=max(record.min_qty_threshold for record in records),
        min_notional_threshold=max(record.min_notional_threshold for record in records),
        transaction_count=sum(record.transaction_count for record in records),
        transaction_ids=[
            transaction_id for record in records for transaction_id in record.transaction_ids
        ],
        updated_at=latest.updated_at,
    )


def _net_preview(
    buy_record: PendingRebalance | None,
    sell_record: PendingRebalance | None,
    base_asset: str,
    quote_asset: str,
) -> dict[str, Any]:
    """Preview of abs(sell − buy). The button uses this; the server rechecks it."""
    sell_qty = sell_record.pending_qty if sell_record is not None else Decimal(0)
    buy_qty = buy_record.pending_qty if buy_record is not None else Decimal(0)
    net_qty = sell_qty - buy_qty
    abs_net = abs(net_qty)
    wired = customer_hive_btc(base_asset, quote_asset)
    min_qty = Decimal(0)
    min_notional = Decimal(0)
    for record in (buy_record, sell_record):
        if record is None:
            continue
        min_qty = max(min_qty, record.min_qty_threshold)
        min_notional = max(min_notional, record.min_notional_threshold)

    heavier = sell_record if sell_qty >= buy_qty else buy_record
    if heavier is not None and heavier.pending_qty > 0:
        price = heavier.pending_quote_value / heavier.pending_qty
        net_notional = abs_net * price
    else:
        net_notional = Decimal(0)

    if net_qty > 0:
        direction = "sell"
    elif net_qty < 0:
        direction = "buy"
    else:
        direction = None

    if not wired:
        reason = UNNETTED_PAIR_NOTE
        can_execute = False
    elif direction is None:
        reason = "Balanced: no net position to execute"
        can_execute = False
    elif min_qty <= 0:
        reason = "Stored minimums are missing. Reload after the exchange minimum is known."
        can_execute = False
    elif abs_net < min_qty:
        reason = f"Net qty {abs_net} below minimum {min_qty}"
        can_execute = False
    elif min_notional > 0 and net_notional < min_notional:
        reason = f"Net notional below minimum {min_notional}"
        can_execute = False
    else:
        reason = f"Ready to {direction} {abs_net} {base_asset}"
        can_execute = True

    return {
        "wired": wired,
        "direction": direction,
        "net_qty": str(abs_net),
        "net_qty_fmt": format_base_asset(abs_net, base_asset),
        "min_qty_fmt": format_base_asset(min_qty, base_asset) if min_qty > 0 else "—",
        "can_execute": can_execute,
        "reason": reason,
        "note": None if wired else UNNETTED_PAIR_NOTE,
    }


# One side of the summary chart is this many HIVE when the larger amount
# is already past the stored minimum.
_HIVE_CHART_STEP = Decimal(50)


def chart_scale(largest: Decimal, min_qty: Decimal, base_asset: str) -> tuple[Decimal, str]:
    """How much quantity fills one half of the summary chart.

    At or under the stored minimum, that minimum is the scale. Above it,
    HIVE uses the next 50 above the larger amount. Another asset uses its
    own minimum as that step.
    """
    if min_qty > 0 and largest <= min_qty:
        return min_qty, "minimum"
    step = _HIVE_CHART_STEP if base_asset.upper() == "HIVE" else min_qty
    if step <= 0:
        return (largest if largest > 0 else Decimal(1)), "max"
    if largest <= 0:
        return step, "step"
    steps = (largest / step).to_integral_value(rounding=ROUND_FLOOR)
    return (steps + 1) * step, "step"


def _half_width_pct(qty: Decimal, scale: Decimal) -> float:
    """Percent of the full track, from the centre out. One full side is 50."""
    if scale <= 0 or qty <= 0:
        return 0.0
    width = min((qty / scale) * Decimal(50), Decimal(50))
    return float(width.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP))


def pending_split_chart(
    *,
    buy_qty: Decimal,
    sell_qty: Decimal,
    min_qty: Decimal,
    base_asset: str,
) -> dict[str, Any]:
    """Buy and sell from the centre, plus the net on the same scale."""
    largest = max(buy_qty, sell_qty)
    scale, basis = chart_scale(largest, min_qty, base_asset)
    net_qty = sell_qty - buy_qty
    if net_qty > 0:
        direction = "sell"
    elif net_qty < 0:
        direction = "buy"
    else:
        direction = None
    return {
        "scale": str(scale),
        "scale_fmt": format_base_asset(scale, base_asset),
        "basis": basis,
        "buy_half_pct": _half_width_pct(buy_qty, scale),
        "sell_half_pct": _half_width_pct(sell_qty, scale),
        "net_half_pct": _half_width_pct(abs(net_qty), scale),
        "net_direction": direction,
        "net_qty_fmt": format_base_asset(abs(net_qty), base_asset),
        "min_half_pct": _half_width_pct(min_qty, scale) if min_qty > 0 else None,
        "min_qty_fmt": format_base_asset(min_qty, base_asset) if min_qty > 0 else "",
    }


def _side_customer_rate(
    orders: list[dict[str, str]], record: PendingRebalance | None
) -> Decimal | None:
    """Sats per base on the remaining quantity.

    The attached orders are the original deposits. Their quantity-weighted
    rate is applied to whatever quantity is still pending. The stored quote
    is only the fallback, and it can be a stale exchange print.
    """
    if record is None or record.pending_qty <= 0:
        return None
    rate = _orders_customer_rate(orders)
    if rate is not None and rate > 0:
        return rate
    weighted = Decimal(0)
    weight = Decimal(0)
    priced = bool(orders)
    for order in orders:
        rate_i = _decimal_or_zero(order.get("sats_per_hive"))
        hive_qty = _decimal_or_zero(order.get("hive_qty"))
        if rate_i <= 0 or hive_qty <= 0:
            priced = False
            break
        weighted += hive_qty * rate_i
        weight += hive_qty
    if priced and weight > 0:
        return weighted / weight
    if record.quote_asset.upper() == "BTC" and record.pending_quote_value > 0:
        return record.pending_quote_value * SATS_PER_BTC / record.pending_qty
    return None


def _whole_sats(amount: Decimal) -> str:
    whole = abs(amount).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    return f"{int(whole):,} sats"


def _price_words(amount: Decimal) -> tuple[str, str]:
    """Sign of leaving the cover unsent, and the whole-sat size of that sign.

    Positive means the book is in favour. A buy rate above the sell rate is
    positive on the overlap, because those sats were taken in and the offset
    sats were paid out. On a leftover net buy, a mark below the take-in rate
    is positive. On a leftover net sell, a mark above the paid-out rate is
    positive.
    """
    whole = amount.quantize(Decimal(1), rounding=ROUND_HALF_UP)
    if whole == 0:
        return "flat", "0 sats"
    if whole > 0:
        return "in favour", _whole_sats(whole)
    return "against", _whole_sats(whole)


def _one_decimal_rate(rate: Decimal, base_asset: str) -> str:
    quantized = rate.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    return f"{quantized:,.1f} sats/{base_asset.upper()}"


def uncovered_book(
    *,
    buy_qty: Decimal,
    sell_qty: Decimal,
    buy_rate: Decimal | None,
    sell_rate: Decimal | None,
    mark: Decimal | None,
    base_asset: str,
) -> dict[str, Any]:
    """Price of summing the pending book and not sending the Binance cover.

    The overlapping quantity offsets. The leftover is the open net: a net buy
    loses sats when the mark rises, and a net sell gains sats when it rises.
    The swing size is that leftover times the move, so it does not need a mark.
    """
    if buy_qty < 0:
        buy_qty = Decimal(0)
    if sell_qty < 0:
        sell_qty = Decimal(0)
    if buy_qty == 0 and sell_qty == 0:
        return {"show": False}

    matched = min(buy_qty, sell_qty)
    if buy_qty > sell_qty:
        open_kind = "buy"
        open_qty = buy_qty - sell_qty
        open_rate = buy_rate
        swing_rise = "against"
    elif sell_qty > buy_qty:
        open_kind = "sell"
        open_qty = sell_qty - buy_qty
        open_rate = sell_rate
        swing_rise = "in favour"
    else:
        open_kind = "flat"
        open_qty = Decimal(0)
        open_rate = None
        swing_rise = "flat"

    spread_sign = ""
    spread_fmt = ""
    locked_sign = ""
    locked_sats_fmt = ""
    locked_amount: Decimal | None = None
    if matched > 0 and buy_rate and sell_rate and buy_rate > 0 and sell_rate > 0:
        gap = buy_rate - sell_rate
        gap_shown = gap.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
        if gap_shown == 0:
            spread_sign = "flat"
        elif gap_shown > 0:
            spread_sign = "in favour"
        else:
            spread_sign = "against"
        spread_fmt = _one_decimal_rate(abs(gap), base_asset)
        locked_amount = matched * gap
        locked_sign, locked_sats_fmt = _price_words(locked_amount)

    open_amount: Decimal | None = None
    open_sign = ""
    open_sats_fmt = ""
    mark_fmt = ""
    if mark is not None and mark > 0:
        mark_fmt = _one_decimal_rate(mark, base_asset)
    if open_kind == "flat":
        open_amount = Decimal(0)
        open_sign, open_sats_fmt = "flat", "0 sats"
    elif open_rate and open_rate > 0 and mark is not None and mark > 0:
        if open_kind == "buy":
            open_amount = open_qty * (open_rate - mark)
        else:
            open_amount = open_qty * (mark - open_rate)
        open_sign, open_sats_fmt = _price_words(open_amount)
    else:
        open_sign = "unmarked"

    total_sign = ""
    total_sats_fmt = ""
    if open_amount is not None and (locked_amount is not None or matched == 0):
        total = open_amount if locked_amount is None else locked_amount + open_amount
        total_sign, total_sats_fmt = _price_words(total)

    swing = open_qty.quantize(Decimal(1), rounding=ROUND_HALF_UP)
    swing_5 = (open_qty * Decimal(5)).quantize(Decimal(1), rounding=ROUND_HALF_UP)
    return {
        "show": True,
        "has_match": matched > 0,
        "matched_qty_fmt": format_base_asset(matched, base_asset),
        "buy_avg_fmt": _one_decimal_rate(buy_rate, base_asset) if buy_rate and buy_rate > 0 else "",
        "sell_avg_fmt": (
            _one_decimal_rate(sell_rate, base_asset) if sell_rate and sell_rate > 0 else ""
        ),
        "spread_fmt": spread_fmt,
        "spread_sign": spread_sign,
        "locked_sign": locked_sign,
        "locked_sats_fmt": locked_sats_fmt,
        "open_kind": open_kind,
        "open_qty_fmt": format_base_asset(open_qty, base_asset),
        "open_rate_fmt": (
            _one_decimal_rate(open_rate, base_asset) if open_rate and open_rate > 0 else ""
        ),
        "mark_fmt": mark_fmt,
        "open_sign": open_sign,
        "open_sats_fmt": open_sats_fmt,
        "total_sign": total_sign,
        "total_sats_fmt": total_sats_fmt,
        "swing_rise": swing_rise,
        "swing_sats_fmt": _whole_sats(swing),
        "swing_5_fmt": _whole_sats(swing_5),
    }


def summarize_pending_rebalances(
    records: list[PendingRebalance],
    order_details: dict[str, dict[str, str]] | None = None,
    marks: dict[str, Decimal] | None = None,
) -> dict[str, Any]:
    """Group pending rebalances into buy and sell sums, plus a net preview.

    Per-side progress is unchanged. A side's own quantity and notional are
    compared with the minimums stored on that side. The net preview is separate:
    HIVE/BTC and DASH/BTC trade abs(sell − buy), including from a confirmed
    manual order while trading is held. ``marks`` is sats per base at the
    Binance cover price, keyed by base asset. A missing mark still prices the
    overlap and the size of a swing.
    """
    grouped: dict[tuple[str, str, str], dict[str, list[PendingRebalance]]] = {}
    for record in records:
        key = (record.exchange, record.base_asset, record.quote_asset)
        sides = grouped.setdefault(key, {"buy": [], "sell": []})
        sides[record.direction.value].append(record)

    pairs: list[dict[str, Any]] = []
    closest: dict[str, Any] | None = None
    for exchange, base_asset, quote_asset in sorted(grouped):
        sides = grouped[(exchange, base_asset, quote_asset)]
        buy_record = _merged_side(sides["buy"])
        sell_record = _merged_side(sides["sell"])
        buy = (
            _side_payload(buy_record, order_details)
            if buy_record is not None
            else _empty_side("buy", base_asset, quote_asset)
        )
        sell = (
            _side_payload(sell_record, order_details)
            if sell_record is not None
            else _empty_side("sell", base_asset, quote_asset)
        )
        buy_qty = buy_record.pending_qty if buy_record is not None else Decimal(0)
        sell_qty = sell_record.pending_qty if sell_record is not None else Decimal(0)
        min_qty = Decimal(0)
        for record in (buy_record, sell_record):
            if record is not None and record.min_qty_threshold > min_qty:
                min_qty = record.min_qty_threshold
        if quote_asset.upper() == "BTC" and (buy_qty > 0 or sell_qty > 0):
            mark = None
            if marks:
                raw_mark = marks.get(base_asset.upper())
                if raw_mark is not None and raw_mark > 0:
                    mark = raw_mark
            uncovered = uncovered_book(
                buy_qty=buy_qty,
                sell_qty=sell_qty,
                buy_rate=_side_customer_rate(buy["orders"], buy_record),
                sell_rate=_side_customer_rate(sell["orders"], sell_record),
                mark=mark,
                base_asset=base_asset,
            )
        else:
            uncovered = {"show": False}
        pair = {
            "exchange": exchange,
            "base_asset": base_asset,
            "quote_asset": quote_asset,
            "symbol": f"{base_asset}/{quote_asset}",
            "buy": buy,
            "sell": sell,
            "net": _net_preview(buy_record, sell_record, base_asset, quote_asset),
            "chart": pending_split_chart(
                buy_qty=buy_qty,
                sell_qty=sell_qty,
                min_qty=min_qty,
                base_asset=base_asset,
            ),
            "uncovered": uncovered,
        }
        pairs.append(pair)
        for side in (buy, sell):
            if not side["present"]:
                continue
            if side["progress_pct"] <= 0 and not side["can_execute"]:
                continue
            candidate = {
                "symbol": pair["symbol"],
                "exchange": exchange,
                "direction": side["direction"],
                "label": f"{side['direction'].upper()} {pair['symbol']}",
                "progress_pct": side["progress_pct"],
                "can_execute": side["can_execute"],
                "status": side["status"],
            }
            if closest is None or (
                candidate["can_execute"],
                candidate["progress_pct"],
            ) > (
                closest["can_execute"],
                closest["progress_pct"],
            ):
                closest = candidate

    return {"pairs": pairs, "closest": closest, "error": None}


async def lookup_rebalance_orders(short_ids: list[str]) -> dict[str, dict[str, str]]:
    """Map each pending short id to the Hive account and order value that created it."""
    ids = list(dict.fromkeys(short_id for short_id in short_ids if short_id))
    if not ids:
        return {}

    grouped: dict[str, list[LedgerEntry]] = {}
    cursor = LedgerEntry.collection().find(
        {
            "short_id": {"$in": ids},
            "ledger_type": {"$in": [ledger_type.value for ledger_type in _ORDER_LEDGER_RANK]},
        }
    )
    async for doc in cursor:
        try:
            entry = LedgerEntry.model_validate(doc)
        except Exception as e:
            logger.warning(
                f"Skipping ledger row for rebalance order: {e}",
                extra={"notification": False},
            )
            continue
        grouped.setdefault(entry.short_id, []).append(entry)

    details: dict[str, dict[str, str]] = {}
    missing: list[str] = []
    for short_id in ids:
        chosen = choose_order_entry(grouped.get(short_id, []))
        if chosen is None:
            missing.append(short_id)
            continue
        details[short_id] = describe_ledger_order(chosen)

    if missing:
        hive_cursor = InternalConfig.db["hive_ops"].find({"short_id": {"$in": missing}})
        async for doc in hive_cursor:
            short_id = str(doc.get("short_id") or "")
            if not short_id or short_id in details:
                continue
            details[short_id] = describe_hive_op(doc)
    return details


async def cover_marks(bases: list[str]) -> dict[str, Decimal]:
    """Sats per base at the price a Binance cover would use.

    One failed lookup is skipped. A failure to load the adapter returns no
    marks, and the page still shows the overlap and the swing size.
    """
    wanted: list[str] = []
    for base in bases:
        asset = base.upper()
        if asset and asset not in wanted:
            wanted.append(asset)
    if not wanted:
        return {}
    try:
        adapter = get_exchange_adapter()
    except Exception as exc:
        logger.warning(f"Cover mark skipped: {exc}", extra={"notification": False})
        return {}

    def _one(asset: str) -> Decimal | None:
        try:
            price = adapter.get_current_price(asset, "BTC")
        except Exception as exc:
            logger.warning(
                f"Cover mark for {asset} skipped: {exc}",
                extra={"notification": False},
            )
            return None
        if price is None or price <= 0:
            return None
        return price * SATS_PER_BTC

    marks: dict[str, Decimal] = {}
    for asset in wanted:
        mark = await asyncio.to_thread(_one, asset)
        if mark is not None and mark > 0:
            marks[asset] = mark
    return marks


async def list_pending_rebalances() -> list[PendingRebalance]:
    """Read every pending rebalance document, including sides waiting at zero."""
    collection = PendingRebalance.collection()
    cursor = collection.find({})
    results: list[PendingRebalance] = []
    async for doc in cursor:
        results.append(PendingRebalance.model_validate(doc))
    return results


@router.get("/pending-rebalances")
async def dashboard_pending_rebalances() -> JSONResponse:
    """Buy and sell sums from pending_rebalances, and how close each side is to an order."""
    try:
        records = await list_pending_rebalances()
    except Exception as e:
        logger.warning(f"Pending rebalances failed: {e}", extra={"notification": False})
        return JSONResponse({"pairs": [], "closest": None, "error": str(e)})
    short_ids = [short_id for record in records for short_id in record.transaction_ids]
    try:
        order_details = await lookup_rebalance_orders(short_ids)
    except Exception as e:
        logger.warning(f"Rebalance order lookup failed: {e}", extra={"notification": False})
        order_details = {}
    bases = sorted(
        {
            record.base_asset
            for record in records
            if record.quote_asset.upper() == "BTC" and record.pending_qty > 0
        }
    )
    try:
        marks = await cover_marks(bases)
    except Exception as e:
        logger.warning(f"Cover marks failed: {e}", extra={"notification": False})
        marks = {}
    summary = summarize_pending_rebalances(records, order_details, marks)
    summary["automatic_trading"] = await automatic_trading_state()
    summary["development"] = development_mode()
    summary["development_exchange"] = None
    if summary["development"]:
        try:
            summary["development_exchange"] = get_exchange_adapter().exchange_name
        except Exception:
            summary["development_exchange"] = None
    return JSONResponse(summary)


class NetTradeBody(BaseModel):
    base_asset: str
    quote_asset: str
    exchange: str
    confirm_qty: str
    chunk_hive: str | None = None
    chunk_sats: str | None = None
    chunk_side: str | None = None
    confirm_resend: bool = False


@router.post("/pending-rebalances/net-trade")
async def dashboard_net_trade(body: NetTradeBody) -> JSONResponse:
    """Send one confirmed HIVE/BTC or DASH/BTC net order, or a smaller chunk of it.

    This does not run on page load. Allowed while hold_trades is on. Refused
    for no_trade, for a pair that is not on the Binance net, and when
    confirm_qty no longer matches the whole net. chunk_hive and chunk_sats,
    when set, send only that much and leave the other side in place. In
    development, chunk_side buy or sell sends that amount with no net or
    minimum limit.
    """
    try:
        confirm_qty = Decimal(body.confirm_qty)
    except Exception:
        return JSONResponse(
            {"ok": False, "detail": "confirm_qty is not a number"},
            status_code=400,
        )
    try:
        result = await execute_manual_net_trade(
            base_asset=body.base_asset,
            quote_asset=body.quote_asset,
            exchange=body.exchange,
            confirm_qty=confirm_qty,
            chunk_hive=body.chunk_hive,
            chunk_sats=body.chunk_sats,
            chunk_side=body.chunk_side,
            confirm_resend=body.confirm_resend,
        )
    except ManualNetRefusal as exc:
        payload = {"ok": False, "detail": exc.detail}
        if exc.confirm_resend:
            payload["confirm_resend"] = True
        return JSONResponse(payload, status_code=exc.status_code)
    except Exception as exc:
        logger.warning(
            f"Manual net trade failed: {exc}",
            extra={"notification": False},
        )
        return JSONResponse(
            {"ok": False, "detail": "Net order was not sent."},
            status_code=500,
        )

    order = result.order_result
    return JSONResponse(
        {
            "ok": True,
            "executed": True,
            "reason": result.reason,
            "pending_qty": str(result.pending_qty),
            "order_id": order.order_id if order is not None else None,
            "side": order.side if order is not None else None,
            "executed_qty": str(order.executed_qty) if order is not None else None,
            "accounting_error": (
                result.error if result.error == "accounting_error" else None
            ),
        }
    )


RECENT_EXCHANGE_TRADES = 20

_QUOTE_SUFFIXES = ("BTC", "USDT", "BUSD", "ETH", "BNB")


def _decimal_amount(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    if value is None or value == "":
        return Decimal(0)
    try:
        return Decimal(str(value))
    except Exception:
        return Decimal(0)


def _order_assets(order: dict[str, Any]) -> tuple[str, str]:
    """Base and quote from the stored order, or inferred from the symbol."""
    base = str(order.get("base_asset") or "")
    quote = str(order.get("quote_asset") or "")
    if base and quote:
        return base, quote
    symbol = str(order.get("symbol") or "")
    for known in _QUOTE_SUFFIXES:
        if symbol.endswith(known) and len(symbol) > len(known):
            return symbol[: -len(known)], known
    if len(symbol) > 3:
        return symbol[:-3], symbol[-3:]
    return symbol, ""


def _price_fmt(avg_price: Decimal, quote: str, base: str = "") -> str:
    if avg_price <= 0:
        return ""
    if quote.upper() == "BTC":
        sats = avg_price * SATS_PER_BTC
        if base.upper() in {"HIVE", "DASH"}:
            quantized = sats.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
            return f"{quantized:,.1f} sats"
        return f"{sats:,.0f} sats"
    if quote:
        return f"{avg_price:.8f} {quote}"
    return ""


def format_rebalance_trade(doc: dict[str, Any], *, now: datetime | None = None) -> dict[str, str]:
    """One executed exchange fill for the pending-rebalances list."""
    order = doc.get("order_result")
    if not isinstance(order, dict):
        order = {}
    base, quote = _order_assets(order)
    symbol = f"{base}/{quote}" if base and quote else str(order.get("symbol") or "")
    executed_qty = _decimal_amount(order.get("executed_qty"))
    quote_qty = _decimal_amount(order.get("quote_qty"))
    avg_price = _decimal_amount(order.get("avg_price"))
    fee = _decimal_amount(order.get("fee_original"))
    fee_asset = str(order.get("fee_asset") or "")
    when = _as_datetime(doc.get("timestamp"))
    if base:
        qty_fmt = format_base_asset(executed_qty, base)
    elif order:
        qty_fmt = f"{executed_qty}"
    else:
        qty_fmt = ""
    quote_fmt = format_quote_asset(quote_qty, quote) if quote else ""
    fee_fmt = format_quote_asset(fee, fee_asset) if fee > 0 and fee_asset else ""
    return {
        "age": _format_order_age(when, now=now),
        "when_display": when.strftime("%Y-%m-%d %H:%M UTC") if when else "",
        "side": str(order.get("side") or "").upper(),
        "symbol": symbol,
        "qty_fmt": qty_fmt,
        "quote_fmt": quote_fmt,
        "price_fmt": _price_fmt(avg_price, quote, base),
        "fee_fmt": fee_fmt,
        "exchange": str(order.get("exchange") or ""),
        "order_id": str(order.get("order_id") or ""),
        "status": str(order.get("status") or ""),
        "reason": str(doc.get("reason") or ""),
    }


async def list_recent_rebalance_results(
    limit: int = RECENT_EXCHANGE_TRADES,
) -> list[dict[str, str]]:
    """Newest executed fills from rebalance_results. Only executed rows are stored."""
    cursor = (
        RebalanceResult.collection()
        .find(
            {},
            {
                "order_result.raw_response": 0,
                "order_result.trade_quote": 0,
            },
        )
        .sort("timestamp", -1)
        .limit(limit)
    )
    trades: list[dict[str, str]] = []
    async for doc in cursor:
        cleaned = convert_decimal128_to_decimal(doc)
        if isinstance(cleaned, dict):
            trades.append(format_rebalance_trade(cleaned))
    return trades


@router.get("/rebalance-results")
async def dashboard_rebalance_results() -> JSONResponse:
    """The last 20 exchange trades saved in rebalance_results."""
    try:
        trades = await list_recent_rebalance_results(RECENT_EXCHANGE_TRADES)
    except Exception as exc:
        logger.warning(
            f"Rebalance results failed: {exc}",
            extra={"notification": False},
        )
        return JSONResponse({"trades": [], "error": str(exc)})
    return JSONResponse({"trades": trades, "error": None})


_RECENT_REPORT_FIELDS = (
    "id",
    "account_name",
    "short_id",
    "title",
    "summary",
    "summary_html",
    "excerpt",
    "excerpt_html",
    "status",
    "status_color",
    "flow_type",
    "direction",
    "amount",
    "value",
    "value_sats",
    "value_sats_fmt",
    "value_percent",
    "max_invoice_sats_fmt",
    "when_display",
    "age",
    "extras",
)


@router.get("/transaction-reports")
async def dashboard_recent_transaction_reports() -> JSONResponse:
    """The three newest transaction reports for the admin home page."""
    try:
        cards = await load_recent_report_cards(3)
    except Exception as exc:
        logger.warning(
            "Dashboard transaction reports failed",
            extra={"notification": False, "error": str(exc)[:300]},
        )
        return JSONResponse({"reports": [], "error": "Transaction reports could not be loaded."})
    reports = [{key: card.get(key, "") for key in _RECENT_REPORT_FIELDS} for card in cards]
    return JSONResponse({"reports": reports})

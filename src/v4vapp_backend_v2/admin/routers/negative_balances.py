"""
Negative Balances Router

Admin page listing customers with a significant negative Hive, HBD, or sats
balance, plus a button to cover a negative Hive balance from positive keepsats.

The cover-debt conversion is a single fee-free journal entry under the
DEBT_CONVERSION ledger type: the customer's own keepsats are debited and the
same value credited to their Hive liability in place. No Hive is sent on
chain and no conversion fee is charged — it only nulls out the negative
balance between the customer's two balances.

Thresholds (a customer is listed when any balance is below these):

- Hive balance below -0.003 HIVE
- HBD balance below -0.003 HBD
- Keepsats balance below -500 sats

The receipt debt-recovery floor (0.001 Hive/HBD, under 1 sat) is a different
check in ``settle_negative_balance`` and is intentionally not used here.
"""

import asyncio
import uuid
from datetime import UTC, datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from timeit import default_timer as timer
from typing import Any

from fastapi import APIRouter, Body, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from nectar.amount import Amount

from v4vapp_backend_v2.accounting.account_balances import (
    all_account_balances_summary,
    keepsats_balance,
)
from v4vapp_backend_v2.accounting.ledger_account_classes import LiabilityAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.accounting.sanity_checks import run_all_sanity_checks
from v4vapp_backend_v2.actions.tracked_models import TrackedBaseModel
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction

router = APIRouter()

# A customer is listed when any of these balances is below the threshold.
HIVE_THRESHOLD = Decimal("-0.003")
HBD_THRESHOLD = Decimal("-0.003")
SATS_THRESHOLD_MSATS = Decimal(-500) * Decimal(1000)  # -500 sats in msats

templates: Jinja2Templates | None = None
nav_manager: NavigationManager | None = None

PAYLOAD_BODY = Body(...)


def set_templates_and_nav(tmpl: Jinja2Templates, nav: NavigationManager) -> None:
    """Set the templates and navigation manager"""
    global templates, nav_manager
    templates = tmpl
    nav_manager = nav


async def _current_quote():
    """Best-effort current quote; returns None when pricing is unavailable."""
    try:
        quote = await TrackedBaseModel.nearest_quote(datetime.now(tz=UTC))
    except Exception:
        logger.warning(
            "Negative balances page could not fetch a price quote", extra={"notification": False}
        )
        return None
    if quote is None or getattr(quote, "error", ""):
        return None
    return quote


def required_msats_for_hive_debt(debt_hive: Decimal, quote) -> Decimal | None:
    """Millisats equivalent of ``debt_hive`` HIVE at the current quote, rounded up.

    The debt cover is fee-free: the customer simply moves the msats their
    negative Hive balance is worth onto their Hive liability. Rounded up so
    the debt is fully covered when the keepsats allow it.
    """
    if debt_hive <= 0:
        return None
    try:
        conversion = CryptoConversion(
            amount=Amount(f"{debt_hive:.3f} HIVE"), conv_from=Currency.HIVE, quote=quote
        )
    except Exception:
        logger.warning(
            "Could not price a Hive debt for the negative balances page",
            extra={"notification": False},
        )
        return None
    return conversion.msats.quantize(Decimal(1), rounding=ROUND_CEILING)


def _fmt_hive(value: Decimal) -> str:
    return f"{value:,.3f}"


def _fmt_sats(msats: Decimal) -> str:
    return f"{msats / Decimal(1000):,.0f}"


@router.get("/data")
async def negative_balances_data_api() -> dict[str, Any]:
    """API endpoint listing customers past the negative-balance thresholds."""
    start = timer()
    if not templates or not nav_manager:
        raise RuntimeError("Templates and navigation not initialized")

    server_id = InternalConfig().server_id
    account_balances = await all_account_balances_summary(account_name="VSC Liability")
    accounts = account_balances.root

    rows: list[dict[str, Any]] = []
    quote = None
    for account in sorted(accounts, key=lambda a: a.sub):
        sub = account.sub
        if sub in (server_id, "OpeningBalance"):
            continue
        hive = account.hive
        hbd = account.hbd
        msats = account.msats
        sats = account.sats
        if not (hive < HIVE_THRESHOLD or hbd < HBD_THRESHOLD or msats < SATS_THRESHOLD_MSATS):
            continue

        can_convert = hive < 0 and sats > 0
        required_msats: int | None = None
        shortfall_msats: int | None = None
        if can_convert:
            if quote is None:
                quote = await _current_quote()
            if quote is not None:
                required = required_msats_for_hive_debt(-hive, quote)
                if required is not None:
                    required_msats = int(required)
                    available = msats.to_integral_value(rounding=ROUND_FLOOR)
                    shortfall = required - min(required, available)
                    if shortfall > 0:
                        shortfall_msats = int(shortfall)

        rows.append(
            {
                "sub": sub,
                "hive": str(hive),
                "hive_fmt": _fmt_hive(hive),
                "hbd": str(hbd),
                "hbd_fmt": _fmt_hive(hbd),
                "sats": int(sats),
                "sats_fmt": _fmt_sats(msats),
                "can_convert": can_convert,
                "required_msats": required_msats,
                "shortfall_msats": shortfall_msats,
            }
        )

    return {
        "rows": rows,
        "summary": {
            "total_listed": len(rows),
            "total_convertible": len([r for r in rows if r["can_convert"]]),
            "processing_time_seconds": round(timer() - start, 4),
        },
        "thresholds": {
            "hive": str(HIVE_THRESHOLD),
            "hbd": str(HBD_THRESHOLD),
            "sats": "-500",
        },
        "now": datetime.now(tz=UTC).isoformat(),
    }


@router.post("/convert")
async def convert_keepsats_to_hive_endpoint(payload: dict = PAYLOAD_BODY) -> JSONResponse:
    """Cover a customer's negative Hive balance from their positive keepsats.

    A single fee-free journal entry (DEBT_CONVERSION) debits the customer's
    keepsats and credits the same value to their Hive liability in place. No
    Hive is sent on chain and no fee is charged. Only enough sats to clear the
    Hive debt are moved, and no more than the customer's positive keepsats.
    When the keepsats are not enough, only what is available is moved and the
    shortfall is reported.
    """
    cust_id = str(payload.get("cust_id", "") or "").strip()
    server_id = InternalConfig().server_id
    if not cust_id or cust_id in (server_id, "v4vapp.sus"):
        raise _bad_request("A valid customer ID is required") from None

    _net_msats, details = await keepsats_balance(
        cust_id=cust_id, line_items=False, notifications=False
    )
    hive = details.hive
    msats = details.msats
    if hive >= 0:
        raise _bad_request(f"{cust_id} does not have a negative Hive balance") from None
    if msats <= 0:
        raise _bad_request(f"{cust_id} does not have positive keepsats to convert") from None

    quote = await _current_quote()
    if quote is None:
        raise _bad_request("Price quote is unavailable, conversion cannot be planned") from None

    debt_hive = -hive
    required_msats = required_msats_for_hive_debt(debt_hive, quote)
    if required_msats is None or required_msats <= 0:
        raise _bad_request(f"Could not price the {debt_hive:.3f} HIVE debt") from None

    # keepsats_balance sums Decimals; floor so the entry stays in whole msats.
    available_msats = msats.to_integral_value(rounding=ROUND_FLOOR)
    convert_msats = min(required_msats, available_msats)
    shortfall_msats = required_msats - convert_msats

    # The Hive value of the sats actually moved; equals the debt when the
    # keepsats cover it in full, less when they are capped by the balance.
    hive_conv = CryptoConversion(
        value=convert_msats, conv_from=Currency.MSATS, quote=quote
    ).conversion
    credited_hive = hive_conv.hive
    # Rounding in the conversion can leave a residue below the debt even when
    # the msats covered it, so the shortfall is taken from the actual delta.
    residual_hive = max(Decimal(0), debt_hive - credited_hive)

    # One random string reused everywhere: the short_id is capped at 10 chars.
    random_part = uuid.uuid4().hex[:10]
    entry = LedgerEntry(
        cust_id=cust_id,
        short_id=random_part,
        ledger_type=LedgerType.DEBT_CONVERSION,
        group_id=f"admin-debt-convert-{random_part}",
        timestamp=datetime.now(tz=UTC),
        description=(
            f"Convert {convert_msats / Decimal(1000):,.0f} sats to {credited_hive:.3f} HIVE "
            f"in place to clear a negative Hive balance for {cust_id}"
        ),
        user_memo="Keepsats converted to Hive to clear a negative balance.",
        debit=LiabilityAccount(name="VSC Liability", sub=cust_id),
        debit_unit=Currency.MSATS,
        debit_amount=convert_msats,
        debit_conv=hive_conv,
        credit=LiabilityAccount(name="VSC Liability", sub=cust_id),
        credit_unit=Currency.HIVE,
        credit_amount=credited_hive,
        credit_conv=hive_conv,
    )
    await entry.save()

    fetch_date = getattr(quote, "fetch_date", None)
    result = {
        "success": True,
        "cust_id": cust_id,
        "converted_msats": int(convert_msats),
        "converted_sats": int(convert_msats / Decimal(1000)),
        "credited_hive": str(credited_hive),
        "debt_hive": str(debt_hive),
        "shortfall_sats": int(shortfall_msats / Decimal(1000)) if shortfall_msats > 0 else 0,
        "shortfall_hive": str(residual_hive) if residual_hive > 0 else "0",
        "quote_fetch_date": fetch_date.isoformat() if isinstance(fetch_date, datetime) else None,
    }
    clearing_text = (
        "clearing the full"
        if residual_hive <= 0 and shortfall_msats <= 0
        else "clearing part of the"
    )
    logger.warning(
        f"Admin debt conversion for {cust_id}: {convert_msats / Decimal(1000):,.0f} sats "
        f"converted in place to {credited_hive:.3f} HIVE, {clearing_text} "
        f"{debt_hive:.3f} HIVE negative balance",
        extra={"notification": True},
    )
    return JSONResponse(result)


def _bad_request(detail: str) -> HTTPException:
    return HTTPException(status_code=400, detail=detail)


@router.get("/", response_class=HTMLResponse)
async def negative_balances_page(request: Request):
    """Admin page listing customers with significant negative balances."""
    if not templates or not nav_manager:
        raise RuntimeError("Templates and navigation not initialized")

    nav_items = nav_manager.get_navigation_items("/admin/negative-balances")
    async with asyncio.TaskGroup() as tg:
        sanity_task = tg.create_task(run_all_sanity_checks())
        pending_task = tg.create_task(PendingTransaction.list_all_str())
    sanity_results = sanity_task.result()
    pending_transactions = pending_task.result()

    return templates.TemplateResponse(
        request,
        "negative_balances/negative_balances.html.jinja",
        {
            "request": request,
            "title": "Negative Balances",
            "nav_items": nav_items,
            "pending_transactions": pending_transactions,
            "now": datetime.now(tz=UTC),
            "thresholds": {
                "hive": str(HIVE_THRESHOLD),
                "hbd": str(HBD_THRESHOLD),
                "sats": "-500",
            },
            "breadcrumbs": [
                {"name": "Admin", "url": "/admin"},
                {"name": "Negative Balances", "url": "/admin/negative-balances"},
            ],
            "sanity_results": sanity_results,
        },
    )

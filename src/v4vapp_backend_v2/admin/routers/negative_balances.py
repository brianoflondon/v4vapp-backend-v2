"""
Negative Balances Router

Admin page listing customers with a significant negative Hive, HBD, or sats
balance, plus a button to cover a negative Hive balance from positive keepsats.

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
from decimal import Decimal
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
from v4vapp_backend_v2.conversion.calculate import calc_keepsats_to_hive
from v4vapp_backend_v2.conversion.keepsats_to_hive import conversion_keepsats_to_hive
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction
from v4vapp_backend_v2.process.process_transfer import check_user_limits

router = APIRouter()

# A customer is listed when any of these balances is below the threshold.
HIVE_THRESHOLD = Decimal("-0.003")
HBD_THRESHOLD = Decimal("-0.003")
SATSS_THRESHOLD_MSATS = Decimal(-500) * Decimal(1000)  # -500 sats in msats

# Notification-fee threshold mirrors calc_keepsats_to_hive (min invoice sats or 250 sats).
NOTIFICATION_THRESHOLD_MSATS_FALLBACK = Decimal(250_000)

templates: Jinja2Templates | None = None
nav_manager: NavigationManager | None = None

PAYLOAD_BODY = Body(...)


def set_templates_and_nav(tmpl: Jinja2Templates, nav: NavigationManager) -> None:
    """Set the templates and navigation manager"""
    global templates, nav_manager
    templates = tmpl
    nav_manager = nav


def _notification_threshold_msats() -> Decimal:
    try:
        return max(
            V4VConfig().data.minimum_invoice_payment_sats * Decimal(1_000),
            NOTIFICATION_THRESHOLD_MSATS_FALLBACK,
        )
    except Exception:
        return NOTIFICATION_THRESHOLD_MSATS_FALLBACK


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


async def required_msats_for_hive_debt(debt_hive: Decimal, quote) -> Decimal | None:
    """Millisats a customer must spend to receive ``debt_hive`` HIVE net of fees.

    Uses ``calc_keepsats_to_hive`` in target-amount mode, which solves for the
    msats needed so the net received amount equals the debt. The notification
    fee is added back when the required amount passes the notification
    threshold, matching the forward conversion's deduction.
    """
    if debt_hive <= 0:
        return None
    try:
        conv_result = await calc_keepsats_to_hive(
            amount=Amount(f"{debt_hive:.3f} HIVE"),
            quote=quote,
            to_currency=Currency.HIVE,
        )
    except Exception:
        logger.warning(
            "Could not price a Hive debt for the negative balances page",
            extra={"notification": False},
        )
        return None
    required = conv_result.to_convert
    if required > _notification_threshold_msats():
        try:
            notif_conv = CryptoConversion(
                amount=Amount("0.001 HIVE"), conv_from=Currency.HIVE, quote=quote
            )
            required += notif_conv.msats
        except Exception:
            logger.warning(
                "Could not add the notification fee to the required sats",
                extra={"notification": False},
            )
    return required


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
        if not (hive < HIVE_THRESHOLD or hbd < HBD_THRESHOLD or msats < SATSS_THRESHOLD_MSATS):
            continue

        can_convert = hive < 0 and sats > 0
        required_sats: int | None = None
        shortfall_sats: int | None = None
        if can_convert:
            if quote is None:
                quote = await _current_quote()
            if quote is not None:
                required_msats = await required_msats_for_hive_debt(-hive, quote)
                if required_msats is not None:
                    required_sats = int(required_msats // Decimal(1000))
                    available_msats = min(required_msats, msats)
                    shortfall_msats = required_msats - available_msats
                    if shortfall_msats > 0:
                        shortfall_sats = int(shortfall_msats // Decimal(1000))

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
                "required_sats": required_sats,
                "shortfall_sats": shortfall_sats,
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
    """Convert a customer's positive keepsats to Hive to cover a negative Hive balance.

    Converts only enough sats to clear the Hive debt, and no more than the
    customer's positive keepsats. When the keepsats are not enough, converts
    only what is available and reports the shortfall.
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
    required_msats = await required_msats_for_hive_debt(debt_hive, quote)
    if required_msats is None or required_msats <= 0:
        raise _bad_request(f"Could not price the {debt_hive:.3f} HIVE debt") from None

    convert_msats = min(required_msats, msats)
    shortfall_msats = required_msats - convert_msats

    limit_text = await check_user_limits(extra_spend_msats=convert_msats, cust_id=cust_id)
    if limit_text:
        raise _bad_request(f"User limits exceeded: {limit_text}") from None

    # Tracked op standing in for the conversion so conversion_keepsats_to_hive
    # can record its ledger entries and send the Hive to the customer.
    trx_id = f"admin-convert-{uuid.uuid4().hex[:16]}"
    transfer = Transfer(
        type="transfer",
        trx_id=trx_id,
        block_num=0,
        from_account=server_id,
        to_account=cust_id,
        amount=AmountPyd(amount=Amount(f"{debt_hive:.3f} HIVE")),
        memo=f"Admin keepsats-to-Hive conversion covering a negative balance for {cust_id}",
    )
    await transfer.update_conv(quote=quote)

    # Step 1 of the conversion flow: move the customer's sats onto the server
    # before the conversion runs (conversion_keepsats_to_hive assumes the
    # customer sats are already debited).
    group_id = str(transfer.group_id)
    pre_move_entry = LedgerEntry(
        cust_id=cust_id,
        cust_id_from=cust_id,
        cust_id_to=server_id,
        short_id=transfer.short_id,
        ledger_type=LedgerType.CONV_KEEPSATS_TO_HIVE,
        group_id=f"{group_id}_pre_move",
        timestamp=datetime.now(tz=UTC),
        description=(
            f"Move {convert_msats / Decimal(1000):,.0f} sats {cust_id} -> {server_id} "
            f"for admin keepsats-to-Hive conversion covering a negative balance"
        ),
        debit=LiabilityAccount(name="VSC Liability", sub=cust_id),
        debit_unit=Currency.MSATS,
        debit_amount=convert_msats,
        debit_conv=transfer.conv,
        credit=LiabilityAccount(name="VSC Liability", sub=server_id),
        credit_unit=Currency.MSATS,
        credit_amount=convert_msats,
        credit_conv=transfer.conv,
    )
    await pre_move_entry.save()

    try:
        await conversion_keepsats_to_hive(
            server_id=server_id,
            cust_id=cust_id,
            tracked_op=transfer,
            msats=convert_msats,
            to_currency=Currency.HIVE,
        )
    except Exception as e:
        logger.exception(
            f"Admin keepsats-to-Hive conversion failed for {cust_id}: {e}",
            extra={"notification": True},
        )
        raise HTTPException(status_code=500, detail=f"Conversion failed: {e}")

    result = {
        "success": True,
        "cust_id": cust_id,
        "converted_msats": int(convert_msats),
        "converted_sats": int(convert_msats / Decimal(1000)),
        "debt_hive": str(debt_hive),
        "shortfall_sats": int(shortfall_msats / Decimal(1000)) if shortfall_msats > 0 else 0,
    }
    logger.warning(
        f"Admin converted {convert_msats / Decimal(1000):,.0f} sats to Hive for {cust_id} "
        f"to cover a {debt_hive:.3f} HIVE negative balance",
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

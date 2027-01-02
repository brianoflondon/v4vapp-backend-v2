"""
Transaction Reports router.

Reads the ``transaction_reports`` collection. An outside system writes one
document per transaction. This page only displays those documents.

Expected fields (other top-level scalars are shown and searched too):

- ``markdown_text``: full explanation. ``markdown`` is accepted when
  ``markdown_text`` is absent. Neither field is searched.
- ``account_name``: Hive account. ``account``, ``account.name``, ``customer``,
  and ``cust_id`` are accepted when ``account_name`` is absent.
- ``short_id``: same identifier Ledger Entries searches with a MongoDB regex.
- ``timestamp``: transaction time, a BSON date. ``uploaded_at`` is the next
  choice, then ``created_at``, ``completed_at``, ``report_time``,
  ``updated_at``, and ``time``. Newest reports are first.
"""

from __future__ import annotations

import asyncio
import math
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from html import escape
from typing import Any
from urllib.parse import urlencode

from bson import Decimal128, ObjectId
from bson.errors import InvalidId
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pymongo.errors import OperationFailure

from v4vapp_backend_v2.accounting.sanity_checks import run_all_sanity_checks
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.crypto_prices import (
    QuoteResponse,
    load_last_good_quote,
)
from v4vapp_backend_v2.helpers.general_purpose_funcs import format_time_delta
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.pending_transaction_class import PendingTransaction

router = APIRouter()

templates: Jinja2Templates | None = None
nav_manager: NavigationManager | None = None

COLLECTION_NAME = "transaction_reports"
PAGE_SIZE = 21
EXCERPT_CHARS = 500

# Ledger Entries searches short_id with {"short_id": {"$regex": <raw text>}}.
# The same pattern is applied here, without escaping, so a Ledger short_id
# regex matches the same way.
ACCOUNT_FIELDS = ("account_name", "account", "customer", "cust_id", "hive_account")
NESTED_ACCOUNT_FIELDS = ("account.name", "account.account_name")
TIME_FIELDS = (
    "timestamp",
    "uploaded_at",
    "created_at",
    "completed_at",
    "report_time",
    "updated_at",
    "time",
)
# The outside writer stores the report body in markdown_text.
MARKDOWN_FIELDS = ("markdown_text", "markdown")
EXCLUDED_SEARCH_FIELDS = (*MARKDOWN_FIELDS, "_id", "_sort_time", "_excerpt")
HIDDEN_CARD_FIELDS = EXCLUDED_SEARCH_FIELDS + TIME_FIELDS + ACCOUNT_FIELDS


class InvalidReportSearch(ValueError):
    """The search box is not a valid regular expression."""


def set_templates_and_nav(tmpl: Jinja2Templates, nav: NavigationManager) -> None:
    """Set the shared templates and navigation manager."""
    global templates, nav_manager
    templates = tmpl
    nav_manager = nav


def search_term(q: str | None, short_id: str | None) -> str:
    """Prefer the search box. A ``short_id`` query uses the same box."""
    for value in (q, short_id):
        if value and value.strip():
            return value.strip()
    return ""


def search_filter(term: str | None) -> dict[str, Any]:
    """Mongo filter for the search box.

    ``short_id`` uses the same ``$regex`` value as
    ``filter_by_account_as_of_date_query``. Other top-level string fields are
    matched with that same pattern. ``markdown_text`` and ``markdown`` are excluded.
    """
    pattern = (term or "").strip()
    if not pattern:
        return {}
    try:
        re.compile(pattern)
    except re.error as exc:
        raise InvalidReportSearch(str(exc)) from exc

    clauses: list[dict[str, Any]] = [
        {"short_id": {"$regex": pattern}},
        {
            "$expr": {
                "$gt": [
                    {
                        "$size": {
                            "$filter": {
                                "input": {"$objectToArray": "$$ROOT"},
                                "as": "field",
                                "cond": {
                                    "$and": [
                                        {
                                            "$not": [
                                                {
                                                    "$in": [
                                                        {"$toLower": "$$field.k"},
                                                        list(EXCLUDED_SEARCH_FIELDS),
                                                    ]
                                                }
                                            ]
                                        },
                                        {"$eq": [{"$type": "$$field.v"}, "string"]},
                                        {
                                            "$regexMatch": {
                                                "input": "$$field.v",
                                                "regex": pattern,
                                            }
                                        },
                                    ]
                                },
                            }
                        }
                    },
                    0,
                ]
            }
        },
    ]
    clauses.extend({path: {"$regex": pattern}} for path in NESTED_ACCOUNT_FIELDS)
    return {"$or": clauses}


def _first_present_expr(fields: tuple[str, ...], fallback: Any) -> Any:
    """``$ifNull`` chain. The first field wins when it is present."""
    value = fallback
    for name in reversed(fields):
        value = {"$ifNull": [f"${name}", value]}
    return value


def list_pipeline(
    match: dict[str, Any], page: int, page_size: int = PAGE_SIZE
) -> list[dict[str, Any]]:
    """Newest first, one page of cards, without the full markdown body."""
    size = page_size if page_size > 0 else PAGE_SIZE
    skip = max(page - 1, 0) * size
    stages: list[dict[str, Any]] = []
    if match:
        stages.append({"$match": match})
    stages.extend(
        [
            {
                "$addFields": {
                    "_sort_time": _first_present_expr(TIME_FIELDS, None),
                    "_excerpt": {
                        "$substrCP": [
                            {
                                "$convert": {
                                    "input": _first_present_expr(MARKDOWN_FIELDS, ""),
                                    "to": "string",
                                    "onError": "",
                                    "onNull": "",
                                }
                            },
                            0,
                            EXCERPT_CHARS,
                        ]
                    },
                }
            },
            {"$sort": {"_sort_time": -1, "_id": -1}},
            {"$skip": skip},
            {"$limit": size},
            {"$project": {name: 0 for name in MARKDOWN_FIELDS}},
        ]
    )
    return stages


def page_href(term: str, page: int) -> str:
    """URL for a results page. Page 1 omits the page parameter."""
    params: dict[str, str] = {}
    if term:
        params["q"] = term
    if page > 1:
        params["page"] = str(page)
    query = urlencode(params)
    if query:
        return f"/admin/transaction-reports?{query}"
    return "/admin/transaction-reports"


def pagination(page: int, total: int, term: str) -> dict[str, Any]:
    """Page controls. Ellipses are ``None`` entries in ``items``."""
    total_pages = max(1, math.ceil(total / PAGE_SIZE)) if total else 1
    if total == 0:
        start = 0
        end = 0
    else:
        start = (page - 1) * PAGE_SIZE + 1
        end = min(page * PAGE_SIZE, total)

    window = {1, total_pages, page, page - 1, page + 1, page - 2, page + 2}
    numbers = [number for number in sorted(window) if 1 <= number <= total_pages]
    items: list[dict[str, Any] | None] = []
    previous_number = 0
    for number in numbers:
        if previous_number and number > previous_number + 1:
            items.append(None)
        items.append(
            {
                "n": number,
                "href": page_href(term, number),
                "active": number == page,
            }
        )
        previous_number = number

    return {
        "page": page,
        "total_pages": total_pages,
        "total": total,
        "start": start,
        "end": end,
        "prev_href": page_href(term, page - 1) if page > 1 else None,
        "next_href": page_href(term, page + 1) if page < total_pages else None,
        "items": items,
        "show": total > 0,
    }


def _coerce_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    return None


def _hours_and_minutes(age: timedelta) -> str:
    """Age under a day, without seconds. ``5h 3m``, ``44m``, or ``<1m``."""
    minutes = int(age.total_seconds() // 60)
    if minutes < 1:
        return "<1m"
    hours, mins = divmod(minutes, 60)
    if hours == 0:
        return f"{mins}m"
    if mins == 0:
        return f"{hours}h"
    return f"{hours}h {mins}m"


def _when_parts(value: Any, *, now: datetime | None = None) -> tuple[str, str]:
    moment = _coerce_datetime(value)
    if moment is None:
        return "", ""
    current = now or datetime.now(tz=UTC)
    age = current - moment
    if age.total_seconds() < 0:
        age_text = ""
    elif age.days:
        age_text = format_time_delta(age)
    else:
        age_text = _hours_and_minutes(age)
    clock = moment.strftime("%Y-%m-%d %H:%M:%S UTC")
    return clock, age_text


def _transaction_value(doc: dict[str, Any]) -> str:
    """Paid out and received amounts. A plain ``amount`` is the fallback."""
    parts = [
        text
        for text in (
            _scalar_text(doc.get("amount_paid_out")),
            _scalar_text(doc.get("amount_received")),
        )
        if text
    ]
    if parts:
        return " / ".join(parts)
    return _scalar_text(doc.get("amount")) or ""


# Maximum Invoice (Sats) used as the scale maximum for the transaction value
# bar. Falls back to the V4VConfig default when the live config cannot be read.
DEFAULT_MAX_INVOICE_PAYMENT_SATS = Decimal(155_000)

_AMOUNT_NUMBER_RE = re.compile(r"[-+]?[\d,]*\.?\d+")


def _max_invoice_sats() -> Decimal:
    """Maximum Invoice (Sats) from the live V4V config, with a safe default.

    Only reads an already-initialized V4VConfig singleton so rendering report
    cards never triggers a network fetch; otherwise the default is used.
    """
    instance = V4VConfig._instance
    if instance is None:
        return DEFAULT_MAX_INVOICE_PAYMENT_SATS
    try:
        value = instance.data.maximum_invoice_payment_sats
        if value is not None and Decimal(value) > 0:
            return Decimal(value)
    except Exception:
        logger.warning(
            "Could not read Maximum Invoice (Sats) from V4VConfig; using default",
            extra={"notification": False},
        )
    return DEFAULT_MAX_INVOICE_PAYMENT_SATS


def _best_effort_quote() -> QuoteResponse | None:
    """The stored last good quote, used to convert non-sats amounts. None on
    any problem, so report cards keep working without price data."""
    try:
        return load_last_good_quote()
    except Exception:
        return None


def _amount_to_sats(value: Any, quote: QuoteResponse | None) -> Decimal | None:
    """Best-effort conversion of one report amount to satoshis.

    Accepts plain numbers (treated as sats) and strings such as
    "8,541 sats" or "148.235 HIVE". HIVE/HBD/USD amounts are converted with
    ``quote`` when one is available. Returns None when the value cannot be
    expressed in sats.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal, Decimal128)):
        try:
            return Decimal(str(value))
        except InvalidOperation:
            return None
    text = _scalar_text(value)
    if not text:
        return None
    match = _AMOUNT_NUMBER_RE.search(text)
    if not match:
        return None
    try:
        number = Decimal(match.group(0).replace(",", ""))
    except InvalidOperation:
        return None
    # Unit tokens are whatever letters remain after stripping the number.
    unit = re.sub(r"[^a-zA-Z]", "", text).lower()
    if unit in ("", "sats", "sat", "satoshi", "satoshis"):
        return number
    if unit in ("msats", "msat", "millisatoshis"):
        return number / Decimal(1000)
    if quote is None:
        return None
    if unit == "hive":
        rate = quote.sats_hive
    elif unit == "hbd":
        rate = quote.sats_hbd
    elif unit in ("usd", "us"):
        rate = quote.sats_usd
    else:
        return None
    if not rate or rate <= 0:
        return None
    return number * rate


def _card_sats(doc: dict[str, Any], quote: QuoteResponse | None) -> Decimal | None:
    """The transaction value in sats for the value bar. The first amount that
    can be expressed in sats wins, following the same order as the displayed
    ``value`` string."""
    for field_name in ("amount_paid_out", "amount_received", "amount"):
        sats = _amount_to_sats(doc.get(field_name), quote)
        if sats is not None:
            return sats
    return None


def _nested_get(doc: dict[str, Any], path: str) -> Any:
    current: Any = doc
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _scalar_text(value: Any) -> str | None:
    if isinstance(value, str):
        text = value.strip()
        return text or None
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int) and not isinstance(value, bool):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.8g}"
    if isinstance(value, Decimal):
        return f"{value:,f}"
    if isinstance(value, Decimal128):
        return f"{value.to_decimal():,f}"
    if isinstance(value, datetime):
        clock, _age = _when_parts(value)
        return clock or None
    if isinstance(value, dict):
        for key in ("name", "account_name", "account"):
            text = _scalar_text(value.get(key))
            if text and not isinstance(value.get(key), dict):
                return text
    return None


def _first_text(doc: dict[str, Any], paths: tuple[str, ...]) -> str:
    for path in paths:
        text = _scalar_text(_nested_get(doc, path) if "." in path else doc.get(path))
        if text:
            return text
    return ""


def _markdown_source(doc: dict[str, Any]) -> str:
    """Full report body. ``markdown_text`` wins over ``markdown``."""
    for key in (*MARKDOWN_FIELDS, "_excerpt"):
        value = doc.get(key)
        if isinstance(value, str) and value.strip():
            return value
        if value is not None and not isinstance(value, str):
            return str(value)
    return ""


_BOLD_MARKERS = re.compile(r"\*\*(.+?)\*\*", re.DOTALL)


def render_card_inline(text: str) -> str:
    """Escape card text, then turn Markdown **bold** into <strong>.

    Report excerpts keep labels such as **Status:** from the stored body.
    The returned string is safe to insert as HTML.
    """
    return _BOLD_MARKERS.sub(r"<strong>\1</strong>", escape(text, quote=True))


def _plain_title(text: str) -> str:
    """Drop a leading Markdown heading marker stored in the title field."""
    stripped = text.strip()
    if stripped.startswith("#"):
        return stripped.lstrip("#").strip()
    return stripped


def _title_and_excerpt(markdown: str, explicit_title: str) -> tuple[str, str]:
    lines = markdown.splitlines()
    heading = ""
    body_start = 0
    for index, line in enumerate(lines):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("#"):
            heading = stripped.lstrip("#").strip()
            body_start = index + 1
        break
    title = _plain_title(explicit_title) or heading
    body = "\n".join(lines[body_start:]).strip()
    if len(body) > 280:
        body = body[:277].rstrip() + "..."
    return title, body


def _status_color(status: str) -> str:
    text = status.lower()
    if any(word in text for word in ("fail", "error", "cancel")):
        return "danger"
    if any(word in text for word in ("stall", "partial", "warn", "pending")):
        return "warning"
    if any(word in text for word in ("ok", "complete", "success", "clean")):
        return "success"
    return "secondary"


def _field_label(key: str) -> str:
    return key.replace("_", " ").strip().title()


def normalize_card(
    doc: dict[str, Any], quote: QuoteResponse | None = None
) -> dict[str, Any]:
    """Card fields for one report. ``markdown`` is the full text when present.

    ``quote`` is the best-effort price quote used to convert non-sats amounts
    into the sats value shown on the transaction value bar.
    """
    when_value = None
    for name in TIME_FIELDS:
        if doc.get(name) is not None:
            when_value = doc.get(name)
            break
    when_display, age = _when_parts(when_value)
    markdown = _markdown_source(doc)
    explicit_title = _scalar_text(doc.get("title")) or ""
    title, excerpt = _title_and_excerpt(markdown, explicit_title)
    summary = _scalar_text(doc.get("summary")) or ""
    status = _scalar_text(doc.get("status")) or ""
    shown = set(HIDDEN_CARD_FIELDS) | {
        "title",
        "summary",
        "status",
        "short_id",
        "chain_id",
        "flow_type",
        "direction",
        "amount",
        "amount_paid_out",
        "amount_received",
        "group_id",
    }
    extras: list[dict[str, str]] = []
    for key in sorted(doc):
        if key in shown or key.startswith("_"):
            continue
        text = _scalar_text(doc.get(key))
        if not text:
            continue
        if len(text) > 160:
            text = text[:157].rstrip() + "..."
        extras.append({"label": _field_label(str(key)), "value": text})
        if len(extras) == 6:
            break

    report_id = str(doc.get("_id", ""))
    return {
        "id": report_id,
        "account_name": _first_text(doc, ACCOUNT_FIELDS),
        "short_id": _scalar_text(doc.get("short_id")) or _scalar_text(doc.get("chain_id")) or "",
        "group_id": _scalar_text(doc.get("group_id")) or "",
        "title": title or "Transaction report",
        "summary": summary,
        "summary_html": render_card_inline(summary),
        "excerpt": excerpt,
        "excerpt_html": render_card_inline(excerpt),
        "status": status,
        "status_color": _status_color(status) if status else "",
        "flow_type": _scalar_text(doc.get("flow_type")) or "",
        "direction": _scalar_text(doc.get("direction")) or "",
        "amount": _scalar_text(doc.get("amount")) or "",
        "value": _transaction_value(doc),
        **_value_bar_fields(doc, quote),
        "when_display": when_display,
        "age": age,
        "extras": extras,
        "markdown": markdown if any(name in doc for name in MARKDOWN_FIELDS) else "",
    }


def _value_bar_fields(
    doc: dict[str, Any],
    quote: QuoteResponse | None,
) -> dict[str, Any]:
    """Fields for the transaction value bar: how much the transaction is
    worth in sats, scaled to the Maximum Invoice (Sats)."""
    max_sats = _max_invoice_sats()
    sats = _card_sats(doc, quote)
    if sats is None:
        return {
            "value_sats": None,
            "value_sats_fmt": "",
            "value_percent": None,
            "max_invoice_sats_fmt": f"{max_sats:,.0f}",
        }
    percent = float(sats) / float(max_sats) * 100
    percent = min(100.0, max(0.0, percent))
    return {
        "value_sats": round(float(sats), 2),
        "value_sats_fmt": f"{sats:,.0f}",
        "value_percent": round(percent, 2),
        "max_invoice_sats_fmt": f"{max_sats:,.0f}",
    }


@dataclass
class ReportPage:
    """One page of cards plus the pager."""

    cards: list[dict[str, Any]] = field(default_factory=list)
    total: int = 0
    page: int = 1
    term: str = ""
    error: str | None = None

    @property
    def pager(self) -> dict[str, Any]:
        return pagination(self.page, self.total, self.term)


def _collection():
    return InternalConfig.db[COLLECTION_NAME]


async def load_recent_report_cards(limit: int = 3) -> list[dict[str, Any]]:
    """The newest reports, for the admin home page. Newest is first."""
    size = PAGE_SIZE if limit < 1 else min(limit, PAGE_SIZE)
    cursor = await _collection().aggregate(list_pipeline({}, 1, page_size=size))
    docs = await cursor.to_list(length=size)
    quote = _best_effort_quote()
    return [normalize_card(doc, quote) for doc in docs]


async def load_report_page(term: str, page: int) -> ReportPage:
    """Load one page. ``page`` is 1-based."""
    page = max(page, 1)
    match = search_filter(term)
    collection = _collection()
    total = await collection.count_documents(match)
    if total == 0:
        return ReportPage(cards=[], total=0, page=1, term=term)
    total_pages = max(1, math.ceil(total / PAGE_SIZE))
    page = min(page, total_pages)
    cursor = await collection.aggregate(list_pipeline(match, page))
    docs = await cursor.to_list(length=PAGE_SIZE)
    quote = _best_effort_quote()
    return ReportPage(
        cards=[normalize_card(doc, quote) for doc in docs],
        total=total,
        page=page,
        term=term,
    )


async def load_report(report_id: str) -> dict[str, Any] | None:
    """Find one report by Mongo ``_id`` (ObjectId or string)."""
    collection = _collection()
    candidates: list[Any] = []
    if ObjectId.is_valid(report_id):
        try:
            candidates.append(ObjectId(report_id))
        except InvalidId:
            pass
    candidates.append(report_id)
    seen: set[str] = set()
    for candidate in candidates:
        key = str(candidate)
        if key in seen:
            continue
        seen.add(key)
        doc = await collection.find_one({"_id": candidate})
        if doc:
            return doc
    return None


def _search_error_message(exc: Exception) -> str:
    if isinstance(exc, InvalidReportSearch):
        return "That search is not a valid regular expression."
    if isinstance(exc, OperationFailure):
        return "That search could not be run. Check the regular expression and try again."
    logger.warning(
        "Transaction reports page failed to read the collection",
        extra={"notification": False, "error": str(exc)[:300]},
    )
    return "Transaction reports could not be loaded."


@router.get("/", response_class=HTMLResponse)
async def transaction_reports_page(
    request: Request,
    q: str | None = None,
    short_id: str | None = None,
    page: int = 1,
):
    """Card grid of transaction reports, 21 per page."""
    if not templates or not nav_manager:
        raise RuntimeError("Templates and navigation not initialized")

    term = search_term(q, short_id)
    async with asyncio.TaskGroup() as tasks:
        sanity_task = tasks.create_task(run_all_sanity_checks())
        pending_task = tasks.create_task(PendingTransaction.list_all_str())
        try:
            report_page = await load_report_page(term, page)
        except Exception as exc:
            report_page = ReportPage(term=term, page=1, error=_search_error_message(exc))

    return templates.TemplateResponse(
        request,
        "transaction_reports/index.html.jinja",
        {
            "request": request,
            "title": "Transaction Reports",
            "nav_items": nav_manager.get_navigation_items("/admin/transaction-reports"),
            "breadcrumbs": nav_manager.get_breadcrumbs("/admin/transaction-reports"),
            "pending_transactions": pending_task.result(),
            "sanity_results": sanity_task.result(),
            "q": term,
            "reports": report_page.cards,
            "pager": report_page.pager,
            "error": report_page.error,
            "page_size": PAGE_SIZE,
        },
    )


@router.get("/item")
async def transaction_report_item(report_id: str = "") -> dict[str, Any]:
    """Full markdown for the card the operator clicked."""
    if not report_id:
        raise HTTPException(status_code=404, detail="Transaction report not found")
    try:
        doc = await load_report(report_id)
    except Exception as exc:
        logger.warning(
            "Transaction report lookup failed",
            extra={"notification": False, "error": str(exc)[:300]},
        )
        raise HTTPException(status_code=404, detail="Transaction report not found") from exc
    if not doc:
        raise HTTPException(status_code=404, detail="Transaction report not found")
    card = normalize_card(doc)
    return {
        "id": card["id"],
        "account_name": card["account_name"],
        "short_id": card["short_id"],
        "title": card["title"],
        "when_display": card["when_display"],
        "age": card["age"],
        "markdown": _markdown_source(doc) if any(name in doc for name in MARKDOWN_FIELDS) else "",
    }

"""Admin page for transaction reports written by an outside system."""

import inspect
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.testclient import TestClient

from v4vapp_backend_v2.accounting.pipelines.simple_pipelines import (
    filter_by_account_as_of_date_query,
)
from v4vapp_backend_v2.accounting.sanity_checks import SanityCheckResults
from v4vapp_backend_v2.admin.admin_app import AdminApp
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.admin.routers import dashboard_api, transaction_reports
from v4vapp_backend_v2.admin.routers.transaction_reports import (
    PAGE_SIZE,
    InvalidReportSearch,
    ReportPage,
    _when_parts,
    list_pipeline,
    normalize_card,
    pagination,
    render_card_inline,
    search_filter,
    search_term,
)

TEMPLATES = "src/v4vapp_backend_v2/admin/templates"
STATIC = "src/v4vapp_backend_v2/admin/static"


def _doc(**extra):
    doc = {
        "_id": "report-1",
        "account_name": "alice",
        "short_id": "8739_6a67db_1",
        "markdown": "# Paid the customer\n\nSent 10 HIVE after the Lightning payment.",
        "timestamp": datetime(2026, 11, 22, 7, 5, tzinfo=UTC),
        "status": "completed",
        "flow_type": "external_to_hive",
        "summary": "10 HIVE out",
    }
    doc.update(extra)
    return doc


@pytest.fixture
def client(monkeypatch):
    async def no_pending():
        return []

    async def no_sanity():
        return SanityCheckResults()

    async def no_reports(term, page):
        return ReportPage(cards=[], total=0, page=page, term=term)

    monkeypatch.setattr(transaction_reports.PendingTransaction, "list_all_str", no_pending)
    monkeypatch.setattr(transaction_reports, "run_all_sanity_checks", no_sanity)
    monkeypatch.setattr(transaction_reports, "load_report_page", no_reports)

    app = FastAPI()
    app.mount("/admin/static", StaticFiles(directory=STATIC), name="static")
    templates = Jinja2Templates(directory=TEMPLATES)
    templates.env.globals["sidebar_color"] = "#2563eb"
    templates.env.globals["favicon_path"] = "/admin/static/favicon/favicon_dev/favicon.ico"
    templates.env.globals["favicon_manifest"] = ""
    transaction_reports.set_templates_and_nav(templates, NavigationManager())
    app.include_router(transaction_reports.router, prefix="/admin/transaction-reports")
    with TestClient(app) as test_client:
        yield test_client


def test_navigation_puts_transaction_reports_after_the_dashboard():
    items = NavigationManager().get_navigation_items("/admin/transaction-reports")
    names = [item.name for item in items]
    assert names.index("Transaction Reports") == names.index("Dashboard") + 1
    current = next(item for item in items if item.name == "Transaction Reports")
    assert current.active
    assert current.url == "/admin/transaction-reports"
    crumbs = NavigationManager().get_breadcrumbs("/admin/transaction-reports")
    assert crumbs[-1]["name"] == "Transaction Reports"


def test_admin_app_mounts_transaction_reports_router():
    source = inspect.getsource(AdminApp._setup_routers)
    assert "transaction_reports" in source
    assert "/admin/transaction-reports" in source


def test_short_id_search_uses_the_same_regex_as_ledger_entries():
    pattern = r"^8739_6a67db_1"
    ledger = filter_by_account_as_of_date_query(short_id=pattern)
    report = search_filter(pattern)
    assert ledger["short_id"] == {"$regex": pattern}
    assert {"short_id": {"$regex": pattern}} in report["$or"]
    assert {"account.name": {"$regex": pattern}} in report["$or"]


def test_blank_search_matches_every_report():
    assert search_filter("  ") == {}
    assert search_term(None, " 8739_6a67db_1 ") == "8739_6a67db_1"
    assert search_term("alice", "8739_6a67db_1") == "alice"


def test_invalid_regular_expression_is_rejected():
    with pytest.raises(InvalidReportSearch):
        search_filter("(")


def test_pages_are_newest_first_and_hold_twenty_one_cards():
    stages = list_pipeline({"short_id": {"$regex": "alice"}}, 2)
    assert stages[0] == {"$match": {"short_id": {"$regex": "alice"}}}
    assert {"$sort": {"_sort_time": -1, "_id": -1}} in stages
    assert {"$skip": PAGE_SIZE} in stages
    assert {"$limit": PAGE_SIZE} in stages
    assert {"$project": {"markdown_text": 0, "markdown": 0}} in stages
    add_fields = next(stage["$addFields"] for stage in stages if "$addFields" in stage)
    assert add_fields["_sort_time"]["$ifNull"][0] == "$timestamp"
    assert PAGE_SIZE == 21


def test_home_page_asks_for_three_reports():
    stages = list_pipeline({}, 1, page_size=3)
    assert {"$skip": 0} in stages
    assert {"$limit": 3} in stages
    assert {"$project": {"markdown_text": 0, "markdown": 0}} in stages


def test_card_reads_account_name_short_id_and_markdown_heading():
    card = normalize_card(_doc())
    assert card["account_name"] == "alice"
    assert card["short_id"] == "8739_6a67db_1"
    assert card["title"] == "Paid the customer"
    assert "Sent 10 HIVE" in card["excerpt"]
    assert card["status_color"] == "success"
    assert card["when_display"] == "2026-11-22 07:05:00 UTC"
    assert card["markdown"].startswith("# Paid the customer")


def test_recent_age_is_hours_and_minutes_and_value_is_both_amounts():
    now = datetime(2026, 12, 2, 19, 21, 34, tzinfo=UTC)
    _clock, age = _when_parts(datetime(2026, 12, 2, 14, 18, 23, tzinfo=UTC), now=now)
    assert age == "5h 3m"
    _clock, minutes_only = _when_parts(datetime(2026, 12, 2, 18, 36, 50, tzinfo=UTC), now=now)
    assert minutes_only == "44m"
    _clock, under_a_minute = _when_parts(datetime(2026, 12, 2, 19, 21, 10, tzinfo=UTC), now=now)
    assert under_a_minute == "<1m"
    _clock, older = _when_parts(datetime(2026, 11, 30, 16, 21, 34, tzinfo=UTC), now=now)
    assert older == "2 days, 3 hours"

    card = normalize_card(
        {
            "_id": "yEtB_ZdeEG",
            "customer": "privex",
            "amount_paid_out": "148.235 HIVE",
            "amount_received": "8,541 sats",
            "direction": "Bitcoin sats → HIVE",
            "duration": "18 seconds",
            "rate": "57 sats/HIVE",
        }
    )
    assert card["value"] == "148.235 HIVE / 8,541 sats"
    labels = [extra["label"] for extra in card["extras"]]
    assert "Amount Paid Out" not in labels
    assert "Amount Received" not in labels
    assert card["direction"] == "Bitcoin sats → HIVE"


def test_card_falls_back_to_nested_account_name():
    card = normalize_card(
        {
            "_id": "report-2",
            "account": {"name": "canelo23"},
            "chain_id": "UgHwltigMX",
            "_excerpt": "Partial note",
            "status": "stalled",
            "custom_note": "needs a second look",
        }
    )
    assert card["account_name"] == "canelo23"
    assert card["short_id"] == "UgHwltigMX"
    assert card["title"] == "Transaction report"
    assert card["excerpt"] == "Partial note"
    assert card["status_color"] == "warning"
    assert card["markdown"] == ""
    assert {"label": "Custom Note", "value": "needs a second look"} in card["extras"]


def test_card_value_bar_scales_sats_amount_to_maximum_invoice(monkeypatch):
    monkeypatch.setattr(
        transaction_reports, "_max_invoice_sats", lambda: Decimal(10_000)
    )
    card = normalize_card(_doc(amount_received="2,500 sats"))
    assert card["value_sats"] == 2500.0
    assert card["value_percent"] == 25.0
    assert card["max_invoice_sats_fmt"] == "10,000"


def test_card_value_bar_caps_at_one_hundred_percent(monkeypatch):
    monkeypatch.setattr(transaction_reports, "_max_invoice_sats", lambda: Decimal(1_000))
    card = normalize_card(_doc(amount_received="50,000 sats"))
    assert card["value_percent"] == 100.0


def test_card_value_bar_converts_hive_amount_with_quote():
    class FakeQuote:
        sats_hive = Decimal(500)
        sats_hbd = Decimal(400)
        sats_usd = Decimal(1)

    card = normalize_card(_doc(amount_paid_out="148.235 HIVE"), FakeQuote())
    assert card["value_sats"] == round(148.235 * 500, 2)


def test_card_without_convertible_amount_has_no_bar():
    card = normalize_card(_doc(amount_paid_out="148.235 HIVE"))
    assert card["value_sats"] is None
    assert card["value_percent"] is None


def test_amount_to_sats_handles_units_and_plain_numbers():
    assert transaction_reports._amount_to_sats("8,541 sats", None) == Decimal(8541)
    assert transaction_reports._amount_to_sats("1,000 msats", None) == Decimal(1)
    assert transaction_reports._amount_to_sats("1234", None) == Decimal(1234)
    assert transaction_reports._amount_to_sats("no number here", None) is None


def test_pager_shows_twenty_one_per_page():
    pager = pagination(1, 22, "alice")
    assert pager["start"] == 1
    assert pager["end"] == 21
    assert pager["total_pages"] == 2
    assert pager["prev_href"] is None
    assert pager["next_href"] == "/admin/transaction-reports?q=alice&page=2"
    second = pagination(2, 22, "alice")
    assert second["start"] == 22
    assert second["end"] == 22
    assert second["prev_href"] == "/admin/transaction-reports?q=alice"


def test_page_renders_three_across_cards_and_search(client, monkeypatch):
    async def two_reports(term, page):
        older = _doc(
            _id="older",
            account_name="zena",
            short_id="1000_old_1",
            markdown="Older report",
        )
        newer = _doc(_id="newer", account_name="alice")
        return ReportPage(
            cards=[normalize_card(newer), normalize_card(older)],
            total=22,
            page=page,
            term=term,
        )

    monkeypatch.setattr(transaction_reports, "load_report_page", two_reports)
    response = client.get("/admin/transaction-reports", params={"q": "alice"})
    assert response.status_code == 200
    html = response.text
    assert 'class="report-grid"' in html
    assert "repeat(3, minmax(0, 1fr))" in html
    assert 'id="report-search"' in html
    assert 'name="q"' in html
    assert 'value="alice"' in html
    assert "21 reports per page" in html
    assert html.index('data-report-id="newer"') < html.index('data-report-id="older"')
    assert html.index(">alice</h2>") < html.index(">zena</h2>")
    assert "Showing 1–21 of 22" in html
    assert "page=2" in html
    assert "/admin/ledger-entries?short_id=8739_6a67db_1" in html
    assert 'data-report-id="newer"' in html
    assert "/admin/transaction-reports/item?report_id=" in html
    open_report = html.split("function openReport", 1)[1].split("function cardFromEvent", 1)[0]
    assert open_report.index("setSourceVisible(false)") < open_report.index("modal.show()")
    assert "URLSearchParams(window.location.search).get('open')" in html
    assert "if (openId) openReport(openId);" in html


def test_invalid_search_is_shown_on_the_page(client, monkeypatch):
    async def boom(term, page):
        raise InvalidReportSearch("bad")

    monkeypatch.setattr(transaction_reports, "load_report_page", boom)
    response = client.get("/admin/transaction-reports", params={"q": "("})
    assert response.status_code == 200
    assert "not a valid regular expression" in response.text
    assert 'id="report-grid"' not in response.text


def test_item_endpoint_returns_full_markdown(client, monkeypatch):
    async def one_report(report_id):
        assert report_id == "report-1"
        return _doc()

    monkeypatch.setattr(transaction_reports, "load_report", one_report)
    response = client.get("/admin/transaction-reports/item", params={"report_id": "report-1"})
    assert response.status_code == 200
    body = response.json()
    assert body["account_name"] == "alice"
    assert body["short_id"] == "8739_6a67db_1"
    assert "Sent 10 HIVE" in body["markdown"]


def test_card_renders_status_heading_as_bold():
    """Home and report cards show **Status:** as bold, and still escape HTML."""
    assert render_card_inline("**Status:** ✅ Completed") == (
        "<strong>Status:</strong> ✅ Completed"
    )
    assert render_card_inline("**A** and **B**") == "<strong>A</strong> and <strong>B</strong>"
    assert render_card_inline("**<img src=x>**") == "<strong>&lt;img src=x&gt;</strong>"
    assert render_card_inline("**Status: open") == "**Status: open"

    card = normalize_card(
        {
            "_id": "yEtB_ZdeEG",
            "markdown_text": "# 🌟 Transaction Report: yEtB/ZdeEG\n\n**Status:** ✅ Completed\n",
            "summary": "**Status:** sent",
        }
    )
    assert card["excerpt"] == "**Status:** ✅ Completed"
    assert card["excerpt_html"] == "<strong>Status:</strong> ✅ Completed"
    assert card["summary_html"] == "<strong>Status:</strong> sent"
    assert "**" not in card["excerpt_html"]


def test_report_page_renders_status_heading_as_bold(client, monkeypatch):
    async def one_page(term, page):
        doc = _doc(
            markdown_text="# Report\n\n**Status:** ✅ Completed\n",
            summary="**Status:** sent",
        )
        return ReportPage(cards=[normalize_card(doc)], total=1, page=1, term=term)

    monkeypatch.setattr(transaction_reports, "load_report_page", one_page)
    response = client.get("/admin/transaction-reports")
    assert response.status_code == 200
    assert "<strong>Status:</strong> ✅ Completed" in response.text
    assert "<strong>Status:</strong> sent" in response.text
    assert "**Status:**" not in response.text


def test_direction_sits_in_a_blue_badge_next_to_status(client, monkeypatch):
    async def one_page(term, page):
        doc = _doc(
            status="Completed",
            direction="Keepsats sats → Bitcoin external",
            flow_type="keepsats_to_external",
        )
        return ReportPage(cards=[normalize_card(doc)], total=1, page=1, term=term)

    monkeypatch.setattr(transaction_reports, "load_report_page", one_page)
    html = client.get("/admin/transaction-reports").text
    status_at = html.index(">Completed</span>")
    direction_at = html.index("Keepsats sats → Bitcoin external")
    assert status_at < direction_at
    badge = html[html.rindex("<span", 0, direction_at) : html.index("</span>", direction_at)]
    assert "text-bg-primary" in badge
    assert html.count("Keepsats sats → Bitcoin external") == 1


def test_home_cards_put_direction_in_a_blue_badge():
    template = Path("src/v4vapp_backend_v2/admin/templates/dashboard.html.jinja").read_text()
    render = template.split("function renderRecentReports", 1)[1].split(
        "function renderSanity", 1
    )[0]
    assert "badge text-bg-primary text-wrap" in render
    assert "report.direction" in render
    assert render.index("report.status") < render.index("report.direction")
    assert "bits.push" not in render


def test_home_page_inserts_formatted_card_text():
    template = Path(
        "src/v4vapp_backend_v2/admin/templates/dashboard.html.jinja"
    ).read_text()
    assert "cardInline(report, 'summary_html', 'summary')" in template
    assert "cardInline(report, 'excerpt_html', 'excerpt')" in template
    inline = template.split("function cardInline", 1)[1].split("function escHtml", 1)[0]
    assert "return String(report[htmlKey])" in inline


def test_markdown_text_is_the_report_body(client, monkeypatch):
    """The outside writer stores the report in markdown_text, not markdown."""
    doc = {
        "_id": "yEtB_ZdeEG",
        "customer": "privex",
        "short_id": "yEtB_ZdeEG",
        "chain_id": "yEtB/ZdeEG",
        "title": "# 🌟 Transaction Report: yEtB/ZdeEG",
        "status": "✅ Completed",
        "timestamp": datetime(2026, 12, 1, 14, 18, 23, tzinfo=UTC),
        "uploaded_at": datetime(2026, 12, 1, 16, 54, 28, tzinfo=UTC),
        "markdown_text": "# 🌟 Transaction Report: yEtB/ZdeEG\n\n**Status:** ✅ Completed\n",
    }
    card = normalize_card(doc)
    assert card["account_name"] == "privex"
    assert card["title"] == "🌟 Transaction Report: yEtB/ZdeEG"
    assert card["markdown"].startswith("# 🌟 Transaction Report")
    assert "Completed" in card["excerpt"]
    assert card["when_display"] == "2026-12-01 14:18:23 UTC"

    async def one_report(report_id):
        assert report_id == "yEtB_ZdeEG"
        return doc

    monkeypatch.setattr(transaction_reports, "load_report", one_report)
    response = client.get(
        "/admin/transaction-reports/item", params={"report_id": "yEtB_ZdeEG"}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["markdown"].startswith("# 🌟 Transaction Report")
    assert "This report has no markdown" not in body["markdown"]


def test_missing_report_is_not_found(client, monkeypatch):
    async def missing(report_id):
        return None

    monkeypatch.setattr(transaction_reports, "load_report", missing)
    response = client.get("/admin/transaction-reports/item", params={"report_id": "nope"})
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_dashboard_recent_reports_omit_markdown(monkeypatch):
    card = normalize_card(_doc())
    assert card["markdown"]

    async def three(limit):
        assert limit == 3
        return [card]

    monkeypatch.setattr(dashboard_api, "load_recent_report_cards", three)
    response = await dashboard_api.dashboard_recent_transaction_reports()
    body = json.loads(response.body)
    report = body["reports"][0]
    assert "markdown" not in report
    assert report["account_name"] == "alice"
    assert report["short_id"] == "8739_6a67db_1"
    assert set(report) == set(dashboard_api._RECENT_REPORT_FIELDS)
    assert "Sent 10 HIVE" in report["excerpt_html"]


@pytest.mark.asyncio
async def test_dashboard_recent_reports_keep_the_value_bar_fields(monkeypatch):
    card = normalize_card(_doc(amount_received="2,500 sats"))

    async def three(limit):
        assert limit == 3
        return [card]

    monkeypatch.setattr(dashboard_api, "load_recent_report_cards", three)
    response = await dashboard_api.dashboard_recent_transaction_reports()
    report = json.loads(response.body)["reports"][0]
    assert report["value_sats"] == 2500.0
    assert report["value_sats_fmt"] == "2,500"
    assert report["value_percent"] is not None
    assert report["max_invoice_sats_fmt"]


@pytest.mark.asyncio
async def test_dashboard_recent_reports_reports_a_read_failure(monkeypatch):
    async def boom(limit):
        assert limit == 3
        raise RuntimeError("mongo down")

    monkeypatch.setattr(dashboard_api, "load_recent_report_cards", boom)
    response = await dashboard_api.dashboard_recent_transaction_reports()
    body = json.loads(response.body)
    assert body["reports"] == []
    assert body["error"] == "Transaction reports could not be loaded."

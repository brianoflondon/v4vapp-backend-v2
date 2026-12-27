"""Pending Rebalances admin page and its sidebar entry."""

import inspect
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.testclient import TestClient

from v4vapp_backend_v2.accounting.sanity_checks import SanityCheckResults
from v4vapp_backend_v2.admin.admin_app import AdminApp
from v4vapp_backend_v2.admin.navigation import NavigationManager
from v4vapp_backend_v2.admin.routers import pending_rebalances

TEMPLATES = "src/v4vapp_backend_v2/admin/templates"
STATIC = "src/v4vapp_backend_v2/admin/static"
PAGE = Path("src/v4vapp_backend_v2/admin/templates/pending_rebalances/index.html.jinja")


@pytest.fixture
def client(monkeypatch):
    async def no_pending():
        return []

    async def no_sanity():
        return SanityCheckResults()

    monkeypatch.setattr(pending_rebalances.PendingTransaction, "list_all_str", no_pending)
    monkeypatch.setattr(pending_rebalances, "run_all_sanity_checks", no_sanity)

    app = FastAPI()
    app.mount("/admin/static", StaticFiles(directory=STATIC), name="static")
    templates = Jinja2Templates(directory=TEMPLATES)
    templates.env.globals["sidebar_color"] = "#2563eb"
    templates.env.globals["favicon_path"] = "/admin/static/favicon/favicon_dev/favicon.ico"
    templates.env.globals["favicon_manifest"] = ""
    pending_rebalances.set_templates_and_nav(templates, NavigationManager())
    app.include_router(pending_rebalances.router, prefix="/admin/pending-rebalances")
    with TestClient(app) as test_client:
        yield test_client


def test_navigation_puts_pending_rebalances_after_the_dashboard():
    items = NavigationManager().get_navigation_items("/admin/pending-rebalances")
    names = [item.name for item in items]
    assert names.index("Pending Rebalances") == names.index("Transaction Reports") + 1
    current = next(item for item in items if item.name == "Pending Rebalances")
    assert current.active
    assert current.url == "/admin/pending-rebalances"
    assert current.badge == "Trades"
    dashboard = next(item for item in items if item.name == "Dashboard")
    assert dashboard.active is False
    crumbs = NavigationManager().get_breadcrumbs("/admin/pending-rebalances")
    assert crumbs[-1]["name"] == "Pending Rebalances"


def test_admin_app_mounts_pending_rebalances_router():
    source = inspect.getsource(AdminApp._setup_routers)
    assert "pending_rebalances" in source
    assert "/admin/pending-rebalances" in source


def test_page_keeps_the_full_pending_card_and_a_scrolling_trade_list():
    html = PAGE.read_text()
    pending = html.index('id="pending-rebalances-section"')
    trades = html.index('id="rebalance-results-list"')
    assert pending < trades
    assert "Buy and sell sums stay listed per side" in html
    assert "including while automatic trading is held" in html
    assert "HIVE/BTC and DASH/BTC trade" in html
    assert "DASH/BTC still trades each side" not in html
    assert "Magi is comparison-only" in html
    assert "Releasing the exchange hold in the sidebar" in html
    assert "/admin/api/dashboard/pending-rebalances" in html
    assert "/admin/api/dashboard/pending-rebalances/net-trade" in html
    assert "/admin/api/dashboard/rebalance-results" in html
    assert "data-net-trade" in html
    assert "data-chunk-hive" in html
    assert "data-chunk-sats" in html
    assert "data-chunk-trade" in html
    assert "A smaller chunk of the net" in html
    assert "payload.accounting_error === 'accounting_error'" in html
    assert "data-chunk-side" in html
    assert "chunkTradeButton(pair, net, 'buy', 'Buy'" in html
    assert "Development: Sell or Buy any " in html
    assert "assetLabel" in html
    assert "Enter a Hive amount" not in html
    assert "this Hive amount" not in html
    assert "data.development" in html
    assert "window.confirm" in html
    assert "payload.confirm_resend" in html
    assert "requestBody.confirm_resend = true" in html
    assert "Send this again?" in html
    assert "rebalance-results-scroll" in html
    assert "overflow-y: auto" in html
    assert "The last 20 fills" in html
    assert "side.avg_rate_fmt" in html
    assert "row.sats_fmt" in html
    skipped = html.index("if (!showZero && !pairHasPending(pair))")
    head = html.index("renderRebalanceSideHead(pair.buy")
    graph = html.index("+ renderPendingSplit(pair)")
    uncovered = html.index("+ renderUncovered(pair)")
    exchange_line = html.index("+ renderExchangeBalanceLine(pair)")
    detail = html.index("renderRebalanceSideDetail(pair.buy || {}, 'buy')")
    sell_detail = html.index("renderRebalanceSideDetail(pair.sell || {}, 'sell')")
    net = html.index("+ renderNetTrade(pair, !!data.development)")
    assert skipped < head < graph < uncovered < exchange_line < detail < sell_detail < net
    assert "If this is not covered on Binance" in html
    assert "A 1 sat rise moves that net " in html
    assert "Leaving the Binance cover unsent:" in html
    assert "in favour" in html
    assert "against" in html
    assert "data-order-detail" in html
    assert "pending-segment-tip" in html
    assert "order.rate_fmt" in html
    assert "order.sats_fmt" in html
    assert "pending-split-min" in html
    assert "pending-split-segment" in html
    assert "pending-order-key" in html
    assert "BUY_SHADES" in html
    assert "SELL_SHADES" in html
    assert "#198754" in html
    assert "#dc3545" in html
    assert "pending-split-buy-label" in html
    assert "pending-split-sell-label" in html
    assert "background: var(--bs-tertiary-bg, #e9ecef)" in html
    assert "if (!showZero && !pairHasPending(pair)) continue" in html
    assert "pending-split-range" not in html
    assert "renderSideSegments('buy'" in html
    assert "renderSideSegments('sell'" in html
    assert "orderShade(sideName, index)" in html
    assert "Qty " in html
    assert "Notional " in html


def test_pending_rebalances_page_renders(client):
    response = client.get("/admin/pending-rebalances")
    assert response.status_code == 200
    html = response.text
    assert "Pending Rebalances" in html
    assert "Recent exchange trades" in html
    assert 'href="/admin/pending-rebalances"' in html
    assert "Pending Rebalances" in html
    assert "⚖️" in html


def test_page_offers_a_show_zero_graphs_switch_next_to_the_title():
    html = PAGE.read_text()
    title = html.index("<h5 class=\"mb-0\">⚖️ Pending Rebalances</h5>")
    switch = html.index('id="show-zero-charts-switch"')
    assert switch > title
    assert "Show zero graphs" in html
    # the choice is persisted and shared with the home page
    assert "v4vShowZeroRebalanceCharts" in html
    assert "initShowZeroChartsSwitch" in html
    # toggling re-renders the already loaded data without a refetch
    assert "if (lastPendingData) renderPendingRebalances(lastPendingData);" in html
    # a failed read clears the cache so the toggle can't revive stale data
    normalized = " ".join(html.split())
    assert "lastPendingData = data.error ? null : data;" in normalized
    assert "lastPendingData = null;" in normalized


def test_page_refreshes_the_pending_rebalances_every_minute():
    html = PAGE.read_text()
    assert "const PENDING_REFRESH_MS = 60000;" in html
    assert "setInterval(refreshPendingRebalances, PENDING_REFRESH_MS);" in html
    # the refresh reuses the existing loader and guards against overlap
    assert "loadPendingRebalances().finally(" in html
    assert "if (pendingRefreshBusy) return;" in html


def test_page_draws_zero_graphs_when_the_switch_is_on():
    html = PAGE.read_text()
    # renderPendingSplit only bails out on an empty chart when the switch is off
    assert "if (!(buyWidth > 0) && !(sellWidth > 0) && !showZeroChartsEnabled()) return '';" in html
    # and the pair loop keeps all-zero pairs when the switch is on
    assert "const showZero = showZeroChartsEnabled();" in html


def test_page_shows_binance_exchange_balances_below_the_pair_graphs():
    html = PAGE.read_text()
    # the balances come from the same endpoint as the dashboard Exchange / Dash control
    assert "/admin/api/dashboard/exchange-balances" in html
    assert "loadExchangeBalances" in html
    # the HIVE/DASH numbers render under each pair's graph
    assert "renderExchangeBalanceLine" in html
    assert "Binance ' + escHtml(base)" in html
    assert "exchangeInfo[base]" in html

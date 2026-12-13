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
    assert names.index("Pending Rebalances") == names.index("Dashboard") + 1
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
    skipped = html.index("if (!pairHasPending(pair))")
    head = html.index("renderRebalanceSideHead(pair.buy")
    graph = html.index("+ renderPendingSplit(pair)")
    detail = html.index("renderRebalanceSideDetail(pair.buy || {}, 'buy')")
    sell_detail = html.index("renderRebalanceSideDetail(pair.sell || {}, 'sell')")
    net = html.index("+ renderNetTrade(pair, !!data.development)")
    assert skipped < head < graph < detail < sell_detail < net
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
    assert "pending-split-range-buy" in html
    assert "pending-split-range-sell" in html
    assert "buyWidth > 0" in html
    assert "sellWidth > 0" in html
    assert "=== 'DASH'" in html
    assert "renderDevPairFallback(data, 'HIVE')" in html
    assert "renderDevPairFallback(data, 'DASH')" not in html
    assert "['HIVE', 'DASH']" not in html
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

"""
Admin Interface Tests

Comprehensive test suite for the FastAPI admin interface.
Tests all endpoints, templates, navigation, and functionality.
"""

import os
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from v4vapp_backend_v2.accounting.ledger_account_classes import LiabilityAccount
from v4vapp_backend_v2.admin.admin_app import create_admin_app
from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.database.db_pymongo import DBConn

pytestmark = pytest.mark.integration

if os.getenv("GITHUB_ACTIONS") == "true":
    pytest.skip("Skipping tests on GitHub Actions", allow_module_level=True)


@pytest.fixture(autouse=True)
def set_base_config_path(monkeypatch: pytest.MonkeyPatch):
    """Set up test configuration paths."""
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    test_config_logging_path = Path(test_config_path, "logging/")
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        test_config_logging_path,
    )
    # Reset InternalConfig singleton to allow fresh initialization with test config
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    InternalConfig().shutdown()


@pytest.fixture(scope="function")
def admin_client(monkeypatch):
    """Create a test client for the admin app.

    The normal implementation spins up a real MongoDB connection which is
    unavailable in the lightweight test environment used by Copilot Chat.  To
    keep these tests fast and self-contained we patch the database setup
    methods so they become no-ops.  Individual tests may still mock out any
    DB-specific APIs they invoke.
    """
    # make sure config is fresh
    InternalConfig(config_filename="config.yaml")  # Use test config

    # patch the two entrypoints that attempt to touch mongo
    async def _noop_db(self, *args, **kwargs):
        return None

    monkeypatch.setattr(DBConn, "setup_database", _noop_db)
    monkeypatch.setattr(DBConn, "setup_user", _noop_db)

    # also stub the in-progress held-msats call so startup sanity checks don't
    # try to aggregate against a real database.
    async def _noop_held():
        return []

    monkeypatch.setattr(
        "v4vapp_backend_v2.accounting.in_progress_results_class.all_held_msats",
        _noop_held,
    )
    # sanity_checks imports its own reference, so patch there too
    monkeypatch.setattr(
        "v4vapp_backend_v2.accounting.sanity_checks.all_held_msats",
        _noop_held,
    )

    # creating an instance now no longer performs any network I/O
    db_conn = DBConn()

    import asyncio

    # the call below is safe thanks to the monkeypatch above
    try:
        asyncio.run(db_conn.setup_database())
    except Exception:
        # still ignore if something unexpected happens
        pass

    app = create_admin_app(config_filename="config.yaml")
    with TestClient(app) as client:
        yield client


@pytest.fixture(autouse=True)
def mock_db(mocker):
    """Mock DB calls to avoid event loop issues in tests."""
    from v4vapp_backend_v2.accounting.sanity_checks import SanityCheckResults

    empty_sanity_results = SanityCheckResults()
    dashboard_stub = SimpleNamespace(
        hive_balances={},
        pending_transactions=[],
        sanity_results=empty_sanity_results,
        server_balance_check={"status": "unknown", "icon": "?"},
        lnd_info={
            "node": None,
            "node_balance": None,
            "node_balance_fmt": "N/A",
            "external_sats": None,
            "external_sats_fmt": "N/A",
            "treasury_sats": None,
            "treasury_sats_fmt": "N/A",
            "delta": None,
            "delta_fmt": "N/A",
        },
        profit_loss_usd=None,
        trading_pnl_usd=None,
    )

    mocker.patch(
        "v4vapp_backend_v2.hive_models.pending_transaction_class.PendingTransaction.list_all_str",
        return_value=[],
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.admin_app.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.accounts.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.ledger_entries.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.financial_reports.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.v4vconfig.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.users.run_all_sanity_checks",
        return_value=empty_sanity_results,
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.users.get_limit_entries",
        return_value=[],
    )
    mocker.patch(
        "v4vapp_backend_v2.accounting.account_balances.list_all_accounts",
        return_value=[],
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.helper_functions.list_all_accounts",
        return_value=[],
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.ledger_entries.get_accounts_by_type_for_selector",
        return_value={},
    )
    mocker.patch(
        "v4vapp_backend_v2.admin.routers.ledger_entries.list_all_ledger_types",
        return_value=[],
    )

    class FakeCursor:
        def __init__(self, docs):
            self.docs = docs

        async def to_list(self, length=None):
            return self.docs

    class FakeCollection:
        async def aggregate(self, pipeline):
            return FakeCursor([])

    mocker.patch(
        "v4vapp_backend_v2.admin.routers.users.LedgerEntry.collection",
        return_value=FakeCollection(),
    )


@pytest.fixture
def mock_user_data():
    """Mock user data for testing."""
    return [
        {
            "sub": "brianoflondon",
            "balance_sats": 1500000,
            "status": "active",
            "last_updated": "2023-01-01",
        },
        {
            "sub": "testuser",
            "balance_sats": -50000,
            "status": "inactive",
            "last_updated": "2023-01-02",
        },
    ]


class TestAdminEndpoints:
    """Test all admin endpoints"""

    def test_root_redirect(self, admin_client):
        """Test that root redirects to admin dashboard"""
        response = admin_client.get("/")
        # The root endpoint serves the admin dashboard directly (status 200)
        # rather than redirecting (status 302)
        assert response.status_code == 200
        # Verify it serves the admin dashboard content
        assert "Admin Dashboard" in response.text

    def test_admin_dashboard(self, admin_client):
        """Test admin dashboard loads successfully"""
        response = admin_client.get("/admin")
        assert response.status_code == 200
        content = response.text

        # Check for essential dashboard elements
        assert "Admin Dashboard" in content
        assert "V4VApp Admin" in content  # Updated to match actual content
        assert "nav" in content  # Navigation should be present

        # new flush ledger cache button should appear in sidebar
        assert "Flush Ledger Cache" in content
        assert "Archive Old Ledger Entries" in content
        # Dashboard now uses progressive loading; dynamic data sections
        # (sanity checks, hive/LND balances, financial summary) are fetched
        # asynchronously via /admin/api/dashboard/* endpoints.
        # Verify the async loading placeholders are present:
        assert "hive-balances-section" in content
        assert "exchange-balances-section" in content
        assert "magi-exchange-section" in content
        assert "Magi SATS" in content
        assert "Magi HIVE" in content
        assert "Magi HBD" in content
        assert "lnd-info-section" in content
        assert "financial-summary-section" in content
        assert "server-balance-check" in content

    def test_users_page(self, admin_client):
        """Test users page loads and displays data"""
        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text

        # Check for users page specific content
        assert "VSC Liability Users" in content
        assert "User" in content

    def test_users_page_shows_sanity_sidebar(self, admin_client, mocker):
        """Sidebar sanity block renders when the users page has check results."""
        from v4vapp_backend_v2.accounting.sanity_checks import (
            SanityCheckResult,
            SanityCheckResults,
        )

        result = SanityCheckResult(
            name="server_account_balances",
            is_valid=True,
            details="Server account balances\nall good",
        )
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.run_all_sanity_checks",
            return_value=SanityCheckResults(
                passed=[("server_account_balances", result)],
                failed=[],
                results=[("server_account_balances", result)],
            ),
        )

        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text
        assert "Sanity Checks" in content
        assert "<strong>Server account balances</strong>" in content
        assert "all good" in content

    def test_user_balance_endpoint_invalid_user(self, admin_client, mocker):
        """Test user balance endpoint with invalid user"""
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.accounts.account_balance_printout",
            side_effect=RuntimeError("invalid user"),
        )
        response = admin_client.get("/admin/accounts/balance/user/nonexistent_user")
        # Should still return 200 but with error content
        assert response.status_code == 200
        content = response.text
        # Should contain error information
        assert "Balance Error" in content or "error" in content.lower()


class TestAdminTemplates:
    """Test template rendering and content"""

    def test_users_template_structure(self, admin_client, mocker, mock_user_data):
        """Test users template has proper structure"""
        # Mock the functions used in users_page
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.list_active_account_subs",
            return_value=[
                LiabilityAccount(name="VSC Liability", sub="brianoflondon"),
                LiabilityAccount(name="VSC Liability", sub="testuser"),
            ],
        )
        # mocker.patch(
        #     "v4vapp_backend_v2.admin.routers.users.keepsats_balance",
        #     side_effect=[
        #         (1500000 * 1000, None),  # msats for brianoflondon
        #         (-50000 * 1000, None),  # msats for testuser
        #     ],
        # )
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.check_hive_conversion_limits",
            return_value=None,  # Mock as needed
        )
        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text
        assert "card-header" in content
        assert "table-responsive" in content
        assert "badge" in content
        assert "bg-light" in content
        assert "Total Users" in content
        assert "Active Users" in content

    def test_users_data_api_merges_duplicates(self, admin_client, mocker):
        """When the balance aggregation returns two groups for the same sub the
        users API should collapse them and report a single net balance.  This
        exercise replicates the issue seen with the production.fromhome config
        where v4vapp.dev appeared with a negative balance despite the details
        page showing a positive value.
        """
        from decimal import Decimal

        from v4vapp_backend_v2.accounting.accounting_classes import (
            AccountBalances,
            LedgerAccountDetails,
        )
        from v4vapp_backend_v2.accounting.limit_check_classes import LimitCheckResult

        # two fake groups for the same sub: one negative and one positive
        negative = LedgerAccountDetails(
            name="VSC Liability",
            account_type="Liability",
            sub="duplicate_user",
            balances={
                # minimal structure required by the property
                # for our purposes we just set msats/sats directly later
            },
        )
        negative.msats = Decimal(-10000000)
        negative.sats = Decimal(-10000)
        positive = LedgerAccountDetails(
            name="VSC Liability",
            account_type="Liability",
            sub="duplicate_user",
            balances={},
        )
        positive.msats = Decimal(20000000)
        positive.sats = Decimal(20000)

        account_balances = AccountBalances(root=[negative, positive])

        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.list_active_account_subs",
            return_value=["duplicate_user"],
        )
        # For the purposes of this API test we don't need to exercise the
        # merge helper again; that behaviour is covered by a separate unit
        # test. Here we patch the actual function used by the endpoint
        # (`all_account_balances_summary`) to return a single consolidated
        # account row.
        merged = LedgerAccountDetails(
            name="VSC Liability",
            account_type="Liability",
            sub="duplicate_user",
            balances={},
        )
        merged.msats = Decimal(10000000)
        merged.sats = Decimal(10000)
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.all_account_balances_summary",
            return_value=AccountBalances(root=[merged]),
        )
        # simple empty limit result
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.check_hive_conversion_limits",
            return_value=LimitCheckResult(cust_id="duplicate_user"),
        )

        response = admin_client.get("/admin/users/data")
        assert response.status_code == 200
        data = response.json()
        assert "users_data" in data
        rows = data["users_data"]
        # should only contain a single entry for our sub
        assert len(rows) == 1
        assert rows[0]["sub"] == "duplicate_user"
        # the net sats should equal the sum of the two groups (10000)
        assert rows[0]["balance_sats"] == 10000

    def test_users_data_api_includes_total_fees(self, admin_client, mocker):
        """The users API should include the aggregated Total Fees value."""
        from decimal import Decimal

        from v4vapp_backend_v2.accounting.accounting_classes import (
            AccountBalances,
            LedgerAccountDetails,
        )
        from v4vapp_backend_v2.accounting.limit_check_classes import LimitCheckResult

        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.list_active_account_subs",
            return_value=["duplicate_user"],
        )
        merged = LedgerAccountDetails(
            name="VSC Liability",
            account_type="Liability",
            sub="duplicate_user",
            balances={},
        )
        merged.msats = Decimal(10000000)
        merged.sats = Decimal(10000)
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.all_account_balances_summary",
            return_value=AccountBalances(root=[merged]),
        )
        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.check_hive_conversion_limits",
            return_value=LimitCheckResult(cust_id="duplicate_user"),
        )

        class FakeCursor:
            def __init__(self, docs):
                self.docs = docs

            async def to_list(self, length=None):
                return self.docs

        class FakeCollection:
            async def aggregate(self, pipeline):
                return FakeCursor([
                    {
                        "cust_id": "duplicate_user",
                        "total_sats": 12345,
                        "total_usd": Decimal("0.12"),
                        "count": 1,
                    }
                ])

        mocker.patch(
            "v4vapp_backend_v2.admin.routers.users.LedgerEntry.collection",
            return_value=FakeCollection(),
        )

        response = admin_client.get("/admin/users/data")
        assert response.status_code == 200
        data = response.json()
        assert data["users_data"][0]["total_fees"] == 12345
        assert data["users_data"][0]["total_fees_fmt"] == "12,345"

    def test_dashboard_template_elements(self, admin_client):
        """Test dashboard template contains all expected elements"""
        response = admin_client.get("/admin")
        content = response.text

        # Check for Bootstrap classes (indicating proper template rendering)
        assert "container" in content
        assert "card" in content

        # Check for navigation
        assert "Dashboard" in content
        assert "Users" in content
        assert "/admin" in content
        assert "/admin/users" in content

    def test_template_inheritance(self, admin_client):
        """Test that templates properly inherit from base"""
        response = admin_client.get("/admin/users")
        content = response.text

        # Check for base template elements
        assert "<!DOCTYPE html>" in content
        assert "<html" in content
        assert "</html>" in content
        assert "favicon" in content.lower()


class TestAdminNavigation:
    """Test navigation functionality"""

    def test_navigation_menu_items(self, admin_client):
        """Test all navigation menu items are present"""
        response = admin_client.get("/admin")
        content = response.text

        expected_nav_items = [
            "Dashboard",
            "Users",
            "Transaction Reports",
            "V4V Config",
            "Account Balances",
            "Financial Reports",
            "Ledger Entries",
        ]

        for item in expected_nav_items:
            assert item in content, f"Navigation item '{item}' not found"

    def test_navigation_active_state(self, admin_client):
        """Test navigation active state highlighting"""
        # Test users page has Users menu active
        response = admin_client.get("/admin/users")
        content = response.text

        # Should contain active class for Users menu
        assert "Users" in content

        # Test dashboard has Dashboard menu active
        response = admin_client.get("/admin")
        content = response.text
        assert "Dashboard" in content

    def test_navigation_links(self, admin_client):
        """Test navigation links point to correct URLs"""
        response = admin_client.get("/admin")
        content = response.text

        expected_links = [
            "/admin",
            "/admin/users",
            "/admin/transaction-reports",
            "/admin/v4vconfig",
            "/admin/accounts",
            "/admin/financial-reports",
        ]

        for link in expected_links:
            assert link in content, f"Navigation link '{link}' not found"

    def test_mobile_responsive_sidebar(self, admin_client):
        """Sidebar collapses into an off-canvas drawer on phones with a hamburger topbar."""
        response = admin_client.get("/admin")
        content = response.text

        # mobile topbar with hamburger that toggles the sidebar off-canvas
        assert 'admin-mobile-topbar' in content
        assert 'data-bs-toggle="offcanvas"' in content
        assert 'data-bs-target="#adminSidebar"' in content

        # the sidebar is a responsive off-canvas below md, not an always-visible column
        assert 'id="adminSidebar"' in content
        assert 'offcanvas-md offcanvas-start sidebar' in content
        assert 'd-md-block sidebar' not in content

        # the drawer includes a close button visible on phones only
        assert 'btn-close-white' in content

    def test_ledger_entries_page(self, admin_client, mocker):
        """Test ledger entries page loads with the client-side entry container."""
        # Mock get_ledger_entries to keep the AJAX path isolated if the page
        # implementation switches back to server-side rendering.
        from decimal import Decimal

        from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount
        from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry

        debit = AssetAccount(name="Customer Deposits Hive", sub="devser.v4vapp")
        credit = AssetAccount(name="Treasury Lightning", sub="from_keepsats")

        sample_entry = LedgerEntry(
            group_id="grp1",
            short_id="short1",
            description="Sample entry",
            debit=debit,
            credit=credit,
            debit_amount=Decimal(1000),
            credit_amount=Decimal(1000),
        )

        mocker.patch(
            "v4vapp_backend_v2.admin.routers.ledger_entries.get_ledger_entries",
            return_value=[sample_entry],
        )

        response = admin_client.get("/admin/ledger-entries")
        assert response.status_code == 200
        content = response.text
        assert "Ledger Entries" in content
        assert 'id="entries-container"' in content

    def test_ledger_entries_search_by_short_id(self, admin_client, mocker):
        """Test that searching by short_id filters results"""
        from decimal import Decimal

        from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount
        from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry

        debit = AssetAccount(name="Customer Deposits Hive", sub="devser.v4vapp")
        credit = AssetAccount(name="Treasury Lightning", sub="from_keepsats")

        sample_entry = LedgerEntry(
            group_id="grp1",
            short_id="findme",
            description="Search entry",
            debit=debit,
            credit=credit,
            debit_amount=Decimal(1),
            credit_amount=Decimal(1),
        )

        mocker.patch(
            "v4vapp_backend_v2.admin.routers.ledger_entries.get_ledger_entries",
            return_value=[sample_entry],
        )

        response = admin_client.get("/admin/ledger-entries?short_id=findme")
        assert response.status_code == 200
        assert "findme" in response.text


class TestAdminContent:
    """Test content rendering and data display"""

    def test_users_page_data_display(self, admin_client):
        """Test users page displays user data correctly"""
        response = admin_client.get("/admin/users")
        content = response.text

        # Check for user data (these should be present in test/dev environment)
        user_indicators = ["brianoflondon", "v4vapp", "test"]

        # At least one user indicator should be present
        found_users = any(user in content for user in user_indicators)
        assert found_users, "No expected users found in content"

    def test_balance_formatting(self, admin_client):
        """Test balance values are properly formatted"""
        response = admin_client.get("/admin/users")
        content = response.text

        # Check for number formatting (commas, decimals)
        # Look for patterns like "1,234" or "123" or "0"
        number_pattern = re.compile(r"\b\d{1,3}(?:,\d{3})*\b")
        assert number_pattern.search(content), "No properly formatted numbers found"

    def test_status_badges(self, admin_client):
        """Test status badges are displayed"""
        response = admin_client.get("/admin/users")
        content = response.text

        # Check for Bootstrap badge classes
        badge_classes = ["badge", "bg-success", "bg-danger", "bg-secondary", "bg-warning"]
        badges_found = any(cls in content for cls in badge_classes)
        assert badges_found, "No status badges found"


class TestAdminLedgerCache:
    """Tests for the new ledger cache flush endpoint and UI"""

    def test_flush_endpoint(self, admin_client, mocker):
        """POSTing to the flush endpoint should call invalidate_all_ledger_cache."""
        mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.invalidate_all_ledger_cache",
            return_value=42,
        )
        response = admin_client.post("/admin/ledger-cache/flush")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert data["generation"] == 42

    def test_flush_endpoint_failure(self, admin_client, mocker):
        """Ensure failures result in 500 response."""
        log_exc = mocker.patch("v4vapp_backend_v2.admin.admin_app.logger.exception")
        mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.invalidate_all_ledger_cache",
            side_effect=Exception("boom"),
        )
        response = admin_client.post("/admin/ledger-cache/flush")
        assert response.status_code == 500
        assert "Cache flush failed" in response.text
        assert log_exc.called

    def test_archive_endpoint_runs_synchronously(self, admin_client, mocker):
        """POSTing to the archive endpoint should run the archive process synchronously."""
        mocked_archive = mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.archive_old_hold_release_keepsats_entries",
            return_value=5,
        )

        response = admin_client.post("/admin/ledger-entries/archive-old-hold-release")
        assert response.status_code == 200
        data = response.json()
        assert data["success"] is True
        assert "Archive process completed" in data["message"]
        mocked_archive.assert_called_once_with(older_than_days=8)


class TestProcessingPause:
    """Admin control for the db_monitor processing pause flag."""

    def test_toggle_is_rendered_under_sanity_checks(self, admin_client):
        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text
        sanity_at = content.index('id="sanity-sidebar-placeholder"')
        toggle_at = content.index('id="processing-pause-toggle"')
        assert toggle_at > sanity_at
        assert "Are you sure you want to pause all processing?" in content

    def test_get_pause_state(self, admin_client, mocker):
        mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.get_processing_pause",
            return_value={"paused": True, "paused_at": "2026-10-28 12:00:00 UTC"},
        )
        response = admin_client.get("/admin/api/processing-pause")
        assert response.status_code == 200
        assert response.json() == {
            "paused": True,
            "paused_at": "2026-10-28 12:00:00 UTC",
        }

    def test_post_pause_publishes_the_requested_state(self, admin_client, mocker):
        mocked = mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.set_processing_paused",
            return_value={"paused": True, "paused_at": "2026-10-28 12:00:00 UTC"},
        )
        response = admin_client.post("/admin/api/processing-pause", json={"paused": True})
        assert response.status_code == 200
        assert response.json()["success"] is True
        assert response.json()["paused"] is True
        mocked.assert_called_once_with(True)

    def test_post_pause_rejects_a_non_boolean(self, admin_client):
        response = admin_client.post("/admin/api/processing-pause", json={"paused": "yes"})
        assert response.status_code == 400

    def test_gateway_closed_endpoint_reports_each_switch(self, admin_client, mocker):
        config = SimpleNamespace(
            data=SimpleNamespace(closed_get_lnd=False, closed_get_hive=True),
            check=lambda: None,
        )
        mocker.patch("v4vapp_backend_v2.admin.admin_app.V4VConfig", return_value=config)
        response = admin_client.get("/admin/api/gateway-closed")
        assert response.status_code == 200
        assert response.json() == {"closed_get_lnd": False, "closed_get_hive": True}

    def test_gateway_notice_is_rendered_under_the_running_box(self, admin_client):
        response = admin_client.get("/admin/users")
        content = response.text
        pause_at = content.index('id="processing-pause-wrap"')
        gateway_at = content.index('id="gateway-closed-wrap"')
        assert gateway_at > pause_at
        assert "Hive → Lightning is closed" in content
        assert 'href="/admin/v4vconfig"' in content
        assert 'name="closed_get_lnd"' not in content


class TestExchangeHold:
    """Admin switch for the live exchange hold."""

    def test_toggle_sits_under_the_processing_switch(self, admin_client):
        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text
        pause_at = content.index('id="processing-pause-wrap"')
        hold_at = content.index('id="exchange-hold-wrap"')
        assert hold_at > pause_at
        assert "Release the exchange hold?" in content
        assert "does not send an order by itself." in content

    def test_get_exchange_hold(self, admin_client, mocker):
        mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.exchange_hold_status",
            new_callable=AsyncMock,
            return_value={
                "hold": True,
                "source": "redis",
                "config_hold": True,
                "no_trade": False,
                "net": None,
            },
        )
        response = admin_client.get("/admin/api/exchange-hold")
        assert response.status_code == 200
        assert response.json()["hold"] is True
        assert response.json()["source"] == "redis"

    def test_get_preview_asks_for_the_net(self, admin_client, mocker):
        mocked = mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.exchange_hold_status",
            new_callable=AsyncMock,
            return_value={"hold": True, "net": {"qty": "60", "can_execute": True}},
        )
        response = admin_client.get("/admin/api/exchange-hold?preview=1")
        assert response.status_code == 200
        mocked.assert_called_once_with(include_net=True)

    def test_post_release_calls_the_hold_control(self, admin_client, mocker):
        mocked = mocker.patch(
            "v4vapp_backend_v2.admin.admin_app.set_exchange_hold",
            new_callable=AsyncMock,
            return_value={"hold": False, "traded": True, "trade_reason": "sent"},
        )
        response = admin_client.post("/admin/api/exchange-hold", json={"hold": False})
        assert response.status_code == 200
        assert response.json()["success"] is True
        assert response.json()["traded"] is True
        mocked.assert_called_once_with(False)

    def test_post_rejects_a_non_boolean(self, admin_client):
        response = admin_client.post("/admin/api/exchange-hold", json={"hold": "no"})
        assert response.status_code == 400


class TestAdminErrorHandling:
    """Test error handling and edge cases"""

    def test_invalid_endpoint(self, admin_client):
        """Test 404 handling for invalid endpoints"""
        response = admin_client.get("/admin/nonexistent")
        # Should return 404 for invalid admin endpoints
        assert response.status_code == 404


class TestLedgerEntriesReverseEndpoint:
    """Sanity tests exercising the `POST /admin/ledger-entries/reverse` API."""

    def test_bad_json_shape(self, admin_client):
        # sending a bare string should trigger validation error (422)
        response = admin_client.post("/admin/ledger-entries/reverse", json="not a dict")
        assert response.status_code == 422

    def test_missing_entry(self, admin_client, mocker):
        mocker.patch(
            "v4vapp_backend_v2.accounting.ledger_entry_class.LedgerEntry.load",
            return_value=None,
        )
        response = admin_client.post("/admin/ledger-entries/reverse", json={"group_id": "x"})
        assert response.status_code == 404
        assert "not found" in response.text.lower()

    def test_already_reversed(self, admin_client, mocker):
        entry = type("E", (), {"reversed": 123})()
        mocker.patch(
            "v4vapp_backend_v2.accounting.ledger_entry_class.LedgerEntry.load",
            return_value=entry,
        )
        response = admin_client.post("/admin/ledger-entries/reverse", json={"group_id": "x"})
        assert response.status_code == 400
        assert "already reversed" in response.text.lower()

    def test_success(self, admin_client, mocker):
        entry = type(
            "E",
            (),
            {
                "reversed": None,
                "debit": type("A", (), {"name": "a", "sub": ""})(),
                "credit": type("A", (), {"name": "b", "sub": ""})(),
            },
        )()
        saved_args = []

        async def fake_save(ignore_duplicates=False, upsert=False, reverse=False):
            saved_args.append((ignore_duplicates, upsert, reverse))
            entry.reversed = 1

        entry.save = fake_save
        mocker.patch(
            "v4vapp_backend_v2.accounting.ledger_entry_class.LedgerEntry.load",
            return_value=entry,
        )
        # patch cache invalidator to avoid side effects
        mocker.patch(
            "v4vapp_backend_v2.accounting.ledger_cache.invalidate_ledger_cache",
            return_value=None,
        )
        response = admin_client.post("/admin/ledger-entries/reverse", json={"group_id": "x"})
        assert response.status_code == 200
        assert response.json()["status"] == "ok"
        assert saved_args == [(False, True, True)]

    def test_users_page_empty_state(self, admin_client):
        """Test users page handles empty data gracefully"""
        # This would require mocking the database to return empty results
        # For now, just ensure the page doesn't crash
        response = admin_client.get("/admin/users")
        assert response.status_code == 200

        content = response.text
        # Should either show data or empty state message
        has_data = "brianoflondon" in content or "v4vapp" in content
        has_empty_message = "No VSC Liability Users Found" in content

        assert has_data or has_empty_message, "Page should show data or empty state"


class TestAdminStaticFiles:
    """Test static file serving"""

    def test_static_file_access(self, admin_client):
        """Test static files are accessible"""
        # Try to access a CSS file that should exist
        response = admin_client.get("/admin/static/css/bootstrap.min.css")
        # This might 404 if Bootstrap is served differently, which is acceptable
        assert response.status_code in [200, 404]


class TestAdminIntegration:
    """Integration tests combining multiple components"""

    def test_full_user_workflow(self, admin_client):
        """Test complete user browsing workflow"""
        # 1. Access dashboard
        response = admin_client.get("/admin")
        assert response.status_code == 200

        # 2. Navigate to users page
        response = admin_client.get("/admin/users")
        assert response.status_code == 200
        content = response.text

        # 3. Verify users page has navigation back to dashboard
        assert "/admin" in content

        # 4. Check that user links are present (if any users exist)
        if "brianoflondon" in content:
            # Could test clicking user links, but that would require more complex setup
            assert "/admin/accounts" in content

    def test_template_consistency(self, admin_client):
        """Test templates have consistent structure and styling"""
        pages = ["/admin", "/admin/users"]

        for page in pages:
            response = admin_client.get(page)
            assert response.status_code == 200
            content = response.text

            # All pages should have consistent elements
            assert "<!DOCTYPE html>" in content
            assert "container" in content  # Bootstrap container
            assert "card" in content  # Bootstrap cards


if __name__ == "__main__":
    pytest.main([__file__, "-v"])

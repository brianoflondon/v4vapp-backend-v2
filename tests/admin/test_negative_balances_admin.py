"""Admin page for customers with significant negative balances (Issue #475).

Covers the listing thresholds and the keepsats-to-Hive cover-debt conversion
endpoint. All database and Hive-touching calls are mocked.
"""

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from starlette.testclient import TestClient

from v4vapp_backend_v2.admin import navigation
from v4vapp_backend_v2.admin.routers import negative_balances

TEMPLATE = Path(
    "src/v4vapp_backend_v2/admin/templates/negative_balances/negative_balances.html.jinja"
)

SERVER_ID = "v4vapp"


def _account(sub: str, hive: str, hbd: str, msats: int) -> SimpleNamespace:
    return SimpleNamespace(
        sub=sub,
        hive=Decimal(hive),
        hbd=Decimal(hbd),
        msats=Decimal(msats),
        sats=Decimal(msats) / Decimal(1000),
    )


@pytest.fixture
def stub_config(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        negative_balances,
        "InternalConfig",
        lambda: SimpleNamespace(server_id=SERVER_ID),
    )


@pytest.fixture
def stub_templates(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(negative_balances, "templates", object())
    monkeypatch.setattr(negative_balances, "nav_manager", navigation.NavigationManager())


def _app() -> FastAPI:
    app = FastAPI()
    app.include_router(negative_balances.router, prefix="/admin/negative-balances")
    return app


def _client(monkeypatch, accounts: list[SimpleNamespace]):
    async def fake_summary(**kwargs):
        return SimpleNamespace(root=accounts)

    monkeypatch.setattr(negative_balances, "all_account_balances_summary", fake_summary)

    # No quote available unless a test provides one.
    async def no_quote():
        return None

    monkeypatch.setattr(negative_balances, "_current_quote", no_quote)

    return TestClient(_app())


def test_page_lists_only_customers_past_the_thresholds(monkeypatch, stub_config, stub_templates):
    accounts = [
        # Past the Hive threshold only.
        _account("negative.hive", "-0.010", "0.000", 1_000_000),
        # Past the HBD threshold only.
        _account("negative.hbd", "0.000", "-0.010", 0),
        # Past the sats threshold only.
        _account("negative.sats", "0.000", "0.000", -600_000),
        # Inside all limits — dust stays off the page.
        _account("dust.hive", "-0.002", "0.000", 100_000),
        _account("dust.hbd", "0.000", "-0.001", 0),
        _account("dust.sats", "0.000", "0.000", -100_000),
        # The server account and opening balance are never listed.
        _account(SERVER_ID, "-5.000", "-5.000", -9_000_000),
        _account("OpeningBalance", "-5.000", "0.000", 0),
        # Healthy account.
        _account("healthy.user", "1.000", "0.000", 500_000),
    ]
    client = _client(monkeypatch, accounts)

    response = client.get("/admin/negative-balances/data")

    assert response.status_code == 200
    data = response.json()
    listed = {row["sub"] for row in data["rows"]}
    assert listed == {"negative.hive", "negative.hbd", "negative.sats"}
    assert data["summary"]["total_listed"] == 3
    # Only the negative-Hive row with positive keepsats gets the convert button.
    convertible = {row["sub"] for row in data["rows"] if row["can_convert"]}
    assert convertible == {"negative.hive"}


def test_listed_rows_show_hive_hbd_and_sats(monkeypatch, stub_config, stub_templates):
    accounts = [_account("negative.hive", "-0.010", "0.500", 2_000_000)]
    client = _client(monkeypatch, accounts)

    response = client.get("/admin/negative-balances/data")

    assert response.status_code == 200
    row = response.json()["rows"][0]
    assert row["hive_fmt"] == "-0.010"
    assert row["hbd_fmt"] == "0.500"
    assert row["sats"] == 2_000
    assert row["sats_fmt"] == "2,000"


def test_no_convert_button_for_negative_hbd_or_negative_sats(
    monkeypatch, stub_config, stub_templates
):
    accounts = [
        # Negative HBD, no negative Hive: listed, no button.
        _account("negative.hbd", "0.100", "-0.010", 0),
        # Negative sats, no negative Hive: listed, no button.
        _account("negative.sats", "0.000", "0.000", -600_000),
    ]
    client = _client(monkeypatch, accounts)

    response = client.get("/admin/negative-balances/data")

    assert response.status_code == 200
    for row in response.json()["rows"]:
        assert row["can_convert"] is False


def _conversion_mocks(monkeypatch, *, hive: str, msats: int, required_msats: Decimal):
    """Patch the conversion endpoint's dependencies."""
    details = SimpleNamespace(hive=Decimal(hive), hbd=Decimal(0), msats=Decimal(msats))

    async def fake_keepsats_balance(**kwargs):
        return Decimal(0), details

    async def fake_required(debt_hive, quote):
        return required_msats

    async def fake_quote():
        return SimpleNamespace(error="")

    async def fake_limits(**kwargs):
        return ""

    conversion_calls: list[dict] = []

    async def fake_conversion(**kwargs):
        conversion_calls.append(kwargs)

    saved_entries: list = []

    class FakeLedgerEntry:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        async def save(self, *args, **kwargs):
            saved_entries.append(self.kwargs)

    class FakeTransfer:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.conv = None
            self._group_id = "0_admin-convert-x_1_V"
            self._short_id = "admin-convert-x"

        @property
        def group_id(self):
            return self._group_id

        @property
        def short_id(self):
            return self._short_id

        async def update_conv(self, quote=None):
            return None

    monkeypatch.setattr(negative_balances, "keepsats_balance", fake_keepsats_balance)
    monkeypatch.setattr(negative_balances, "required_msats_for_hive_debt", fake_required)
    monkeypatch.setattr(negative_balances, "_current_quote", fake_quote)
    monkeypatch.setattr(negative_balances, "check_user_limits", fake_limits)
    monkeypatch.setattr(negative_balances, "conversion_keepsats_to_hive", fake_conversion)
    monkeypatch.setattr(negative_balances, "LedgerEntry", FakeLedgerEntry)
    monkeypatch.setattr(negative_balances, "Transfer", FakeTransfer)
    return conversion_calls, saved_entries


def test_convert_clears_the_debt_when_keepsats_are_enough(monkeypatch, stub_config):
    conversion_calls, saved_entries = _conversion_mocks(
        monkeypatch, hive="-0.010", msats=1_000_000, required_msats=Decimal(500000)
    )
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    assert body["converted_sats"] == 500
    assert body["shortfall_sats"] == 0
    # One conversion ran for the customer, and the pre-move entry debits the customer.
    assert len(conversion_calls) == 1
    assert conversion_calls[0]["cust_id"] == "customer.one"
    assert conversion_calls[0]["msats"] == Decimal(500000)
    assert len(saved_entries) == 1
    assert saved_entries[0]["group_id"] == "0_admin-convert-x_1_V_pre_move"


def test_convert_caps_at_available_keepsats_and_reports_shortfall(monkeypatch, stub_config):
    conversion_calls, _ = _conversion_mocks(
        monkeypatch, hive="-0.010", msats=200_000, required_msats=Decimal(500000)
    )
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 200
    body = response.json()
    assert body["converted_sats"] == 200
    assert body["shortfall_sats"] == 300
    assert conversion_calls[0]["msats"] == Decimal(200000)


def test_convert_refuses_when_hive_is_not_negative(monkeypatch, stub_config):
    _conversion_mocks(monkeypatch, hive="0.500", msats=1_000_000, required_msats=Decimal(0))
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 400
    assert "negative Hive balance" in response.json()["detail"]


def test_convert_refuses_when_keepsats_are_not_positive(monkeypatch, stub_config):
    _conversion_mocks(monkeypatch, hive="-0.010", msats=0, required_msats=Decimal(0))
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 400
    assert "positive keepsats" in response.json()["detail"]


def test_nav_item_added_next_to_users():
    nav = navigation.NavigationManager()
    items = nav.get_navigation_items("/admin/negative-balances")
    urls = [item.url for item in items]
    assert "/admin/negative-balances" in urls
    # Sits right after Users in the sidebar.
    assert urls.index("/admin/negative-balances") == urls.index("/admin/users") + 1


def test_template_exists_and_has_convert_button():
    assert TEMPLATE.exists()
    content = TEMPLATE.read_text()
    assert "convert-button" in content
    assert "/admin/negative-balances/convert" in content
    assert "confirm(" in content

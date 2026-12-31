"""Admin page for customers with significant negative balances (Issue #475).

Covers the listing thresholds and the keepsats-to-Hive / keepsats-to-HBD
cover-debt conversion endpoints. All database and Hive-touching calls are
mocked.
"""

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from starlette.testclient import TestClient

from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.admin import navigation
from v4vapp_backend_v2.admin.routers import negative_balances
from v4vapp_backend_v2.helpers.currency_class import Currency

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


def test_no_convert_button_without_positive_keepsats(
    monkeypatch, stub_config, stub_templates
):
    accounts = [
        # Negative HBD, no keepsats: listed, no buttons.
        _account("negative.hbd", "0.100", "-0.010", 0),
        # Negative sats: listed, no buttons.
        _account("negative.sats", "0.000", "0.000", -600_000),
    ]
    client = _client(monkeypatch, accounts)

    response = client.get("/admin/negative-balances/data")

    assert response.status_code == 200
    for row in response.json()["rows"]:
        assert row["can_convert"] is False
        assert row["can_convert_hbd"] is False


def test_negative_hbd_with_positive_keepsats_is_convertible_to_hbd(
    monkeypatch, stub_config, stub_templates
):
    accounts = [_account("negative.hbd", "0.000", "-0.010", 500_000)]
    client = _client(monkeypatch, accounts)

    response = client.get("/admin/negative-balances/data")

    assert response.status_code == 200
    row = response.json()["rows"][0]
    assert row["can_convert"] is False
    assert row["can_convert_hbd"] is True


# Fixed test prices: 56000 msats per HIVE (56 sats/HIVE),
# 10000 msats per HBD (10 sats/HBD).
RATE_MSATS_PER_HIVE = Decimal(56000)
RATE_MSATS_PER_HBD = Decimal(10000)


class _FakeConv:
    def __init__(self, msats: Decimal, hive: Decimal, hbd: Decimal):
        self.msats = msats
        self.hive = hive
        self.hbd = hbd

    def value_in(self, currency):
        if currency == Currency.HIVE:
            return self.hive
        if currency == Currency.HBD:
            return self.hbd
        return self.msats


class _FakeCryptoConversion:
    """Minimal stand-in for CryptoConversion at fixed rates."""

    def __init__(self, value=None, amount=None, conv_from=None, quote=None):
        if amount is not None:
            debt = Decimal(str(amount.amount_decimal))
            if conv_from == Currency.HBD:
                self._msats = debt * RATE_MSATS_PER_HBD
                self._hbd = debt
                self._hive = debt * RATE_MSATS_PER_HBD / RATE_MSATS_PER_HIVE
            else:
                self._msats = debt * RATE_MSATS_PER_HIVE
                self._hive = debt
                self._hbd = debt * RATE_MSATS_PER_HIVE / RATE_MSATS_PER_HBD
        else:
            self._msats = Decimal(value)
            self._hive = Decimal(value) / RATE_MSATS_PER_HIVE
            self._hbd = Decimal(value) / RATE_MSATS_PER_HBD
        self.conversion = _FakeConv(self._msats, self._hive, self._hbd)

    @property
    def msats(self):
        return self._msats

    @property
    def hive(self):
        return self._hive

    @property
    def hbd(self):
        return self._hbd


def _conversion_mocks(monkeypatch, *, hive: str, hbd: str = "0", msats):
    """Patch the conversion endpoint's dependencies."""
    details = SimpleNamespace(
        hive=Decimal(hive), hbd=Decimal(hbd), msats=Decimal(str(msats))
    )

    async def fake_keepsats_balance(**kwargs):
        return Decimal(0), details

    async def fake_quote():
        return SimpleNamespace(error="")

    saved_entries: list = []

    class FakeLedgerEntry:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        async def save(self, *args, **kwargs):
            saved_entries.append(self.kwargs)

    monkeypatch.setattr(negative_balances, "keepsats_balance", fake_keepsats_balance)
    monkeypatch.setattr(negative_balances, "_current_quote", fake_quote)
    monkeypatch.setattr(negative_balances, "CryptoConversion", _FakeCryptoConversion)
    monkeypatch.setattr(negative_balances, "LedgerEntry", FakeLedgerEntry)
    return saved_entries


def test_convert_writes_one_fee_free_entry_when_keepsats_are_enough(monkeypatch, stub_config):
    saved_entries = _conversion_mocks(monkeypatch, hive="-0.010", msats=1_000_000)
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    # 0.010 HIVE debt at 56000 msats/HIVE is 560 msats, no fee.
    assert body["converted_msats"] == 560
    assert body["credited_amount"] == "0.01"
    assert body["credited_currency"] == "HIVE"
    assert body["shortfall_sats"] == 0
    assert body["shortfall_amount"] == "0"
    # Exactly one journal entry, between the customer's own balances.
    assert len(saved_entries) == 1
    entry = saved_entries[0]
    assert entry["ledger_type"] == LedgerType.DEBT_CONVERSION
    assert entry["cust_id"] == "customer.one"
    # short_id is capped at 10 chars and the group_id reuses the same random part.
    assert len(entry["short_id"]) <= 10
    assert entry["group_id"] == f"admin-debt-convert-{entry['short_id']}"
    assert entry["debit"].sub == "customer.one"
    assert entry["credit"].sub == "customer.one"
    assert entry["debit"].name == "VSC Liability"
    assert entry["credit"].name == "VSC Liability"
    assert entry["debit_unit"] == Currency.MSATS
    assert entry["debit_amount"] == Decimal(560)
    assert entry["credit_unit"] == Currency.HIVE
    assert entry["credit_amount"] == Decimal("0.01")


def test_convert_caps_at_available_keepsats_and_reports_shortfall(monkeypatch, stub_config):
    saved_entries = _conversion_mocks(monkeypatch, hive="-0.010", msats=200)
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 200
    body = response.json()
    # Only the 200 available msats are moved, not the 560 the debt needs.
    assert body["converted_msats"] == 200
    assert float(body["shortfall_amount"]) > 0
    entry = saved_entries[0]
    assert entry["debit_amount"] == Decimal(200)
    assert entry["credit_amount"] == Decimal(200) / RATE_MSATS_PER_HIVE


def test_convert_floors_fractional_keepsats_to_whole_msats(monkeypatch, stub_config):
    saved_entries = _conversion_mocks(monkeypatch, hive="-0.010", msats=559.9)
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 200
    body = response.json()
    # The 559.9 available msats are floored to 559 whole msats in the entry.
    assert body["converted_msats"] == 559
    assert saved_entries[0]["debit_amount"] == Decimal(559)


def test_convert_hbd_writes_one_fee_free_entry_when_keepsats_are_enough(monkeypatch, stub_config):
    saved_entries = _conversion_mocks(monkeypatch, hive="0", hbd="-0.020", msats=1_000_000)
    client = TestClient(_app())

    response = client.post(
        "/admin/negative-balances/convert-hbd", json={"cust_id": "customer.one"}
    )

    assert response.status_code == 200
    body = response.json()
    assert body["success"] is True
    # 0.020 HBD debt at 10000 msats/HBD is 200 msats, no fee.
    assert body["converted_msats"] == 200
    assert body["credited_amount"] == "0.02"
    assert body["credited_currency"] == "HBD"
    assert body["shortfall_sats"] == 0
    assert body["shortfall_amount"] == "0"
    # Exactly one journal entry, between the customer's own balances.
    assert len(saved_entries) == 1
    entry = saved_entries[0]
    assert entry["ledger_type"] == LedgerType.DEBT_CONVERSION
    assert entry["cust_id"] == "customer.one"
    assert entry["group_id"] == f"admin-debt-convert-{entry['short_id']}"
    assert entry["debit"].sub == "customer.one"
    assert entry["credit"].sub == "customer.one"
    assert entry["debit_unit"] == Currency.MSATS
    assert entry["debit_amount"] == Decimal(200)
    assert entry["credit_unit"] == Currency.HBD
    assert entry["credit_amount"] == Decimal("0.02")


def test_convert_hbd_caps_at_available_keepsats_and_reports_shortfall(monkeypatch, stub_config):
    saved_entries = _conversion_mocks(monkeypatch, hive="0", hbd="-0.020", msats=100)
    client = TestClient(_app())

    response = client.post(
        "/admin/negative-balances/convert-hbd", json={"cust_id": "customer.one"}
    )

    assert response.status_code == 200
    body = response.json()
    # Only the 100 available msats are moved, not the 200 the debt needs.
    assert body["converted_msats"] == 100
    assert float(body["shortfall_amount"]) > 0
    entry = saved_entries[0]
    assert entry["debit_amount"] == Decimal(100)
    assert entry["credit_amount"] == Decimal(100) / RATE_MSATS_PER_HBD


def test_convert_hbd_refuses_when_hbd_is_not_negative(monkeypatch, stub_config):
    _conversion_mocks(monkeypatch, hive="-0.010", hbd="0.500", msats=1_000_000)
    client = TestClient(_app())

    response = client.post(
        "/admin/negative-balances/convert-hbd", json={"cust_id": "customer.one"}
    )

    assert response.status_code == 400
    assert "negative HBD balance" in response.json()["detail"]


def test_convert_refuses_when_hive_is_not_negative(monkeypatch, stub_config):
    _conversion_mocks(monkeypatch, hive="0.500", msats=1_000_000)
    client = TestClient(_app())

    response = client.post("/admin/negative-balances/convert", json={"cust_id": "customer.one"})

    assert response.status_code == 400
    assert "negative Hive balance" in response.json()["detail"]


def test_convert_refuses_when_keepsats_are_not_positive(monkeypatch, stub_config):
    _conversion_mocks(monkeypatch, hive="-0.010", msats=0)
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


def test_template_exists_and_has_convert_buttons():
    assert TEMPLATE.exists()
    content = TEMPLATE.read_text()
    assert "convert-button" in content
    assert "convert-hbd-button" in content
    assert "/admin/negative-balances/convert" in content
    assert "/admin/negative-balances/convert-hbd" in content
    assert "confirm(" in content

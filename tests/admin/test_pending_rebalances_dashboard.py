"""Dashboard summary of pending_rebalances buy and sell sums."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.admin.routers import dashboard_api
from v4vapp_backend_v2.conversion.exchange_rebalance import PendingRebalance, RebalanceDirection
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.helpers.currency_class import Currency

ORDERED_AT = datetime(2026, 11, 11, 10, 30, tzinfo=UTC)
AS_OF = datetime(2026, 11, 11, 12, 44, tzinfo=UTC)

TEMPLATE = Path("src/v4vapp_backend_v2/admin/templates/dashboard.html.jinja")


def _pending(
    *,
    direction: RebalanceDirection,
    qty: str,
    quote: str,
    min_qty: str = "100",
    min_notional: str = "0.001",
    transactions: int = 1,
    transaction_ids: list[str] | None = None,
    base_asset: str = "HIVE",
    quote_asset: str = "BTC",
    exchange: str = "binance",
    updated_at: datetime | None = None,
) -> PendingRebalance:
    return PendingRebalance(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=direction,
        exchange=exchange,
        pending_qty=Decimal(qty),
        pending_quote_value=Decimal(quote),
        min_qty_threshold=Decimal(min_qty),
        min_notional_threshold=Decimal(min_notional),
        transaction_count=transactions,
        transaction_ids=transaction_ids or [],
        updated_at=updated_at or datetime(2026, 11, 11, tzinfo=UTC),
    )


def test_summary_shows_buy_and_sell_progress_toward_the_next_order():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="25",
                quote="0.00012",
                min_notional="0.0001",
                transactions=2,
                transaction_ids=["buy-a", "buy-b"],
            ),
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="150",
                quote="0.002",
                transactions=4,
                transaction_ids=["sell-a"],
            ),
        ]
    )

    assert summary["error"] is None
    pair = summary["pairs"][0]
    assert pair["symbol"] == "HIVE/BTC"
    assert pair["buy"]["pending_qty_fmt"] == "25.000 HIVE"
    assert pair["buy"]["pending_quote_fmt"] == "12,000 sats"
    assert pair["buy"]["qty_pct"] == 25.0
    assert pair["buy"]["notional_pct"] == 120.0
    # Notional is already over the minimum, so quantity is what still blocks the buy.
    assert pair["buy"]["progress_pct"] == 25.0
    assert pair["buy"]["can_execute"] is False
    assert pair["buy"]["status"] == "Needs 75.000 HIVE"
    assert pair["buy"]["transaction_ids"] == ["buy-a", "buy-b"]

    assert pair["sell"]["can_execute"] is True
    assert pair["sell"]["status"] == "Ready to execute"
    assert pair["sell"]["progress_pct"] == 150.0
    assert pair["sell"]["transaction_count"] == 4

    assert summary["closest"]["label"] == "SELL HIVE/BTC"
    assert summary["closest"]["can_execute"] is True


def test_summary_sums_duplicate_documents_for_the_same_side():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="10",
                quote="0.00005",
                min_qty="80",
                min_notional="0.00008",
                transactions=2,
                transaction_ids=["buy-a"],
                updated_at=datetime(2026, 11, 1, tzinfo=UTC),
            ),
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="15",
                quote="0.00007",
                min_qty="100",
                min_notional="0.0001",
                transactions=3,
                transaction_ids=["buy-b"],
                updated_at=datetime(2026, 11, 10, tzinfo=UTC),
            ),
        ]
    )

    buy = summary["pairs"][0]["buy"]
    assert buy["pending_qty_fmt"] == "25.000 HIVE"
    assert buy["pending_quote_fmt"] == "12,000 sats"
    assert buy["transaction_count"] == 5
    assert buy["transaction_ids"] == ["buy-a", "buy-b"]
    assert buy["min_qty_fmt"] == "100.000 HIVE"
    assert buy["progress_pct"] == 25.0
    assert summary["pairs"][0]["sell"]["present"] is False
    assert summary["pairs"][0]["sell"]["status"] == "No orders"
    assert summary["closest"]["direction"] == "buy"


def test_order_lines_carry_the_hive_account_and_value():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="12.345",
                quote="0.0001",
                transactions=1,
                transaction_ids=["4521_ab12cd_0"],
            )
        ],
        order_details={"4521_ab12cd_0": {"account": "alice", "value_fmt": "12.345 HIVE"}},
    )
    assert summary["pairs"][0]["sell"]["orders"] == [
        {
            "short_id": "4521_ab12cd_0",
            "account": "alice",
            "value_fmt": "12.345 HIVE",
            "age": "",
            "rate_fmt": "",
        }
    ]


def _ledger(ledger_type: LedgerType, **kwargs) -> LedgerEntry:
    data = {
        "short_id": "4521_ab12cd_0",
        "cust_id": "alice",
        "ledger_type": ledger_type,
        "debit_amount": Decimal(1),
        "debit_unit": Currency.HIVE,
        "credit_amount": Decimal(1),
        "credit_unit": Currency.HIVE,
    }
    data.update(kwargs)
    return LedgerEntry(**data)


def test_hive_to_keepsats_order_uses_the_hive_amount_and_account():
    entry = _ledger(
        LedgerType.CONV_HIVE_TO_KEEPSATS,
        credit_amount=Decimal("12.345"),
        credit_unit=Currency.HIVE,
        debit_amount=Decimal(12345000),
        debit_unit=Currency.MSATS,
        timestamp=ORDERED_AT,
        debit_conv=CryptoConv(sats_hive=Decimal("312.5")),
    )
    assert dashboard_api.describe_ledger_order(entry, now=AS_OF) == {
        "account": "alice",
        "value_fmt": "12.345 HIVE",
        "age": "2h 14m",
        "rate_fmt": "312.5 sats/HIVE",
    }


def test_keepsats_to_hive_order_uses_the_hive_bought():
    entry = _ledger(
        LedgerType.CONV_KEEPSATS_TO_HIVE,
        cust_id="bob",
        debit_amount=Decimal("8.5"),
        debit_unit=Currency.HBD,
        credit_amount=Decimal(8500000),
        credit_unit=Currency.MSATS,
        timestamp=ORDERED_AT,
        debit_conv=CryptoConv(sats_hive=Decimal("81.565"), sats_hbd=Decimal(280)),
    )
    detail = dashboard_api.describe_ledger_order(entry, now=AS_OF)
    assert detail["account"] == "bob"
    assert detail["value_fmt"] == "8.500 HBD"
    assert detail["age"] == "2h 14m"
    assert detail["rate_fmt"] == "81.565 sats/HIVE"


def test_order_age_uses_hours_and_minutes():
    assert dashboard_api._format_order_age(AS_OF, now=AS_OF) == "<1m"
    assert (
        dashboard_api._format_order_age(datetime(2026, 11, 11, 11, 59, tzinfo=UTC), now=AS_OF)
        == "45m"
    )
    assert (
        dashboard_api._format_order_age(datetime(2026, 11, 11, 9, 44, tzinfo=UTC), now=AS_OF)
        == "3h"
    )


def test_conversion_row_wins_over_the_customer_deposit():
    conversion = _ledger(
        LedgerType.CONV_HIVE_TO_KEEPSATS,
        credit_amount=Decimal(10),
        credit_unit=Currency.HIVE,
    )
    deposit = _ledger(
        LedgerType.CONV_CUSTOMER,
        cust_id="someone-else",
        debit_amount=Decimal(9),
        debit_unit=Currency.HIVE,
        credit_amount=Decimal(9),
        credit_unit=Currency.HIVE,
    )
    chosen = dashboard_api.choose_order_entry([deposit, conversion])
    assert chosen is conversion


def test_hive_op_fallback_names_the_customer_and_amount():
    detail = dashboard_api.describe_hive_op(
        {
            "type": "transfer",
            "from": "alice",
            "to": "someaccount",
            "amount": {"amount": "12345", "nai": "@@000000021", "precision": 3},
            "timestamp": "2026-11-11T12:00:00+00:00",
            "conv": {"sats_hive": "300.25"},
        },
        now=AS_OF,
    )
    assert detail["account"] == "alice"
    assert detail["value_fmt"] == "12.345 HIVE"
    assert detail["age"] == "44m"
    assert detail["rate_fmt"] == "300.25 sats/HIVE"


def test_summary_net_does_not_treat_a_short_difference_as_ready():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="40",
                quote="0.0004",
                min_qty="50",
                min_notional="0.0001",
            ),
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="60",
                quote="0.0006",
                min_qty="50",
                min_notional="0.0001",
            ),
        ]
    )
    pair = summary["pairs"][0]
    assert pair["sell"]["can_execute"] is True
    assert pair["net"]["wired"] is True
    assert pair["net"]["direction"] == "sell"
    assert pair["net"]["net_qty"] == "20"
    assert pair["net"]["can_execute"] is False
    assert summary["closest"]["label"] == "SELL HIVE/BTC"


def test_summary_net_is_ready_when_the_difference_clears_the_minimum():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="30",
                quote="0.0003",
                min_qty="50",
                min_notional="0.0001",
            ),
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="90",
                quote="0.0009",
                min_qty="50",
                min_notional="0.0001",
            ),
        ]
    )
    net = summary["pairs"][0]["net"]
    assert net["can_execute"] is True
    assert net["direction"] == "sell"
    assert net["net_qty"] == "60"


def test_summary_leaves_dash_unnetted():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="2",
                quote="0.002",
                min_qty="0.5",
                min_notional="0.0001",
                base_asset="DASH",
                quote_asset="BTC",
            )
        ]
    )
    net = summary["pairs"][0]["net"]
    assert net["wired"] is False
    assert net["can_execute"] is False
    assert "DASH/BTC" in net["note"]
    assert "Magi" in net["note"]


def test_summary_is_empty_when_nothing_is_pending():
    summary = dashboard_api.summarize_pending_rebalances([])
    assert summary == {"pairs": [], "closest": None, "error": None}


def test_dashboard_template_puts_rebalances_above_the_moved_links():
    html = TEMPLATE.read_text()
    pending = html.index('id="pending-rebalances-section"')
    financial = html.index('id="financial-summary-section"')
    recent = html.index('id="recent-transaction-reports"')
    accounts = html.index("Account Balances")
    reports = html.index("Financial Reports")
    health = html.index("System Health")
    assert pending < financial < recent < accounts
    assert recent < reports and recent < health
    assert "Getting Started" not in html
    assert "/admin/api/dashboard/transaction-reports" in html
    assert "report.value" in html
    assert "/admin/api/dashboard/pending-rebalances" in html
    assert "/admin/api/dashboard/pending-rebalances/net-trade" in html
    assert "data-net-trade" in html
    assert "window.confirm" in html
    assert "even while automatic trading is held" in html
    assert "DASH/BTC still trades each side" in html
    assert "Magi is comparison-only" in html
    assert "Releasing the exchange hold in the sidebar" in html


@pytest.mark.asyncio
async def test_pending_rebalances_endpoint_returns_the_summary(monkeypatch):
    record = _pending(
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty="40",
        quote="0.0004",
        transactions=1,
        transaction_ids=["sell-a"],
    )

    async def _records():
        return [record]

    async def _details(_short_ids):
        return {"sell-a": {"account": "alice", "value_fmt": "40.000 HIVE"}}

    monkeypatch.setattr(dashboard_api, "list_pending_rebalances", _records)
    monkeypatch.setattr(dashboard_api, "lookup_rebalance_orders", _details)
    response = await dashboard_api.dashboard_pending_rebalances()
    body = json.loads(response.body)
    assert body["pairs"][0]["sell"]["pending_qty_fmt"] == "40.000 HIVE"
    assert body["pairs"][0]["sell"]["can_execute"] is False
    assert body["pairs"][0]["sell"]["orders"][0]["account"] == "alice"
    assert body["pairs"][0]["sell"]["orders"][0]["value_fmt"] == "40.000 HIVE"
    assert body["closest"]["label"] == "SELL HIVE/BTC"


@pytest.mark.asyncio
async def test_pending_rebalances_endpoint_reports_a_read_failure(monkeypatch):
    async def _boom():
        raise RuntimeError("mongo down")

    monkeypatch.setattr(dashboard_api, "list_pending_rebalances", _boom)
    response = await dashboard_api.dashboard_pending_rebalances()
    body = json.loads(response.body)
    assert body["pairs"] == []
    assert body["closest"] is None
    assert "mongo down" in body["error"]


def _net_position(*, qty: str, can_execute: bool, reason: str = "ready"):
    from v4vapp_backend_v2.conversion.exchange_rebalance import NetPosition

    amount = Decimal(qty)
    return NetPosition(
        base_asset="HIVE",
        quote_asset="BTC",
        exchange="binance_convert",
        sell_pending_qty=amount,
        buy_pending_qty=Decimal(0),
        net_qty=amount,
        net_direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        min_qty_threshold=Decimal(50),
        min_notional_threshold=Decimal("0.0001"),
        can_execute=can_execute,
        reason=reason,
    )


def _patch_manual_net(
    monkeypatch, *, trading: str, position, exchange_name: str = "binance_convert"
):
    from unittest.mock import AsyncMock, MagicMock

    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    sent: dict = {}

    async def fake_position(**kwargs):
        return position

    async def fake_execute(**kwargs):
        sent.update(kwargs)
        return RebalanceResult(executed=True, reason="sent", pending_qty=Decimal(0))

    accounting = AsyncMock()

    async def fake_state():
        return trading

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.automatic_trading_state",
        fake_state,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: MagicMock(exchange_name=exchange_name),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_net_position",
        fake_position,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_net_rebalance",
        fake_execute,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.exchange_accounting",
        accounting,
    )
    return sent, accounting


@pytest.mark.asyncio
async def test_net_trade_refuses_dash():
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="DASH",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="1",
        )
    )
    body = json.loads(response.body)
    assert response.status_code == 400
    assert body["ok"] is False
    assert "DASH/BTC" in body["detail"]


@pytest.mark.asyncio
async def test_net_trade_refuses_no_trade(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="no_trade",
        position=_net_position(qty="60", can_execute=True),
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="60",
        )
    )
    assert response.status_code == 400
    assert "no_trade" in json.loads(response.body)["detail"]
    assert sent == {}


@pytest.mark.asyncio
async def test_net_trade_refuses_a_stale_quantity(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="50",
        )
    )
    assert response.status_code == 409
    assert sent == {}


@pytest.mark.asyncio
async def test_net_trade_refuses_the_wrong_exchange(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
        exchange_name="binance_convert",
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance",
            confirm_qty="60",
        )
    )
    assert response.status_code == 400
    assert "binance_convert" in json.loads(response.body)["detail"]
    assert sent == {}


@pytest.mark.asyncio
async def test_net_trade_sends_the_confirmed_amount_while_held(monkeypatch):
    sent, accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="60",
        )
    )
    body = json.loads(response.body)
    assert response.status_code == 200
    assert body["ok"] is True
    assert body["executed"] is True
    assert sent["client_order_id"].startswith("net")
    assert sent["base_asset"] == "HIVE"
    accounting.assert_awaited_once()
    assert accounting.await_args.kwargs["tracked_op"].cust_id == "treasury"

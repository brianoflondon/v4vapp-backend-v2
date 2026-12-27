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
    assert pair["buy"]["avg_rate_fmt"] == "480.0 sats/HIVE"
    assert pair["sell"]["avg_rate_fmt"] == "1,333.3 sats/HIVE"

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
    assert buy["avg_rate_fmt"] == "480.0 sats/HIVE"
    assert summary["pairs"][0]["sell"]["present"] is False
    assert summary["pairs"][0]["sell"]["avg_rate_fmt"] == ""
    assert summary["pairs"][0]["sell"]["status"] == "No orders"
    assert summary["closest"]["direction"] == "buy"


def test_side_sats_use_the_customer_rate_when_the_saved_estimate_is_stale():
    qty = Decimal("143.151")
    stored_at_111 = qty * Decimal(111) / Decimal(100_000_000)
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="143.151",
                quote=str(stored_at_111),
                transactions=1,
                transaction_ids=["ord-1"],
            )
        ],
        order_details={
            "ord-1": {
                "account": "privex",
                "value_fmt": "143.151 HIVE",
                "age": "2m",
                "rate_fmt": "59.665 sats/HIVE",
                "sats_per_hive": "59.665",
                "hive_qty": "143.151",
            }
        },
    )
    sell = summary["pairs"][0]["sell"]
    assert sell["pending_quote_fmt"] == "8,541 sats"
    assert sell["avg_rate_fmt"] == "59.7 sats/HIVE"


def test_order_line_keeps_the_sats_the_customer_paid():
    entry = _ledger(
        LedgerType.CONV_KEEPSATS_TO_HIVE,
        cust_id="privex",
        debit_amount=Decimal("148.598"),
        debit_unit=Currency.HIVE,
        credit_amount=Decimal(8_838_000),
        credit_unit=Currency.MSATS,
        timestamp=ORDERED_AT,
        debit_conv=CryptoConv(sats_hive=Decimal("59.476"), hive=Decimal("148.598"), sats=Decimal(8838)),
    )
    detail = dashboard_api.describe_ledger_order(entry, now=AS_OF)
    assert detail["value_fmt"] == "148.598 HIVE"
    assert detail["sats_fmt"] == "8,838 sats"
    assert detail["rate_fmt"] == "59.476 sats/HIVE"
    assert detail["account"] == "privex"

    qty = Decimal("148.598")
    stored_at_111 = qty * Decimal(111) / Decimal(100_000_000)
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="148.598",
                quote=str(stored_at_111),
                transactions=1,
                transaction_ids=["8e7072"],
            )
        ],
        order_details={"8e7072": detail},
    )
    buy = summary["pairs"][0]["buy"]
    assert buy["orders"][0]["sats_fmt"] == "8,838 sats"
    assert buy["pending_quote_fmt"] == "8,838 sats"
    assert buy["avg_rate_fmt"] == "59.5 sats/HIVE"


def test_uncovered_book_prices_the_overlap_and_the_open_net_buy():
    book = dashboard_api.uncovered_book(
        buy_qty=Decimal(100),
        sell_qty=Decimal(80),
        buy_rate=Decimal(60),
        sell_rate=Decimal(50),
        mark=Decimal(70),
        base_asset="HIVE",
    )
    assert book["show"] is True
    assert book["has_match"] is True
    assert book["matched_qty_fmt"] == "80.000 HIVE"
    assert book["buy_avg_fmt"] == "60.0 sats/HIVE"
    assert book["sell_avg_fmt"] == "50.0 sats/HIVE"
    assert book["spread_sign"] == "in favour"
    assert book["spread_fmt"] == "10.0 sats/HIVE"
    assert book["locked_sign"] == "in favour"
    assert book["locked_sats_fmt"] == "800 sats"
    assert book["open_kind"] == "buy"
    assert book["open_qty_fmt"] == "20.000 HIVE"
    assert book["open_sign"] == "against"
    assert book["open_sats_fmt"] == "200 sats"
    assert book["mark_fmt"] == "70.0 sats/HIVE"
    assert book["total_sign"] == "in favour"
    assert book["total_sats_fmt"] == "600 sats"
    assert book["swing_rise"] == "against"
    assert book["swing_sats_fmt"] == "20 sats"
    assert book["swing_5_fmt"] == "100 sats"


def test_uncovered_book_is_unchanged_by_price_when_the_sides_match():
    book = dashboard_api.uncovered_book(
        buy_qty=Decimal(10),
        sell_qty=Decimal(10),
        buy_rate=Decimal(55),
        sell_rate=Decimal(60),
        mark=Decimal(90),
        base_asset="HIVE",
    )
    assert book["open_kind"] == "flat"
    assert book["spread_sign"] == "against"
    assert book["locked_sats_fmt"] == "50 sats"
    assert book["total_sign"] == "against"
    assert book["total_sats_fmt"] == "50 sats"
    assert book["swing_rise"] == "flat"
    assert book["swing_sats_fmt"] == "0 sats"


def test_uncovered_book_marks_an_open_net_sell_and_skips_a_missing_mark():
    marked = dashboard_api.uncovered_book(
        buy_qty=Decimal(10),
        sell_qty=Decimal(25),
        buy_rate=Decimal(40),
        sell_rate=Decimal(50),
        mark=Decimal(45),
        base_asset="HIVE",
    )
    assert marked["open_kind"] == "sell"
    assert marked["locked_sign"] == "against"
    assert marked["locked_sats_fmt"] == "100 sats"
    assert marked["open_sign"] == "against"
    assert marked["open_sats_fmt"] == "75 sats"
    assert marked["total_sats_fmt"] == "175 sats"
    assert marked["swing_rise"] == "in favour"
    assert marked["swing_sats_fmt"] == "15 sats"

    unmarked = dashboard_api.uncovered_book(
        buy_qty=Decimal(10),
        sell_qty=Decimal(0),
        buy_rate=Decimal(60),
        sell_rate=None,
        mark=None,
        base_asset="HIVE",
    )
    assert unmarked["has_match"] is False
    assert unmarked["open_kind"] == "buy"
    assert unmarked["open_sign"] == "unmarked"
    assert unmarked["total_sign"] == ""
    assert unmarked["swing_rise"] == "against"
    assert unmarked["swing_sats_fmt"] == "10 sats"
    assert unmarked["swing_5_fmt"] == "50 sats"


def test_summary_prices_the_uncovered_book_from_customer_rates():
    stale = Decimal(60) * Decimal(111) / Decimal(100_000_000)
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="60",
                quote=str(stale),
                transactions=1,
                transaction_ids=["buy-1"],
            ),
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="40",
                quote=str(Decimal(40) * Decimal(111) / Decimal(100_000_000)),
                transactions=1,
                transaction_ids=["sell-1"],
            ),
        ],
        order_details={
            "buy-1": {
                "sats": "3600",
                "hive_qty": "60",
                "sats_per_hive": "60",
            },
            "sell-1": {
                "sats": "2000",
                "hive_qty": "40",
                "sats_per_hive": "50",
            },
        },
        marks={"HIVE": Decimal(70)},
    )
    book = summary["pairs"][0]["uncovered"]
    assert book["buy_avg_fmt"] == "60.0 sats/HIVE"
    assert book["sell_avg_fmt"] == "50.0 sats/HIVE"
    assert book["locked_sats_fmt"] == "400 sats"
    assert book["open_kind"] == "buy"
    assert book["open_sats_fmt"] == "200 sats"
    assert book["total_sats_fmt"] == "200 sats"
    assert book["mark_fmt"] == "70.0 sats/HIVE"


def test_summary_hides_the_uncovered_book_when_nothing_is_pending():
    summary = dashboard_api.summarize_pending_rebalances([])
    assert summary["pairs"] == []
    quiet = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
                qty="0",
                quote="0",
                base_asset="DASH",
            )
        ]
    )
    assert quiet["pairs"][0]["uncovered"] == {"show": False}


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
            "sats_per_hive": "",
            "hive_qty": "",
            "sats": "",
            "sats_fmt": "",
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
        "sats_per_hive": "312.5",
        "hive_qty": "12.345",
        "sats": "12345",
        "sats_fmt": "12,345 sats",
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
    assert detail["sats_fmt"] == "8,500 sats"


def test_dash_to_sats_order_uses_sats_per_dash():
    entry = _ledger(
        LedgerType.CONV_DASH_TO_SATS,
        debit_amount=Decimal(150_000_000),
        debit_unit=Currency.DUFFS,
        credit_amount=Decimal(90_000_000),
        credit_unit=Currency.MSATS,
        timestamp=ORDERED_AT,
        debit_conv=CryptoConv(
            sats_dash=Decimal(60000),
            sats_hive=Decimal("59.5"),
            dash=Decimal("1.5"),
            hive=Decimal(1000),
        ),
    )
    detail = dashboard_api.describe_ledger_order(entry, now=AS_OF)
    assert detail["value_fmt"] == "1.500 DASH"
    assert detail["rate_fmt"] == "60,000 sats/DASH"
    assert detail["hive_qty"] == "1.5"
    assert detail["sats_fmt"] == "90,000 sats"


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


def test_summary_nets_dash():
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
    assert net["wired"] is True
    assert net["can_execute"] is True
    assert net["direction"] == "sell"
    assert net["net_qty"] == "2"
    assert net["note"] is None


def test_summary_leaves_an_unnetted_pair_unwired():
    summary = dashboard_api.summarize_pending_rebalances(
        [
            _pending(
                direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
                qty="2",
                quote="0.002",
                min_qty="0.5",
                min_notional="0.0001",
                base_asset="ETH",
                quote_asset="BTC",
            )
        ]
    )
    net = summary["pairs"][0]["net"]
    assert net["wired"] is False
    assert net["can_execute"] is False
    assert "not on the Binance net" in net["note"]
    assert "Magi" in net["note"]


def test_split_chart_uses_the_minimum_while_both_sides_are_under_it():
    chart = dashboard_api.pending_split_chart(
        buy_qty=Decimal(20),
        sell_qty=Decimal(30),
        min_qty=Decimal(50),
        base_asset="HIVE",
    )
    assert chart["basis"] == "minimum"
    assert chart["scale"] == "50"
    assert chart["scale_fmt"] == "50.000 HIVE"
    assert chart["buy_half_pct"] == 20.0
    assert chart["sell_half_pct"] == 30.0
    assert chart["net_direction"] == "sell"
    assert chart["net_half_pct"] == 10.0
    assert chart["net_qty_fmt"] == "10.000 HIVE"
    assert chart["min_half_pct"] == 50.0
    assert chart["min_qty_fmt"] == "50.000 HIVE"


def test_split_chart_steps_to_the_next_50_hive_above_a_held_amount():
    chart = dashboard_api.pending_split_chart(
        buy_qty=Decimal(80),
        sell_qty=Decimal(181),
        min_qty=Decimal(50),
        base_asset="HIVE",
    )
    assert chart["basis"] == "step"
    assert chart["scale"] == "200"
    assert chart["sell_half_pct"] == 45.3
    assert chart["buy_half_pct"] == 20.0
    assert chart["net_direction"] == "sell"
    assert chart["net_qty_fmt"] == "101.000 HIVE"
    assert chart["net_half_pct"] == 25.3
    assert chart["min_half_pct"] == 12.5

    exact = dashboard_api.pending_split_chart(
        buy_qty=Decimal(0),
        sell_qty=Decimal(200),
        min_qty=Decimal(50),
        base_asset="HIVE",
    )
    assert exact["scale"] == "250"
    assert exact["sell_half_pct"] == 40.0


def test_split_chart_keeps_a_high_testnet_minimum_until_the_amount_passes_it():
    under = dashboard_api.pending_split_chart(
        buy_qty=Decimal(100),
        sell_qty=Decimal(0),
        min_qty=Decimal(181),
        base_asset="HIVE",
    )
    assert under["basis"] == "minimum"
    assert under["scale"] == "181"
    assert under["net_direction"] == "buy"

    over = dashboard_api.pending_split_chart(
        buy_qty=Decimal(190),
        sell_qty=Decimal(20),
        min_qty=Decimal(181),
        base_asset="HIVE",
    )
    assert over["basis"] == "step"
    assert over["scale"] == "200"
    assert over["net_direction"] == "buy"
    assert over["min_half_pct"] == 45.3


def test_split_chart_steps_other_assets_by_their_minimum():
    chart = dashboard_api.pending_split_chart(
        buy_qty=Decimal("0.2"),
        sell_qty=Decimal("1.2"),
        min_qty=Decimal("0.5"),
        base_asset="DASH",
    )
    assert chart["basis"] == "step"
    assert chart["scale"] == "1.5"
    assert chart["net_direction"] == "sell"
    assert chart["net_qty_fmt"] == "1.000 DASH"
    assert chart["min_half_pct"] == 16.7


def test_split_chart_omits_minimum_marks_when_none_is_stored():
    chart = dashboard_api.pending_split_chart(
        buy_qty=Decimal(10),
        sell_qty=Decimal(0),
        min_qty=Decimal(0),
        base_asset="HIVE",
    )
    assert chart["min_half_pct"] is None
    assert chart["min_qty_fmt"] == ""


def test_summary_is_empty_when_nothing_is_pending():
    summary = dashboard_api.summarize_pending_rebalances([])
    assert summary == {"pairs": [], "closest": None, "error": None}


def test_dashboard_template_puts_the_buy_sell_summary_above_the_moved_links():
    html = TEMPLATE.read_text()
    pending = html.index('id="pending-summary-section"')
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
    assert "Pending Buys and Sells" in html
    assert 'href="/admin/pending-rebalances"' in html
    assert "/admin/api/dashboard/pending-rebalances" in html
    assert "renderPendingSplit" in html
    assert "pending-split-track" in html
    assert "pending-split-min" in html
    assert 'background: #198754' in html
    assert 'background: #dc3545' in html
    assert "pending-split-buy-label" in html
    assert "pending-split-sell-label" in html
    assert "pairs.filter(pairHasPending)" in html
    assert "section.hidden = true" in html
    assert "No pending rebalances." not in html
    assert "data-net-trade" not in html
    assert "data-chunk-trade" not in html
    assert "data-chunk-hive" not in html
    assert "data-chunk-side" not in html
    assert "DASH/BTC still trades each side" not in html
    assert "Releasing the exchange hold in the sidebar" not in html


def test_dashboard_template_offers_a_show_zero_graphs_switch():
    html = TEMPLATE.read_text()
    title = html.index("⚖️ Pending Buys and Sells</a>")
    switch = html.index('id="show-zero-charts-switch"')
    assert switch > title
    assert "Show zero graphs" in html
    # the choice is persisted and shared with the detail page
    assert "v4vShowZeroRebalanceCharts" in html
    assert "initShowZeroChartsSwitch" in html
    # with the switch on every pair is drawn, zeros included
    # (whitespace-normalised so harmless formatting changes don't break this)
    normalized = " ".join(html.split())
    assert "showZeroChartsEnabled() ? pairs : pairs.filter(pairHasPending);" in normalized
    # a failed read clears the cache so the toggle can't revive stale data
    assert "lastPendingSummary = data.error ? null : data;" in normalized
    # toggling re-renders the already loaded data without a refetch
    assert "if (lastPendingSummary) renderPendingSummary(lastPendingSummary);" in html


def test_dashboard_refreshes_the_pending_summary_every_minute():
    html = TEMPLATE.read_text()
    assert "const PENDING_REFRESH_MS = 60000;" in html
    assert "setInterval(refreshPendingSummary, PENDING_REFRESH_MS);" in html
    # the refresh reuses the existing loader and guards against overlap
    assert "loadPendingSummary().finally(" in html
    assert "if (pendingSummaryRefreshBusy) return;" in html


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

    async def _no_marks(_bases):
        return {}

    monkeypatch.setattr(dashboard_api, "list_pending_rebalances", _records)
    monkeypatch.setattr(dashboard_api, "lookup_rebalance_orders", _details)
    monkeypatch.setattr(dashboard_api, "cover_marks", _no_marks)
    response = await dashboard_api.dashboard_pending_rebalances()
    body = json.loads(response.body)
    assert body["pairs"][0]["sell"]["pending_qty_fmt"] == "40.000 HIVE"
    assert body["pairs"][0]["sell"]["can_execute"] is False
    assert body["pairs"][0]["sell"]["orders"][0]["account"] == "alice"
    assert body["pairs"][0]["sell"]["orders"][0]["value_fmt"] == "40.000 HIVE"
    assert body["closest"]["label"] == "SELL HIVE/BTC"
    assert body["pairs"][0]["uncovered"]["open_kind"] == "sell"


@pytest.mark.asyncio
async def test_cover_marks_skip_a_failed_price(monkeypatch):
    class Adapter:
        def get_current_price(self, base, quote):
            assert quote == "BTC"
            if base == "HIVE":
                raise RuntimeError("book down")
            return Decimal("0.0006")

    monkeypatch.setattr(dashboard_api, "get_exchange_adapter", lambda: Adapter())
    marks = await dashboard_api.cover_marks(["HIVE", "DASH", "HIVE"])
    assert "HIVE" not in marks
    assert marks["DASH"] == Decimal(60_000)

    def _no_adapter():
        raise RuntimeError("no config")

    monkeypatch.setattr(dashboard_api, "get_exchange_adapter", _no_adapter)
    assert await dashboard_api.cover_marks(["HIVE"]) == {}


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


def _net_position(
    *,
    qty: str,
    can_execute: bool,
    reason: str = "ready",
    min_qty: str = "50",
    min_notional: str = "0.0001",
):
    from v4vapp_backend_v2.conversion.exchange_rebalance import NetPosition

    amount = Decimal(qty)
    return NetPosition(
        base_asset="HIVE",
        quote_asset="BTC",
        exchange="binance_convert",
        sell_pending_qty=amount,
        buy_pending_qty=Decimal(0),
        sell_pending_notional=amount * Decimal("0.00001"),
        net_qty=amount,
        net_direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        min_qty_threshold=Decimal(min_qty),
        min_notional_threshold=Decimal(min_notional),
        can_execute=can_execute,
        reason=reason,
    )


def _patch_manual_net(
    monkeypatch,
    *,
    trading: str,
    position,
    exchange_name: str = "binance_convert",
    price: Decimal | None = None,
    price_error: Exception | None = None,
    result_error: str | None = None,
    result_reason: str = "sent",
):
    from unittest.mock import AsyncMock, MagicMock

    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    sent: dict = {}

    async def fake_position(**kwargs):
        return position

    async def fake_execute(**kwargs):
        sent.update(kwargs)
        return RebalanceResult(
            executed=True,
            reason=result_reason,
            pending_qty=Decimal(0),
            error=result_error,
        )

    accounting = AsyncMock()

    async def fake_state():
        return trading

    adapter = MagicMock(exchange_name=exchange_name)
    if price_error is not None:
        adapter.get_current_price.side_effect = price_error
    elif price is not None:
        adapter.get_current_price.return_value = price

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.automatic_trading_state",
        fake_state,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: adapter,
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
async def test_net_trade_sends_dash_while_held(monkeypatch):
    sent, accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="1.5", can_execute=True),
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="DASH",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="1.5",
        )
    )
    body = json.loads(response.body)
    assert response.status_code == 200
    assert body["ok"] is True
    assert body["executed"] is True
    assert sent["base_asset"] == "DASH"
    assert sent["quote_asset"] == "BTC"
    assert sent["client_order_id"].startswith("net")
    accounting.assert_awaited_once()


@pytest.mark.asyncio
async def test_net_trade_refuses_an_unnetted_pair():
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="ETH",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="1",
        )
    )
    body = json.loads(response.body)
    assert response.status_code == 400
    assert body["ok"] is False
    assert "not on the Binance net" in body["detail"]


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
async def test_in_flight_block_asks_before_it_resends(monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
    )
    calls: list[dict] = []

    async def fake_execute(**kwargs):
        calls.append(kwargs)
        sent.update(kwargs)
        if kwargs.get("replace_in_flight"):
            return RebalanceResult(executed=True, reason="resent", pending_qty=Decimal(0))
        return RebalanceResult(
            executed=False,
            reason=(
                "A net order may already have been sent (net-first). "
                "Sending another can duplicate it."
            ),
            pending_qty=Decimal(60),
        )

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_net_rebalance",
        fake_execute,
    )
    blocked = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="60",
        )
    )
    blocked_body = json.loads(blocked.body)
    assert blocked.status_code == 409
    assert blocked_body["ok"] is False
    assert blocked_body["confirm_resend"] is True
    assert "net-first" in blocked_body["detail"]
    assert calls[0]["replace_in_flight"] is False

    resent = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="60",
            confirm_resend=True,
        )
    )
    resent_body = json.loads(resent.body)
    assert resent.status_code == 200
    assert resent_body["ok"] is True
    assert calls[1]["replace_in_flight"] is True


@pytest.mark.asyncio
async def test_a_live_net_lock_stays_a_refusal(monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
    )

    async def fake_execute(**kwargs):
        return RebalanceResult(
            executed=False,
            reason="Another net trade is already in progress",
            pending_qty=Decimal(0),
        )

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_net_rebalance",
        fake_execute,
    )
    response = await dashboard_api.dashboard_net_trade(
        dashboard_api.NetTradeBody(
            base_asset="HIVE",
            quote_asset="BTC",
            exchange="binance_convert",
            confirm_qty="60",
            confirm_resend=True,
        )
    )
    body = json.loads(response.body)
    assert response.status_code == 409
    assert body["ok"] is False
    assert "confirm_resend" not in body
    assert body["detail"].startswith("Another net trade")


@pytest.mark.asyncio
async def test_development_resend_confirmation_reaches_the_dev_trade(monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
        price=Decimal("0.00001"),
    )
    calls: list[dict] = []

    async def fake_dev(**kwargs):
        calls.append(kwargs)
        if kwargs.get("replace_in_flight"):
            return RebalanceResult(executed=True, reason="dev resent", pending_qty=Decimal(0))
        return RebalanceResult(
            executed=False,
            reason="A net order may already have been sent (dev-first). Sending another can duplicate it.",
            pending_qty=Decimal(10),
        )

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.development_mode",
        lambda: True,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_dev_hive_trade",
        fake_dev,
    )
    blocked = await dashboard_api.dashboard_net_trade(
        _chunk_body(confirm_qty="0", chunk_hive="10", chunk_side="sell")
    )
    blocked_body = json.loads(blocked.body)
    assert blocked.status_code == 409
    assert blocked_body["confirm_resend"] is True
    assert calls[0]["replace_in_flight"] is False

    resent = await dashboard_api.dashboard_net_trade(
        _chunk_body(confirm_qty="0", chunk_hive="10", chunk_side="sell", confirm_resend=True)
    )
    assert resent.status_code == 200
    assert json.loads(resent.body)["ok"] is True
    assert calls[1]["replace_in_flight"] is True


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
    assert "quantity" not in sent
    assert body["accounting_error"] is None
    accounting.assert_awaited_once()
    assert accounting.await_args.kwargs["tracked_op"].cust_id == "treasury"


@pytest.mark.asyncio
async def test_pending_update_failure_is_not_an_accounting_error(monkeypatch):
    _sent, accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
        result_error="pending_update_failed",
        result_reason="Net order was sent but the pending rows were not updated",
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
    assert body["accounting_error"] is None
    assert "pending rows" in body["reason"]
    accounting.assert_awaited_once()


@pytest.mark.asyncio
async def test_accounting_failure_is_reported_on_its_own(monkeypatch):
    _sent, accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="60", can_execute=True),
    )
    accounting.side_effect = RuntimeError("ledger down")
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
    assert body["accounting_error"] == "accounting_error"


def _chunk_body(**extra):
    body = {
        "base_asset": "HIVE",
        "quote_asset": "BTC",
        "exchange": "binance_convert",
        "confirm_qty": "200",
    }
    body.update(extra)
    return dashboard_api.NetTradeBody(**body)


@pytest.mark.asyncio
async def test_chunk_hive_sends_only_that_quantity(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_hive="80"))
    body = json.loads(response.body)
    assert response.status_code == 200
    assert body["ok"] is True
    assert sent["quantity"] == Decimal(80)
    assert sent["client_order_id"].startswith("net")


@pytest.mark.asyncio
async def test_chunk_sends_when_the_full_net_is_not_marked_ready(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=False, reason="stored minimums missing"),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_hive="80"))
    assert response.status_code == 200
    assert sent["quantity"] == Decimal(80)


@pytest.mark.asyncio
async def test_chunk_larger_than_the_net_is_refused(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_hive="250"))
    assert response.status_code == 400
    assert "larger than the net" in json.loads(response.body)["detail"]
    assert sent == {}


@pytest.mark.asyncio
async def test_chunk_below_the_minimum_is_refused(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_hive="40"))
    assert response.status_code == 400
    assert "below the minimum" in json.loads(response.body)["detail"]
    assert sent == {}


@pytest.mark.asyncio
async def test_chunk_sats_convert_at_the_live_price(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_sats="80,000"))
    assert response.status_code == 200
    assert sent["quantity"] == Decimal(80)


@pytest.mark.asyncio
async def test_chunk_sats_use_the_pending_price_when_the_live_price_fails(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price_error=RuntimeError("no price"),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_sats="80000"))
    assert response.status_code == 200
    assert sent["quantity"] == Decimal(80)


@pytest.mark.asyncio
async def test_chunk_hive_and_sats_must_agree(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(
        _chunk_body(chunk_hive="80", chunk_sats="1000")
    )
    assert response.status_code == 400
    assert "Enter one of them" in json.loads(response.body)["detail"]
    assert sent == {}


def _patch_development_trade(monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceResult

    dev_sent: dict = {}

    async def fake_dev(**kwargs):
        dev_sent.update(kwargs)
        return RebalanceResult(executed=True, reason="dev sent", pending_qty=Decimal(0))

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.development_mode",
        lambda: True,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_dev_hive_trade",
        fake_dev,
    )
    return dev_sent


@pytest.mark.asyncio
async def test_production_ignores_a_requested_buy_side(monkeypatch):
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.development_mode",
        lambda: False,
    )
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    response = await dashboard_api.dashboard_net_trade(
        _chunk_body(chunk_hive="10", chunk_side="buy")
    )
    assert response.status_code == 400
    assert "below the minimum" in json.loads(response.body)["detail"]
    assert sent == {}


@pytest.mark.asyncio
async def test_development_can_buy_or_sell_any_hive_amount(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
        price=Decimal("0.00001"),
    )
    dev_sent = _patch_development_trade(monkeypatch)
    response = await dashboard_api.dashboard_net_trade(
        _chunk_body(confirm_qty="0", chunk_hive="250", chunk_side="sell")
    )
    assert response.status_code == 200
    assert json.loads(response.body)["ok"] is True
    assert sent == {}
    assert dev_sent["quantity"] == Decimal(250)
    assert dev_sent["side"] == RebalanceDirection.SELL_BASE_FOR_QUOTE
    assert dev_sent["client_order_id"].startswith("dev")

    dev_sent.clear()
    response = await dashboard_api.dashboard_net_trade(
        _chunk_body(confirm_qty="0", chunk_hive="10", chunk_side="buy")
    )
    assert response.status_code == 200
    assert sent == {}
    assert dev_sent["quantity"] == Decimal(10)
    assert dev_sent["side"] == RebalanceDirection.BUY_BASE_WITH_QUOTE


@pytest.mark.asyncio
async def test_development_still_refuses_no_trade(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="no_trade",
        position=_net_position(qty="200", can_execute=True),
    )
    dev_sent = _patch_development_trade(monkeypatch)
    response = await dashboard_api.dashboard_net_trade(
        _chunk_body(chunk_hive="10", chunk_side="buy")
    )
    assert response.status_code == 400
    assert "no_trade" in json.loads(response.body)["detail"]
    assert sent == {}
    assert dev_sent == {}


@pytest.mark.asyncio
async def test_blank_chunk_boxes_still_send_the_whole_net(monkeypatch):
    sent, _accounting = _patch_manual_net(
        monkeypatch,
        trading="held",
        position=_net_position(qty="200", can_execute=True),
    )
    response = await dashboard_api.dashboard_net_trade(_chunk_body(chunk_hive="", chunk_sats=""))
    assert response.status_code == 200
    assert "quantity" not in sent


def test_exchange_trade_row_formats_a_hive_btc_fill():
    from bson import Decimal128

    row = dashboard_api.format_rebalance_trade(
        {
            "executed": True,
            "reason": "Trade executed successfully",
            "timestamp": datetime(2026, 12, 7, 8, 0, tzinfo=UTC),
            "order_result": {
                "exchange": "binance_convert",
                "symbol": "HIVEBTC",
                "order_id": "9914",
                "side": "SELL",
                "status": "FILLED",
                "executed_qty": Decimal128("100"),
                "quote_qty": Decimal128("0.00005"),
                "avg_price": Decimal128("0.00000050"),
                "fee_original": Decimal128("0"),
                "fee_asset": "BTC",
                "base_asset": "HIVE",
                "quote_asset": "BTC",
            },
        },
        now=datetime(2026, 12, 7, 10, 14, tzinfo=UTC),
    )
    assert row["age"] == "2h 14m"
    assert row["when_display"] == "2026-12-07 08:00 UTC"
    assert row["side"] == "SELL"
    assert row["symbol"] == "HIVE/BTC"
    assert row["qty_fmt"] == "100.000 HIVE"
    assert row["quote_fmt"] == "5,000 sats"
    assert row["price_fmt"] == "50.0 sats"
    assert row["fee_fmt"] == ""
    assert row["exchange"] == "binance_convert"
    assert row["order_id"] == "9914"
    assert row["reason"] == "Trade executed successfully"


def test_exchange_trade_row_keeps_a_result_that_has_no_order():
    row = dashboard_api.format_rebalance_trade(
        {
            "reason": "Below minimum",
            "timestamp": datetime(2026, 12, 7, 9, 0, tzinfo=UTC),
        },
        now=datetime(2026, 12, 7, 9, 45, tzinfo=UTC),
    )
    assert row["age"] == "45m"
    assert row["side"] == ""
    assert row["symbol"] == ""
    assert row["qty_fmt"] == ""
    assert row["reason"] == "Below minimum"


class _TradeCursor:
    def __init__(self, docs):
        self.docs = docs
        self.sort_args = None
        self.limit_n = None

    def sort(self, key, direction):
        self.sort_args = (key, direction)
        return self

    def limit(self, count):
        self.limit_n = count
        return self

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for doc in self.docs:
            yield doc


class _TradeCollection:
    def __init__(self, docs):
        self.cursor = _TradeCursor(docs)
        self.find_args = None

    def find(self, *args, **kwargs):
        self.find_args = (args, kwargs)
        return self.cursor


@pytest.mark.asyncio
async def test_recent_exchange_trades_are_the_newest_twenty(monkeypatch):
    from bson import Decimal128

    collection = _TradeCollection(
        [
            {
                "reason": "filled",
                "timestamp": datetime(2026, 12, 7, 8, 0, tzinfo=UTC),
                "order_result": {
                    "side": "buy",
                    "symbol": "DASHBTC",
                    "executed_qty": Decimal128("1.5"),
                    "quote_qty": Decimal128("0.00002"),
                    "avg_price": Decimal128("0.00001333"),
                    "fee_original": Decimal128("0.00000001"),
                    "fee_asset": "BTC",
                },
            }
        ]
    )
    monkeypatch.setattr(
        dashboard_api.RebalanceResult,
        "collection",
        classmethod(lambda cls: collection),
    )
    trades = await dashboard_api.list_recent_rebalance_results(20)
    assert collection.cursor.sort_args == ("timestamp", -1)
    assert collection.cursor.limit_n == 20
    projection = collection.find_args[0][1]
    assert projection["order_result.raw_response"] == 0
    assert projection["order_result.trade_quote"] == 0
    assert trades[0]["side"] == "BUY"
    assert trades[0]["symbol"] == "DASH/BTC"
    assert trades[0]["qty_fmt"] == "1.500 DASH"
    assert trades[0]["price_fmt"] == "1,333.0 sats"
    assert trades[0]["fee_fmt"].endswith("sats")


@pytest.mark.asyncio
async def test_rebalance_results_endpoint_returns_the_rows(monkeypatch):
    async def _rows(limit):
        assert limit == 20
        return [{"symbol": "HIVE/BTC", "side": "SELL"}]

    monkeypatch.setattr(dashboard_api, "list_recent_rebalance_results", _rows)
    response = await dashboard_api.dashboard_rebalance_results()
    body = json.loads(response.body)
    assert body["error"] is None
    assert body["trades"][0]["symbol"] == "HIVE/BTC"


@pytest.mark.asyncio
async def test_rebalance_results_endpoint_reports_a_read_failure(monkeypatch):
    async def _boom(limit):
        raise RuntimeError("mongo down")

    monkeypatch.setattr(dashboard_api, "list_recent_rebalance_results", _boom)
    response = await dashboard_api.dashboard_rebalance_results()
    body = json.loads(response.body)
    assert body["trades"] == []
    assert "mongo down" in body["error"]

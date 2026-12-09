"""HIVE/BTC and DASH/BTC net buy against sell."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from pymongo.errors import DuplicateKeyError

from v4vapp_backend_v2.conversion import exchange_rebalance as er
from v4vapp_backend_v2.conversion.exchange_protocol import (
    ExchangeBelowMinimumError,
    ExchangeConnectionError,
    ExchangeMinimums,
    ExchangeOrderResult,
)
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    RebalanceDirection,
    add_pending_rebalance,
    claim_rebalance_pair,
    execute_dev_hive_trade,
    execute_net_rebalance,
    lock_block_reason,
)


class FakeLockCollection:
    """Unique pair lock, enough to exercise claim and the in-flight marker."""

    def __init__(self):
        self.docs: list[dict] = []

    async def create_index(self, keys, name=None, unique=False):
        return name

    def _key(self, doc: dict) -> tuple:
        return (doc["base_asset"], doc["quote_asset"], doc["exchange"])

    def _match(self, doc: dict, filt: dict) -> bool:
        for key, expected in filt.items():
            if isinstance(expected, dict) and "$lt" in expected:
                value = doc.get(key)
                if value is None or not value < expected["$lt"]:
                    return False
                continue
            if isinstance(expected, dict) and "$ne" in expected:
                if doc.get(key) == expected["$ne"]:
                    return False
                continue
            if doc.get(key) != expected:
                return False
        return True

    async def insert_one(self, doc):
        if any(self._key(existing) == self._key(doc) for existing in self.docs):
            raise DuplicateKeyError("duplicate rebalance lock")
        self.docs.append(dict(doc))
        inserted = MagicMock()
        inserted.inserted_id = "1"
        inserted.acknowledged = True
        return inserted

    async def find_one(self, filt):
        for doc in self.docs:
            if self._match(doc, filt):
                return doc
        return None

    async def find_one_and_update(self, filt, update):
        for doc in self.docs:
            if self._match(doc, filt):
                before = dict(doc)
                doc.update(update.get("$set", {}))
                return before
        return None

    async def update_one(self, filt, update):
        modified = 0
        for doc in self.docs:
            if self._match(doc, filt):
                doc.update(update.get("$set", {}))
                modified += 1
        result = MagicMock()
        result.matched_count = modified
        result.modified_count = modified
        result.acknowledged = True
        result.upserted_id = None
        result.raw_result = {}
        return result


class _Adapter:
    exchange_name = "binance_convert"

    def __init__(self, *, fail: Exception | None = None, executed: Decimal | None = None):
        self.fail = fail
        self.executed = executed
        self.sells: list[dict] = []
        self.buys: list[dict] = []

    def get_min_order_requirements(self, base_asset: str, quote_asset: str) -> ExchangeMinimums:
        return ExchangeMinimums(
            min_qty=Decimal(50),
            min_notional=Decimal("0.00000001"),
            step_size=Decimal("0.00000001"),
        )

    def get_current_price(self, base_asset: str, quote_asset: str) -> Decimal:
        return Decimal("0.00002")

    def _order(self, side: str, requested: Decimal, client_order_id: str | None):
        filled = self.executed if self.executed is not None else requested
        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol="HIVEBTC",
            order_id="ord-net",
            client_order_id=client_order_id or "",
            side=side,
            status="FILLED",
            requested_qty=requested,
            executed_qty=filled,
            quote_qty=filled * Decimal("0.00002"),
            avg_price=Decimal("0.00002"),
            fee_msats=Decimal(0),
            fee_original=Decimal(0),
            fee_asset="BTC",
            raw_response={},
            base_asset="HIVE",
            quote_asset="BTC",
        )

    def market_sell(self, **kwargs):
        self.sells.append(kwargs)
        if self.fail:
            raise self.fail
        return self._order("SELL", kwargs["quantity"], kwargs.get("client_order_id"))

    def market_buy(self, **kwargs):
        self.buys.append(kwargs)
        if self.fail:
            raise self.fail
        return self._order("BUY", kwargs["quantity"], kwargs.get("client_order_id"))


@pytest.fixture
def rows(monkeypatch):
    records: dict[tuple, er.PendingRebalance] = {}

    async def get_or_create(base_asset, quote_asset, direction, exchange="binance"):
        key = (base_asset, quote_asset, direction, exchange)
        if key not in records:
            records[key] = er.PendingRebalance(
                base_asset=base_asset,
                quote_asset=quote_asset,
                direction=direction,
                exchange=exchange,
                min_qty_threshold=Decimal(50),
                min_notional_threshold=Decimal("0.00000001"),
            )
        return records[key]

    async def save(self):
        return None

    monkeypatch.setattr(er.PendingRebalance, "get_or_create", get_or_create)
    monkeypatch.setattr(er.PendingRebalance, "save", save)
    monkeypatch.setattr(er.RebalanceResult, "save", save)

    async def quiet_magi(**kwargs):
        return None

    monkeypatch.setattr(er, "log_magi_rebalance_shadow", quiet_magi)
    return records


@pytest.fixture
def locks(monkeypatch):
    fake = FakeLockCollection()
    monkeypatch.setattr(er, "_lock_index_ready", False)
    monkeypatch.setattr(er, "_lock_collection", lambda: fake)
    return fake


def _seed(
    records,
    *,
    sell: str,
    buy: str,
    sell_ids: list[str] | None = None,
    buy_ids: list[str] | None = None,
):
    exchange = "binance_convert"
    records[("HIVE", "BTC", RebalanceDirection.SELL_BASE_FOR_QUOTE, exchange)] = (
        er.PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            exchange=exchange,
            pending_qty=Decimal(sell),
            pending_quote_value=Decimal(sell) * Decimal("0.00002"),
            min_qty_threshold=Decimal(50),
            min_notional_threshold=Decimal("0.00000001"),
            transaction_ids=list(sell_ids or []),
            transaction_count=len(sell_ids or []),
        )
    )
    records[("HIVE", "BTC", RebalanceDirection.BUY_BASE_WITH_QUOTE, exchange)] = (
        er.PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
            exchange=exchange,
            pending_qty=Decimal(buy),
            pending_quote_value=Decimal(buy) * Decimal("0.00002"),
            min_qty_threshold=Decimal(50),
            min_notional_threshold=Decimal("0.00000001"),
            transaction_ids=list(buy_ids or []),
            transaction_count=len(buy_ids or []),
        )
    )


def _row(records, direction: RebalanceDirection) -> er.PendingRebalance:
    return records[("HIVE", "BTC", direction, "binance_convert")]


def test_lock_block_reason_keeps_a_sent_order_ahead_of_expiry():
    now = datetime(2026, 12, 6, tzinfo=UTC)
    assert lock_block_reason(None, now) is None
    expired = {
        "in_flight": None,
        "expires_at": now - timedelta(seconds=1),
    }
    assert lock_block_reason(expired, now) is None
    busy = {"in_flight": None, "expires_at": now + timedelta(seconds=30)}
    assert lock_block_reason(busy, now) == "Another net trade is already in progress"
    frozen = {
        "in_flight": {"client_order_id": "netabc"},
        "expires_at": now - timedelta(seconds=1),
    }
    reason = lock_block_reason(frozen, now)
    assert reason is not None
    assert reason.startswith("A net order may already have been sent (netabc)")


@pytest.mark.asyncio
async def test_second_claim_waits_and_a_frozen_order_is_not_retried(locks):
    first, first_reason = await claim_rebalance_pair("HIVE", "BTC", "binance_convert", "owner-a")
    assert first is True
    assert first_reason == ""

    second, second_reason = await claim_rebalance_pair("HIVE", "BTC", "binance_convert", "owner-b")
    assert second is False
    assert second_reason.startswith("Another net trade")

    locks.docs[0]["in_flight"] = {"client_order_id": "netabc"}
    locks.docs[0]["expires_at"] = datetime.now(tz=UTC) - timedelta(seconds=5)
    third, third_reason = await claim_rebalance_pair("HIVE", "BTC", "binance_convert", "owner-c")
    assert third is False
    assert third_reason.startswith("A net order may already have been sent")


@pytest.mark.asyncio
async def test_net_table_sells_only_the_difference(rows, locks):
    _seed(rows, sell="0", buy="30")
    adapter = _Adapter()
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty=Decimal(90),
        transaction_id="sell-90",
        net=True,
    )
    assert result.executed is True
    assert adapter.sells[0]["quantity"] == Decimal(60)
    assert adapter.sells[0]["client_order_id"] == "sell-90"
    assert adapter.buys == []
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(0)
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(0)


@pytest.mark.asyncio
async def test_net_table_buys_only_the_difference(rows, locks):
    _seed(rows, sell="20", buy="0")
    adapter = _Adapter()
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
        qty=Decimal(80),
        transaction_id="buy-80",
        net=True,
    )
    assert result.executed is True
    assert adapter.buys[0]["quantity"] == Decimal(60)
    assert adapter.buys[0]["client_order_id"] == "buy-80"
    assert adapter.sells == []
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(0)
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(0)


@pytest.mark.asyncio
async def test_net_below_minimum_does_not_trade(rows, locks):
    _seed(rows, sell="0", buy="40")
    adapter = _Adapter()
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty=Decimal(60),
        transaction_id="sell-60",
        net=True,
    )
    assert result.executed is False
    assert "below minimum" in result.reason
    assert adapter.sells == []
    assert adapter.buys == []
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(60)
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(40)


@pytest.mark.asyncio
async def test_hold_blocks_a_net_that_would_otherwise_trade(rows, locks):
    _seed(rows, sell="0", buy="30")
    adapter = _Adapter()
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty=Decimal(90),
        transaction_id="sell-held",
        hold=True,
        net=True,
    )
    assert result.executed is False
    assert result.reason.startswith("HELD")
    assert adapter.sells == []
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(90)
    assert locks.docs == []


@pytest.mark.asyncio
async def test_rejected_order_keeps_the_saved_add(rows, locks):
    adapter = _Adapter(fail=ExchangeBelowMinimumError("too small"))
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty=Decimal(90),
        transaction_id="sell-reject",
        net=True,
    )
    assert result.executed is False
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(90)
    assert locks.docs[0]["in_flight"] is None
    assert locks.docs[0]["owner"] == ""


@pytest.mark.asyncio
async def test_connection_error_leaves_the_in_flight_marker(rows, locks):
    _seed(rows, sell="90", buy="30")
    adapter = _Adapter(fail=ExchangeConnectionError("timeout"))
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-first",
    )
    assert result.executed is False
    assert result.reason == "Exchange connection error"
    assert locks.docs[0]["in_flight"]["client_order_id"] == "net-first"
    assert len(adapter.sells) == 1

    again = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
    )
    assert again.executed is False
    assert again.reason.startswith("A net order may already have been sent (net-first)")
    assert len(adapter.sells) == 1


@pytest.mark.asyncio
async def test_confirmed_resend_replaces_a_failed_order(rows, locks):
    _seed(rows, sell="90", buy="30")
    adapter = _Adapter(fail=ExchangeConnectionError("timeout"))
    failed = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-first",
    )
    assert failed.executed is False
    assert locks.docs[0]["in_flight"]["client_order_id"] == "net-first"

    adapter.fail = None
    resent = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-second",
        replace_in_flight=True,
    )
    assert resent.executed is True
    assert len(adapter.sells) == 2
    assert adapter.sells[1]["client_order_id"] == "net-second"
    assert locks.docs[0]["in_flight"] is None
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(0)
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(0)


@pytest.mark.asyncio
async def test_confirmed_resend_does_not_steal_a_live_claim(rows, locks):
    _seed(rows, sell="90", buy="30")
    claimed, reason = await claim_rebalance_pair("HIVE", "BTC", "binance_convert", "owner-live")
    assert claimed is True
    assert reason == ""
    adapter = _Adapter()
    blocked = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-second",
        replace_in_flight=True,
    )
    assert blocked.executed is False
    assert blocked.reason.startswith("Another net trade")
    assert adapter.sells == []
    assert locks.docs[0]["owner"] == "owner-live"
    assert locks.docs[0]["in_flight"] is None


@pytest.mark.asyncio
async def test_confirmed_dev_resend_replaces_a_failed_order(rows, locks):
    _seed(rows, sell="90", buy="30")
    adapter = _Adapter(fail=ExchangeConnectionError("timeout"))
    failed = await execute_dev_hive_trade(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        side=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        quantity=Decimal(10),
        client_order_id="dev-first",
    )
    assert failed.executed is False
    assert locks.docs[0]["in_flight"]["client_order_id"] == "dev-first"

    quiet = await execute_dev_hive_trade(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        side=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        quantity=Decimal(10),
        client_order_id="dev-quiet",
    )
    assert quiet.executed is False
    assert quiet.reason.startswith("A net order may already have been sent (dev-first)")
    assert len(adapter.sells) == 1

    adapter.fail = None
    resent = await execute_dev_hive_trade(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        side=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        quantity=Decimal(10),
        client_order_id="dev-second",
        replace_in_flight=True,
    )
    assert resent.executed is True
    assert adapter.sells[1]["client_order_id"] == "dev-second"
    assert locks.docs[0]["in_flight"] is None
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(80)


@pytest.mark.asyncio
async def test_partial_fill_keeps_the_remainder_and_its_orders(rows, locks):
    _seed(rows, sell="100", buy="30", sell_ids=["s1", "s2"], buy_ids=["b1"])
    adapter = _Adapter(executed=Decimal(40))
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-part",
    )
    assert result.executed is True
    assert result.pending_qty == Decimal(30)
    sell = _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE)
    buy = _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE)
    assert sell.pending_qty == Decimal(30)
    assert sell.transaction_ids == ["s1", "s2"]
    assert buy.pending_qty == Decimal(0)
    assert buy.transaction_ids == []
    assert adapter.sells[0]["quantity"] == Decimal(70)
    assert adapter.sells[0]["client_order_id"] == "net-part"


@pytest.mark.asyncio
async def test_chunk_reduces_only_the_traded_side(rows, locks):
    _seed(rows, sell="200", buy="50", sell_ids=["s1"], buy_ids=["b1"])
    adapter = _Adapter()
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        client_order_id="net-chunk",
        quantity=Decimal(80),
    )
    assert result.executed is True
    assert adapter.sells[0]["quantity"] == Decimal(80)
    sell = _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE)
    buy = _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE)
    assert sell.pending_qty == Decimal(120)
    assert sell.transaction_ids == ["s1"]
    assert buy.pending_qty == Decimal(50)
    assert buy.transaction_ids == ["b1"]


@pytest.mark.asyncio
async def test_buy_chunk_leaves_the_sell_side(rows, locks):
    _seed(rows, sell="50", buy="200", sell_ids=["s1"], buy_ids=["b1"])
    adapter = _Adapter()
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        quantity=Decimal(80),
    )
    assert result.executed is True
    assert adapter.buys[0]["quantity"] == Decimal(80)
    assert adapter.sells == []
    sell = _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE)
    buy = _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE)
    assert buy.pending_qty == Decimal(120)
    assert buy.transaction_ids == ["b1"]
    assert sell.pending_qty == Decimal(50)
    assert sell.transaction_ids == ["s1"]


@pytest.mark.asyncio
async def test_chunk_equal_to_the_net_clears_the_offset(rows, locks):
    _seed(rows, sell="200", buy="50", sell_ids=["s1"], buy_ids=["b1"])
    adapter = _Adapter()
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        quantity=Decimal(150),
    )
    assert result.executed is True
    assert adapter.sells[0]["quantity"] == Decimal(150)
    sell = _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE)
    buy = _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE)
    assert sell.pending_qty == Decimal(0)
    assert buy.pending_qty == Decimal(0)
    assert buy.transaction_ids == []


@pytest.mark.asyncio
async def test_chunk_outside_the_net_is_not_sent(rows, locks):
    _seed(rows, sell="200", buy="50")
    adapter = _Adapter()
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        quantity=Decimal(180),
    )
    assert result.executed is False
    assert result.reason == "Chunk is outside the net"
    assert adapter.sells == []
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(200)
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(50)


@pytest.mark.asyncio
async def test_chunk_below_the_minimum_is_not_sent(rows, locks):
    _seed(rows, sell="200", buy="50")
    adapter = _Adapter()
    result = await execute_net_rebalance(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        quantity=Decimal(40),
    )
    assert result.executed is False
    assert "below minimum" in result.reason
    assert adapter.sells == []
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(200)


@pytest.mark.asyncio
async def test_dev_trade_can_buy_any_amount_and_leaves_the_sell_side(rows, locks):
    _seed(rows, sell="200", buy="50", sell_ids=["s1"], buy_ids=["b1"])
    adapter = _Adapter()
    result = await execute_dev_hive_trade(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        side=RebalanceDirection.BUY_BASE_WITH_QUOTE,
        quantity=Decimal(80),
        client_order_id="dev-buy",
    )
    assert result.executed is True
    assert adapter.buys[0]["quantity"] == Decimal(80)
    assert adapter.sells == []
    sell = _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE)
    buy = _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE)
    assert sell.pending_qty == Decimal(200)
    assert sell.transaction_ids == ["s1"]
    assert buy.pending_qty == Decimal(0)
    assert buy.transaction_ids == []


@pytest.mark.asyncio
async def test_dev_trade_sells_below_the_minimum(rows, locks):
    _seed(rows, sell="200", buy="50")
    adapter = _Adapter()
    result = await execute_dev_hive_trade(
        exchange_adapter=adapter,
        base_asset="HIVE",
        quote_asset="BTC",
        side=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        quantity=Decimal(1),
    )
    assert result.executed is True
    assert adapter.sells[0]["quantity"] == Decimal(1)
    assert _row(rows, RebalanceDirection.SELL_BASE_FOR_QUOTE).pending_qty == Decimal(199)
    assert _row(rows, RebalanceDirection.BUY_BASE_WITH_QUOTE).pending_qty == Decimal(50)


def test_customer_net_pair_includes_hive_and_dash():
    assert er.customer_net_pair("DASH", "BTC") is True
    assert er.customer_hive_btc("dash", "btc") is True
    assert er.customer_net_pair("HIVE", "BTC") is True
    assert er.customer_net_pair("ETH", "BTC") is False
    assert er.customer_net_pair("DASH", "USDT") is False


@pytest.mark.asyncio
async def test_dash_nets_the_difference(rows, locks):
    """A DASH sell offsets the buy row and sends only the difference."""
    exchange = "binance_convert"
    records = rows
    records[("DASH", "BTC", RebalanceDirection.BUY_BASE_WITH_QUOTE, exchange)] = (
        er.PendingRebalance(
            base_asset="DASH",
            quote_asset="BTC",
            direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
            exchange=exchange,
            pending_qty=Decimal(40),
            pending_quote_value=Decimal("0.001"),
            min_qty_threshold=Decimal(1),
            min_notional_threshold=Decimal("0.00000001"),
        )
    )

    class DashAdapter(_Adapter):
        def get_min_order_requirements(
            self, base_asset: str, quote_asset: str
        ) -> ExchangeMinimums:
            return ExchangeMinimums(
                min_qty=Decimal(1),
                min_notional=Decimal("0.00000001"),
                step_size=Decimal("0.001"),
            )

        def _order(self, side: str, requested: Decimal, client_order_id: str | None):
            order = super()._order(side, requested, client_order_id)
            order.base_asset = "DASH"
            order.symbol = "DASHBTC"
            return order

    adapter = DashAdapter()
    result = await add_pending_rebalance(
        exchange_adapter=adapter,
        base_asset="DASH",
        quote_asset="BTC",
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        qty=Decimal(90),
        transaction_id="dash-sell",
        net=True,
    )
    assert result.executed is True
    assert adapter.sells[0]["quantity"] == Decimal(50)
    assert adapter.sells[0]["base_asset"] == "DASH"
    assert adapter.buys == []
    sell = records[("DASH", "BTC", RebalanceDirection.SELL_BASE_FOR_QUOTE, exchange)]
    buy = records[("DASH", "BTC", RebalanceDirection.BUY_BASE_WITH_QUOTE, exchange)]
    assert sell.pending_qty == Decimal(0)
    assert buy.pending_qty == Decimal(0)
    assert len(locks.docs) == 1
    assert locks.docs[0]["base_asset"] == "DASH"
    assert locks.docs[0]["in_flight"] is None

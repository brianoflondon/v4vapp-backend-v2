"""
Unit tests for exchange_rebalance module.

Tests the pending amount tracking and rebalancing system.
"""

from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import ANY, MagicMock, patch

import pytest

from v4vapp_backend_v2.conversion.exchange_protocol import (
    BaseExchangeAdapter,
    ExchangeBelowMinimumError,
    ExchangeConnectionError,
    ExchangeMinimums,
    ExchangeOrderResult,
)
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    NetPosition,
    PendingRebalance,
    RebalanceDirection,
    RebalanceResult,
    add_pending_rebalance,
    execute_net_rebalance,
    execute_rebalance_trade,
    force_execute_pending,
    get_net_position,
    get_pending_rebalances,
)


@pytest.fixture(autouse=True)
def magi_shadow_calls(monkeypatch):
    """Keep rebalance tests off the Magi indexer and the public book."""
    calls = []

    async def fake(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_rebalance.log_magi_rebalance_shadow",
        fake,
    )
    return calls


class TestRebalanceDirection:
    """Tests for RebalanceDirection enum."""

    def test_sell_direction(self):
        """Test SELL direction value."""
        assert RebalanceDirection.SELL_BASE_FOR_QUOTE == "sell"
        assert RebalanceDirection.SELL_BASE_FOR_QUOTE.value == "sell"

    def test_buy_direction(self):
        """Test BUY direction value."""
        assert RebalanceDirection.BUY_BASE_WITH_QUOTE == "buy"
        assert RebalanceDirection.BUY_BASE_WITH_QUOTE.value == "buy"

    def test_direction_is_str_enum(self):
        """Test that direction can be used as string."""
        direction = RebalanceDirection.SELL_BASE_FOR_QUOTE
        assert f"Action: {direction}" == "Action: sell"


class TestPendingRebalance:
    """Tests for PendingRebalance model."""

    def test_create_pending_rebalance(self):
        """Test creating a pending rebalance."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        assert pending.base_asset == "HIVE"
        assert pending.quote_asset == "BTC"
        assert pending.direction == RebalanceDirection.SELL_BASE_FOR_QUOTE
        assert pending.exchange == "binance"
        assert pending.pending_qty == Decimal("0")
        assert pending.pending_quote_value == Decimal("0")
        assert pending.transaction_count == 0
        assert pending.transaction_ids == []

    def test_symbol_property(self):
        """Test symbol property returns correct pair."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )
        assert pending.symbol == "HIVEBTC"

    def test_add_pending_increases_amounts(self):
        """Test add_pending increases accumulated amounts."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        pending.add_pending(
            qty=Decimal("100"),
            quote_value=Decimal("0.00123"),
            transaction_id="trx-001",
        )

        assert pending.pending_qty == Decimal("100")
        assert pending.pending_quote_value == Decimal("0.00123")
        assert pending.transaction_count == 1
        assert pending.transaction_ids == ["trx-001"]

    def test_add_pending_accumulates(self):
        """Test multiple add_pending calls accumulate."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        pending.add_pending(qty=Decimal("50"), quote_value=Decimal("0.0005"))
        pending.add_pending(qty=Decimal("75"), quote_value=Decimal("0.00075"))
        pending.add_pending(qty=Decimal("25"), quote_value=Decimal("0.00025"))

        assert pending.pending_qty == Decimal("150")
        assert pending.pending_quote_value == Decimal("0.0015")
        assert pending.transaction_count == 3

    def test_add_pending_without_transaction_id(self):
        """Test add_pending works without transaction ID."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        pending.add_pending(qty=Decimal("100"), quote_value=Decimal("0.001"))

        assert pending.transaction_count == 1
        assert pending.transaction_ids == []

    def test_can_execute_with_no_pending(self):
        """Test can_execute returns False when no pending amount."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            min_qty_threshold=Decimal("1"),
            min_notional_threshold=Decimal("0.0001"),
        )

        can_execute, reason = pending.can_execute()

        assert can_execute is False
        assert "No pending quantity" in reason

    def test_can_execute_below_qty_threshold(self):
        """Test can_execute returns False when below qty threshold."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            min_qty_threshold=Decimal("100"),
            min_notional_threshold=Decimal("0.0001"),
        )
        pending.add_pending(qty=Decimal("50"), quote_value=Decimal("0.0005"))

        can_execute, reason = pending.can_execute()

        assert can_execute is False
        assert "below minimum" in reason

    def test_can_execute_below_notional_threshold(self):
        """Test can_execute returns False when below notional threshold."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            min_qty_threshold=Decimal("1"),
            min_notional_threshold=Decimal("0.001"),
        )
        pending.add_pending(qty=Decimal("100"), quote_value=Decimal("0.0005"))

        can_execute, reason = pending.can_execute()

        assert can_execute is False
        assert "notional" in reason.lower()

    def test_can_execute_meets_thresholds(self):
        """Test can_execute returns True when thresholds are met."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            min_qty_threshold=Decimal("100"),
            min_notional_threshold=Decimal("0.001"),
        )
        pending.add_pending(qty=Decimal("150"), quote_value=Decimal("0.0015"))

        can_execute, reason = pending.can_execute()

        assert can_execute is True
        assert reason == "OK"

    def test_reset_after_execution_full_fill(self):
        """Test reset_after_execution with full fill."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )
        pending.add_pending(
            qty=Decimal("100"), quote_value=Decimal("0.001"), transaction_id="trx-001"
        )
        pending.add_pending(
            qty=Decimal("50"), quote_value=Decimal("0.0005"), transaction_id="trx-002"
        )

        pending.reset_after_execution(executed_qty=Decimal("150"))

        assert pending.pending_qty == Decimal("0")
        assert pending.pending_quote_value == Decimal("0")
        assert pending.transaction_count == 0
        assert pending.transaction_ids == []
        assert pending.total_executed_qty == Decimal("150")
        assert pending.execution_count == 1
        assert pending.last_executed_at is not None

    def test_reset_after_execution_partial_fill(self):
        """Test reset_after_execution with partial fill keeps remainder."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )
        pending.add_pending(
            qty=Decimal("200"), quote_value=Decimal("0.002"), transaction_id="trx-keep"
        )

        pending.reset_after_execution(executed_qty=Decimal("150"))

        assert pending.pending_qty == Decimal("50")
        assert pending.total_executed_qty == Decimal("150")
        # A leftover still shows on the admin card, so the order list stays.
        assert pending.transaction_count == 1
        assert pending.transaction_ids == ["trx-keep"]

    def test_reset_after_execution_multiple_times(self):
        """Test multiple execution resets accumulate totals."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        # First execution
        pending.add_pending(qty=Decimal("100"), quote_value=Decimal("0.001"))
        pending.reset_after_execution(executed_qty=Decimal("100"))
        assert pending.total_executed_qty == Decimal("100")
        assert pending.execution_count == 1

        # Second execution
        pending.add_pending(qty=Decimal("200"), quote_value=Decimal("0.002"))
        pending.reset_after_execution(executed_qty=Decimal("200"))
        assert pending.total_executed_qty == Decimal("300")
        assert pending.execution_count == 2


class TestRebalanceResult:
    """Tests for RebalanceResult model."""

    def test_create_not_executed_result(self):
        """Test creating a non-executed result."""
        result = RebalanceResult(
            executed=False,
            reason="Below minimum",
            pending_qty=Decimal("50"),
            pending_notional=Decimal("0.0005"),
        )

        assert result.executed is False
        assert result.reason == "Below minimum"
        assert result.order_result is None
        assert result.error is None

    def test_create_executed_result(self):
        """Test creating an executed result."""
        order = ExchangeOrderResult(
            exchange="binance",
            symbol="HIVEBTC",
            order_id="12345",
            side="SELL",
            status="FILLED",
            requested_qty=Decimal("100"),
            executed_qty=Decimal("100"),
            quote_qty=Decimal("0.00123"),
            avg_price=Decimal("0.0000123"),
            fee_msats=Decimal("0.0000001"),
            fee_original=Decimal("0.0000001"),
            fee_asset="BTC",
            raw_response={},
        )

        result = RebalanceResult(
            executed=True,
            reason="Trade executed successfully",
            pending_qty=Decimal("0"),
            pending_notional=Decimal("0"),
            order_result=order,
        )

        assert result.executed is True
        assert result.order_result is not None
        assert result.order_result.symbol == "HIVEBTC"

    def test_create_error_result(self):
        """Test creating an error result."""
        result = RebalanceResult(
            executed=False,
            reason="Exchange connection error",
            error="Connection timeout",
        )

        assert result.executed is False
        assert result.error == "Connection timeout"

    def test_result_has_timestamp(self):
        """Test that RebalanceResult has a timestamp."""
        result = RebalanceResult(
            executed=True,
            reason="Test",
        )
        assert result.timestamp is not None

    @pytest.mark.asyncio
    async def test_save_executed_result(self, mock_rebalance_results_collection):
        """Test saving an executed result to database."""
        order = ExchangeOrderResult(
            exchange="binance",
            symbol="HIVEBTC",
            order_id="12345",
            side="SELL",
            status="FILLED",
            requested_qty=Decimal("100"),
            executed_qty=Decimal("100"),
            quote_qty=Decimal("0.00123"),
            avg_price=Decimal("0.0000123"),
            fee_msats=Decimal("0.0000001"),
            fee_original=Decimal("0.0000001"),
            fee_asset="BTC",
            raw_response={},
        )

        result = RebalanceResult(
            executed=True,
            reason="Trade executed successfully",
            pending_qty=Decimal("0"),
            pending_notional=Decimal("0"),
            order_result=order,
        )

        await result.save()

        # Verify insert_one was called
        assert mock_rebalance_results_collection.insert_one.called

    @pytest.mark.asyncio
    async def test_save_not_executed_result_does_not_save(self, mock_rebalance_results_collection):
        """Test that non-executed results are not saved."""
        result = RebalanceResult(
            executed=False,
            reason="Below minimum",
            pending_qty=Decimal("50"),
            pending_notional=Decimal("0.0005"),
        )

        await result.save()

        # Verify insert_one was NOT called
        assert not mock_rebalance_results_collection.insert_one.called


# Mock exchange adapter for testing
class MockExchangeAdapter(BaseExchangeAdapter):
    """Mock exchange adapter for testing."""

    def __init__(self, testnet: bool = False):
        super().__init__(testnet)
        self.sell_calls = []
        self.buy_calls = []
        self.get_min_calls = []
        self.get_price_calls = []
        self._price = Decimal("0.00001")
        self._minimums = ExchangeMinimums(
            min_qty=Decimal("1"),
            min_notional=Decimal("0.0001"),
        )
        self._should_fail = False
        self._fail_with = None

    @property
    def exchange_name(self) -> str:
        return "mock_exchange"

    def market_sell(
        self,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None = None,
    ) -> ExchangeOrderResult:
        if self._should_fail:
            raise self._fail_with or ExchangeConnectionError("Mock failure")
        self.sell_calls.append((base_asset, quote_asset, quantity, client_order_id))
        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol=f"{base_asset}{quote_asset}",
            order_id=str(len(self.sell_calls)),
            side="SELL",
            status="FILLED",
            requested_qty=quantity,
            executed_qty=quantity,
            quote_qty=quantity * self._price,
            avg_price=self._price,
            fee_msats=Decimal("0"),
            fee_original=Decimal("0"),
            fee_asset=quote_asset,
            raw_response={},
        )

    def market_buy(
        self,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None = None,
    ) -> ExchangeOrderResult:
        if self._should_fail:
            raise self._fail_with or ExchangeConnectionError("Mock failure")
        self.buy_calls.append((base_asset, quote_asset, quantity, client_order_id))
        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol=f"{base_asset}{quote_asset}",
            order_id=str(len(self.buy_calls)),
            side="BUY",
            status="FILLED",
            requested_qty=quantity,
            executed_qty=quantity,
            quote_qty=quantity * self._price,
            avg_price=self._price,
            fee_msats=Decimal("0"),
            fee_original=Decimal("0"),
            fee_asset=quote_asset,
            raw_response={},
        )

    def get_min_order_requirements(self, base_asset: str, quote_asset: str) -> ExchangeMinimums:
        if self._should_fail:
            raise self._fail_with or ExchangeConnectionError("Mock failure")
        self.get_min_calls.append((base_asset, quote_asset))
        return self._minimums

    def get_current_price(self, base_asset: str, quote_asset: str) -> Decimal:
        if self._should_fail:
            raise self._fail_with or ExchangeConnectionError("Mock failure")
        self.get_price_calls.append((base_asset, quote_asset))
        return self._price

    def get_balance(self, asset: str) -> Decimal:
        return Decimal("1000")

    def set_price(self, price: Decimal):
        self._price = price

    def set_minimums(self, min_qty: Decimal, min_notional: Decimal):
        self._minimums = ExchangeMinimums(min_qty=min_qty, min_notional=min_notional)

    def set_failure(self, should_fail: bool, fail_with: Exception | None = None):
        self._should_fail = should_fail
        self._fail_with = fail_with


@pytest.fixture
def mock_exchange():
    """Create a mock exchange adapter."""
    return MockExchangeAdapter()


@pytest.fixture
def mock_rebalance_results_collection():
    """Mock the MongoDB collection for RebalanceResult."""
    mock_collection = MagicMock()

    async def async_insert_one(*args, **kwargs):
        return MagicMock(inserted_id="mock_id")

    mock_collection.insert_one = MagicMock(side_effect=lambda *a, **kw: async_insert_one(*a, **kw))

    with patch.object(RebalanceResult, "collection", return_value=mock_collection):
        yield mock_collection


@pytest.fixture
def mock_pending_collection(mock_rebalance_results_collection):
    """Mock the MongoDB collection for PendingRebalance."""
    mock_collection = MagicMock()

    # Create async methods that return coroutines when called
    async def async_find_one(*args, **kwargs):
        return None

    async def async_update_one(*args, **kwargs):
        return MagicMock()

    mock_collection.find_one = MagicMock(side_effect=lambda *a, **kw: async_find_one(*a, **kw))
    mock_collection.update_one = MagicMock(side_effect=lambda *a, **kw: async_update_one(*a, **kw))
    mock_collection.find = MagicMock()

    with patch.object(PendingRebalance, "collection", return_value=mock_collection):
        yield mock_collection


class TestExecuteRebalanceTrade:
    """Tests for execute_rebalance_trade function."""

    @pytest.mark.asyncio
    async def test_execute_sell_trade(self, mock_exchange):
        """Test executing a sell trade."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )
        pending.add_pending(
            qty=Decimal("100"), quote_value=Decimal("0.001"), transaction_id="test-trx-001"
        )

        result = await execute_rebalance_trade(
            exchange_adapter=mock_exchange,
            pending=pending,
        )

        assert result.side == "SELL"
        assert result.executed_qty == Decimal("100")
        assert len(mock_exchange.sell_calls) == 1
        # Verify the client_order_id was passed through
        assert mock_exchange.sell_calls[0] == ("HIVE", "BTC", Decimal("100"), "test-trx-001")

    @pytest.mark.asyncio
    async def test_execute_buy_trade(self, mock_exchange):
        """Test executing a buy trade."""
        pending = PendingRebalance(
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
        )
        pending.add_pending(
            qty=Decimal("200"), quote_value=Decimal("0.002"), transaction_id="test-trx-002"
        )

        result = await execute_rebalance_trade(
            exchange_adapter=mock_exchange,
            pending=pending,
        )

        assert result.side == "BUY"
        assert result.executed_qty == Decimal("200")
        assert len(mock_exchange.buy_calls) == 1
        # Verify the client_order_id was passed through
        assert mock_exchange.buy_calls[0] == ("HIVE", "BTC", Decimal("200"), "test-trx-002")


class TestAddPendingRebalance:
    """Tests for add_pending_rebalance function."""

    @pytest.mark.asyncio
    async def test_add_pending_below_threshold(
        self, mock_exchange, mock_pending_collection, magi_shadow_calls
    ):
        """Test adding pending amount below threshold."""
        mock_exchange.set_minimums(
            min_qty=Decimal("100"),
            min_notional=Decimal("0.001"),
        )
        mock_exchange.set_price(Decimal("0.00001"))

        result = await add_pending_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            qty=Decimal("50"),
            transaction_id="trx-001",
        )

        assert result.executed is False
        assert "below minimum" in result.reason.lower() or "pending" in result.reason.lower()
        # Should NOT have executed a trade
        assert len(mock_exchange.sell_calls) == 0
        assert magi_shadow_calls[0]["stage"] == "below_minimum"
        assert magi_shadow_calls[0]["qty"] == Decimal("50")
        assert magi_shadow_calls[0]["binance_order"] is None

    @pytest.mark.asyncio
    async def test_add_pending_exceeds_threshold(
        self, mock_exchange, mock_pending_collection, magi_shadow_calls
    ):
        """Test adding pending amount that exceeds threshold triggers trade."""
        mock_exchange.set_minimums(
            min_qty=Decimal("1"),
            min_notional=Decimal("0.00001"),
        )
        mock_exchange.set_price(Decimal("0.00001"))

        result = await add_pending_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            qty=Decimal("100"),
            transaction_id="trx-001",
        )

        assert result.executed is True
        assert result.order_result is not None
        assert len(mock_exchange.sell_calls) == 1
        assert magi_shadow_calls[0]["stage"] == "binance_send"
        assert magi_shadow_calls[0]["binance_order"] is result.order_result

    @pytest.mark.asyncio
    async def test_add_pending_with_exchange_error(
        self, mock_exchange, mock_pending_collection, magi_shadow_calls
    ):
        """Test handling exchange error during trade execution."""
        mock_exchange.set_minimums(
            min_qty=Decimal("100"),
            min_notional=Decimal("0.001"),
        )
        mock_exchange.set_price(Decimal("0.00001"))

        # Set up to fail on sell but not on get_minimums/get_price
        def failing_sell(*args, **kwargs):
            raise ExchangeConnectionError("Connection lost")

        mock_exchange.market_sell = failing_sell

        result = await add_pending_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            qty=Decimal("100"),
            transaction_id="trx-error-001",
        )

        assert result.executed is False
        assert result.error is not None
        assert "connection" in result.error.lower()
        assert magi_shadow_calls[0]["stage"] == "binance_rejected"
        assert "Connection lost" in magi_shadow_calls[0]["binance_error"]

    @pytest.mark.asyncio
    async def test_add_pending_with_below_minimum_error(
        self, mock_exchange, mock_pending_collection
    ):
        """Test handling below minimum error from exchange."""
        mock_exchange.set_minimums(
            min_qty=Decimal("1"),
            min_notional=Decimal("0.00001"),
        )
        mock_exchange.set_price(Decimal("0.00001"))

        # Set up to fail with below minimum
        def failing_sell(*args, **kwargs):
            raise ExchangeBelowMinimumError("Below minimum order")

        mock_exchange.market_sell = failing_sell

        result = await add_pending_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            qty=Decimal("100"),
            transaction_id="trx-below-001",
        )

        assert result.executed is False
        assert result.error is not None


class TestForceExecutePending:
    """Tests for force_execute_pending function."""

    @pytest.mark.asyncio
    async def test_force_execute_with_pending(self, mock_exchange, mock_pending_collection):
        """Test force executing pending amount."""
        # Pre-populate the mock to return a pending record
        pending_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "75",
            "pending_quote_value": "0.00075",
            "min_qty_threshold": "100",
            "min_notional_threshold": "0.001",
            "total_executed_qty": "0",
            "transaction_count": 3,
            "transaction_ids": ["trx-1", "trx-2", "trx-3"],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one_with_data(*args, **kwargs):
            return pending_data

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one_with_data(*a, **kw)
        )

        result = await force_execute_pending(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        assert result.executed is True
        assert len(mock_exchange.sell_calls) == 1

    @pytest.mark.asyncio
    async def test_force_execute_with_no_pending(self, mock_exchange, mock_pending_collection):
        """Test force execute when no pending amount."""
        result = await force_execute_pending(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        assert result.executed is False
        assert "no pending" in result.reason.lower()

    @pytest.mark.asyncio
    async def test_force_execute_with_failure(self, mock_exchange, mock_pending_collection):
        """Test force execute when trade fails."""
        pending_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "50",
            "pending_quote_value": "0.0005",
            "min_qty_threshold": "100",
            "min_notional_threshold": "0.001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one_with_data(*args, **kwargs):
            return pending_data

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one_with_data(*a, **kw)
        )

        def failing_sell(*args, **kwargs):
            raise ExchangeBelowMinimumError("Order too small")

        mock_exchange.market_sell = failing_sell

        result = await force_execute_pending(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
            direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        )

        assert result.executed is False
        assert result.error is not None


class TestGetPendingRebalances:
    """Tests for get_pending_rebalances function."""

    @pytest.mark.asyncio
    async def test_get_pending_rebalances_empty(self, mock_pending_collection):
        """Test getting pending rebalances when none exist."""

        # Create async iterator mock
        async def empty_iterator():
            return
            yield  # Make it a generator

        mock_cursor = MagicMock()
        mock_cursor.__aiter__ = lambda self: empty_iterator()
        mock_pending_collection.find = MagicMock(return_value=mock_cursor)

        result = await get_pending_rebalances()

        assert result == []

    @pytest.mark.asyncio
    async def test_get_pending_rebalances_with_records(self, mock_pending_collection):
        """Test getting pending rebalances with existing records."""
        records = [
            {
                "base_asset": "HIVE",
                "quote_asset": "BTC",
                "direction": "sell",
                "exchange": "binance",
                "pending_qty": "150",
                "pending_quote_value": "0.0015",
                "min_qty_threshold": "100",
                "min_notional_threshold": "0.001",
                "total_executed_qty": "0",
                "transaction_count": 5,
                "transaction_ids": [],
                "execution_count": 0,
                "created_at": datetime.now(tz=timezone.utc).isoformat(),
                "updated_at": datetime.now(tz=timezone.utc).isoformat(),
                "last_executed_at": None,
            },
        ]

        async def record_iterator():
            for record in records:
                yield record

        mock_cursor = MagicMock()
        mock_cursor.__aiter__ = lambda self: record_iterator()
        mock_pending_collection.find = MagicMock(return_value=mock_cursor)

        result = await get_pending_rebalances()

        assert len(result) == 1
        assert result[0].base_asset == "HIVE"
        assert result[0].pending_qty == Decimal("150")


class TestNetPosition:
    """Tests for NetPosition model."""

    def test_create_net_position_sell_dominant(self):
        """Test creating net position when sells > buys."""
        net = NetPosition(
            base_asset="HIVE",
            quote_asset="BTC",
            sell_pending_qty=Decimal("100"),
            sell_pending_notional=Decimal("0.001"),
            buy_pending_qty=Decimal("60"),
            buy_pending_notional=Decimal("0.0006"),
            net_qty=Decimal("40"),
            net_direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
            min_qty_threshold=Decimal("10"),
            min_notional_threshold=Decimal("0.0001"),
            can_execute=True,
            reason="Ready to sell 40 HIVE",
        )

        assert net.net_qty == Decimal("40")
        assert net.net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE
        assert net.abs_net_qty == Decimal("40")
        assert net.is_balanced is False
        assert net.can_execute is True

    def test_create_net_position_buy_dominant(self):
        """Test creating net position when buys > sells."""
        net = NetPosition(
            base_asset="HIVE",
            quote_asset="BTC",
            sell_pending_qty=Decimal("50"),
            buy_pending_qty=Decimal("120"),
            net_qty=Decimal("-70"),  # Negative means need to buy
            net_direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
            can_execute=True,
        )

        assert net.net_qty == Decimal("-70")
        assert net.net_direction == RebalanceDirection.BUY_BASE_WITH_QUOTE
        assert net.abs_net_qty == Decimal("70")
        assert net.is_balanced is False

    def test_create_net_position_balanced(self):
        """Test creating balanced net position."""
        net = NetPosition(
            base_asset="HIVE",
            quote_asset="BTC",
            sell_pending_qty=Decimal("100"),
            buy_pending_qty=Decimal("100"),
            net_qty=Decimal("0"),
            net_direction=None,
            can_execute=False,
            reason="Balanced: no net position to execute",
        )

        assert net.net_qty == Decimal("0")
        assert net.net_direction is None
        assert net.is_balanced is True
        assert net.can_execute is False


class TestGetNetPosition:
    """Tests for get_net_position function."""

    @pytest.fixture
    def mock_exchange(self):
        """Create a mock exchange adapter."""
        mock = MagicMock(spec=BaseExchangeAdapter)
        mock.exchange_name = "mock_exchange"
        mock.get_min_order_requirements.return_value = ExchangeMinimums(
            min_qty=Decimal("10"),
            min_notional=Decimal("0.0001"),
            step_size=Decimal("1"),
        )
        mock.get_current_price.return_value = Decimal("0.00001")
        return mock

    @pytest.mark.asyncio
    async def test_get_net_position_sell_dominant(self, mock_exchange, mock_pending_collection):
        """Test get_net_position when sells > buys."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "100",
            "pending_quote_value": "0.001",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 2,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "30",
            "pending_quote_value": "0.0003",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        call_count = 0

        async def async_find_one(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        result = await get_net_position(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.sell_pending_qty == Decimal("100")
        assert result.buy_pending_qty == Decimal("30")
        assert result.net_qty == Decimal("70")  # 100 - 30
        assert result.net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE
        assert result.can_execute is True

    @pytest.mark.asyncio
    async def test_get_net_position_buy_dominant(self, mock_exchange, mock_pending_collection):
        """Test get_net_position when buys > sells."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "20",
            "pending_quote_value": "0.0002",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "80",
            "pending_quote_value": "0.0008",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 2,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        result = await get_net_position(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.sell_pending_qty == Decimal("20")
        assert result.buy_pending_qty == Decimal("80")
        assert result.net_qty == Decimal("-60")  # 20 - 80 = -60
        assert result.net_direction == RebalanceDirection.BUY_BASE_WITH_QUOTE
        assert result.can_execute is True

    @pytest.mark.asyncio
    async def test_get_net_position_balanced(self, mock_exchange, mock_pending_collection):
        """Test get_net_position when buys == sells (balanced)."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "50",
            "pending_quote_value": "0.0005",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "50",
            "pending_quote_value": "0.0005",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        result = await get_net_position(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.sell_pending_qty == Decimal("50")
        assert result.buy_pending_qty == Decimal("50")
        assert result.net_qty == Decimal("0")
        assert result.net_direction is None
        assert result.is_balanced is True
        assert result.can_execute is False
        assert "Balanced" in result.reason

    @pytest.mark.asyncio
    async def test_get_net_position_below_minimum(self, mock_exchange, mock_pending_collection):
        """Test get_net_position when net is below minimum threshold."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "15",
            "pending_quote_value": "0.00015",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "10",
            "pending_quote_value": "0.0001",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        result = await get_net_position(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        # Net is 5 (15 - 10), but minimum is 10
        assert result.net_qty == Decimal("5")
        assert result.can_execute is False
        assert "below minimum" in result.reason


class TestExecuteNetRebalance:
    """Tests for execute_net_rebalance function."""

    @pytest.fixture(autouse=True)
    def _no_shared_lock(self, monkeypatch):
        """These tests mock the pending rows, not the pair lock collection."""

        async def claim(*args, **kwargs):
            return True, ""

        async def noop(*args, **kwargs):
            return None

        monkeypatch.setattr(
            "v4vapp_backend_v2.conversion.exchange_rebalance.claim_rebalance_pair",
            claim,
        )
        monkeypatch.setattr(
            "v4vapp_backend_v2.conversion.exchange_rebalance.mark_rebalance_in_flight",
            noop,
        )
        monkeypatch.setattr(
            "v4vapp_backend_v2.conversion.exchange_rebalance.clear_rebalance_in_flight",
            noop,
        )
        monkeypatch.setattr(
            "v4vapp_backend_v2.conversion.exchange_rebalance.release_rebalance_pair",
            noop,
        )

    @pytest.fixture
    def mock_exchange(self):
        """Create a mock exchange adapter."""
        mock = MagicMock(spec=BaseExchangeAdapter)
        mock.exchange_name = "mock_exchange"
        mock.get_min_order_requirements.return_value = ExchangeMinimums(
            min_qty=Decimal("10"),
            min_notional=Decimal("0.0001"),
            step_size=Decimal("1"),
        )
        mock.get_current_price.return_value = Decimal("0.00001")
        return mock

    @pytest.mark.asyncio
    async def test_execute_net_rebalance_sell(
        self, mock_exchange, mock_pending_collection, mock_rebalance_results_collection
    ):
        """Test execute_net_rebalance when net position is to sell."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "100",
            "pending_quote_value": "0.001",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 2,
            "transaction_ids": ["tx1", "tx2"],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "30",
            "pending_quote_value": "0.0003",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": ["tx3"],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        # Mock the market_sell to return success for net amount (70)
        mock_exchange.market_sell.return_value = ExchangeOrderResult(
            exchange="mock_exchange",
            symbol="HIVEBTC",
            order_id="net-order-1",
            side="SELL",
            requested_qty=Decimal("70"),
            executed_qty=Decimal("70"),
            avg_price=Decimal("0.00001"),
            quote_qty=Decimal("0.0007"),
            fee_msats=Decimal("0.0000007"),
            fee_original=Decimal("0.0000007"),
            fee_asset="BTC",
            status="FILLED",
            raw_response={},
        )

        result = await execute_net_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.executed is True
        assert result.order_result is not None
        assert result.order_result.executed_qty == Decimal("70")
        # Verify market_sell was called with net amount
        mock_exchange.market_sell.assert_called_once_with(
            base_asset="HIVE",
            quote_asset="BTC",
            quantity=Decimal("70"),
            client_order_id=ANY,
        )

    @pytest.mark.asyncio
    async def test_execute_net_rebalance_buy(
        self, mock_exchange, mock_pending_collection, mock_rebalance_results_collection
    ):
        """Test execute_net_rebalance when net position is to buy."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "20",
            "pending_quote_value": "0.0002",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "100",
            "pending_quote_value": "0.001",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 2,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        # Mock the market_buy to return success for net amount (80)
        mock_exchange.market_buy.return_value = ExchangeOrderResult(
            exchange="mock_exchange",
            symbol="HIVEBTC",
            order_id="net-order-2",
            side="BUY",
            requested_qty=Decimal("80"),
            executed_qty=Decimal("80"),
            avg_price=Decimal("0.00001"),
            quote_qty=Decimal("0.0008"),
            fee_msats=Decimal("0.08"),
            fee_original=Decimal("0.00000008"),
            fee_asset="HIVE",
            status="FILLED",
            raw_response={},
        )

        result = await execute_net_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.executed is True
        assert result.order_result is not None
        assert result.order_result.executed_qty == Decimal("80")
        # Verify market_buy was called with net amount
        mock_exchange.market_buy.assert_called_once_with(
            base_asset="HIVE",
            quote_asset="BTC",
            quantity=Decimal("80"),
            client_order_id=ANY,
        )

    @pytest.mark.asyncio
    async def test_execute_net_rebalance_balanced_no_trade(
        self, mock_exchange, mock_pending_collection
    ):
        """Test execute_net_rebalance when position is balanced (no trade)."""
        sell_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "sell",
            "exchange": "mock_exchange",
            "pending_qty": "50",
            "pending_quote_value": "0.0005",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }
        buy_data = {
            "base_asset": "HIVE",
            "quote_asset": "BTC",
            "direction": "buy",
            "exchange": "mock_exchange",
            "pending_qty": "50",
            "pending_quote_value": "0.0005",
            "min_qty_threshold": "10",
            "min_notional_threshold": "0.0001",
            "total_executed_qty": "0",
            "transaction_count": 1,
            "transaction_ids": [],
            "execution_count": 0,
            "created_at": datetime.now(tz=timezone.utc).isoformat(),
            "updated_at": datetime.now(tz=timezone.utc).isoformat(),
            "last_executed_at": None,
        }

        async def async_find_one(*args, **kwargs):
            filter_query = args[0] if args else kwargs.get("filter", {})
            if filter_query.get("direction") == "sell":
                return sell_data
            elif filter_query.get("direction") == "buy":
                return buy_data
            return None

        mock_pending_collection.find_one = MagicMock(
            side_effect=lambda *a, **kw: async_find_one(*a, **kw)
        )

        result = await execute_net_rebalance(
            exchange_adapter=mock_exchange,
            base_asset="HIVE",
            quote_asset="BTC",
        )

        assert result.executed is False
        assert "Balanced" in result.reason
        # No trade should be attempted
        mock_exchange.market_sell.assert_not_called()
        mock_exchange.market_buy.assert_not_called()

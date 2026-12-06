"""Hold-trades pause: pending rebalances are saved and never sent."""

import logging
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from v4vapp_backend_v2.conversion.exchange_protocol import ExchangeMinimums, ExchangeOrderResult
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    PendingRebalance,
    RebalanceDirection,
    RebalanceResult,
    add_pending_rebalance,
)
from v4vapp_backend_v2.helpers.currency_class import Currency


@pytest.fixture(autouse=True)
def _queue_hold_follows_config(monkeypatch: pytest.MonkeyPatch):
    """Keep these tests on the config flag. The live reader is covered separately."""

    async def _from_fallback(fallback=None):
        if fallback is None:
            from v4vapp_backend_v2.process.exchange_hold import config_hold_trades

            return config_hold_trades(), "config"
        return bool(fallback), "config"

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.read_exchange_hold",
        _from_fallback,
    )


@pytest.fixture(autouse=True)
def set_base_config_path(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    test_config_logging_path = Path(test_config_path, "logging/")
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        test_config_logging_path,
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)


def _set_network_flags(*, hold: bool, no_trade: bool):
    from v4vapp_backend_v2.config.setup import InternalConfig

    cfg = InternalConfig().config.exchange_config
    for network in (cfg.binance.testnet, cfg.binance.mainnet):
        network.hold_trades = hold
        network.no_trade = no_trade
    return cfg


def _install_memory_pending(monkeypatch: pytest.MonkeyPatch):
    records: dict[tuple, PendingRebalance] = {}
    saved: list[dict] = []

    async def fake_get_or_create(base_asset, quote_asset, direction, exchange="binance"):
        key = (base_asset, quote_asset, direction, exchange)
        if key not in records:
            records[key] = PendingRebalance(
                base_asset=base_asset,
                quote_asset=quote_asset,
                direction=direction,
                exchange=exchange,
            )
        return records[key]

    async def fake_save(self):
        saved.append(
            {
                "qty": self.pending_qty,
                "transaction_ids": list(self.transaction_ids),
            }
        )

    monkeypatch.setattr(PendingRebalance, "get_or_create", fake_get_or_create)
    monkeypatch.setattr(PendingRebalance, "save", fake_save)
    return records, saved


class _RefuseTradeAdapter:
    """Quotes and minimums work. Any order is a test failure."""

    exchange_name = "binance"

    def __init__(self):
        self.sell_calls = 0
        self.buy_calls = 0

    def market_sell(self, *args, **kwargs):
        self.sell_calls += 1
        raise AssertionError("must not trade")

    def market_buy(self, *args, **kwargs):
        self.buy_calls += 1
        raise AssertionError("must not trade")

    def get_min_order_requirements(self, base_asset: str, quote_asset: str) -> ExchangeMinimums:
        # Low enough that, without the hold gate, this quantity would trade.
        return ExchangeMinimums(min_qty=Decimal(1), min_notional=Decimal("0.00000001"))

    def get_current_price(self, base_asset: str, quote_asset: str) -> Decimal:
        return Decimal("0.00002")


def _filled_order(side: str, quantity: Decimal) -> ExchangeOrderResult:
    return ExchangeOrderResult(
        exchange="binance",
        symbol="HIVEBTC",
        order_id="ord-1",
        client_order_id="cid",
        side=side,
        status="FILLED",
        requested_qty=quantity,
        executed_qty=quantity,
        quote_qty=quantity * Decimal("0.00002"),
        avg_price=Decimal("0.00002"),
        fee_msats=Decimal(0),
        fee_original=Decimal(0),
        fee_asset="BTC",
        raw_response={},
        base_asset="HIVE",
        quote_asset="BTC",
    )


class _RecordingAdapter(_RefuseTradeAdapter):
    def __init__(self):
        super().__init__()
        self.sold: list[Decimal] = []
        self.client_order_ids: list[str | None] = []

    def market_sell(self, base_asset, quote_asset, quantity, client_order_id=None):
        self.sell_calls += 1
        self.sold.append(quantity)
        self.client_order_ids.append(client_order_id)
        return _filled_order("SELL", quantity)


def _tracked(short_id: str):
    return MagicMock(short_id=short_id, cust_id="cust1", group_id="g1", log_extra={})


def _capture_backend(caplog: pytest.LogCaptureFixture) -> None:
    """Re-attach pytest's handler after InternalConfig replaces root handlers."""
    root = logging.getLogger()
    if caplog.handler not in root.handlers:
        root.addHandler(caplog.handler)
    caplog.clear()
    caplog.set_level(logging.WARNING, logger="backend")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "direction",
    [
        RebalanceDirection.SELL_BASE_FOR_QUOTE,
        RebalanceDirection.BUY_BASE_WITH_QUOTE,
    ],
)
async def test_hold_keeps_pending_and_logs(direction, monkeypatch, caplog):
    from v4vapp_backend_v2.conversion.exchange_process import rebalance_queue_task

    _set_network_flags(hold=True, no_trade=False)
    _capture_backend(caplog)
    records, saved = _install_memory_pending(monkeypatch)
    adapter = _RefuseTradeAdapter()
    accounting = AsyncMock()
    results: list[RebalanceResult] = []

    async def capture_add(**kwargs):
        result = await add_pending_rebalance(**kwargs)
        results.append(result)
        return result

    monkeypatch.setattr("v4vapp_backend_v2.conversion.exchange_process.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: adapter,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.add_pending_rebalance",
        capture_add,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.exchange_accounting",
        accounting,
    )

    await rebalance_queue_task(
        direction=direction,
        currency=Currency.HIVE,
        hive_qty=Decimal(100),
        tracked_op=_tracked("tx1"),
    )
    await rebalance_queue_task(
        direction=direction,
        currency=Currency.HIVE,
        hive_qty=Decimal(100),
        tracked_op=_tracked("tx2"),
    )

    assert adapter.sell_calls == 0
    assert adapter.buy_calls == 0
    accounting.assert_not_called()
    assert len(results) == 2
    for result in results:
        assert result.executed is False
        assert result.reason.startswith("HELD")

    assert saved[0]["qty"] == Decimal(100)
    assert saved[0]["transaction_ids"] == ["tx1"]
    pending = next(iter(records.values()))
    assert pending.pending_qty == Decimal(200)
    assert pending.transaction_ids == ["tx1", "tx2"]

    held = [record for record in caplog.records if getattr(record, "held", False) is True]
    assert len(held) == 2
    first = held[0]
    assert first.levelno == logging.WARNING
    assert first.cust_id == "cust1"
    assert first.group_id == "g1"
    assert first.qty == "100"
    assert first.base_asset == "HIVE"
    assert first.direction == direction.value
    assert first.short_id == "tx1"
    assert first.attempt_time_il.endswith("+02:00") or first.attempt_time_il.endswith("+03:00")
    assert held[1].short_id == "tx2"
    assert held[1].qty == "100"


@pytest.mark.asyncio
async def test_hold_false_still_reaches_market_sell(monkeypatch, caplog):
    from v4vapp_backend_v2.conversion.exchange_process import rebalance_queue_task

    _set_network_flags(hold=False, no_trade=False)
    _capture_backend(caplog)
    _install_memory_pending(monkeypatch)
    adapter = _RecordingAdapter()
    accounting = AsyncMock()
    seen_hold: list[bool] = []

    async def capture_add(**kwargs):
        seen_hold.append(kwargs["hold"])
        return await add_pending_rebalance(**kwargs)

    async def noop_save(self):
        return None

    async def noop_magi(**kwargs):
        return None

    monkeypatch.setattr("v4vapp_backend_v2.conversion.exchange_process.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: adapter,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.add_pending_rebalance",
        capture_add,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.exchange_accounting",
        accounting,
    )
    monkeypatch.setattr(RebalanceResult, "save", noop_save)
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_rebalance.log_magi_rebalance_shadow",
        noop_magi,
    )
    _patch_rebalance_locks(monkeypatch)

    await rebalance_queue_task(
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        currency=Currency.HIVE,
        hive_qty=Decimal(100),
        tracked_op=_tracked("tx-live"),
    )

    assert seen_hold == [False]
    assert adapter.sell_calls == 1
    assert adapter.client_order_ids == ["tx-live"]
    assert adapter.sold == [Decimal(100)]
    assert adapter.buy_calls == 0
    accounting.assert_awaited_once()
    assert not [record for record in caplog.records if getattr(record, "held", False)]


@pytest.mark.asyncio
async def test_magi_default_ignores_binance_hold(monkeypatch):
    from v4vapp_backend_v2.config.setup import InternalConfig
    from v4vapp_backend_v2.conversion.exchange_process import rebalance_queue_task

    cfg = InternalConfig().config.exchange_config
    cfg.binance.mainnet.hold_trades = True
    cfg.binance.testnet.hold_trades = True
    cfg.magi.mainnet.hold_trades = False
    cfg.magi.testnet.hold_trades = False
    cfg.magi.mainnet.no_trade = False
    cfg.magi.testnet.no_trade = False
    cfg.default_exchange = "magi_vsc"
    # get_provider looks up the provider by attribute. The legacy id lives on `magi`.
    object.__setattr__(cfg, "magi_vsc", cfg.magi)

    captured: dict = {}

    async def fake_pending(**kwargs):
        captured.update(kwargs)
        return RebalanceResult(executed=False, reason="below min")

    monkeypatch.setattr("v4vapp_backend_v2.conversion.exchange_process.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.add_pending_rebalance",
        fake_pending,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: object(),
    )

    await rebalance_queue_task(
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        currency=Currency.HIVE,
        hive_qty=Decimal(10),
        tracked_op=_tracked("tx-magi"),
    )

    assert captured["hold"] is False
    assert captured["net"] is False


@pytest.mark.asyncio
async def test_no_trade_returns_without_pending(monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_process import rebalance_queue_task

    cfg = _set_network_flags(hold=False, no_trade=True)
    assert cfg.binance.active_network.no_trade is True
    called = False

    async def fake_pending(**kwargs):
        nonlocal called
        called = True
        return RebalanceResult(executed=False, reason="should not run")

    monkeypatch.setattr("v4vapp_backend_v2.conversion.exchange_process.asyncio.sleep", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.add_pending_rebalance",
        fake_pending,
    )

    await rebalance_queue_task(
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        currency=Currency.HIVE,
        hive_qty=Decimal(100),
        tracked_op=_tracked("tx-no-trade"),
    )

    assert called is False


def _patch_rebalance_locks(monkeypatch: pytest.MonkeyPatch) -> None:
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


def test_hold_trades_defaults_false():
    from v4vapp_backend_v2.config.setup import ExchangeNetworkConfig

    assert ExchangeNetworkConfig().hold_trades is False

"""Live exchange-hold flag and the admin release that tries the HIVE/BTC and DASH/BTC nets."""

from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from v4vapp_backend_v2.conversion.exchange_process import (
    exchange_hold_status,
    set_exchange_hold,
)
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    NetPosition,
    RebalanceDirection,
    RebalanceResult,
)
from v4vapp_backend_v2.process.exchange_hold import (
    hold_redis_key,
    read_exchange_hold,
    seed_exchange_hold_from_config,
)


class _FakeRedis:
    def __init__(self):
        self.store: dict[str, str] = {}

    async def get(self, name):
        return self.store.get(name)

    async def set(self, name, value):
        self.store[name] = value
        return True


@pytest.fixture
def fake_redis(monkeypatch):
    from v4vapp_backend_v2.config.setup import InternalConfig

    InternalConfig()
    fake = _FakeRedis()
    monkeypatch.setattr(InternalConfig, "redis_async", fake)
    return fake


def _set_hold(*, hold: bool, no_trade: bool = False):
    from v4vapp_backend_v2.config.setup import InternalConfig

    cfg = InternalConfig().config.exchange_config
    for network in (cfg.binance.testnet, cfg.binance.mainnet):
        network.hold_trades = hold
        network.no_trade = no_trade


def _position(*, qty: str, can_execute: bool, reason: str):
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


def _flat_position(base: str) -> NetPosition:
    return NetPosition(
        base_asset=base,
        quote_asset="BTC",
        exchange="binance_convert",
        sell_pending_qty=Decimal(0),
        buy_pending_qty=Decimal(0),
        net_qty=Decimal(0),
        net_direction=None,
        min_qty_threshold=Decimal("0.5"),
        min_notional_threshold=Decimal("0.0001"),
        can_execute=False,
        reason=f"{base}/BTC net is below the exchange minimum.",
    )


def _patch_drain(monkeypatch, position, dash_position=None):
    calls: list[dict] = []
    other = dash_position if dash_position is not None else _flat_position("DASH")

    async def fake_position(**kwargs):
        base = str(kwargs.get("base_asset") or "HIVE").upper()
        if base == "DASH":
            return other
        return position

    async def fake_execute(**kwargs):
        calls.append(kwargs)
        return RebalanceResult(executed=True, reason="sent", pending_qty=Decimal(0))

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: MagicMock(exchange_name="binance_convert"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_net_position",
        fake_position,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_manual_net_trade",
        fake_execute,
    )
    return calls


def test_exchange_hold_switch_sits_under_processing():
    template = Path("src/v4vapp_backend_v2/admin/templates/base.html.jinja").read_text()
    pause_at = template.index('id="processing-pause-wrap"')
    hold_at = template.index('id="exchange-hold-wrap"')
    gateway_at = template.index('id="gateway-closed-wrap"')
    assert pause_at < hold_at < gateway_at
    assert 'id="exchange-hold-toggle"' in template
    assert "Release the exchange hold?" in template
    assert "Release and net" in template
    assert "/admin/api/exchange-hold" in template
    assert "/admin/api/exchange-hold?preview=1" in template
    assert "The switch does not change the config file." in template
    assert "does not send an order by itself." in template
    assert "sends the HIVE/BTC and DASH/BTC nets" in template
    assert "Customer HIVE/BTC and DASH/BTC orders trade the net." in template
    assert "DASH is not sent by this switch." not in template
    assert "sendExchangeHold(false)" in template
    assert "sendExchangeHold(true)" in template
    assert "refreshExchangeHold();" in template
    assert "setInterval(refreshExchangeHold, 5000);" in template
    # Opening the switch (trading on) restores the held state until confirm.
    change_at = template.index("exchangeHoldToggle.addEventListener('change'")
    restore_at = template.index("exchangeHoldToggle.checked = false;", change_at)
    confirm_at = template.index("sendExchangeHold(false)")
    assert change_at < restore_at < confirm_at


@pytest.mark.asyncio
async def test_missing_redis_key_uses_config(fake_redis):
    _set_hold(hold=True)
    hold, source = await read_exchange_hold()
    assert hold is True
    assert source == "config"

    _set_hold(hold=False)
    hold, source = await read_exchange_hold()
    assert hold is False
    assert source == "config"


@pytest.mark.asyncio
async def test_redis_value_wins_over_config(fake_redis):
    _set_hold(hold=False)
    fake_redis.store[hold_redis_key()] = "1"
    hold, source = await read_exchange_hold()
    assert hold is True
    assert source == "redis"

    fake_redis.store[hold_redis_key()] = "0"
    _set_hold(hold=True)
    hold, source = await read_exchange_hold()
    assert hold is False
    assert source == "redis"


@pytest.mark.asyncio
async def test_redis_read_failure_uses_config(fake_redis, monkeypatch):
    from v4vapp_backend_v2.config.setup import InternalConfig

    class _Down:
        async def get(self, name):
            raise ConnectionError("down")

    monkeypatch.setattr(InternalConfig, "redis_async", _Down())
    _set_hold(hold=True)
    hold, source = await read_exchange_hold()
    assert hold is True
    assert source == "config"


@pytest.mark.asyncio
async def test_startup_copies_config_and_does_not_trade(fake_redis, monkeypatch):
    calls = _patch_drain(monkeypatch, _position(qty="60", can_execute=True, reason="ready"))
    _set_hold(hold=True)
    await seed_exchange_hold_from_config()
    assert fake_redis.store[hold_redis_key()] == "1"
    assert calls == []


@pytest.mark.asyncio
async def test_startup_seed_survives_a_redis_failure(fake_redis, monkeypatch):
    from v4vapp_backend_v2.config.setup import InternalConfig

    class _Down:
        async def set(self, name, value):
            raise ConnectionError("down")

    monkeypatch.setattr(InternalConfig, "redis_async", _Down())
    _set_hold(hold=True)
    await seed_exchange_hold_from_config()


@pytest.mark.asyncio
async def test_status_without_preview_does_not_read_the_net(fake_redis, monkeypatch):
    async def boom(**kwargs):
        raise AssertionError("must not read the net")

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_net_position",
        boom,
    )
    _set_hold(hold=True)
    fake_redis.store[hold_redis_key()] = "1"
    status = await exchange_hold_status()
    assert status["hold"] is True
    assert status["source"] == "redis"
    assert status["config_hold"] is True
    assert status["net"] is None
    assert status["nets"] is None


@pytest.mark.asyncio
async def test_turning_hold_on_does_not_trade(fake_redis, monkeypatch):
    calls = _patch_drain(monkeypatch, _position(qty="60", can_execute=True, reason="ready"))
    _set_hold(hold=False)
    fake_redis.store[hold_redis_key()] = "0"
    status = await set_exchange_hold(True)
    assert status["hold"] is True
    assert status["traded"] is False
    assert fake_redis.store[hold_redis_key()] == "1"
    assert calls == []


@pytest.mark.asyncio
async def test_release_sends_the_hive_net_once_and_clears_the_flag_first(fake_redis, monkeypatch):
    position = _position(qty="60", can_execute=True, reason="ready")
    calls = _patch_drain(monkeypatch, position)

    async def fake_execute(**kwargs):
        assert fake_redis.store[hold_redis_key()] == "0"
        calls.append(kwargs)
        return RebalanceResult(executed=True, reason="sent", pending_qty=Decimal(0))

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.execute_manual_net_trade",
        fake_execute,
    )
    _set_hold(hold=True)
    fake_redis.store[hold_redis_key()] = "1"

    first = await set_exchange_hold(False)
    second = await set_exchange_hold(False)

    assert first["hold"] is False
    assert first["traded"] is True
    assert second["traded"] is False
    assert "already open" in second["trade_reason"]
    assert len(calls) == 1
    assert calls[0]["base_asset"] == "HIVE"
    assert calls[0]["quote_asset"] == "BTC"
    assert calls[0]["exchange"] == "binance_convert"
    assert calls[0]["confirm_qty"] == Decimal(60)


@pytest.mark.asyncio
async def test_release_sends_a_ready_dash_net_as_well(fake_redis, monkeypatch):
    dash = _position(qty="1.5", can_execute=True, reason="ready")
    dash.base_asset = "DASH"
    dash.net_qty = Decimal("1.5")
    dash.sell_pending_qty = Decimal("1.5")
    dash.min_qty_threshold = Decimal("0.5")
    calls = _patch_drain(
        monkeypatch,
        _position(qty="60", can_execute=True, reason="ready"),
        dash_position=dash,
    )
    _set_hold(hold=True)
    fake_redis.store[hold_redis_key()] = "1"
    status = await set_exchange_hold(False)
    assert status["traded"] is True
    assert [call["base_asset"] for call in calls] == ["HIVE", "DASH"]
    assert calls[1]["confirm_qty"] == Decimal("1.5")
    assert calls[1]["quote_asset"] == "BTC"


@pytest.mark.asyncio
async def test_release_sends_dash_when_hive_is_below_minimum(fake_redis, monkeypatch):
    dash = _position(qty="1.5", can_execute=True, reason="ready")
    dash.base_asset = "DASH"
    dash.net_qty = Decimal("1.5")
    dash.sell_pending_qty = Decimal("1.5")
    calls = _patch_drain(
        monkeypatch,
        _position(qty="20", can_execute=False, reason="Net qty 20 below minimum 50"),
        dash_position=dash,
    )
    _set_hold(hold=True)
    fake_redis.store[hold_redis_key()] = "1"
    status = await set_exchange_hold(False)
    assert status["traded"] is True
    assert len(calls) == 1
    assert calls[0]["base_asset"] == "DASH"
    assert "below minimum" in status["trade_reason"]
    assert "No order was sent" not in status["trade_reason"]


@pytest.mark.asyncio
async def test_release_below_minimum_stays_open_and_does_not_send(fake_redis, monkeypatch):
    calls = _patch_drain(
        monkeypatch,
        _position(qty="20", can_execute=False, reason="Net qty 20 below minimum 50"),
    )
    _set_hold(hold=True)
    fake_redis.store[hold_redis_key()] = "1"
    status = await set_exchange_hold(False)
    assert status["hold"] is False
    assert status["traded"] is False
    assert "below minimum" in status["trade_reason"]
    assert "No order was sent" in status["trade_reason"]
    assert fake_redis.store[hold_redis_key()] == "0"
    assert calls == []


@pytest.mark.asyncio
async def test_release_with_no_trade_does_not_send(fake_redis, monkeypatch):
    calls = _patch_drain(monkeypatch, _position(qty="60", can_execute=True, reason="ready"))
    _set_hold(hold=True, no_trade=True)
    fake_redis.store[hold_redis_key()] = "1"
    status = await set_exchange_hold(False)
    assert status["hold"] is False
    assert status["no_trade"] is True
    assert status["traded"] is False
    assert "no_trade" in status["trade_reason"]
    assert calls == []


@pytest.mark.asyncio
async def test_queue_reads_the_live_flag_after_the_wait(fake_redis, monkeypatch):
    from v4vapp_backend_v2.conversion.exchange_process import rebalance_queue_task
    from v4vapp_backend_v2.conversion.exchange_rebalance import RebalanceDirection
    from v4vapp_backend_v2.helpers.currency_class import Currency

    captured: dict = {}

    async def fake_pending(**kwargs):
        captured.update(kwargs)
        return RebalanceResult(executed=False, reason="held")

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.asyncio.sleep",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.add_pending_rebalance",
        fake_pending,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.exchange_process.get_exchange_adapter",
        lambda: object(),
    )
    _set_hold(hold=False)
    fake_redis.store[hold_redis_key()] = "1"
    tracked = MagicMock(short_id="tx1", cust_id="cust", group_id="g1", log_extra={})
    await rebalance_queue_task(
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        currency=Currency.HIVE,
        hive_qty=Decimal(10),
        tracked_op=tracked,
    )
    assert captured["hold"] is True
    assert captured["net"] is True

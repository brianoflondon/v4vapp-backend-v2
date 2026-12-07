"""Testnet Binance uses the Convert adapter and executes on the spot book."""

from decimal import Decimal

import pytest

from v4vapp_backend_v2.conversion.binance_adapter import BinanceAdapter
from v4vapp_backend_v2.conversion.binance_swap_adapter import BinanceSwapAdapter
from v4vapp_backend_v2.conversion.exchange_protocol import (
    ExchangeConnectionError,
    ExchangeMinimums,
    ExchangeOrderResult,
    get_exchange_adapter,
)


def _fill(exchange: str, side: str, qty: Decimal, client_order_id: str) -> ExchangeOrderResult:
    return ExchangeOrderResult(
        exchange=exchange,
        symbol="HIVEBTC",
        order_id="spot-1",
        client_order_id=client_order_id,
        side=side,
        status="FILLED",
        requested_qty=qty,
        executed_qty=qty,
        quote_qty=Decimal("0.001"),
        avg_price=Decimal("0.00001"),
        fee_msats=Decimal(0),
        fee_original=Decimal(0),
        fee_asset="",
        raw_response={},
        base_asset="HIVE",
        quote_asset="BTC",
    )


def test_factory_uses_the_convert_adapter_on_testnet_and_mainnet():
    from v4vapp_backend_v2.config.setup import ExchangeMode, InternalConfig

    InternalConfig()
    binance = InternalConfig().config.exchange_config.binance
    original = binance.exchange_mode
    try:
        binance.exchange_mode = ExchangeMode.testnet
        testnet = get_exchange_adapter("binance")
        assert isinstance(testnet, BinanceSwapAdapter)
        assert testnet.testnet is True
        assert testnet.exchange_name == "binance_convert"

        binance.exchange_mode = ExchangeMode.mainnet
        mainnet = get_exchange_adapter("binance")
        assert isinstance(mainnet, BinanceSwapAdapter)
        assert mainnet.testnet is False
        assert mainnet.exchange_name == "binance_convert"
    finally:
        binance.exchange_mode = original


def test_testnet_sell_and_buy_use_the_spot_book(monkeypatch):
    seen: list[dict] = []

    def fake_sell(self, base, quote, qty, client_order_id=None):
        seen.append({"side": "SELL", "testnet": self.testnet, "qty": qty, "id": client_order_id})
        return _fill(self.exchange_name, "SELL", qty, client_order_id or "")

    def fake_buy(self, base, quote, qty, client_order_id=None):
        seen.append({"side": "BUY", "testnet": self.testnet, "qty": qty, "id": client_order_id})
        return _fill(self.exchange_name, "BUY", qty, client_order_id or "")

    def boom(*args, **kwargs):
        raise AssertionError("Convert must not be called on testnet")

    monkeypatch.setattr(BinanceAdapter, "market_sell", fake_sell)
    monkeypatch.setattr(BinanceAdapter, "market_buy", fake_buy)
    adapter = BinanceSwapAdapter(testnet=True)
    monkeypatch.setattr(adapter, "send_quote_request", boom)

    sold = adapter.market_sell("HIVE", "BTC", Decimal(60), client_order_id="netabc")
    bought = adapter.market_buy("HIVE", "BTC", Decimal(40), client_order_id="netdef")

    assert sold.exchange == "binance_convert"
    assert sold.side == "SELL"
    assert sold.executed_qty == Decimal(60)
    assert bought.exchange == "binance_convert"
    assert bought.side == "BUY"
    assert [call["testnet"] for call in seen] == [True, True]
    assert [call["id"] for call in seen] == ["netabc", "netdef"]


def test_testnet_quote_request_is_refused():
    adapter = BinanceSwapAdapter(testnet=True)
    with pytest.raises(ExchangeConnectionError, match="spot book"):
        adapter.send_quote_request("HIVE", "BTC", from_amount=Decimal(10))


def test_testnet_minimums_keep_the_production_hive_floor(monkeypatch):
    def fake_min(self, base_asset, quote_asset):
        qty = Decimal(80) if base_asset == "DASH" else Decimal(1)
        return ExchangeMinimums(
            min_qty=qty,
            min_notional=Decimal("0.0001"),
            step_size=Decimal(1),
        )

    monkeypatch.setattr(BinanceAdapter, "get_min_order_requirements", fake_min)
    adapter = BinanceSwapAdapter(testnet=True)

    hive = adapter.get_min_order_requirements("HIVE", "BTC")
    assert hive.min_qty == Decimal(50)
    assert hive.min_notional == Decimal("0.0001")

    other = adapter.get_min_order_requirements("ABC", "BTC")
    assert other.min_qty == Decimal(1)

    dash = adapter.get_min_order_requirements("DASH", "BTC")
    assert dash.min_qty == Decimal(80)


def test_testnet_price_and_balance_read_the_spot_book(monkeypatch):
    seen: dict = {}

    def fake_mid(symbol, testnet=False):
        seen["price_testnet"] = testnet
        seen["symbol"] = symbol
        return Decimal("0.00001")

    def fake_balances(symbols, testnet=False):
        seen["balance_testnet"] = testnet
        return {symbol: Decimal(2) for symbol in symbols}

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_mid_price", fake_mid
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_balances", fake_balances
    )
    adapter = BinanceSwapAdapter(testnet=True)
    assert adapter.get_current_price("HIVE", "BTC") == Decimal("0.00001")
    assert adapter.get_balance("HIVE") == Decimal(2)
    assert seen == {
        "price_testnet": True,
        "symbol": "HIVEBTC",
        "balance_testnet": True,
    }


def test_mainnet_sell_stays_on_convert(monkeypatch):
    called: dict = {}

    def fake_swap(self, **kwargs):
        called.update(kwargs)
        return _fill("binance_convert", "SELL", kwargs["from_amount"], kwargs["client_order_id"])

    monkeypatch.setattr(BinanceSwapAdapter, "_execute_swap", fake_swap)
    adapter = BinanceSwapAdapter(testnet=False)
    result = adapter.market_sell("HIVE", "BTC", Decimal(10), client_order_id="live")
    assert called["from_asset"] == "HIVE"
    assert called["side"] == "SELL"
    assert result.exchange == "binance_convert"
    assert adapter.testnet is False


def test_spot_testnet_sell_reaches_the_order(monkeypatch):
    seen: dict = {}

    def fake_sell(**kwargs):
        seen.update(kwargs)
        return _fill("ignored", "SELL", kwargs["quantity"], kwargs.get("client_order_id") or "")

    monkeypatch.setattr("v4vapp_backend_v2.conversion.binance_adapter.market_sell", fake_sell)
    monkeypatch.setattr(
        BinanceAdapter,
        "_convert_result",
        lambda self, result, side, requested_qty, base_asset, quote_asset="BTC": result,
    )
    adapter = BinanceAdapter(testnet=True)
    result = adapter.market_sell("HIVE", "BTC", Decimal(100), client_order_id="tx1")
    assert seen["testnet"] is True
    assert seen["symbol"] == "HIVEBTC"
    assert seen["quantity"] == Decimal(100)
    assert result.side == "SELL"

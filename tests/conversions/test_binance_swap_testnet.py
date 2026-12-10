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
from v4vapp_backend_v2.helpers.binance_extras import (
    BinanceErrorBadConnection,
    MarketOrderResult,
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
    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: True)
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
    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: True)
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
    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: True)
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


def _spot_fill(symbol, side, executed, quote, order_id) -> MarketOrderResult:
    avg = quote / executed if executed else Decimal(0)
    return MarketOrderResult(
        symbol=symbol,
        order_id=order_id,
        client_order_id="",
        transact_time=0,
        orig_qty=executed,
        executed_qty=executed,
        status="FILLED",
        type="MARKET",
        side=side,
        cummulative_quote_qty=quote,
        avg_price=avg,
        fills=[],
        raw_response={"orderId": order_id},
    )


def _cross_adapter(monkeypatch):
    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: False)
    monkeypatch.setattr(
        BinanceSwapAdapter, "_quote_asset_step", lambda self, symbol: Decimal("0.01")
    )
    monkeypatch.setattr(
        BinanceAdapter,
        "_build_trade_quote",
        lambda self, base_asset, quote_asset, avg_price, raw_response: None,
    )
    return BinanceSwapAdapter(testnet=True)


def test_missing_hivebtc_sells_through_usdt(monkeypatch):
    seen: list[dict] = []

    def fake_sell(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append(
            {
                "side": "SELL",
                "symbol": symbol,
                "quantity": quantity,
                "quote": quote_quantity,
                "id": client_order_id,
                "testnet": testnet,
            }
        )
        return _spot_fill(symbol, "SELL", Decimal(770), Decimal("77.129"), 11)

    def fake_buy(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append(
            {
                "side": "BUY",
                "symbol": symbol,
                "quantity": quantity,
                "quote": quote_quantity,
                "id": client_order_id,
                "testnet": testnet,
            }
        )
        return _spot_fill(symbol, "BUY", Decimal("0.00077"), quote_quantity, 22)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_sell", fake_sell
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_buy", fake_buy
    )
    adapter = _cross_adapter(monkeypatch)
    sold = adapter.market_sell("HIVE", "BTC", Decimal("770.664"), client_order_id="netabc")

    assert seen[0]["symbol"] == "HIVEUSDT"
    assert seen[0]["quantity"] == Decimal(770)
    assert seen[0]["id"] == "netabch"
    assert seen[1]["symbol"] == "BTCUSDT"
    assert seen[1]["quote"] == Decimal("77.12")
    assert seen[1]["id"] == "netabcb"
    assert sold.exchange == "binance_convert"
    assert sold.symbol == "HIVEBTC"
    assert sold.executed_qty == Decimal(770)
    assert sold.quote_qty == Decimal("0.00077")
    assert sold.fee_msats == Decimal(0)


def test_missing_hivebtc_buys_through_usdt(monkeypatch):
    seen: list[dict] = []

    def fake_price(symbol, testnet=False):
        return {"ask_price": "0.10", "bid_price": "0.09", "current_price": "0.10"}

    def fake_sell(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append({"symbol": symbol, "quote": quote_quantity, "side": "SELL"})
        return _spot_fill(symbol, "SELL", Decimal("0.00005"), quote_quantity, 31)

    def fake_buy(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append({"symbol": symbol, "quantity": quantity, "side": "BUY"})
        return _spot_fill(symbol, "BUY", quantity, Decimal(4), 32)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.book_ticker", fake_price
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_sell", fake_sell
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_buy", fake_buy
    )
    adapter = _cross_adapter(monkeypatch)
    bought = adapter.market_buy("HIVE", "BTC", Decimal(40), client_order_id="netdef")

    assert seen[0]["symbol"] == "BTCUSDT"
    assert seen[0]["quote"] == Decimal("4.04")
    assert seen[1]["symbol"] == "HIVEUSDT"
    assert seen[1]["quantity"] == Decimal(40)
    assert bought.executed_qty == Decimal(40)
    assert bought.quote_qty == Decimal("0.00005")
    assert bought.symbol == "HIVEBTC"


def test_second_usdt_leg_names_the_filled_order(monkeypatch):
    def fake_sell(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        return _spot_fill(symbol, "SELL", Decimal(770), Decimal(77), 11)

    def fake_buy(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        raise BinanceErrorBadConnection("BTC book rejected the order")

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_sell", fake_sell
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_buy", fake_buy
    )
    adapter = _cross_adapter(monkeypatch)
    with pytest.raises(ExchangeConnectionError, match="order 11"):
        adapter.market_sell("HIVE", "BTC", Decimal(770))


def test_mainnet_empty_hivebtc_book_uses_the_usdt_cross(monkeypatch):
    def fake_book(symbol, testnet=False):
        assert testnet is False
        assert symbol == "HIVEBTC"
        return {"bid_price": "0", "ask_price": "0", "current_price": "0.00000111"}

    def fake_mid(symbol, testnet=False):
        assert testnet is False
        return {"HIVEUSDT": Decimal("0.0284"), "BTCUSDT": Decimal("47598.8")}[symbol]

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.book_ticker", fake_book
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_mid_price", fake_mid
    )
    adapter = BinanceSwapAdapter(testnet=False)
    assert adapter.get_current_price("HIVE", "BTC") == Decimal("0.0284") / Decimal("47598.8")


def test_mainnet_live_book_keeps_the_direct_mid(monkeypatch):
    def fake_book(symbol, testnet=False):
        assert symbol == "HIVEBTC"
        return {"bid_price": "0.00000050", "ask_price": "0.00000060", "current_price": "0.00000111"}

    def fake_mid(symbol, testnet=False):
        raise AssertionError(symbol)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.book_ticker", fake_book
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_mid_price", fake_mid
    )
    adapter = BinanceSwapAdapter(testnet=False)
    assert adapter.get_current_price("HIVE", "BTC") == Decimal("0.00000055")


def test_usdt_cross_price_and_hive_floor(monkeypatch):
    def fake_mid(symbol, testnet=False):
        return {"HIVEUSDT": Decimal("0.10"), "BTCUSDT": Decimal(100000)}[symbol]

    def fake_min(self, base_asset, quote_asset):
        return ExchangeMinimums(
            min_qty=Decimal(1),
            min_notional=Decimal(5),
            step_size=Decimal(1),
        )

    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: False)
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_mid_price", fake_mid
    )
    monkeypatch.setattr(BinanceAdapter, "get_min_order_requirements", fake_min)
    adapter = BinanceSwapAdapter(testnet=True)

    assert adapter.get_current_price("HIVE", "BTC") == Decimal("0.10") / Decimal(100000)
    hive = adapter.get_min_order_requirements("HIVE", "BTC")
    assert hive.min_qty == Decimal(50)
    assert hive.min_notional == Decimal(5) / Decimal(100000)


def test_missing_dashbtc_sells_through_usdt(monkeypatch):
    seen: list[dict] = []

    def fake_sell(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append(
            {
                "side": "SELL",
                "symbol": symbol,
                "quantity": quantity,
                "id": client_order_id,
                "testnet": testnet,
            }
        )
        return _spot_fill(symbol, "SELL", quantity, Decimal("35.70"), 41)

    def fake_buy(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append(
            {
                "side": "BUY",
                "symbol": symbol,
                "quote": quote_quantity,
                "id": client_order_id,
            }
        )
        return _spot_fill(symbol, "BUY", Decimal("0.0007"), quote_quantity, 42)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_sell", fake_sell
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_buy", fake_buy
    )
    adapter = _cross_adapter(monkeypatch)
    sold = adapter.market_sell("DASH", "BTC", Decimal("1.2349"), client_order_id="netdash")

    assert seen[0]["symbol"] == "DASHUSDT"
    assert seen[0]["quantity"] == Decimal("1.234")
    assert seen[0]["id"] == "netdashh"
    assert seen[0]["testnet"] is True
    assert seen[1]["symbol"] == "BTCUSDT"
    assert seen[1]["quote"] == Decimal("35.70")
    assert seen[1]["id"] == "netdashb"
    assert sold.exchange == "binance_convert"
    assert sold.symbol == "DASHBTC"
    assert sold.base_asset == "DASH"
    assert sold.executed_qty == Decimal("1.234")
    assert sold.quote_qty == Decimal("0.0007")


def test_missing_dashbtc_buys_through_usdt(monkeypatch):
    seen: list[dict] = []

    def fake_price(symbol, testnet=False):
        return {"ask_price": "28", "bid_price": "27", "current_price": "28"}

    def fake_sell(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append({"symbol": symbol, "quote": quote_quantity, "side": "SELL"})
        return _spot_fill(symbol, "SELL", Decimal("0.0007"), quote_quantity, 51)

    def fake_buy(symbol, quantity, testnet=False, client_order_id=None, quote_quantity=None):
        seen.append({"symbol": symbol, "quantity": quantity, "side": "BUY"})
        return _spot_fill(symbol, "BUY", quantity, Decimal("34.90"), 52)

    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.book_ticker", fake_price
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_sell", fake_sell
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.spot_market_buy", fake_buy
    )
    adapter = _cross_adapter(monkeypatch)
    bought = adapter.market_buy("DASH", "BTC", Decimal("1.2349"), client_order_id="netbuy")

    assert seen[0]["symbol"] == "BTCUSDT"
    assert seen[0]["quote"] == Decimal("34.90")
    assert seen[1]["symbol"] == "DASHUSDT"
    assert seen[1]["quantity"] == Decimal("1.234")
    assert bought.symbol == "DASHBTC"
    assert bought.base_asset == "DASH"
    assert bought.executed_qty == Decimal("1.234")


def _dash_cross_minimums(monkeypatch, dash_usdt: str):
    def fake_mid(symbol, testnet=False):
        return {"DASHUSDT": Decimal(dash_usdt), "BTCUSDT": Decimal(50000)}[symbol]

    def fake_min(self, base_asset, quote_asset):
        return ExchangeMinimums(
            min_qty=Decimal("0.001"),
            min_notional=Decimal(5),
            step_size=Decimal("0.001"),
        )

    monkeypatch.setattr(BinanceSwapAdapter, "_spot_symbol_listed", lambda self, symbol: False)
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.binance_swap_adapter.get_mid_price", fake_mid
    )
    monkeypatch.setattr(BinanceAdapter, "get_min_order_requirements", fake_min)
    return BinanceSwapAdapter(testnet=True)


def test_usdt_cross_dash_floor_wins_over_a_smaller_notional(monkeypatch):
    adapter = _dash_cross_minimums(monkeypatch, "40")
    dash = adapter.get_min_order_requirements("DASH", "BTC")
    assert dash.min_qty == Decimal("0.5")
    assert dash.step_size == Decimal("0.001")
    assert dash.min_notional == Decimal(5) / Decimal(50000)


def test_usdt_cross_dash_notional_can_beat_the_floor(monkeypatch):
    adapter = _dash_cross_minimums(monkeypatch, "4")
    dash = adapter.get_min_order_requirements("DASH", "BTC")
    assert dash.min_qty == Decimal("1.25")
    assert dash.step_size == Decimal("0.001")

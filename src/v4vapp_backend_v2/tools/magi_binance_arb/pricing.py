"""Binance book prices for one HIVE inventory cross.

The Binance leg is funded with USDT. It is not a second BTC trade. One taker
fee is charged on the HIVE order. The BTC mid is the mark, so a fill that
clears the edge check marks a gain while the book is unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_DOWN, ROUND_UP, Decimal

from v4vapp_backend_v2.conversion.magi_quote import SATS_PER_BTC

_USDT_QUANTUM = Decimal("0.00000001")


class ArbError(Exception):
    """Quote or book data was unusable."""


@dataclass(frozen=True)
class BinanceBook:
    hive_bid: Decimal
    hive_ask: Decimal
    btc_bid: Decimal
    btc_ask: Decimal

    def __post_init__(self) -> None:
        prices = (self.hive_bid, self.hive_ask, self.btc_bid, self.btc_ask)
        if any(price <= 0 for price in prices):
            raise ArbError("Binance book prices must be positive.")
        if self.hive_ask < self.hive_bid or self.btc_ask < self.btc_bid:
            raise ArbError("Binance book is crossed.")

    @property
    def mid_hive(self) -> Decimal:
        return (self.hive_bid + self.hive_ask) / 2

    @property
    def mid_btc(self) -> Decimal:
        return (self.btc_bid + self.btc_ask) / 2


def _fee_kept(fee_bps: int) -> Decimal:
    kept = Decimal(1) - (Decimal(fee_bps) / Decimal(10_000))
    if kept <= 0:
        raise ArbError("taker fee leaves nothing to trade")
    return kept


def usdt_to_buy_hive(qty: Decimal, ask: Decimal, fee_bps: int) -> Decimal:
    """USDT spent to receive ``qty`` HIVE after the taker fee."""
    raw = qty * ask / _fee_kept(fee_bps)
    return raw.quantize(_USDT_QUANTUM, rounding=ROUND_UP)


def usdt_from_sell_hive(qty: Decimal, bid: Decimal, fee_bps: int) -> Decimal:
    """USDT received for selling ``qty`` HIVE after the taker fee."""
    raw = qty * bid * _fee_kept(fee_bps)
    return raw.quantize(_USDT_QUANTUM, rounding=ROUND_DOWN)


def binance_buy_sats(book: BinanceBook, qty: Decimal, fee_bps: int) -> Decimal:
    """Sats of BTC the USDT cost could have bought, per HIVE, at the BTC mid."""
    cost = usdt_to_buy_hive(qty, book.hive_ask, fee_bps)
    return cost / qty / book.mid_btc * Decimal(SATS_PER_BTC)


def binance_sell_sats(book: BinanceBook, qty: Decimal, fee_bps: int) -> Decimal:
    """Sats of BTC the USDT proceeds could buy, per HIVE, at the BTC mid."""
    proceeds = usdt_from_sell_hive(qty, book.hive_bid, fee_bps)
    return proceeds / qty / book.mid_btc * Decimal(SATS_PER_BTC)


def edge_bps(receive: Decimal, pay: Decimal) -> Decimal | None:
    """Positive when the receive price is richer than the price paid."""
    if pay <= 0:
        return None
    return (receive - pay) / pay * Decimal(10_000)


def _ticker(tickers: list[dict[str, object]], symbol: str) -> tuple[Decimal, Decimal]:
    for ticker in tickers:
        if ticker.get("symbol") != symbol:
            continue
        try:
            bid = Decimal(str(ticker["bidPrice"]))
            ask = Decimal(str(ticker["askPrice"]))
        except (KeyError, ArithmeticError, ValueError) as exc:
            raise ArbError(f"Binance book has a bad {symbol} price") from exc
        return bid, ask
    raise ArbError(f"Binance book has no {symbol}")


def parse_book(tickers: list[dict[str, object]]) -> BinanceBook:
    hive_bid, hive_ask = _ticker(tickers, "HIVEUSDT")
    btc_bid, btc_ask = _ticker(tickers, "BTCUSDT")
    return BinanceBook(hive_bid, hive_ask, btc_bid, btc_ask)

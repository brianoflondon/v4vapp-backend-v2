"""Quote both venues and step the paper book. No orders are sent."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx

from v4vapp_backend_v2.conversion.magi_quote import (
    SATS_PER_BTC,
    MagiQuoteError,
    PoolDepths,
    VenueQuote,
    fetch_pools,
    preview_from_pools,
)
from v4vapp_backend_v2.tools.magi_binance_arb.config import ArbConfig
from v4vapp_backend_v2.tools.magi_binance_arb.guard import GuardError, assert_home
from v4vapp_backend_v2.tools.magi_binance_arb.paper import (
    Fill,
    Inventory,
    Ledger,
    Trade,
    apply_trade,
    drawdown,
    load_ledger,
    open_ledger,
    resolve_ledger_path,
    save_ledger,
    touch_ledger,
)
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import (
    ArbError,
    BinanceBook,
    binance_buy_sats,
    binance_sell_sats,
    edge_bps,
    parse_book,
    usdt_from_sell_hive,
    usdt_to_buy_hive,
)

SELL_MAGI = "sell_magi"
SELL_BINANCE = "sell_binance"
DIRECTION_LABELS = {
    SELL_MAGI: "sell HIVE on Magi, buy HIVE on Binance",
    SELL_BINANCE: "sell HIVE on Binance, buy HIVE on Magi",
}
BINANCE_BOOK_URL = "https://api.binance.com/api/v3/ticker/bookTicker"
# 0.05 BTC is far above a 100 USDT play. The search stops here.
MAX_BUY_SATS = 5_000_000

Fetch = Callable[[], Awaitable[tuple[BinanceBook, list[PoolDepths]]]]
Sleep = Callable[[int], Awaitable[None]]


@dataclass(frozen=True)
class SideView:
    direction: str
    edge_bps: Decimal | None
    receive_sats: Decimal | None
    pay_sats: Decimal | None
    take: bool
    skip: str
    trade: Trade | None


def quote_btc_for_hive(
    pools: list[PoolDepths],
    hive_target: Decimal,
    slippage_bps: int,
    fetched_at: datetime,
) -> VenueQuote | None:
    """Smallest BTC input that buys at least ``hive_target`` HIVE."""
    if hive_target <= 0:
        raise ArbError("hive size must be positive")
    lo = 1
    hi = MAX_BUY_SATS
    best: VenueQuote | None = None
    while lo <= hi:
        mid = (lo + hi) // 2
        btc = Decimal(mid) / Decimal(SATS_PER_BTC)
        quote = preview_from_pools(pools, "BTC", "HIVE", btc, slippage_bps, fetched_at=fetched_at)
        abort = None if quote is None else quote.raw.get("abort")
        enough = quote is not None and quote.amount_out >= hive_target
        # Reserve means the input is past half the pool. A fee abort on a short
        # fill means the input is still too small to clear the fee floor.
        too_big = abort == "reserve" or (abort == "fee" and enough)
        too_small = quote is None or abort == "zero" or (abort == "fee" and not enough) or not enough
        if too_big:
            hi = mid - 1
            continue
        if too_small:
            lo = mid + 1
            continue
        best = quote
        hi = mid - 1
    return best


def _pool_fraction(quote: VenueQuote) -> Decimal | None:
    hops = quote.raw.get("hop_detail") or []
    if not hops:
        return None
    reserve = hops[0].get("reserve_in") or 0
    if reserve <= 0:
        return None
    return Decimal(hops[0].get("amount_in") or 0) / Decimal(reserve)


def _inventory_skip(
    direction: str,
    inventory: Inventory | None,
    cfg: ArbConfig,
    book: BinanceBook,
    buy: VenueQuote | None,
) -> str:
    if inventory is None:
        return ""
    if direction == SELL_MAGI:
        cost = usdt_to_buy_hive(cfg.hive_size, book.hive_ask, cfg.binance_taker_fee_bps)
        if inventory.magi_hive < cfg.hive_size:
            return "need Magi HIVE"
        if inventory.binance_usdt < cost:
            return "need Binance USDT"
        return ""
    if buy is None:
        return "no Magi route"
    if inventory.binance_hive < cfg.hive_size:
        return "need Binance HIVE"
    if inventory.magi_btc < buy.amount_in:
        return "need Magi BTC"
    return ""


def _view(
    direction: str,
    quote: VenueQuote | None,
    receive: Decimal | None,
    pay: Decimal | None,
    cfg: ArbConfig,
    inventory: Inventory | None,
    book: BinanceBook,
    buy: VenueQuote | None,
    trading: bool,
) -> SideView:
    if quote is None or receive is None:
        return SideView(direction, None, receive, pay, False, "no Magi route", None)
    edge = None if pay is None else edge_bps(receive, pay)
    abort = quote.raw.get("abort")
    if abort:
        skip = f"Magi quote aborted: {abort}"
    elif quote.fee_bps > cfg.fee_abort_bps:
        skip = "Magi fee above cap"
    else:
        fraction = _pool_fraction(quote)
        if fraction is None or fraction > cfg.max_pool_fraction:
            skip = "pool fraction above cap"
        elif pay is None or pay <= 0 or edge is None:
            skip = "no Binance price"
        elif edge < cfg.min_edge_bps:
            skip = "edge below minimum"
        else:
            skip = _inventory_skip(direction, inventory, cfg, book, buy)
    take = skip == ""
    trade = _trade(direction, quote, receive, pay, edge, cfg, book) if take and edge is not None else None
    if take and not trading:
        return SideView(direction, edge, receive, pay, False, "stopped", None)
    if not take or trade is None:
        return SideView(direction, edge, receive, pay, False, skip or "no trade", None)
    return SideView(direction, edge, receive, pay, True, "", trade)


def _trade(
    direction: str,
    quote: VenueQuote,
    receive: Decimal,
    pay: Decimal,
    edge: Decimal,
    cfg: ArbConfig,
    book: BinanceBook,
) -> Trade:
    qty = cfg.hive_size
    fee = cfg.binance_taker_fee_bps
    if direction == SELL_MAGI:
        return Trade(
            direction=direction,
            hive_qty=qty,
            edge_bps=edge,
            receive_sats=receive,
            pay_sats=pay,
            magi_hive_delta=-qty,
            magi_btc_delta=quote.amount_out,
            binance_hive_delta=qty,
            binance_btc_delta=Decimal(0),
            binance_usdt_delta=-usdt_to_buy_hive(qty, book.hive_ask, fee),
        )
    return Trade(
        direction=direction,
        hive_qty=qty,
        edge_bps=edge,
        receive_sats=receive,
        pay_sats=pay,
        magi_hive_delta=quote.amount_out,
        magi_btc_delta=-quote.amount_in,
        binance_hive_delta=-qty,
        binance_btc_delta=Decimal(0),
        binance_usdt_delta=usdt_from_sell_hive(qty, book.hive_bid, fee),
    )


def judge_quotes(
    sell: VenueQuote | None,
    buy: VenueQuote | None,
    book: BinanceBook,
    cfg: ArbConfig,
    inventory: Inventory | None,
    trading: bool,
) -> list[SideView]:
    """Score both directions. ``trading`` false keeps the prices and blocks a fill."""
    qty = cfg.hive_size
    fee = cfg.binance_taker_fee_bps
    binance_pay = binance_buy_sats(book, qty, fee)
    binance_receive = binance_sell_sats(book, qty, fee)
    sell_receive = None if sell is None else sell.sats_per_base
    buy_pay = None if buy is None else buy.sats_per_base
    return [
        _view(SELL_MAGI, sell, sell_receive, binance_pay, cfg, inventory, book, buy, trading),
        _view(SELL_BINANCE, buy, binance_receive, buy_pay, cfg, inventory, book, buy, trading),
    ]


def best_take(views: list[SideView]) -> SideView | None:
    takes = [view for view in views if view.take and view.trade is not None]
    if not takes:
        return None
    return max(takes, key=lambda view: view.edge_bps if view.edge_bps is not None else Decimal(0))


def assess(
    pools: list[PoolDepths],
    book: BinanceBook,
    cfg: ArbConfig,
    inventory: Inventory | None,
    now: datetime,
    trading: bool,
) -> list[SideView]:
    sell = preview_from_pools(pools, "HIVE", "BTC", cfg.hive_size, cfg.slippage_bps, fetched_at=now)
    buy = quote_btc_for_hive(pools, cfg.hive_size, cfg.slippage_bps, now)
    return judge_quotes(sell, buy, book, cfg, inventory, trading)


def step(
    ledger: Ledger,
    pools: list[PoolDepths],
    book: BinanceBook,
    cfg: ArbConfig,
    now: datetime,
) -> tuple[list[SideView], Ledger, Fill | None]:
    """Return views, the next ledger, and a fill or None. Does not mutate ``ledger``."""
    if ledger.stopped_reason:
        views = assess(pools, book, cfg, ledger.inventory, now, trading=False)
        return views, touch_ledger(ledger, book, now), None
    if drawdown(ledger, book) >= cfg.max_loss_usdt:
        views = assess(pools, book, cfg, ledger.inventory, now, trading=False)
        stopped = touch_ledger(ledger, book, now).model_copy(update={"stopped_reason": "max_loss"})
        return views, stopped, None
    views = assess(pools, book, cfg, ledger.inventory, now, trading=True)
    chosen = best_take(views)
    if chosen is None or chosen.trade is None:
        return views, touch_ledger(ledger, book, now), None
    updated, fill = apply_trade(ledger, chosen.trade, book, now)
    return views, updated, fill


async def fetch_binance_book(client: httpx.AsyncClient) -> BinanceBook:
    try:
        response = await client.get(
            BINANCE_BOOK_URL, params={"symbols": '["HIVEUSDT","BTCUSDT"]'}
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise ArbError(f"Binance book request failed: {exc}") from exc
    if not isinstance(payload, list):
        raise ArbError("Binance book response was not a list")
    return parse_book(payload)


async def live_fetch() -> tuple[BinanceBook, list[PoolDepths]]:
    timeout = httpx.Timeout(10.0, connect=5.0)
    async with httpx.AsyncClient(timeout=timeout) as client:
        book = await fetch_binance_book(client)
        pools = await fetch_pools(client=client)
    return book, pools


def _same_bankroll(ledger: Ledger, cfg: ArbConfig) -> None:
    if ledger.play_usdt != cfg.play_usdt:
        raise GuardError(
            f"Ledger play_usdt is {ledger.play_usdt}, config is {cfg.play_usdt}. "
            "Pass --reset to start a new paper book."
        )


async def run_scan(cfg: ArbConfig, fetch: Fetch, root: Path, hostname: str) -> str:
    assert_home(hostname, cfg.allowed_hosts)
    book, pools = await fetch()
    now = datetime.now(UTC)
    path = resolve_ledger_path(cfg, root)
    ledger = load_ledger(path)
    inventory = None if ledger is None else ledger.inventory
    trading = ledger is None or ledger.stopped_reason is None
    views = assess(pools, book, cfg, inventory, now, trading)
    from v4vapp_backend_v2.tools.magi_binance_arb.report import format_report

    return format_report(
        host=hostname,
        book=book,
        views=views,
        cfg=cfg,
        ledger=ledger,
        fill=None,
        committed=False,
    )


async def run_play(
    cfg: ArbConfig,
    fetch: Fetch,
    sleep: Sleep,
    root: Path,
    hostname: str,
    cycles: int | None,
    reset: bool,
) -> str:
    """Paper one or more quotes. ``cycles`` None runs until the loss stop."""
    assert_home(hostname, cfg.allowed_hosts)
    path = resolve_ledger_path(cfg, root)
    if reset and path.exists():
        path.unlink()
    reports: list[str] = []
    index = 0
    while cycles is None or index < cycles:
        try:
            book, pools = await fetch()
        except (ArbError, MagiQuoteError, httpx.HTTPError) as exc:
            if cycles == 1:
                raise
            reports.append(f"quote failed: {exc}")
            index += 1
            if cycles is not None and index >= cycles:
                break
            await sleep(cfg.poll_seconds)
            continue
        now = datetime.now(UTC)
        ledger = load_ledger(path)
        if ledger is None:
            ledger = open_ledger(cfg, book, now)
        else:
            _same_bankroll(ledger, cfg)
        views, ledger, fill = step(ledger, pools, book, cfg, now)
        save_ledger(path, ledger)
        from v4vapp_backend_v2.tools.magi_binance_arb.report import format_report

        reports.append(
            format_report(
                host=hostname,
                book=book,
                views=views,
                cfg=cfg,
                ledger=ledger,
                fill=fill,
                committed=True,
            )
        )
        index += 1
        if ledger.stopped_reason:
            break
        if cycles is not None and index >= cycles:
            break
        await sleep(cfg.poll_seconds)
    return "\n\n".join(reports)

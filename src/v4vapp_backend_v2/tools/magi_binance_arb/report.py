"""Text report for one quote. Prices stay in the ledger; this only formats them."""

from __future__ import annotations

from decimal import Decimal

from v4vapp_backend_v2.tools.magi_binance_arb.config import ArbConfig
from v4vapp_backend_v2.tools.magi_binance_arb.engine import (
    DIRECTION_LABELS,
    SideView,
    best_take,
)
from v4vapp_backend_v2.tools.magi_binance_arb.paper import Fill, Ledger, mark
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import BinanceBook


def _sats(value: Decimal | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.4f}"


def _edge(value: Decimal | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:+.1f} bps"


def _side(view: SideView) -> str:
    state = "TAKE" if view.take else view.skip
    label = DIRECTION_LABELS[view.direction]
    return (
        f"{label}\n"
        f"  receive {_sats(view.receive_sats)} sats   pay {_sats(view.pay_sats)} sats"
        f"   edge {_edge(view.edge_bps)}   {state}"
    )


def _action(views: list[SideView], fill: Fill | None, committed: bool) -> str:
    if fill is not None:
        return (
            f"filled {fill.direction} {fill.hive_qty} HIVE"
            f"  edge {fill.edge_bps:+.1f} bps  mtm {fill.mtm_usdt:.4f} USDT"
        )
    chosen = best_take(views)
    if chosen is not None and not committed:
        return f"would fill {chosen.direction} (scan does not write a book)"
    return "no fill"


def format_report(
    *,
    host: str,
    book: BinanceBook,
    views: list[SideView],
    cfg: ArbConfig,
    ledger: Ledger | None,
    fill: Fill | None,
    committed: bool,
) -> str:
    lines = [
        f"magi-binance-arb paper  host={host}  no orders",
        (
            f"HIVEUSDT {book.hive_bid} / {book.hive_ask}"
            f"   BTCUSDT {book.btc_bid} / {book.btc_ask}"
        ),
        (
            f"size {cfg.hive_size} HIVE   min edge {cfg.min_edge_bps} bps"
            f"   taker {cfg.binance_taker_fee_bps} bps   play {cfg.play_usdt} USDT"
        ),
    ]
    lines.extend(_side(view) for view in views)
    lines.append(_action(views, fill, committed))
    if ledger is None:
        lines.append("no paper book yet")
        return "\n".join(lines)
    value = mark(ledger.inventory, book)
    lines.append(
        f"Magi HIVE {ledger.inventory.magi_hive:.3f}  BTC {ledger.inventory.magi_btc:.8f}"
    )
    lines.append(
        "Binance HIVE "
        f"{ledger.inventory.binance_hive:.3f}  BTC {ledger.inventory.binance_btc:.8f}"
        f"  USDT {ledger.inventory.binance_usdt:.4f}"
    )
    footer = (
        f"book mtm {value:.4f} USDT   open {ledger.baseline_mtm:.4f}"
        f"   fills {len(ledger.fills)}"
    )
    if ledger.stopped_reason:
        footer += f"   stopped: {ledger.stopped_reason}"
    lines.append(footer)
    return "\n".join(lines)


def format_status(ledger: Ledger) -> str:
    lines = [
        f"paper book started {ledger.started_at.isoformat()}",
        f"play {ledger.play_usdt} USDT   open mark {ledger.baseline_mtm}   last mark {ledger.last_mtm}",
        f"fills {len(ledger.fills)}",
    ]
    if ledger.stopped_reason:
        lines.append(f"stopped: {ledger.stopped_reason}")
    for fill in ledger.fills:
        lines.append(
            f"{fill.at.isoformat()}  {fill.direction}  {fill.hive_qty} HIVE"
            f"  edge {fill.edge_bps:+.1f} bps  mtm {fill.mtm_usdt}"
        )
    if not ledger.fills:
        lines.append("no fills")
    return "\n".join(lines)

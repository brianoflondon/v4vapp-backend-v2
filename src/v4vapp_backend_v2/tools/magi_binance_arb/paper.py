"""Paper inventory for the home play book. Nothing here is sent to a venue."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, PlainSerializer, ValidationError

from v4vapp_backend_v2.conversion.magi_quote import SATS_PER_BTC
from v4vapp_backend_v2.tools.magi_binance_arb.config import ArbConfig
from v4vapp_backend_v2.tools.magi_binance_arb.guard import GuardError
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import ArbError, BinanceBook

LEDGER_VERSION = 1
Dec = Annotated[Decimal, PlainSerializer(lambda value: format(value, "f"), return_type=str)]


def _hive(amount: Decimal) -> Decimal:
    return amount.quantize(Decimal("0.001"), rounding=ROUND_DOWN)


def _btc(amount: Decimal) -> Decimal:
    sats = (amount * Decimal(SATS_PER_BTC)).to_integral_value(rounding=ROUND_DOWN)
    return Decimal(int(sats)) / Decimal(SATS_PER_BTC)


class Inventory(BaseModel):
    model_config = ConfigDict(extra="forbid")

    magi_hive: Dec
    magi_btc: Dec
    binance_hive: Dec
    binance_btc: Dec = Decimal(0)
    binance_usdt: Dec


class BookMark(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hive_bid: Dec
    hive_ask: Dec
    btc_bid: Dec
    btc_ask: Dec


class Fill(BaseModel):
    model_config = ConfigDict(extra="forbid")

    at: datetime
    direction: str
    hive_qty: Dec
    edge_bps: Dec
    receive_sats: Dec
    pay_sats: Dec
    mtm_usdt: Dec


class Ledger(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = LEDGER_VERSION
    play_usdt: Dec
    started_at: datetime
    baseline_mtm: Dec
    inventory: Inventory
    fills: list[Fill] = Field(default_factory=list)
    stopped_reason: str | None = None
    last_mtm: Dec
    last_book: BookMark
    updated_at: datetime


@dataclass(frozen=True)
class Trade:
    direction: str
    hive_qty: Decimal
    edge_bps: Decimal
    receive_sats: Decimal
    pay_sats: Decimal
    magi_hive_delta: Decimal
    magi_btc_delta: Decimal
    binance_hive_delta: Decimal
    binance_btc_delta: Decimal
    binance_usdt_delta: Decimal


def mark(inventory: Inventory, book: BinanceBook) -> Decimal:
    """USDT value of both venues at the Binance mids. USDT is already USDT."""
    return (
        inventory.magi_hive * book.mid_hive
        + inventory.magi_btc * book.mid_btc
        + inventory.binance_hive * book.mid_hive
        + inventory.binance_btc * book.mid_btc
        + inventory.binance_usdt
    )


def drawdown(ledger: Ledger, book: BinanceBook) -> Decimal:
    """How far the mark has fallen from the opening mark."""
    return ledger.baseline_mtm - mark(ledger.inventory, book)


def book_mark(book: BinanceBook) -> BookMark:
    return BookMark(
        hive_bid=book.hive_bid,
        hive_ask=book.hive_ask,
        btc_bid=book.btc_bid,
        btc_ask=book.btc_ask,
    )


def open_ledger(cfg: ArbConfig, book: BinanceBook, now: datetime) -> Ledger:
    """Split the play bankroll into HIVE and BTC on Magi and HIVE and USDT on Binance.

    Buys are marked at the ask, so the opening mark sits below ``play_usdt`` by
    the spread. The loss stop is measured from that opening mark.
    """
    quarter = cfg.play_usdt / Decimal(4)
    inventory = Inventory(
        magi_hive=_hive(quarter / book.hive_ask),
        magi_btc=_btc(quarter / book.btc_ask),
        binance_hive=_hive(quarter / book.hive_ask),
        binance_usdt=quarter,
    )
    value = mark(inventory, book)
    return Ledger(
        play_usdt=cfg.play_usdt,
        started_at=now,
        baseline_mtm=value,
        inventory=inventory,
        last_mtm=value,
        last_book=book_mark(book),
        updated_at=now,
    )


def touch_ledger(ledger: Ledger, book: BinanceBook, now: datetime) -> Ledger:
    value = mark(ledger.inventory, book)
    return ledger.model_copy(
        update={"last_mtm": value, "last_book": book_mark(book), "updated_at": now}
    )


def apply_trade(ledger: Ledger, trade: Trade, book: BinanceBook, now: datetime) -> tuple[Ledger, Fill]:
    inventory = Inventory(
        magi_hive=ledger.inventory.magi_hive + trade.magi_hive_delta,
        magi_btc=ledger.inventory.magi_btc + trade.magi_btc_delta,
        binance_hive=ledger.inventory.binance_hive + trade.binance_hive_delta,
        binance_btc=ledger.inventory.binance_btc + trade.binance_btc_delta,
        binance_usdt=ledger.inventory.binance_usdt + trade.binance_usdt_delta,
    )
    for name in ("magi_hive", "magi_btc", "binance_hive", "binance_btc", "binance_usdt"):
        if getattr(inventory, name) < 0:
            raise ArbError(f"{name} would go negative")
    value = mark(inventory, book)
    fill = Fill(
        at=now,
        direction=trade.direction,
        hive_qty=trade.hive_qty,
        edge_bps=trade.edge_bps,
        receive_sats=trade.receive_sats,
        pay_sats=trade.pay_sats,
        mtm_usdt=value,
    )
    updated = ledger.model_copy(
        update={
            "inventory": inventory,
            "fills": [*ledger.fills, fill],
            "last_mtm": value,
            "last_book": book_mark(book),
            "updated_at": now,
        }
    )
    return updated, fill


def resolve_ledger_path(cfg: ArbConfig, root: Path) -> Path:
    raw = Path(cfg.ledger_path)
    path = (root / raw).resolve()
    allowed = (root / "var" / "magi_binance_arb").resolve()
    if not path.is_relative_to(allowed):
        raise GuardError("ledger_path escapes the tool directory.")
    return path


def load_ledger(path: Path) -> Ledger | None:
    if not path.exists():
        return None
    try:
        return Ledger.model_validate_json(path.read_text())
    except (OSError, ValidationError) as exc:
        raise GuardError(f"Could not read the paper ledger at {path}: {exc}") from exc


def save_ledger(path: Path, ledger: Ledger) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = ledger.model_dump_json(indent=2)
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(payload)
    temporary.replace(path)

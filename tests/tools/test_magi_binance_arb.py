"""Home paper book for Magi vs Binance. No network and no gateway keys."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import yaml

from v4vapp_backend_v2.conversion.magi_quote import PoolDepths, VenueQuote, preview_from_pools
from v4vapp_backend_v2.tools.magi_binance_arb.binance_read import (
    KEY_ENV,
    SECRET_ENV,
    format_balances,
    read_balances,
)
from v4vapp_backend_v2.tools.magi_binance_arb.cli import main
from v4vapp_backend_v2.tools.magi_binance_arb.config import ArbConfig, load_config
from v4vapp_backend_v2.tools.magi_binance_arb.engine import (
    SELL_MAGI,
    assess,
    fetch_binance_book,
    judge_quotes,
    quote_btc_for_hive,
    run_play,
    step,
)
from v4vapp_backend_v2.tools.magi_binance_arb.guard import (
    GuardError,
    assert_home,
    assert_process_env,
    host_is_production,
)
from v4vapp_backend_v2.tools.magi_binance_arb.paper import (
    Inventory,
    drawdown,
    load_ledger,
    mark,
    open_ledger,
    save_ledger,
)
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import (
    ArbError,
    BinanceBook,
    binance_buy_sats,
    binance_sell_sats,
    edge_bps,
    parse_book,
    usdt_to_buy_hive,
)
from v4vapp_backend_v2.tools.magi_binance_arb.report import format_report, format_status

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "config" / "magi_binance_arb.example.yaml"
SOURCE = ROOT / "src" / "v4vapp_backend_v2" / "tools" / "magi_binance_arb"
NOW = datetime(2026, 11, 25, tzinfo=UTC)
POOLS = [
    PoolDepths("hive-hbd", "hbd", "hive", 2_270_294, 61_375_943),
    PoolDepths("btc-hbd", "btc", "hbd", 2_350_142, 1_526_257),
]
BANNED_SOURCE = (
    "InternalConfig",
    "binance_extras",
    "get_client",
    "gad_binance",
    "new_order",
    "create_order",
    "market_buy",
    "market_sell",
    "accept_quote",
    "send_quote_request",
    "withdraw",
)


def make_cfg(**overrides: object) -> ArbConfig:
    data: dict[str, object] = {
        "execution": "paper",
        "play_usdt": "25",
        "hive_size": "10",
        "min_edge_bps": 50,
        "fee_abort_bps": 300,
        "max_pool_fraction": "0.10",
        "binance_taker_fee_bps": 0,
        "slippage_bps": 50,
        "poll_seconds": 30,
        "max_loss_usdt": "5",
        "allowed_hosts": ["dot"],
        "ledger_path": "var/magi_binance_arb/ledger.json",
    }
    data.update(overrides)
    return ArbConfig.model_validate(data)


def write_config(path: Path, **overrides: object) -> Path:
    data: dict[str, object] = {
        "execution": "paper",
        "play_usdt": "25",
        "hive_size": "10",
        "min_edge_bps": 50,
        "fee_abort_bps": 300,
        "max_pool_fraction": "0.10",
        "binance_taker_fee_bps": 10,
        "slippage_bps": 50,
        "poll_seconds": 30,
        "max_loss_usdt": "5",
        "allowed_hosts": ["dot", "dot.local"],
        "ledger_path": "var/magi_binance_arb/ledger.json",
    }
    data.update(overrides)
    path.write_text(yaml.safe_dump(data))
    return path


def sell_quote(sats: Decimal, hive: Decimal, abort: str | None = None) -> VenueQuote:
    return VenueQuote(
        venue="MagiSwap",
        base_asset="HIVE",
        quote_asset="BTC",
        side="SELL",
        amount_in=hive,
        amount_out=hive * sats / Decimal(100_000_000),
        sats_per_base=sats,
        fee_bps=20,
        raw={"abort": abort, "hop_detail": [{"reserve_in": 1_000_000, "amount_in": 10_000}]},
        fetched_at=NOW,
    )


def buy_quote(sats: Decimal, hive: Decimal) -> VenueQuote:
    return VenueQuote(
        venue="MagiSwap",
        base_asset="HIVE",
        quote_asset="BTC",
        side="BUY",
        amount_in=hive * sats / Decimal(100_000_000),
        amount_out=hive,
        sats_per_base=sats,
        fee_bps=20,
        raw={"abort": None, "hop_detail": [{"reserve_in": 1_000_000, "amount_in": 10_000}]},
        fetched_at=NOW,
    )


def funded() -> Inventory:
    return Inventory(
        magi_hive=Decimal(20),
        magi_btc=Decimal("0.01"),
        binance_hive=Decimal(20),
        binance_usdt=Decimal(10),
    )


def rich_book() -> BinanceBook:
    """Binance buy costs 80 sats/HIVE. A 100 sat Magi sell clears the edge."""
    return BinanceBook(
        Decimal("0.07"),
        Decimal("0.08"),
        Decimal(100000),
        Decimal(100000),
    )


def test_buy_and_sell_sats_at_a_flat_fee():
    book = BinanceBook(Decimal("0.10"), Decimal("0.11"), Decimal(100000), Decimal(100000))

    assert usdt_to_buy_hive(Decimal(10), book.hive_ask, 0) == Decimal("1.10")
    assert binance_buy_sats(book, Decimal(10), 0) == Decimal(110)
    assert binance_sell_sats(book, Decimal(10), 0) == Decimal(100)
    assert edge_bps(Decimal(120), Decimal(100)) == Decimal(2000)
    assert edge_bps(Decimal(1), Decimal(0)) is None


def test_taker_fee_increases_the_buy_cost():
    book = rich_book()
    plain = usdt_to_buy_hive(Decimal(10), book.hive_ask, 0)
    charged = usdt_to_buy_hive(Decimal(10), book.hive_ask, 10)

    assert charged > plain
    assert binance_buy_sats(book, Decimal(10), 10) > binance_buy_sats(book, Decimal(10), 0)


def test_parse_book_reads_bid_and_ask():
    book = parse_book(
        [
            {"symbol": "BTCUSDT", "bidPrice": "100000", "askPrice": "100100"},
            {"symbol": "HIVEUSDT", "bidPrice": "0.10", "askPrice": "0.11"},
        ]
    )

    assert book.hive_bid == Decimal("0.10")
    assert book.btc_ask == Decimal(100100)


def test_parse_book_rejects_a_missing_or_crossed_market():
    with pytest.raises(ArbError, match="HIVEUSDT"):
        parse_book([{"symbol": "BTCUSDT", "bidPrice": "1", "askPrice": "1"}])
    with pytest.raises(ArbError, match="crossed"):
        BinanceBook(Decimal("0.12"), Decimal("0.10"), Decimal(1), Decimal(1))


def test_home_host_allowlist():
    assert host_is_production("gad-v4vapp")
    assert host_is_production("gad-v4vapp.tail400e5.ts.net")
    assert not host_is_production("Dot.local")
    assert assert_home("Dot.local", ["dot"]) == "Dot.local"
    with pytest.raises(GuardError, match="production"):
        assert_home("gad-v4vapp", ["dot"])
    with pytest.raises(GuardError, match="allowed_hosts"):
        assert_home("other.local", ["dot"])
    with pytest.raises(GuardError, match="cannot include"):
        assert_home("Dot.local", ["dot", "gad-v4vapp"])


def test_production_config_env_is_refused(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DOCKER_COMPOSE_CONFIG", "config/production.fromhome.config.yaml")
    with pytest.raises(GuardError, match="DOCKER_COMPOSE_CONFIG"):
        assert_process_env()

    monkeypatch.setenv("DOCKER_COMPOSE_CONFIG", "config/devdocker.config.yaml")
    assert_process_env()


def test_example_config_loads_as_paper():
    cfg = load_config(EXAMPLE)

    assert cfg.execution == "paper"
    assert cfg.play_usdt == Decimal(25)
    assert cfg.hive_size == Decimal(10)
    assert "dot" in cfg.allowed_hosts


def test_config_rejects_live_secrets_size_and_production_paths(tmp_path: Path):
    live = write_config(tmp_path / "magi_binance_arb.yaml", execution="live")
    with pytest.raises(GuardError, match="paper"):
        load_config(live)

    secret = write_config(tmp_path / "magi_binance_arb.yaml", api_key="not-a-real-key")
    with pytest.raises(GuardError, match="api_key"):
        load_config(secret)

    huge = write_config(tmp_path / "magi_binance_arb.yaml", play_usdt="1000")
    with pytest.raises(GuardError, match="play_usdt"):
        load_config(huge)

    floated = tmp_path / "magi_binance_arb.yaml"
    floated.write_text("execution: paper\nmax_pool_fraction: 0.10\n")
    with pytest.raises(GuardError, match="binary floats"):
        load_config(floated)

    blocked = tmp_path / "production"
    blocked.mkdir()
    write_config(blocked / "magi_binance_arb.yaml")
    with pytest.raises(GuardError, match="production"):
        load_config(blocked / "magi_binance_arb.yaml")

    wrong = tmp_path / "devhive.config.yaml"
    wrong.write_text("execution: paper\n")
    with pytest.raises(GuardError, match="magi_binance_arb.yaml"):
        load_config(wrong)


def test_opening_mark_is_below_the_play_amount_by_the_spread():
    book = BinanceBook(Decimal("0.10"), Decimal("0.12"), Decimal(100000), Decimal(100200))
    ledger = open_ledger(make_cfg(), book, NOW)

    assert ledger.baseline_mtm == mark(ledger.inventory, book)
    assert ledger.baseline_mtm < Decimal(25)
    assert ledger.inventory.magi_hive * 1000 == int(ledger.inventory.magi_hive * 1000)
    assert drawdown(ledger, book) == 0


def test_judge_takes_the_rich_magi_sell_only():
    cfg = make_cfg()
    views = judge_quotes(
        sell_quote(Decimal(100), Decimal(10)),
        buy_quote(Decimal(90), Decimal(10)),
        rich_book(),
        cfg,
        funded(),
        trading=True,
    )

    assert views[0].take
    assert views[0].direction == SELL_MAGI
    assert views[0].edge_bps == Decimal(2500)
    assert views[1].take is False
    assert views[1].skip == "edge below minimum"


def test_judge_blocks_an_aborted_or_unfunded_quote():
    cfg = make_cfg()
    book = rich_book()
    aborted = judge_quotes(
        sell_quote(Decimal(100), Decimal(10), abort="reserve"),
        buy_quote(Decimal(90), Decimal(10)),
        book,
        cfg,
        funded(),
        True,
    )
    short = judge_quotes(
        sell_quote(Decimal(100), Decimal(10)),
        buy_quote(Decimal(90), Decimal(10)),
        book,
        cfg,
        funded().model_copy(update={"magi_hive": Decimal(1)}),
        True,
    )

    assert aborted[0].skip == "Magi quote aborted: reserve"
    assert aborted[0].take is False
    assert short[0].skip == "need Magi HIVE"


def test_quote_search_buys_at_least_the_hive_target():
    quote = quote_btc_for_hive(POOLS, Decimal(1), 50, NOW)

    assert quote is not None
    assert quote.amount_out >= Decimal(1)
    assert quote.raw.get("abort") in (None, "")


def test_step_on_real_pools_marks_a_gain_and_leaves_the_prior_book():
    sell = preview_from_pools(POOLS, "HIVE", "BTC", Decimal(10), 50, fetched_at=NOW)
    assert sell is not None and not sell.raw["abort"]
    btc = Decimal(100000)
    ask = sell.sats_per_base * Decimal("0.8") * btc / Decimal(100_000_000)
    book = BinanceBook(ask * Decimal("0.99"), ask, btc, btc)
    cfg = make_cfg()
    ledger = open_ledger(cfg, book, NOW)
    hive_before = ledger.inventory.magi_hive

    views, updated, fill = step(ledger, POOLS, book, cfg, NOW)

    assert fill is not None
    assert fill.direction == SELL_MAGI
    assert updated.last_mtm > ledger.baseline_mtm
    assert updated.inventory.magi_hive == hive_before - Decimal(10)
    assert ledger.inventory.magi_hive == hive_before
    assert ledger.fills == []
    assert any(view.take for view in views)


def test_step_skips_a_flat_book():
    sell = preview_from_pools(POOLS, "HIVE", "BTC", Decimal(10), 50, fetched_at=NOW)
    assert sell is not None
    btc = Decimal(100000)
    ask = sell.sats_per_base * btc / Decimal(100_000_000)
    book = BinanceBook(ask, ask, btc, btc)
    cfg = make_cfg()
    ledger = open_ledger(cfg, book, NOW)

    _views, updated, fill = step(ledger, POOLS, book, cfg, NOW)

    assert fill is None
    assert updated.fills == []
    assert updated.inventory == ledger.inventory


def test_drawdown_stops_the_book_until_reset():
    book = BinanceBook(Decimal("0.10"), Decimal("0.10"), Decimal(100000), Decimal(100000))
    cfg = make_cfg(max_loss_usdt="1")
    ledger = open_ledger(cfg, book, NOW)
    crashed = BinanceBook(Decimal("0.001"), Decimal("0.001"), Decimal(10000), Decimal(10000))
    assert drawdown(ledger, crashed) >= cfg.max_loss_usdt

    _views, stopped, fill = step(ledger, POOLS, crashed, cfg, NOW)
    _views, again, second = step(stopped, POOLS, book, cfg, NOW)

    assert fill is None
    assert second is None
    assert stopped.stopped_reason == "max_loss"
    assert again.stopped_reason == "max_loss"
    assert stopped.inventory == ledger.inventory


def test_ledger_roundtrip(tmp_path: Path):
    book = rich_book()
    cfg = make_cfg()
    ledger = open_ledger(cfg, book, NOW)
    path = tmp_path / "ledger.json"
    save_ledger(path, ledger)

    loaded = load_ledger(path)

    assert loaded is not None
    assert loaded.play_usdt == ledger.play_usdt
    assert loaded.inventory.magi_hive == ledger.inventory.magi_hive
    assert load_ledger(tmp_path / "missing.json") is None


def test_report_names_a_would_fill_without_writing():
    cfg = make_cfg()
    book = rich_book()
    views = judge_quotes(
        sell_quote(Decimal(100), Decimal(10)),
        buy_quote(Decimal(90), Decimal(10)),
        book,
        cfg,
        funded(),
        True,
    )
    text = format_report(
        host="Dot.local",
        book=book,
        views=views,
        cfg=cfg,
        ledger=None,
        fill=None,
        committed=False,
    )

    assert "no orders" in text
    assert "would fill sell_magi" in text
    assert "no paper book yet" in text


def test_status_lists_no_fills_on_a_new_book():
    ledger = open_ledger(make_cfg(), rich_book(), NOW)

    assert "no fills" in format_status(ledger)


async def test_fetch_binance_book_uses_the_public_ticker():
    def handler(request: httpx.Request) -> httpx.Response:
        assert "HIVEUSDT" in str(request.url)
        return httpx.Response(
            200,
            json=[
                {"symbol": "HIVEUSDT", "bidPrice": "0.10", "askPrice": "0.11"},
                {"symbol": "BTCUSDT", "bidPrice": "100000", "askPrice": "100100"},
            ],
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        book = await fetch_binance_book(client)

    assert book.hive_ask == Decimal("0.11")
    assert book.btc_bid == Decimal(100000)


async def test_play_loop_writes_under_the_tool_directory(tmp_path: Path):
    book = BinanceBook(Decimal("0.10"), Decimal("0.10"), Decimal(100000), Decimal(100000))
    cfg = make_cfg(play_usdt="1", hive_size="10", max_loss_usdt="1", min_edge_bps=50)
    slept: list[int] = []

    async def fetch():
        return book, POOLS

    async def sleep(seconds: int) -> None:
        slept.append(seconds)

    text = await run_play(cfg, fetch, sleep, tmp_path, "Dot.local", cycles=2, reset=False)

    path = tmp_path / "var" / "magi_binance_arb" / "ledger.json"
    assert path.is_file()
    assert slept == [30]
    assert "no fill" in text
    loaded = load_ledger(path)
    assert loaded is not None
    assert loaded.fills == []


async def test_reset_replaces_the_paper_book(tmp_path: Path):
    book = BinanceBook(Decimal("0.10"), Decimal("0.10"), Decimal(100000), Decimal(100000))
    cfg = make_cfg(play_usdt="1", hive_size="10", max_loss_usdt="1")
    old = open_ledger(cfg, book, datetime(2020, 1, 1, tzinfo=UTC))
    path = tmp_path / "var" / "magi_binance_arb" / "ledger.json"
    save_ledger(path, old)

    async def fetch():
        return book, POOLS

    async def sleep(_seconds: int) -> None:
        return None

    await run_play(cfg, fetch, sleep, tmp_path, "Dot.local", cycles=1, reset=True)
    loaded = load_ledger(path)

    assert loaded is not None
    assert loaded.started_at > old.started_at
    assert loaded.fills == []


async def test_play_refuses_a_different_bankroll(tmp_path: Path):
    book = rich_book()
    saved = open_ledger(make_cfg(play_usdt="25"), book, NOW)
    save_ledger(tmp_path / "var" / "magi_binance_arb" / "ledger.json", saved)
    cfg = make_cfg(play_usdt="1", hive_size="10", max_loss_usdt="1")

    async def fetch():
        return book, POOLS

    async def sleep(_seconds: int) -> None:
        return None

    with pytest.raises(GuardError, match="--reset"):
        await run_play(cfg, fetch, sleep, tmp_path, "Dot.local", cycles=1, reset=False)


def test_scan_assess_does_not_need_a_book_file():
    sell = preview_from_pools(POOLS, "HIVE", "BTC", Decimal(10), 50, fetched_at=NOW)
    assert sell is not None
    btc = Decimal(100000)
    ask = sell.sats_per_base * btc / Decimal(100_000_000)
    book = BinanceBook(ask, ask, btc, btc)
    views = assess(POOLS, book, make_cfg(), None, NOW, trading=True)

    assert len(views) == 2
    assert all(view.take is False for view in views)


def test_sources_do_not_touch_the_gateway_or_order_endpoints():
    for path in SOURCE.glob("*.py"):
        text = path.read_text()
        for word in BANNED_SOURCE:
            assert word not in text, f"{path.name} contains {word}"


def test_balances_need_the_separate_key(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(KEY_ENV, raising=False)
    monkeypatch.delenv(SECRET_ENV, raising=False)

    with pytest.raises(GuardError, match="gateway"):
        read_balances(["dot"], "Dot.local")


def test_balances_refuse_the_production_host(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(KEY_ENV, "k" * 20)
    monkeypatch.setenv(SECRET_ENV, "s" * 20)

    with pytest.raises(GuardError, match="production"):
        read_balances(["dot"], "gad-v4vapp")


def test_format_balances_always_shows_the_play_assets():
    text = format_balances([("HIVE", Decimal(3), Decimal(0))])

    assert "HIVE  free 3" in text
    assert "BTC  free 0" in text
    assert "USDT  free 0" in text


def test_play_refuses_the_example(capsys: pytest.CaptureFixture[str]):
    code = main(["play", "--config", str(EXAMPLE)])

    assert code == 2
    assert "Copy" in capsys.readouterr().err


def test_missing_config_is_a_usage_error(capsys: pytest.CaptureFixture[str]):
    code = main(["status", "--config", "config/does-not-exist.yaml"])

    assert code == 2
    assert "magi_binance_arb.yaml" in capsys.readouterr().err


def test_watch_rejects_zero_cycles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    path = write_config(tmp_path / "magi_binance_arb.yaml")
    monkeypatch.setattr(
        "v4vapp_backend_v2.tools.magi_binance_arb.cli.current_hostname", lambda: "Dot.local"
    )

    def explode():
        raise AssertionError("network")

    monkeypatch.setattr("v4vapp_backend_v2.tools.magi_binance_arb.cli.live_fetch", explode)
    code = main(["watch", "--cycles", "0", "--config", str(path)])

    assert code == 2
    assert "cycles" in capsys.readouterr().err

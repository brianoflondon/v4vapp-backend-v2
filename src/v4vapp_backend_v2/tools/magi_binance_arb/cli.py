"""Command line for the home Magi / Binance paper book."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

import httpx

from v4vapp_backend_v2.conversion.magi_quote import MagiQuoteError
from v4vapp_backend_v2.tools.magi_binance_arb.binance_read import format_balances, read_balances
from v4vapp_backend_v2.tools.magi_binance_arb.config import load_config
from v4vapp_backend_v2.tools.magi_binance_arb.engine import live_fetch, run_play, run_scan
from v4vapp_backend_v2.tools.magi_binance_arb.guard import (
    GuardError,
    assert_home,
    current_hostname,
)
from v4vapp_backend_v2.tools.magi_binance_arb.paper import load_ledger, resolve_ledger_path
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import ArbError
from v4vapp_backend_v2.tools.magi_binance_arb.report import format_status

DESCRIPTION = """\
Paper tool for a small Magi vs Binance HIVE book.

Runs only on the home dev machine. It does not read the gateway Binance
keys, does not place orders, and is not started by hive-monitor or db-monitor.

  scan      print both directions once
  play      record one paper fill if the edge clears the gates
  watch     repeat play until the loss stop or Ctrl-C
  status    print the paper book
  balances  read the separate play-account key (no orders)

Copy config/magi_binance_arb.example.yaml to config/magi_binance_arb.yaml.
Balance reads use MAGI_ARB_BINANCE_API_KEY and MAGI_ARB_BINANCE_API_SECRET.
"""


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--config",
        default="config/magi_binance_arb.yaml",
        help="Home play config. Default: config/magi_binance_arb.yaml",
    )
    parser = argparse.ArgumentParser(
        prog="magi-binance-arb",
        description=DESCRIPTION,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("scan", parents=[common], help="print both directions once")
    play = commands.add_parser("play", parents=[common], help="record at most one paper fill")
    play.add_argument("--reset", action="store_true", help="delete the paper book first")
    watch = commands.add_parser("watch", parents=[common], help="repeat play until the loss stop")
    watch.add_argument("--reset", action="store_true", help="delete the paper book first")
    watch.add_argument("--cycles", type=int, default=None, help="stop after this many quotes")
    commands.add_parser("status", parents=[common], help="print the paper book")
    commands.add_parser("balances", parents=[common], help="read the separate Binance play account")
    return parser


def _reject_example(path: Path, command: str) -> None:
    if command in {"play", "watch"} and path.name.endswith(".example.yaml"):
        raise GuardError(
            "Copy config/magi_binance_arb.example.yaml to config/magi_binance_arb.yaml "
            "before play or watch."
        )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        path = Path(args.config)
        cfg = load_config(path)
        _reject_example(path, args.command)
        host = assert_home(current_hostname(), cfg.allowed_hosts)
        if args.command == "status":
            ledger = load_ledger(resolve_ledger_path(cfg, Path.cwd()))
            print("no paper book yet" if ledger is None else format_status(ledger))
        elif args.command == "balances":
            print(format_balances(read_balances(cfg.allowed_hosts, host)))
        elif args.command == "scan":
            print(asyncio.run(run_scan(cfg, live_fetch, Path.cwd(), host)))
        elif args.command == "play":
            print(
                asyncio.run(
                    run_play(
                        cfg,
                        live_fetch,
                        asyncio.sleep,
                        Path.cwd(),
                        host,
                        cycles=1,
                        reset=args.reset,
                    )
                )
            )
        elif args.command == "watch":
            if args.cycles is not None and args.cycles < 1:
                raise GuardError("--cycles must be at least 1")
            print(
                asyncio.run(
                    run_play(
                        cfg,
                        live_fetch,
                        asyncio.sleep,
                        Path.cwd(),
                        host,
                        cycles=args.cycles,
                        reset=args.reset,
                    )
                )
            )
        else:
            parser.error(f"unknown command {args.command}")
    except GuardError as exc:
        print(exc, file=sys.stderr)
        return 2
    except (ArbError, MagiQuoteError, httpx.HTTPError) as exc:
        print(exc, file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
        return 0
    return 0


def cli_main() -> None:
    sys.exit(main())

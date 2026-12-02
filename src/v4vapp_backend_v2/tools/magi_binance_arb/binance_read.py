"""Read a separate Binance play account. This module does not place orders."""

from __future__ import annotations

import os
from decimal import Decimal

from v4vapp_backend_v2.tools.magi_binance_arb.guard import GuardError, assert_home
from v4vapp_backend_v2.tools.magi_binance_arb.pricing import ArbError

KEY_ENV = "MAGI_ARB_BINANCE_API_KEY"
SECRET_ENV = "MAGI_ARB_BINANCE_API_SECRET"
SHOW_ALWAYS = ("HIVE", "BTC", "USDT")


def _credentials() -> tuple[str, str]:
    key = os.environ.get(KEY_ENV, "")
    secret = os.environ.get(SECRET_ENV, "")
    if len(key) < 16 or len(secret) < 16:
        raise GuardError(
            f"Set {KEY_ENV} and {SECRET_ENV} for the separate play account. "
            "This tool does not read the gateway Binance keys."
        )
    return key, secret


def _safe(exc: Exception, key: str, secret: str) -> str:
    text = f"{type(exc).__name__}: {exc}"
    if key:
        text = text.replace(key, "***")
    if secret:
        text = text.replace(secret, "***")
    return text


def read_balances(
    allowed_hosts: list[str], hostname: str
) -> list[tuple[str, Decimal, Decimal]]:
    """Return ``(asset, free, locked)`` from the play-account key."""
    assert_home(hostname, allowed_hosts)
    key, secret = _credentials()
    try:
        from binance.spot import Client

        account = Client(api_key=key, api_secret=secret, timeout=15).account()
        rows = account.get("balances", [])
    except GuardError:
        raise
    except Exception as exc:
        raise ArbError(f"Binance account read failed: {_safe(exc, key, secret)}") from exc
    parsed: list[tuple[str, Decimal, Decimal]] = []
    if not isinstance(rows, list):
        raise ArbError("Binance account response had no balances")
    for row in rows:
        if not isinstance(row, dict) or "asset" not in row:
            continue
        parsed.append(
            (
                str(row["asset"]),
                Decimal(str(row.get("free", "0"))),
                Decimal(str(row.get("locked", "0"))),
            )
        )
    return parsed


def format_balances(rows: list[tuple[str, Decimal, Decimal]]) -> str:
    by_asset = {asset: (free, locked) for asset, free, locked in rows}
    ordered = list(SHOW_ALWAYS)
    ordered.extend(sorted(asset for asset in by_asset if asset not in SHOW_ALWAYS and sum(by_asset[asset]) != 0))
    lines = ["Binance play account (read only)"]
    for asset in ordered:
        free, locked = by_asset.get(asset, (Decimal(0), Decimal(0)))
        if asset not in SHOW_ALWAYS and free == 0 and locked == 0:
            continue
        lines.append(f"{asset}  free {free}  locked {locked}")
    return "\n".join(lines)

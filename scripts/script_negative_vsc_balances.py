"""Find VSC Liability accounts with a negative HIVE, HBD, or sats balance.

Read-only. Connects with the configured database user and does not call
``DBConn.setup_database`` (that path inserts a startup document and may
create indexes).

Customer accounts are every ``VSC Liability`` sub except the server,
treasury, funding, and exchange accounts named in the config, ``v4vapp*``
accounts listed in ``watch_users``, and the ledger clearing subs
``OpeningBalance``, ``keepsats``, and ``v4vapp.sus``.

Balances use the same signed amounts as the admin users list
(``debit_amount_signed`` / ``credit_amount_signed``). HIVE and HBD are
rounded to 0.001. Sats are msats / 1000, truncated toward zero, which is
how ``LedgerAccountDetails.sats`` is derived. A negative msats balance that
rounds to 0 sats is still reported.

Usage:
    uv run python scripts/script_negative_vsc_balances.py
    uv run python scripts/script_negative_vsc_balances.py -c production.fromhome.config.yaml

Exit status is 1 when any customer account is negative, otherwise 0.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import defaultdict
from datetime import datetime
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from typing import Any

from pymongo import AsyncMongoClient
from pymongo.read_preferences import ReadPreference

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.database.db_pymongo import DBConn
from v4vapp_backend_v2.database.db_tools import convert_decimal128_to_decimal

ACCOUNT_NAME = "VSC Liability"
CLEARING_SUBS = frozenset({"OpeningBalance", "keepsats", "v4vapp.sus"})
HIVE_QUANTUM = Decimal("0.001")


def system_subs() -> set[str]:
    """Operator and clearing subs that are not customer balances."""
    hive = InternalConfig().config.hive_config
    names = set(CLEARING_SUBS)
    names.update(hive.server_account_names)
    names.update(hive.treasury_account_names)
    names.update(hive.funding_account_names)
    names.update(hive.exchange_account_names)
    names.update(name for name in hive.watch_users if name.startswith("v4vapp"))
    return names


def balance_pipeline() -> list[dict[str, Any]]:
    """Sum native signed amounts for each VSC Liability sub and unit.

    ``debit.name`` and ``credit.name`` are indexed, so the opening ``$or``
    can use ``debit_name`` and ``credit_name``. Reversed rows are excluded,
    matching ``all_account_balances_summary_pipeline``.
    """
    return [
        {
            "$match": {
                "reversed": {"$exists": False},
                "$or": [
                    {"debit.name": ACCOUNT_NAME},
                    {"credit.name": ACCOUNT_NAME},
                ],
            }
        },
        {
            "$project": {
                "_id": 0,
                "sides": {
                    "$concatArrays": [
                        {
                            "$cond": [
                                {"$eq": ["$debit.name", ACCOUNT_NAME]},
                                [
                                    {
                                        "sub": "$debit.sub",
                                        "unit": "$debit_unit",
                                        "amount": "$debit_amount_signed",
                                        "timestamp": "$timestamp",
                                    }
                                ],
                                [],
                            ]
                        },
                        {
                            "$cond": [
                                {"$eq": ["$credit.name", ACCOUNT_NAME]},
                                [
                                    {
                                        "sub": "$credit.sub",
                                        "unit": "$credit_unit",
                                        "amount": "$credit_amount_signed",
                                        "timestamp": "$timestamp",
                                    }
                                ],
                                [],
                            ]
                        },
                    ]
                },
            }
        },
        {"$unwind": "$sides"},
        {
            "$group": {
                "_id": {"sub": "$sides.sub", "unit": "$sides.unit"},
                "total_amount": {"$sum": "$sides.amount"},
                "count": {"$sum": 1},
                "max_timestamp": {"$max": "$sides.timestamp"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "sub": "$_id.sub",
                "unit": "$_id.unit",
                "total_amount": 1,
                "count": 1,
                "max_timestamp": 1,
            }
        },
    ]


def as_decimal(value: Any) -> Decimal:
    converted = convert_decimal128_to_decimal(value)
    if converted is None:
        return Decimal(0)
    return Decimal(str(converted))


def quantize_hive(value: Decimal) -> Decimal:
    rounded = value.quantize(HIVE_QUANTUM, rounding=ROUND_HALF_UP)
    # Decimal keeps a signed zero, which prints as -0.000.
    if rounded == 0:
        return Decimal(0)
    return rounded


def sats_from_msats(msats: Decimal) -> Decimal:
    """Match ``LedgerAccountDetails``: msats / 1000, toward zero."""
    return (msats / Decimal(1000)).quantize(Decimal(1), rounding=ROUND_DOWN)


class SubBalance:
    def __init__(self, sub: str) -> None:
        self.sub = sub or "(blank)"
        self.units: dict[str, Decimal] = defaultdict(lambda: Decimal(0))
        self.count = 0
        self.last: datetime | None = None

    def add(self, unit: str, amount: Decimal, count: int, last: datetime | None) -> None:
        self.units[unit.lower()] += amount
        self.count += count
        if last is not None and (self.last is None or last > self.last):
            self.last = last

    @property
    def hive(self) -> Decimal:
        return quantize_hive(self.units.get("hive", Decimal(0)))

    @property
    def hbd(self) -> Decimal:
        return quantize_hive(self.units.get("hbd", Decimal(0)))

    @property
    def msats(self) -> Decimal:
        return self.units.get("msats", Decimal(0))

    @property
    def sats(self) -> Decimal:
        return sats_from_msats(self.msats) + self.units.get("sats", Decimal(0))

    @property
    def negative_units(self) -> list[str]:
        found: list[str] = []
        if self.hive < 0:
            found.append("HIVE")
        if self.hbd < 0:
            found.append("HBD")
        if self.sats < 0 or self.msats < 0:
            found.append("sats")
        return found


def group_rows(rows: list[dict[str, Any]]) -> dict[str, SubBalance]:
    grouped: dict[str, SubBalance] = {}
    for row in rows:
        sub = str(row.get("sub") or "")
        balance = grouped.get(sub)
        if balance is None:
            balance = SubBalance(sub)
            grouped[sub] = balance
        last = row.get("max_timestamp")
        if not isinstance(last, datetime):
            last = None
        balance.add(
            unit=str(row.get("unit") or ""),
            amount=as_decimal(row.get("total_amount")),
            count=int(row.get("count") or 0),
            last=last,
        )
    return grouped


def format_table(rows: list[SubBalance]) -> str:
    header = (
        f"{'account':<18} {'HIVE':>14} {'HBD':>14} {'sats':>14} {'msats':>16}  "
        f"{'negative':<12} {'last':<20} entries"
    )
    lines = [header, "-" * len(header)]
    for row in rows:
        last = row.last.strftime("%Y-%m-%d %H:%M") if row.last else ""
        lines.append(
            f"{row.sub:<18} {row.hive:>14,.3f} {row.hbd:>14,.3f} "
            f"{row.sats:>14,.0f} {row.msats:>16,.0f}  "
            f"{','.join(row.negative_units):<12} {last:<20} {row.count}"
        )
    return "\n".join(lines)


def sort_key(row: SubBalance) -> tuple[Decimal, Decimal, Decimal, str]:
    return (row.sats, row.hive, row.hbd, row.sub)


async def connect_readonly() -> AsyncMongoClient:
    """Open the configured database as the application user. No admin setup."""
    db_conn = DBConn()
    client: AsyncMongoClient = AsyncMongoClient(
        db_conn.uri,
        tz_aware=True,
        appName="script_negative_vsc_balances",
        serverSelectionTimeoutMS=30_000,
    )
    await client.admin.command("ping")
    InternalConfig.db_client = client
    InternalConfig.db = client[db_conn.db_name]
    return client


async def load_balances() -> list[dict[str, Any]]:
    collection = InternalConfig.db["ledger"].with_options(
        read_preference=ReadPreference.SECONDARY_PREFERRED
    )
    cursor = await collection.aggregate(balance_pipeline(), allowDiskUse=True)
    rows = await cursor.to_list()
    converted = convert_decimal128_to_decimal(rows)
    if not isinstance(converted, list):
        raise TypeError("Balance aggregation did not return a list")
    return converted


async def run(config_filename: str) -> int:
    InternalConfig(config_filename=config_filename)
    client = await connect_readonly()
    try:
        db_name = DBConn().db_name
        print(
            f"Scanning {ACCOUNT_NAME} on {db_name} ({config_filename}), secondary preferred…",
            flush=True,
        )
        grouped = group_rows(await load_balances())
    finally:
        await client.close()

    skipped = system_subs()
    customers = [row for sub, row in grouped.items() if sub not in skipped]
    systems = [row for sub, row in grouped.items() if sub in skipped]
    negative_customers = [row for row in customers if row.negative_units]
    negative_systems = [row for row in systems if row.negative_units]
    negative_customers.sort(key=sort_key)
    negative_systems.sort(key=sort_key)

    present_system = sorted(sub for sub in skipped if sub in grouped)
    print()
    print(f"Database: {db_name}")
    print(f"VSC Liability subs: {len(grouped)}")
    print(f"Customer subs: {len(customers)}")
    print(f"Non-customer subs present: {', '.join(present_system) or '(none)'}")
    print()
    print(
        f"Customer accounts with a negative HIVE, HBD, or sats balance: {len(negative_customers)}"
    )
    if negative_customers:
        print(format_table(negative_customers))
    else:
        print("None.")

    print()
    print(f"Non-customer subs with a negative balance: {len(negative_systems)}")
    if negative_systems:
        print(format_table(negative_systems))
    else:
        print("None.")

    return 1 if negative_customers else 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "List VSC Liability customer accounts with a negative HIVE, HBD, or sats balance."
        )
    )
    parser.add_argument(
        "-c",
        "--config",
        default="production.fromhome.config.yaml",
        help="Config under config/ (default: production.fromhome.config.yaml)",
    )
    args = parser.parse_args()
    status = asyncio.run(run(args.config))
    raise SystemExit(status)


if __name__ == "__main__":
    main()

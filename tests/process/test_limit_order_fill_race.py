"""Escrow reversal when a Hive fill is booked before its limit_order_create.

Real and virtual ops in one transaction are numbered independently, so a
split order can be created at real index 1 and completed at a later virtual
index. db-monitor can also run the fill before the create. The escrow row
must be saved already reversed when that completed fill is already in the
ledger, and a later completing fill must still find the escrow by order id.
A partial fill must not reverse the whole escrow.
"""

import logging
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_base_extras import OpRealm
from v4vapp_backend_v2.hive_models.op_fill_order import FillOrder
from v4vapp_backend_v2.hive_models.op_limit_order_create import LimitOrderCreate
from v4vapp_backend_v2.process import process_orders
from v4vapp_backend_v2.process.process_orders import process_create_fill_order_op

BLOCK = 112743903
TRX = "08f80aad26dde34103c18dedafb6f0d3c9942ad3"
SERVER = "v4vapp"
ORDER_ID = 2270308966
HBD = {"nai": "@@000000013", "precision": 3}
HIVE = {"nai": "@@000000021", "precision": 3}
WHEN = datetime(2026, 12, 22, 10, 19, 33, tzinfo=UTC)


class _Server:
    server_id = SERVER


class _Create(LimitOrderCreate):
    @property
    def log_extra(self) -> dict:
        return {}


class _Fill(FillOrder):
    @property
    def log_extra(self) -> dict:
        return {}

    @property
    def log_str(self) -> str:
        return "fill"


class _Find:
    def __init__(self, doc):
        self.doc = doc
        self.calls = []

    async def find_one(self, filter, projection=None, **kwargs):
        self.calls.append(filter)
        return self.doc


def _amount(raw: str, asset: dict) -> AmountPyd:
    return AmountPyd(amount=raw, **asset)


def _conv() -> CryptoConv:
    return CryptoConv(hive=Decimal("2491.770"), hbd=Decimal("81.299"))


def _create() -> _Create:
    return _Create.model_construct(
        realm=OpRealm.REAL,
        trx_id=TRX,
        op_in_trx=1,
        op_type="limit_order_create",
        block_num=BLOCK,
        trx_num=0,
        timestamp=WHEN,
        amount_to_sell=_amount("81299", HBD),
        min_to_receive=_amount("2467111", HIVE),
        expiration=WHEN,
        fill_or_kill=False,
        orderid=ORDER_ID,
        owner=SERVER,
        cust_id=SERVER,
        conv=_conv(),
    )


def _fill(**overrides) -> _Fill:
    data = {
        "realm": OpRealm.VIRTUAL,
        "trx_id": TRX,
        "op_in_trx": 1,
        "op_type": "fill_order",
        "block_num": BLOCK,
        "trx_num": 0,
        "timestamp": WHEN,
        "current_orderid": ORDER_ID,
        "current_owner": SERVER,
        "current_pays": _amount("81299", HBD),
        "open_orderid": 2408278126,
        "open_owner": "konvik-hbd",
        "open_pays": _amount("2491770", HIVE),
        "debit_conv": _conv(),
        "credit_conv": _conv(),
        "cust_id": SERVER,
        "completed_order": True,
    }
    data.update(overrides)
    return _Fill.model_construct(**data)


def _hive_fill(op_in_trx: int) -> dict:
    return {"block_num": BLOCK, "trx_id": TRX, "op_in_trx": op_in_trx}


def _completed_fill_query() -> dict:
    return {
        "realm": "virtual",
        "type": "fill_order",
        "completed_order": True,
        "$and": [
            {
                "$or": [
                    {"current_orderid": ORDER_ID, "current_owner": SERVER},
                    {"open_orderid": ORDER_ID, "open_owner": SERVER},
                ]
            },
            {
                "$or": [
                    {"trx_id": TRX},
                    {"block_num": {"$gt": BLOCK}},
                    {"block_num": BLOCK, "trx_num": {"$gt": 0}},
                ]
            },
        ],
    }


def _escrow_doc() -> dict:
    return {
        "short_id": "3903_08f80a_1",
        "group_id": "escrow",
        "op_type": "limit_order_create",
        "ledger_type": "limit_or",
        "description": f"Orderid: {ORDER_ID} selling 81.299HBD for at least 2467.111 HIVE",
    }


def _escrow_query(order_id: int = ORDER_ID) -> dict:
    return {
        "ledger_type": "limit_or",
        "op_type": "limit_order_create",
        "reversed": {"$exists": False},
        "description": {"$regex": f"^Orderid: {order_id} selling"},
    }


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(process_orders, "InternalConfig", lambda: _Server())


class _Saved(list):
    def __init__(self):
        super().__init__()
        self.kwargs = []


@pytest.fixture
def saved(monkeypatch):
    rows = _Saved()

    async def _save(self, *args, **kwargs):
        rows.append(self)
        rows.kwargs.append(kwargs)

    monkeypatch.setattr(LedgerEntry, "save", _save)
    return rows


def _patch_lookups(monkeypatch, ledger_doc, hive_doc):
    ledger = _Find(ledger_doc)
    hive = _Find(hive_doc)
    monkeypatch.setattr(LedgerEntry, "collection", classmethod(lambda cls: ledger))
    monkeypatch.setattr(LimitOrderCreate, "collection", classmethod(lambda cls: hive))
    return ledger, hive


def _patch_fill_lookup(monkeypatch, create_op, escrow_doc=None):
    async def _missing(cls, short_id, op_type):
        return None

    ledger = _Find(escrow_doc)
    hive = _Find(create_op)
    monkeypatch.setattr(LedgerEntry, "load_one_by_op_type", classmethod(_missing))
    monkeypatch.setattr(LimitOrderCreate, "check_hive_open_orders", classmethod(lambda cls: []))
    monkeypatch.setattr(FillOrder, "collection", classmethod(lambda cls: hive))
    monkeypatch.setattr(LedgerEntry, "collection", classmethod(lambda cls: ledger))
    return hive, ledger


def _reversed_saves(saved):
    return [row for row, kwargs in zip(saved, saved.kwargs) if kwargs.get("reverse")]


async def test_create_after_completed_fill_saves_escrow_reversed(monkeypatch, server, saved):
    # set_reversed logs the ledger dump, and CryptoConv.in_limits reads V4VConfig.
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    ledger, hive = _patch_lookups(monkeypatch, {"_id": "fill"}, _hive_fill(1))

    entries = await process_create_fill_order_op(_create())

    assert len(entries) == 1
    assert entries[0].reversed is not None
    assert entries[0].ledger_type.value == "limit_or"
    assert entries[0].debit_amount == Decimal("81.299")
    assert entries[0] in saved
    assert hive.calls == [_completed_fill_query()]
    assert ledger.calls == [{"short_id": "3903_08f80a_1", "op_type": "fill_order"}]


async def test_create_after_later_virtual_fill_saves_escrow_reversed(monkeypatch, server, saved):
    """Order 952417691 in the sell fixture completes at virtual op 12, not real op 1."""
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    ledger, hive = _patch_lookups(monkeypatch, {"_id": "fill"}, _hive_fill(12))

    entries = await process_create_fill_order_op(_create())

    assert entries[0].reversed is not None
    assert hive.calls == [_completed_fill_query()]
    assert ledger.calls == [{"short_id": "3903_08f80a_12", "op_type": "fill_order"}]


async def test_create_after_later_block_fill_saves_escrow_reversed(monkeypatch, server, saved):
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    later_trx = "abcdef1234567890abcdef1234567890abcdef12"
    ledger, hive = _patch_lookups(
        monkeypatch,
        {"_id": "fill"},
        {"block_num": BLOCK + 3, "trx_id": later_trx, "op_in_trx": 1},
    )

    entries = await process_create_fill_order_op(_create())

    assert entries[0].reversed is not None
    assert hive.calls == [_completed_fill_query()]
    assert ledger.calls == [{"short_id": "3906_abcdef_1", "op_type": "fill_order"}]


async def test_create_without_a_booked_fill_stays_open(monkeypatch, server, saved):
    ledger, hive = _patch_lookups(monkeypatch, {"_id": "fill"}, None)

    entries = await process_create_fill_order_op(_create())

    assert len(entries) == 1
    assert entries[0].reversed is None
    assert hive.calls == [_completed_fill_query()]
    assert ledger.calls == []


async def test_completed_fill_without_its_ledger_row_stays_open(monkeypatch, server, saved):
    ledger, hive = _patch_lookups(monkeypatch, None, _hive_fill(12))

    entries = await process_create_fill_order_op(_create())

    assert entries[0].reversed is None
    assert hive.calls == [_completed_fill_query()]
    assert ledger.calls == [{"short_id": "3903_08f80a_12", "op_type": "fill_order"}]


async def test_fill_warns_when_its_create_has_no_escrow_row(monkeypatch, server, saved, caplog):
    hive, ledger = _patch_fill_lookup(monkeypatch, {"_id": "create"})
    caplog.set_level(logging.WARNING, logger="backend")

    entries = await process_create_fill_order_op(_fill())

    assert len(entries) == 1
    assert entries[0].ledger_type.value == "fill_or_n"
    assert "No LimitOrderCreate ledger entry to reverse" in caplog.text
    assert "3903_08f80a_1" in caplog.text
    assert str(ORDER_ID) in caplog.text
    assert ledger.calls == [_escrow_query()]
    assert hive.calls == [
        {
            "type": "limit_order_create",
            "realm": "real",
            "orderid": ORDER_ID,
            "owner": {"$in": [SERVER]},
        }
    ]


async def test_fill_of_another_order_does_not_warn(monkeypatch, server, saved, caplog):
    """Our fill, but hive has no limit_order_create for that order id."""
    hive, ledger = _patch_fill_lookup(monkeypatch, None)
    caplog.set_level(logging.WARNING, logger="backend")

    entries = await process_create_fill_order_op(_fill())

    assert len(entries) == 1
    assert "No LimitOrderCreate ledger entry to reverse" not in caplog.text
    assert ledger.calls == [_escrow_query()]
    assert hive.calls


async def test_completing_fill_at_another_index_reverses_the_escrow(monkeypatch, server, saved):
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    hive, ledger = _patch_fill_lookup(monkeypatch, {"_id": "create"}, _escrow_doc())

    await process_create_fill_order_op(_fill(op_in_trx=12))

    reversed_rows = _reversed_saves(saved)
    assert len(reversed_rows) == 1
    assert reversed_rows[0].op_type == "limit_order_create"
    assert reversed_rows[0].short_id == "3903_08f80a_1"
    assert ledger.calls == [_escrow_query()]
    assert hive.calls == []


async def test_partial_fill_does_not_reverse_by_order_id(monkeypatch, server, saved):
    hive, ledger = _patch_fill_lookup(monkeypatch, {"_id": "create"}, _escrow_doc())

    await process_create_fill_order_op(_fill(op_in_trx=5, completed_order=False))

    assert _reversed_saves(saved) == []
    assert ledger.calls == []
    assert hive.calls == []


async def test_resting_fill_reverses_by_open_order_id(monkeypatch, server, saved):
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    hive, ledger = _patch_fill_lookup(monkeypatch, {"_id": "create"}, _escrow_doc())

    await process_create_fill_order_op(
        _fill(
            op_in_trx=1,
            current_orderid=0,
            current_owner="nmp-bot4",
            open_orderid=ORDER_ID,
            open_owner=SERVER,
        )
    )

    reversed_rows = _reversed_saves(saved)
    assert len(reversed_rows) == 1
    assert reversed_rows[0].short_id == "3903_08f80a_1"
    assert ledger.calls == [_escrow_query(ORDER_ID)]
    assert hive.calls == []

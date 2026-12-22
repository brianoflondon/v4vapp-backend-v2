"""Escrow reversal when a Hive fill is booked before its limit_order_create.

The real create and the virtual fill share a short id. db-monitor can run the
fill first. The fill then finds no escrow row to reverse. The create must save
that row already reversed when the completed fill is already in the ledger.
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

    async def find_one(self, filter, projection=None):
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
        orderid=2270308966,
        owner=SERVER,
        cust_id=SERVER,
        conv=_conv(),
    )


def _fill() -> _Fill:
    return _Fill.model_construct(
        realm=OpRealm.VIRTUAL,
        trx_id=TRX,
        op_in_trx=1,
        op_type="fill_order",
        block_num=BLOCK,
        trx_num=0,
        timestamp=WHEN,
        current_orderid=2270308966,
        current_owner=SERVER,
        current_pays=_amount("81299", HBD),
        open_orderid=2408278126,
        open_owner="konvik-hbd",
        open_pays=_amount("2491770", HIVE),
        debit_conv=_conv(),
        credit_conv=_conv(),
        cust_id=SERVER,
        completed_order=True,
    )


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(process_orders, "InternalConfig", lambda: _Server())


@pytest.fixture
def saved(monkeypatch):
    rows = []

    async def _save(self, *args, **kwargs):
        rows.append(self)

    monkeypatch.setattr(LedgerEntry, "save", _save)
    return rows


def _patch_lookups(monkeypatch, ledger_doc, hive_doc):
    ledger = _Find(ledger_doc)
    hive = _Find(hive_doc)
    monkeypatch.setattr(LedgerEntry, "collection", classmethod(lambda cls: ledger))
    monkeypatch.setattr(LimitOrderCreate, "collection", classmethod(lambda cls: hive))
    return ledger, hive


async def test_create_after_completed_fill_saves_escrow_reversed(monkeypatch, server, saved):
    # set_reversed logs the ledger dump, and CryptoConv.in_limits reads V4VConfig.
    monkeypatch.setattr(CryptoConv, "limit_test", lambda self: True)
    ledger, hive = _patch_lookups(monkeypatch, {"_id": "fill"}, {"_id": "op"})

    entries = await process_create_fill_order_op(_create())

    assert len(entries) == 1
    assert entries[0].reversed is not None
    assert entries[0].ledger_type.value == "limit_or"
    assert entries[0].debit_amount == Decimal("81.299")
    assert entries[0] in saved
    assert ledger.calls == [{"short_id": "3903_08f80a_1", "op_type": "fill_order"}]
    assert hive.calls == [
        {
            "block_num": BLOCK,
            "trx_id": TRX,
            "op_in_trx": 1,
            "realm": "virtual",
            "type": "fill_order",
            "completed_order": True,
        }
    ]


async def test_create_without_a_booked_fill_stays_open(monkeypatch, server, saved):
    ledger, hive = _patch_lookups(monkeypatch, None, {"_id": "op"})

    entries = await process_create_fill_order_op(_create())

    assert len(entries) == 1
    assert entries[0].reversed is None
    assert hive.calls == []
    assert ledger.calls


async def test_partial_fill_does_not_reverse_the_escrow(monkeypatch, server, saved):
    _patch_lookups(monkeypatch, {"_id": "fill"}, None)

    entries = await process_create_fill_order_op(_create())

    assert entries[0].reversed is None


def _patch_fill_lookup(monkeypatch, create_op):
    async def _missing(cls, short_id, op_type):
        return None

    monkeypatch.setattr(LedgerEntry, "load_one_by_op_type", classmethod(_missing))
    monkeypatch.setattr(LimitOrderCreate, "check_hive_open_orders", classmethod(lambda cls: []))
    monkeypatch.setattr(FillOrder, "collection", classmethod(lambda cls: _Find(create_op)))


async def test_fill_warns_when_its_create_has_no_escrow_row(monkeypatch, server, saved, caplog):
    _patch_fill_lookup(monkeypatch, {"_id": "create"})
    caplog.set_level(logging.WARNING, logger="backend")

    entries = await process_create_fill_order_op(_fill())

    assert len(entries) == 1
    assert entries[0].ledger_type.value == "fill_or_n"
    assert "No LimitOrderCreate ledger entry to reverse" in caplog.text
    assert "3903_08f80a_1" in caplog.text


async def test_fill_of_another_order_does_not_warn(monkeypatch, server, saved, caplog):
    _patch_fill_lookup(monkeypatch, None)
    caplog.set_level(logging.WARNING, logger="backend")

    entries = await process_create_fill_order_op(_fill())

    assert len(entries) == 1
    assert "No LimitOrderCreate ledger entry to reverse" not in caplog.text

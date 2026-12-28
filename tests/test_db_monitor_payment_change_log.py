"""Payments change-stream logs must stay under Vector's JSON line limit.

``_consume_change_stream`` used to log the raw MongoDB change. On a long
Lightning payment the ``htlcs`` array alone was 167 KB of a 170 KB line.
The log copy compacts those attempts. Processing still receives the original
event, and the stored document is not rewritten.
"""

import asyncio
import json
import logging
from typing import Any

import pytest

import db_monitor
from db_monitor import ResumeToken
from v4vapp_backend_v2.config.mylogger import MyJSONFormatter
from v4vapp_backend_v2.process.processing_pause import reset_processing_pause_for_tests

PAYMENT_HASH = "ab" * 32
GROUP_ID = "pay-group-1"
SHORT_ID = "pay-sho"
CUST_ID = "hive:alice"
SUCCEEDED_CHANNEL = "773311223344556677"
FAILURE_CHANNEL = "555000111222333444"
FAILURE_CODE = "TEMPORARY_CHANNEL_FAILURE"
BLOB = "NOT_FOR_LOG_" + ("ab" * 500)
HTLC_COUNT = 65
# 100 KB is the old Vector line limit. The compacted line stays well under it.
MAX_LOG_LINE_BYTES = 50_000
PRESERVED_FIELDS = (
    "route",
    "route_str",
    "conv",
    "fee_conv",
    "custom_records",
    "short_id",
    "cust_id",
    "group_id",
    "payment_hash",
    "status",
    "value",
    "value_sat",
    "value_msat",
    "fee",
    "fee_sat",
    "fee_msat",
)


@pytest.fixture(autouse=True)
def _reset_pause_and_shutdown():
    reset_processing_pause_for_tests()
    db_monitor.shutdown_event.clear()
    yield
    reset_processing_pause_for_tests()
    db_monitor.shutdown_event.clear()


class _Stream:
    def __init__(self, changes: list[dict[str, Any]]):
        self._changes = list(changes)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def close(self):
        self._changes.clear()

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._changes:
            raise StopAsyncIteration
        return self._changes.pop(0)


class _Collection:
    def __init__(self, changes: list[dict[str, Any]]):
        self.changes = changes

    async def watch(self, **kwargs):
        return _Stream(self.changes)


class _DB:
    def __init__(self, collection: _Collection):
        self._col = collection

    def __getitem__(self, name: str) -> _Collection:
        return self._col


class _Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records: list[logging.LogRecord] = []
        self.lines: list[str] = []
        self.setFormatter(MyJSONFormatter())

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.lines.append(self.format(record))


def _hop(chan_id: str, *, fat: bool) -> dict[str, Any]:
    hop: dict[str, Any] = {
        "chan_id": chan_id,
        "pub_key": "02" + "aa" * 32,
        "amt_to_forward_msat": "173000000",
        "expiry": 898808,
    }
    if fat:
        hop["custom_records"] = {"34349334": BLOB}
    return hop


def _failed_attempt(attempt_id: int) -> dict[str, Any]:
    return {
        "attempt_id": str(attempt_id),
        "status": "FAILED",
        "route": {
            "total_time_lock": 898808,
            "total_amt_msat": "173000000",
            "hops": [
                _hop("800082725764071425", fat=True),
                _hop(FAILURE_CHANNEL, fat=True),
                _hop("800099988877766655", fat=True),
            ],
        },
        "failure": {
            "code": FAILURE_CODE,
            "failure_source_index": 2,
            "channel_update": {
                "chan_id": FAILURE_CHANNEL,
                "signature": BLOB,
                "chain_hash": BLOB,
                "extra_opaque_data": BLOB,
            },
        },
    }


def _succeeded_attempt() -> dict[str, Any]:
    return {
        "attempt_id": "90085",
        "status": "SUCCEEDED",
        "route": {
            "total_time_lock": 898808,
            "total_amt_msat": "173000000",
            "total_fees_msat": "1500",
            "hops": [
                _hop(SUCCEEDED_CHANNEL, fat=False),
                _hop("800011122233344455", fat=False),
            ],
        },
    }


def _payments_change() -> dict[str, Any]:
    """Change-stream event whose ``htlcs`` array is larger than 100 KB."""
    htlcs = [_failed_attempt(attempt_id) for attempt_id in range(1, HTLC_COUNT)]
    htlcs.append(_succeeded_attempt())
    assert len(htlcs) == HTLC_COUNT
    return {
        "_id": {"_data": "payments-change-1"},
        "operationType": "insert",
        "ns": {"db": "v4vapp", "coll": "payments"},
        "fullDocument": {
            "payment_hash": PAYMENT_HASH,
            "group_id": GROUP_ID,
            "short_id": SHORT_ID,
            "cust_id": CUST_ID,
            "status": "SUCCEEDED",
            "value": "173000",
            "value_sat": "173000",
            "value_msat": "173000000",
            "fee": "2",
            "fee_sat": "2",
            "fee_msat": "1500",
            "route": [
                {"alias": "v4vapp", "pub_key": "02aa"},
                {"alias": "ExamplePeer", "pub_key": "02bb"},
            ],
            "route_str": "v4vapp (12 ppm) -> ExamplePeer",
            "conv": {"sats": 173000, "hive": 1.23, "usd": 100.5},
            "fee_conv": {"sats": 2, "hive": 0.0001},
            "custom_records": {"cust_id": CUST_ID, "message": "podcast"},
            "htlcs": htlcs,
        },
    }


def test_change_for_log_leaves_other_collections_and_missing_documents_alone():
    invoice = {"fullDocument": {"htlcs": [{"chan_id": "1", "custom_records": {"1": BLOB}}]}}
    assert db_monitor.change_for_log(invoice, "invoices") is invoice

    missing = {"operationType": "delete", "fullDocument": None}
    assert db_monitor.change_for_log(missing, "payments") is missing


@pytest.mark.asyncio
async def test_payments_change_stream_log_compacts_sixty_htlcs(monkeypatch):
    change = _payments_change()
    original_htlcs = change["fullDocument"]["htlcs"]
    first_failure = original_htlcs[0]
    raw_line = json.dumps({"change": change}, default=str)
    assert len(raw_line.encode()) > 100_000

    collection = _Collection([change])
    monkeypatch.setattr(db_monitor.InternalConfig, "db", _DB(collection))
    monkeypatch.setattr(ResumeToken, "token", property(lambda self: {"_data": "resume"}))
    monkeypatch.setattr(ResumeToken, "set_token", lambda self, token_data: None)

    processed: list[tuple[Any, str]] = []

    async def fake_process_op(change, collection):
        processed.append((change, collection))

    monkeypatch.setattr(db_monitor, "process_op", fake_process_op)

    capture = _Capture()
    logger = db_monitor.logger
    previous_level = logger.level
    logger.setLevel(logging.INFO)
    logger.addHandler(capture)
    try:
        await db_monitor._consume_change_stream(
            collection_name="payments",
            pipeline=None,
            use_resume=True,
        )
        await asyncio.sleep(0)
    finally:
        logger.removeHandler(capture)
        logger.setLevel(previous_level)

    change_records = [
        record
        for record in capture.records
        if "Change detected in payments" in record.getMessage()
    ]
    assert len(change_records) == 1
    record = change_records[0]
    assert record.change is not change
    logged_document = record.change["fullDocument"]
    assert logged_document is not change["fullDocument"]

    line = next(line for line in capture.lines if "Change detected in payments" in line)
    assert len(line.encode()) < MAX_LOG_LINE_BYTES, len(line.encode())
    assert BLOB not in line
    assert SUCCEEDED_CHANNEL in line
    assert FAILURE_CODE in line
    assert FAILURE_CHANNEL in line

    payload = json.loads(line)
    logged = payload["change"]["fullDocument"]
    for key in PRESERVED_FIELDS:
        assert logged[key] == change["fullDocument"][key]
    assert logged["htlc_count"] == HTLC_COUNT
    assert len(logged["htlcs"]) == HTLC_COUNT

    failed = logged["htlcs"][0]
    assert failed["attempt_id"] == "1"
    assert failed["status"] == "FAILED"
    assert failed["channel_id"] == FAILURE_CHANNEL
    assert failed["failure"] == {"code": FAILURE_CODE, "failure_source_index": 2}
    assert "route" not in failed

    assert logged["htlcs"][-1]["status"] == "SUCCEEDED"
    assert logged["htlcs"][-1]["attempt_id"] == "90085"
    assert logged["htlcs"][-1]["route"]["hops"][0]["chan_id"] == SUCCEEDED_CHANNEL

    # The live event still has every attempt, including the blobs Vector must not see.
    assert processed == [(change, "payments")]
    assert processed[0][0] is change
    assert change["fullDocument"]["htlcs"] is original_htlcs
    assert change["fullDocument"]["htlcs"][0] is first_failure
    assert first_failure["failure"]["channel_update"]["extra_opaque_data"] == BLOB
    assert "htlc_count" not in change["fullDocument"]

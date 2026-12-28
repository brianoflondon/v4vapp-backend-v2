"""Log lines for a long in-flight Lightning payment stay small.

A 173,000 sat payment that retries for a long time accumulates hundreds of HTLC
attempts. Each attempt carries a route and, on failure, a channel update. Logging
the live payment dict makes one JSON line larger than 100 KB. The log copy must
shrink that line without changing the dict that is stored or validated.
"""

import copy
import json
from typing import Any

from v4vapp_backend_v2.lnd_grpc.payment_log import payment_dict_for_log
from v4vapp_backend_v2.models.payment_models import Payment

PAYMENT_HASH = "ab" * 32
SUCCEEDED_CHANNEL = "773311223344556677"
SUCCEEDED_AMOUNT_MSAT = "173000000"
INFLIGHT_CHANNEL = "424242424242424242"
INFLIGHT_EXPIRY = 901234
INFLIGHT_ATTEMPT = "200"
FAILURE_CHANNEL = "555000111222333444"
FAILURE_CODE = "TEMPORARY_CHANNEL_FAILURE"
FAILURE_HOP = "02" + "cd" * 32
FAILURE_SOURCE_INDEX = 2
SECOND_FAILURE_CHANNEL = "666000111222333444"
SECOND_FAILURE_CODE = "UNKNOWN_NEXT_PEER"
BLOB = "NOT_FOR_LOG_" + ("ab" * 400)
HTLC_COUNT = 400
# 100 KB is the JSON-line limit. This gate stays under that with room to spare.
MAX_LOG_LINE_BYTES = 80_000


def _hop(
    chan_id: str,
    pub_key: str,
    *,
    amount_msat: str = SUCCEEDED_AMOUNT_MSAT,
    expiry: int = 898808,
    fat: bool = False,
) -> dict[str, Any]:
    hop: dict[str, Any] = {
        "chan_id": chan_id,
        "chan_capacity": "5000000",
        "amt_to_forward": "173000",
        "amt_to_forward_msat": amount_msat,
        "expiry": expiry,
        "fee_msat": "1000",
        "pub_key": pub_key,
        "tlv_payload": True,
        "mpp_record": {
            "total_amt_msat": amount_msat,
            "payment_addr": "P9c/5e7PLSt+oVTElDnLSWwEE2fWhXqg8SvZjKk2Na0=",
        },
    }
    if fat:
        hop["custom_records"] = {"34349334": BLOB, "1818181818": BLOB}
    return hop


def _failed_attempt(
    attempt_id: int,
    *,
    code: str = "TEMPORARY_CHANNEL_FAILURE",
    channel_id: str = "800082725764071425",
    pub_key: str = "02" + "aa" * 32,
    source_index: int = 2,
) -> dict[str, Any]:
    return {
        "attempt_id": str(attempt_id),
        "status": "FAILED",
        "attempt_time_ns": "1748428258786537165",
        "resolve_time_ns": "1748428262997238271",
        "route": {
            "total_time_lock": 898808,
            "total_amt": "173000",
            "total_amt_msat": SUCCEEDED_AMOUNT_MSAT,
            "total_fees_msat": "2100",
            "hops": [
                _hop("800082725764071425", "02" + "11" * 32, fat=True),
                _hop(channel_id, pub_key, fat=True),
                _hop("800099988877766655", "02" + "22" * 32, fat=True),
            ],
        },
        "failure": {
            "code": code,
            "failure_source_index": source_index,
            "htlc_msat": SUCCEEDED_AMOUNT_MSAT,
            "height": 890000,
            "channel_update": {
                "chan_id": channel_id,
                "signature": BLOB,
                "chain_hash": BLOB,
                "extra_opaque_data": BLOB,
                "message_flags": 1,
                "channel_flags": 0,
                "time_lock_delta": 40,
                "htlc_minimum_msat": "1000",
                "fee_rate": 50,
            },
        },
    }


def _inflight_attempt() -> dict[str, Any]:
    return {
        "attempt_id": INFLIGHT_ATTEMPT,
        "status": "IN_FLIGHT",
        "attempt_time_ns": "1748428258786537165",
        "route": {
            "total_time_lock": INFLIGHT_EXPIRY,
            "total_amt_msat": SUCCEEDED_AMOUNT_MSAT,
            "hops": [
                _hop(
                    INFLIGHT_CHANNEL,
                    "02" + "ee" * 32,
                    amount_msat=SUCCEEDED_AMOUNT_MSAT,
                    expiry=INFLIGHT_EXPIRY,
                    fat=True,
                )
            ],
        },
    }


def _succeeded_attempt() -> dict[str, Any]:
    return {
        "attempt_id": "90085",
        "status": "SUCCEEDED",
        "attempt_time_ns": "1748428258786537165",
        "resolve_time_ns": "1748428262997238271",
        "preimage": "Z5DoYwgFuHJrpMEIs7u7MhE2Bqzoetp8VY0H2ct4H/g=",
        "route": {
            "total_time_lock": 898808,
            "total_amt": "173000",
            "total_amt_msat": SUCCEEDED_AMOUNT_MSAT,
            "total_fees_msat": "1500",
            "hops": [
                _hop(SUCCEEDED_CHANNEL, "02" + "ff" * 32, amount_msat=SUCCEEDED_AMOUNT_MSAT),
                _hop("800011122233344455", "02" + "99" * 32, amount_msat="172998000"),
            ],
        },
    }


def _long_running_payment() -> dict[str, Any]:
    """173,000 sat payment with hundreds of failed attempts and one settle."""
    htlcs: list[dict[str, Any]] = []
    for attempt_id in range(1, HTLC_COUNT):
        if attempt_id == int(INFLIGHT_ATTEMPT):
            htlcs.append(_inflight_attempt())
        elif attempt_id == 3:
            htlcs.append(
                _failed_attempt(
                    attempt_id,
                    code=FAILURE_CODE,
                    channel_id=FAILURE_CHANNEL,
                    pub_key=FAILURE_HOP,
                    source_index=FAILURE_SOURCE_INDEX,
                )
            )
        elif attempt_id == 4:
            htlcs.append(
                _failed_attempt(
                    attempt_id,
                    code=SECOND_FAILURE_CODE,
                    channel_id=SECOND_FAILURE_CHANNEL,
                    pub_key="02" + "ab" * 32,
                    source_index=1,
                )
            )
        else:
            htlcs.append(_failed_attempt(attempt_id, channel_id=f"8{attempt_id:017d}"))
    htlcs.append(_succeeded_attempt())
    assert len(htlcs) == HTLC_COUNT
    return {
        "payment_hash": PAYMENT_HASH,
        "value": "173000",
        "value_sat": "173000",
        "value_msat": SUCCEEDED_AMOUNT_MSAT,
        "fee_sat": "2",
        "fee_msat": "1500",
        "creation_date": "1748428258",
        "creation_time_ns": "1748428258724745783",
        "payment_request": "lnbc1730000n1" + ("p" * 280),
        "status": "SUCCEEDED",
        "failure_reason": "FAILURE_REASON_NONE",
        "payment_index": "74474",
        "payment_preimage": "6790e8630805b8726ba4c108b3bbbb32113606ace87ada7c558d07d9cb781ff8",
        "first_hop_custom_records": {"34349334": "keep-me"},
        "htlcs": htlcs,
    }


def _json_log_line(payment: dict[str, Any]) -> str:
    """Same json.dumps MyJSONFormatter uses for one payment_report line."""
    payload = {
        "level": "INFO",
        "human_time": "12:00:00.000 Sun 28 Dec",
        "message": (
            "⚡ Payment: 74474 amount:    173,000 sat dest: ExamplePeer "
            f"pre_image:  in flight: 2 hours 12:00:00 status: SUCCEEDED {PAYMENT_HASH}"
        ),
        "timestamp": "2026-12-28T12:00:00+00:00",
        "logger": "lnd_monitor_v2",
        "module": "lnd_monitor_v2",
        "function": "payment_report",
        "line": 888,
        "thread_name": "MainThread",
        "payment": payment,
    }
    return json.dumps(payload, default=str)


def test_long_running_payment_log_line_stays_under_100kb():
    payment = _long_running_payment()
    before = copy.deepcopy(payment)
    htlcs_list = payment["htlcs"]
    first_failure = payment["htlcs"][0]

    summary = payment_dict_for_log(payment)
    before_line = _json_log_line(payment)
    after_line = _json_log_line(summary)
    before_size = len(before_line.encode())
    after_size = len(after_line.encode())
    print(f"payment log json bytes before={before_size} after={after_size}")

    assert payment == before
    assert payment["htlcs"] is htlcs_list
    assert payment["htlcs"][0] is first_failure
    assert before_size > 100_000
    assert after_size < MAX_LOG_LINE_BYTES, f"before={before_size} after={after_size}"
    assert summary["htlc_count"] == HTLC_COUNT
    assert len(summary["htlcs"]) == HTLC_COUNT
    assert summary["htlcs"][-1] == before["htlcs"][-1]
    assert summary["htlcs"][-1] is not payment["htlcs"][-1]

    for key in (
        "payment_hash",
        "value",
        "value_sat",
        "value_msat",
        "fee_sat",
        "fee_msat",
        "creation_date",
        "creation_time_ns",
        "payment_request",
        "status",
        "failure_reason",
        "payment_index",
        "payment_preimage",
    ):
        assert summary[key] == payment[key]

    summary["value_sat"] = "1"
    summary["first_hop_custom_records"]["34349334"] = "changed"
    summary["htlcs"][-1]["route"]["hops"][0]["chan_id"] = "mutated"
    assert payment["value_sat"] == "173000"
    assert payment["first_hop_custom_records"]["34349334"] == "keep-me"
    assert payment["htlcs"][-1]["route"]["hops"][0]["chan_id"] == SUCCEEDED_CHANNEL

    assert summary["htlcs"][-1]["status"] == "SUCCEEDED"
    assert SUCCEEDED_CHANNEL in after_line
    assert SUCCEEDED_AMOUNT_MSAT in after_line

    inflight = next(
        item for item in summary["htlcs"] if item.get("attempt_id") == INFLIGHT_ATTEMPT
    )
    assert inflight == {
        "status": "IN_FLIGHT",
        "attempt_id": INFLIGHT_ATTEMPT,
        "channel_id": INFLIGHT_CHANNEL,
        "amount_msat": SUCCEEDED_AMOUNT_MSAT,
        "expiry_height": INFLIGHT_EXPIRY,
    }

    failure = next(item for item in summary["htlcs"] if item.get("attempt_id") == "3")
    assert failure["status"] == "FAILED"
    assert failure["channel_id"] == FAILURE_CHANNEL
    assert failure["failure"]["code"] == FAILURE_CODE
    assert failure["failure"]["failure_source_index"] == FAILURE_SOURCE_INDEX
    assert "hop_pub_key" not in failure["failure"]
    assert "channel_update" not in failure
    assert "route" not in failure

    second = next(item for item in summary["htlcs"] if item.get("attempt_id") == "4")
    assert second["failure"]["code"] == SECOND_FAILURE_CODE
    assert second["channel_id"] == SECOND_FAILURE_CHANNEL

    assert SUCCEEDED_CHANNEL in after_line
    assert SUCCEEDED_AMOUNT_MSAT in after_line
    assert FAILURE_CODE in after_line
    assert FAILURE_CHANNEL in after_line
    assert FAILURE_HOP not in after_line
    assert BLOB in before_line
    assert BLOB not in after_line


def test_final_inflight_htlc_stays_full_when_nothing_succeeded():
    final_route = {"hops": [{"chan_id": "42", "pub_key": "02ff", "custom_records": {"k": "full"}}]}
    payment = {
        "payment_hash": PAYMENT_HASH,
        "status": "IN_FLIGHT",
        "value_sat": "173000",
        "htlcs": [
            {
                "attempt_id": "1",
                "status": "FAILED",
                "route": {"hops": [{"chan_id": "111", "pub_key": "02aa", "expiry": 10}]},
                "failure": {"code": "FEE_INSUFFICIENT", "failure_source_index": 1},
            },
            {"attempt_id": "2", "status": "IN_FLIGHT", "route": final_route},
        ],
    }
    original_final = copy.deepcopy(payment["htlcs"][1])

    summary = payment_dict_for_log(payment)

    assert summary["htlc_count"] == 2
    assert "route" not in summary["htlcs"][0]
    assert summary["htlcs"][0]["failure"]["code"] == "FEE_INSUFFICIENT"
    assert summary["htlcs"][0]["channel_id"] == "111"
    assert summary["htlcs"][1] == original_final
    assert payment["htlcs"][1] == original_final


def test_failing_hop_comes_from_source_index_without_channel_update():
    payment = {
        "payment_hash": PAYMENT_HASH,
        "htlcs": [
            {
                "attempt_id": "7",
                "status": "FAILED",
                "route": {
                    "hops": [
                        {
                            "chan_id": "111",
                            "pub_key": "02aa",
                            "expiry": 1,
                            "amt_to_forward_msat": "5",
                        },
                        {
                            "chan_id": "222",
                            "pub_key": "02bb",
                            "expiry": 2,
                            "amt_to_forward_msat": "4",
                        },
                    ]
                },
                "failure": {"code": "UNKNOWN_NEXT_PEER", "failure_source_index": 2},
            }
        ],
    }

    summary = payment_dict_for_log(payment)

    # The final attempt is kept in full because it is the last HTLC.
    assert summary["htlcs"][0]["route"]["hops"][1]["chan_id"] == "222"
    assert summary["htlcs"][0]["failure"]["code"] == "UNKNOWN_NEXT_PEER"


def test_non_final_failure_uses_source_hop_when_update_has_no_channel():
    payment = {
        "payment_hash": PAYMENT_HASH,
        "htlcs": [
            {
                "attempt_id": "7",
                "status": "FAILED",
                "route": {
                    "hops": [
                        {"chan_id": "111", "pub_key": "02aa"},
                        {"chan_id": "222", "pub_key": "02bb"},
                    ]
                },
                "failure": {"code": "UNKNOWN_NEXT_PEER", "failure_source_index": 2},
            },
            {"attempt_id": "8", "status": "SUCCEEDED", "route": {"hops": [{"chan_id": "999"}]}},
        ],
    }

    failure = payment_dict_for_log(payment)["htlcs"][0]

    assert failure["channel_id"] == "222"
    assert failure["failure"]["failure_source_index"] == 2
    assert "route" not in failure


def test_invoice_and_htlc_event_dicts_are_not_compacted():
    invoice = {
        "r_hash": "aa",
        "htlcs": [
            {
                "chan_id": "1",
                "htlc_index": "2",
                "amt_msat": "3",
                "state": "SETTLED",
                "custom_records": {"1": BLOB},
            }
        ],
    }
    event = {
        "event_type": "FORWARD",
        "incoming_htlc_id": "9",
        "link_fail_event": {"failure_string": "temporary channel failure"},
    }

    invoice_copy = payment_dict_for_log(invoice)
    event_copy = payment_dict_for_log(event)

    assert invoice_copy is not invoice
    assert invoice_copy["htlcs"] is invoice["htlcs"]
    assert "htlc_count" not in invoice_copy
    assert event_copy == event
    assert event_copy is not event
    assert event_copy["link_fail_event"] is event["link_fail_event"]
    assert "htlc_count" not in event_copy


def test_empty_and_non_dict_inputs():
    assert payment_dict_for_log(None) == {}
    assert payment_dict_for_log({"payment_hash": "aa"})["htlc_count"] == 0
    empty = payment_dict_for_log({"payment_hash": "aa", "status": "INITIATED", "htlcs": []})
    assert empty["htlc_count"] == 0
    assert empty["htlcs"] == []
    assert empty["status"] == "INITIATED"


def test_integer_succeeded_status_is_kept_in_full():
    route = {"hops": [{"chan_id": "55", "pub_key": "02cc"}], "total_amt_msat": "10"}
    payment = {
        "payment_hash": PAYMENT_HASH,
        "htlcs": [
            {"attempt_id": "1", "status": 2, "failure": {"code": 15}, "route": route},
            {"attempt_id": "2", "status": 1, "route": route},
            {"attempt_id": "3", "status": 0, "route": {"marker": "final-full"}},
        ],
    }

    summary = payment_dict_for_log(payment)

    assert "route" not in summary["htlcs"][0]
    assert summary["htlcs"][0]["status"] == 2
    assert summary["htlcs"][0]["failure"]["code"] == 15
    assert summary["htlcs"][1]["route"] == route
    assert summary["htlcs"][2]["route"]["marker"] == "final-full"


def test_failed_status_without_failure_body_keeps_channel_and_status():
    payment = {
        "payment_hash": PAYMENT_HASH,
        "htlcs": [
            {
                "attempt_id": "1",
                "status": "FAILED",
                "failure_reason": "TEMPORARY_CHANNEL_FAILURE",
                "route": {"hops": [{"chan_id": "333", "expiry": 9, "amt_to_forward_msat": "8"}]},
            },
            {"attempt_id": "2", "status": "IN_FLIGHT"},
        ],
    }

    failed = payment_dict_for_log(payment)["htlcs"][0]

    assert failed["status"] == "FAILED"
    assert failed["channel_id"] == "333"
    assert failed["failure"]["code"] == "TEMPORARY_CHANNEL_FAILURE"
    assert "route" not in failed


def test_payment_log_extra_compacts_without_mutating_the_model():
    blob = "NOT_FOR_LOG_model"
    payment = Payment.model_validate(
        {
            "payment_hash": PAYMENT_HASH,
            "value_sat": 173000,
            "value_msat": 173000000,
            "status": "SUCCEEDED",
            "failure_reason": "FAILURE_REASON_NONE",
            "htlcs": [
                {
                    "attempt_id": 1,
                    "status": "FAILED",
                    "route": {
                        "total_time_lock": 898808,
                        "total_amt_msat": 173000000,
                        "hops": [
                            {
                                "chan_id": FAILURE_CHANNEL,
                                "expiry": 898808,
                                "amt_to_forward_msat": 173000000,
                                "pub_key": FAILURE_HOP,
                            }
                        ],
                    },
                    "failure": {
                        "code": FAILURE_CODE,
                        "failure_source_index": 1,
                        "channel_update": {"chan_id": FAILURE_CHANNEL, "extra_opaque_data": blob},
                    },
                },
                {
                    "attempt_id": 2,
                    "status": "SUCCEEDED",
                    "route": {
                        "total_time_lock": 898808,
                        "total_amt_msat": 173000000,
                        "hops": [
                            {
                                "chan_id": SUCCEEDED_CHANNEL,
                                "expiry": 898808,
                                "amt_to_forward_msat": 173000000,
                                "pub_key": "02" + "ff" * 32,
                            }
                        ],
                    },
                },
            ],
        }
    )

    extra = payment.log_extra
    logged = json.dumps(extra, default=str)

    assert payment.htlcs is not None
    assert payment.htlcs[0].failure is not None
    assert payment.htlcs[0].failure["channel_update"]["extra_opaque_data"] == blob
    assert extra["payment"]["htlc_count"] == 2
    assert extra["group_id"] == PAYMENT_HASH
    assert SUCCEEDED_CHANNEL in logged
    assert FAILURE_CODE in logged
    assert blob not in logged

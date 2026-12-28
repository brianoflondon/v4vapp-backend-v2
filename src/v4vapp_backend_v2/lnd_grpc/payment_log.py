"""Compact LND payment dicts before they are written to a JSON log line.

SendPaymentV2 and TrackPayments keep every HTLC attempt on the payment. A long
in-flight payment can carry hundreds of attempts, and each attempt includes the
full route plus any channel update. Logging that dict makes one JSON line
larger than 100 KB. The copy returned here is for logs only.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

# Proto JSON usually uses the enum name. Integer values are accepted for callers
# that pass use_integers_for_enums, and for pydantic dumps that keep the number.
_IN_FLIGHT_STATUSES = frozenset({None, "", "IN_FLIGHT", "HTLC_STATUS_IN_FLIGHT", 0, "0"})
_SUCCEEDED_STATUSES = frozenset({"SUCCEEDED", "HTLC_STATUS_SUCCEEDED", 1, "1"})
_EMPTY_FAILURE_CODES = frozenset(
    {
        None,
        "",
        0,
        "0",
        "RESERVED",
        "FAILURE_REASON_NONE",
        "FAILURE_REASON_UNSET",
    }
)
_PAYMENT_HTLC_KEYS = frozenset({"attempt_id", "route", "attempt_time_ns", "resolve_time_ns"})


def payment_dict_for_log(payment: Mapping[str, Any] | None) -> dict[str, Any]:
    """Return a log-safe copy of an LND Payment dict.

    The input is never mutated. Callers that store the payment or pass it to
    ``TrackedForwardEvent.model_validate`` must keep using the original object.

    Dicts that are not LND payments (HTLC events, invoices) are shallow-copied
    and left intact. For a payment, top-level fields are preserved and ``htlcs``
    is replaced with one record per attempt:

    - ``htlc_count`` is always set
    - every succeeded HTLC, and the final HTLC, is copied in full
    - an attempt with a failure or a status other than in-flight keeps the
      failure code, the failing channel, the hop index, and the status
    - any other in-flight attempt keeps ``channel_id``, ``amount_msat``,
      ``expiry_height``, and ``status``
    """
    if not isinstance(payment, Mapping):
        return {}
    if not _is_lnd_payment_dict(payment):
        return dict(payment)

    copied: dict[str, Any] = {}
    for key, value in payment.items():
        if key == "htlcs":
            continue
        copied[key] = copy.deepcopy(value) if isinstance(value, (dict, list)) else value

    htlcs = payment.get("htlcs")
    if not isinstance(htlcs, list):
        copied["htlc_count"] = 0
        if "htlcs" in payment:
            copied["htlcs"] = copy.deepcopy(htlcs)
        return copied

    copied["htlc_count"] = len(htlcs)
    copied["htlcs"] = _compact_htlcs(htlcs)
    return copied


def _is_lnd_payment_dict(payment: Mapping[str, Any]) -> bool:
    """True for an LND Payment dict, false for an invoice or HTLC event."""
    if "payment_hash" in payment or "payment_index" in payment:
        return True
    htlcs = payment.get("htlcs")
    if isinstance(htlcs, list) and htlcs and isinstance(htlcs[0], Mapping):
        return any(key in htlcs[0] for key in _PAYMENT_HTLC_KEYS)
    return False


def _compact_htlcs(htlcs: list[Any]) -> list[Any]:
    full_indexes = {index for index, htlc in enumerate(htlcs) if _is_succeeded(htlc)}
    if htlcs:
        full_indexes.add(len(htlcs) - 1)

    compacted: list[Any] = []
    for index, htlc in enumerate(htlcs):
        if not isinstance(htlc, Mapping):
            compacted.append(htlc)
            continue
        if index in full_indexes:
            compacted.append(copy.deepcopy(dict(htlc)))
            continue
        if _has_failure(htlc) or not _is_in_flight(htlc):
            compacted.append(_compact_failure(htlc))
            continue
        compacted.append(_compact_inflight(htlc))
    return compacted


def _is_succeeded(htlc: Any) -> bool:
    return isinstance(htlc, Mapping) and htlc.get("status") in _SUCCEEDED_STATUSES


def _is_in_flight(htlc: Mapping[str, Any]) -> bool:
    # A missing status is the proto3 default, IN_FLIGHT.
    return htlc.get("status") in _IN_FLIGHT_STATUSES


def _has_failure(htlc: Any) -> bool:
    if not isinstance(htlc, Mapping):
        return False
    if _nonempty_text(htlc.get("failure_reason")) or _nonempty_text(htlc.get("failure_string")):
        return True
    failure = htlc.get("failure")
    if isinstance(failure, str):
        return failure not in _EMPTY_FAILURE_CODES
    if not isinstance(failure, Mapping) or len(failure) == 0:
        return False
    if failure.get("code", failure.get("failure_code")) not in _EMPTY_FAILURE_CODES:
        return True
    # Index 0 is the local node. The key being present is still a failure.
    if "failure_source_index" in failure:
        return True
    update = failure.get("channel_update")
    if isinstance(update, Mapping) and len(update) > 0:
        return True
    return any(
        failure.get(key) not in (None, "", 0, "0")
        for key in ("htlc_msat", "height", "cltv_expiry", "flags", "onion_sha_256")
    )


def _nonempty_text(value: Any) -> bool:
    return isinstance(value, str) and value not in _EMPTY_FAILURE_CODES


def _compact_failure(htlc: Mapping[str, Any]) -> dict[str, Any]:
    failure = htlc.get("failure")
    failure_map = failure if isinstance(failure, Mapping) else None
    source_index = _coerce_index(
        failure_map.get("failure_source_index") if failure_map is not None else None
    )
    hop = _hop_at_source(htlc, source_index)
    compact: dict[str, Any] = {}
    if "attempt_id" in htlc:
        compact["attempt_id"] = htlc["attempt_id"]
    status = htlc.get("status")
    if status in (None, "") and _has_failure(htlc):
        status = "FAILED"
    if status not in (None, ""):
        compact["status"] = status
    channel_id = _channel_id(hop, failure_map)
    if channel_id not in (None, "", 0, "0"):
        compact["channel_id"] = channel_id

    failure_out: dict[str, Any] = {}
    code = _failure_code(htlc, failure_map)
    if code is not None:
        failure_out["code"] = code
    if failure_map is not None and "failure_source_index" in failure_map:
        failure_out["failure_source_index"] = failure_map["failure_source_index"]
    # A hop pubkey is 66 characters. Hundreds of them put the JSON line back
    # near 100 KB. channel_id plus failure_source_index still name the hop.
    if failure_out:
        compact["failure"] = failure_out
    return compact


def _compact_inflight(htlc: Mapping[str, Any]) -> dict[str, Any]:
    hop = _hop_at_source(htlc, None)
    compact: dict[str, Any] = {"status": htlc.get("status") or "IN_FLIGHT"}
    if "attempt_id" in htlc:
        compact["attempt_id"] = htlc["attempt_id"]
    channel_id = _channel_id(hop, None)
    if channel_id not in (None, "", 0, "0"):
        compact["channel_id"] = channel_id
    amount = _amount_msat(htlc, hop)
    if amount not in (None, ""):
        compact["amount_msat"] = amount
    expiry = _expiry_height(htlc, hop)
    if expiry not in (None, ""):
        compact["expiry_height"] = expiry
    return compact


def _failure_code(htlc: Mapping[str, Any], failure: Mapping[str, Any] | None) -> Any:
    raw_failure = htlc.get("failure")
    code = raw_failure if isinstance(raw_failure, str) else None
    if failure is not None and code is None:
        code = failure.get("code", failure.get("failure_code"))
    if code not in _EMPTY_FAILURE_CODES:
        return code
    for key in ("failure_reason", "failure_string"):
        reason = htlc.get(key)
        if reason not in _EMPTY_FAILURE_CODES:
            return reason
    return None


def _hops(htlc: Mapping[str, Any]) -> list[Any]:
    route = htlc.get("route")
    if not isinstance(route, Mapping):
        return []
    hops = route.get("hops")
    if not isinstance(hops, list):
        return []
    return hops


def _hop_at_source(htlc: Mapping[str, Any], source_index: int | None) -> dict[str, Any] | None:
    """Hop that produced the failure.

    LND's ``failure_source_index`` is 1-based along the route. Position 0 is
    the sending node, so it has no hop. When the index is missing or local,
    the first hop is the outgoing channel this attempt used.
    """
    hops = _hops(htlc)
    if source_index is not None and source_index > 0:
        hop_index = source_index - 1
        if hop_index < len(hops) and isinstance(hops[hop_index], Mapping):
            return dict(hops[hop_index])
    if hops and isinstance(hops[0], Mapping):
        return dict(hops[0])
    return None


def _coerce_index(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _channel_id(hop: Mapping[str, Any] | None, failure: Mapping[str, Any] | None) -> Any:
    if failure is not None:
        update = failure.get("channel_update")
        if isinstance(update, Mapping):
            chan = update.get("chan_id", update.get("channel_id"))
            if chan not in (None, "", 0, "0"):
                return chan
    if hop is not None:
        return hop.get("chan_id", hop.get("channel_id"))
    return None


def _amount_msat(htlc: Mapping[str, Any], hop: Mapping[str, Any] | None) -> Any:
    if hop is not None:
        amount = hop.get("amt_to_forward_msat", hop.get("amount_msat"))
        if amount not in (None, ""):
            return amount
    route = htlc.get("route")
    if isinstance(route, Mapping):
        return route.get("total_amt_msat", route.get("total_amt"))
    return None


def _expiry_height(htlc: Mapping[str, Any], hop: Mapping[str, Any] | None) -> Any:
    if hop is not None:
        expiry = hop.get("expiry_height", hop.get("expiry"))
        if expiry not in (None, ""):
            return expiry
    route = htlc.get("route")
    if isinstance(route, Mapping):
        return route.get("total_time_lock")
    return None

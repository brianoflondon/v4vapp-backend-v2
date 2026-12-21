"""
Tests for magi_json_data models (VSCCall / VSCCallPayload / VSCSwapPayload / VSCIntent)
and their integration with op_custom_json (id: vsc.call).
"""

import json
import traceback
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.hive_models.custom_json_data import custom_json_test_data
from v4vapp_backend_v2.hive_models.magi_json_data import (
    VSCCall,
    VSCCallPayload,
    VSCIntent,
    VSCSwapPayload,
    account_is_active_server,
    magi_transfer_route,
    vsc_call_is_server_transfer,
)
from v4vapp_backend_v2.hive_models.op_all import op_any_or_base
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson

# ---------------------------------------------------------------------------
# Fixtures / shared data
# ---------------------------------------------------------------------------

# ── Record 1: transfer with memo (payload is dict with hive: prefixes) ─────
VSC_CALL_JSON_STR = (
    '{   "net_id": "vsc-mainnet",   "caller": "hive:v4vapp-test",'
    '   "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",'
    '   "action": "transfer",'
    '   "payload": {     "amount": "25",     "to": "hive:someaccount",'
    '     "memo": "brianoflondon@walletofsatoshi.com #v4vapp"   },'
    '   "rc_limit": 1000 }'
)
VSC_CALL_DICT = json.loads(VSC_CALL_JSON_STR)

# ── Record 2: execute/swap – payload is a JSON string, has intents ──────────
_SWAP_PAYLOAD_STR = (
    '{"type":"swap","version":"1.0.0","asset_in":"HIVE","asset_out":"BTC",'
    '"amount_in":"26772","min_amount_out":"2041",'
    '"recipient":"bc1qskmt62sh6ej2tl4ak9wqpr69z7e50yexp2jna9",'
    '"destination_chain":"BTC"}'
)
VSC_EXECUTE_DICT = {
    "net_id": "vsc-mainnet",
    "caller": "hive:zphrs",
    "contract_id": "vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45",
    "action": "execute",
    "payload": _SWAP_PAYLOAD_STR,
    "rc_limit": 10000,
    "intents": [{"type": "transfer.allow", "args": {"limit": "26.772", "token": "hive"}}],
}

# ── Record 5: already-processed transfer (no hive: prefix, json is a dict) ──
VSC_PROCESSED_DICT = {
    "net_id": "vsc-mainnet",
    "caller": "v4vapp-test",
    "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
    "action": "transfer",
    "payload": {"amount": "25", "to": "devser.v4vapp"},
    "rc_limit": 1000,
}

VSC_BTC_DID_TRANSFER_DICT = {
    "net_id": "vsc-mainnet",
    "caller": "did:pkh:bip122:000000000019d6689c085ae165831e93:bc1q44gq7ygzxs76rt8nrlsjql8t79m035mhgvycpc",
    "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
    "action": "transfer",
    "payload": {
        "amount": "25",
        "to": "did:pkh:bip122:000000000019d6689c085ae165831e93:3J98t1WpEZ73CNmQviecrnyiWrnqRhWNLy",
    },
    "rc_limit": 1000,
}

# A full custom_json Hive operation envelope for vsc.call (transfer with memo)
VSC_CALL_OP = {
    "_id": "aabbccdd11223344aabbccdd11223344aabbccdd",
    "block_num": 105775911,
    "id": "vsc.call",
    "json": VSC_CALL_JSON_STR,
    "timestamp": datetime(2026, 4, 23, 15, 58, 15, tzinfo=timezone.utc),
    "required_auths": ["v4vapp-test"],
    "required_posting_auths": [],
    "trx_id": "353e79e7f20b99ad0dce288943dd6cbd658424af",
    "trx_num": 17,
    "type": "custom_json",
}

# Envelope for the execute/swap operation
VSC_EXECUTE_OP = {
    "_id": "bbccddee22334455bbccddee22334455bbccddee",
    "block_num": 105777312,
    "id": "vsc.call",
    "json": json.dumps(VSC_EXECUTE_DICT),
    "timestamp": datetime(2026, 4, 23, 17, 8, 27, tzinfo=timezone.utc),
    "required_auths": ["zphrs"],
    "required_posting_auths": [],
    "trx_id": "3790dce308f05023511eb63cde9afb097eb23bde",
    "trx_num": 20,
    "type": "custom_json",
}


@pytest.fixture(autouse=True)
def configure_and_reset_config(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    test_config_logging_path = Path(test_config_path, "logging/")
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        test_config_logging_path,
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)


# ---------------------------------------------------------------------------
# VSCCallPayload unit tests
# ---------------------------------------------------------------------------


def test_vsc_call_payload_with_hive_prefix():
    """payload.to with 'hive:' prefix is stored as-is (prefix preserved)."""
    payload = VSCCallPayload.model_validate({"amount": "2500", "to": "hive:v4vapp-test"})
    assert payload.to == "hive:v4vapp-test"
    assert isinstance(payload.to, str)


def test_vsc_call_payload_without_hive_prefix():
    """payload.to without 'hive:' prefix is accepted unchanged."""
    payload = VSCCallPayload.model_validate({"amount": "100", "to": "alice"})
    assert payload.to == "alice"
    assert isinstance(payload.to, str)


def test_vsc_call_payload_with_memo():
    """payload.memo is captured when present."""
    payload = VSCCallPayload.model_validate(
        {
            "amount": "25",
            "to": "hive:devser.v4vapp",
            "memo": "brianoflondon@walletofsatoshi.com #v4vapp",
        }
    )
    assert payload.memo == "brianoflondon@walletofsatoshi.com #v4vapp"


def test_vsc_call_payload_memo_defaults_empty():
    """memo defaults to empty string when absent."""
    payload = VSCCallPayload.model_validate({"amount": "25", "to": "alice"})
    assert payload.memo == ""


def test_vsc_call_payload_amount_int_is_stringified():
    """Numeric amount values are coerced to strings during payload validation."""
    payload = VSCCallPayload.model_validate({"amount": 1, "to": "alice"})
    assert payload.amount == "1"
    assert isinstance(payload.amount, str)


def test_vsc_call_payload_log_str_includes_amount_to_and_memo():
    payload = VSCCallPayload.model_validate(
        {
            "amount": "25",
            "to": "hive:devser.v4vapp",
            "memo": "brianoflondon@walletofsatoshi.com #v4vapp",
        }
    )
    log = payload.log_str
    assert "amount=25" in log
    assert "to=hive:devser.v4vapp" in log
    assert "memo=brianoflondon@walletofsatoshi.com #v4vapp" in log


def test_vsc_call_payload_log_extra_contains_payload_dump():
    payload = VSCCallPayload.model_validate(
        {
            "amount": "99",
            "to": "alice",
            "memo": "test memo",
            "msats_fee": "1000",
            "parent_id": "abc123",
        }
    )
    extra = payload.log_extra
    assert "vsc_call_payload" in extra
    assert extra["vsc_call_payload"]["amount"] == "99"
    assert extra["vsc_call_payload"]["memo"] == "test memo"
    assert extra["vsc_call_payload"]["msats_fee"] == "1000"
    assert extra["vsc_call_payload"]["parent_id"] == "abc123"


# ---------------------------------------------------------------------------
# VSCSwapPayload unit tests
# ---------------------------------------------------------------------------


def test_vsc_swap_payload_from_dict():
    """VSCSwapPayload parses the decoded swap dict correctly."""
    raw = json.loads(_SWAP_PAYLOAD_STR)
    swap = VSCSwapPayload.model_validate(raw)
    assert swap.type == "swap"
    assert swap.asset_in == "HIVE"
    assert swap.asset_out == "BTC"
    assert swap.amount_in == "26772"
    assert swap.min_amount_out == "2041"
    assert swap.destination_chain == "BTC"


def test_vsc_swap_payload_hive_to_hive():
    """VSCSwapPayload handles HBD→HIVE swaps (recipient is a Hive address)."""
    raw = {
        "type": "swap",
        "version": "1.0.0",
        "asset_in": "HBD",
        "asset_out": "HIVE",
        "amount_in": "625",
        "min_amount_out": "10187",
        "recipient": "hive:zphrs",
    }
    swap = VSCSwapPayload.model_validate(raw)
    assert swap.asset_in == "HBD"
    assert swap.recipient == "hive:zphrs"


# ---------------------------------------------------------------------------
# VSCIntent unit tests
# ---------------------------------------------------------------------------


def test_vsc_intent_parses():
    intent = VSCIntent.model_validate(
        {
            "type": "transfer.allow",
            "args": {"limit": "26.772", "token": "hive"},
        }
    )
    assert intent.type == "transfer.allow"
    assert intent.args.limit == "26.772"
    assert intent.args.token == "hive"


# ---------------------------------------------------------------------------
# VSCCall – transfer (record 1)
# ---------------------------------------------------------------------------


def test_vsc_call_transfer_basic():
    """VSCCall built from a transfer dict with hive: prefix on caller and to."""
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.net_id == "vsc-mainnet"
    assert call.action == "transfer"
    assert call.rc_limit == 1000
    assert isinstance(call.payload, VSCCallPayload)


def test_vsc_call_transfer_caller_stripped():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.caller == "hive:v4vapp-test"
    assert str(call.caller).startswith("hive:")


def test_vsc_call_transfer_from_account():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.from_account == "v4vapp-test"


def test_vsc_call_transfer_to_account():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.to_account == "someaccount"


def test_vsc_call_transfer_amount():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.amount == "25"


def test_vsc_call_transfer_memo():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert "walletofsatoshi" in call.memo


def test_vsc_call_transfer_log_str():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    log = call.log_str
    assert "v4vapp-test" in log
    assert "someaccount" in log
    assert "25" in log
    assert "walletofsatoshi" in log


def test_vsc_call_no_intents_on_transfer():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.intents == []


def test_vsc_call_lightning_memo_detects_ln_address():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    ln = call.lightning_memo
    assert ln.is_lightning
    assert ln.is_ln_address
    assert ln.ln_address == "brianoflondon@walletofsatoshi.com"
    assert ln.short_memo.startswith("⚡️")


def test_vsc_call_description_equals_log_str():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.description == call.log_str


def test_vsc_call_user_memo_strips_leading_hash():
    call = VSCCall.model_validate(
        {
            **VSC_CALL_DICT,
            "payload": {**VSC_CALL_DICT["payload"], "memo": "#keep this"},
        }
    )
    assert call.user_memo == "keep this"


def test_vsc_call_is_watched_when_in_watch_users(monkeypatch):
    instance = InternalConfig()
    monkeypatch.setattr(instance.config.hive_config, "watch_users", ["v4vapp-test"], raising=False)
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.is_watched is True


# ---------------------------------------------------------------------------
# VSCCall – execute/swap (records 2–4)
# ---------------------------------------------------------------------------


def test_vsc_call_execute_payload_is_swap():
    """Payload JSON string is decoded into VSCSwapPayload."""
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert isinstance(call.payload, VSCSwapPayload)


def test_vsc_call_execute_swap_fields():
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert call.payload.asset_in == "HIVE"
    assert call.payload.asset_out == "BTC"
    assert call.payload.amount_in == "26772"


def test_vsc_call_execute_amount_uses_amount_in():
    """amount property returns amount_in for swap payloads."""
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert call.amount == "26772"


def test_vsc_call_execute_to_account_empty():
    """to_account returns empty string for execute payloads."""
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert call.to_account == ""


def test_vsc_call_execute_memo_empty():
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert call.memo == ""


def test_vsc_call_execute_intents():
    """intents are parsed correctly."""
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    assert len(call.intents) == 1
    assert call.intents[0].type == "transfer.allow"
    assert call.intents[0].args.limit == "26.772"
    assert call.intents[0].args.token == "hive"


def test_vsc_call_execute_log_str():
    call = VSCCall.model_validate(VSC_EXECUTE_DICT)
    log = call.log_str
    assert "zphrs" in log
    assert "HIVE" in log
    assert "BTC" in log


# ---------------------------------------------------------------------------
# VSCCall – already-processed (record 5, no hive: prefix)
# ---------------------------------------------------------------------------


def test_vsc_call_processed_no_prefix():
    """Accepts caller and to without hive: prefix (plain account names)."""
    call = VSCCall.model_validate(VSC_PROCESSED_DICT)
    assert call.caller == "v4vapp-test"
    assert call.from_account == "v4vapp-test"
    assert call.to_account == "devser.v4vapp"
    assert call.amount == "25"


def test_vsc_call_btc_did_from_account_stripped_to_address():
    call = VSCCall.model_validate(VSC_BTC_DID_TRANSFER_DICT)
    assert call.from_account == "bc1q44gq7ygzxs76rt8nrlsjql8t79m035mhgvycpc"


def test_vsc_call_btc_did_to_account_stripped_to_address():
    call = VSCCall.model_validate(VSC_BTC_DID_TRANSFER_DICT)
    assert call.to_account == "3J98t1WpEZ73CNmQviecrnyiWrnqRhWNLy"


# ---------------------------------------------------------------------------
# VSCCall – error cases
# ---------------------------------------------------------------------------


def test_vsc_call_missing_caller_defaults_empty():
    bad = {k: v for k, v in VSC_CALL_DICT.items() if k != "caller"}
    call = VSCCall.model_validate(bad)
    assert call.caller == ""
    assert call.from_account == ""


def test_vsc_call_missing_payload_raises():
    bad = {k: v for k, v in VSC_CALL_DICT.items() if k != "payload"}
    with pytest.raises(ValidationError):
        VSCCall.model_validate(bad)


def test_vsc_call_notification_str_equals_log_str():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert call.notification_str == call.log_str


def test_vsc_call_log_extra():
    call = VSCCall.model_validate(VSC_CALL_DICT)
    assert "vsc_call" in call.log_extra


# ---------------------------------------------------------------------------
# Integration: vsc.call via CustomJson (full pipeline)
# ---------------------------------------------------------------------------


def test_custom_json_vsc_call_transfer_detected():
    """CustomJson with id='vsc.call' parses json_data into a VSCCall instance."""
    custom_json = CustomJson.model_validate(VSC_CALL_OP)
    assert isinstance(custom_json.json_data, VSCCall)
    assert isinstance(custom_json.json_data.payload, VSCCallPayload)


def test_custom_json_vsc_call_transfer_fields():
    custom_json = CustomJson.model_validate(VSC_CALL_OP)
    assert custom_json.from_account == "v4vapp-test"
    assert custom_json.to_account == "someaccount"
    assert custom_json.cj_id == "vsc.call"


def test_custom_json_vsc_call_numeric_amount_parses():
    numeric_call = json.loads(VSC_CALL_JSON_STR)
    numeric_call["payload"]["amount"] = 1
    op = {**VSC_CALL_OP, "json": json.dumps(numeric_call)}
    custom_json = CustomJson.model_validate(op)
    assert custom_json.json_data.payload.amount == "1"


def test_custom_json_vsc_call_missing_caller_parses():
    missing_caller_call = json.loads(VSC_CALL_JSON_STR)
    missing_caller_call.pop("caller", None)
    op = {**VSC_CALL_OP, "json": json.dumps(missing_caller_call)}
    custom_json = CustomJson.model_validate(op)
    assert custom_json.json_data.caller == ""
    assert custom_json.json_data.from_account == ""


def test_custom_json_vsc_call_transfer_memo():
    custom_json = CustomJson.model_validate(VSC_CALL_OP)
    assert "walletofsatoshi" in custom_json.memo


def test_custom_json_vsc_call_execute_is_not_modelled():
    """An execute/swap that does not touch a server account is left unparsed."""
    custom_json = CustomJson.model_validate(VSC_EXECUTE_OP)
    assert not isinstance(custom_json.json_data, VSCCall)
    assert custom_json.json_data == VSC_EXECUTE_OP["json"]
    assert custom_json.is_watched is False


def test_custom_json_vsc_call_log_str_transfer():
    custom_json = CustomJson.model_validate(VSC_CALL_OP)
    log = custom_json.log_str
    assert "v4vapp-test" in log
    assert "someaccount" in log


def test_custom_json_vsc_call_log_str_execute_stays_generic():
    custom_json = CustomJson.model_validate(VSC_EXECUTE_OP)
    log = custom_json.log_str
    assert "vsc.call" in log
    assert "HIVE" not in log


def test_custom_json_unknown_id_not_vsc_call():
    """An unknown custom_json id does NOT produce a VSCCall instance."""
    op = VSC_CALL_OP.copy()
    op["id"] = "some.unknown.id"
    custom_json = CustomJson.model_validate(op)
    assert not isinstance(custom_json.json_data, VSCCall)


def test_custom_json_vsc_call_json_dict_input():
    """json field as a pre-parsed dict is also handled correctly."""
    op = VSC_CALL_OP.copy()
    op["json"] = VSC_CALL_DICT  # dict form
    custom_json = CustomJson.model_validate(op)
    assert isinstance(custom_json.json_data, VSCCall)


# ---------------------------------------------------------------------------
# vsc.call ops this app does not model (mintBatch and third-party transfers)
# ---------------------------------------------------------------------------

_MINT_BATCH_PAYLOAD = {
    "id": "m-test",
    "to": [
        ["hive:gulnaarshoes", "25", "up"],
        ["hive:netflixr", "5", "rp"],
    ],
}
MINT_BATCH_DICT = {
    "net_id": "vsc-mainnet",
    "caller": "hive:threespeak-pro",
    "contract_id": "vsc1BjSH1ed6mATyc9gCeJSuHW9PERd2x1Bv7p",
    "action": "mintBatch",
    "payload": json.dumps(_MINT_BATCH_PAYLOAD),
    "rc_limit": 29400,
    "intents": [],
}
MINT_BATCH_OP = {
    **VSC_CALL_OP,
    "json": json.dumps(MINT_BATCH_DICT),
    "required_auths": ["threespeak-pro"],
    "trx_id": "bf038e846caecf85c053effdb458afa1770d2d3b",
}

THIRD_PARTY_TRANSFER_DICT = {
    "net_id": "vsc-mainnet",
    "caller": "hive:alice",
    "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
    "action": "transfer",
    "payload": {"amount": "10", "to": "hive:bob", "memo": "hello"},
    "rc_limit": 1000,
}


def test_mint_batch_is_not_a_server_transfer():
    assert vsc_call_is_server_transfer(MINT_BATCH_DICT) is False
    assert custom_json_test_data(MINT_BATCH_OP) is None


def test_third_party_transfer_is_not_a_server_transfer():
    assert vsc_call_is_server_transfer(THIRD_PARTY_TRANSFER_DICT) is False


def test_server_outbound_transfer_is_selected():
    outbound = {
        **VSC_CALL_DICT,
        "caller": "hive:someaccount",
        "payload": {"amount": "10", "to": "hive:bob"},
    }
    assert vsc_call_is_server_transfer(outbound) is True
    assert custom_json_test_data({"id": "vsc.call", "json": outbound}) is VSCCall
    assert magi_transfer_route("hive:someaccount", "hive:bob") == "outbound"


def test_bare_server_names_are_the_same_transfer():
    """Chain records use hive:name. Stored records sometimes omit the prefix."""
    bare_out = {
        "action": "transfer",
        "caller": "someaccount",
        "payload": {"amount": "10", "to": "bob"},
    }
    string_in = {
        "action": "transfer",
        "caller": "hive:alice",
        "payload": json.dumps({"amount": "10", "to": "hive:someaccount"}),
    }
    assert vsc_call_is_server_transfer(bare_out) is True
    assert vsc_call_is_server_transfer(string_in) is True
    assert magi_transfer_route("someaccount", "hive:bob") == "outbound"
    assert magi_transfer_route("hive:alice", "someaccount") == "inbound"
    assert magi_transfer_route("hive:alice", "hive:someaccount") == "inbound"
    assert magi_transfer_route("hive:someaccount", "someaccount") == "self"


def test_other_server_role_vsc_call_is_not_watched():
    """A vsc.call signed by another server-role account is not watched or saved."""
    other = CustomJson.model_validate(
        _transfer_op("hive:alice", "hive:devser.v4vapp", "devser.v4vapp")
    )
    assert not isinstance(other.json_data, VSCCall)
    assert other.is_watched is False
    active = CustomJson.model_validate(_transfer_op("hive:someaccount", "hive:bob", "someaccount"))
    assert isinstance(active.json_data, VSCCall)
    assert active.is_watched is True


def test_other_server_role_is_not_the_active_gateway():
    """devser.v4vapp has role server in the test config, but it is not server_id."""
    other = {
        "action": "transfer",
        "caller": "hive:alice",
        "payload": {"amount": "10", "to": "hive:devser.v4vapp"},
    }
    assert vsc_call_is_server_transfer(other) is False
    assert magi_transfer_route("hive:devser.v4vapp", "hive:bob") is None
    assert magi_transfer_route("hive:alice", "hive:devser.v4vapp") is None


def test_non_hive_prefix_is_not_the_active_server():
    """EVM, BTC, and contract prefixes must not match just because the tail does."""
    did = "did:pkh:eip155:1:someaccount"
    contract = "contract:someaccount"
    btc = "did:pkh:bip122:000000000019d6689c085ae165831e93:someaccount"
    assert account_is_active_server("hive:someaccount") is True
    assert account_is_active_server("HIVE:SomeAccount") is True
    assert account_is_active_server("someaccount") is True
    assert account_is_active_server(did) is False
    assert account_is_active_server(contract) is False
    assert account_is_active_server(btc) is False
    assert account_is_active_server("hive:") is False
    for disguised in (did, contract, btc):
        assert (
            vsc_call_is_server_transfer(
                {
                    "action": "transfer",
                    "caller": disguised,
                    "payload": {"amount": "10", "to": "hive:bob"},
                }
            )
            is False
        )
        assert (
            vsc_call_is_server_transfer(
                {
                    "action": "transfer",
                    "caller": "hive:alice",
                    "payload": {"amount": "10", "to": disguised},
                }
            )
            is False
        )
        assert magi_transfer_route(disguised, "hive:bob") is None
        assert magi_transfer_route("hive:alice", disguised) is None
    call = VSCCall.model_validate(
        {
            **VSC_CALL_DICT,
            "caller": did,
            "payload": {"amount": "10", "to": "hive:bob"},
        }
    )
    assert call.is_watched is False


def test_custom_json_mint_batch_is_not_parsed():
    """mintBatch must not be validated as VSCCall and must not raise."""
    custom_json = CustomJson.model_validate(MINT_BATCH_OP)
    assert not isinstance(custom_json.json_data, VSCCall)
    assert custom_json.json_data == MINT_BATCH_OP["json"]
    assert custom_json.is_watched is False


def test_vsc_call_mint_batch_accepts_recipient_rows():
    """mintBatch `to` is a list of [account, amount, badge] rows, not one address."""
    call = VSCCall.model_validate(MINT_BATCH_DICT)
    assert call.action == "mintBatch"
    assert isinstance(call.payload, VSCCallPayload)
    assert call.payload.to == [
        ("hive:gulnaarshoes", "25", "up"),
        ("hive:netflixr", "5", "rp"),
    ]
    assert call.to_account == ""
    assert "gulnaarshoes" not in call.log_str
    assert magi_transfer_route(call.caller, call.payload.to) is None


def test_vsc_call_payload_mint_batch_coerces_numeric_amount():
    payload = VSCCallPayload.model_validate(
        {
            "to": [["hive:alice", 25, "up"]],
        }
    )
    assert payload.to == [("hive:alice", "25", "up")]


def test_transfer_rejects_recipient_list():
    """A transfer with a mintBatch-shaped recipient must not validate."""
    marker = "gulnaarshoes"
    bad = {
        **VSC_CALL_DICT,
        "caller": "hive:someaccount",
        "payload": {"amount": "10", "to": [[f"hive:{marker}", "10", "up"]]},
    }
    with pytest.raises(ValidationError) as exc_info:
        VSCCall.model_validate(bad)
    err = exc_info.value.errors()[0]
    assert err["type"] == "value_error"
    assert marker not in str(err["msg"])


def test_mint_batch_rejects_string_recipient():
    bad = {**MINT_BATCH_DICT, "payload": json.dumps({"amount": "1", "to": "hive:alice"})}
    with pytest.raises(ValidationError) as exc_info:
        VSCCall.model_validate(bad)
    assert exc_info.value.errors()[0]["type"] == "value_error"


def _assert_public_error_omits_body(exc: BaseException, marker: str) -> None:
    """The exception callers log, including its traceback, has no chain body."""
    rendered = "".join(traceback.format_exception(exc))
    assert marker not in rendered
    assert "input_value" not in rendered
    assert exc.__cause__ is None
    assert exc.__suppress_context__ is True


def test_op_validation_error_omits_body():
    """The stream's validation error must not echo the chain body."""
    marker = "DO_NOT_LOG_THIS_BODY"
    bad_call = {**VSC_CALL_DICT, "caller": "hive:someaccount", "note": marker}
    del bad_call["payload"]
    bad_op = {**VSC_CALL_OP, "json": json.dumps(bad_call)}
    with pytest.raises(ValueError) as exc_info:
        op_any_or_base(bad_op)
    message = str(exc_info.value)
    assert "value_error" in message
    _assert_public_error_omits_body(exc_info.value, marker)


def test_transfer_list_recipient_validation_omits_body():
    """A selected server transfer with a list recipient fails without logging the rows."""
    marker = "gulnaarshoes"
    body = {
        "action": "transfer",
        "caller": "hive:someaccount",
        "payload": {"amount": "10", "to": [[f"hive:{marker}", "10", "up"]]},
    }
    op = {**VSC_CALL_OP, "json": json.dumps(body), "required_auths": ["someaccount"]}
    with pytest.raises(ValueError) as exc_info:
        op_any_or_base(op)
    _assert_public_error_omits_body(exc_info.value, marker)


def _magi_event(custom_jsons, to_addr="hive:bob", from_addr="hive:alice"):
    from decimal import Decimal

    from v4vapp_backend_v2.magi.magi_classes import MagiBTCTransferEvent

    class _SetConv:
        def is_unset(self) -> bool:
            return False

    return MagiBTCTransferEvent.model_construct(
        from_addr=from_addr,
        to_addr=to_addr,
        amount=Decimal("10"),
        indexer_tx_hash="ab" * 20,
        conv=_SetConv(),
        custom_jsons=custom_jsons,
        timestamp=datetime.now(tz=timezone.utc),
    )


def _transfer_op(caller: str, to: str, auth: str, payload_as_string: bool = False) -> dict:
    payload: dict | str = {"amount": "10", "to": to, "memo": "deposit #v4vapp"}
    if payload_as_string:
        payload = json.dumps(payload)
    body = {
        "net_id": "vsc-mainnet",
        "caller": caller,
        "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
        "action": "transfer",
        "payload": payload,
        "rc_limit": 1000,
    }
    return {
        **VSC_CALL_OP,
        "json": json.dumps(body),
        "required_auths": [auth],
    }


@pytest.mark.asyncio
async def test_process_magi_books_inbound_outbound_and_funding(monkeypatch):
    """The active server's transfers are booked. A second server-role account is not."""
    from v4vapp_backend_v2.process import process_magi

    booked: list[str] = []

    async def outbound(magi_transfer, vsc_call):
        booked.append("outbound")
        return []

    async def inbound(magi_transfer, vsc_call):
        booked.append("inbound" if vsc_call is not None else "evm-inbound")
        return []

    async def funding(magi_transfer, vsc_call):
        booked.append("funding")
        return []

    monkeypatch.setattr(process_magi, "magisats_outbound", outbound)
    monkeypatch.setattr(process_magi, "magisats_inbound", inbound)
    monkeypatch.setattr(process_magi, "magisats_funding", funding)

    inbound_op = CustomJson.model_validate(
        _transfer_op("hive:alice", "hive:someaccount", "alice", payload_as_string=True)
    )
    outbound_op = CustomJson.model_validate(
        _transfer_op("hive:someaccount", "hive:bob", "someaccount")
    )
    bare_inbound = CustomJson.model_validate(_transfer_op("hive:carol", "someaccount", "carol"))
    funding_op = CustomJson.model_validate(
        _transfer_op("hive:v4vapp.dhf", "hive:someaccount", "v4vapp.dhf")
    )
    other_server = CustomJson.model_validate(
        _transfer_op("hive:alice", "hive:devser.v4vapp", "alice")
    )
    did_that_looks_like_funding = CustomJson.model_validate(
        _transfer_op("did:pkh:eip155:1:v4vapp.dhf", "hive:someaccount", "alice")
    )
    assert isinstance(inbound_op.json_data, VSCCall)
    assert isinstance(outbound_op.json_data, VSCCall)
    assert isinstance(bare_inbound.json_data, VSCCall)
    assert isinstance(funding_op.json_data, VSCCall)
    assert isinstance(did_that_looks_like_funding.json_data, VSCCall)
    assert not isinstance(other_server.json_data, VSCCall)

    await process_magi.process_magi_btc_transfer_event(
        _magi_event([inbound_op, other_server], to_addr="hive:someaccount", from_addr="hive:alice")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([outbound_op], to_addr="hive:bob", from_addr="hive:someaccount")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([bare_inbound], to_addr="someaccount", from_addr="hive:carol")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([funding_op], to_addr="hive:someaccount", from_addr="hive:v4vapp.dhf")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([], to_addr="hive:someaccount", from_addr="did:pkh:eip155:1:0xabc")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event(
            [did_that_looks_like_funding],
            to_addr="hive:someaccount",
            from_addr="did:pkh:eip155:1:v4vapp.dhf",
        )
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([], to_addr="did:pkh:eip155:1:someaccount", from_addr="did:pkh:eip155:1:0xabc")
    )
    await process_magi.process_magi_btc_transfer_event(
        _magi_event([], to_addr="contract:someaccount", from_addr="hive:alice")
    )
    assert booked == ["inbound", "outbound", "inbound", "funding", "evm-inbound", "inbound"]


@pytest.mark.asyncio
async def test_process_magi_skip_warning_omits_body(monkeypatch):
    """A failed VSC parse logs the short id, not the custom_json body."""
    from v4vapp_backend_v2.process import process_magi

    marker = "DO_NOT_LOG_THIS_BODY"
    op = {
        **VSC_CALL_OP,
        "json": {
            "action": "mintBatch",
            "caller": "hive:threespeak-pro",
            "payload": {"amount": "1", "to": marker},
        },
        "required_auths": ["someaccount"],
    }
    custom_json = CustomJson.model_validate(op)
    assert isinstance(custom_json.json_data, dict)
    assert custom_json.is_watched is False

    call = VSCCall.model_construct(
        net_id="vsc-mainnet",
        caller="hive:someaccount",
        contract_id="vsc1",
        action="transfer",
        payload={"to": [[marker]]},
        rc_limit=1,
        intents=[],
    )
    custom_json = CustomJson.model_construct(
        cj_id="vsc.call",
        cj_type="custom_json",
        json_data=call,
        required_auths=["devser.v4vapp"],
        required_posting_auths=[],
        trx_id="ab" * 20,
        block_num=105775911,
        op_in_trx=1,
        timestamp=datetime.now(tz=timezone.utc),
    )
    assert custom_json.is_watched is True

    extras: list = []

    def warning(msg, *args, **kwargs):
        extras.append((msg, kwargs.get("extra")))

    monkeypatch.setattr(process_magi.logger, "warning", warning)
    await process_magi.process_magi_btc_transfer_event(_magi_event([custom_json]))
    assert extras
    assert marker not in str(extras)
    assert extras[0][1]["short_id"] == custom_json.short_id

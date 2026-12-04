"""Hive → Lightning payments stop when closed_get_lnd is set.

The reverse gateway flag, closed_get_hive, is not part of this check.
"""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.return_details_class import ReturnAction
from v4vapp_backend_v2.models.pay_req import PayReq
from v4vapp_backend_v2.process.process_transfer import (
    HIVE_TO_LIGHTNING_PAUSED_REASON,
    follow_on_transfer,
    memo_requests_lightning,
)

INVOICE_MEMO = "lnbc2500n1pj9exampleexampleexampleexample"
ADDRESS_MEMO = "alice@getalby.com"
LNURL_MEMO = "LNURL1DP68GURN8GHJ7ARGD9H8V"


class FakeLND:
    def __init__(self, connection_name=None):
        self.connection_name = connection_name

    async def disconnect(self):
        return None


@pytest.fixture
def configured(monkeypatch):
    """Load the local test config so a Transfer can be built without devhive."""
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH",
        Path("tests/data/config"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        Path("tests/data/config/logging"),
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    return InternalConfig(config_filename="config.yaml")


def _closed_config(closed: bool):
    return lambda: SimpleNamespace(data=SimpleNamespace(closed_get_lnd=closed))


def make_transfer(server_id: str, memo: str, amount: str) -> Transfer:
    op = Transfer(
        from_account="alice",
        to_account=server_id,
        memo=memo,
        amount=Amount(amount),
        timestamp=datetime.now(UTC),
        trx_id="abcdef1234567890abcdef1234567890abcdef12",
        op_type="transfer",
        block_num=123456,
    )
    op.conv = CryptoConv(hive=Decimal(1), msats=Decimal(1000), value=Decimal(1))
    return op


@pytest.fixture
def follow_on_mocks(monkeypatch):
    decode = AsyncMock(return_value=None)
    send = AsyncMock()
    reply = AsyncMock(return_value={"trx_id": "refund"})
    convert = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.perform_transfer_checks",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.check_user_limits",
        AsyncMock(return_value=""),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.decode_incoming_and_checks",
        decode,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.send_lightning_to_pay_req",
        send,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.reply_with_hive",
        reply,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.conversion_hive_to_keepsats",
        convert,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.LNDClient",
        FakeLND,
    )
    return SimpleNamespace(decode=decode, send=send, reply=reply, convert=convert)


def test_memo_requests_lightning_recognizes_invoice_address_and_lnurl():
    for memo in (INVOICE_MEMO, ADDRESS_MEMO, LNURL_MEMO):
        op = SimpleNamespace(d_memo=memo, memo=memo)
        assert memo_requests_lightning(op)
    plain = SimpleNamespace(d_memo="deposit #sats", memo="deposit #sats")
    assert not memo_requests_lightning(plain)


@pytest.mark.parametrize("amount", ["1.234 HIVE", "2.500 HBD"])
@pytest.mark.parametrize("memo", [INVOICE_MEMO, ADDRESS_MEMO, LNURL_MEMO])
async def test_closed_gateway_returns_hive_or_hbd(
    configured, follow_on_mocks, monkeypatch, amount, memo
):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.V4VConfig",
        _closed_config(True),
    )
    op = make_transfer(configured.server_id, memo, amount)

    await follow_on_transfer(op, nobroadcast=True)

    follow_on_mocks.decode.assert_not_called()
    follow_on_mocks.send.assert_not_called()
    follow_on_mocks.convert.assert_not_called()
    follow_on_mocks.reply.assert_awaited_once()
    details = follow_on_mocks.reply.await_args.kwargs["details"]
    assert details.action == ReturnAction.REFUND
    assert details.reason_str == HIVE_TO_LIGHTNING_PAUSED_REASON
    assert details.nobroadcast is True
    assert str(details.amount) == str(op.amount)
    assert details.amount.symbol == op.amount.symbol
    assert details.pay_to_cust_id == op.cust_id


async def test_open_gateway_still_decodes_lightning(configured, follow_on_mocks, monkeypatch):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.V4VConfig",
        _closed_config(False),
    )
    op = make_transfer(configured.server_id, INVOICE_MEMO, "1.000 HIVE")

    await follow_on_transfer(op, nobroadcast=True)

    follow_on_mocks.decode.assert_awaited_once()
    follow_on_mocks.reply.assert_not_called()
    follow_on_mocks.send.assert_not_called()


async def test_closed_gateway_still_accepts_keepsats_deposit(
    configured, follow_on_mocks, monkeypatch
):
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.V4VConfig",
        _closed_config(True),
    )
    op = make_transfer(configured.server_id, "deposit #sats", "3.000 HIVE")

    await follow_on_transfer(op, nobroadcast=True)

    follow_on_mocks.convert.assert_awaited_once()
    follow_on_mocks.decode.assert_not_called()
    follow_on_mocks.reply.assert_not_called()
    follow_on_mocks.send.assert_not_called()


async def test_closed_gateway_refunds_when_decode_finds_an_invoice(
    configured, follow_on_mocks, monkeypatch
):
    """A memo that does not look like Lightning still refunds if decode returns a payment request."""
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.V4VConfig",
        _closed_config(True),
    )
    follow_on_mocks.decode.return_value = PayReq.model_construct()
    op = make_transfer(configured.server_id, "please pay this", "4.000 HBD")

    await follow_on_transfer(op, nobroadcast=True)

    follow_on_mocks.decode.assert_awaited_once()
    follow_on_mocks.send.assert_not_called()
    details = follow_on_mocks.reply.await_args.kwargs["details"]
    assert details.reason_str == HIVE_TO_LIGHTNING_PAUSED_REASON
    assert details.amount.symbol == "HBD"
    assert str(details.amount) == str(op.amount)

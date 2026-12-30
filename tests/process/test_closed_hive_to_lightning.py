"""Hive and HBD conversions stop when closed_get_lnd is set.

The gate lives in conversion_hive_to_keepsats, which every Hive/HBD → sats
path uses. Lightning → Hive is not part of this check.
"""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.conversion.hive_to_keepsats import (
    HIVE_TO_LIGHTNING_PAUSED_REASON,
    HiveConversionPaused,
    conversion_hive_to_keepsats,
)
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.return_details_class import ReturnAction
from v4vapp_backend_v2.models.pay_req import PayReq
from v4vapp_backend_v2.process.process_transfer import follow_on_transfer

INVOICE_MEMO = "lnbc2500n1pj9exampleexampleexampleexample"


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
def paused_refund(monkeypatch):
    """Closed gateway, with the refund and any quote calculation stubbed."""
    reply = AsyncMock(return_value={"trx_id": "refund"})
    calc = AsyncMock(side_effect=AssertionError("conversion must not run"))
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.V4VConfig",
        _closed_config(True),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.reply_with_hive",
        reply,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.calc_hive_to_keepsats",
        calc,
    )
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    return SimpleNamespace(reply=reply, calc=calc)


@pytest.fixture
def follow_on_mocks(monkeypatch):
    decode = AsyncMock(return_value=None)
    send = AsyncMock()
    reply = AsyncMock(return_value={"trx_id": "refund"})
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.recover_negative_balance_from_hive_receipt",
        AsyncMock(return_value=False),
    )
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
        AsyncMock(return_value={"trx_id": "other"}),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.reply_with_hive",
        reply,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.LNDClient",
        FakeLND,
    )
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    return SimpleNamespace(decode=decode, send=send, reply=reply)


@pytest.mark.parametrize("amount", ["1.234 HIVE", "2.500 HBD"])
async def test_closed_gateway_refunds_from_conversion(configured, paused_refund, amount):
    op = make_transfer(configured.server_id, "deposit #sats", amount)

    with pytest.raises(HiveConversionPaused):
        await conversion_hive_to_keepsats(
            server_id=configured.server_id,
            cust_id=op.cust_id,
            tracked_op=op,
            nobroadcast=True,
        )

    paused_refund.calc.assert_not_called()
    paused_refund.reply.assert_awaited_once()
    details = paused_refund.reply.await_args.kwargs["details"]
    assert details.action == ReturnAction.REFUND
    assert details.reason_str == HIVE_TO_LIGHTNING_PAUSED_REASON
    assert details.nobroadcast is True
    assert str(details.amount) == str(op.amount)
    assert details.amount.symbol == op.amount.symbol
    assert details.pay_to_cust_id == op.cust_id


async def test_closed_gateway_refunds_only_once(configured, paused_refund):
    op = make_transfer(configured.server_id, "deposit #sats", "5.000 HIVE")
    kwargs = {
        "server_id": configured.server_id,
        "cust_id": op.cust_id,
        "tracked_op": op,
        "nobroadcast": True,
    }
    with pytest.raises(HiveConversionPaused):
        await conversion_hive_to_keepsats(**kwargs)
    with pytest.raises(HiveConversionPaused):
        await conversion_hive_to_keepsats(**kwargs)

    paused_refund.reply.assert_awaited_once()
    paused_refund.calc.assert_not_called()


async def test_closed_gateway_still_books_a_payment_already_sent(
    configured, paused_refund, monkeypatch
):
    """The pause stops a new conversion. It must not refund a payment already sent."""
    calc = AsyncMock(side_effect=RuntimeError("book the sent payment"))
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.calc_hive_to_keepsats",
        calc,
    )
    op = make_transfer(configured.server_id, INVOICE_MEMO, "1.000 HIVE")

    with pytest.raises(RuntimeError, match="book the sent payment"):
        await conversion_hive_to_keepsats(
            server_id=configured.server_id,
            cust_id=op.cust_id,
            tracked_op=op,
            nobroadcast=True,
            payment_already_sent=True,
        )

    calc.assert_awaited_once()
    paused_refund.reply.assert_not_called()


async def test_open_gateway_still_converts(configured, monkeypatch):
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.V4VConfig",
        _closed_config(False),
    )
    calc = AsyncMock(side_effect=RuntimeError("gate is open"))
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.calc_hive_to_keepsats",
        calc,
    )
    reply = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.conversion.hive_to_keepsats.reply_with_hive",
        reply,
    )
    op = make_transfer(configured.server_id, "deposit #sats", "3.000 HIVE")

    with pytest.raises(RuntimeError, match="gate is open"):
        await conversion_hive_to_keepsats(
            server_id=configured.server_id,
            cust_id=op.cust_id,
            tracked_op=op,
            nobroadcast=True,
        )

    calc.assert_awaited_once()
    reply.assert_not_called()


async def test_follow_on_keepsats_deposit_is_refunded(configured, follow_on_mocks, paused_refund):
    op = make_transfer(configured.server_id, "v4vapp-test Deposit to #SATS", "5.000 HIVE")

    await follow_on_transfer(op, nobroadcast=True)

    paused_refund.calc.assert_not_called()
    follow_on_mocks.decode.assert_not_called()
    follow_on_mocks.send.assert_not_called()
    paused_refund.reply.assert_awaited_once()
    details = paused_refund.reply.await_args.kwargs["details"]
    assert details.reason_str == HIVE_TO_LIGHTNING_PAUSED_REASON
    assert str(details.amount) == "5.000 HIVE"


async def test_follow_on_does_not_pay_lightning_when_closed(
    configured, follow_on_mocks, paused_refund
):
    follow_on_mocks.decode.return_value = PayReq.model_construct()
    op = make_transfer(configured.server_id, INVOICE_MEMO, "4.000 HBD")

    await follow_on_transfer(op, nobroadcast=True)

    follow_on_mocks.decode.assert_awaited_once()
    follow_on_mocks.send.assert_not_called()
    paused_refund.calc.assert_not_called()
    details = paused_refund.reply.await_args.kwargs["details"]
    assert details.reason_str == HIVE_TO_LIGHTNING_PAUSED_REASON
    assert details.amount.symbol == "HBD"

"""A balance-request receipt clears a negative keepsats balance before the Hive goes back."""

from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from v4vapp_backend_v2.conversion.hive_to_keepsats import HiveConversionPaused
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.process.balance_request import reply_with_balance_request
from v4vapp_backend_v2.process.process_payment import ReceiptRecoveryBooked


@pytest.fixture(autouse=True)
def no_debt_settlement(monkeypatch: pytest.MonkeyPatch):
    """These tests cover the older keepsats recovery. Debt settlement is separate."""
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.recover_negative_balance_from_hive_receipt",
        AsyncMock(return_value=False),
    )


@pytest.fixture(autouse=True)
def set_base_config_path_combined(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        Path(test_config_path, "logging/"),
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)


def _transfer() -> Transfer:
    return Transfer.model_construct(
        cust_id="alice",
        to_account="v4vapp",
        op_type="transfer",
        d_memo="balance",
        amount=AmountPyd(amount=Amount("20.000 HIVE")),
        change_amount=None,
        change_memo=None,
        conv=None,
        replies=None,
    )


def _patch_send(monkeypatch, sent: dict):
    async def fake_send(**kwargs):
        sent["transfer"] = kwargs
        return {"trx_id": "bal"}

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.send_transfer",
        fake_send,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.get_verified_hive_client",
        AsyncMock(return_value=(object(), "v4vapp")),
    )
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "sid"), raising=False)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(Transfer, "add_reply", lambda self, **kwargs: None)
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.leftover_transfer_already_queued",
        AsyncMock(return_value=False),
    )


@pytest.mark.asyncio
async def test_balance_request_returns_hive_left_after_clearing_sats_debt(monkeypatch):
    sent = {}

    async def fake_recover(tracked_op, cust_id, nobroadcast=False, quote=None, balance_msats=None):
        tracked_op.change_amount = AmountPyd(amount=Amount("19.000 HIVE"))
        tracked_op.change_memo = "converted"
        return Decimal(434_393)

    async def fake_outstanding(cust_id, amount):
        sent["outstanding"] = amount
        return amount

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(-434_393), type("B", (), {"msats": Decimal(-434_393)})())),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.check_for_outstanding_hive_balance",
        fake_outstanding,
    )
    _patch_send(monkeypatch, sent)

    await reply_with_balance_request(_transfer(), nobroadcast=True)

    assert str(sent["outstanding"]) == "19.000 HIVE"
    assert str(sent["transfer"]["amount"]) == "19.000 HIVE"
    assert "0 msats" in sent["transfer"]["memo"]
    assert "converted" not in sent["transfer"]["memo"]
    assert sent["transfer"]["to_account"] == "alice"


@pytest.mark.asyncio
async def test_balance_request_without_debt_returns_the_deposit(monkeypatch):
    sent = {}

    async def fake_outstanding(cust_id, amount):
        sent["outstanding"] = amount
        return amount

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        AsyncMock(return_value=Decimal(0)),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(1_000), type("B", (), {"msats": Decimal(1_000)})())),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.check_for_outstanding_hive_balance",
        fake_outstanding,
    )
    _patch_send(monkeypatch, sent)

    await reply_with_balance_request(_transfer(), nobroadcast=True)

    assert str(sent["outstanding"]) == "20.000 HIVE"
    assert str(sent["transfer"]["amount"]) == "20.000 HIVE"
    assert "1000 msats" in sent["transfer"]["memo"]


@pytest.mark.asyncio
async def test_balance_request_stops_when_recovery_pauses(monkeypatch):
    send = AsyncMock()

    async def fake_recover(*args, **kwargs):
        raise HiveConversionPaused("paused")

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(-1), type("B", (), {"msats": Decimal(-1)})())),
    )
    monkeypatch.setattr("v4vapp_backend_v2.process.balance_request.send_transfer", send)
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)

    await reply_with_balance_request(_transfer(), nobroadcast=True)
    send.assert_not_called()


@pytest.mark.asyncio
async def test_balance_request_stops_when_recovery_is_already_booked(monkeypatch):
    send = AsyncMock()

    async def fake_recover(*args, **kwargs):
        raise ReceiptRecoveryBooked("already booked")

    recorded = {}

    def fake_add_reply(self, **kwargs):
        recorded.update(kwargs)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(-1), type("B", (), {"msats": Decimal(-1)})())),
    )
    monkeypatch.setattr("v4vapp_backend_v2.process.balance_request.send_transfer", send)
    monkeypatch.setattr(Transfer, "add_reply", fake_add_reply)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "gid"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "sid"), raising=False)

    await reply_with_balance_request(_transfer(), nobroadcast=True)
    send.assert_not_called()
    assert recorded["reply_id"] == "gid_recovery_booked"
    assert recorded["reply_type"] == "hive_error"
    assert "already on the ledger" in recorded["reply_message"]


@pytest.mark.asyncio
async def test_balance_request_does_not_recheck_an_existing_change(monkeypatch):
    """A retry must send the stored amount and must not shrink it again."""
    sent = {}
    transfer = _transfer()
    transfer.change_amount = AmountPyd(amount=Amount("10.000 HIVE"))

    async def fail_outstanding(cust_id, amount):
        raise AssertionError("outstanding check must not run on a stored change")

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        AsyncMock(return_value=Decimal(0)),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(1_000), type("B", (), {"msats": Decimal(1_000)})())),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.check_for_outstanding_hive_balance",
        fail_outstanding,
    )
    _patch_send(monkeypatch, sent)

    await reply_with_balance_request(transfer, nobroadcast=True)
    assert str(sent["transfer"]["amount"]) == "10.000 HIVE"


@pytest.mark.asyncio
async def test_balance_request_does_not_resend_a_queued_reply(monkeypatch):
    transfer = _transfer()
    transfer.change_amount = AmountPyd(amount=Amount("10.000 HIVE"))
    transfer.change_memo = "stored reply"
    send = AsyncMock()
    recorded = {}

    def fake_add_reply(self, **kwargs):
        recorded.update(kwargs)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        AsyncMock(return_value=Decimal(0)),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.keepsats_balance",
        AsyncMock(return_value=(Decimal(1_000), type("B", (), {"msats": Decimal(1_000)})())),
    )
    monkeypatch.setattr("v4vapp_backend_v2.process.balance_request.send_transfer", send)
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.get_verified_hive_client",
        AsyncMock(return_value=(object(), "v4vapp")),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.balance_request.leftover_transfer_already_queued",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(Transfer, "add_reply", fake_add_reply)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "gid"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "sid"), raising=False)

    await reply_with_balance_request(transfer, nobroadcast=True)
    send.assert_not_called()
    assert transfer.change_memo == "stored reply"
    assert recorded["reply_id"] == "gid_leftover_pending"

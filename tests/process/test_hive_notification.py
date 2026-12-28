from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from v4vapp_backend_v2.conversion.hive_to_keepsats import HiveConversionPaused
from v4vapp_backend_v2.hive.hive_extras import HiveTransferError
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.process.hive_notification import reply_with_hive
from v4vapp_backend_v2.process.process_payment import ReceiptRecoveryBooked


@pytest.fixture(autouse=True)
def set_base_config_path_combined(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    test_config_logging_path = Path(test_config_path, "logging/")
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        test_config_logging_path,
    )
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
    yield
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.InternalConfig._instance", None
    )  # Resetting InternalConfig instance


# helper to produce a minimal Transfer object for tracked_op


def make_transfer_op() -> Transfer:
    # build with construct and supply the few attributes we will read later
    tx = Transfer.model_construct(
        group_id="GID",
        short_id="SID",
        op_type="transfer",
        log_extra={},
    )
    return tx


@pytest.mark.asyncio
async def test_reply_with_hive_force_custom_json(monkeypatch):
    """reply_with_hive should honour the force_custom_json flag."""
    sent = {"transfer": False, "custom": False}

    async def fake_send_transfer(*args, **kwargs):
        sent["transfer"] = True
        return {"trx_id": "t"}

    async def fake_send_custom_json(*args, **kwargs):
        sent["custom"] = True
        return {"trx_id": "cj"}

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        fake_send_transfer,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_custom_json",
        fake_send_custom_json,
    )
    # Make sure LockStr thinks the ID is a Hive account regardless of input
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.LockStr.is_hive",
        True,
        raising=False,
    )

    # stub Hive client so we don't need real credentials
    async def fake_hive_client(nobroadcast=False):
        return (object(), "server")

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_verified_hive_client",
        fake_hive_client,
    )
    # override Transfer.log_extra property so it does not try to compute
    # fields that are missing on our constructed object
    monkeypatch.setattr(
        Transfer,
        "log_extra",
        property(lambda self: {}),
        raising=False,
    )
    # ensure group_id and short_id properties can be accessed without needing block_num etc
    monkeypatch.setattr(
        Transfer,
        "group_id",
        property(lambda self: "dummy_group"),
        raising=False,
    )
    monkeypatch.setattr(
        Transfer,
        "short_id",
        property(lambda self: "dummy_short"),
        raising=False,
    )

    # prevent any save call from touching a database
    async def fake_save(self, *args, **kwargs):
        return {}

    monkeypatch.setattr(Transfer, "save", fake_save, raising=False)

    # stub balance lookup to avoid mongo access
    async def fake_check(cust_id, amount):
        return amount

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.check_for_outstanding_hive_balance",
        fake_check,
    )
    # stub getting hive amount so conversion logic sees a known symbol
    from v4vapp_backend_v2.hive.hive_extras import Amount

    def fake_get_amt(trx):
        return Amount("1 HIVE")

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_hive_amount_from_trx_reply",
        fake_get_amt,
    )

    # prepare details object for both calls
    details = HiveReturnDetails(
        tracked_op=make_transfer_op(),
        original_memo="memo",
        action=ReturnAction.CHANGE,
        pay_to_cust_id="someone",
        msats=Decimal(1000),
        force_custom_json=True,
    )

    await reply_with_hive(details)
    assert not sent["transfer"], "transfer should not be called when force flag is set"
    assert sent["custom"], "custom_json must be sent when force flag is set"

    # clearing and test reverse behaviour
    sent["transfer"] = False
    sent["custom"] = False
    details.force_custom_json = False
    await reply_with_hive(details)
    assert sent["transfer"], "transfer should be used when force flag is cleared"
    assert not sent["custom"], "custom_json should not be used when not forced"


def _deposit(amount: str = "20.000 HIVE") -> Transfer:
    op = Transfer.model_construct(
        group_id="GID",
        short_id="SID",
        op_type="transfer",
        cust_id="alice",
        to_account="v4vapp",
        amount=AmountPyd(amount=Amount(amount)),
        change_amount=None,
        change_memo=None,
        log_extra={},
    )
    return op


@pytest.mark.asyncio
async def test_refund_of_a_hive_receipt_clears_negative_keepsats(monkeypatch):
    """The sats debt is taken from the deposit, and the refusal reason stays on the reply."""
    sent = {}

    async def fake_send_transfer(**kwargs):
        sent["transfer"] = kwargs
        return {"trx_id": "t"}

    async def fake_recover(tracked_op, cust_id, nobroadcast=False, quote=None):
        sent["cust_id"] = cust_id
        tracked_op.change_amount = AmountPyd(amount=Amount("19.000 HIVE"))
        tracked_op.change_memo = "Deposit 1.000 HIVE to 434 sats"
        return Decimal(434_393)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        fake_send_transfer,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.LockStr.is_hive",
        True,
        raising=False,
    )

    async def fake_hive_client(nobroadcast=False):
        return (object(), "server")

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_verified_hive_client",
        fake_hive_client,
    )
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.check_for_outstanding_hive_balance",
        AsyncMock(side_effect=lambda cust_id, amount: amount),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.PendingTransaction.find",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_hive_amount_from_trx_reply",
        lambda trx: Amount("19.000 HIVE"),
    )
    monkeypatch.setattr(Transfer, "update_quote", AsyncMock())
    monkeypatch.setattr(Transfer, "last_quote", SimpleNamespace(), raising=False)

    deposit = AmountPyd(amount=Amount("20.000 HIVE"))
    op = _deposit()
    op.amount = deposit
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="lnbc limit",
        action=ReturnAction.REFUND,
        reason_str="Processing error: Lightning conversions for alice are over the limit",
        amount=deposit,
        pay_to_cust_id="v4vapp.sus",
    )
    trx = await reply_with_hive(details)

    assert trx["trx_id"] == "t"
    assert sent["cust_id"] == "alice"
    assert str(sent["transfer"]["amount"]) == "19.000 HIVE"
    assert sent["transfer"]["to_account"] == "v4vapp.sus"
    memo = sent["transfer"]["memo"]
    assert memo.startswith("Processing error: Lightning conversions for alice")
    assert "Deposit 1.000 HIVE" not in memo


@pytest.mark.asyncio
async def test_dust_refund_does_not_convert_the_deposit(monkeypatch):
    called = {"recover": False}

    async def fake_recover(*args, **kwargs):
        called["recover"] = True
        return Decimal(0)

    async def fake_send_transfer(**kwargs):
        called["amount"] = kwargs["amount"]
        return {"trx_id": "t"}

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        fake_send_transfer,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.LockStr.is_hive",
        True,
        raising=False,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_verified_hive_client",
        AsyncMock(return_value=(object(), "server")),
    )
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.check_for_outstanding_hive_balance",
        AsyncMock(side_effect=lambda cust_id, amount: amount),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_hive_amount_from_trx_reply",
        lambda trx: Amount("0.001 HIVE"),
    )
    monkeypatch.setattr(Transfer, "update_quote", AsyncMock())
    monkeypatch.setattr(Transfer, "last_quote", SimpleNamespace(), raising=False)

    details = HiveReturnDetails(
        tracked_op=_deposit("20.000 HIVE"),
        original_memo="invoice",
        action=ReturnAction.REFUND,
        reason_str="Lightning payment failed",
        amount=AmountPyd(amount=Amount("0.001 HIVE")),
        pay_to_cust_id="alice",
    )
    await reply_with_hive(details)

    assert called["recover"] is False
    assert str(called["amount"]) == "0.001 HIVE"


@pytest.mark.asyncio
async def test_paused_recovery_does_not_send_a_second_refund(monkeypatch):
    async def fake_recover(*args, **kwargs):
        raise HiveConversionPaused("paused")

    send = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        send,
    )
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)

    deposit = AmountPyd(amount=Amount("5.000 HIVE"))
    op = _deposit("5.000 HIVE")
    op.amount = deposit
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="deposit",
        action=ReturnAction.REFUND,
        reason_str="Conversions to Lightning Sats are temporarily paused",
        amount=deposit,
        pay_to_cust_id="alice",
    )
    assert await reply_with_hive(details) == {}
    send.assert_not_called()


@pytest.mark.asyncio
async def test_booked_recovery_does_not_refund_the_deposit(monkeypatch):
    async def fake_recover(*args, **kwargs):
        raise ReceiptRecoveryBooked("already booked")

    send = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        send,
    )
    recorded = {}

    def fake_add_reply(self, **kwargs):
        recorded.update(kwargs)

    monkeypatch.setattr(Transfer, "add_reply", fake_add_reply)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)

    deposit = AmountPyd(amount=Amount("20.000 HIVE"))
    op = _deposit("20.000 HIVE")
    op.amount = deposit
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="deposit",
        action=ReturnAction.REFUND,
        reason_str="Processing error: over the limit",
        amount=deposit,
        pay_to_cust_id="alice",
    )
    assert await reply_with_hive(details) == {}
    send.assert_not_called()
    assert recorded["reply_id"] == "dummy_group_recovery_booked"
    assert recorded["reply_type"] == "hive_error"
    assert "already on the ledger" in recorded["reply_message"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("force_custom_json", "is_hive"),
    [(True, True), (False, False)],
)
async def test_refund_does_not_convert_when_the_leftover_cannot_be_sent(
    monkeypatch, force_custom_json, is_hive
):
    called = {"recover": False}

    async def fake_recover(*args, **kwargs):
        called["recover"] = True
        return Decimal(0)

    async def fake_send_custom_json(*args, **kwargs):
        called["custom"] = True
        return {"trx_id": "cj"}

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        fake_recover,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_custom_json",
        fake_send_custom_json,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.LockStr.is_hive",
        is_hive,
        raising=False,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_verified_hive_client",
        AsyncMock(return_value=(object(), "server")),
    )
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)
    monkeypatch.setattr(Transfer, "save", AsyncMock())

    deposit = AmountPyd(amount=Amount("20.000 HIVE"))
    op = _deposit()
    op.amount = deposit
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="deposit",
        action=ReturnAction.REFUND,
        reason_str="Processing error: over the limit",
        amount=deposit,
        pay_to_cust_id="alice",
        force_custom_json=force_custom_json,
    )
    await reply_with_hive(details)

    assert called["recover"] is False
    assert called["custom"] is True


def _patch_reply_shell(monkeypatch, recorded: dict):
    def fake_add_reply(self, **kwargs):
        recorded.update(kwargs)

    monkeypatch.setattr(Transfer, "add_reply", fake_add_reply)
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    monkeypatch.setattr(Transfer, "log_extra", property(lambda self: {}), raising=False)
    monkeypatch.setattr(Transfer, "group_id", property(lambda self: "dummy_group"), raising=False)
    monkeypatch.setattr(Transfer, "short_id", property(lambda self: "dummy_short"), raising=False)
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.LockStr.is_hive",
        True,
        raising=False,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.get_verified_hive_client",
        AsyncMock(return_value=(object(), "server")),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.check_for_outstanding_hive_balance",
        AsyncMock(side_effect=lambda cust_id, amount: amount),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_payment.recover_negative_keepsats_from_receipt",
        AsyncMock(return_value=Decimal(0)),
    )


@pytest.mark.asyncio
async def test_refund_does_not_send_a_leftover_that_is_already_queued(monkeypatch):
    send = AsyncMock()
    recorded = {}
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        send,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.PendingTransaction.find",
        AsyncMock(return_value=object()),
    )
    _patch_reply_shell(monkeypatch, recorded)

    deposit = AmountPyd(amount=Amount("20.000 HIVE"))
    op = _deposit()
    op.amount = deposit
    op.change_amount = AmountPyd(amount=Amount("19.000 HIVE"))
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="deposit",
        action=ReturnAction.REFUND,
        reason_str="Processing error: over the limit",
        amount=deposit,
        pay_to_cust_id="alice",
    )
    assert await reply_with_hive(details) == {}
    send.assert_not_called()
    assert recorded["reply_id"] == "dummy_group_leftover_pending"
    assert "queued and will be resent" in recorded["reply_message"]


@pytest.mark.asyncio
async def test_failed_leftover_send_is_left_on_the_resend_queue(monkeypatch):
    send = AsyncMock(side_effect=HiveTransferError("not enough hive"))
    recorded = {}
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.send_transfer",
        send,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.hive_notification.PendingTransaction.find",
        AsyncMock(side_effect=[None, object()]),
    )
    _patch_reply_shell(monkeypatch, recorded)

    deposit = AmountPyd(amount=Amount("20.000 HIVE"))
    op = _deposit()
    op.amount = deposit
    op.change_amount = AmountPyd(amount=Amount("19.000 HIVE"))
    details = HiveReturnDetails(
        tracked_op=op,
        original_memo="deposit",
        action=ReturnAction.REFUND,
        reason_str="Processing error: over the limit",
        amount=deposit,
        pay_to_cust_id="alice",
    )
    assert await reply_with_hive(details) == {}
    send.assert_called_once()
    assert recorded["reply_id"] == "dummy_group_leftover_pending"
    assert "not enough hive" in recorded["reply_error"]


@pytest.mark.asyncio
async def test_process_invoice_sets_force_flag(monkeypatch):
    """process_lightning_receipt_stage_2 should mark low‑value invoices."""

    from v4vapp_backend_v2.models.invoice_models import Invoice
    from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt_stage_2

    def make_invoice(sats: Decimal):
        # memo includes #sats so that recv_currency property returns SATS rather
        # than the default HIVE (which would trigger the conversion path).
        inv = Invoice.model_construct(
            cust_id="bob",
            is_lndtohive=True,
            value=sats,
            value_msat=sats * 1000,
            memo="#sats",
            group_id="gid",
            short_id="sid",
            op_type="invoice",
        )
        return inv

    captured = {}

    async def fake_reply(details, nobroadcast=False):
        captured["details"] = details
        return {}

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.reply_with_hive",
        fake_reply,
    )

    async def fake_check_user_limits(extra_spend_msats, cust_id):
        return ""

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.check_user_limits",
        fake_check_user_limits,
    )

    threshold = V4VConfig().data.force_custom_json_payment_sats
    assert threshold > 0

    # below threshold should force
    invoice = make_invoice(Decimal(threshold) - Decimal(10))
    await process_lightning_receipt_stage_2(invoice)
    assert captured["details"].force_custom_json is True

    # above threshold should not force
    invoice = make_invoice(Decimal(threshold) + Decimal(10))
    captured.clear()
    await process_lightning_receipt_stage_2(invoice)
    assert captured["details"].force_custom_json is False

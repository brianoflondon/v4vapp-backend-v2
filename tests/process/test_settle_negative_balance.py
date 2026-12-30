"""A receipt clears negative Hive, HBD, and sats before any other use of the funds."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from nectar.amount import Amount

from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.helpers.crypto_prices import QuoteResponse
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.hive_models.op_transfer import Transfer
from v4vapp_backend_v2.hive_models.return_details_class import ReturnAction
from v4vapp_backend_v2.models.invoice_models import Invoice, InvoiceState
from v4vapp_backend_v2.process.process_overwatch import Overwatch
from v4vapp_backend_v2.process.settle_negative_balance import (
    plan_debt_settlement,
    recover_negative_balance_from_hive_receipt,
    recover_negative_balance_from_lightning,
)

QUOTE = QuoteResponse(
    hive_usd=Decimal("0.2"),
    hbd_usd=Decimal(1),
    btc_usd=Decimal(100_000),
    source="test",
    fetch_date=datetime(2026, 12, 30, tzinfo=UTC),
)


def _plan(**kwargs):
    defaults = {
        "receipt": Decimal(100),
        "receipt_unit": Currency.HBD,
        "hive": Decimal(0),
        "hbd": Decimal(100),
        "msats": Decimal(0),
        "receipt_on_card": True,
        "cross_cost": {},
    }
    defaults.update(kwargs)
    return plan_debt_settlement(**defaults)


def test_no_debt_is_left_for_normal_processing():
    plan = _plan()
    assert plan.handled is False
    assert plan.leftover == Decimal(100)


def test_hbd_debt_keeps_the_ceil_and_returns_the_surplus():
    # Post-deposit balance still carries the 95.714097 debt: 100 - 95.714097.
    plan = _plan(hbd=Decimal("4.285903"), msats=Decimal(-1))
    assert plan.handled is True
    assert plan.retained == Decimal("95.715")
    assert plan.leftover == Decimal("4.285")
    assert plan.clears[0].unit == Currency.HBD
    assert plan.clears[0].native_amount == Decimal("95.714097")
    assert len(plan.clears) == 1


def test_quantized_card_balance_keeps_three_decimals():
    # keepsats_balance reports HBD to 0.001, so -95.714097 is seen as -95.714.
    plan = _plan(hbd=Decimal("4.286"))
    assert plan.retained == Decimal("95.714")
    assert plan.leftover == Decimal("4.286")


def test_deposit_smaller_than_the_debt_is_kept_and_nothing_is_sent():
    plan = _plan(receipt=Decimal(10), hbd=Decimal("-85.714"))
    assert plan.handled is True
    assert plan.retained == Decimal(10)
    assert plan.leftover == Decimal(0)
    assert plan.clears[0].native_amount == Decimal(10)


def test_one_msat_does_not_stop_an_hbd_deposit():
    plan = _plan(msats=Decimal(-1))
    assert plan.handled is False


def test_one_msat_is_cleared_from_incoming_sats():
    plan = _plan(
        receipt=Decimal(200_000),
        receipt_unit=Currency.MSATS,
        hbd=Decimal(0),
        msats=Decimal(-1),
        receipt_on_card=False,
    )
    assert plan.handled is True
    assert plan.retained == Decimal(1)
    assert plan.leftover == Decimal(199_999)
    assert plan.clears[0].unit == Currency.MSATS


def test_same_unit_then_other_hive_then_sats():
    plan = _plan(
        hbd=Decimal("4.286"),
        hive=Decimal(-10),
        msats=Decimal(-50_000),
        cross_cost={Currency.HIVE: Decimal(2), Currency.MSATS: Decimal("0.500")},
    )
    assert [clear.unit for clear in plan.clears] == [
        Currency.HBD,
        Currency.HIVE,
        Currency.MSATS,
    ]
    assert plan.clears[0].cost == Decimal("95.714")
    assert plan.clears[1].native_amount == Decimal(10)
    assert plan.clears[1].cost == Decimal(2)
    assert plan.clears[2].native_amount == Decimal(50_000)
    assert plan.clears[2].cost == Decimal("0.500")
    assert plan.leftover == Decimal("1.786")


def test_partial_cross_debt_sends_nothing_when_the_receipt_is_used_up():
    plan = _plan(
        receipt=Decimal(96),
        hbd=Decimal("0.286"),
        hive=Decimal(-10),
        cross_cost={Currency.HIVE: Decimal(2)},
    )
    assert plan.leftover == Decimal(0)
    assert plan.retained == Decimal(96)
    hive_clear = plan.clears[1]
    assert hive_clear.cost == Decimal("0.286")
    assert hive_clear.native_amount == Decimal("1.430")


def test_unpriced_cross_debt_keeps_the_whole_receipt():
    plan = _plan(
        hbd=Decimal("4.286"),
        hive=Decimal(-10),
        cross_cost={Currency.HIVE: None},
    )
    assert plan.handled is True
    assert plan.unpriced is True
    assert plan.retained == Decimal(100)
    assert plan.leftover == Decimal(0)
    assert [clear.unit for clear in plan.clears] == [Currency.HBD]


def test_lightning_clears_sats_then_hbd_and_continues_the_surplus():
    plan = _plan(
        receipt=Decimal(200_000),
        receipt_unit=Currency.MSATS,
        hive=Decimal(0),
        hbd=Decimal(-10),
        msats=Decimal(-50_000),
        receipt_on_card=False,
        cross_cost={Currency.HBD: Decimal(80_000)},
    )
    assert [clear.unit for clear in plan.clears] == [Currency.MSATS, Currency.HBD]
    assert plan.clears[0].cost == Decimal(50_000)
    assert plan.clears[1].native_amount == Decimal(10)
    assert plan.clears[1].cost == Decimal(80_000)
    assert plan.leftover == Decimal(70_000)


@pytest.fixture(autouse=True)
def debt_recovery_calls(monkeypatch):
    """Settlement tests do not write Overwatch state to Redis."""
    calls: list[tuple[str, str, str]] = []

    async def complete(
        self,
        trigger_group_id: str,
        trigger_short_id: str = "",
        flow_name: str = "hive_debt_recovery",
    ):
        calls.append((trigger_group_id, trigger_short_id, flow_name))

    monkeypatch.setattr(Overwatch, "complete_debt_recovery", complete)
    return calls


@pytest.fixture
def configured(monkeypatch):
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


def _transfer(server_id: str, amount: str) -> Transfer:
    return Transfer(
        from_account="alice",
        to_account=server_id,
        memo="repay",
        amount=Amount(amount),
        timestamp=datetime.now(UTC),
        trx_id="abcdef1234567890abcdef1234567890abcdef12",
        op_type="transfer",
        block_num=123456,
    )


def _balances(hive="0", hbd="0", msats="0"):
    details = SimpleNamespace(hive=Decimal(hive), hbd=Decimal(hbd), msats=Decimal(msats))
    return AsyncMock(return_value=(details.msats, details))


@pytest.mark.asyncio
async def test_hive_receipt_returns_only_the_surplus(configured, monkeypatch):
    reply = AsyncMock(return_value={"trx_id": "back"})
    saved = []

    async def save(self):
        saved.append(self)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="4.286", msats="-1"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )
    op = _transfer(configured.server_id, "100.000 HBD")

    assert await recover_negative_balance_from_hive_receipt(op, nobroadcast=True) is True

    assert saved == []
    details = reply.await_args.kwargs["details"]
    assert details.action == ReturnAction.CHANGE
    assert str(details.amount) == "4.286 HBD"
    assert details.pay_to_cust_id == "alice"
    assert details.nobroadcast is True
    assert details.reason_str == (
        "Recovering previous overpayment. "
        "Kept 95.714 HBD to clear a negative balance. Returning 4.286 HBD."
    )


@pytest.mark.asyncio
async def test_kept_deposit_replaces_the_invoice_memo(
    configured, monkeypatch, debt_recovery_calls
):
    op = _transfer(configured.server_id, "10.000 HBD")
    deposit = LedgerEntry.model_construct(
        group_id=op.group_id,
        short_id=op.short_id,
        ledger_type=LedgerType.CUSTOMER_HIVE_IN,
        description="Deposit: 10.000 HBD from alice ⚡️lnbc747690n1invoice",
        user_memo="⚡️lnbc747690n1invoice",
    )
    saved: list[tuple[LedgerEntry, bool]] = []

    async def load(group_id: str):
        if group_id == op.group_id:
            return deposit
        return None

    async def save(self, ignore_duplicates=False, upsert=False, reverse=False):
        saved.append((self, upsert))

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="-5"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        load,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    reply = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )

    assert await recover_negative_balance_from_hive_receipt(op, nobroadcast=True) is True

    reply.assert_not_called()
    assert saved == [(deposit, True)]
    assert deposit.ledger_type is LedgerType.CUSTOMER_HIVE_IN
    assert deposit.user_memo == "Kept 10.000 HBD to clear a negative balance."
    assert deposit.description.startswith(deposit.user_memo)
    assert f"from alice to {configured.server_id}" in deposit.description
    assert "lnbc" not in deposit.user_memo
    assert "lnbc" not in deposit.description
    assert debt_recovery_calls == [(op.group_id, op.short_id, "hive_debt_recovery")]


@pytest.mark.asyncio
async def test_surplus_deposit_memo_says_what_is_returned(
    configured, monkeypatch, debt_recovery_calls
):
    op = _transfer(configured.server_id, "100.000 HBD")
    deposit = LedgerEntry.model_construct(
        group_id=op.group_id,
        short_id=op.short_id,
        ledger_type=LedgerType.CUSTOMER_HIVE_IN,
        description="Deposit: 100.000 HBD from alice ⚡️lnbc747690n1invoice",
        user_memo="⚡️lnbc747690n1invoice",
    )
    saved: list[LedgerEntry] = []

    async def load(group_id: str):
        if group_id == op.group_id:
            return deposit
        return None

    async def save(self, ignore_duplicates=False, upsert=False, reverse=False):
        saved.append(self)

    reply = AsyncMock(return_value={"trx_id": "back"})
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="4.286", msats="-1"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        load,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )

    assert await recover_negative_balance_from_hive_receipt(op, nobroadcast=True) is True

    assert saved == [deposit]
    assert deposit.ledger_type is LedgerType.CUSTOMER_HIVE_IN
    assert deposit.user_memo == "Kept 95.714 HBD to clear a negative balance. Returning 4.286 HBD."
    assert reply.await_args.kwargs["details"].reason_str == (
        f"Recovering previous overpayment. {deposit.user_memo}"
    )
    assert "lnbc" not in deposit.description
    assert debt_recovery_calls == [(op.group_id, op.short_id, "hive_debt_recovery")]


@pytest.mark.asyncio
async def test_unpriced_hive_debt_holds_the_deposit_without_converting(
    configured, monkeypatch, debt_recovery_calls
):
    op = _transfer(configured.server_id, "10.000 HBD")
    deposit = LedgerEntry.model_construct(
        group_id=op.group_id,
        short_id=op.short_id,
        ledger_type=LedgerType.CUSTOMER_HIVE_IN,
        description="Deposit: 10.000 HBD from alice",
        user_memo="repay",
    )
    saved: list[LedgerEntry] = []

    async def load(group_id: str):
        if group_id == op.group_id:
            return deposit
        return None

    async def save(self, ignore_duplicates=False, upsert=False, reverse=False):
        saved.append(self)

    reply = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hive="-10", hbd="10"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        load,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )

    assert await recover_negative_balance_from_hive_receipt(op, nobroadcast=True) is True

    reply.assert_not_called()
    assert saved == [deposit]
    assert deposit.ledger_type is LedgerType.CUSTOMER_HIVE_IN
    assert deposit.user_memo == (
        "Held 10.000 HBD. A negative balance could not be priced, "
        "so this deposit was not converted."
    )
    assert "lnbc" not in deposit.description
    assert debt_recovery_calls == [(op.group_id, op.short_id, "hive_debt_recovery")]


@pytest.mark.asyncio
async def test_cross_currency_debt_is_journaled_once(configured, monkeypatch):
    reply = AsyncMock(return_value={"trx_id": "back"})
    saved: list[LedgerEntry] = []

    async def save(self):
        saved.append(self)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hive="-10", hbd="100"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )

    assert await recover_negative_balance_from_hive_receipt(
        _transfer(configured.server_id, "100.000 HBD"), nobroadcast=True
    )

    assert len(saved) == 1
    entry = saved[0]
    assert entry.ledger_type is LedgerType.DEBT_SETTLE
    assert entry.debit_unit is Currency.HBD
    assert entry.debit_amount == Decimal(2)
    assert entry.credit_unit is Currency.HIVE
    assert entry.credit_amount == Decimal(10)
    assert entry.debit.sub == "alice"
    assert entry.credit.sub == "alice"
    assert entry.is_completed
    assert str(reply.await_args.kwargs["details"].amount) == "98.000 HBD"


@pytest.mark.asyncio
async def test_existing_debt_row_is_not_booked_again(configured, monkeypatch):
    save = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hive="-10", hbd="100"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=object()),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        AsyncMock(return_value={}),
    )

    await recover_negative_balance_from_hive_receipt(
        _transfer(configured.server_id, "100.000 HBD"), nobroadcast=True
    )
    save.assert_not_called()


@pytest.mark.asyncio
async def test_server_and_suspense_receipts_are_skipped(configured):
    server = Transfer.model_construct(
        cust_id=configured.server_id,
        amount=AmountPyd(amount=Amount("10.000 HBD")),
    )
    suspense = Transfer.model_construct(
        cust_id="v4vapp.sus",
        amount=AmountPyd(amount=Amount("10.000 HBD")),
    )
    assert await recover_negative_balance_from_hive_receipt(server) is False
    assert await recover_negative_balance_from_hive_receipt(suspense) is False
    assert await recover_negative_balance_from_hive_receipt(SimpleNamespace()) is False


@pytest.mark.asyncio
async def test_follow_on_stops_before_lightning(configured, monkeypatch):
    from v4vapp_backend_v2.process.process_transfer import follow_on_transfer

    decode = AsyncMock(side_effect=AssertionError("lightning must not be decoded"))
    checks = AsyncMock(side_effect=AssertionError("bad-actor check must not run"))
    reply = AsyncMock(return_value={"trx_id": "back"})
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="4.286"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=QUOTE),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.reply_with_hive",
        reply,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.decode_incoming_and_checks",
        decode,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.perform_transfer_checks",
        checks,
    )

    class FakeLND:
        def __init__(self, connection_name=None):
            self.connection_name = connection_name

        async def disconnect(self):
            return None

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_transfer.LNDClient",
        FakeLND,
    )
    monkeypatch.setattr(Transfer, "save", AsyncMock())
    op = _transfer(configured.server_id, "100.000 HBD")
    op.conv = CryptoConv(hbd=Decimal(100), msats=Decimal(1), value=Decimal(100))

    await follow_on_transfer(op, nobroadcast=True)

    decode.assert_not_called()
    checks.assert_not_called()
    assert str(reply.await_args.kwargs["details"].amount) == "4.286 HBD"


def _invoice(**kwargs) -> Invoice:
    fields = {
        "cust_id": "alice",
        "is_lndtohive": True,
        "state": InvoiceState.SETTLED,
        "value": 200,
        "value_msat": 200_000,
        "memo": "#hbd",
        "r_hash": "abc123def4567890",
        "op_type": "invoice",
        "conv": CryptoConv(
            msats=Decimal(200_000),
            sats=Decimal(200),
            conv_from=Currency.MSATS,
            value=Decimal(200_000),
        ),
    }
    fields.update(kwargs)
    return Invoice.model_construct(**fields)


@pytest.mark.asyncio
async def test_lightning_journals_the_debt_and_returns_the_surplus(
    monkeypatch, debt_recovery_calls
):
    saved: list[LedgerEntry] = []

    async def save(self):
        saved.append(self)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.InternalConfig",
        lambda: SimpleNamespace(server_id="v4vapp"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="-10", msats="-50000"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(
            return_value=QuoteResponse(
                hive_usd=Decimal("0.2"),
                hbd_usd=Decimal("0.008"),
                btc_usd=Decimal(100_000),
                source="test",
                fetch_date=datetime(2026, 12, 30, tzinfo=UTC),
            )
        ),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )

    leftover = await recover_negative_balance_from_lightning(_invoice())

    assert leftover == 70_000
    assert [entry.credit_unit for entry in saved] == [Currency.MSATS, Currency.HBD]
    assert saved[0].debit.sub == "v4vapp"
    assert saved[0].credit.sub == "alice"
    assert saved[0].debit_amount == Decimal(50_000)
    assert saved[1].credit_amount == Decimal(10)
    assert saved[1].debit_amount == Decimal(80_000)
    assert all(entry.is_completed for entry in saved)
    assert debt_recovery_calls == []


@pytest.mark.asyncio
async def test_lightning_debt_that_uses_the_receipt_closes_overwatch(
    monkeypatch, debt_recovery_calls
):
    invoice = _invoice(value_msat=15_000_000, value=15_000)
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.InternalConfig",
        lambda: SimpleNamespace(server_id="v4vapp"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="-20"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(
            return_value=QuoteResponse(
                hive_usd=Decimal("0.2"),
                hbd_usd=Decimal(1),
                btc_usd=Decimal(100_000),
                source="test",
                fetch_date=datetime(2026, 12, 30, tzinfo=UTC),
            )
        ),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        AsyncMock(),
    )

    leftover = await recover_negative_balance_from_lightning(invoice)

    assert leftover == 0
    assert debt_recovery_calls == [(invoice.group_id, invoice.short_id, "lightning_debt_recovery")]


@pytest.mark.asyncio
async def test_unpriced_lightning_debt_keeps_every_sat(monkeypatch, debt_recovery_calls):
    saved: list[LedgerEntry] = []

    async def save(self):
        saved.append(self)

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.InternalConfig",
        lambda: SimpleNamespace(server_id="v4vapp"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.keepsats_balance",
        _balances(hbd="-10"),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.TrackedBaseModel.nearest_quote",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.load",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.settle_negative_balance.LedgerEntry.save",
        save,
    )

    invoice = _invoice()
    leftover = await recover_negative_balance_from_lightning(invoice)

    assert leftover == 0
    assert debt_recovery_calls == [(invoice.group_id, invoice.short_id, "lightning_debt_recovery")]
    assert len(saved) == 1
    assert saved[0].credit_unit is Currency.MSATS
    assert saved[0].credit_amount == Decimal(200_000)
    assert saved[0].debit.sub == "v4vapp"
    assert saved[0].credit.sub == "alice"


@pytest.mark.asyncio
async def test_lightning_receipt_does_not_continue_when_debt_uses_it_all(configured, monkeypatch):
    from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt

    sent = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.recover_negative_balance_from_lightning",
        AsyncMock(return_value=0),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.LedgerEntry.save",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.send_transfer_custom_json",
        sent,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.check_bad_hive_accounts",
        AsyncMock(side_effect=AssertionError("bad-actor check must not run")),
    )

    await process_lightning_receipt(_invoice(), nobroadcast=True)
    sent.assert_not_called()


@pytest.mark.asyncio
async def test_lightning_surplus_is_what_continues(configured, monkeypatch):
    from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt

    sent = AsyncMock(return_value={"trx_id": "json"})
    invoice = _invoice()
    monkeypatch.setattr(Invoice, "save", AsyncMock())
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.recover_negative_balance_from_lightning",
        AsyncMock(return_value=70_000),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.LedgerEntry.save",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.send_transfer_custom_json",
        sent,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.check_bad_hive_accounts",
        AsyncMock(return_value=None),
    )

    await process_lightning_receipt(invoice, nobroadcast=True)

    assert invoice.debt_recovery_msats == 70_000
    assert sent.await_args.kwargs["transfer"].msats == Decimal(70_000)
    assert sent.await_args.kwargs["transfer"].to_account == "alice"


@pytest.mark.asyncio
async def test_stage_2_converts_only_the_surplus(configured, monkeypatch):
    from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt_stage_2

    convert = AsyncMock()
    limits = AsyncMock(return_value="")
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.conversion_keepsats_to_hive",
        convert,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.check_user_limits",
        limits,
    )
    invoice = _invoice(debt_recovery_msats=70_000)

    await process_lightning_receipt_stage_2(invoice, nobroadcast=True)

    assert convert.await_args.kwargs["msats"] == Decimal(70_000)
    limits.assert_awaited_once()


@pytest.mark.asyncio
async def test_stage_2_stops_when_the_receipt_cleared_the_debt(configured, monkeypatch):
    from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt_stage_2

    convert = AsyncMock()
    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_invoice.conversion_keepsats_to_hive",
        convert,
    )
    await process_lightning_receipt_stage_2(_invoice(debt_recovery_msats=0))
    convert.assert_not_called()

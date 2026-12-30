"""Hive or HBD receipts repay a negative keepsats balance.

A Lightning payment skims the debt from the change. A receipt that is returned
with no payment uses a zero payment cost and skims the debt from the deposit.
"""

from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from nectar.amount import Amount

from tests.get_last_quote import last_quote
from v4vapp_backend_v2.accounting.ledger_entry_class import (
    LedgerEntry,
    LedgerEntryDuplicateException,
)
from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.conversion.calculate import (
    MINIMUM_CHANGE,
    hive_to_keepsats_calc,
    net_msats_recovering_negative_balance,
)
from v4vapp_backend_v2.conversion.hive_to_keepsats import HiveConversionPaused
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.process.process_payment import (
    ReceiptRecoveryBooked,
    hive_payment_conversion_msats,
    receipt_recovery_ledger_started,
    recover_negative_keepsats_from_receipt,
)


def _recover(
    deposit: str,
    payment_cost_msats: int,
    balance_msats: int | Decimal,
    currency: Currency = Currency.HIVE,
):
    amount = Amount(deposit)
    return net_msats_recovering_negative_balance(
        payment_cost_msats=Decimal(payment_cost_msats),
        balance_msats=Decimal(balance_msats),
        amount_minus_minimum=amount,
        quote=last_quote(),
        from_currency=currency,
        original=Decimal(str(amount.amount_decimal)),
    )


def test_positive_or_zero_balance_does_not_touch_the_change():
    for balance in (0, 50_000):
        recovery = _recover("20.000 HIVE", 1_000_000, balance)
        assert recovery.recovered_msats == 0
        assert recovery.net_msats == Decimal(1_000_000)


def test_debt_that_fits_in_the_change_is_repaid_in_full():
    cost = 1_000_000
    debt = 434_393
    recovery = _recover("20.000 HIVE", cost, -debt)

    assert recovery.recovered_msats == Decimal(debt)
    assert recovery.net_msats == Decimal(cost + debt)
    assert recovery.change_after < recovery.change_before
    assert recovery.change_after >= MINIMUM_CHANGE


def test_debt_larger_than_the_change_repays_what_still_leaves_the_minimum():
    cost = 100_000
    debt = 50_000_000_000
    recovery = _recover("2.000 HIVE", cost, -debt)

    assert 0 < recovery.recovered_msats < Decimal(debt)
    assert recovery.change_after >= MINIMUM_CHANGE
    deposit = Amount("2.000 HIVE")
    one_more = hive_to_keepsats_calc(
        msats=recovery.net_msats + 1,
        amount_minus_minimum=deposit,
        quote=last_quote(),
        from_currency=Currency.HIVE,
        to_currency=Currency.MSATS,
        original=Decimal(str(deposit.amount_decimal)),
    )
    assert one_more.change < MINIMUM_CHANGE


def test_no_change_left_means_nothing_is_recovered():
    recovery = _recover("1.000 HIVE", 240_000, -100_000)
    assert recovery.recovered_msats == 0
    assert recovery.net_msats == Decimal(240_000)


def test_zero_payment_cost_repays_a_debt_from_the_whole_receipt():
    debt = 434_393
    recovery = _recover("20.000 HIVE", 0, -debt)

    assert recovery.recovered_msats == Decimal(debt)
    assert recovery.net_msats == Decimal(debt)
    assert recovery.change_before == Decimal("20.000")
    assert recovery.change_after < recovery.change_before
    assert recovery.change_after >= MINIMUM_CHANGE


def test_zero_payment_cost_leaves_the_minimum_change():
    recovery = _recover("2.000 HIVE", 0, -50_000_000_000)

    assert 0 < recovery.recovered_msats
    assert recovery.change_after >= MINIMUM_CHANGE
    deposit = Amount("2.000 HIVE")
    one_more = hive_to_keepsats_calc(
        msats=recovery.net_msats + 1,
        amount_minus_minimum=deposit,
        quote=last_quote(),
        from_currency=Currency.HIVE,
        to_currency=Currency.MSATS,
        original=Decimal(str(deposit.amount_decimal)),
    )
    assert one_more.change < MINIMUM_CHANGE


def test_zero_payment_cost_with_no_debt_recovers_nothing():
    recovery = _recover("20.000 HIVE", 0, 0)
    assert recovery.recovered_msats == 0
    assert recovery.net_msats == 0


def test_zero_payment_cost_on_the_minimum_deposit_recovers_nothing():
    recovery = _recover("0.001 HIVE", 0, -100_000)
    assert recovery.recovered_msats == 0
    assert recovery.net_msats == 0


def test_hbd_change_repays_a_negative_balance():
    recovery = _recover("10.000 HBD", 500_000, -200_000, currency=Currency.HBD)
    assert recovery.recovered_msats == Decimal(200_000)
    assert recovery.change_after >= MINIMUM_CHANGE
    assert recovery.change_after < recovery.change_before


def _tracked_deposit(deposit: str, short_id: str = "6113_3c8199_1"):
    return SimpleNamespace(
        short_id=short_id,
        log_extra={"short_id": short_id},
        amount=AmountPyd(amount=Amount(deposit)),
    )


async def test_recovery_emits_a_log_line():
    tracked_op = _tracked_deposit("20.000 HIVE")
    balance = SimpleNamespace(msats=Decimal(-434_393))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(-434_393), balance),
        ),
        patch("v4vapp_backend_v2.process.process_payment.logger") as mock_logger,
    ):
        net = await hive_payment_conversion_msats(
            payment_cost_msats=Decimal(1_000_000),
            cust_id="canelo23",
            tracked_op=tracked_op,
            quote=last_quote(),
        )

    assert net == Decimal(1_000_000 + 434_393)
    message = mock_logger.info.call_args.args[0]
    assert message.startswith("Recovering negative keepsats for canelo23:")
    assert "balance -434,393 msats" in message
    assert "converting an extra 434,393 msats from change" in message
    assert "§ 6113_3c8199_1" in message
    assert mock_logger.info.call_args.kwargs["extra"]["notification"] is False


async def test_a_non_negative_balance_does_not_log_recovery():
    tracked_op = _tracked_deposit("20.000 HIVE")
    balance = SimpleNamespace(msats=Decimal(0))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(0), balance),
        ),
        patch("v4vapp_backend_v2.process.process_payment.logger") as mock_logger,
    ):
        net = await hive_payment_conversion_msats(
            payment_cost_msats=Decimal(1_000_000),
            cust_id="canelo23",
            tracked_op=tracked_op,
            quote=last_quote(),
        )

    assert net == Decimal(1_000_000)
    mock_logger.info.assert_not_called()


async def test_a_balance_lookup_failure_still_books_the_payment_cost():
    tracked_op = _tracked_deposit("20.000 HIVE")
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            side_effect=RuntimeError("mongo down"),
        ),
        patch("v4vapp_backend_v2.process.process_payment.logger") as mock_logger,
    ):
        net = await hive_payment_conversion_msats(
            payment_cost_msats=Decimal(1_000_000),
            cust_id="canelo23",
            tracked_op=tracked_op,
            quote=last_quote(),
        )

    assert net == Decimal(1_000_000)
    assert (
        "Could not recover a negative keepsats balance" in mock_logger.exception.call_args.args[0]
    )


def _receipt(deposit: str = "20.000 HIVE", change_amount=None):
    return SimpleNamespace(
        amount=AmountPyd(amount=Amount(deposit)),
        change_amount=change_amount,
        to_account="devser.v4vapp",
        timestamp=datetime.now(tz=UTC),
        short_id="6113_3c8199_1",
        log_extra={"short_id": "6113_3c8199_1"},
        group_id="gid",
        cust_id="canelo23",
    )


async def test_receipt_recovery_converts_the_debt():
    tracked_op = _receipt()
    balance = SimpleNamespace(msats=Decimal(-434_393))
    convert = AsyncMock()
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(-434_393), balance),
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=tracked_op,
            cust_id="canelo23",
            quote=last_quote(),
        )

    expected = _recover("20.000 HIVE", 0, -434_393)
    assert recovered == expected.recovered_msats
    assert convert.await_args.kwargs["msats"] == expected.net_msats
    assert convert.await_args.kwargs["cust_id"] == "canelo23"
    assert convert.await_args.kwargs["server_id"] == "devser.v4vapp"
    assert convert.await_args.kwargs["caller_returns_hive_change"] is True


async def test_receipt_recovery_does_not_book_a_customer_as_the_server():
    tracked_op = _receipt()
    tracked_op.to_account = "alice"
    balance = SimpleNamespace(msats=Decimal(-434_393))
    convert = AsyncMock()
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(-434_393), balance),
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        await recover_negative_keepsats_from_receipt(
            tracked_op=tracked_op,
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert convert.await_args.kwargs["server_id"] == InternalConfig().server_id
    assert convert.await_args.kwargs["server_id"] != "alice"


async def test_receipt_recovery_uses_a_balance_the_caller_already_fetched():
    tracked_op = _receipt()
    convert = AsyncMock()
    lookup = AsyncMock(side_effect=AssertionError("balance was already fetched"))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            lookup,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=tracked_op,
            cust_id="canelo23",
            quote=last_quote(),
            balance_msats=Decimal(-434_393),
        )

    lookup.assert_not_called()
    expected = _recover("20.000 HIVE", 0, -434_393)
    assert recovered == expected.recovered_msats
    assert convert.await_args.kwargs["msats"] == expected.net_msats


async def test_receipt_recovery_skips_a_non_negative_balance():
    convert = AsyncMock()
    balance = SimpleNamespace(msats=Decimal(50_000))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(50_000), balance),
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert recovered == 0
    convert.assert_not_called()


async def test_receipt_recovery_does_not_convert_when_the_gateway_is_closed():
    convert = AsyncMock()
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=True,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert recovered == 0
    convert.assert_not_called()


async def test_receipt_recovery_skips_when_change_was_already_taken():
    convert = AsyncMock()
    tracked_op = _receipt(change_amount=AmountPyd(amount=Amount("1.000 HIVE")))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=tracked_op,
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert recovered == 0
    convert.assert_not_called()


@contextmanager
def _negative_balance():
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(-434_393), SimpleNamespace(msats=Decimal(-434_393))),
        ),
    ):
        yield


async def test_receipt_recovery_failure_returns_zero_when_nothing_was_booked():
    convert = AsyncMock(side_effect=RuntimeError("ledger down"))
    with (
        _negative_balance(),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.receipt_recovery_ledger_started",
            new_callable=AsyncMock,
            return_value=False,
        ),
        patch("v4vapp_backend_v2.process.process_payment.logger"),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert recovered == 0


async def test_booked_recovery_failure_does_not_allow_a_full_refund():
    convert = AsyncMock(side_effect=RuntimeError("write failed after the first entry"))
    with (
        _negative_balance(),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.receipt_recovery_ledger_started",
            new_callable=AsyncMock,
            return_value=True,
        ),
        pytest.raises(ReceiptRecoveryBooked),
    ):
        await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )


async def test_duplicate_recovery_ledger_does_not_allow_a_full_refund():
    convert = AsyncMock(side_effect=LedgerEntryDuplicateException("already saved"))
    with (
        _negative_balance(),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
        pytest.raises(ReceiptRecoveryBooked),
    ):
        await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )


async def test_unknown_ledger_status_does_not_allow_a_full_refund():
    convert = AsyncMock(side_effect=RuntimeError("connection reset"))
    with (
        _negative_balance(),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.receipt_recovery_ledger_started",
            new_callable=AsyncMock,
            side_effect=RuntimeError("mongo down"),
        ),
        pytest.raises(ReceiptRecoveryBooked),
    ):
        await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )


async def test_failure_after_the_leftover_was_recorded_returns_zero():
    tracked_op = _receipt()

    async def fail_after_change(*args, **kwargs):
        tracked_op.change_amount = AmountPyd(amount=Amount("19.000 HIVE"))
        raise RuntimeError("custom_json failed")

    with (
        _negative_balance(),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            fail_after_change,
        ),
    ):
        recovered = await recover_negative_keepsats_from_receipt(
            tracked_op=tracked_op,
            cust_id="canelo23",
            quote=last_quote(),
        )

    assert recovered == 0
    assert str(tracked_op.change_amount) == "19.000 HIVE"


async def test_recovery_ledger_lookup_uses_the_conversion_group_ids():
    seen = {}

    class Collection:
        async def find_one(self, query):
            seen["query"] = query

    with patch.object(LedgerEntry, "collection", return_value=Collection()):
        started = await receipt_recovery_ledger_started(_receipt())

    assert started is False
    assert seen["query"]["group_id"]["$in"] == [
        "gid_hold_k_fee",
        "gid_h_conv_k",
        "gid_h_contra_k",
        "gid_cust_conv",
    ]


async def test_receipt_recovery_reraises_when_conversions_pause_mid_flight():
    balance = SimpleNamespace(msats=Decimal(-434_393))
    convert = AsyncMock(side_effect=HiveConversionPaused("paused"))
    with (
        patch(
            "v4vapp_backend_v2.process.process_payment.hive_to_lightning_gateway_closed",
            return_value=False,
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.keepsats_balance",
            new_callable=AsyncMock,
            return_value=(Decimal(-434_393), balance),
        ),
        patch(
            "v4vapp_backend_v2.process.process_payment.conversion_hive_to_keepsats",
            convert,
        ),
        pytest.raises(HiveConversionPaused),
    ):
        await recover_negative_keepsats_from_receipt(
            tracked_op=_receipt(),
            cust_id="canelo23",
            quote=last_quote(),
        )

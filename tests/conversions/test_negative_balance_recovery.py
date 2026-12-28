"""Change from a Hive or HBD lightning payment repays a negative keepsats balance."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from nectar.amount import Amount

from tests.get_last_quote import last_quote
from v4vapp_backend_v2.conversion.calculate import (
    MINIMUM_CHANGE,
    hive_to_keepsats_calc,
    net_msats_recovering_negative_balance,
)
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.amount_pyd import AmountPyd
from v4vapp_backend_v2.process.process_payment import hive_payment_conversion_msats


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

"""Hive and HBD deposits must keep the Lightning route-fee limit inside the deposit."""

from decimal import Decimal
from types import SimpleNamespace

from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.hive_models.op_transfer import TransferBase
from v4vapp_backend_v2.process.process_transfer import check_amount_sent


def test_hive_max_send_uses_the_fee_limit_not_the_estimate(monkeypatch):
    lnd = SimpleNamespace(
        lightning_fee_limit_ppm=5000,
        lightning_fee_estimate_ppm=1000,
        lightning_fee_base_msats=50_000,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.hive_models.op_transfer.InternalConfig",
        lambda: SimpleNamespace(config=SimpleNamespace(lnd_config=lnd)),
    )
    net_after_service_fee = Decimal(98_000_000)
    op = SimpleNamespace(
        paywithsats=False,
        conv=SimpleNamespace(msats=Decimal(100_000_000), msats_fee=Decimal(2_000_000)),
    )
    principal = TransferBase.max_send_amount_msats(op)
    route_fee = Decimal(int(principal * lnd.lightning_fee_limit_ppm / 1_000_000)) + Decimal(
        lnd.lightning_fee_base_msats
    )
    assert principal + route_fee <= net_after_service_fee

    old_estimate = (net_after_service_fee - Decimal(lnd.lightning_fee_base_msats)) * (
        Decimal(1) - Decimal(lnd.lightning_fee_estimate_ppm) / Decimal(1_000_000)
    )
    assert principal < old_estimate


def test_paywithsats_max_send_is_the_requested_amount():
    op = SimpleNamespace(paywithsats=True, paywithsats_amount=Decimal(12_345))
    assert TransferBase.max_send_amount_msats(op) == Decimal(12_345_000)


async def test_hive_deposit_rejects_an_invoice_past_the_reserved_principal():
    conv = SimpleNamespace(
        is_unset=lambda: False,
        sats_hive=Decimal(60),
        sats_hbd=Decimal(3000),
    )
    op = SimpleNamespace(
        conv=conv,
        unit=Currency.HIVE,
        max_send_amount_msats=lambda: Decimal(100_000_000),
    )
    # Four sats over the reserved principal used to pass the 5 sat slack.
    short = SimpleNamespace(is_zero_value=False, value_msat=100_004_000)
    reason = await check_amount_sent(short, op)
    assert reason.startswith("Not enough sent to process this payment request")

    exact = SimpleNamespace(is_zero_value=False, value_msat=100_000_000)
    assert await check_amount_sent(exact, op) == ""

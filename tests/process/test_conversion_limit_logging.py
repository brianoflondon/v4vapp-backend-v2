"""Rolling Lightning conversion limits are logged as info, not errors."""

from v4vapp_backend_v2.process.process_transfer import lightning_conversion_limit_exceeded


def test_conversion_limit_exceeded_message_is_info_case():
    message = (
        "Lightning conversions for undrying in the last 1 hours: 371,385 sats "
        "(limit: 200,000 sats, exceeded). Next limit expires in: 42:42, freeing 185,692 sats"
    )
    assert lightning_conversion_limit_exceeded(message)


def test_other_processing_failures_stay_errors():
    assert not lightning_conversion_limit_exceeded(
        "Lightning invoice could not be decoded: bad checksum"
    )
    assert not lightning_conversion_limit_exceeded(
        "Not enough sent to process this payment request: 1.000 HIVE"
    )
    assert not lightning_conversion_limit_exceeded(
        "Payment failed: FAILURE_REASON_INCORRECT_PAYMENT_DETAILS"
    )
    assert not lightning_conversion_limit_exceeded(
        "Lightning conversions for undrying in the last 1 hours: 10 sats (limit: 200,000 sats, ok)"
    )

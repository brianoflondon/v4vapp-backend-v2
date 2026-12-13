import asyncio
import concurrent.futures
import json
import logging
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from httpx import Request, Response
from nectar.hive import Hive
from nectar.market import Market

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.helpers.crypto_prices import (
    ALL_PRICES_COINGECKO,
    ALL_PRICES_COINMARKETCAP,
    AllQuotes,
    Binance,
    CoinGecko,
    CoinMarketCap,
    HiveInternalMarket,
    QuoteResponse,
)
from v4vapp_backend_v2.hive import hive_extras
from v4vapp_backend_v2.hive.v4v_config import QUOTE_SERVICE_NAMES, default_quote_service_flags


@pytest.fixture(autouse=True)
def enable_all_quote_services(mocker):
    """Keep these tests off the operator's Redis quote-service switches."""
    mocker.patch(
        "v4vapp_backend_v2.helpers.crypto_prices.read_quote_service_flags",
        return_value=default_quote_service_flags(),
    )


class _MemoryRedis:
    """In-memory stand-in so quote tests do not write a last-good price to localhost."""

    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}

    def get(self, key: str):
        return self.store.get(key)

    def set(self, name: str, value: bytes, ex: int | None = None):
        self.store[name] = value
        return True

    def close(self) -> None:
        return None

    def ping(self) -> bool:
        return True


@pytest.fixture(autouse=True)
def isolate_quote_redis(monkeypatch: pytest.MonkeyPatch) -> _MemoryRedis:
    redis = _MemoryRedis()

    def _keep_test_redis(self) -> None:
        InternalConfig.redis = redis

    monkeypatch.setattr(InternalConfig, "setup_redis", _keep_test_redis)
    monkeypatch.setattr(InternalConfig, "redis", redis)
    return redis


@pytest.fixture(autouse=True)
def set_base_config_path(monkeypatch: pytest.MonkeyPatch):
    test_config_path = Path("tests/data/config")
    monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
    test_config_logging_path = Path(test_config_path, "logging/")
    monkeypatch.setattr(
        "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
        test_config_logging_path,
    )
    # Reset in-memory Hive internal market state to keep tests isolated.
    hive_extras._hive_internal_market_cooldown_until = None
    hive_extras._hive_internal_market_last_success = None
    hive_extras._hive_internal_market_last_success_at = None
    yield
    InternalConfig().shutdown()  # Ensure proper cleanup after tests
    # No need to restore the original value, monkeypatch will handle it


def mock_coin_gecko(mocker):
    with open("tests/data/crypto_prices/CoinGecko.json") as f_in:
        coingecko_resp = json.load(f_in).get("raw_response")

    mock_response = Response(
        status_code=200,
        request=Request(method="GET", url=ALL_PRICES_COINGECKO),
        json=coingecko_resp,
    )
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(return_value=mock_response))
    return coingecko_resp


@pytest.mark.asyncio
async def test_coin_gecko_quote_service(mocker):
    coingecko_resp = mock_coin_gecko(mocker)
    service = CoinGecko()
    quote = await service.get_quote(use_cache=False)
    assert quote is not None
    assert quote.fetch_date is not None
    assert quote.raw_response == coingecko_resp
    assert quote.dash_usd > 0
    quote = await service.get_quote(use_cache=True)
    assert quote is not None
    assert quote.fetch_date is not None
    assert quote.raw_response == coingecko_resp


@pytest.mark.asyncio
async def test_coin_gecko_quote_service_error(mocker):
    service = CoinGecko()

    # Mock the client.get method to return a rate limit error response
    mock_response = Response(
        status_code=429,  # HTTP status code for Too Many Requests (rate limit)
        request=Request(method="GET", url=ALL_PRICES_COINGECKO),
        json={"error": "Rate limit exceeded"},
    )
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(return_value=mock_response))

    quote = await service.get_quote(use_cache=False)

    assert "Rate limit exceeded" in quote.error


def mock_binance(mocker):
    """
    Mocks the Binance get_client to return predefined data for testing purposes.

    Args:
        mocker: The pytest-mock fixture used to patch objects during testing.

    Returns:
        dict: The mocked Binance API response loaded from a JSON file.

    Notes:
        - The function patches the `get_client` function in the `v4vapp_backend_v2.helpers.crypto_prices` module.
        - The mocked response is loaded from the file `tests/data/crypto_prices/Binance.json`.
        - The JSON file should contain a key "raw_response" with the expected API response.
    """
    mock_client = mocker.patch("v4vapp_backend_v2.helpers.crypto_prices.get_client")
    with open("tests/data/crypto_prices/Binance.json") as f_in:
        binance_resp = json.load(f_in).get("raw_response")
    mock_client.return_value.book_ticker.return_value = binance_resp
    return binance_resp


@pytest.mark.asyncio
async def test_binance_quote_service(mocker):
    service = Binance()
    binance_resp = mock_binance(mocker)
    quote = await service.get_quote(use_cache=False)
    assert quote is not None
    assert quote.raw_response == binance_resp
    assert quote.dash_usd > 0
    quote = await service.get_quote(use_cache=True)
    assert quote is not None
    assert quote.raw_response == binance_resp


def mock_binance_error(mocker):
    mock_client = mocker.patch("v4vapp_backend_v2.helpers.crypto_prices.get_client")
    mock_client.return_value.book_ticker.side_effect = Exception("Test error")


@pytest.mark.asyncio
async def test_binance_quote_service_error(mocker):
    service = Binance()

    mock_binance_error(mocker)

    quote = await service.get_quote(use_cache=False)

    assert "Test error" in quote.error


def test_overlay_dash_usd_when_binance_has_none():
    all_quotes = AllQuotes()
    all_quotes.quotes = {
        "Binance": QuoteResponse(
            hive_usd=Decimal("0.2"),
            hbd_usd=Decimal("1"),
            btc_usd=Decimal(65000),
            dash_usd=Decimal(0),
            source="Binance",
        ),
        "CoinGecko": QuoteResponse(
            btc_usd=Decimal(65000),
            dash_usd=Decimal("32.5"),
            source="CoinGecko",
        ),
    }
    quote = all_quotes.get_one_quote()
    assert quote.source == "Binance"
    assert quote.dash_usd == Decimal("32.5")
    assert quote.dash_btc_p > 0


def mock_coin_market_cap(mocker):
    with open("tests/data/crypto_prices/CoinMarketCap.json") as f_in:
        coinmarketcap_resp = json.load(f_in).get("raw_response")

    mock_response = Response(
        status_code=200,
        request=Request(
            method="GET",
            url=ALL_PRICES_COINMARKETCAP,
        ),
        json=coinmarketcap_resp,
    )
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(return_value=mock_response))
    return coinmarketcap_resp


@pytest.mark.asyncio
async def test_coin_market_cap_quote_service(mocker):
    service = CoinMarketCap()

    coinmarketcap_resp = mock_coin_market_cap(mocker)

    quote = await service.get_quote(use_cache=False)
    assert quote is not None
    assert quote.raw_response == coinmarketcap_resp
    assert quote.dash_usd > 0
    quote = await service.get_quote(use_cache=True)
    assert quote is not None
    assert quote.raw_response == coinmarketcap_resp


@pytest.mark.asyncio
async def test_coin_market_cap_quote_service_error(mocker):
    service = CoinMarketCap()

    # Mock the client.get method to return a rate limit error response
    mock_response = Response(
        status_code=429,  # HTTP status code for Too Many Requests (rate limit)
        request=Request(
            method="GET",
            url=ALL_PRICES_COINMARKETCAP,
        ),
        json={"status": {"error_code": 429, "error_message": "Rate limit exceeded"}},
    )
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(return_value=mock_response))

    quote = await service.get_quote(use_cache=False)

    assert "Rate limit exceeded" in quote.error


def _cmc_body_with_null_hbd() -> dict:
    with open("tests/data/crypto_prices/CoinMarketCap.json") as f_in:
        body = json.load(f_in)["raw_response"]
    body["data"]["5375"]["quote"]["USD"]["price"] = None
    return body


@pytest.mark.asyncio
async def test_coin_market_cap_null_hbd_keeps_other_prices(mocker):
    """An inactive HBD with a null USD price must not fail the CoinMarketCap quote."""
    body = _cmc_body_with_null_hbd()
    mock_response = Response(
        status_code=200,
        request=Request(method="GET", url=ALL_PRICES_COINMARKETCAP),
        json=body,
    )
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(return_value=mock_response))

    quote = await CoinMarketCap().get_quote(use_cache=False)

    assert quote.error == ""
    assert quote.hbd_usd == Decimal(0)
    assert quote.hive_hbd == Decimal(0)
    assert quote.hive_usd > 0
    assert quote.btc_usd > 0
    assert quote.dash_usd > 0
    assert quote.raw_response == body


def test_average_quote_skips_missing_hbd():
    """A CoinMarketCap quote with no HBD price must not pull the HBD average to zero."""
    all_quotes = AllQuotes()
    all_quotes.quotes = {
        "CoinGecko": QuoteResponse(
            hive_usd=Decimal("0.20"),
            hbd_usd=Decimal("0.98"),
            btc_usd=Decimal(50000),
            hive_hbd=Decimal("0.2040816326530612244897959184"),
            dash_usd=Decimal(30),
            source="CoinGecko",
        ),
        "CoinMarketCap": QuoteResponse(
            hive_usd=Decimal("0.22"),
            hbd_usd=Decimal(0),
            btc_usd=Decimal(51000),
            hive_hbd=Decimal(0),
            dash_usd=Decimal(32),
            source="CoinMarketCap",
        ),
    }

    average = all_quotes.calculate_average_quote()

    assert average is not None
    assert average.hbd_usd == Decimal("0.98")
    assert average.hive_hbd == Decimal("0.2040816326530612244897959184")
    assert average.hive_usd == Decimal("0.21")
    assert average.btc_usd == Decimal(50500)
    assert average.dash_usd == Decimal(31)


def mock_hive_internal_market(mocker):
    # Load mock response data
    with open("tests/data/crypto_prices/HiveInternalMarket.json") as f_in:
        hive_internal_market_resp = json.load(f_in).get("raw_response")

    # Mock the get_hive_client function to return a mock Hive instance
    mock_hive = mocker.MagicMock(spec=Hive)
    mocker.patch("v4vapp_backend_v2.hive.hive_extras.get_hive_client", return_value=mock_hive)

    # Mock the Market class
    mock_market = mocker.MagicMock(spec=Market)
    mocker.patch("v4vapp_backend_v2.hive.hive_extras.Market", return_value=mock_market)

    # Configure the mock market's ticker method to return our test data
    mock_market.ticker.return_value = hive_internal_market_resp
    return hive_internal_market_resp


@pytest.mark.asyncio
async def test_hive_internal_market_service(mocker):
    # Create the service instance
    service = HiveInternalMarket()
    hive_internal_market_resp = mock_hive_internal_market(mocker)
    # Call the service method
    quote = await service.get_quote()
    # Assertions
    assert quote is not None
    assert quote.raw_response == hive_internal_market_resp


@pytest.mark.asyncio
async def test_hive_internal_market_service_error(mocker):
    service = HiveInternalMarket()

    # Mock the get_hive_client function to return a mock Hive instance
    mock_hive = mocker.MagicMock(spec=Hive)
    mocker.patch("v4vapp_backend_v2.hive.hive_extras.get_hive_client", return_value=mock_hive)

    # Mock the Market class
    mock_market = mocker.MagicMock(spec=Market)
    mocker.patch("v4vapp_backend_v2.hive.hive_extras.Market", return_value=mock_market)

    # Configure the mock market's ticker method to raise an exception
    mock_market.ticker.side_effect = Exception("Test error")

    # Call the service method and assert that it raises the expected error
    quote = await service.get_quote(use_cache=False)

    assert "Problem calling Hive Market API Test error" in quote.error


@pytest.mark.asyncio
async def test_get_all_quotes(mocker, set_base_config_path):
    # Load all responses
    with open("tests/data/crypto_prices/CoinGecko.json") as f:
        coingecko_resp = json.load(f).get("raw_response")
    with open("tests/data/crypto_prices/CoinMarketCap.json") as f:
        coinmarketcap_resp = json.load(f).get("raw_response")

    # Define the side_effect function
    def mock_get(url, *args, **kwargs):
        if "coingecko.com" in url:
            return Response(status_code=200, json=coingecko_resp)
        elif "coinmarketcap.com" in url:
            return Response(status_code=200, json=coinmarketcap_resp)
        return Response(status_code=404)  # Default case

    # Mock the Redis check_cache method to always return None
    mocker.patch(
        "v4vapp_backend_v2.helpers.crypto_prices.QuoteService.check_cache",
        return_value=None,
    )
    mocker.patch(
        "v4vapp_backend_v2.helpers.crypto_prices.QuoteService.set_cache",
        return_value=None,
    )
    # Do not use the redis cache at the object level.
    mock_redis_instance = mocker.patch("v4vapp_backend_v2.config.setup.InternalConfig.redis")
    mock_redis_instance.__aenter__.return_value = mock_redis_instance
    mock_redis_instance.__aexit__.return_value = None
    mock_redis_instance.set = MagicMock(return_value=None)
    mock_redis_instance.get = MagicMock(return_value=None)

    # Apply the patch
    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(side_effect=mock_get))
    binance_resp = mock_binance(mocker)  # Binance uses a different client (Spot)
    hive_resp = mock_hive_internal_market(mocker)  # Hive uses its own client

    # Test
    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(store_db=False)

    # Assertions
    assert all_quotes.quotes["CoinGecko"].raw_response == coingecko_resp
    assert all_quotes.quotes["Binance"].raw_response == binance_resp
    assert all_quotes.quotes["CoinMarketCap"].raw_response == coinmarketcap_resp
    assert all_quotes.quotes["HiveInternalMarket"].raw_response == hive_resp

    # Test the authoritative quote fetch
    quote = all_quotes.quote
    assert quote is not None
    assert quote.error == ""


def load_and_mock_responses(mocker, failing_service):
    # Load all successful responses
    with open("tests/data/crypto_prices/CoinGecko.json") as f:
        coingecko_resp = json.load(f).get("raw_response")
    with open("tests/data/crypto_prices/CoinMarketCap.json") as f:
        coinmarketcap_resp = json.load(f).get("raw_response")
    with open("tests/data/crypto_prices/Binance.json") as f:
        binance_resp = json.load(f).get("raw_response")
    with open("tests/data/crypto_prices/HiveInternalMarket.json") as f:
        hive_resp = json.load(f).get("raw_response")

    # Mock HTTP client for CoinGecko and CoinMarketCap
    def mock_http_get(url, *args, **kwargs):
        if "coingecko.com" in url:
            if failing_service == "CoinGecko":
                return Response(
                    status_code=429,
                    request=Request(method="GET", url=url),
                    json={"error": "Rate limit exceeded"},
                )
            return Response(status_code=200, json=coingecko_resp)
        elif "coinmarketcap.com" in url:
            if failing_service == "CoinMarketCap":
                return Response(
                    status_code=429,
                    request=Request(method="GET", url=url),
                    json={
                        "status": {
                            "error_code": 429,
                            "error_message": "Rate limit exceeded",
                        }
                    },
                )
            return Response(status_code=200, json=coinmarketcap_resp)
        return Response(status_code=404)

    mocker.patch("httpx.AsyncClient.get", new=AsyncMock(side_effect=mock_http_get))

    # Mock Binance
    mock_client = mocker.patch("v4vapp_backend_v2.helpers.crypto_prices.get_client")
    if failing_service == "Binance":
        mock_client.return_value.book_ticker.side_effect = Exception("Binance API error")
    else:
        mock_client.return_value.book_ticker.return_value = binance_resp

    # Mock Hive Internal Market
    _ = mocker.patch("v4vapp_backend_v2.hive.hive_extras.get_hive_client")
    mock_market = mocker.patch("v4vapp_backend_v2.hive.hive_extras.Market")
    if failing_service == "HiveInternalMarket":
        mock_market.return_value.ticker.side_effect = Exception("Hive market error")
    else:
        mock_market.return_value.ticker.return_value = hive_resp
    return coingecko_resp, coinmarketcap_resp, binance_resp, hive_resp


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failing_service",
    ["CoinGecko", "CoinMarketCap", "Binance", "HiveInternalMarket"],
)
async def test_get_all_quotes_with_single_failure(mocker, failing_service):
    """
    Test that AllQuotes handles a single service failure correctly while others succeed.
    Parametrized to test each service failing independently.
    """
    # Do not use the redis cache at the object level.
    mock_redis_instance = mocker.patch("v4vapp_backend_v2.config.setup.InternalConfig.redis")
    mock_redis_instance.set = Mock(return_value=None)
    mock_redis_instance.get = Mock(return_value=None)

    # Extracted the setup into this function to avoid code duplication
    coingecko_resp, coinmarketcap_resp, binance_resp, hive_resp = load_and_mock_responses(
        mocker, failing_service
    )

    # Execute the test
    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(use_cache=False, store_db=False)

    # Test the authoritative quote fetch
    quote = all_quotes.quote
    quote_ages = [quote.age_p for quote in all_quotes.quotes.values()]
    for age in quote_ages:
        assert age > 0.0
        assert age < 1000.0
    assert quote is not None
    assert quote.error == ""

    # Assertions based on which service is failing
    if failing_service == "CoinGecko":
        assert all_quotes.quotes[failing_service].error
        assert all_quotes.quotes["CoinMarketCap"].raw_response == coinmarketcap_resp
        assert all_quotes.quotes["Binance"].raw_response == binance_resp
        assert all_quotes.quotes["HiveInternalMarket"].raw_response == hive_resp
        assert all_quotes.quote.sats_usd_p == all_quotes.quotes["Binance"].sats_usd_p
    elif failing_service == "CoinMarketCap":
        assert all_quotes.quotes[failing_service].error
        assert all_quotes.quotes["CoinGecko"].raw_response == coingecko_resp
        assert all_quotes.quotes["Binance"].raw_response == binance_resp
        assert all_quotes.quotes["HiveInternalMarket"].raw_response == hive_resp
        assert all_quotes.quote.sats_usd == all_quotes.quotes["Binance"].sats_usd
    elif failing_service == "Binance":
        assert all_quotes.quotes[failing_service].error
        assert all_quotes.quotes["CoinGecko"].raw_response == coingecko_resp
        assert all_quotes.quotes["CoinMarketCap"].raw_response == coinmarketcap_resp
        assert all_quotes.quotes["HiveInternalMarket"].raw_response == hive_resp
        assert all_quotes.quote == all_quotes.calculate_average_quote()
    elif failing_service == "HiveInternalMarket":
        assert all_quotes.quotes[failing_service].error
        assert all_quotes.quotes["CoinGecko"].raw_response == coingecko_resp
        assert all_quotes.quotes["CoinMarketCap"].raw_response == coinmarketcap_resp
        assert all_quotes.quotes["Binance"].raw_response == binance_resp
        assert all_quotes.quote.hive_hbd == all_quotes.quotes["Binance"].hive_hbd

    for service_name, quote in all_quotes.quotes.items():
        print(service_name, quote.fetch_date, quote.error)
        if service_name != failing_service:
            assert quote is not None
        assert quote.fetch_date is not None
        assert quote.raw_response is not None


def test_quote_response_fetch_date():
    quote = QuoteResponse()
    assert quote.fetch_date == datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert quote.age_p > 1742126888  # 55 years in seconds back to Jan 1 1970


def test_quote_response_parses_iso_string_fetch_date():
    """Ensure QuoteResponse accepts ISO string fetch_date (from JSON/cache) and
    that `age`/`age_p` work without raising TypeError.
    """
    now = datetime.now(tz=timezone.utc)
    iso = now.isoformat()
    q = QuoteResponse.model_validate({"fetch_date": iso})
    assert isinstance(q.fetch_date, datetime)
    assert q.fetch_date.tzinfo is not None
    # age should be non-negative (very recent)
    assert q.age_p >= 0


@pytest.mark.asyncio
async def test_get_all_quotes_skips_disabled_coingecko(mocker):
    """A disabled CoinGecko switch must not call CoinGecko."""
    flags = default_quote_service_flags()
    flags["CoinGecko"] = False
    mocker.patch(
        "v4vapp_backend_v2.helpers.crypto_prices.read_quote_service_flags",
        return_value=flags,
    )
    called: list[str] = []

    async def fake_get_quote(self, use_cache=True):
        called.append(type(self).__name__)
        return QuoteResponse(
            source=type(self).__name__,
            hive_usd=Decimal("0.2"),
            hbd_usd=Decimal("1"),
            btc_usd=Decimal("60000"),
            hive_hbd=Decimal("0.2"),
            fetch_date=datetime.now(tz=timezone.utc),
        )

    for cls in (CoinGecko, Binance, CoinMarketCap, HiveInternalMarket):
        mocker.patch.object(cls, "get_quote", fake_get_quote)

    mock_redis = mocker.patch("v4vapp_backend_v2.config.setup.InternalConfig.redis")
    mock_redis.get.return_value = None
    mock_redis.set.return_value = True

    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(use_cache=False, store_db=False)

    assert "CoinGecko" not in called
    assert set(called) == {"Binance", "CoinMarketCap", "HiveInternalMarket"}
    assert "CoinGecko" not in all_quotes.quotes
    assert all_quotes.quote.error == ""


@pytest.mark.asyncio
async def test_get_all_quotes_when_every_service_is_disabled(mocker):
    mocker.patch(
        "v4vapp_backend_v2.helpers.crypto_prices.read_quote_service_flags",
        return_value={name: False for name in QUOTE_SERVICE_NAMES},
    )
    called: list[str] = []

    async def fake_get_quote(self, use_cache=True):
        called.append(type(self).__name__)
        return QuoteResponse(source=type(self).__name__)

    for cls in (CoinGecko, Binance, CoinMarketCap, HiveInternalMarket):
        mocker.patch.object(cls, "get_quote", fake_get_quote)

    mock_redis = mocker.patch("v4vapp_backend_v2.config.setup.InternalConfig.redis")
    mock_redis.get.return_value = None

    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(use_cache=False, store_db=False)

    assert called == []
    assert "disabled" in all_quotes.quote.error.lower()
    mock_redis.set.assert_not_called()


@pytest.mark.asyncio
async def test_get_all_quotes_global_timeout(mocker):
    """If the overall timeout is exceeded the method should still return a
    quote entry for every configured service with a helpful error message.
    """

    # make every service slow so the outer timeout is triggered
    async def slow_quote(self, use_cache=True):
        await asyncio.sleep(0.1)
        return QuoteResponse(source="slow")

    mocker.patch.object(CoinGecko, "get_quote", new=slow_quote)
    mocker.patch.object(Binance, "get_quote", new=slow_quote)
    mocker.patch.object(CoinMarketCap, "get_quote", new=slow_quote)
    mocker.patch.object(HiveInternalMarket, "get_quote", new=slow_quote)

    all_quotes = AllQuotes()
    # use a very small timeout so we hit the boundary quickly
    await all_quotes.get_all_quotes(timeout=0.01, store_db=False, use_cache=False)

    # we expect every service to have a timeout-style error rather than an
    # empty string (previous bug produced empty messages)
    for svc, quote in all_quotes.quotes.items():
        assert quote.error, f"{svc} did not have an error"
        assert "timeout" in quote.error.lower()


@pytest.mark.asyncio
async def test_per_service_timeout(mocker, monkeypatch: pytest.MonkeyPatch):
    """Individual services should time out independently and return a
    "Service timeout" message without waiting for the global timeout.
    """

    # Patch the timeout wrapper directly so we exercise the per-service timeout
    # path without waiting for the real 15 second limit.
    async def fast_quote(self, use_cache=True):
        return QuoteResponse(source="fast")

    mocker.patch.object(CoinGecko, "get_quote", new=fast_quote)
    mocker.patch.object(Binance, "get_quote", new=fast_quote)
    mocker.patch.object(CoinMarketCap, "get_quote", new=fast_quote)
    mocker.patch.object(HiveInternalMarket, "get_quote", new=fast_quote)

    real_wait_for = asyncio.wait_for
    wait_for_calls = {"count": 0}

    async def fake_wait_for(awaitable, timeout):
        wait_for_calls["count"] += 1
        if wait_for_calls["count"] == 1:
            close = getattr(awaitable, "close", None)
            if callable(close):
                close()
            raise asyncio.TimeoutError
        return await real_wait_for(awaitable, timeout)

    monkeypatch.setattr(
        "v4vapp_backend_v2.helpers.crypto_prices.asyncio.wait_for",
        fake_wait_for,
    )

    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(timeout=20, store_db=False, use_cache=False)

    assert "service timeout" in all_quotes.quotes["CoinGecko"].error.lower()
    # the other providers should have succeeded
    for svc in ("Binance", "CoinMarketCap", "HiveInternalMarket"):
        assert not all_quotes.quotes[svc].error


class _LoopBoundClient:
    """Stand-in whose ``_loop`` is the loop PyMongo would bind the client to."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop


def _usable_service_quote(source: str) -> QuoteResponse:
    return QuoteResponse(
        source=source,
        hive_usd=Decimal("0.25"),
        hbd_usd=Decimal("1"),
        btc_usd=Decimal("100000"),
        hive_hbd=Decimal("0.25"),
        dash_usd=Decimal("30"),
        fetch_date=datetime.now(tz=timezone.utc),
    )


def _capture_backend(caplog: pytest.LogCaptureFixture) -> None:
    """Re-attach pytest's handler after InternalConfig replaces root handlers."""
    root = logging.getLogger()
    if caplog.handler not in root.handlers:
        root.addHandler(caplog.handler)
    caplog.clear()
    caplog.set_level(logging.WARNING, logger="backend")


def _patch_quote_fetch(mocker, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fetch path with no network and no real Mongo client."""

    async def fake_get_quote(self, use_cache=True):
        return _usable_service_quote(type(self).__name__)

    for cls in (CoinGecko, Binance, CoinMarketCap, HiveInternalMarket):
        mocker.patch.object(cls, "get_quote", fake_get_quote)
    monkeypatch.setattr(
        "v4vapp_backend_v2.helpers.crypto_prices.pause_outbound",
        lambda *_args, **_kwargs: False,
    )
    AllQuotes.db_store_timestamp = None


@pytest.mark.asyncio
async def test_rates_insert_from_worker_thread_uses_client_loop(
    mocker, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    """Price fetch via asyncio.run on a ThreadPoolExecutor must still insert.

    This is the path in the Binance adapters: a running loop submits
    ``asyncio.run(get_all_quotes)`` to a worker. The insert has to run on the
    loop that already owns the AsyncMongoClient.
    """
    owner = asyncio.get_running_loop()
    owner_thread = threading.current_thread()
    inserted = asyncio.Event()
    seen: dict[str, object] = {}

    class _RatesCollection:
        async def insert_one(self, document):
            loop = asyncio.get_running_loop()
            seen["loop"] = loop
            seen["document"] = document
            if loop is not owner:
                raise RuntimeError(
                    "Cannot use AsyncMongoClient in different event loop. "
                    "AsyncMongoClient uses low-level asyncio APIs that bind it "
                    "to the event loop it was created on."
                )
            inserted.set()
            return SimpleNamespace(inserted_id="rates-from-worker", acknowledged=True)

    previous_store = AllQuotes.db_store_timestamp
    _patch_quote_fetch(mocker, monkeypatch)
    monkeypatch.setattr(InternalConfig, "db_client", _LoopBoundClient(owner))
    monkeypatch.setattr(
        AllQuotes,
        "collection",
        classmethod(lambda cls: _RatesCollection()),
    )

    def _fetch_on_worker() -> QuoteResponse:
        seen["thread"] = threading.current_thread().name
        quotes = AllQuotes()
        asyncio.run(quotes.get_all_quotes(use_cache=False, store_db=True, timeout=5))
        return quotes.quote

    # setup_logging replaces root handlers. Attach caplog after that, before
    # the worker fetches, so a rates-insert warning is visible to the test.
    InternalConfig()
    _capture_backend(caplog)
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="ThreadPoolExecutor"
    )
    worker = executor.submit(_fetch_on_worker)
    try:
        try:
            await asyncio.wait_for(inserted.wait(), timeout=5)
        except TimeoutError:
            err = worker.exception(timeout=0.1) if worker.done() else None
            raise AssertionError(
                f"rates insert did not run on the client loop; worker_error={err!r}; "
                f"log={caplog.text!r}"
            ) from err
        quote = worker.result(timeout=2)
    finally:
        executor.shutdown(wait=False)
        AllQuotes.db_store_timestamp = previous_store
    assert seen["thread"] != owner_thread.name
    assert str(seen["thread"]).startswith("ThreadPoolExecutor")
    assert seen["loop"] is owner
    assert quote.error == ""
    assert quote.btc_usd == Decimal("100000")
    assert "different event loop" not in caplog.text
    assert "Rates insert task failed" not in caplog.text
    document = seen["document"]
    assert isinstance(document, dict)
    assert document["btc_usd"]


@pytest.mark.asyncio
async def test_rates_insert_failure_still_warns_and_keeps_quote(
    mocker, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    """A real insert error is still logged, and the fetched quote is kept."""
    owner = asyncio.get_running_loop()

    class _RatesCollection:
        async def insert_one(self, document):
            raise RuntimeError("rates collection unavailable")

    previous_store = AllQuotes.db_store_timestamp
    _patch_quote_fetch(mocker, monkeypatch)
    monkeypatch.setattr(InternalConfig, "db_client", _LoopBoundClient(owner))
    monkeypatch.setattr(
        AllQuotes,
        "collection",
        classmethod(lambda cls: _RatesCollection()),
    )

    quotes = AllQuotes()
    try:
        await quotes.get_all_quotes(use_cache=False, store_db=True, timeout=5)
    finally:
        AllQuotes.db_store_timestamp = previous_store

    # The insert task runs after this coroutine yields. Capture logs after
    # setup_logging has replaced the root handlers.
    _capture_backend(caplog)
    for _ in range(5):
        if "Rates insert task failed" in caplog.text:
            break
        await asyncio.sleep(0)

    assert quotes.quote.error == ""
    assert quotes.quote.btc_usd == Decimal("100000")
    assert "Rates insert task failed" in caplog.text
    assert "rates collection unavailable" in caplog.text
    assert "different event loop" not in caplog.text


async def fetch_all_quote_json_files():
    """
    Fetches all quote data and writes them to JSON files.
    To be run to fetch new test data.

    This function creates an instance of the AllQuotes class, retrieves all quotes,
    and writes each quote to a separate JSON file in the 'tests/data/crypto_prices/'
    directory. The filename for each quote is derived from the service name.

    The JSON files are formatted with an indentation of 2 spaces.

    Raises:
        Any exceptions raised by the AllQuotes class methods or file operations.
    """
    all_quotes = AllQuotes()
    await all_quotes.get_all_quotes(timeout=1000)
    for service_name, quote in all_quotes.quotes.items():
        with open(f"tests/data/crypto_prices/{service_name}.json", "w") as f_out:
            # Write the JSON string directly
            f_out.write(quote.model_dump_json(indent=2))

    with open("tests/data/crypto_prices/all_quotes.json", "w") as f_out:
        json.dump(all_quotes.model_dump(), f_out, indent=2, default=str)


if __name__ == "__main__":
    asyncio.run(fetch_all_quote_json_files())

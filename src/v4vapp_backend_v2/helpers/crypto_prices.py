import asyncio
import concurrent.futures
import json
import pickle
from abc import ABC, abstractmethod
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from enum import StrEnum
from timeit import default_timer as timer
from typing import Annotated, Any, ClassVar

import httpx
from bson import Decimal128
from pydantic import BaseModel, Field, computed_field, field_validator
from pymongo.asynchronous.collection import AsyncCollection

from v4vapp_backend_v2.config.setup import DB_RATES_COLLECTION, InternalConfig, logger
from v4vapp_backend_v2.database.db_retry import (
    mongo_call,
    summarize_write_result,  # optional pretty log
)
from v4vapp_backend_v2.helpers.binance_extras import get_client
from v4vapp_backend_v2.helpers.egress_health import pause_outbound
from v4vapp_backend_v2.helpers.general_purpose_funcs import (
    convert_decimals_for_mongodb,
    format_time_delta,
)
from v4vapp_backend_v2.hive.v4v_config import (
    QUOTE_SERVICE_NAMES,
    normalize_quote_service_flags,
)

ALL_PRICES_COINGECKO = (
    "https://api.coingecko.com/api/v3/simple"
    "/price?ids=bitcoin,hive,"
    "hive_dollar,dash&vs_currencies=btc,usd,eur,aud"
)
ALL_PRICES_COINMARKETCAP = "https://pro-api.coinmarketcap.com/v1/cryptocurrency/quotes/latest"

SATS_PER_BTC = 100_000_000  # 100 million Satoshis per Bitcoin

TESTING_CACHE_TIMES = {
    "CoinGecko": 360,
    "Binance": 360,
    "CoinMarketCap": 1800,
    "HiveInternalMarket": 10,
    "Global": 180,
}

CACHE_TIMES = {
    "CoinGecko": 360,
    "Binance": 120,
    "CoinMarketCap": 720,
    "HiveInternalMarket": 10,
    "Global": 60,
}

# Written and read under one name. The previous reader used a shorter key, so a
# failed fetch could store an empty quote that nothing then refused to use.
GLOBAL_QUOTE_REDIS_KEY = "cryptoprices:cryptoprices:all_quote_class_quote"
LEGACY_GLOBAL_QUOTE_REDIS_KEY = "all_quote_class_quote"
# Kept without the short global TTL. Callers decide from fetched_at.
LAST_GOOD_QUOTE_REDIS_KEY = "cryptoprices:cryptoprices:last_good_quote"
# Serve this quote while a live fetch is down. Older than this, refuse to convert.
LAST_GOOD_QUOTE_MAX_AGE_S = 15 * 60
PRICING_UNAVAILABLE = "pricing temporarily unavailable"

HBD_PRICE_WARNING_DELTA = Decimal("0.92")  # Example warning level for HBD price

# Collection name for storing rates in the database

DB_RATES_MIN_INTERVAL: int = 60 * 2 - 10  # 2 minutes 50 seconds

# Shared by every process that fetches quotes. The admin page writes this key
# so a disabled service is skipped on the next fetch, without waiting for Hive.
QUOTE_SERVICES_REDIS_KEY = "cryptoprices:quote_services_enabled"

ICON = "💱"

_logged_disabled_quote_services: tuple[str, ...] | None = None


def _decode_quote_service_payload(raw: object) -> dict | None:
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            raw = raw.decode()
        except Exception:
            return None
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    return data


def _redis_quote_service_flags() -> dict | None:
    try:
        redis_client = getattr(InternalConfig, "redis", None)
        if redis_client is None:
            return None
        return _decode_quote_service_payload(redis_client.get(QUOTE_SERVICES_REDIS_KEY))
    except Exception:
        return None


def _loaded_v4vconfig_quote_service_flags() -> dict | None:
    """Use the in-memory Hive config when Redis has no switch yet.

    Does not construct V4VConfig. Construction fetches Hive.
    """
    try:
        from v4vapp_backend_v2.hive.v4v_config import V4VConfig
    except Exception:
        return None
    inst = getattr(V4VConfig, "_instance", None)
    data = getattr(inst, "data", None) if inst is not None else None
    flags = getattr(data, "quote_services", None)
    if isinstance(flags, dict):
        return flags
    return None


def read_quote_service_flags() -> dict[str, bool]:
    """Flags for the next quote fetch. A missing config leaves every service on."""
    raw = _redis_quote_service_flags()
    if raw is None:
        raw = _loaded_v4vconfig_quote_service_flags()
    return normalize_quote_service_flags(raw)


def publish_quote_service_flags(flags: dict[str, bool], *, overwrite: bool = True) -> None:
    """Write the switches to Redis. overwrite=False leaves an existing key alone."""
    payload = json.dumps(normalize_quote_service_flags(flags))
    try:
        redis_client = getattr(InternalConfig, "redis", None)
        if redis_client is None:
            return
        if overwrite:
            redis_client.set(QUOTE_SERVICES_REDIS_KEY, payload)
        else:
            redis_client.set(QUOTE_SERVICES_REDIS_KEY, payload, nx=True)
    except Exception as ex:
        logger.warning(
            f"{ICON} Failed to publish quote service flags: {ex}",
            extra={"notification": False},
        )


def _log_disabled_quote_services(disabled: tuple[str, ...]) -> None:
    global _logged_disabled_quote_services
    if disabled == _logged_disabled_quote_services:
        return
    _logged_disabled_quote_services = disabled
    if not disabled:
        return
    logger.info(
        f"{ICON} Not calling disabled quote services: {', '.join(disabled)}",
        extra={"notification": False, "disabled_quote_services": list(disabled)},
    )


def _log_rates_insert_done(
    t: asyncio.Task[Any] | concurrent.futures.Future[Any],
) -> None:
    try:
        res = t.result()
        # summarize_write_result is optional; remove if not available
        try:
            msg = summarize_write_result(res)
        except Exception:
            msg = str(res)
        logger.debug(f"{ICON} Rates insert completed: {msg}")
    except Exception as e:
        logger.warning(f"{ICON} Rates insert task failed: {e}", extra={"notification": False})


# Kept until the done callback runs so a fire-and-forget future is not collected
# before the insert finishes.
_pending_rates_inserts: set[concurrent.futures.Future[Any]] = set()


def _close_coroutine(coro: object) -> None:
    close = getattr(coro, "close", None)
    if not callable(close):
        return
    try:
        close()
    except RuntimeError:
        return


def _mongo_client_loop() -> asyncio.AbstractEventLoop | None:
    """Loop the shared AsyncMongoClient is bound to, if it has been used.

    PyMongo stores that loop on ``AsyncMongoClient._loop`` the first time the
    client is used, and refuses a later call from any other loop.
    """
    client = getattr(InternalConfig, "db_client", None)
    loop = getattr(client, "_loop", None)
    if isinstance(loop, asyncio.AbstractEventLoop):
        return loop
    return None


def _rates_insert_finished(fut: concurrent.futures.Future[Any]) -> None:
    _pending_rates_inserts.discard(fut)
    _log_rates_insert_done(fut)


def _schedule_rates_insert(coro: Any, *, name: str) -> None:
    """Run the rates insert on the loop that owns the shared Mongo client.

    ``get_all_quotes`` is sometimes driven by ``asyncio.run`` inside a
    ``ThreadPoolExecutor`` worker. ``create_task`` would then bind the insert
    to that worker loop, and the client rejects it. Schedule the same
    coroutine on the client's loop instead. The quote is already built; this
    does not wait for the insert.
    """
    try:
        current = asyncio.get_running_loop()
    except RuntimeError:
        current = None

    owner = _mongo_client_loop()
    if owner is None or owner is current:
        if current is None:
            _close_coroutine(coro)
            logger.warning(
                f"{ICON} Rates insert task failed: no running event loop",
                extra={"notification": False},
            )
            return
        try:
            task = current.create_task(coro, name=name)
        except RuntimeError as exc:
            _close_coroutine(coro)
            logger.warning(
                f"{ICON} Rates insert task failed: {exc}",
                extra={"notification": False},
            )
            return
        task.add_done_callback(_log_rates_insert_done)
        return

    if owner.is_closed() or not owner.is_running():
        _close_coroutine(coro)
        logger.warning(
            f"{ICON} Rates insert task failed: MongoDB client event loop is not running",
            extra={"notification": False},
        )
        return

    try:
        future = asyncio.run_coroutine_threadsafe(coro, owner)
    except RuntimeError as exc:
        _close_coroutine(coro)
        logger.warning(
            f"{ICON} Rates insert task failed: {exc}",
            extra={"notification": False},
        )
        return
    _pending_rates_inserts.add(future)
    future.add_done_callback(_rates_insert_finished)


# def currency_to_receive(memo: str) -> Currency:
#     """
#     Detects the currency to receive based on the memo.
#     Args:
#         memo (str): The memo to check.
#     Returns:
#         Currency: The detected currency, defaults to HIVE if not found.
#     """
#     if "#hbd" in memo.lower():
#         return Currency.HBD
#     if "#hive" in memo.lower():
#         return Currency.HIVE
#     if not memo or "#sats" in memo.lower() or "#keepsats" in memo.lower():
#         return Currency.SATS
#     return Currency.HIVE  # Default to HIVE if no specific currency is detected


def _parse_iso_datetime(value: str | datetime | None) -> datetime:
    """Parse an ISO-8601 string (or pass-through a datetime) and return a
    timezone-aware datetime (UTC if missing). This centralises the handling of
    inputs like '2026-02-16T16:26:12.316449Z' and avoids fragile global string
    replacements.

    - Accepts datetime, str or None
    - Treats naive datetimes as UTC
    - Returns epoch (1970-01-01 UTC) for invalid/None inputs
    """
    if value is None:
        return datetime(1970, 1, 1, tzinfo=UTC)

    if isinstance(value, datetime):
        dt = value
    else:
        s = str(value).strip()
        # Only convert a trailing 'Z' -> '+00:00' (don't replace all 'Z' chars)
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except Exception:
            # Fallback to epoch on parse failure
            return datetime(1970, 1, 1, tzinfo=UTC)

    # Ensure timezone-aware (treat naive as UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt


class CurrencyPair(StrEnum):
    HIVE_USD = "hive_usd"
    HBD_USD = "hbd_usd"
    BTC_USD = "btc_usd"
    HIVE_HBD = "hive_hbd"
    SATS_HIVE = "hive_sats"
    SATS_HBD = "hbd_sats"
    DASH_USD = "dash_usd"
    SATS_DASH = "sats_dash"


class HiveRatesDB(BaseModel):
    """
    HiveRatesDB is a model that represents the database structure for storing
    cryptocurrency exchange rates.

    Attributes:
        timestamp (datetime): The timestamp when the rates were fetched.
        hive_usd (Decimal): The exchange rate of HIVE to USD.
        btc_usd (Decimal): The exchange rate of BTC to USD.
        sats_hive (Decimal): The exchange rate of Satoshi to HIVE.
        sats_usd (Decimal): The exchange rate of Satoshi to USD.
        sats_hbd (Decimal): The exchange rate of Satoshi to HBD.
        hive_hbd (Decimal): The exchange rate of HIVE to HBD.
    """

    timestamp: datetime
    hive_usd: Decimal
    hbd_usd: Decimal
    btc_usd: Decimal
    hive_hbd: Decimal
    sats_hive: Decimal
    sats_usd: Decimal
    sats_hbd: Decimal
    dash_usd: Decimal = Decimal(0)
    sats_dash: Decimal = Decimal(0)

    @field_validator(
        "hive_usd",
        "hbd_usd",
        "btc_usd",
        "hive_hbd",
        "sats_hive",
        "sats_usd",
        "sats_hbd",
        "dash_usd",
        "sats_dash",
        mode="before",
    )
    @classmethod
    def convert_to_decimal(cls, v):
        if v is None:
            return Decimal(0)
        if isinstance(v, (int, float)):
            return Decimal(str(v))
        if isinstance(v, Decimal128):  # Handle MongoDB Decimal128
            return Decimal(str(v))
        if isinstance(v, str):
            return Decimal(v)
        return v


# Define the annotated type
RawResponseType = Annotated[dict[str, Any] | list[dict[str, Any]], "Raw response type"]


class QuoteResponse(BaseModel):
    """
    QuoteResponse is a model that represents the response of cryptocurrency quotes.

    Attributes:
        hive_usd (Decimal): The price of HIVE in USD. Default is 0.
        hbd_usd (Decimal): The price of HBD in USD. Default is 0.
        btc_usd (Decimal): The price of BTC in USD. Default is 0.
        hive_hbd (Decimal): The price of HIVE in HBD. Default is 0.
        raw_response (dict[str, Any]): The raw response data. Default is an
            empty dictionary.
        fetch_date (datetime): The date and time when the data was fetched. Default is
            the current UTC time.
        error (str): Error message, if any. Default is an empty string.

    Methods:
        __init__: Initializes a new instance of QuoteResponse.
        sats_hive (float): Calculates Satoshis per HIVE based on btc_usd and hive_usd.
        sats_hbd (float): Calculates Satoshis per HBD based on btc_usd and hbd_usd.
        age (int): Calculates the age of the quote in seconds.
    """

    hive_usd: Decimal = Decimal(0)
    hbd_usd: Decimal = Decimal(0)
    btc_usd: Decimal = Decimal(0)
    hive_hbd: Decimal = Decimal(0)
    dash_usd: Decimal = Decimal(0)
    raw_response: RawResponseType = Field(
        default={},
        description="The raw response to queries for this quote as received from the source",
        exclude=True,
    )
    source: str = ""
    fetch_date: datetime = datetime(1970, 1, 1, tzinfo=UTC)
    error: str = ""
    error_details: dict[str, Any] = {}
    # True when this quote is the last good fetch, not a live one.
    stale: bool = False

    @field_validator("hive_usd", "hbd_usd", "btc_usd", "hive_hbd", "dash_usd", mode="before")
    @classmethod
    def convert_to_decimal(cls, v):
        if isinstance(v, (int, float)):
            return Decimal(str(v))
        return v

    @field_validator("fetch_date", mode="before")
    @classmethod
    def parse_fetch_date(cls, v):
        """Accept datetimes or ISO strings (from cache/JSON) and return a tz-aware datetime.

        This ensures model validation always yields a proper datetime for `fetch_date` so
        computed fields (like `age`) never run into string subtraction errors.
        """
        if v is None:
            return datetime(1970, 1, 1, tzinfo=UTC)
        if isinstance(v, str):
            try:
                return _parse_iso_datetime(v)
            except Exception:
                # fallback to epoch on parse failure to keep behavior safe/consistent
                return datetime(1970, 1, 1, tzinfo=UTC)
        return _parse_iso_datetime(v)

    def __init__(
        self,
        hive_usd: Decimal | float | str = Decimal(0),
        hbd_usd: Decimal | float | str = Decimal(0),
        btc_usd: Decimal | float | str = Decimal(0),
        hive_hbd: Decimal | float | str = Decimal(0),
        dash_usd: Decimal | float | str = Decimal(0),
        raw_response: RawResponseType = {},
        source: str = "",
        fetch_date: datetime = datetime(1970, 1, 1, tzinfo=UTC),
        error: str = "",
        error_details: dict[str, Any] = {},
        stale: bool = False,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.hive_usd = Decimal(str(hive_usd)) if hive_usd != Decimal(0) else Decimal(0)
        self.hbd_usd = Decimal(str(hbd_usd)) if hbd_usd != Decimal(0) else Decimal(0)
        self.btc_usd = Decimal(str(btc_usd)) if btc_usd != Decimal(0) else Decimal(0)
        self.hive_hbd = Decimal(str(hive_hbd)) if hive_hbd != Decimal(0) else Decimal(0)
        self.dash_usd = Decimal(str(dash_usd)) if dash_usd != Decimal(0) else Decimal(0)
        self.raw_response = raw_response
        self.source = source
        # Normalize fetch_date (accept ISO strings and naive datetimes)
        self.fetch_date = _parse_iso_datetime(fetch_date)
        self.error = error
        self.error_details = error_details
        self.stale = bool(stale)

    @property
    def is_unset(self) -> bool:
        """
        Check if the quote is unset (i.e., not fetched or invalid).

        Returns:
            bool: True if the quote is unset, False otherwise.
        """
        return self.btc_usd == 0

    @computed_field
    def sats_hive(self) -> Decimal:
        """
        Calculate the number of Satoshis equivalent to one HIVE.
        Computed property so included in model_dump
        Returns:
            Decimal: The number of Satoshis per HIVE, quantized to 6 decimal places.
        """
        if self.btc_usd == 0:
            return Decimal(0)
        sats_per_usd = Decimal(SATS_PER_BTC) / Decimal(str(self.btc_usd))
        return (sats_per_usd * Decimal(str(self.hive_usd))).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @property
    def sats_hive_p(self) -> Decimal:
        """
        Helper Property to help with type checking because `@computed_field`
        is not recognized by some tools.
        Returns:
            Decimal: The value of sats_hive.
        """
        if self.btc_usd == 0:
            return Decimal(0)
        sats_per_usd = Decimal(SATS_PER_BTC) / Decimal(str(self.btc_usd))
        return (sats_per_usd * Decimal(str(self.hive_usd))).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @computed_field
    def sats_hbd(self) -> Decimal:
        """
        Calculate the number of Satoshis equivalent to one HBD (Hive Backed Dollar).
        Computed property so included in model_dump
        Returns:
            Decimal: The number of Satoshis per HBD, quantized to 6 decimal places.
        """
        if self.btc_usd == 0:
            return Decimal(0)
        sats_per_usd = Decimal(SATS_PER_BTC) / Decimal(str(self.btc_usd))
        return (sats_per_usd * Decimal(str(self.hbd_usd))).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @property
    def sats_hbd_p(self) -> Decimal:
        """
        Helper Property to help with type checking because `@computed_field`
        is not recognized by some tools.
        Returns:
            Decimal: The value of sats_hbd.
        """
        if self.btc_usd == 0:
            return Decimal(0)
        sats_per_usd = Decimal(SATS_PER_BTC) / Decimal(str(self.btc_usd))
        return (sats_per_usd * Decimal(str(self.hbd_usd))).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @property
    def sats_usd(self) -> Decimal:
        """
        Calculate Satoshis per USD based on btc_usd.
        Computed property so included in model_dump
        """
        if self.btc_usd == 0:
            return Decimal(0)
        return (Decimal(SATS_PER_BTC) / Decimal(str(self.btc_usd))).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @property
    def sats_usd_p(self) -> Decimal:
        """
        Helper Property to help with type checking because `@computed_field`
        is not recognized by some tools. Added for consistency with other properties.
        Returns:
            Decimal: The value of sats_usd.
        """
        return self.sats_usd

    @computed_field
    def dash_btc(self) -> Decimal:
        """DASH priced in BTC from dash_usd / btc_usd."""
        if self.btc_usd == 0 or self.dash_usd == 0:
            return Decimal(0)
        return (Decimal(str(self.dash_usd)) / Decimal(str(self.btc_usd))).quantize(
            Decimal("0.00000001"), rounding=ROUND_HALF_UP
        )

    @property
    def dash_btc_p(self) -> Decimal:
        return self.dash_btc

    @computed_field
    def sats_per_dash(self) -> Decimal:
        """Satoshis per DASH (ceil-friendly full precision, 6 dp)."""
        if self.dash_btc_p == 0:
            return Decimal(0)
        return (Decimal(SATS_PER_BTC) * self.dash_btc_p).quantize(
            Decimal("0.000001"), rounding=ROUND_HALF_UP
        )

    @property
    def sats_per_dash_p(self) -> Decimal:
        return self.sats_per_dash

    @computed_field
    def age(self) -> float:
        """Calculate the age of the quote in seconds. Accept ISO-string `fetch_date` too."""
        return self.get_age()

    @property
    def age_p(self) -> float:
        """Calculate the age of the quote in seconds. Defensive against string dates."""
        return self.get_age()

    def get_age(self) -> float:
        """Calculate the age of the quote in seconds. Function version (defensive)."""
        fd = _parse_iso_datetime(self.fetch_date)
        return (datetime.now(tz=UTC) - fd).total_seconds()

    @property
    def log_extra(self) -> dict[str, Any]:
        return {"quote_response": self.model_dump(exclude={"raw_response"}, exclude_none=True)}


def quote_prices_present(quote: QuoteResponse | None) -> bool:
    """True when BTC, HIVE and HBD prices are all present and non-zero."""
    if quote is None:
        return False
    return quote.btc_usd > 0 and quote.hive_usd > 0 and quote.hbd_usd > 0


def quote_is_usable(quote: QuoteResponse | None) -> bool:
    """A quote a conversion may use: real prices and no error.

    A stale last-good quote is usable while its age is inside the limit.
    Past that limit the quote carries an error and this returns False.
    """
    if quote is None or quote.error:
        return False
    return quote_prices_present(quote)


def _redis_get_bytes(key: str) -> bytes | None:
    try:
        value = InternalConfig.redis.get(key)
    except Exception as exc:
        logger.warning(
            f"{ICON} Redis read failed for {key}: {exc}",
            extra={"notification": False},
        )
        return None
    if not isinstance(value, (bytes, bytearray)) or not value:
        return None
    return bytes(value)


def load_last_good_quote() -> QuoteResponse | None:
    """Return the stored last good quote, or None when it is missing or empty."""
    raw = _redis_get_bytes(LAST_GOOD_QUOTE_REDIS_KEY)
    if raw is None:
        return None
    try:
        payload = pickle.loads(raw)
    except Exception:
        logger.warning(
            f"{ICON} Could not read the last good quote",
            extra={"notification": False},
        )
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("quote"), dict):
        return None
    try:
        quote = QuoteResponse.model_validate(payload["quote"])
    except Exception:
        return None
    quote.fetch_date = _parse_iso_datetime(payload.get("fetched_at") or quote.fetch_date)
    if not quote_prices_present(quote):
        return None
    return quote


def save_last_good_quote(quote: QuoteResponse) -> None:
    """Store a fresh usable quote with no short TTL. Age is checked on read."""
    if not quote_is_usable(quote) or quote.stale:
        return
    fetched_at = _parse_iso_datetime(quote.fetch_date)
    payload = {
        "quote": quote.model_dump(exclude={"raw_response"}),
        "fetched_at": fetched_at.isoformat(),
    }
    try:
        InternalConfig.redis.set(name=LAST_GOOD_QUOTE_REDIS_KEY, value=pickle.dumps(payload))
    except Exception as exc:
        logger.warning(
            f"{ICON} Could not store the last good quote: {exc}",
            extra={"notification": False},
        )


class AllQuotes(BaseModel):
    """
    AllQuotes class is responsible for fetching and aggregating cryptocurrency quotes
    from various services.

    Attributes:
        quotes (dict[str, QuoteResponse]): A dictionary to store quotes from different
        services.
        fetch_date (datetime): The date and time when the quotes were fetched.
        source (str): The source of the quotes.

        Class Var:

    Methods:
        get_all_quotes(use_cache: bool = True, timeout: float = 30.0):
            Asynchronously fetches quotes from multiple services and stores them in
            the quotes attribute. If the fetching exceeds the specified timeout, it
            logs an error and sets the quotes with timeout errors.

        quote() -> QuoteResponse:
            Retrieves the authoritative quote based on predefined rules. If a valid
            quote from Binance is available, it is returned. If HiveInternalMarket is
            also available, its hive_hbd attribute is included in the response. If no
            valid quote from Binance is found, an average quote is calculated and
            returned.

        calculate_average_quote() -> QuoteResponse:
            Calculates the average values of various cryptocurrency quotes from the
            valid quotes. Returns an object containing the average values for HIVE to
            USD, HBD to USD, BTC to USD, and HIVE to HBD.

        hive_hbd() -> float:
            Calculates the average HIVE to HBD value from the available quotes. If
            HiveInternalMarket is available, its hive_hbd value is returned. If no
            valid Hive HBD price is found, raises a ValueError.
    """

    quotes: dict[str, QuoteResponse] = {}
    quote: QuoteResponse = QuoteResponse()
    fetch_date: datetime = datetime.now(tz=UTC)
    source: str = ""
    redis_hit: bool = False

    fetch_date_class: ClassVar[datetime] = datetime.now(tz=UTC)
    db_store_timestamp: ClassVar[datetime | None] = None

    def get_one_quote(self) -> QuoteResponse:
        """
        Get the authoritative quote based on rules.

        A live Binance quote wins. Otherwise an average of the other live sources
        is used. When every live source has failed or returned a zero price, the
        last good quote is returned with stale=True if it is still within
        LAST_GOOD_QUOTE_MAX_AGE_S. Older than that, the quote is an error and
        must not be used for a conversion.

        Returns:
            QuoteResponse: The authoritative quote or an error message if no valid
            quote is found.

        Side Effect:
            Updates the self.quote object
        """
        live = self._select_live_quote()
        if live is not None and quote_is_usable(live):
            live.stale = False
            self.quote = live
            return live
        return self._fallback_last_good()

    def _select_live_quote(self) -> QuoteResponse | None:
        """Pick a live Binance quote, or an average. None when nothing live is usable."""
        if self.quotes:
            if Binance.__name__ in self.quotes and not self.quotes[Binance.__name__].error:
                quote = self.quotes[Binance.__name__]
                # If HiveInternalMarket is available, use its hive_hbd value and
                # derive a more accurate HBD/USD price from hive_usd / hive_hbd.
                if (
                    HiveInternalMarket.__name__ in self.quotes
                    and not self.quotes[HiveInternalMarket.__name__].error
                    and self.quotes[HiveInternalMarket.__name__].hive_hbd > 0
                ):
                    quote_dict = quote.model_dump()
                    # Use the authoritative Hive HBD from HiveInternalMarket
                    hive_hbd_val = Decimal(str(self.quotes[HiveInternalMarket.__name__].hive_hbd))
                    quote_dict["hive_hbd"] = hive_hbd_val
                    # If we have hive_usd, compute hbd_usd = hive_usd / hive_hbd
                    if quote_dict.get("hive_usd"):
                        try:
                            hive_usd_val = Decimal(str(quote_dict.get("hive_usd")))
                            if hive_hbd_val and hive_usd_val:
                                quote_dict["hbd_usd"] = hive_usd_val / hive_hbd_val
                            if abs(Decimal(1) - quote_dict["hbd_usd"]) > HBD_PRICE_WARNING_DELTA:
                                logger.warning(
                                    f"Calculated HBD/USD price is low/high deviation: {quote_dict['hbd_usd']:.3f}",
                                    extra={
                                        "notification": False,
                                        "quote_dict": quote_dict,
                                        "error_code": "Low HBD USD Price",
                                    },
                                )
                            else:
                                logger.debug(
                                    f"Calculated HBD/USD price: {quote_dict['hbd_usd']:.3f}",
                                    extra={
                                        "quote_dict": quote_dict,
                                        "error_code_clear": "Low HBD USD Price",
                                    },
                                )
                        except Exception:
                            # Fall back to leaving hbd_usd as-is if any conversion fails
                            logger.debug(
                                "Failed to calculate HBD/USD from hive_usd and hive_hbd; leaving hbd_usd as-is"
                            )
                    quote = QuoteResponse.model_validate(quote_dict)
                quote = self._overlay_dash_usd(quote)
                if quote_is_usable(quote):
                    self.quote = quote
                    self.source = Binance.__name__
                    return quote
            # Binance is missing, errored, or priced at zero. Average the rest.
            avg_quote = self.calculate_average_quote()
            if avg_quote and quote_is_usable(avg_quote):
                avg_quote = self._overlay_dash_usd(avg_quote)
                if quote_is_usable(avg_quote):
                    self.quote = avg_quote
                    self.source = "Average"
                    return avg_quote

        return None

    def _fallback_last_good(self, *, announce: bool = True) -> QuoteResponse:
        """Serve the last good quote, or an error once it is past the staleness limit."""
        stored = load_last_good_quote()
        if stored is None:
            self.source = "failure"
            quote = QuoteResponse(error="No valid quote found")
            self.quote = quote
            return quote

        age_s = stored.get_age()
        stored.stale = True
        self.source = stored.source or "last_good"
        if age_s <= LAST_GOOD_QUOTE_MAX_AGE_S:
            stored.error = ""
            if announce:
                logger.warning(
                    f"{ICON} Serving last good quote, age {age_s:.0f}s, stale=True",
                    extra={"notification": False, "quote_age_s": age_s, "stale": True},
                )
        else:
            stored.error = PRICING_UNAVAILABLE
            if announce:
                logger.warning(
                    f"{ICON} Last good quote is {age_s:.0f}s old; {PRICING_UNAVAILABLE}",
                    extra={"notification": False, "quote_age_s": age_s, "stale": True},
                )
        self.quote = stored
        return stored

    def _overlay_dash_usd(self, quote: QuoteResponse) -> QuoteResponse:
        """If Binance (or average) has no DASHUSDT, fill dash_usd from CG/CMC."""
        if quote.dash_usd > 0:
            return quote
        for name in (CoinGecko.__name__, CoinMarketCap.__name__):
            other = self.quotes.get(name)
            if other and not other.error and other.dash_usd > 0:
                quote_dict = quote.model_dump()
                quote_dict["dash_usd"] = other.dash_usd
                return QuoteResponse.model_validate(quote_dict)
        vals = [q.dash_usd for q in self.quotes.values() if not q.error and q.dash_usd > 0]
        if vals:
            quote_dict = quote.model_dump()
            quote_dict["dash_usd"] = sum(vals) / Decimal(len(vals))
            return QuoteResponse.model_validate(quote_dict)
        return quote

    async def get_binance_quote(self) -> QuoteResponse:
        """
        Get the quote from Binance. Special non async call for use in Transfer init

        Returns:
            QuoteResponse: The quote from Binance or an error message if the quote
            could not be fetched.
        """
        binance_quote = Binance().get_quote_sync()
        self.quotes["Binance"] = binance_quote
        self.fetch_date = binance_quote.fetch_date
        return binance_quote

    # @async_time_decorator
    async def get_all_quotes(
        self, use_cache: bool = True, timeout: float = 60.0, store_db: bool = True
    ) -> None:
        """
        Asynchronously fetches cryptocurrency quotes from multiple services, with optional caching, timeout, and database storage.
        Args:
            use_cache (bool, optional): If True, attempts to use cached quotes before fetching new data. Defaults to True.
            timeout (float, optional): Maximum time in seconds to wait for all quote services to respond. Defaults to 60.0.
            store_db (bool, optional): If True, stores the fetched quotes in the database. Defaults to True.
        Returns:
            None
        Side Effects:
            - Updates self.quotes with the latest quote data or error responses.
            - Updates self.fetch_date with the current fetch timestamp.
            - Logs detailed information and errors during the fetching process.
            - Stores quotes in Redis cache and optionally in the database.
            - Skips quote services that are switched off in the admin Quote Sources page.
        Raises:
            asyncio.TimeoutError: If fetching quotes exceeds the specified timeout.
            Exception: If any quote service raises an exception during fetching.
        Note:
            Errors from individual services are logged and included in the quote responses.
        """
        start = timer()
        global_cache = await self.check_global_cache()
        # log_func = logger.debug if global_cache else logger.info
        log_func = logger.debug
        log_func(f"{ICON} Global rate check cache hit: {global_cache}, use_cache: {use_cache}")
        if use_cache and global_cache:
            logger.debug(
                f"{ICON} Quotes fetched from main cache in {timer() - start:.4f} seconds",
            )
            return
        if pause_outbound("quotes", f"{ICON} Outbound path down; serving cached quotes"):
            # use_cache=False still must not open the four quote sockets while
            # the shared probe says the public path is down.
            if not global_cache:
                self.quote = self._fallback_last_good(announce=False)
            return
        all_services = enabled_quote_service_clients()
        self.fetch_date = datetime.now(tz=UTC)
        if not all_services:
            logger.error(
                f"{ICON} Every quote service is disabled; no prices were fetched",
                extra={"notification": True},
            )
            self.quotes = {}
            self.quote = QuoteResponse(error="All quote services are disabled")
            self.source = ""
            return
        tasks: dict[str, asyncio.Task] = {}

        # per-service timeout smaller than overall; helps avoid a single slow provider
        PER_SERVICE_TIMEOUT = min(timeout, 15.0)

        async def _fetch_with_limit(service):
            try:
                # wrap each service call in its own timeout so we can return a
                # QuoteResponse error if it takes too long.  This prevents a hung
                # HiveInternalMarket call (which has no built-in timeout) from
                # lasting the entire global timeout period.
                return await asyncio.wait_for(service.get_quote(use_cache), PER_SERVICE_TIMEOUT)
            except TimeoutError:
                return QuoteResponse(
                    source=service.__class__.__name__,
                    fetch_date=datetime.now(tz=UTC),
                    error=f"Service timeout after {PER_SERVICE_TIMEOUT} seconds",
                )

        try:
            async with asyncio.timeout(timeout):
                logger.debug(
                    f"{ICON} Fetching quotes with timeout of {timeout} seconds",
                    extra={"services": [service.__class__.__name__ for service in all_services]},
                )
                async with asyncio.TaskGroup() as tg:
                    for service in all_services:
                        name = service.__class__.__name__
                        tasks[name] = tg.create_task(_fetch_with_limit(service))
        except TimeoutError as e:
            logger.error(
                f"{ICON} Quote fetching exceeded timeout of {timeout} seconds",
                exc_info=True,
                extra={"timeout": timeout, "error": e},
            )
            # don't return early; we'll inspect `tasks` below and mark cancelled

        # assemble quote results; handle cancelled tasks separately
        self.quotes = {}
        for service_name, task in tasks.items():
            if task.cancelled():
                # outer timeout hit before this service finished
                self.quotes[service_name] = QuoteResponse(
                    error=f"Timeout after {timeout} seconds",
                    source=service_name,
                    fetch_date=datetime.now(tz=UTC),
                )
            else:
                try:
                    self.quotes[service_name] = await task
                except Exception as e:
                    logger.error(f"Error fetching quote from {service_name}: {e}")
                    self.quotes[service_name] = QuoteResponse(error=str(e), source=service_name)

        log_func(
            f"{ICON} Quotes fetched successfully in {timer() - start:.4f} seconds",
            extra={
                "quotes": self.quotes,
                "fetch_date": self.fetch_date,
            },
        )
        for quote in self.quotes.values():
            if quote.error:
                logger.error(
                    f"{ICON} Error in quote from {quote.source}: {quote.error[:20]}",
                    extra={"notification": False, **quote.log_extra},
                )
        self.quote = self.get_one_quote()
        self.fetch_date = self.quote.fetch_date
        AllQuotes.fetch_date_class = self.fetch_date
        self.redis_hit = False
        # A failed fetch must not replace a good cache with an empty quote set.
        if quote_is_usable(self.quote) and not self.quote.stale:
            self._write_global_cache()
            save_last_good_quote(self.quote)
            if store_db:
                await self.db_store_quote()
        else:
            logger.warning(
                f"{ICON} No fresh usable quote; leaving the cached quote in place",
                extra={
                    "notification": False,
                    "stale": self.quote.stale,
                    "error": self.quote.error,
                    "quote_age_s": self.quote.get_age(),
                },
            )

    def global_quote_pack(self) -> dict[str, Any]:
        """
        Pack the global quotes into a dictionary format.

        Returns:
            dict[str, Any]: A dictionary containing the packed global quotes.
        """
        return {
            "quotes": self.all_quotes_filtered(),
            "fetch_date": self.fetch_date.isoformat() if self.fetch_date else None,
            "source": self.source,
        }

    def _write_global_cache(self) -> None:
        """Write the short-lived global cache. Never write an empty quote set."""
        packed = self.global_quote_pack()
        if not packed.get("quotes"):
            logger.warning(
                f"{ICON} Not writing the global quote cache; the quote set is empty",
                extra={"notification": False},
            )
            return
        cache_times = (
            TESTING_CACHE_TIMES if InternalConfig().config.development.enabled else CACHE_TIMES
        )
        try:
            InternalConfig.redis.set(
                name=GLOBAL_QUOTE_REDIS_KEY,
                value=pickle.dumps(packed),
                ex=cache_times["Global"],
            )
        except Exception as exc:
            logger.warning(
                f"{ICON} Could not write the global quote cache: {exc}",
                extra={"notification": False},
            )

    def all_quotes_filtered(self) -> dict[str, dict[str, Any]]:
        """
        Filter out quotes with errors and return the remaining valid quotes.

        Returns:
            dict[str, QuoteResponse]: A dictionary containing only the valid quotes
            without errors.
        """
        no_error_quotes = {}
        for service_name, quote in self.quotes.items():
            if not quote.error:
                quote_dict = quote.model_dump(exclude={"raw_response"})
                # Ensure fetch_date is serialized as ISO string
                if "fetch_date" in quote_dict and hasattr(quote_dict["fetch_date"], "isoformat"):
                    quote_dict["fetch_date"] = quote_dict["fetch_date"].isoformat()
                no_error_quotes[service_name] = quote_dict
        return no_error_quotes

    def unpack_quotes(self, cache_data: dict[str, Any]) -> dict[str, QuoteResponse]:
        """
        Unpack the quotes from the cached data, handling datetime conversion.

        Returns:
            dict[str, QuoteResponse]: A dictionary containing the unpacked quotes.
        """
        quotes = {}
        for service_name, quote_data in cache_data.get("quotes", {}).items():
            # Convert ISO string back to datetime if needed
            if "fetch_date" in quote_data and isinstance(quote_data["fetch_date"], str):
                quote_data["fetch_date"] = _parse_iso_datetime(quote_data["fetch_date"])
            quotes[service_name] = QuoteResponse.model_validate(quote_data)
        return quotes

    async def check_global_cache(self) -> bool:
        """
        Check if the global cache is available and valid.

        Returns:
            bool: True if the global cache is valid, False otherwise.
        """
        raw = _redis_get_bytes(GLOBAL_QUOTE_REDIS_KEY)
        if raw is None:
            raw = _redis_get_bytes(LEGACY_GLOBAL_QUOTE_REDIS_KEY)
        if not raw:
            self.redis_hit = False
            return False
        try:
            cache_data = pickle.loads(raw)
        except Exception:
            self.redis_hit = False
            return False
        if not isinstance(cache_data, dict) or not cache_data.get("quotes"):
            self.redis_hit = False
            return False
        # Handle fetch_date conversion
        if "fetch_date" in cache_data:
            # Normalize whatever form was stored in cache (str or datetime)
            self.fetch_date = _parse_iso_datetime(cache_data.get("fetch_date"))
        self.quotes = self.unpack_quotes(cache_data)
        live = self._select_live_quote()
        if live is None or not quote_is_usable(live):
            self.redis_hit = False
            return False
        live.stale = False
        self.quote = live
        self.source = cache_data.get("source") or self.source
        self.redis_hit = True
        return True

    def legacy_api_format(self) -> dict[str, Any]:
        """
        Format cryptocurrency quotes in a compact, flat structure for API responses.

        Returns:
            dict: A dictionary with cryptocurrency exchange rates and metadata.
        """
        # Get the authoritative quote (usually from Binance unless error)
        quote = self.get_one_quote()

        # Calculate sats per USD
        sats_usd = Decimal(SATS_PER_BTC) / quote.btc_usd if quote.btc_usd else Decimal(0)

        # Collect any errors from services
        fetch_errors = []
        for service_name, service_quote in self.quotes.items():
            if service_quote.error:
                fetch_errors.append(f"{service_name}: {service_quote.error}")

        # Determine if this was a Redis hit - simplistic approach
        age = quote.age

        # Build the formatted output
        result = {
            "BTC_USD": quote.btc_usd,
            "sats_USD": sats_usd,
            "HBD_USD": quote.hbd_usd,
            "HiveMarket_HBD_USD": quote.hbd_usd,  # Same as HBD_USD unless you have a specific source
            "Hive_USD": quote.hive_usd,
            "Hive_HBD": quote.hive_hbd,
            "sats_Hive": quote.sats_hive,
            "sats_HBD": quote.sats_hbd,
            "DASH_USD": quote.dash_usd,
            "sats_DASH": quote.sats_per_dash,
            "Hive_sats": float(Decimal(1) / quote.sats_hive_p) if quote.sats_hive_p else 0,
            "HBD_sats": float(Decimal(1) / quote.sats_hbd_p) if quote.sats_hbd_p else 0,
            "fetch_error": fetch_errors,
            "last_fetch": quote.fetch_date.isoformat(),
            "fetch_time": age,  # Using age as a proxy for fetch time
            "quote_age_s": quote.get_age(),
            "stale": bool(quote.stale),
            "conversion": None,  # Add conversion logic if needed
            "redis_hit": self.redis_hit,
        }

        return result

    # MARK: DB Store Quote

    def db_hive_rates_db_record(self) -> HiveRatesDB:
        """
        Create a HiveRatesDB record from the current quote data.

        Returns:
            HiveRatesDB: The database record representing the current quote.
        """
        return HiveRatesDB(
            timestamp=self.fetch_date,
            hive_usd=Decimal(str(self.quote.hive_usd)),
            hbd_usd=Decimal(str(self.quote.hbd_usd)),
            btc_usd=Decimal(str(self.quote.btc_usd)),
            sats_hive=self.quote.sats_hive_p,
            sats_usd=self.quote.sats_usd,
            sats_hbd=self.quote.sats_hbd_p,
            hive_hbd=Decimal(str(self.quote.hive_hbd)),
            dash_usd=Decimal(str(self.quote.dash_usd)),
            sats_dash=self.quote.sats_per_dash_p,
        )

    async def db_store_quote(self, store_db: bool = True) -> HiveRatesDB:
        """
        Store cryptocurrency quotes in the database.

        This asynchronous method saves cryptocurrency exchange rates into the database.
        It uses the MongoDB client to insert records into the "hive_rates" collection.
        Each record includes a timestamp, a currency pair, and its corresponding value.

        The following currency pairs are stored:
        - "hive_usd": Hive to USD exchange rate.
        - "btc_usd": Bitcoin to USD exchange rate.
        - "sats_hive": Satoshi to Hive exchange rate.
        - "hive_hbd": Hive to HBD exchange rate.

        Logs debug messages for each successful insertion.

        Returns:
            None
        """
        record = self.db_hive_rates_db_record()
        if not store_db:
            return record
        if (
            AllQuotes.db_store_timestamp
            and self.fetch_date - AllQuotes.db_store_timestamp
            < timedelta(seconds=DB_RATES_MIN_INTERVAL)
        ):
            delta = format_time_delta(datetime.now(tz=UTC) - AllQuotes.db_store_timestamp)
            logger.debug(f"{ICON} Skipping database store, last store was {delta} ago")
            return record
        try:
            AllQuotes.db_store_timestamp = self.fetch_date
            context = f"{DB_RATES_COLLECTION}:{self.fetch_date.isoformat()}"
            # Get the model dump and convert Decimal objects to strings for MongoDB compatibility
            document = record.model_dump()
            document = convert_decimals_for_mongodb(document)

            # Do not await: the quote is already returned. The insert runs on
            # the loop that owns InternalConfig.db_client, which may not be
            # the loop that fetched the quote.
            _schedule_rates_insert(
                mongo_call(
                    lambda: AllQuotes.collection().insert_one(document=document),
                    error_code="mongodb_rates_insert",
                    context=context,
                ),
                name=f"rates_insert:{self.fetch_date.isoformat()}",
            )
            return record
        except Exception as e:
            logger.warning(
                f"{ICON} Failed to insert rates into database: {e}",
                extra={"notification": False},
            )
        return record

    @property
    def collection_name(self) -> str:
        """
        Get the collection name for storing quotes in the database.

        Returns:
            str: The name of the collection where quotes are stored.
        """
        return DB_RATES_COLLECTION

    @classmethod
    def collection(cls) -> AsyncCollection:
        """
        Get the collection for storing quotes in the database.

        Returns:
            AsyncCollection: The collection where quotes are stored.
        """
        return InternalConfig.db[DB_RATES_COLLECTION]

    def calculate_average_quote(self) -> QuoteResponse | None:
        """
        Calculate the average values of various cryptocurrency quotes.

        This method filters out quotes with errors and calculates the average
        values for HIVE to USD, HBD to USD, BTC to USD, and HIVE to HBD from
        the remaining valid quotes.

        Returns:
            QuoteResponse: An object containing the average values for the
            following:
            - hive_usd (float): The average HIVE to USD value.
            - hbd_usd (float): The average HBD to USD value.
            - btc_usd (float): The average BTC to USD value.
            - hive_hbd (float): The average HIVE to HBD value.
            - raw_response (dict): An empty dictionary.

            If there are no valid quotes, returns None.
        """
        # Must exclude HiveInternalMarket quote because it only quotes for HBD Hive
        good_quotes = [
            quote
            for quote in self.quotes.values()
            if not (quote.error or quote.source == "HiveInternalMarket")
        ]
        error_details = {
            quote.source: quote.error_details for quote in self.quotes.values() if quote.error
        }

        if not good_quotes:
            self.source = "failure"
            return None
        self.source = ", ".join([quote.source for quote in good_quotes])

        # A zero leg is a missing price, not a real zero. CoinMarketCap does
        # this for an inactive HBD. Leave that leg out of the average.
        avg_hive_usd = _average_positive(quote.hive_usd for quote in good_quotes)
        avg_btc_usd = _average_positive(quote.btc_usd for quote in good_quotes)
        avg_hbd_usd = _average_positive(quote.hbd_usd for quote in good_quotes)
        avg_hive_hbd = _average_positive(quote.hive_hbd for quote in good_quotes)
        avg_dash_usd = _average_positive(quote.dash_usd for quote in good_quotes)

        # get the latest fetch date of the quotes in good_quotes
        fetch_dates = [quote.fetch_date for quote in good_quotes]
        self.fetch_date = (
            max(fetch for fetch in fetch_dates if fetch is not None)
            if fetch_dates
            else datetime.now(tz=UTC)
        )
        return QuoteResponse(
            hive_usd=avg_hive_usd,
            hbd_usd=avg_hbd_usd,
            btc_usd=avg_btc_usd,
            hive_hbd=avg_hive_hbd,
            dash_usd=avg_dash_usd,
            source=self.source,
            fetch_date=self.fetch_date,
            raw_response={},  # You can decide what to put here
            error_details=error_details,
        )

    @property
    def hive_hbd(self) -> Decimal:
        if HiveInternalMarket.__name__ in self.quotes:
            return self.quotes[HiveInternalMarket.__name__].hive_hbd
        hive_hbd = Decimal(0)
        count = 0
        for quote in self.quotes.values():
            if quote.hive_hbd:
                hive_hbd += quote.hive_hbd
                count += 1
        if count == 0:
            raise ValueError("No valid Hive HBD price found")
        return hive_hbd / count


def hive_rates_db_record(quote) -> HiveRatesDB:
    """
    Create a HiveRatesDB record from the current quote data.

    Returns:
        HiveRatesDB: The database record representing the current quote.
    """
    return HiveRatesDB(
        timestamp=quote.fetch_date,
        hive_usd=Decimal(str(quote.hive_usd)),
        hbd_usd=Decimal(str(quote.hbd_usd)),
        btc_usd=Decimal(str(quote.btc_usd)),
        sats_hive=quote.sats_hive_p,
        sats_usd=quote.sats_usd,
        sats_hbd=quote.sats_hbd_p,
        hive_hbd=Decimal(str(quote.hive_hbd)),
        dash_usd=Decimal(str(quote.dash_usd)),
        sats_dash=quote.sats_per_dash_p,
    )


class QuoteServiceError(Exception):
    pass


class CoinGeckoError(QuoteServiceError):
    pass


class BinanceError(QuoteServiceError):
    pass


class CoinMarketCapError(QuoteServiceError):
    pass


def _decimal_price(value: Any) -> Decimal:
    """Parse a market price. Null, blank, and non-numeric values are 0."""
    if value is None or value == "":
        return Decimal(0)
    try:
        price = Decimal(str(value))
    except InvalidOperation:
        return Decimal(0)
    if not price.is_finite() or price <= 0:
        return Decimal(0)
    return price


def _cmc_usd_price(row: Any) -> Decimal:
    """USD price from one CoinMarketCap asset row. A missing row is 0."""
    if not isinstance(row, dict):
        return Decimal(0)
    usd = (row.get("quote") or {}).get("USD") or {}
    if not isinstance(usd, dict):
        return Decimal(0)
    return _decimal_price(usd.get("price"))


def _average_positive(values) -> Decimal:
    """Mean of the positive values. An empty set is 0."""
    present = [Decimal(str(value)) for value in values if value and Decimal(str(value)) > 0]
    if not present:
        return Decimal(0)
    return sum(present, Decimal(0)) / Decimal(len(present))


class HiveInternalMarketError(QuoteServiceError):
    pass


class QuoteService(ABC):
    @abstractmethod
    async def get_quote(self, use_cache: bool = True) -> QuoteResponse:
        pass

    async def check_cache(self, use_cache: bool = True) -> QuoteResponse | None:
        if use_cache:
            key = f"{self.__class__.__name__}:get_quote"
            redis_client = InternalConfig.redis
            cached_quote = redis_client.get(key)
            if cached_quote:
                return pickle.loads(cached_quote)
        return None

    async def set_cache(self, quote: QuoteResponse) -> None:
        key = f"{self.__class__.__name__}:get_quote"
        try:
            if InternalConfig().config.development.enabled:
                cache_times = TESTING_CACHE_TIMES
            else:
                cache_times = CACHE_TIMES
            expiry = cache_times[self.__class__.__name__]
            redis_client = InternalConfig.redis
            redis_client.set(name=key, value=pickle.dumps(quote), ex=expiry)
        except Exception as e:
            logger.warning(
                f"{ICON} Failed to set cache for {key}: {e}",
                extra={"notification": False},
            )


class CoinGecko(QuoteService):
    async def get_quote(self, use_cache: bool = True) -> QuoteResponse:
        cached_quote = await self.check_cache(use_cache=use_cache)
        if cached_quote:
            return cached_quote
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    ALL_PRICES_COINGECKO, timeout=10, follow_redirects=True
                )
                if response.status_code == 200:
                    pri = response.json()
                    dash_usd_raw = (pri.get("dash") or {}).get("usd") or 0
                    quote_response = QuoteResponse(
                        hive_usd=Decimal(str(pri["hive"]["usd"])),
                        hbd_usd=Decimal(str(pri["hive_dollar"]["usd"])),
                        btc_usd=Decimal(str(pri["bitcoin"]["usd"])),
                        hive_hbd=Decimal(str(pri["hive"]["usd"]))
                        / Decimal(str(pri["hive_dollar"]["usd"])),
                        dash_usd=Decimal(str(dash_usd_raw)),
                        raw_response=pri,
                        source=self.__class__.__name__,
                        fetch_date=datetime.now(tz=UTC),
                    )
                    await self.set_cache(quote_response)
                    return quote_response
                else:
                    raise CoinGeckoError(f"Failed to get quote: {response.text}")
        except Exception as ex:
            message = f"Problem calling {self.__class__.__name__} API {ex}"
            return QuoteResponse(
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
                error=message,
                error_details={"exception": str(ex), "exception_type": type(ex).__name__},
            )


class Binance(QuoteService):
    async def get_quote(self, use_cache: bool = True) -> QuoteResponse:
        """
        Retrieve a cryptocurrency quote, optionally using a cached value.

        Args:
            use_cache (bool): Whether to use the cached quote if available. Defaults to True.

        Returns:
            QuoteResponse: The retrieved cryptocurrency quote, either from the cache or fetched synchronously.

        Notes:
            - If a cached quote is available and `use_cache` is True, it will be returned.
            - If no cached quote is available or `use_cache` is False, a new quote will be fetched
              synchronously (in a thread pool to avoid blocking) and stored in the cache.
        """
        cached_quote = await self.check_cache(use_cache=use_cache)
        if cached_quote:
            return cached_quote
        # Run the synchronous Binance SDK call in a thread pool to avoid blocking the event loop
        quote = await asyncio.to_thread(self.get_quote_sync, use_cache=use_cache)
        await self.set_cache(quote)
        return quote

    def get_quote_sync(self, use_cache: bool = True) -> QuoteResponse:
        """
        Fetches cryptocurrency quotes synchronously using the Binance API.

        This method retrieves the median prices for HIVE/USDT, HIVE/BTC, and BTC/USDT
        trading pairs from Binance. It calculates additional derived values such as
        HIVE to HBD and HIVE to BTC prices. The results are returned in a `QuoteResponse`
        object.

        Args:
            use_cache (bool): Whether to use cached data. Defaults to True.

        Returns:
            QuoteResponse: An object containing the fetched cryptocurrency prices,
            metadata, and any errors encountered during the process.

        Raises:
            Exception: If an error occurs during the API call or data processing,
            it is caught and logged, and an error response is returned.
        """

        try:
            # raise Exception("debug")
            client = get_client()
            ticker_info = client.book_ticker(symbols=["HIVEUSDT", "BTCUSDT"])
            if not isinstance(ticker_info, list):
                ticker_info = [ticker_info]
            try:
                dash_ticker = client.book_ticker(symbols=["DASHUSDT"])
                if isinstance(dash_ticker, list):
                    ticker_info = ticker_info + dash_ticker
                elif isinstance(dash_ticker, dict) and dash_ticker.get("symbol"):
                    ticker_info.append(dash_ticker)
            except Exception:
                logger.debug(f"{ICON} Binance DASHUSDT unavailable; Hive/BTC quote continues")
            by_symbol: dict[str, dict] = {}
            for ticker in ticker_info:
                if isinstance(ticker, dict) and ticker.get("symbol"):
                    by_symbol[str(ticker["symbol"])] = ticker
            ticker_info = list(by_symbol.values())
            medians: dict[str, Decimal] = {}
            for ticker in ticker_info:
                bid_price = Decimal(str(ticker["bidPrice"]))
                ask_price = Decimal(str(ticker["askPrice"]))
                medians[ticker["symbol"]] = (bid_price + ask_price) / Decimal(2)

            hive_usd = medians["HIVEUSDT"]
            hbd_usd = Decimal(1)
            btc_usd = medians["BTCUSDT"]
            hive_hbd = hive_usd / hbd_usd
            dash_usd = medians.get("DASHUSDT", Decimal(0))

            # calc hive to btc price based on hiveusdt and btcusdt
            hive_sats = (hive_usd / btc_usd) * Decimal(SATS_PER_BTC)
            logger.debug(f"{ICON} Binance Hive to BTC price : {hive_sats:.1f}")

            quote_response = QuoteResponse(
                hive_usd=hive_usd,
                hbd_usd=hbd_usd,
                btc_usd=btc_usd,
                hive_hbd=hive_hbd,
                dash_usd=dash_usd,
                raw_response=ticker_info,
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
            )
            return quote_response

        except Exception as ex:
            message = f"Problem calling {self.__class__.__name__} API {ex}"
            return QuoteResponse(
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
                error=message,
                error_details={"exception": str(ex), "exception_type": type(ex).__name__},
            )


class CoinMarketCap(QuoteService):
    async def get_quote(self, use_cache: bool = True) -> QuoteResponse:
        cached_quote = await self.check_cache(use_cache=use_cache)
        if cached_quote:
            return cached_quote

        url = ALL_PRICES_COINMARKETCAP
        cmc_ids = {
            "BTC_USD": "1",
            "Hive_USD": "5370",
            "HBD_USD": "5375",
            "DASH_USD": "131",
        }
        ids_str = [str(id) for _, id in cmc_ids.items()]
        call_ids = ",".join(ids_str)
        params = {"id": call_ids, "convert": "USD"}
        try:
            api_keys_config = InternalConfig().config.api_keys
            headers = {
                "Accepts": "application/json",
                "X-CMC_PRO_API_KEY": api_keys_config.coinmarketcap,
            }
            # raise Exception("debug")
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    url,
                    params=params,
                    headers=headers,
                    timeout=10,
                    follow_redirects=True,
                )
            if response.status_code == 200:
                resp_json = response.json()
                data = resp_json["data"]
                hive_usd = _cmc_usd_price(data[cmc_ids["Hive_USD"]])
                btc_usd = _cmc_usd_price(data[cmc_ids["BTC_USD"]])
                # HBD (id 5375) can be inactive, with quote.USD.price null.
                # That must not discard the Hive, Bitcoin, and Dash prices.
                hbd_usd = _cmc_usd_price(data.get(cmc_ids["HBD_USD"]))
                dash_usd = _cmc_usd_price(data.get(cmc_ids["DASH_USD"]))
                if hive_usd <= 0 or btc_usd <= 0:
                    raise CoinMarketCapError("CoinMarketCap returned no Hive or Bitcoin price")
                if hbd_usd > 0:
                    hive_hbd = hive_usd / hbd_usd
                else:
                    hive_hbd = Decimal(0)
                    logger.warning(
                        f"{ICON} CoinMarketCap HBD price is missing; keeping the other prices",
                        extra={"notification": False, "source": self.__class__.__name__},
                    )
                quote_response = QuoteResponse(
                    hive_usd=hive_usd,
                    hbd_usd=hbd_usd,
                    btc_usd=btc_usd,
                    hive_hbd=hive_hbd,
                    dash_usd=dash_usd,
                    raw_response=resp_json,
                    source=self.__class__.__name__,
                    fetch_date=datetime.now(tz=UTC),
                )
                await self.set_cache(quote_response)
                return quote_response
            else:
                raise CoinMarketCapError(f"Failed to get quote: {response.text}")
        except Exception as ex:
            message = f"Problem calling {self.__class__.__name__} API {ex}"
            return QuoteResponse(
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
                error=message,
                error_details={"exception": str(ex), "exception_type": type(ex).__name__},
            )


class HiveInternalMarket(QuoteService):
    async def get_quote(self, use_cache: bool = True) -> QuoteResponse:
        self.source = "HiveInternalMarket"
        # Caching doesn't work for HiveInternalMarket
        # cached_quote = await self.check_cache(use_cache=use_cache)
        # if cached_quote:
        #     return cached_quote
        from v4vapp_backend_v2.hive.hive_extras import call_hive_internal_market

        try:
            hive_quote = await call_hive_internal_market()
            if hive_quote.error:
                raise HiveInternalMarketError(
                    f"Problem calling Hive Market API {hive_quote.error}"
                )
            hive_hbd = hive_quote.hive_hbd if hive_quote.hive_hbd else 0
            raw_response = hive_quote.raw_response
            quote_response = QuoteResponse(
                hive_usd=Decimal(0),
                hbd_usd=Decimal(0),
                btc_usd=Decimal(0),
                hive_hbd=Decimal(str(hive_hbd)),
                raw_response=raw_response,
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
            )
            # await self.set_cache(quote_response)  # Do not cache HiveInternalMarket quote as it is only used for hive_hbd and we want to ensure it is always fresh
            return quote_response
        except Exception as ex:
            message = f"Problem calling {self.__class__.__name__} API {ex}"
            return QuoteResponse(
                source=self.__class__.__name__,
                fetch_date=datetime.now(tz=UTC),
                error=message,
                error_details={"exception": str(ex), "exception_type": type(ex).__name__},
            )


def enabled_quote_service_clients() -> list[QuoteService]:
    """Quote clients that are switched on, in the same order as QUOTE_SERVICE_NAMES."""
    registry: dict[str, type[QuoteService]] = {
        "CoinGecko": CoinGecko,
        "Binance": Binance,
        "CoinMarketCap": CoinMarketCap,
        "HiveInternalMarket": HiveInternalMarket,
    }
    flags = read_quote_service_flags()
    enabled: list[QuoteService] = []
    disabled: list[str] = []
    for name in QUOTE_SERVICE_NAMES:
        if flags.get(name, True):
            enabled.append(registry[name]())
        else:
            disabled.append(name)
    _log_disabled_quote_services(tuple(disabled))
    return enabled


def per_diff(a: float, b: float) -> float:
    """
    Calculate the percentage difference between two numbers.

    Args:
        a (float): The first number.
        b (float): The second number.

    Returns:
        float: The percentage difference between `a` and `b`. If `b` is 0, returns 0.
    """
    if b == 0:
        return 0
    return ((a - b) / b) * 100


# Last line

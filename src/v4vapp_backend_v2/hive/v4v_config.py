import asyncio
import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from time import sleep

import httpx
from nectar.account import Account
from nectar.hive import Hive
from pydantic import BaseModel, Field, field_validator, model_validator

from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.hive.hive_api_endpoints import (
    get_hive_api_endpoints,
    mark_hive_api_endpoint_healthy,
)

# from helpers.cryptoprices import CryptoConversion, CryptoPrices
from v4vapp_backend_v2.hive.hive_extras import default_hive_nodes, get_verified_hive_client

CONFIG_ROOT_KEY = "v4vapp_hiveconfig"
ICON = "⚙️v"

# Class names of the quote services in AllQuotes.get_all_quotes, in call order.
QUOTE_SERVICE_NAMES: tuple[str, ...] = (
    "CoinGecko",
    "Binance",
    "CoinMarketCap",
    "HiveInternalMarket",
)


def _coerce_bool(value: object) -> bool:
    """Parse a config flag. The string "false" must stay off."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return False


def default_quote_service_flags() -> dict[str, bool]:
    """Every known quote service starts enabled."""
    return {name: True for name in QUOTE_SERVICE_NAMES}


def normalize_quote_service_flags(raw: object) -> dict[str, bool]:
    """Return one flag per known service. Missing or unknown values stay enabled."""
    flags = default_quote_service_flags()
    if not isinstance(raw, dict):
        return flags
    for name in QUOTE_SERVICE_NAMES:
        if name in raw:
            flags[name] = _coerce_bool(raw[name])
    return flags


def carry_quote_services(
    existing: "V4VConfigData | None",
    updated: "V4VConfigData",
) -> "V4VConfigData":
    """Keep quote-service switches when a fee or limit update replaces the config object.

    Those forms build a new V4VConfigData and would otherwise fill quote_services
    from the defaults, turning a disabled source back on.
    """
    if existing is not None:
        updated.quote_services = dict(existing.quote_services)
    return updated


class V4VConfigRateLimits(BaseModel):
    """Class for holding the hourly rate limits for using the Lightning exchange"""

    hours: int = Field(0, description="Number of hours for the rate limit.")
    sats: Decimal = Field(Decimal(0), description="Limit in satoshis for the rate limit.")

    @model_validator(mode="before")
    @classmethod
    def handle_legacy_limit_field(cls, data):
        """Handle legacy 'limit' field from Hive data and map it to 'sats'"""
        if isinstance(data, dict) and "limit" in data and "sats" not in data:
            # Map 'limit' to 'sats' for backward compatibility
            data = data.copy()  # Don't modify original
            data["sats"] = data.pop("limit")
        return data

    def __repr__(self) -> str:
        return super().__repr__()

    def md_table(self, hive: float, HBD: float) -> str:
        return (
            f"| {self.hours:>3.0f} hours | {self.sats:>7,.0f} | "
            f"{hive:>7,.1f} Hive | {HBD:>7,.1f} HBD |\n"
        )


class V4VConfigData(BaseModel):
    """Class for fetching and storing some config settings on Hive"""

    hive_return_fee: Decimal = Field(
        Decimal("0.002"), description="Fee for returning Hive transactions."
    )
    conv_fee_percent: Decimal = Field(
        Decimal("0.019"), description="Conversion fee percentage for transactions."
    )
    conv_fee_sats: Decimal = Field(
        Decimal(50), description="Conversion fee in satoshis for transactions."
    )
    minimum_invoice_payment_sats: Decimal = Field(
        Decimal(1), description="Minimum invoice payment in satoshis."
    )
    maximum_invoice_payment_sats: Decimal = Field(
        Decimal(155_000), description="Maximum invoice payment in satoshis."
    )
    # Used by `reply_with_hive` when a lightning payment is being returned.  If the
    # received sats amount is below this threshold we prefer to send a custom_json
    # notification instead of a Hive transfer.  This was historically a hard‑coded
    # value (50/500 sats) so exposing it here makes it adjustable via Hive config.
    force_custom_json_payment_sats: Decimal = Field(
        Decimal(500),
        description="Below this amount (sats) force custom_json reply instead of Hive transfer.",
    )
    max_acceptable_lnd_fee_msats: Decimal = Field(
        Decimal(500_000), description="Maximum acceptable Lightning Network fee in millisatoshis."
    )
    closed_get_lnd: bool = Field(
        False, description="Flag to indicate if the LND gateway is closed."
    )
    closed_get_hive: bool = Field(
        False, description="Flag to indicate if the Hive gateway is closed."
    )
    v4v_frontend_iri: str = Field("", description="IRI for the V4V frontend.")
    v4v_api_iri: str = Field("", description="IRI for the V4V API.")
    v4v_fees_streaming_sats_to_hive_percent: Decimal = Field(
        Decimal("0.019"), description="Fee percentage for streaming sats to Hive."
    )
    lightning_rate_limits: list[V4VConfigRateLimits] = Field(
        default_factory=lambda: [
            V4VConfigRateLimits(hours=4, sats=Decimal(600_000)),
            V4VConfigRateLimits(hours=72, sats=Decimal(1_200_000)),
            V4VConfigRateLimits(hours=168, sats=Decimal(2_000_000)),
        ],
        description="Rate limits for Lightning transactions.",
    )
    dynamic_fees_url: str = Field("", description="URL for dynamic fees.")
    dynamic_fees_permlink: str = Field("", description="Permlink for dynamic fees.")
    quote_services: dict[str, bool] = Field(
        default_factory=default_quote_service_flags,
        description=(
            "Which price quote services AllQuotes.get_all_quotes calls. "
            "Missing keys stay enabled. Turn CoinGecko off when it rate-limits the server."
        ),
    )
    # server_id: str = Field("", description="Server Hive Account.")
    # treasury_id: str = Field("", description="Treasury Hive Account.")

    @field_validator("quote_services", mode="before")
    @classmethod
    def fill_quote_services(cls, value: object) -> dict[str, bool]:
        return normalize_quote_service_flags(value)

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.check_and_sort_rate_limits()

    def check_and_sort_rate_limits(self) -> tuple[bool, int]:
        """
        Checks if lightning_rate_limits is sorted in ascending order by hours.
        If not, sorts it in place.
        Returns a tuple: (was_sorted, max_hours)
        """
        rate_limits = self.lightning_rate_limits
        was_sorted = all(
            rate_limits[i].hours <= rate_limits[i + 1].hours for i in range(len(rate_limits) - 1)
        )
        if not was_sorted:
            rate_limits.sort(key=lambda rl: rl.hours)
        max_hours = max((rl.hours for rl in rate_limits), default=0)
        return was_sorted, max_hours

    @property
    def max_rate_limit_hours(self) -> int:
        """
        Returns the maximum hours from the lightning_rate_limits.
        """
        return max((rl.hours for rl in self.lightning_rate_limits), default=0)


class V4VConfig:
    _instance = None
    data: V4VConfigData = V4VConfigData()
    profile: dict | None = None
    hive: Hive | None = None
    server_accname: str | None = None
    timestamp: datetime | None = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, server_accname: str = "", hive: Hive | None = None, *args, **kwargs):
        if not hasattr(self, "_initialized"):
            self._initialized = True
            super().__init__(*args, **kwargs)
            if not server_accname:
                server_accname = InternalConfig().server_id
            self.server_accname = server_accname
            self.hive = hive or Hive(node=default_hive_nodes())
            self.loaded_quote_services_from_hive = False
            self.fetch()
            logger.info(
                f"{ICON} V4VConfig initialized {self.server_accname}", extra={**self.log_extra}
            )
            return
        if hive:
            self.hive = hive

        if server_accname and self.server_accname != server_accname:
            logger.info(
                f"{ICON} Server account name changed from {self.server_accname} to {server_accname}"
            )
            self.server_accname = server_accname
            self.fetch()

    @property
    def log_extra(self) -> dict:
        return {"hive_config": self.data.model_dump(), "timestamp": self.timestamp}

    def check(self) -> None:
        """
        Checks if the Hive configuration data is valid.

        This method verifies if the configuration data has been fetched and
        if it is not empty.

        If the data is older than 1 hour, it will fetch new data.

        """
        if self.timestamp and self.data and isinstance(self.data, V4VConfigData):
            if (datetime.now(tz=UTC) - self.timestamp).total_seconds() > 3600:
                logger.info(
                    f"{ICON} HiveConfig data is older than 1 hour, fetching new data.",
                    extra={**self.log_extra},
                )
                self.fetch()
        if not self.data:
            logger.warning(
                f"{ICON} HiveConfig data is empty or invalid, fetching new data.",
                extra={**self.log_extra},
            )
            self.fetch()

    def apply_posting_metadata(self, metadata: dict | list | None) -> bool:
        """Store ``v4vapp_hiveconfig`` from an ``account_update2`` payload.

        The operation already carries the new posting metadata. Re-reading Hive
        can still see the previous document, or fail and replace a closed
        gateway with the defaults. A payload without this key leaves the loaded
        config alone.
        """
        if not isinstance(metadata, dict):
            return False
        raw = metadata.get(CONFIG_ROOT_KEY)
        if not isinstance(raw, dict) or not raw:
            logger.info(
                f"{ICON} Account update for {self.server_accname} has no {CONFIG_ROOT_KEY}. "
                "Keeping the loaded Hive config.",
                extra={"notification": False},
            )
            return False
        try:
            updated = V4VConfigData.model_validate(raw)
        except Exception as ex:
            logger.warning(
                f"{ICON} Ignored invalid {CONFIG_ROOT_KEY} on account update: {ex}",
                extra={"notification": True},
            )
            return False
        previous = self.data
        self.data = updated
        self.timestamp = datetime.now(tz=UTC)
        self.profile = metadata.get("profile", self.profile)
        self.loaded_quote_services_from_hive = True
        self._seed_quote_service_flags()
        self._log_config_applied(previous, updated)
        return True

    def _log_config_applied(self, previous: V4VConfigData, updated: V4VConfigData) -> None:
        previous_dump = previous.model_dump()
        updated_dump = updated.model_dump()
        changed = sorted(
            key for key, value in updated_dump.items() if previous_dump.get(key) != value
        )
        if not changed:
            logger.info(
                f"{ICON} Hive config account update matched the loaded config",
                extra={"notification": False, **self.log_extra},
            )
            return
        logger.info(
            f"{ICON} Hive config updated from account metadata ({', '.join(changed)}). "
            f"closed_get_lnd={updated.closed_get_lnd} "
            f"closed_get_hive={updated.closed_get_hive}",
            extra={"notification": True, **self.log_extra},
        )

    def fetch(self) -> bool:
        """
        Synchronizes configuration data from the Hive blockchain.

        This method fetches the configuration settings stored in the Hive blockchain
        for a given server account name. If no server account name is provided, it
        defaults to the first account name specified in the internal configuration.
        The fetched settings are validated and stored in the `self.data` attribute.

        Args:
            server_accname (str): The server account name to fetch the configuration
                from. If not provided, the default account name from the internal
                configuration is used.

        Raises:
            Exception: Logs an error if there is an issue fetching or processing
                the settings from the Hive blockchain.

        Returns:
            bool: True if the settings were successfully fetched and validated, False otherwise.
            A successful fetch also records loaded_quote_services_from_hive and, when Redis
            has no quote-service key yet, copies those switches into Redis.

        Logging:
            - Logs an info message when settings are successfully fetched and validated.
            - Logs an info message if no settings are found for the given account.
            - Logs an error message if an exception occurs during the process.
        """

        self.loaded_quote_services_from_hive = False
        try:
            if not self.server_accname:
                # Uses the default values and doesn't check Hive.
                logger.warning(f"{ICON} No server account name provided, using default values.")
                self.data = V4VConfigData()
                return False

            metadata = self._fetch_metadata_from_hive()
            if metadata:
                self.profile = metadata.get("profile", {})
                if not self.profile:
                    backup_metadata = self._load_profile_from_disk() or {}
                    if backup_metadata.get("profile"):
                        self.profile = backup_metadata["profile"]
                        logger.warning(
                            f"{ICON} {self.server_accname} No profile found in Hive metadata, but found in local file. Using local profile.",
                            extra={
                                "server_accname": self.server_accname,
                                "backup_profile": self.profile,
                            },
                        )
                existing_hive_config_raw = metadata.get(CONFIG_ROOT_KEY)
                if existing_hive_config_raw:
                    self.data = V4VConfigData.model_validate(existing_hive_config_raw)
                    self.timestamp = datetime.now(tz=UTC)
                    self.loaded_quote_services_from_hive = True
                    self._seed_quote_service_flags()
                    logger.debug(
                        f"{ICON} Fetched settings from Hive. {self.server_accname}",
                        extra={**self.log_extra},
                    )
                    return True
            else:
                metadata = {}
                logger.warning(
                    f"{ICON} No settings found in Hive. {self.server_accname}",
                    extra={**self.log_extra},
                )
                self._keep_or_reset_after_failed_fetch()
            return False
        except Exception as ex:
            self._keep_or_reset_after_failed_fetch()
            logger.warning(
                f"{ICON} Error fetching settings from Hive: {ex}",
                extra={"hive_config": self.data.model_dump()},
            )
        return True if self.data else False

    def _keep_or_reset_after_failed_fetch(self) -> None:
        """Keep a config that already loaded. A failed refresh must not open the gateway."""
        if self.timestamp is not None:
            logger.warning(
                f"{ICON} Keeping the last good Hive config for {self.server_accname}.",
                extra={"notification": True, **self.log_extra},
            )
            return
        self.data = V4VConfigData()
        logger.warning(
            f"{ICON} No previous Hive config. Using default values.",
            extra={"hive_config": self.data.model_dump()},
        )

    async def put(self, hive_client: Hive | None = None) -> bool:
        """
        Updates the Hive configuration settings with the provided data.

        This method updates the Hive configuration settings stored in the blockchain
        by comparing the new data with the existing configuration. If the new data
        matches the current settings, no update is performed. Otherwise, the new
        settings are serialized and written to the blockchain.

        Args:
            new_data (HiveConfigData): The new configuration data to be stored in Hive.

        Raises:
            ValueError: If the provided `new_data` is invalid or cannot be serialized.

        Returns:
            bool: True when Hive already matches or the update was broadcast.
            False when the account update failed.

        Logs:
            - Logs a message if the settings in Hive do not need to change.
            - Logs a message with the transaction ID when the settings are successfully updated.
        """
        if not hive_client:
            hive_client, server_id = await get_verified_hive_client()
        else:
            server_id = self.server_accname or InternalConfig().server_id
        acc = Account(server_id, blockchain_instance=hive_client, lazy=True)
        existing_metadata = self._fetch_metadata_from_hive()
        if not existing_metadata or not self.profile or "profile" not in existing_metadata.keys():
            existing_metadata = self._load_profile_from_disk() or {}
        existing_hive_config_raw = existing_metadata.get(CONFIG_ROOT_KEY)
        if existing_hive_config_raw:
            existing_hive_config = V4VConfigData(**existing_hive_config_raw)
            if self.data == existing_hive_config:
                logger.info(
                    f"{ICON} Settings in Hive do not need to change",
                    extra={"settings": {**self.data.model_dump()}},
                )
                return True

        if not self.data or not isinstance(self.data, V4VConfigData):
            logger.warning(f"{ICON} No settings found to update to Hive")
        # If the settings are different, update them in Hive
        # and add the new settings to the metadata
        # Serialize the new settings

        # Fix: Only pop the key if it exists
        if CONFIG_ROOT_KEY in existing_metadata:
            existing_metadata.pop(CONFIG_ROOT_KEY)

        # Custom function to recursively convert Decimals to floats for JSON serialization
        def convert_decimals(obj):
            if isinstance(obj, Decimal):
                return float(obj)
            elif isinstance(obj, dict):
                return {k: convert_decimals(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [convert_decimals(item) for item in obj]
            else:
                return obj

        # Get dict with Decimals, then convert to floats
        data_dict = self.data.model_dump()
        converted_data = convert_decimals(data_dict)

        new_meta = {
            **(existing_metadata or {}),
            CONFIG_ROOT_KEY: converted_data,
        }
        self.timestamp = datetime.now(tz=UTC)
        # Overwrite hive params into the Config.
        try:
            logger.info(f"{ICON} Updating Hive settings", extra={"hive_config": new_meta})
            trx = acc.update_account_jsonmetadata(new_meta)
            logger.info(
                f"{ICON} Settings in Hive changed: {trx.get('trx_id')}",
                extra={**self.log_extra, "trx": trx},
            )
            asyncio.create_task(self._update_public_api_server())
            return True
        except Exception as ex:
            logger.error(
                f"{ICON} Error updating settings in Hive: {ex} {ex.__class__.__name__}",
                extra={"hive_config": new_meta, **self.log_extra},
            )
            return False

    async def update_quote_services(self, flags: dict[str, bool]) -> bool:
        """Store quote-service switches on Hive and push them to Redis immediately.

        Redis is what running processes read on the next quote fetch, so a rate-limited
        source stops being called without waiting for the hourly Hive config refresh.
        Redis is still updated when the Hive write fails. The caller can warn that the
        switch will revert if that cache is cleared before Hive accepts it.

        Raises:
            ValueError: If every service would be turned off.
        """
        normalized = normalize_quote_service_flags(flags)
        if not any(normalized.values()):
            raise ValueError("At least one quote service must stay enabled")
        self.data.quote_services = normalized
        saved = await self.put()
        # Imported lazily so crypto_prices can import this module at load time.
        from v4vapp_backend_v2.helpers.crypto_prices import publish_quote_service_flags

        publish_quote_service_flags(normalized, overwrite=True)
        logger.info(
            f"{ICON} Quote services updated",
            extra={
                "notification": True,
                "quote_services": normalized,
                "hive_saved": saved,
                "server_account": self.server_accname,
            },
        )
        return saved

    def _seed_quote_service_flags(self) -> None:
        """Copy Hive switches into Redis only when the key is absent.

        An operator may have just turned a service off in Redis before this process
        refreshes. Seeding must not turn that service back on.
        """
        try:
            from v4vapp_backend_v2.helpers.crypto_prices import publish_quote_service_flags

            publish_quote_service_flags(self.data.quote_services, overwrite=False)
        except Exception as ex:
            logger.warning(
                f"{ICON} Could not seed quote service flags: {ex}",
                extra={"notification": False},
            )

    def _load_profile_from_disk(self) -> dict | None:
        """
        Load the Hive profile from a local JSON file if it exists.

        Looks for a JSON file in src/v4vapp_backend_v2/hive/posting_json_metadata/
        named {self.server_accname}.json

        Returns:
            dict | None: The posting metadata dictionary if the file exists, otherwise None.
        """
        # Build the path to the JSON file
        json_dir = Path(__file__).parent / "posting_json_metadata"
        json_file = json_dir / f"{self.server_accname}.json"

        # Check if the file exists
        if json_file.exists():
            try:
                with open(json_file, "r") as f:
                    metadata = json.load(f)
                logger.debug(
                    f"{ICON} Loaded profile from local file: {json_file}",
                    extra={"server_accname": self.server_accname},
                )
                return metadata
            except Exception as e:
                logger.error(
                    f"{ICON} Error loading profile from {json_file}: {e}",
                    extra={"server_accname": self.server_accname},
                )
                return None
        else:
            logger.warning(
                f"{ICON} No local profile file found: {json_file}",
                extra={"server_accname": self.server_accname},
            )
            return None

    async def _update_public_api_server(self) -> None:
        """
        Asynchronously triggers a configuration reload on the public API server.
        If the `public_api_host` is defined in the internal configuration, this method sends a GET request
        to the `/v1/reload_config` endpoint of the public API server to prompt it to reload its configuration.
        Any HTTP errors encountered during the request are logged.
        Raises:
            None directly, but logs errors if the HTTP request fails.
        """

        if public_api_host := InternalConfig().config.admin_config.public_api_host:
            try:
                async with httpx.AsyncClient() as client:
                    headers = {"Authorization": f"Bearer {InternalConfig().config.admin_config.internal_api_auth}"}
                    response = await client.get(f"{public_api_host}/v1/reload_config", headers=headers)
                    logger.info(
                        f"{ICON} Config updated on {public_api_host}: {response.status_code}",
                        extra={"response": response.json()},
                    )
                    response.raise_for_status()
            except httpx.HTTPError as e:
                logger.error(f"{ICON} Error updating public API server: {e}")

    def _fetch_metadata_from_hive(self) -> dict | None:
        """
        Retrieves the posting metadata for the current account.

        This method fetches the `posting_json_metadata` field from the account
        on the Hive blockchain and parses it as JSON. If the metadata exists,
        it is returned as a dictionary. If no metadata is found, `None` is returned.

        Returns:
            dict | None: A dictionary containing the posting metadata if available,
            otherwise `None`.

        Raises:
            ValueError: If the `posting_json_metadata` cannot be parsed as valid JSON.
        """
        """Get the posting metadata for the current account"""
        shuffled_endpoints = get_hive_api_endpoints()
        for endpoint in shuffled_endpoints:
            try:
                url = f"{endpoint}hafbe-api/accounts/{self.server_accname}"
                timeout = httpx.Timeout(1.0, connect=1.0)
                response = httpx.get(url, timeout=timeout)
                response.raise_for_status()
                data = response.json()
                if data:
                    account_data = data
                    posting_metadata_str = account_data.get("posting_json_metadata")
                    posting_metadata = (
                        json.loads(posting_metadata_str) if posting_metadata_str else None
                    )
                    if posting_metadata:
                        mark_hive_api_endpoint_healthy(endpoint)
                        logger.info(
                            f"{ICON} Successfully fetched posting metadata from {endpoint}",
                            extra={
                                "notification": False,
                                "posting_metadata": posting_metadata,
                                **self.log_extra,
                            },
                        )
                        return posting_metadata
                else:
                    logger.warning(
                        f"{ICON} No account data found at {endpoint}",
                        extra={**self.log_extra},
                    )
                    continue  # Try the next endpoint
            except httpx.HTTPError as e:
                logger.warning(
                    f"{ICON} HTTP error while fetching metadata from {endpoint}: {e}",
                    extra={"notification": False, **self.log_extra},
                )
                continue  # Try the next endpoint
            except Exception as e:
                logger.error(
                    f"{ICON} Error while fetching metadata from {endpoint}: {e}",
                    extra={**self.log_extra},
                )
                continue  # Try the next endpoint
        retries = 0
        while retries < 5:
            hive_client = Hive(node=default_hive_nodes())
            acc = Account(account=self.server_accname, blockchain_instance=hive_client, lazy=False)
            try:
                # Important to use the [] method not get() to avoid lazy loading problems
                posting_json_metadata = acc["posting_json_metadata"]
            except KeyError:
                posting_json_metadata = None
            if posting_json_metadata:
                try:
                    metadata = json.loads(posting_json_metadata)
                    return metadata
                except ValueError as e:
                    logger.error(
                        f"{ICON} Error parsing posting_json_metadata: {e}",
                        extra={**self.log_extra},
                    )
                    raise ValueError("Error parsing posting_json_metadata. Invalid JSON format.")
            retries += 1
            sleep(2)  # Wait before retrying
        logger.error(
            f"{ICON} Failed to fetch posting metadata after {retries} attempts for account {self.server_accname}",
            extra={**self.log_extra},
        )
        return None


# Last line

"""
Binance Convert (Swap) adapter implementing the ExchangeProtocol.

This adapter uses Binance's Convert API (send_quote_request / accept_quote)
instead of market orders. The Convert API provides:
  - Simpler flow: request a quote, then accept it
  - Potentially lower minimums than spot market orders
  - Fees hidden in the conversion rate (treated as zero explicit fees)

NOTE: The Convert API is mainnet-only. When this adapter is constructed with
testnet=True it keeps the Convert call path (same name, minimum floors, and
order result) but places the order on the testnet spot book, which still
lists HIVE/BTC. The current testnet book does not list HIVEBTC, so a HIVE/BTC
order is two spot legs, HIVEUSDT and BTCUSDT, and the result is still one
HIVE/BTC fill. It does not call Convert and does not use mainnet keys.
"""

import time
from datetime import UTC, datetime
from decimal import ROUND_DOWN, ROUND_UP, Decimal
from typing import ClassVar

import backoff
from binance.error import ClientError  # type: ignore
from binance.spot import Spot as Client  # type: ignore
from pydantic import BaseModel, ConfigDict
from requests.exceptions import RequestException

from v4vapp_backend_v2.config.setup import logger
from v4vapp_backend_v2.conversion.exchange_protocol import (
    BaseExchangeAdapter,
    ExchangeBelowMinimumError,
    ExchangeConnectionError,
    ExchangeError,
    ExchangeMinimums,
    ExchangeOrderResult,
)
from v4vapp_backend_v2.helpers.binance_extras import (
    BinanceErrorBadConnection,
    BinanceErrorBelowMinimum,
    get_balances,
    get_client,
    get_mid_price,
    get_symbol_info,
    sanitize_client_order_id,
)
from v4vapp_backend_v2.helpers.binance_extras import (
    get_current_price as book_ticker,
)
from v4vapp_backend_v2.helpers.binance_extras import (
    market_buy as spot_market_buy,
)
from v4vapp_backend_v2.helpers.binance_extras import (
    market_sell as spot_market_sell,
)
from v4vapp_backend_v2.helpers.crypto_prices import QuoteResponse


class ExchangeQuoteExpiredError(ExchangeError):
    """Raised when a Convert quote has expired before acceptance."""


class ConvertQuoteResult(BaseModel):
    """
    Model for a Binance Convert quote response.

    Example response from send_quote_request:
    {
        "quoteId": "12415572564",
        "ratio": "38163.7",
        "inverseRatio": "0.0000262",
        "validTimestamp": 1623319461670,
        "toAmount": "3816.37",
        "fromAmount": "0.1"
    }
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    quote_id: str
    ratio: Decimal  # conversion ratio (toAsset/fromAsset rate)
    inverse_ratio: Decimal
    valid_timestamp: int  # ms timestamp when quote expires
    from_amount: Decimal
    to_amount: Decimal
    raw_response: dict

    @classmethod
    def from_binance_response(cls, response: dict) -> "ConvertQuoteResult":
        return cls(
            quote_id=str(response.get("quoteId", "")),
            ratio=Decimal(str(response.get("ratio", "0"))),
            inverse_ratio=Decimal(str(response.get("inverseRatio", "0"))),
            valid_timestamp=int(response.get("validTimestamp", 0)),
            from_amount=Decimal(str(response.get("fromAmount", "0"))),
            to_amount=Decimal(str(response.get("toAmount", "0"))),
            raw_response=response,
        )

    @property
    def is_expired(self) -> bool:
        """Check if the quote has expired (using current time in ms)."""
        return int(time.time() * 1000) > self.valid_timestamp

    @property
    def expires_in_seconds(self) -> float:
        """Seconds until the quote expires (negative if already expired)."""
        return (self.valid_timestamp - int(time.time() * 1000)) / 1000.0


class ConvertAcceptResult(BaseModel):
    """
    Model for a Binance Convert accept_quote response.

    Example response from accept_quote:
    {
        "orderId": "933256278426274426",
        "createTime": 1623381330472,
        "orderStatus": "PROCESS"  // PROCESS/ACCEPT_SUCCESS/SUCCESS/FAIL
    }
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    order_id: str
    create_time: int
    order_status: str
    raw_response: dict

    @classmethod
    def from_binance_response(cls, response: dict) -> "ConvertAcceptResult":
        return cls(
            order_id=str(response.get("orderId", "")),
            create_time=int(response.get("createTime", 0)),
            order_status=response.get("orderStatus", ""),
            raw_response=response,
        )


class ConvertOrderStatus(BaseModel):
    """
    Model for a Binance Convert order_status response.

    Example response from order_status:
    {
        "orderId": 933256278426274426,
        "orderStatus": "SUCCESS",
        "fromAsset": "BTC",
        "fromAmount": "0.00054414",
        "toAsset": "USDT",
        "toAmount": "20",
        "ratio": "36755",
        "inverseRatio": "0.00002721",
        "createTime": 1623381330472
    }
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    order_id: str
    order_status: str  # PROCESS / ACCEPT_SUCCESS / SUCCESS / FAIL
    from_asset: str
    from_amount: Decimal
    to_asset: str
    to_amount: Decimal
    ratio: Decimal
    inverse_ratio: Decimal
    create_time: int
    raw_response: dict

    @classmethod
    def from_binance_response(cls, response: dict) -> "ConvertOrderStatus":
        return cls(
            order_id=str(response.get("orderId", "")),
            order_status=response.get("orderStatus", ""),
            from_asset=response.get("fromAsset", ""),
            from_amount=Decimal(str(response.get("fromAmount", "0"))),
            to_asset=response.get("toAsset", ""),
            to_amount=Decimal(str(response.get("toAmount", "0"))),
            ratio=Decimal(str(response.get("ratio", "0"))),
            inverse_ratio=Decimal(str(response.get("inverseRatio", "0"))),
            create_time=int(response.get("createTime", 0)),
            raw_response=response,
        )


class BinanceSwapAdapter(BaseExchangeAdapter):
    """
    Binance Convert (swap) adapter.

    Uses the Binance Convert API (send_quote_request / accept_quote) for
    simpler, potentially lower-minimum swaps. Fees are embedded in the
    conversion rate and treated as zero explicit fees.

    NOTE: Convert itself is mainnet-only. ``testnet=True`` still uses this
    adapter, and ``market_sell`` / ``market_buy`` place the order on the
    testnet spot book instead of calling Convert.
    """

    # How long to wait for order to reach SUCCESS status (seconds)
    ORDER_STATUS_TIMEOUT: ClassVar[int] = 30
    ORDER_STATUS_POLL_INTERVAL: ClassVar[float] = 0.5

    # Valid time options for quotes
    VALID_TIME_OPTIONS: ClassVar[list[str]] = ["10s", "30s", "1m", "2m"]

    def __init__(self, testnet: bool = False):
        super().__init__(testnet=testnet)
        if testnet:
            logger.info(
                "Binance testnet is using the Convert adapter. Orders go to the "
                "testnet spot book, not the Convert API.",
                extra={"notification": False, "binance_testnet_spot": True},
            )

    def _refuse_convert_on_testnet(self) -> None:
        """Convert endpoints are mainnet-only. Testnet must not reach them."""
        if self.testnet:
            raise ExchangeConnectionError(
                "Binance Convert is mainnet-only. Testnet orders go through the spot book."
            )

    def _spot_backend(self):
        """Spot adapter used only to execute a testnet order."""
        from v4vapp_backend_v2.conversion.binance_adapter import BinanceAdapter

        return BinanceAdapter(testnet=True)

    def _execute_on_testnet_spot(
        self,
        side: str,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None,
    ) -> ExchangeOrderResult:
        """Place the Convert-shaped order on the testnet spot book.

        The returned ``exchange`` stays ``binance_convert`` so pending rows,
        the net check, and the ledger sub match production.
        """
        logger.info(
            f"Binance testnet spot {side} {quantity} {base_asset}/{quote_asset}",
            extra={"notification": False, "binance_testnet_spot": True, "side": side},
        )
        if self._needs_usdt_cross(base_asset, quote_asset):
            return self._execute_usdt_cross(
                side, base_asset, quote_asset, quantity, client_order_id
            )
        spot = self._spot_backend()
        if side == "SELL":
            result = spot.market_sell(base_asset, quote_asset, quantity, client_order_id)
        else:
            result = spot.market_buy(base_asset, quote_asset, quantity, client_order_id)
        return result.model_copy(update={"exchange": self.exchange_name})

    def _spot_symbol_listed(self, symbol: str) -> bool:
        """True when the testnet book lists this symbol. Cached for the process."""
        listed = getattr(self, "_listed_symbols", None)
        if listed is None:
            listed = {}
            self._listed_symbols = listed
        if symbol in listed:
            return listed[symbol]
        try:
            get_symbol_info(symbol, testnet=True)
        except BinanceErrorBadConnection as exc:
            if "invalid symbol" in str(exc).lower():
                listed[symbol] = False
                return False
            raise ExchangeConnectionError(
                f"Failed to read Binance symbol {symbol}: {exc}"
            ) from exc
        listed[symbol] = True
        return True

    def _needs_usdt_cross(self, base_asset: str, quote_asset: str) -> bool:
        """Testnet has no direct BTC book for this base, but it does have USDT."""
        if not self.testnet or quote_asset.upper() != "BTC":
            return False
        if base_asset.upper() in {"BTC", "USDT"}:
            return False
        return not self._spot_symbol_listed(self.build_symbol(base_asset, quote_asset))

    def _two_sided_mid(self, symbol: str) -> Decimal | None:
        """Mid-price when the book has both a bid and an ask. A halted book is None."""
        try:
            info = book_ticker(symbol, testnet=self.testnet)
        except BinanceErrorBadConnection:
            return None
        bid = Decimal(str(info.get("bid_price") or "0"))
        ask = Decimal(str(info.get("ask_price") or "0"))
        if bid > 0 and ask > 0:
            return (bid + ask) / Decimal(2)
        return None

    def _usdt_cross_price(self, base_asset: str) -> Decimal:
        base = base_asset.upper()
        try:
            base_px = get_mid_price(f"{base}USDT", testnet=self.testnet)
            btc_px = get_mid_price("BTCUSDT", testnet=self.testnet)
        except BinanceErrorBadConnection as exc:
            raise ExchangeConnectionError(f"Failed to price {base}/BTC via USDT: {exc}") from exc
        if btc_px <= 0:
            raise ExchangeConnectionError("BTCUSDT price is zero")
        return base_px / btc_px

    def _quote_asset_step(self, symbol: str) -> Decimal:
        info = get_symbol_info(symbol, testnet=True)
        precision = int(info.get("quoteAssetPrecision", info.get("quotePrecision", 8)))
        return Decimal(10) ** -precision

    @staticmethod
    def _quantize(amount: Decimal, step: Decimal, rounding: str) -> Decimal:
        if step <= 0:
            return amount
        units = (amount / step).to_integral_value(rounding=rounding)
        return units * step

    def _leg_client_order_id(self, client_order_id: str | None, suffix: str) -> str | None:
        if not client_order_id:
            return None
        trimmed = sanitize_client_order_id(client_order_id, max_length=35) or "x"
        return f"{trimmed}{suffix}"

    def _cross_result(
        self,
        side: str,
        base_asset: str,
        quote_asset: str,
        requested_qty: Decimal,
        base_qty: Decimal,
        btc_qty: Decimal,
        client_order_id: str | None,
        base_order,
        btc_order,
    ) -> ExchangeOrderResult:
        avg_price = btc_qty / base_qty if base_qty > 0 else Decimal(0)
        raw = {
            "cross": "USDT",
            "base_order": base_order.raw_response,
            "btc_order": btc_order.raw_response,
        }
        trade_quote = self._spot_backend()._build_trade_quote(
            base_asset=base_asset,
            quote_asset=quote_asset,
            avg_price=avg_price,
            raw_response=raw,
        )
        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol=self.build_symbol(base_asset, quote_asset),
            order_id=f"{base_order.order_id}:{btc_order.order_id}",
            client_order_id=client_order_id or "",
            side=side,
            status="FILLED",
            requested_qty=requested_qty,
            executed_qty=base_qty,
            quote_qty=btc_qty,
            avg_price=avg_price,
            fee_msats=Decimal(0),
            fee_original=Decimal(0),
            fee_asset="",
            raw_response=raw,
            base_asset=base_asset,
            quote_asset=quote_asset,
            trade_quote=trade_quote,
        )

    def _spot_leg(self, call, filled):
        """Run one spot call. A failure after ``filled`` names that order."""
        try:
            return call()
        except BinanceErrorBelowMinimum as exc:
            if filled is None:
                raise ExchangeBelowMinimumError(str(exc)) from exc
            raise ExchangeConnectionError(
                f"Testnet USDT cross filled order {filled.order_id} then failed: {exc}. "
                "That balance is already moved. Pending was not reduced."
            ) from exc
        except BinanceErrorBadConnection as exc:
            if filled is None:
                raise ExchangeConnectionError(
                    f"Testnet USDT cross failed: {exc}. Pending was not reduced."
                ) from exc
            raise ExchangeConnectionError(
                f"Testnet USDT cross filled order {filled.order_id} then failed: {exc}. "
                "That balance is already moved. Pending was not reduced."
            ) from exc

    def _execute_usdt_cross(
        self,
        side: str,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None,
    ) -> ExchangeOrderResult:
        """Sell or buy base for BTC using the base/USDT and BTC/USDT books.

        One failed second leg leaves the first fill in place. The error says
        so, and the caller keeps the pending quantity.
        """
        base = base_asset.upper()
        base_symbol = f"{base}USDT"
        rounded = self._spot_backend().round_quantity(base_asset, quantity)
        if rounded <= 0:
            raise ExchangeBelowMinimumError(
                f"Quantity {quantity} rounds to {rounded} for {base_asset}"
            )
        try:
            step = self._quote_asset_step("BTCUSDT")
        except BinanceErrorBadConnection:
            step = Decimal("0.00000001")
        base_id = self._leg_client_order_id(client_order_id, "h")
        btc_id = self._leg_client_order_id(client_order_id, "b")
        logger.info(
            f"Binance testnet {side} {rounded} {base}/BTC via {base_symbol} and BTCUSDT",
            extra={"notification": False, "binance_testnet_spot": True, "side": side},
        )
        if side == "SELL":
            base_order = self._spot_leg(
                lambda: spot_market_sell(
                    base_symbol, rounded, testnet=True, client_order_id=base_id
                ),
                filled=None,
            )
            usdt = self._quantize(base_order.cummulative_quote_qty, step, ROUND_DOWN)
            if base_order.executed_qty <= 0 or usdt <= 0:
                raise ExchangeConnectionError(
                    f"Testnet cross sold {base} but received no USDT "
                    f"(order {base_order.order_id}). Pending was not reduced."
                )
            btc_order = self._spot_leg(
                lambda: spot_market_buy(
                    "BTCUSDT",
                    Decimal(0),
                    testnet=True,
                    client_order_id=btc_id,
                    quote_quantity=usdt,
                ),
                filled=base_order,
            )
        else:
            prices = book_ticker(base_symbol, testnet=True)
            ask = Decimal(str(prices.get("ask_price") or prices.get("current_price") or "0"))
            if ask <= 0:
                raise ExchangeConnectionError(f"{base_symbol} ask price is zero")
            usdt = self._quantize(rounded * ask * Decimal("1.01"), step, ROUND_UP)
            btc_order = self._spot_leg(
                lambda: spot_market_sell(
                    "BTCUSDT",
                    Decimal(0),
                    testnet=True,
                    client_order_id=btc_id,
                    quote_quantity=usdt,
                ),
                filled=None,
            )
            base_order = self._spot_leg(
                lambda: spot_market_buy(
                    base_symbol, rounded, testnet=True, client_order_id=base_id
                ),
                filled=btc_order,
            )
        btc_qty = btc_order.executed_qty
        base_qty = base_order.executed_qty
        if base_qty <= 0 or btc_qty <= 0:
            raise ExchangeConnectionError(
                f"Testnet USDT cross returned no fill for {base}/BTC. Pending was not reduced."
            )
        return self._cross_result(
            side,
            base_asset,
            quote_asset,
            quantity,
            base_qty,
            btc_qty,
            client_order_id,
            base_order,
            btc_order,
        )

    @property
    def exchange_name(self) -> str:
        return "binance_convert"

    # Maximum decimal places accepted by the Binance Convert API
    MAX_CONVERT_DECIMALS: ClassVar[int] = 8

    # Floor values for base assets that we prefer to enforce even if the
    # Convert API reports a smaller minimum.  This protects rebalance logic
    # from doing tiny trades when the published minimum is effectively zero.
    # Set to Decimal("0") or remove key to disable for an asset.
    MIN_BASE_ASSET_OVERRIDE: ClassVar[dict[str, Decimal]] = {
        "HIVE": Decimal(50),
        "DASH": Decimal("0.5"),
    }

    def _base_qty_floor(self, asset: str) -> Decimal:
        """Base quantity required before a trade, from the active Binance network.

        ``min_base_qty`` on that network replaces the built-in floor for each
        asset it names. A missing config keeps HIVE at 50 and DASH at 0.5.
        """
        floors = {
            key.upper(): Decimal(value) for key, value in self.MIN_BASE_ASSET_OVERRIDE.items()
        }
        try:
            from v4vapp_backend_v2.config.setup import InternalConfig

            configured = InternalConfig().binance_config.active_network.min_base_qty
        except Exception:
            configured = {}
        for key, value in configured.items():
            floors[str(key).upper()] = Decimal(value)
        return floors.get(asset.upper(), Decimal(0))

    def _get_client(self) -> Client:
        """
        Get a Binance Spot client for Convert API calls.

        Mainnet only. Testnet orders never build a Convert client.
        """
        self._refuse_convert_on_testnet()
        return get_client(testnet=False)

    @classmethod
    def _format_amount(cls, amount: Decimal) -> str:
        """
        Format a Decimal amount for the Convert API.

        Binance Convert API rejects amounts with more than 8 decimal places.
        This method truncates (rounds down) to 8 decimals and strips trailing
        zeros to produce a clean string.

        Args:
            amount: The Decimal amount to format

        Returns:
            String representation with at most 8 decimal places
        """
        quantizer = Decimal(10) ** -cls.MAX_CONVERT_DECIMALS
        truncated = amount.quantize(quantizer, rounding=ROUND_DOWN)
        # Use fixed-point notation and strip trailing zeros
        fixed = f"{truncated:f}"
        if "." in fixed:
            fixed = fixed.rstrip("0").rstrip(".")
        return fixed

    def get_min_order_requirements(self, base_asset: str, quote_asset: str) -> ExchangeMinimums:
        """
        Get minimum order requirements from the Convert API.

        Uses list_all_convert_pairs to get min/max amounts for a pair.

        Args:
            base_asset: The base asset (e.g., 'HIVE')
            quote_asset: The quote asset (e.g., 'BTC')

        Returns:
            ExchangeMinimums with min_qty and min_notional from the Convert API
        """
        if self.testnet:
            if self._needs_usdt_cross(base_asset, quote_asset):
                return self._usdt_cross_minimums(base_asset)
            return self._testnet_minimums(base_asset, quote_asset)
        try:
            client = self._get_client()
            pairs = client.list_all_convert_pairs(fromAsset=base_asset, toAsset=quote_asset)

            # Find the matching pair
            for pair in pairs:
                if pair.get("fromAsset") == base_asset and pair.get("toAsset") == quote_asset:
                    min_qty = Decimal(str(pair.get("fromAssetMinAmount", "0")))
                    # apply any configured override for the base asset
                    override = self._base_qty_floor(base_asset)
                    if override and min_qty < override:
                        min_qty = override
                    return ExchangeMinimums(
                        min_qty=min_qty,
                        min_notional=Decimal(str(pair.get("toAssetMinAmount", "0"))),
                        step_size=Decimal(0),  # Convert API doesn't have step_size
                    )

            # Also check the reverse direction (toAsset -> fromAsset)
            pairs_reverse = client.list_all_convert_pairs(
                fromAsset=quote_asset, toAsset=base_asset
            )
            for pair in pairs_reverse:
                if pair.get("fromAsset") == quote_asset and pair.get("toAsset") == base_asset:
                    min_qty = Decimal(str(pair.get("toAssetMinAmount", "0")))
                    # override is based on the base asset (still base_asset variable)
                    override = self._base_qty_floor(base_asset)
                    if override and min_qty < override:
                        min_qty = override
                    return ExchangeMinimums(
                        min_qty=min_qty,
                        min_notional=Decimal(str(pair.get("fromAssetMinAmount", "0"))),
                        step_size=Decimal(0),
                    )

            # Pair not found - return zeros (let the API reject if invalid)
            logger.warning(
                f"Convert pair {base_asset}/{quote_asset} not found in convert pairs list"
            )
            return ExchangeMinimums(
                min_qty=Decimal(0),
                min_notional=Decimal(0),
                step_size=Decimal(0),
            )

        except ClientError as e:
            raise ExchangeConnectionError(f"Failed to get Convert pair info: {e.error_message}")
        except RequestException as e:
            raise ExchangeConnectionError(f"Failed to get Convert pair info: {e}")

    def _testnet_minimums(self, base_asset: str, quote_asset: str) -> ExchangeMinimums:
        """Spot-book minima, with the same base-asset floor production uses."""
        minimums = self._spot_backend().get_min_order_requirements(base_asset, quote_asset)
        override = self._base_qty_floor(base_asset)
        min_qty = minimums.min_qty
        if override and min_qty < override:
            min_qty = override
        return ExchangeMinimums(
            min_qty=min_qty,
            min_notional=minimums.min_notional,
            step_size=minimums.step_size,
        )

    def _usdt_cross_minimums(self, base_asset: str) -> ExchangeMinimums:
        """USDT-book minima, expressed as base quantity and BTC notional."""
        minimums = self._spot_backend().get_min_order_requirements(base_asset, "USDT")
        base = base_asset.upper()
        try:
            base_px = get_mid_price(f"{base}USDT", testnet=True)
            btc_px = get_mid_price("BTCUSDT", testnet=True)
        except BinanceErrorBadConnection as exc:
            raise ExchangeConnectionError(
                f"Failed to read USDT minimums for {base}: {exc}"
            ) from exc
        min_qty = minimums.min_qty
        if base_px > 0 and minimums.min_notional > 0:
            needed = minimums.min_notional / base_px
            step = minimums.step_size if minimums.step_size > 0 else Decimal(1)
            units = (needed / step).to_integral_value(rounding=ROUND_UP)
            min_qty = max(min_qty, units * step)
        override = self._base_qty_floor(base)
        if override and min_qty < override:
            min_qty = override
        min_notional = minimums.min_notional / btc_px if btc_px > 0 else Decimal(0)
        return ExchangeMinimums(
            min_qty=min_qty,
            min_notional=min_notional,
            step_size=minimums.step_size,
        )

    def get_balance(self, asset: str) -> Decimal:
        """
        Get available balance from Binance.

        Args:
            asset: The asset symbol (e.g., 'HIVE', 'BTC')

        Returns:
            Available balance as Decimal
        """
        try:
            balances = get_balances([asset], testnet=self.testnet)
            return Decimal(str(balances.get(asset, 0)))
        except BinanceErrorBadConnection as e:
            raise ExchangeConnectionError(f"Failed to get Binance balance: {e}")

    def get_balances(self, assets: list[str]) -> dict[str, Decimal]:
        """
        Get available balances for multiple assets from Binance in a single API call.

        Args:
            assets: List of asset symbols (e.g., ['BTC', 'HIVE', 'USDT'])

        Returns:
            Dict mapping asset symbols to balances as Decimal.
            Includes a 'SATS' key if 'BTC' is requested.
        """
        try:
            raw = get_balances(assets, testnet=self.testnet)
            result = {k: Decimal(str(v)) for k, v in raw.items()}
            return result
        except BinanceErrorBadConnection as e:
            raise ExchangeConnectionError(f"Failed to get Binance balances: {e}")

    def get_current_price(self, base_asset: str, quote_asset: str) -> Decimal:
        """BTC per base from a live book, or from the USDT cross when that book is empty.

        HIVEBTC is halted. Its book has no bid or ask, and the last print is
        about twice the HIVEUSDT/BTCUSDT cross. That last print is not used.
        """
        if self.testnet and self._needs_usdt_cross(base_asset, quote_asset):
            return self._usdt_cross_price(base_asset)
        symbol = self.build_symbol(base_asset, quote_asset)
        if (
            not self.testnet
            and quote_asset.upper() == "BTC"
            and base_asset.upper() not in {"BTC", "USDT"}
        ):
            direct = self._two_sided_mid(symbol)
            if direct is not None:
                return direct
            return self._usdt_cross_price(base_asset)
        try:
            return get_mid_price(symbol, testnet=self.testnet)
        except BinanceErrorBadConnection as e:
            raise ExchangeConnectionError(f"Failed to get Binance price: {e}") from e

    def send_quote_request(
        self,
        from_asset: str,
        to_asset: str,
        from_amount: Decimal | None = None,
        to_amount: Decimal | None = None,
        valid_time: str = "10s",
        wallet_type: str = "SPOT",
    ) -> ConvertQuoteResult:
        """
        Request a conversion quote from Binance.

        Refused on testnet. Testnet orders use ``market_sell`` / ``market_buy``.

        You must specify either from_amount or to_amount (not both).

        Args:
            from_asset: Asset to convert from (e.g., 'HIVE')
            to_asset: Asset to convert to (e.g., 'BTC')
            from_amount: Amount of from_asset to spend (mutually exclusive with to_amount)
            to_amount: Amount of to_asset to receive (mutually exclusive with from_amount)
            valid_time: Quote validity period ('10s', '30s', '1m', '2m')
            wallet_type: Wallet to use ('SPOT', 'FUNDING', 'SPOT_FUNDING', etc.)

        Returns:
            ConvertQuoteResult with quote details

        Raises:
            ExchangeConnectionError: If the API call fails
            ExchangeBelowMinimumError: If the amount is too low
            ValueError: If neither from_amount nor to_amount is specified
        """
        self._refuse_convert_on_testnet()
        if from_amount is None and to_amount is None:
            raise ValueError("Either from_amount or to_amount must be specified")

        try:
            client = self._get_client()

            kwargs: dict = {
                "validTime": valid_time,
                "walletType": wallet_type,
            }
            if from_amount is not None:
                kwargs["fromAmount"] = self._format_amount(from_amount)
            if to_amount is not None:
                kwargs["toAmount"] = self._format_amount(to_amount)

            response = client.send_quote_request(
                fromAsset=from_asset,
                toAsset=to_asset,
                **kwargs,
            )

            quote = ConvertQuoteResult.from_binance_response(response)

            logger.info(
                f"Convert quote received: {from_asset} -> {to_asset}, "
                f"from={quote.from_amount}, to={quote.to_amount}, "
                f"ratio={quote.ratio}, expires_in={quote.expires_in_seconds:.1f}s"
            )

            return quote

        except ClientError as e:
            error_msg = e.error_message if hasattr(e, "error_message") else str(e)
            if "MIN" in str(error_msg).upper() or "MINIMUM" in str(error_msg).upper():
                raise ExchangeBelowMinimumError(f"Convert amount below minimum: {error_msg}")
            raise ExchangeConnectionError(f"Failed to get Convert quote: {error_msg}")
        except RequestException as e:
            raise ExchangeConnectionError(f"Failed to get Convert quote: {e}")

    def accept_quote(self, quote_id: str) -> ConvertAcceptResult:
        """
        Accept a previously received conversion quote.

        The quote must not be expired.

        Args:
            quote_id: The quote ID from send_quote_request

        Returns:
            ConvertAcceptResult with order details

        Raises:
            ExchangeConnectionError: If the API call fails
            ExchangeQuoteExpiredError: If the quote has expired
        """
        if not quote_id:
            raise ExchangeConnectionError("quote_id is required to accept Binance Convert quote")

        try:
            client = self._get_client()
            response = client.accept_quote(quoteId=quote_id)
            result = ConvertAcceptResult.from_binance_response(response)

            logger.info(
                f"Convert quote accepted: orderId={result.order_id}, status={result.order_status}"
            )

            return result

        except ClientError as e:
            error_msg = e.error_message if hasattr(e, "error_message") else str(e)
            if "EXPIRED" in str(error_msg).upper():
                raise ExchangeQuoteExpiredError(f"Convert quote expired: {error_msg}")
            raise ExchangeConnectionError(f"Failed to accept Convert quote: {error_msg}")
        except RequestException as e:
            raise ExchangeConnectionError(f"Failed to accept Convert quote: {e}")

    def get_order_status(self, order_id: str) -> ConvertOrderStatus:
        """
        Query the status of a Convert order.

        Args:
            order_id: The order ID returned from accept_quote

        Returns:
            ConvertOrderStatus with full order details
        """
        try:
            client = self._get_client()
            response = client.order_status(orderId=order_id)
            return ConvertOrderStatus.from_binance_response(response)
        except ClientError as e:
            raise ExchangeConnectionError(f"Failed to get Convert order status: {e.error_message}")
        except RequestException as e:
            raise ExchangeConnectionError(f"Failed to get Convert order status: {e}")

    @backoff.on_exception(
        backoff.constant,
        ExchangeConnectionError,
        max_tries=3,
        interval=1,
        logger=logger,
    )
    def _wait_for_order_completion(self, order_id: str) -> ConvertOrderStatus:
        """
        Poll order status until it reaches a terminal state (SUCCESS or FAIL).

        Args:
            order_id: The order ID to poll

        Returns:
            ConvertOrderStatus with final status

        Raises:
            ExchangeError: If the order fails or times out
        """
        deadline = time.time() + self.ORDER_STATUS_TIMEOUT

        while time.time() < deadline:
            status = self.get_order_status(order_id)

            if status.order_status == "SUCCESS":
                logger.info(
                    f"Convert order {order_id} completed: "
                    f"{status.from_amount} {status.from_asset} -> "
                    f"{status.to_amount} {status.to_asset}"
                )
                return status

            if status.order_status == "FAIL":
                raise ExchangeError(f"Convert order {order_id} failed: {status.raw_response}")

            # Still processing - wait and retry
            time.sleep(self.ORDER_STATUS_POLL_INTERVAL)

        raise ExchangeError(
            f"Convert order {order_id} timed out after {self.ORDER_STATUS_TIMEOUT}s"
        )

    def _build_trade_quote(
        self,
        from_asset: str,
        to_asset: str,
        ratio: Decimal,
    ) -> QuoteResponse:
        """
        Build a QuoteResponse reflecting the actual swap rate,
        preserving market prices for other conversions.

        For HIVE/HBD/DASH <-> BTC swaps:
            - Uses actual swap ratio for that asset's USD rate
            - Preserves other market rates (BTC/USD, HBD/USD, DASH/USD, etc.)

        Args:
            from_asset: The source asset
            to_asset: The destination asset
            ratio: The conversion ratio (to_amount / from_amount)

        Returns:
            QuoteResponse with rates reflecting the actual swap
        """
        import asyncio

        from v4vapp_backend_v2.helpers.crypto_prices import AllQuotes

        # Fetch current market quote for accurate HBD/USD/BTC rates
        all_quotes = AllQuotes()
        try:
            try:
                asyncio.get_running_loop()
                import concurrent.futures

                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(asyncio.run, all_quotes.get_all_quotes())
                    future.result(timeout=5)
            except RuntimeError:
                asyncio.run(all_quotes.get_all_quotes())
        except Exception as e:
            logger.warning(f"Failed to fetch market quote for trade_quote: {e}")
            all_quotes.quote = QuoteResponse()

        market_quote = all_quotes.quote
        btc_usd = market_quote.btc_usd if market_quote.btc_usd > 0 else Decimal(1)
        now = datetime.now(tz=UTC)
        source = f"{self.exchange_name}_trade"
        from_u, to_u = from_asset.upper(), to_asset.upper()

        def _qr(
            *,
            hive_usd: Decimal | None = None,
            hbd_usd: Decimal | None = None,
            dash_usd: Decimal | None = None,
        ) -> QuoteResponse:
            return QuoteResponse(
                hive_usd=market_quote.hive_usd if hive_usd is None else hive_usd,
                hbd_usd=market_quote.hbd_usd if hbd_usd is None else hbd_usd,
                btc_usd=btc_usd,
                hive_hbd=market_quote.hive_hbd,
                dash_usd=market_quote.dash_usd if dash_usd is None else dash_usd,
                source=source,
                fetch_date=now,
            )

        if from_u == "HIVE" and to_u == "BTC":
            return _qr(hive_usd=ratio * btc_usd)
        if from_u == "BTC" and to_u == "HIVE":
            avg_price_btc = Decimal(1) / ratio if ratio > 0 else Decimal(0)
            return _qr(hive_usd=avg_price_btc * btc_usd)
        if from_u == "HBD" and to_u == "BTC":
            return _qr(hbd_usd=ratio * btc_usd)
        if from_u == "BTC" and to_u == "HBD":
            avg_price_btc = Decimal(1) / ratio if ratio > 0 else Decimal(0)
            return _qr(hbd_usd=avg_price_btc * btc_usd)
        if from_u == "DASH" and to_u == "BTC":
            return _qr(dash_usd=ratio * btc_usd)
        if from_u == "BTC" and to_u == "DASH":
            avg_price_btc = Decimal(1) / ratio if ratio > 0 else Decimal(0)
            return _qr(dash_usd=avg_price_btc * btc_usd)
        return _qr()

    def _execute_swap(
        self,
        from_asset: str,
        to_asset: str,
        from_amount: Decimal,
        side: str,
        base_asset: str,
        quote_asset: str,
        valid_time: str = "10s",
        client_order_id: str | None = None,
    ) -> ExchangeOrderResult:
        """
        Execute a Convert swap: request a quote, accept it, wait for completion.

        Args:
            from_asset: Asset to convert from
            to_asset: Asset to convert to
            from_amount: Amount of from_asset to spend
            side: 'BUY' or 'SELL' (for the ExchangeOrderResult)
            base_asset: The base asset of the logical pair (e.g., 'HIVE')
            quote_asset: The quote asset of the logical pair (e.g., 'BTC')
            valid_time: Quote validity period
            client_order_id: Optional tracking ID (not sent to Binance, but
                preserved in the result for accounting/audit)

        Returns:
            ExchangeOrderResult with execution details
        """
        # Step 1: Request a quote
        quote = self.send_quote_request(
            from_asset=from_asset,
            to_asset=to_asset,
            from_amount=from_amount,
            valid_time=valid_time,
        )

        # Validate we got a usable Binance quote ID
        if not quote.quote_id:
            raise ExchangeConnectionError("Binance Convert quote response is missing quoteId.")

        # Step 2: Accept the quote
        accept_result = self.accept_quote(quote.quote_id)

        # Step 3: Wait for order completion (poll status)
        order_status = self._wait_for_order_completion(accept_result.order_id)

        # Step 4: Build the result
        # Determine executed quantities in terms of the base/quote pair
        if side == "SELL":
            # Selling base_asset for quote_asset
            # from_asset=base_asset, to_asset=quote_asset
            executed_qty = order_status.from_amount
            quote_qty = order_status.to_amount
            # avg_price = quote_asset per base_asset
            avg_price = quote_qty / executed_qty if executed_qty > 0 else Decimal(0)
        else:
            # Buying base_asset with quote_asset
            # from_asset=quote_asset, to_asset=base_asset
            executed_qty = order_status.to_amount
            quote_qty = order_status.from_amount
            # avg_price = quote_asset per base_asset
            avg_price = quote_qty / executed_qty if executed_qty > 0 else Decimal(0)

        # Build trade quote from the actual conversion ratio
        # For sell: from→to means base→quote, ratio = to_amount/from_amount = avg_price
        # For buy:  from→to means quote→base, ratio = to_amount/from_amount = 1/avg_price
        trade_quote = self._build_trade_quote(
            from_asset=from_asset,
            to_asset=to_asset,
            ratio=order_status.ratio,
        )

        symbol = self.build_symbol(base_asset, quote_asset)

        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol=symbol,
            order_id=order_status.order_id,
            client_order_id=client_order_id or "",
            side=side,
            status=order_status.order_status,
            requested_qty=from_amount if side == "SELL" else executed_qty,
            executed_qty=executed_qty,
            quote_qty=quote_qty,
            avg_price=avg_price,
            fee_msats=Decimal(0),  # Fees hidden in rate
            fee_original=Decimal(0),
            fee_asset="",
            raw_response=order_status.raw_response,
            base_asset=base_asset,
            quote_asset=quote_asset,
            trade_quote=trade_quote,
        )

    def market_sell(
        self,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None = None,
    ) -> ExchangeOrderResult:
        """
        Execute a sell via Binance Convert.

        Sells base_asset to receive quote_asset.
        e.g., market_sell('HIVE', 'BTC', 100) sells 100 HIVE to receive BTC.

        Args:
            base_asset: The asset to sell (e.g., 'HIVE')
            quote_asset: The asset to receive (e.g., 'BTC')
            quantity: Amount of base asset to sell
            client_order_id: Optional tracking ID (short_id). Not sent to Binance
                but preserved in the result for accounting/audit trail.

        Returns:
            ExchangeOrderResult with execution details
        """
        if self.testnet:
            return self._execute_on_testnet_spot(
                "SELL", base_asset, quote_asset, quantity, client_order_id
            )
        return self._execute_swap(
            from_asset=base_asset,
            to_asset=quote_asset,
            from_amount=quantity,
            side="SELL",
            base_asset=base_asset,
            quote_asset=quote_asset,
            client_order_id=client_order_id,
        )

    def market_buy(
        self,
        base_asset: str,
        quote_asset: str,
        quantity: Decimal,
        client_order_id: str | None = None,
    ) -> ExchangeOrderResult:
        """
        Execute a buy via Binance Convert.

        Buys base_asset by spending quote_asset.
        Note: The Convert API works with from/to assets, so for a buy we
        need to request a quote from quote_asset -> base_asset for the
        desired amount of base_asset (using toAmount).

        Args:
            base_asset: The asset to buy (e.g., 'HIVE')
            quote_asset: The asset to spend (e.g., 'BTC')
            quantity: Amount of base asset to buy
            client_order_id: Optional tracking ID (short_id). Not sent to Binance
                but preserved in the result for accounting/audit trail.

        Returns:
            ExchangeOrderResult with execution details
        """
        if self.testnet:
            return self._execute_on_testnet_spot(
                "BUY", base_asset, quote_asset, quantity, client_order_id
            )
        # For a buy, we want to receive `quantity` of base_asset
        # So we request a quote: from=quote_asset, to=base_asset, toAmount=quantity
        quote = self.send_quote_request(
            from_asset=quote_asset,
            to_asset=base_asset,
            to_amount=quantity,
        )

        # Accept the quote
        accept_result = self.accept_quote(quote.quote_id)

        # Wait for completion
        order_status = self._wait_for_order_completion(accept_result.order_id)

        # Build result
        # order_status: from=quote_asset, to=base_asset
        executed_qty = order_status.to_amount  # base_asset received
        quote_qty = order_status.from_amount  # quote_asset spent
        avg_price = quote_qty / executed_qty if executed_qty > 0 else Decimal(0)

        trade_quote = self._build_trade_quote(
            from_asset=quote_asset,
            to_asset=base_asset,
            ratio=order_status.ratio,
        )

        symbol = self.build_symbol(base_asset, quote_asset)

        return ExchangeOrderResult(
            exchange=self.exchange_name,
            symbol=symbol,
            order_id=order_status.order_id,
            client_order_id=client_order_id or "",
            side="BUY",
            status=order_status.order_status,
            requested_qty=quantity,
            executed_qty=executed_qty,
            quote_qty=quote_qty,
            avg_price=avg_price,
            fee_msats=Decimal(0),  # Fees hidden in rate
            fee_original=Decimal(0),
            fee_asset="",
            raw_response=order_status.raw_response,
            base_asset=base_asset,
            quote_asset=quote_asset,
            trade_quote=trade_quote,
        )

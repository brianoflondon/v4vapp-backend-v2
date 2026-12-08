import re
from decimal import Decimal
from typing import Dict

import backoff
from binance.error import ClientError  # type: ignore
from binance.spot import Spot as Client  # type: ignore
from pydantic import BaseModel, ConfigDict
from requests.exceptions import RequestException  # Import only the exception

from v4vapp_backend_v2.config.setup import InternalConfig, logger

# Binance newClientOrderId must match ^[a-zA-Z0-9-_]{1,36}$
# Only alphanumeric characters, hyphens, and underscores are allowed
BINANCE_ORDER_ID_PATTERN = re.compile(r"^[a-zA-Z0-9\-_]{1,36}$")

# binance-connector defaults timeout to None, so a stalled socket blocks forever.
BINANCE_HTTP_TIMEOUT_S = 15


def sanitize_client_order_id(order_id: str | None, max_length: int = 36) -> str | None:
    """
    Sanitize a client order ID to comply with Binance's requirements.

    Binance requires newClientOrderId to match: ^[a-zA-Z0-9-_]{1,36}$
    This function replaces illegal characters (like +, /, = from base64) with
    allowed alternatives.

    Args:
        order_id: The original order ID string
        max_length: Maximum length (default 36 for Binance)

    Returns:
        Sanitized order ID or None if input is None/empty
    """
    if not order_id:
        return None

    # Replace common base64 characters that aren't allowed
    # + -> - (hyphen)
    # / -> _ (underscore)
    # = -> removed (padding)
    sanitized = order_id.replace("+", "-").replace("/", "_").replace("=", "")

    # Remove any other illegal characters (keep only alphanumeric, hyphen, underscore)
    sanitized = re.sub(r"[^a-zA-Z0-9\-_]", "", sanitized)

    # Truncate to max length
    sanitized = sanitized[:max_length]

    # Return None if the result is empty
    return sanitized if sanitized else None


class BinanceErrorLowBalance(Exception):
    pass


class BinanceErrorBadConnection(Exception):
    pass


class BinanceErrorBelowMinimum(Exception):
    """Raised when the order amount is below the minimum required by Binance."""

    pass


def _binance_connection_error(
    action: str, error: Exception, symbol: str | None = None
) -> BinanceErrorBadConnection:
    """Build a BinanceErrorBadConnection that keeps status, code, and symbol."""
    where = f" for {symbol}" if symbol else ""
    if isinstance(error, ClientError):
        detail = (
            f"{action}{where} failed: status={error.status_code} "
            f"code={error.error_code} {error.error_message}"
        )
    else:
        detail = f"{action}{where} failed: {type(error).__name__}: {error}"
    logger.debug(detail, extra={"notification": False})
    return BinanceErrorBadConnection(detail)


def get_client(testnet: bool = False) -> Client:
    """
    Get a Binance API client.

    Uses the exchange_config section from the configuration to get API credentials.
    The testnet parameter determines which network config (testnet/mainnet) to use,
    but if exchange_mode is set to testnet in config, testnet will be used regardless.
    """
    binance_config = InternalConfig().binance_config

    # Use testnet if either the config says testnet or the parameter says testnet
    use_testnet = binance_config.use_testnet or testnet

    try:
        if use_testnet:
            network_config = binance_config.testnet
            base_url = network_config.base_url or "https://testnet.binance.vision"
            client = Client(
                api_key=network_config.resolved_api_key,
                api_secret=network_config.resolved_api_secret,
                base_url=base_url,
                timeout=BINANCE_HTTP_TIMEOUT_S,
            )
        else:
            network_config = binance_config.mainnet
            client = Client(
                api_key=network_config.resolved_api_key,
                api_secret=network_config.resolved_api_secret,
                timeout=BINANCE_HTTP_TIMEOUT_S,
            )
        return client
    except Exception as e:
        logger.error(e)
        raise e


@backoff.on_exception(
    backoff.expo,
    (BinanceErrorBadConnection,),
    max_tries=3,
    jitter=backoff.full_jitter,
    logger=logger,
)
def get_balances(symbols: list, testnet: bool = False) -> Dict[str, Decimal | int]:
    """
    Get balances for a list of symbols.
    This will work always on testnet. If the IP address is not whitelisted on Binance
    then it will fail and raise BinanceErrorBadConnection

    Returns:
        dict: Balances as Decimal values for each symbol
    """
    try:
        client = get_client(testnet)
        account = client.account()
        symbols_set = set(symbols)  # Convert to set for O(1) lookups
        balances: dict[str, Decimal | int] = {
            symbol: Decimal("0") for symbol in symbols
        }  # Initialize all balances to 0
        found_count = 0
        for balance in account["balances"]:
            if balance["asset"] in symbols_set:
                balances[balance["asset"]] = Decimal(balance["free"])
                found_count += 1
                if found_count == len(symbols_set):
                    break  # Early exit once all symbols found
        if "BTC" in balances and balances["BTC"] > Decimal("0"):
            balances["SATS"] = Decimal(balances["BTC"] * Decimal("100000000"))
        return balances
    except Exception as error:
        raise _binance_connection_error("get_balances", error) from error


@backoff.on_exception(
    backoff.expo,
    (BinanceErrorBadConnection,),
    max_tries=3,
    jitter=backoff.full_jitter,
    logger=logger,
)
def get_current_price(symbol: str, testnet: bool = False) -> dict:
    """
    Retrieve the current price details for a given trading symbol from Binance.

    Args:
        symbol (str): The trading pair symbol (e.g., 'BTCUSDT') for which to fetch the price.
        testnet (bool, optional): Whether to use the Binance testnet. Defaults to False.

    Returns:
        dict: A dictionary containing the following keys:
            - "ask_price" (str): The current ask price for the symbol.
            - "bid_price" (str): The current bid price for the symbol.
            - "current_price" (str): The latest price for the symbol.
    """

    try:
        client = get_client(testnet)
        ticker_info = client.book_ticker(symbol)
        ticker_price = client.ticker_price(symbol)
        return {
            "ask_price": ticker_info["askPrice"],
            "bid_price": ticker_info["bidPrice"],
            "current_price": ticker_price["price"],
        }
    except Exception as error:
        raise _binance_connection_error("get_current_price", error, symbol) from error


def get_mid_price(symbol: str, testnet: bool = False) -> Decimal:
    """
    Get a safe mid-price for a trading pair.

    Computes the average of bid and ask prices if both are non-zero,
    otherwise falls back to the ticker current_price.
    Raises BinanceErrorBadConnection if all prices are zero.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC')
        testnet: Whether to use the Binance testnet

    Returns:
        Decimal: The mid-price (or best available non-zero price)

    Raises:
        BinanceErrorBadConnection: If all returned prices are zero
    """
    price_info = get_current_price(symbol, testnet)
    bid = Decimal(price_info.get("bid_price", "0"))
    ask = Decimal(price_info.get("ask_price", "0"))
    if bid > 0 and ask > 0:
        return (bid + ask) / Decimal("2")
    # Fall back to whichever is non-zero, or current_price
    if bid > 0:
        return bid
    if ask > 0:
        return ask
    current = Decimal(price_info.get("current_price", "0"))
    if current > 0:
        return current
    raise BinanceErrorBadConnection(f"Price for {symbol} is zero \u2014 order book may be empty")


class MarketOrderResult(BaseModel):
    """
    Model to store the result of a market order (buy or sell).
    All monetary values are stored as Decimal for precision.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)

    symbol: str
    order_id: int
    client_order_id: str
    transact_time: int
    orig_qty: Decimal
    executed_qty: Decimal
    cummulative_quote_qty: Decimal  # Total quote asset received/spent
    status: str
    type: str
    side: str
    avg_price: Decimal  # Calculated average price (quote per base unit)
    fills: list  # List of individual fills with price, qty, commission
    raw_response: dict  # Store the full response for reference

    @classmethod
    def from_binance_response(cls, response: dict) -> "MarketOrderResult":
        """
        Create a MarketOrderResult from a Binance API response.

        Args:
            response: The raw response from Binance new_order API

        Returns:
            MarketOrderResult with calculated average price
        """
        executed_qty = Decimal(response.get("executedQty", "0"))
        cummulative_quote_qty = Decimal(response.get("cummulativeQuoteQty", "0"))

        # Calculate average price (quote asset per base unit)
        avg_price = Decimal("0")
        if executed_qty > Decimal("0"):
            avg_price = cummulative_quote_qty / executed_qty

        return cls(
            symbol=response.get("symbol", ""),
            order_id=response.get("orderId", 0),
            client_order_id=response.get("clientOrderId", ""),
            transact_time=response.get("transactTime", 0),
            orig_qty=Decimal(response.get("origQty", "0")),
            executed_qty=executed_qty,
            cummulative_quote_qty=cummulative_quote_qty,
            status=response.get("status", ""),
            type=response.get("type", ""),
            side=response.get("side", ""),
            avg_price=avg_price,
            fills=response.get("fills", []),
            raw_response=response,
        )


# Alias for backward compatibility
MarketSellResult = MarketOrderResult


def get_symbol_info(symbol: str, testnet: bool = False) -> dict:
    """
    Get exchange info for a specific symbol including minimum order requirements.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC')
        testnet: Whether to use the Binance testnet

    Returns:
        dict: Symbol info including filters for LOT_SIZE and MIN_NOTIONAL
    """
    client = get_client(testnet)
    try:
        exchange_info = client.exchange_info(symbol=symbol)
    except ClientError as error:
        logger.debug(
            f"Binance symbol info error. status: {error.status_code}, error code: {error.error_code}, "
            f"error message: {error.error_message}, symbol: {symbol}",
            extra={"notification": False},
        )
        raise BinanceErrorBadConnection(error.error_message)
    except RequestException as error:
        logger.debug(
            f"Connection error getting symbol info for {symbol}: {error}",
            extra={"notification": False},
        )
        raise BinanceErrorBadConnection(str(error))
    except Exception as error:
        logger.debug(
            f"Unexpected error getting symbol info for {symbol}: {error}",
            extra={"notification": False},
        )
        raise BinanceErrorBadConnection(str(error))

    for sym in exchange_info.get("symbols", []):
        if sym["symbol"] == symbol:
            return sym

    raise BinanceErrorBadConnection(f"Symbol {symbol} not found in exchange info")


def get_min_order_quantity(symbol: str, testnet: bool = False) -> tuple[Decimal, Decimal]:
    """
    Get the minimum order quantity and minimum notional value for a symbol.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC')
        testnet: Whether to use the Binance testnet

    Returns:
        tuple: (min_qty from LOT_SIZE filter, min_notional from MIN_NOTIONAL/NOTIONAL filter)
    """
    symbol_info = get_symbol_info(symbol, testnet)
    filters = symbol_info.get("filters", [])

    min_qty = Decimal("0")
    min_notional = Decimal("0")

    for f in filters:
        if f["filterType"] == "LOT_SIZE":
            min_qty = Decimal(f.get("minQty", "0"))
        elif f["filterType"] in ("MIN_NOTIONAL", "NOTIONAL"):
            min_notional = Decimal(f.get("minNotional", "0"))

    return min_qty, min_notional


def _plain_decimal(amount: Decimal) -> str:
    """Decimal text without exponent notation or trailing zeros."""
    text = format(amount, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def market_order(
    symbol: str,
    side: str,
    quantity: Decimal,
    testnet: bool = False,
    client_order_id: str | None = None,
    quote_quantity: Decimal | None = None,
) -> MarketOrderResult:
    """
    Execute a market order for any trading pair supported by Binance.

    This function places a market order which executes immediately at the best
    available price in the order book.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC', 'BTCUSDT', 'ETHBTC')
        side: Order side - 'BUY' or 'SELL'
        quantity: The amount of the base asset to buy/sell (as Decimal)
        testnet: Whether to use the Binance testnet
        client_order_id: Optional custom order ID for tracking (max 36 chars)
        quote_quantity: Spend or receive this much quote asset instead of a base
            quantity. Binance rejects a request that sets both.

    Returns:
        MarketOrderResult: Contains order details including the realized price

    Raises:
        BinanceErrorBelowMinimum: If the order amount is below the minimum required
        BinanceErrorBadConnection: If there's a connection or API error
        ValueError: If side is not 'BUY' or 'SELL'
    """
    side = side.upper()
    if side not in ("BUY", "SELL"):
        raise ValueError(f"Invalid side '{side}'. Must be 'BUY' or 'SELL'.")

    try:
        # Get minimum order requirements
        min_qty, min_notional = get_min_order_quantity(symbol, testnet)

        order_params = {
            "symbol": symbol,
            "side": side,
            "type": "MARKET",
        }
        if quote_quantity is not None:
            if quantity > Decimal(0):
                raise ValueError("Specify either quantity or quote_quantity, not both.")
            if quote_quantity <= Decimal(0):
                raise BinanceErrorBelowMinimum(
                    f"Quote quantity {quote_quantity} must be positive for {symbol}"
                )
            if min_notional > Decimal(0) and quote_quantity < min_notional:
                raise BinanceErrorBelowMinimum(
                    f"Quote quantity {quote_quantity} is below minimum notional "
                    f"{min_notional} for {symbol}"
                )
            order_params["quoteOrderQty"] = _plain_decimal(quote_quantity)
            logged_amount = f"{quote_quantity} quote"
        else:
            # Check if quantity meets minimum lot size
            if quantity < min_qty:
                raise BinanceErrorBelowMinimum(
                    f"Order quantity {quantity} is below minimum lot size {min_qty} for {symbol}"
                )

            # Estimate notional value (quantity * approximate price)
            price = get_mid_price(symbol, testnet)
            estimated_notional = quantity * price

            if min_notional > Decimal(0) and estimated_notional < min_notional:
                raise BinanceErrorBelowMinimum(
                    f"Order notional value ~{estimated_notional:.8f} is below minimum "
                    f"{min_notional:.8f}. Need at least {min_notional / price:.8f} "
                    f"quantity for {symbol}"
                )
            order_params["quantity"] = str(quantity)
            logged_amount = str(quantity)

        # Place market order
        client = get_client(testnet)
        # Sanitize client_order_id to comply with Binance requirements
        # Binance requires: ^[a-zA-Z0-9-_]{1,36}$
        sanitized_order_id = sanitize_client_order_id(client_order_id)
        if sanitized_order_id:
            order_params["newClientOrderId"] = sanitized_order_id
        response = client.new_order(**order_params)

        logger.info(
            f"Market {side.lower()} order executed: {logged_amount} {symbol}",
            extra={"response": response},
        )

        return MarketOrderResult.from_binance_response(response)

    except BinanceErrorBelowMinimum:
        # Re-raise our custom exception
        raise
    except ClientError as error:
        logger.error(
            f"Binance API error. status: {error.status_code}, "
            f"error code: {error.error_code}, error message: {error.error_message}",
            extra={"notification": False},
        )
        raise BinanceErrorBadConnection(error.error_message)
    except ValueError:
        # Re-raise ValueError for invalid side
        raise
    except Exception as error:
        logger.error(f"Error executing market {side.lower()}: {error}")
        raise BinanceErrorBadConnection(str(error))


def market_sell(
    symbol: str,
    quantity: Decimal,
    testnet: bool = False,
    client_order_id: str | None = None,
    quote_quantity: Decimal | None = None,
) -> MarketOrderResult:
    """
    Execute a market sell order for any trading pair.

    Convenience wrapper around market_order with side='SELL'.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC', 'BTCUSDT')
        quantity: The amount of the base asset to sell (as Decimal)
        testnet: Whether to use the Binance testnet
        client_order_id: Optional custom order ID for tracking (max 36 chars)

    Returns:
        MarketOrderResult: Contains order details including the realized price
    """
    kwargs = {
        "symbol": symbol,
        "side": "SELL",
        "quantity": quantity,
        "testnet": testnet,
        "client_order_id": client_order_id,
    }
    if quote_quantity is not None:
        kwargs["quote_quantity"] = quote_quantity
    return market_order(**kwargs)


def market_buy(
    symbol: str,
    quantity: Decimal,
    testnet: bool = False,
    client_order_id: str | None = None,
    quote_quantity: Decimal | None = None,
) -> MarketOrderResult:
    """
    Execute a market buy order for any trading pair.

    Convenience wrapper around market_order with side='BUY'.

    Args:
        symbol: The trading pair symbol (e.g., 'HIVEBTC', 'BTCUSDT')
        quantity: The amount of the base asset to buy (as Decimal)
        testnet: Whether to use the Binance testnet
        client_order_id: Optional custom order ID for tracking (max 36 chars)

    Returns:
        MarketOrderResult: Contains order details including the realized price
    """
    kwargs = {
        "symbol": symbol,
        "side": "BUY",
        "quantity": quantity,
        "testnet": testnet,
        "client_order_id": client_order_id,
    }
    if quote_quantity is not None:
        kwargs["quote_quantity"] = quote_quantity
    return market_order(**kwargs)


def market_sell_to_btc(
    from_asset: str,
    quantity: Decimal,
    testnet: bool = False,
) -> MarketOrderResult:
    """
    Execute a market sell order to convert an asset to BTC as quickly as possible.

    This is a convenience function that constructs the symbol as {from_asset}BTC
    and calls market_sell.

    Args:
        from_asset: The asset to sell (e.g., 'HIVE')
        quantity: The amount of the asset to sell (as Decimal)
        testnet: Whether to use the Binance testnet

    Returns:
        MarketOrderResult: Contains order details including the realized price

    Raises:
        BinanceErrorBelowMinimum: If the order amount is below the minimum required
        BinanceErrorBadConnection: If there's a connection or API error
    """
    symbol = f"{from_asset}BTC"
    return market_sell(symbol=symbol, quantity=quantity, testnet=testnet)

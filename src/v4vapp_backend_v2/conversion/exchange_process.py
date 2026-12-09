import asyncio
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal
from typing import Any, Protocol
from uuid import uuid4
from zoneinfo import ZoneInfo

from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount, ExpenseAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.exchange_protocol import (
    SATS_PER_BTC,
    ExchangeOrderResult,
    format_base_asset,
    get_exchange_adapter,
)
from v4vapp_backend_v2.conversion.exchange_rebalance import (
    ICON,
    UNNETTED_PAIR_NOTE,
    RebalanceDirection,
    RebalanceResult,
    add_pending_rebalance,
    customer_hive_btc,
    execute_dev_hive_trade,
    execute_net_rebalance,
    get_net_position,
)
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv, CryptoConversion
from v4vapp_backend_v2.helpers.crypto_prices import AllQuotes, QuoteResponse
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.process.exchange_hold import (
    config_hold_trades,
    config_no_trade,
    read_exchange_hold,
    write_exchange_hold,
)


class RebalanceTrackedOp(Protocol):
    """Minimum fields needed to queue and book an exchange rebalance."""

    group_id: str
    short_id: str
    cust_id: str

    @property
    def log_extra(self) -> dict[str, Any]: ...


async def rebalance_queue_task(
    direction: RebalanceDirection,
    currency: Currency,
    hive_qty: Decimal,
    tracked_op: RebalanceTrackedOp,
    *,
    base_asset: str = "HIVE",
    quote_asset: str = "BTC",
) -> None:
    """Accumulate and maybe execute a Convert swap. Default pair is HIVE/BTC.

    ``hive_qty`` is the quantity of ``base_asset`` (HIVE for Hive flows, DASH
    for Dash inbound). Hive callers that pass HBD still send the HIVE equivalent.
    """
    try:
        app_config = InternalConfig().config
        provider_name = app_config.exchange_config.default_exchange
        provider_config = app_config.exchange_config.get_provider(provider_name)
        if provider_config.active_network.no_trade:
            logger.info(
                "Skipping exchange rebalance: active exchange network has no_trade enabled",
                extra={
                    "notification": False,
                    "exchange_provider": provider_name,
                    "direction": direction.value,
                    "group_id": tracked_op.group_id,
                },
            )
            return

        # HIVE/BTC and DASH/BTC on Binance net buy against sell.
        # Magi is comparison-only and must not receive these orders.
        net = customer_hive_btc(base_asset, quote_asset) and provider_name == "binance"

        logger.info(
            f"Queuing rebalance task with delay: {direction.value} {currency} "
            f"{hive_qty} {base_asset} for tracked operation {tracked_op.short_id}",
        )
        await asyncio.sleep(10)
        # Read the live flag after the delay. Releasing the hold during this
        # wait has to be visible here. The pair lock covers a drain that is
        # already sending the same net.
        hold, _source = await read_exchange_hold(
            fallback=bool(provider_config.active_network.hold_trades)
        )
        exchange_adapter = get_exchange_adapter()
        rebalance_result = await add_pending_rebalance(
            exchange_adapter=exchange_adapter,
            base_asset=base_asset,
            quote_asset=quote_asset,
            direction=direction,
            qty=hive_qty,
            transaction_id=str(tracked_op.short_id),
            hold=hold,
            net=net,
        )
        logger.info(
            f"{tracked_op.short_id} {rebalance_result.log_str}",
            extra={
                "notification": True,
                "group_id": tracked_op.group_id,
                "short_id": tracked_op.short_id,
                **rebalance_result.log_extra,
                **tracked_op.log_extra,
            },
        )
        if hold:
            logger.warning(
                f"{tracked_op.short_id} HELD {direction.value} {hive_qty} {base_asset} "
                f"cust_id={tracked_op.cust_id} group_id={tracked_op.group_id}",
                extra={
                    "notification": True,
                    "held": True,
                    "short_id": tracked_op.short_id,
                    "direction": direction.value,
                    "qty": str(hive_qty),
                    "base_asset": base_asset,
                    "cust_id": tracked_op.cust_id,
                    "group_id": tracked_op.group_id,
                    "attempt_time_il": datetime.now(ZoneInfo("Asia/Jerusalem")).isoformat(),
                    **tracked_op.log_extra,
                },
            )

        if rebalance_result.error:
            return

        if rebalance_result.executed:
            await exchange_accounting(rebalance_result, tracked_op=tracked_op)

    except Exception as e:
        # Rebalance errors should not fail the customer transaction
        logger.error(
            f"Unexpected rebalance queuing failed: {e}",
            extra={"error": str(e), "group_id": tracked_op.group_id},
        )


class ManualNetRefusal(Exception):
    """The operator net trade was refused before or instead of a fill."""

    def __init__(self, status_code: int, detail: str, *, confirm_resend: bool = False):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail
        self.confirm_resend = confirm_resend


_CHUNK_QTY_STEP = Decimal("0.001")
_SATS_MATCH_FRACTION = Decimal("0.05")
_SATS_MATCH_FLOOR = Decimal(1000)


def _chunk_asset_label(base_asset: str) -> str:
    """Name shown when a chunk box is empty or not a number."""
    asset = base_asset.upper()
    if asset == "DASH":
        return "Dash"
    if asset == "HIVE":
        return "Hive"
    return asset


def _parse_chunk_amount(value: str | None, label: str) -> Decimal | None:
    """Blank means the box was left empty. Anything else has to be a positive number."""
    if value is None:
        return None
    text = value.strip().replace(",", "")
    if text == "":
        return None
    try:
        amount = Decimal(text)
    except Exception as exc:
        raise ManualNetRefusal(400, f"{label} is not a number.") from exc
    if amount <= 0:
        raise ManualNetRefusal(400, f"{label} must be greater than zero.")
    return amount


def _positive_price(value: object) -> Decimal:
    try:
        price = Decimal(str(value))
    except Exception:
        return Decimal(0)
    if price > 0:
        return price
    return Decimal(0)


def _hive_price(exchange_adapter, base_asset: str, quote_asset: str, net_position) -> Decimal:
    """BTC per HIVE. The live price, then the heavier pending side's average."""
    try:
        price = _positive_price(exchange_adapter.get_current_price(base_asset, quote_asset))
    except Exception:
        price = Decimal(0)
    if price > 0:
        return price
    if net_position.net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE:
        qty = net_position.sell_pending_qty
        notional = net_position.sell_pending_notional
    elif net_position.net_direction == RebalanceDirection.BUY_BASE_WITH_QUOTE:
        qty = net_position.buy_pending_qty
        notional = net_position.buy_pending_notional
    else:
        return Decimal(0)
    if qty > 0 and notional > 0:
        return notional / qty
    return Decimal(0)


def resolve_chunk_qty(
    *,
    chunk_hive: Decimal | None,
    chunk_sats: Decimal | None,
    price: Decimal,
    base_asset: str = "HIVE",
) -> Decimal | None:
    """Base-asset size of one chunk. None means send the whole net.

    ``chunk_hive`` is that base quantity (HIVE or DASH). Sats convert at
    ``price`` and round down to 0.001. When both boxes are filled, the base
    amount is the order size and sats have to agree with the price.
    """
    asset = base_asset.upper()
    if chunk_hive is None and chunk_sats is None:
        return None
    if chunk_sats is not None and price <= 0:
        raise ManualNetRefusal(
            400,
            f"No {asset} price is available, so sats cannot be converted.",
        )
    if chunk_hive is not None and chunk_sats is not None:
        expected_sats = chunk_hive * price * SATS_PER_BTC
        tolerance = max(chunk_sats * _SATS_MATCH_FRACTION, _SATS_MATCH_FLOOR)
        if abs(expected_sats - chunk_sats) > tolerance:
            raise ManualNetRefusal(
                400,
                f"{asset} and sats do not match this price. Enter one of them.",
            )
        return chunk_hive
    if chunk_hive is not None:
        return chunk_hive
    from_sats = ((chunk_sats / SATS_PER_BTC) / price).quantize(
        _CHUNK_QTY_STEP,
        rounding=ROUND_DOWN,
    )
    if from_sats <= 0:
        raise ManualNetRefusal(400, f"That sats amount is below 0.001 {asset}.")
    return from_sats


class _ManualNetOp:
    """Ledger tag for a net order the operator sent by hand."""

    def __init__(self, order_id: str):
        self.short_id = order_id
        self.group_id = order_id
        self.cust_id = "treasury"
        self.log_extra = {"manual_net": True}


def development_mode() -> bool:
    """True only when ``development.enabled`` is set in the loaded config.

    Unloaded config stays false, so the production net limits stay in force.
    """
    instance = getattr(InternalConfig, "_instance", None)
    if instance is None:
        return False
    try:
        return bool(instance.config.development.enabled)
    except Exception:
        return False


def _dev_trade_side(chunk_side: str | None) -> RebalanceDirection | None:
    """Buy or sell chosen in development. None keeps the production net rules."""
    if not development_mode():
        return None
    text = (chunk_side or "").strip().lower()
    if text == "sell":
        return RebalanceDirection.SELL_BASE_FOR_QUOTE
    if text == "buy":
        return RebalanceDirection.BUY_BASE_WITH_QUOTE
    return None


async def automatic_trading_state() -> str:
    """held, open, no_trade, or unknown when config has not been loaded.

    ``no_trade`` still comes from the config file. Hold follows the Redis
    flag, and the config value only when that flag is missing or unreadable.
    """
    instance = getattr(InternalConfig, "_instance", None)
    if instance is None:
        return "unknown"
    try:
        provider = instance.config.exchange_config.get_provider()
        network = provider.active_network
    except Exception:
        return "unknown"
    if getattr(network, "no_trade", False):
        return "no_trade"
    hold, _source = await read_exchange_hold(fallback=bool(getattr(network, "hold_trades", False)))
    if hold:
        return "held"
    return "open"


def _refuse_chunk(chunk: Decimal, net_position, base_asset: str, price: Decimal) -> None:
    """Refuse a chunk that is the wrong size or under the exchange minimum."""
    if net_position.net_direction is None:
        raise ManualNetRefusal(
            400,
            net_position.reason or "Balanced: no net position to execute",
        )
    if chunk > net_position.abs_net_qty:
        raise ManualNetRefusal(400, "That amount is larger than the net. It was not sent.")
    if chunk < net_position.min_qty_threshold:
        minimum = format_base_asset(net_position.min_qty_threshold, base_asset)
        raise ManualNetRefusal(
            400,
            f"That amount is below the minimum of {minimum}. It was not sent.",
        )
    if net_position.min_notional_threshold > 0 and (
        price <= 0 or price * chunk < net_position.min_notional_threshold
    ):
        raise ManualNetRefusal(
            400,
            "Chunk notional is below the exchange minimum. It was not sent.",
        )


async def execute_manual_net_trade(
    *,
    base_asset: str,
    quote_asset: str,
    exchange: str,
    confirm_qty: Decimal,
    chunk_hive: str | None = None,
    chunk_sats: str | None = None,
    chunk_side: str | None = None,
    confirm_resend: bool = False,
) -> RebalanceResult:
    """Send one HIVE/BTC or DASH/BTC net order, a smaller chunk, or a development trade.

    Allowed while hold_trades is on. ``no_trade`` still refuses. The confirmed
    quantity has to match the whole net, so a stale page cannot send the old
    amount. The base-asset and sats boxes, when filled, send only that chunk
    and leave the other side in place.

    In development (``development.enabled``), ``chunk_side`` buy or sell sends
    that amount with no net or minimum limit. Production ignores ``chunk_side``.

    ``confirm_resend`` replaces an in-flight marker left by an order that may
    already have reached Binance. The pending page sets it only after the
    operator confirms that second send. Hold-release and the automatic path
    leave it false.
    """
    if not customer_hive_btc(base_asset, quote_asset):
        raise ManualNetRefusal(400, UNNETTED_PAIR_NOTE)

    trading = await automatic_trading_state()
    if trading == "no_trade":
        raise ManualNetRefusal(400, "Trading is disabled (no_trade). No net order was sent.")

    exchange_adapter = get_exchange_adapter()
    if exchange_adapter.exchange_name != exchange:
        raise ManualNetRefusal(
            400,
            f"This row is on {exchange}, but the live adapter is {exchange_adapter.exchange_name}.",
        )

    label = _chunk_asset_label(base_asset)
    hive_amount = _parse_chunk_amount(chunk_hive, label)
    sats_amount = _parse_chunk_amount(chunk_sats, "Sats")
    dev_side = _dev_trade_side(chunk_side)
    net_position = await get_net_position(
        exchange_adapter=exchange_adapter,
        base_asset=base_asset,
        quote_asset=quote_asset,
    )
    if dev_side is not None:
        if hive_amount is None and sats_amount is None:
            raise ManualNetRefusal(400, f"Enter a {label} amount, a sats amount, or both.")
        price = _hive_price(exchange_adapter, base_asset, quote_asset, net_position)
        chunk = resolve_chunk_qty(
            chunk_hive=hive_amount,
            chunk_sats=sats_amount,
            price=price,
            base_asset=base_asset,
        )
        if chunk is None:
            raise ManualNetRefusal(400, f"Enter a {label} amount, a sats amount, or both.")
        client_order_id = "dev" + uuid4().hex[:16]
        logger.warning(
            f"{ICON} Development {dev_side.value} {chunk} "
            f"{base_asset}/{quote_asset} while automatic trading is {trading}",
            extra={
                "notification": True,
                "manual_net": True,
                "development": True,
                "automatic_trading": trading,
                "base_asset": base_asset,
                "quote_asset": quote_asset,
                "qty": str(chunk),
                "client_order_id": client_order_id,
                "direction": dev_side.value,
            },
        )
        result = await execute_dev_hive_trade(
            exchange_adapter=exchange_adapter,
            base_asset=base_asset,
            quote_asset=quote_asset,
            side=dev_side,
            quantity=chunk,
            client_order_id=client_order_id,
            replace_in_flight=confirm_resend,
        )
    else:
        if confirm_qty <= Decimal(0):
            raise ManualNetRefusal(400, "Net quantity must be greater than zero.")
        if confirm_qty != net_position.abs_net_qty:
            raise ManualNetRefusal(
                409,
                "The net quantity changed. Reload and confirm the new amount.",
            )
        if hive_amount is None and sats_amount is None:
            chunk = None
            if not net_position.can_execute or net_position.net_direction is None:
                raise ManualNetRefusal(
                    400,
                    net_position.reason or "Net is below the exchange minimum.",
                )
        else:
            price = _hive_price(exchange_adapter, base_asset, quote_asset, net_position)
            chunk = resolve_chunk_qty(
                chunk_hive=hive_amount,
                chunk_sats=sats_amount,
                price=price,
                base_asset=base_asset,
            )
            if chunk is None:
                raise ManualNetRefusal(400, f"Enter a {label} amount, a sats amount, or both.")
            _refuse_chunk(chunk, net_position, base_asset, price)
        if net_position.net_direction is None:
            raise ManualNetRefusal(
                400,
                net_position.reason or "Net is below the exchange minimum.",
            )
        order_qty = chunk if chunk is not None else confirm_qty
        client_order_id = "net" + uuid4().hex[:16]
        logger.warning(
            f"{ICON} Manual net {net_position.net_direction.value} {order_qty} "
            f"{base_asset}/{quote_asset} while automatic trading is {trading}",
            extra={
                "notification": True,
                "manual_net": True,
                "automatic_trading": trading,
                "base_asset": base_asset,
                "quote_asset": quote_asset,
                "qty": str(order_qty),
                "client_order_id": client_order_id,
                "direction": net_position.net_direction.value,
            },
        )
        if chunk is None:
            result = await execute_net_rebalance(
                exchange_adapter=exchange_adapter,
                base_asset=base_asset,
                quote_asset=quote_asset,
                client_order_id=client_order_id,
                replace_in_flight=confirm_resend,
            )
        else:
            result = await execute_net_rebalance(
                exchange_adapter=exchange_adapter,
                base_asset=base_asset,
                quote_asset=quote_asset,
                client_order_id=client_order_id,
                quantity=chunk,
                replace_in_flight=confirm_resend,
            )
    if not result.executed:
        needs_confirm = (
            not confirm_resend
            and result.reason.startswith("A net order may already have been sent")
        )
        status = 409 if result.reason.startswith(("Another net trade", "A net order")) else 400
        raise ManualNetRefusal(
            status,
            result.reason or "Net order was not sent.",
            confirm_resend=needs_confirm,
        )

    if result.order_result is not None and not result.order_result.client_order_id:
        result.order_result.client_order_id = client_order_id
    tracked_op = _ManualNetOp(client_order_id)
    try:
        await exchange_accounting(result, tracked_op=tracked_op)
    except Exception as exc:
        logger.error(
            f"{ICON} Manual net filled but accounting failed: {exc}",
            extra={"notification": True, "manual_net": True, "client_order_id": client_order_id},
        )
        result.error = "accounting_error"
    return result


async def _btc_net_preview(base_asset: str) -> dict[str, Any]:
    """Live net for one base/BTC pair. Does not send an order."""
    label = f"{base_asset}/BTC"
    try:
        exchange_adapter = get_exchange_adapter()
        position = await get_net_position(
            exchange_adapter=exchange_adapter,
            base_asset=base_asset,
            quote_asset="BTC",
        )
    except Exception as exc:
        logger.warning(
            f"{ICON} Could not read the {label} net: {exc}",
            extra={"notification": False},
        )
        return {
            "exchange": None,
            "direction": None,
            "qty": "0",
            "can_execute": False,
            "reason": f"Could not read the {label} net: {exc}",
            "base_asset": base_asset,
            "quote_asset": "BTC",
        }
    direction = position.net_direction.value if position.net_direction else None
    return {
        "exchange": position.exchange,
        "direction": direction,
        "qty": str(position.abs_net_qty),
        "can_execute": bool(position.can_execute and position.net_direction is not None),
        "reason": position.reason,
        "base_asset": base_asset,
        "quote_asset": "BTC",
    }


async def _customer_net_previews() -> list[dict[str, Any]]:
    """HIVE/BTC then DASH/BTC. The release dialog lists both."""
    return [await _btc_net_preview(base) for base in ("HIVE", "DASH")]


async def exchange_hold_status(*, include_net: bool = False) -> dict[str, Any]:
    """Live hold flag. The net preview is optional because it calls the exchange."""
    hold, source = await read_exchange_hold()
    status: dict[str, Any] = {
        "hold": hold,
        "source": source,
        "config_hold": config_hold_trades(),
        "no_trade": config_no_trade(),
        "net": None,
        "nets": None,
    }
    if include_net:
        nets = await _customer_net_previews()
        status["nets"] = nets
        status["net"] = next(
            (item for item in nets if item["base_asset"] == "HIVE"),
            nets[0] if nets else None,
        )
    return status


def _open_without_order(reason: str) -> str:
    if "No order was sent" in reason:
        return reason
    return f"{reason} No order was sent. Trading stays open."


async def _drain_one_net(base_asset: str, exchange_adapter) -> tuple[bool, str]:
    """Send one base/BTC net. A skip or a failure does not stop the other pair."""
    label = f"{base_asset}/BTC"
    try:
        position = await get_net_position(
            exchange_adapter=exchange_adapter,
            base_asset=base_asset,
            quote_asset="BTC",
        )
    except Exception as exc:
        logger.warning(
            f"{ICON} Exchange hold released but the {label} net could not be read: {exc}",
            extra={"notification": True, "exchange_hold": False, "base_asset": base_asset},
        )
        return False, f"Could not read the {label} net: {exc}"
    if (
        not position.can_execute
        or position.net_direction is None
        or position.abs_net_qty <= Decimal(0)
    ):
        return False, position.reason or f"{label} net is below the exchange minimum."
    try:
        result = await execute_manual_net_trade(
            base_asset=base_asset,
            quote_asset="BTC",
            exchange=exchange_adapter.exchange_name,
            confirm_qty=position.abs_net_qty,
        )
    except ManualNetRefusal as exc:
        return False, exc.detail
    except Exception as exc:
        logger.exception(
            f"{ICON} Exchange hold released but the {label} net was not sent: {exc}",
            extra={"notification": True, "exchange_hold": False, "base_asset": base_asset},
        )
        return False, f"{label} net order was not sent."
    reason = result.reason or f"{label} net sent."
    if result.error == "accounting_error":
        reason = f"{reason} The fill was sent, but the ledger entry failed."
    return True, reason


async def _drain_customer_nets() -> dict[str, Any]:
    """Send each ready HIVE/BTC and DASH/BTC net once.

    The live flag is already false. ``no_trade`` sends nothing. A pair under
    its minimum is skipped. The flag stays off either way.
    """
    if config_no_trade():
        return {
            "traded": False,
            "trade_reason": _open_without_order("Trading is disabled (no_trade)."),
        }
    try:
        exchange_adapter = get_exchange_adapter()
    except Exception as exc:
        return {
            "traded": False,
            "trade_reason": _open_without_order(f"Could not read the exchange: {exc}"),
        }
    traded = False
    reasons: list[str] = []
    for base_asset in ("HIVE", "DASH"):
        sent, reason = await _drain_one_net(base_asset, exchange_adapter)
        traded = traded or sent
        reasons.append(reason)
    text = " ".join(reasons)
    if not traded:
        text = _open_without_order(text)
    return {"traded": traded, "trade_reason": text}


async def set_exchange_hold(hold: bool) -> dict[str, Any]:
    """Write the live flag. Releasing a hold tries the HIVE/BTC and DASH/BTC nets.

    The config file is not changed. Posting false when trading is already
    open does not send another order. Turning the hold on does not trade.
    Redis is cleared before the order so a customer order already waiting
    in ``rebalance_queue_task`` also sees trading as open.
    """
    current, _source = await read_exchange_hold()
    await write_exchange_hold(hold)
    status = await exchange_hold_status()
    status["traded"] = False
    status["trade_reason"] = None
    if hold:
        logger.warning(
            "Exchange hold turned on. Rebalance trades will accumulate and will not be sent.",
            extra={"notification": True, "exchange_hold": True},
        )
        return status
    if not current:
        status["trade_reason"] = "Trading was already open. No net order was sent."
        return status
    trade = await _drain_customer_nets()
    status["traded"] = trade["traded"]
    status["trade_reason"] = trade["trade_reason"]
    nets = await _customer_net_previews()
    status["nets"] = nets
    status["net"] = next(
        (item for item in nets if item["base_asset"] == "HIVE"),
        nets[0] if nets else None,
    )
    logger.warning(
        f"Exchange hold released. {trade['trade_reason']}",
        extra={
            "notification": True,
            "exchange_hold": False,
            "traded": trade["traded"],
        },
    )
    return status


def _order_base_asset(order_result: ExchangeOrderResult) -> str:
    if order_result.base_asset:
        return order_result.base_asset.upper()
    base, _quote = order_result._get_assets()
    return base.upper()


def _trade_legs(
    order_result: ExchangeOrderResult, trade_quote: QuoteResponse
) -> tuple[CryptoConv, Currency, Currency, Decimal, Decimal]:
    """Debit/credit units and amounts for an executed Convert/spot trade."""
    base = _order_base_asset(order_result)
    is_buy = order_result.side.upper() == "BUY"
    if base == "DASH":
        if is_buy:
            msats_value = order_result.quote_qty * Decimal(100_000_000_000)
            conv = CryptoConversion(
                conv_from=Currency.MSATS, value=msats_value, quote=trade_quote
            ).conversion
            return conv, Currency.DUFFS, Currency.MSATS, conv.duffs, conv.msats
        conv = CryptoConversion(
            conv_from=Currency.DASH, value=order_result.executed_qty, quote=trade_quote
        ).conversion
        return conv, Currency.MSATS, Currency.DUFFS, conv.msats, conv.duffs

    if is_buy:
        msats_value = order_result.quote_qty * Decimal(100_000_000_000)
        conv = CryptoConversion(
            conv_from=Currency.MSATS, value=msats_value, quote=trade_quote
        ).conversion
        return conv, Currency.HIVE, Currency.MSATS, conv.hive, conv.msats
    conv = CryptoConversion(
        conv_from=Currency.HIVE, value=order_result.executed_qty, quote=trade_quote
    ).conversion
    return conv, Currency.MSATS, Currency.HIVE, conv.msats, conv.hive


async def exchange_accounting(
    rebalance_result: RebalanceResult, tracked_op: RebalanceTrackedOp
) -> None:
    """Perform any accounting updates after a rebalance trade has executed."""
    if not rebalance_result.executed or rebalance_result.order_result is None:
        return

    order_result = rebalance_result.order_result

    if order_result.executed_qty < Decimal("0.0"):
        # Binance testnet no longer supports test trades.
        logger.warning(
            "Executed quantity is zero or negative, likely due to Binance testnet limitations. Skipping accounting entries.",
            extra={
                "notification": False,
            },
        )
        return

    # Use trade_quote from order_result - it now contains complete market rates
    # with the actual trade execution rate for sats_hive
    # Fall back to fetching current quote if trade_quote is not available
    if order_result.trade_quote and order_result.trade_quote.btc_usd > 0:
        trade_quote = order_result.trade_quote
    else:
        all_quotes = AllQuotes()
        await all_quotes.get_all_quotes()
        trade_quote = all_quotes.quote
        logger.warning(
            f"trade_quote not available or incomplete, using market quote. "
            f"Order: {order_result.client_order_id}"
        )

    # Asset increase is debited; asset decrease is credited.
    # HIVE trades use HIVE/MSATS; DASH trades use DUFFS/MSATS.
    conv, debit_unit, credit_unit, debit_amount, credit_amount = _trade_legs(
        order_result, trade_quote
    )

    # Create fee conversion from fee_msats using trade_quote for consistent rates
    fee_conv = CryptoConversion(
        conv_from=Currency.MSATS,
        value=order_result.fee_msats,
        quote=trade_quote,
    ).conversion

    ledger_type = LedgerType.EXCHANGE_CONVERSION
    # Use order_id (unique per trade from exchange) as the primary key for group_id.
    # client_order_id (short_id of the triggering op) is kept as short_id for audit.
    group_id_base = f"{order_result.exchange}_{order_result.order_id}"
    short_id = order_result.client_order_id or order_result.order_id
    exchange_entry = LedgerEntry(
        ledger_type=ledger_type,
        short_id=short_id,
        op_type="exchange_trade",
        cust_id=tracked_op.cust_id,
        group_id=f"{group_id_base}_{ledger_type.value}",
        timestamp=datetime.now(tz=UTC),
        description=rebalance_result.ledger_description,
        debit=AssetAccount(name="Exchange Holdings", sub=rebalance_result.order_result.exchange),
        debit_unit=debit_unit,
        debit_amount=debit_amount,
        debit_conv=conv,
        credit=AssetAccount(name="Exchange Holdings", sub=rebalance_result.order_result.exchange),
        credit_unit=credit_unit,
        credit_amount=credit_amount,
        credit_conv=conv,
    )
    await exchange_entry.save()

    # Record fee if there is one (fee_msats > 0)
    if order_result.fee_msats > 0:
        logger.debug(f"Exchange fee conversion details: {fee_conv.log_str}")
        ledger_type = LedgerType.EXCHANGE_FEES
        fee_entry = LedgerEntry(
            ledger_type=ledger_type,
            short_id=short_id,
            op_type="exchange_fee",
            cust_id=tracked_op.cust_id,
            group_id=f"{group_id_base}_{ledger_type.value}",
            timestamp=datetime.now(tz=UTC),
            description=f"Exchange Fee for {rebalance_result.ledger_description}",
            debit=ExpenseAccount(
                name="Exchange Fees Paid", sub=rebalance_result.order_result.exchange
            ),
            debit_unit=Currency.MSATS,
            debit_amount=fee_conv.msats,
            debit_conv=fee_conv,
            credit=AssetAccount(
                name="Exchange Holdings", sub=rebalance_result.order_result.exchange
            ),
            credit_unit=Currency.MSATS,
            credit_amount=fee_conv.msats,
            credit_conv=fee_conv,
        )
        await fee_entry.save()

    return

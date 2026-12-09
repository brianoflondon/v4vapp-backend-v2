"""
Exchange rebalancing system with pending amount tracking.

This module provides functionality to:
1. Track pending/unconverted amounts in both directions (e.g., HIVE→BTC and BTC→HIVE)
2. Accumulate small transactions that are below exchange minimums
3. Execute trades only when cumulative amounts exceed thresholds
4. Support multiple exchanges through the ExchangeProtocol abstraction

The rebalancing is decoupled from the main conversion flow - it runs as a
background task that doesn't affect customer transactions.

HIVE/BTC and DASH/BTC customer orders net buy against sell before an order
is sent. Magi is comparison-only and does not receive these orders.
"""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import ClassVar
from uuid import uuid4

from bson.decimal128 import Decimal128
from pydantic import BaseModel, ConfigDict, Field, field_validator
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import DuplicateKeyError

from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.conversion.exchange_protocol import (
    BaseExchangeAdapter,
    ExchangeBelowMinimumError,
    ExchangeConnectionError,
    ExchangeOrderResult,
    format_base_asset,
    format_quote_asset,
)
from v4vapp_backend_v2.conversion.magi_shadow import log_magi_rebalance_shadow
from v4vapp_backend_v2.database.db_retry import mongo_call
from v4vapp_backend_v2.helpers.general_purpose_funcs import convert_decimals_for_mongodb

ICON = "⚖️"

# Shown in the admin UI and returned by the manual net-trade endpoint.
UNNETTED_PAIR_NOTE = (
    "This pair is not on the Binance net. "
    "Magi is comparison-only and does not receive rebalance orders."
)

# Customer pairs that offset buy against sell before one Binance order.
NETTED_BTC_BASES = frozenset({"HIVE", "DASH"})

LOCK_COLLECTION = "rebalance_trade_locks"
LOCK_TTL = timedelta(seconds=90)
_lock_index_ready = False


def customer_net_pair(base_asset: str, quote_asset: str) -> bool:
    """True when this Binance pair nets buy against sell.

    HIVE/BTC and DASH/BTC share that path. Other pairs, including Magi,
    stay on a single side.
    """
    return quote_asset.upper() == "BTC" and base_asset.upper() in NETTED_BTC_BASES


def customer_hive_btc(base_asset: str, quote_asset: str) -> bool:
    """Historical name for :func:`customer_net_pair`."""
    return customer_net_pair(base_asset, quote_asset)


class RebalanceDirection(StrEnum):
    """Direction of the rebalance trade."""

    SELL_BASE_FOR_QUOTE = "sell"  # e.g., Sell HIVE for BTC
    BUY_BASE_WITH_QUOTE = "buy"  # e.g., Buy HIVE with BTC


class PendingRebalance(BaseModel):
    """
    Tracks pending/unconverted amounts for a specific trading pair.

    This model accumulates small transactions that are below exchange minimums
    and triggers a trade when the cumulative amount exceeds the threshold.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True)
    db_client: ClassVar[AsyncCollection | None] = None

    # Identity fields
    base_asset: str = Field(..., description="Base asset (e.g., 'HIVE')")
    quote_asset: str = Field(..., description="Quote asset (e.g., 'BTC')")
    direction: RebalanceDirection = Field(..., description="Trade direction")
    exchange: str = Field(default="binance", description="Exchange to use")

    # Accumulated amounts
    pending_qty: Decimal = Field(
        default=Decimal(0),
        description="Accumulated quantity of base asset pending conversion",
    )
    pending_quote_value: Decimal = Field(
        default=Decimal(0),
        description="Estimated value in quote asset (for tracking)",
    )

    # Threshold tracking
    min_qty_threshold: Decimal = Field(
        default=Decimal(0),
        description="Minimum quantity required by exchange",
    )
    min_notional_threshold: Decimal = Field(
        default=Decimal(0),
        description="Minimum notional value required by exchange",
    )

    # Transaction tracking
    transaction_count: int = Field(
        default=0,
        description="Number of transactions accumulated",
    )
    transaction_ids: list[str] = Field(
        default_factory=list,
        description="IDs of accumulated transactions for audit trail",
    )

    # Timestamps
    created_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
    last_executed_at: datetime | None = Field(
        default=None,
        description="Timestamp of last successful trade execution",
    )

    # Execution history
    total_executed_qty: Decimal = Field(
        default=Decimal(0),
        description="Total quantity executed across all trades",
    )
    execution_count: int = Field(
        default=0,
        description="Number of successful trade executions",
    )

    @field_validator(
        "pending_qty",
        "pending_quote_value",
        "min_qty_threshold",
        "min_notional_threshold",
        "total_executed_qty",
        mode="before",
    )
    @classmethod
    def convert_to_decimal(cls, v):
        if isinstance(v, (int, float)):
            return Decimal(str(v))
        if isinstance(v, Decimal128):
            return Decimal(str(v))
        return v

    @classmethod
    def collection(cls) -> AsyncCollection:
        """Get the MongoDB collection for pending rebalances."""
        if cls.db_client is None:
            cls.db_client = InternalConfig.db["pending_rebalances"]
        return cls.db_client

    @classmethod
    async def get_or_create(
        cls,
        base_asset: str,
        quote_asset: str,
        direction: RebalanceDirection,
        exchange: str = "binance",
    ) -> "PendingRebalance":
        """
        Get existing pending rebalance or create a new one.

        Args:
            base_asset: Base asset (e.g., 'HIVE')
            quote_asset: Quote asset (e.g., 'BTC')
            direction: Trade direction
            exchange: Exchange name

        Returns:
            PendingRebalance instance
        """
        collection = cls.collection()
        filter_query = {
            "base_asset": base_asset,
            "quote_asset": quote_asset,
            "direction": direction.value,
            "exchange": exchange,
        }

        existing = await mongo_call(lambda: collection.find_one(filter_query))
        if existing:
            return cls.model_validate(existing)

        # Create new pending rebalance
        pending = cls(
            base_asset=base_asset,
            quote_asset=quote_asset,
            direction=direction,
            exchange=exchange,
        )
        await pending.save()
        return pending

    async def save(self) -> None:
        """Save/update the pending rebalance in MongoDB."""
        self.updated_at = datetime.now(tz=UTC)
        collection = self.collection()

        filter_query = {
            "base_asset": self.base_asset,
            "quote_asset": self.quote_asset,
            "direction": self.direction.value,
            "exchange": self.exchange,
        }

        # Convert Decimals to MongoDB-compatible types (Decimal128 or int)
        data = convert_decimals_for_mongodb(self.model_dump())

        await mongo_call(lambda: collection.update_one(filter_query, {"$set": data}, upsert=True))

    def add_pending(
        self,
        qty: Decimal,
        quote_value: Decimal,
        transaction_id: str | None = None,
    ) -> None:
        """
        Add a pending amount to be converted.

        Args:
            qty: Quantity of base asset to add
            quote_value: Estimated value in quote asset
            transaction_id: Optional transaction ID for audit trail
        """
        self.pending_qty += qty
        self.pending_quote_value += quote_value
        self.transaction_count += 1
        if transaction_id:
            self.transaction_ids.append(transaction_id)
        self.updated_at = datetime.now(tz=UTC)

    def can_execute(self) -> tuple[bool, str]:
        """
        Check if accumulated amount meets thresholds for execution.

        Returns:
            tuple: (can_execute: bool, reason: str)
        """
        if self.pending_qty <= Decimal(0):
            return False, "No pending quantity"

        if self.pending_qty < self.min_qty_threshold:
            pending_qty_str = format_base_asset(self.pending_qty, self.base_asset)
            min_qty_str = format_base_asset(self.min_qty_threshold, self.base_asset)
            return (
                False,
                f"Pending qty {pending_qty_str} below minimum {min_qty_str}",
            )

        if self.pending_quote_value < self.min_notional_threshold:
            quote_value_str = format_quote_asset(self.pending_quote_value, self.quote_asset)
            min_notional_str = format_quote_asset(self.min_notional_threshold, self.quote_asset)
            return (
                False,
                f"Pending notional {quote_value_str} below minimum {min_notional_str}",
            )

        return True, "OK"

    def reset_after_execution(self, executed_qty: Decimal) -> None:
        """
        Reset pending amounts after successful execution.

        Args:
            executed_qty: Quantity that was executed
        """
        self.total_executed_qty += executed_qty
        self.execution_count += 1
        self.last_executed_at = datetime.now(tz=UTC)

        # Reset pending amounts (keep any remainder if partial fill)
        # Treat dust remainders (< 1e-3) as zero to avoid accumulating tiny amounts
        remainder = self.pending_qty - executed_qty
        if remainder >= Decimal("0.001"):
            self.pending_qty = remainder
            # Estimate remaining quote value proportionally
            if executed_qty > Decimal(0):
                ratio = remainder / (remainder + executed_qty)
                self.pending_quote_value = self.pending_quote_value * ratio
            # Keep the order list until the quantity is gone, so a leftover
            # still shows on the admin card.
        else:
            self.pending_qty = Decimal(0)
            self.pending_quote_value = Decimal(0)
            self.transaction_ids = []
            self.transaction_count = 0

    @property
    def symbol(self) -> str:
        """Get the trading pair symbol."""
        return f"{self.base_asset}{self.quote_asset}"

    @property
    def log_str(self) -> str:
        """Formatted string for logging the pending rebalance."""
        can_exec, _ = self.can_execute()
        status = "ready" if can_exec else "pending"
        qty_str = format_base_asset(self.pending_qty, self.base_asset)
        quote_str = format_quote_asset(self.pending_quote_value, self.quote_asset)
        return (
            f"PendingRebalance [{status}]: {self.direction.value} "
            f"{qty_str} (~{quote_str}) "
            f"on {self.exchange}, {self.transaction_count} txns accumulated"
        )

    @property
    def log_extra(self) -> dict:
        """Dictionary of pending rebalance details for structured logging."""
        return {
            "pending_rebalance": self.model_dump(
                by_alias=True, exclude_none=True, exclude_unset=True
            )
        }

    @property
    def notification_str(self) -> str:
        """Formatted string for user notifications (Telegram, etc.)."""
        can_exec, _ = self.can_execute()
        qty_str = format_base_asset(self.pending_qty, self.base_asset)
        quote_str = format_quote_asset(self.pending_quote_value, self.quote_asset)
        if can_exec:
            return f"🔄 Ready to {self.direction.value}: {qty_str} (~{quote_str})"
        else:
            pct_qty = (
                (self.pending_qty / self.min_qty_threshold * 100)
                if self.min_qty_threshold > 0
                else Decimal(0)
            )
            min_str = format_base_asset(self.min_qty_threshold, self.base_asset)
            return (
                f"⏳ Accumulating {self.direction.value}: "
                f"{qty_str} ({pct_qty:.0f}% of min {min_str})"
            )


class NetPosition(BaseModel):
    """
    Represents the net position after netting buy and sell sides.

    When customers convert HIVE→Lightning (sells HIVE for BTC on exchange)
    and Lightning→HIVE (buys HIVE with BTC on exchange), these can partially
    offset each other. This model captures the net position.
    """

    base_asset: str = Field(..., description="Base asset (e.g., 'HIVE')")
    quote_asset: str = Field(..., description="Quote asset (e.g., 'BTC')")
    exchange: str = Field(default="binance", description="Exchange name")

    # Raw pending amounts from each side
    sell_pending_qty: Decimal = Field(
        default=Decimal(0),
        description="Pending quantity to sell (from HIVE→Lightning conversions)",
    )
    sell_pending_notional: Decimal = Field(
        default=Decimal(0),
        description="Pending notional value for sells",
    )
    buy_pending_qty: Decimal = Field(
        default=Decimal(0),
        description="Pending quantity to buy (from Lightning→HIVE conversions)",
    )
    buy_pending_notional: Decimal = Field(
        default=Decimal(0),
        description="Pending notional value for buys",
    )

    # Net position after offsetting
    net_qty: Decimal = Field(
        default=Decimal(0),
        description="Net quantity (positive = need to sell, negative = need to buy)",
    )
    net_direction: RebalanceDirection | None = Field(
        default=None,
        description="Direction of net position (None if balanced)",
    )

    # Threshold info
    min_qty_threshold: Decimal = Field(default=Decimal(0))
    min_notional_threshold: Decimal = Field(default=Decimal(0))

    # Status
    can_execute: bool = Field(
        default=False,
        description="Whether net position meets thresholds for execution",
    )
    reason: str = Field(default="", description="Explanation of status")

    @property
    def is_balanced(self) -> bool:
        """Check if buy and sell sides are perfectly balanced."""
        return self.net_qty == Decimal(0)

    @property
    def abs_net_qty(self) -> Decimal:
        """Get absolute value of net quantity."""
        return abs(self.net_qty)


class RebalanceResult(BaseModel):
    """Result of a rebalance attempt."""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    db_client: ClassVar[AsyncCollection | None] = None

    executed: bool = Field(default=False, description="Whether a trade was executed")
    reason: str = Field(default="", description="Reason for result")
    pending_qty: Decimal = Field(default=Decimal(0), description="Current pending quantity")
    pending_notional: Decimal = Field(
        default=Decimal(0), description="Current pending notional value"
    )
    order_result: ExchangeOrderResult | None = Field(
        default=None, description="Order result if executed"
    )
    error: str | None = Field(default=None, description="Error message if failed")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))

    @property
    def log_str(self) -> str:
        """Formatted string for logging the rebalance result."""
        if self.executed and self.order_result:
            base, quote = self.order_result._get_assets()
            qty_str = format_base_asset(self.order_result.executed_qty, base)
            if self.order_result.fee_msats < Decimal(1000):
                fee_str = ""
            else:
                fee_str = f" Fee: {format_quote_asset(self.order_result.fee_original, self.order_result.fee_asset)}"
            avg_price_sats = (
                self.order_result.avg_price * Decimal(100000000)
                if self.order_result.avg_price
                else Decimal(0)
            )
            avg_price_str = f"{avg_price_sats:.0f} sats" if avg_price_sats > Decimal(0) else "N/A"
            quote_quantity_str = format_quote_asset(self.order_result.quote_qty, quote)
            return f"{ICON} Rebalance: {self.order_result.side} {qty_str} @ {avg_price_str}{fee_str} for {quote_quantity_str}"
        elif self.error:
            return f"{ICON} Rebalance failed: {self.error}"
        else:
            pending_notional_str = format_quote_asset(
                self.pending_notional,
                self.order_result.quote_asset if self.order_result else "BTC",
            )
            return (
                f"{ICON} Rebalance pending: {self.pending_qty:.3f} qty, "
                f"{pending_notional_str} notional - {self.reason}"
            )

    @property
    def ledger_description(self) -> str:
        """
        Generate a description for ledger entries based on the rebalance result.
        Used in the exchange_accounting ledger entry.

        """
        if self.executed and self.order_result:
            base, quote = self.order_result._get_assets()
            qty_str = format_base_asset(self.order_result.executed_qty, base)
            quote_str = format_quote_asset(self.order_result.quote_qty, quote)
            fee_str = (
                format_quote_asset(self.order_result.fee_original, self.order_result.fee_asset)
                if self.order_result.fee_original and self.order_result.fee_asset
                else "0"
            )
            return (
                f"{self.order_result.side:>4} "
                f"{qty_str} for {quote_str} @ {self.order_result.avg_price:.8f}, fee: {fee_str}"
            )
        return "Rebalance not executed"

    @property
    def log_extra(self) -> dict:
        """Dictionary of rebalance details for structured logging."""

        return {
            "rebalance_result": self.model_dump(
                by_alias=True, exclude_none=True, exclude_unset=True
            )
        }

        # extra = {
        #     "rebalance_result": {
        #         "executed": self.executed,
        #         "reason": self.reason,
        #         "pending_qty": str(self.pending_qty),
        #         "pending_notional": str(self.pending_notional),
        #         "error": self.error,
        #         "timestamp": self.timestamp.isoformat(),
        #     }
        # }
        # if self.order_result:
        #     extra["rebalance_result"]["order"] = self.order_result.model_dump()
        # return extra

    @property
    def notification_str(self) -> str:
        """Formatted string for user notifications (Telegram, etc.)."""
        if self.executed and self.order_result:
            base, quote = self.order_result._get_assets()
            qty_str = format_base_asset(self.order_result.executed_qty, base)
            quote_str = format_quote_asset(self.order_result.quote_qty, quote)
            return f"✅ Rebalance {self.order_result.side}: {qty_str} for {quote_str}"
        elif self.error:
            return f"❌ Rebalance error: {self.error}"
        else:
            return (
                f"⏳ Rebalance pending: {self.pending_qty:.3f} qty "
                f"({self.pending_notional:.8f} notional)"
            )

    @classmethod
    def collection(cls) -> AsyncCollection:
        """Get the MongoDB collection for rebalance results."""
        if cls.db_client is None:
            cls.db_client = InternalConfig.db["rebalance_results"]
        return cls.db_client

    async def save(self) -> None:
        """Save the rebalance result to MongoDB (only for executed trades)."""
        if not self.executed:
            return  # Only save successful executions

        collection = self.collection()
        data = convert_decimals_for_mongodb(self.model_dump())

        await mongo_call(lambda: collection.insert_one(data))


async def _log_magi_shadow(
    *,
    base_asset: str,
    quote_asset: str,
    direction: RebalanceDirection,
    qty: Decimal,
    stage: str,
    reason: str,
    min_qty: Decimal,
    min_notional: Decimal,
    transaction_id: str | None,
    exchange: str,
    binance_order: ExchangeOrderResult | None = None,
    binance_error: str | None = None,
) -> None:
    """Magi telemetry for one rebalance decision. Swallows its own failures."""
    if qty <= 0:
        return
    try:
        await log_magi_rebalance_shadow(
            base_asset=base_asset,
            quote_asset=quote_asset,
            direction=direction.value,
            qty=qty,
            stage=stage,
            reason=reason,
            min_qty=min_qty,
            min_notional=min_notional,
            transaction_id=transaction_id,
            exchange=exchange,
            binance_order=binance_order,
            binance_error=binance_error,
        )
    except Exception as exc:
        logger.warning(
            f"{ICON} Magi shadow quote failed: {exc}",
            extra={"notification": False, "magi_shadow": True, "stage": stage, "error": str(exc)},
        )


async def add_pending_rebalance(
    exchange_adapter: BaseExchangeAdapter,
    base_asset: str,
    quote_asset: str,
    direction: RebalanceDirection,
    qty: Decimal,
    transaction_id: str,
    hold: bool = False,
    net: bool = False,
) -> RebalanceResult:
    """
    Add a pending amount and attempt to execute if threshold is met.

    This is the main entry point for the rebalancing system. It:
    1. Gets or creates a PendingRebalance record
    2. Updates the exchange minimum thresholds
    3. Adds the new pending amount
    4. Checks if threshold is met and executes if so

    When ``hold`` is True the amount is saved and no order is sent.
    When ``net`` is True the saved buy and sell rows are offset and only the
    difference is traded. HIVE/BTC and DASH/BTC on Binance pass ``net`` true.

    Args:
        exchange_adapter: Exchange adapter implementing ExchangeProtocol
        base_asset: Base asset (e.g., 'HIVE')
        quote_asset: Quote asset (e.g., 'BTC')
        direction: Trade direction (SELL_BASE_FOR_QUOTE or BUY_BASE_WITH_QUOTE)
        qty: Quantity of base asset to add
        transaction_id: Transaction ID for audit trail
        hold: When True, keep the amount pending and do not trade
        net: When True, trade abs(sell - buy) instead of this side alone

    Returns:
        RebalanceResult with execution details
    """
    pending: PendingRebalance | None = None
    traded = False
    try:
        # Get or create pending rebalance record
        pending = await PendingRebalance.get_or_create(
            base_asset=base_asset,
            quote_asset=quote_asset,
            direction=direction,
            exchange=exchange_adapter.exchange_name,
        )

        # Update thresholds from exchange
        try:
            minimums = exchange_adapter.get_min_order_requirements(base_asset, quote_asset)
            pending.min_qty_threshold = minimums.min_qty
            pending.min_notional_threshold = minimums.min_notional
        except ExchangeConnectionError as e:
            logger.warning(f"{ICON} Could not update minimums from exchange: {e}")

        # Estimate quote value for the new quantity
        try:
            price = exchange_adapter.get_current_price(base_asset, quote_asset)
            quote_value = qty * price
        except ExchangeConnectionError:
            # Use a rough estimate if we can't get current price
            quote_value = Decimal(0)
            logger.warning(
                f"{ICON} Could not get price for {base_asset}/{quote_asset}, "
                f"pending quote value may be inaccurate {transaction_id}"
            )

        # Add the pending amount
        pending.add_pending(qty=qty, quote_value=quote_value, transaction_id=transaction_id)
        logger.debug(pending.log_str, extra={"notification": True, **pending.log_extra})

        if hold:
            await pending.save()
            return RebalanceResult(
                executed=False,
                reason="HELD: trading paused (hold_trades), nothing executed",
                pending_qty=pending.pending_qty,
                pending_notional=pending.pending_quote_value,
            )

        if net:
            # The new quantity has to be on the row before the net is read,
            # including when Binance rejects the order.
            await pending.save()
            result = await execute_net_rebalance(
                exchange_adapter=exchange_adapter,
                base_asset=base_asset,
                quote_asset=quote_asset,
                client_order_id=transaction_id,
            )
            if not result.executed and result.reason.startswith("Another net trade"):
                await asyncio.sleep(0.5)
                result = await execute_net_rebalance(
                    exchange_adapter=exchange_adapter,
                    base_asset=base_asset,
                    quote_asset=quote_asset,
                    client_order_id=transaction_id,
                )
            return result

        # Check if we can execute
        can_execute, reason = pending.can_execute()

        if not can_execute:
            await _log_magi_shadow(
                base_asset=pending.base_asset,
                quote_asset=pending.quote_asset,
                direction=pending.direction,
                qty=pending.pending_qty,
                stage="below_minimum",
                reason=reason,
                min_qty=pending.min_qty_threshold,
                min_notional=pending.min_notional_threshold,
                transaction_id=transaction_id,
                exchange=pending.exchange,
            )
            await pending.save()
            return RebalanceResult(
                executed=False,
                reason=reason,
                pending_qty=pending.pending_qty,
                pending_notional=pending.pending_quote_value,
            )

        order_result = await execute_rebalance_trade(
            exchange_adapter=exchange_adapter,
            pending=pending,
        )
        traded = True
        await _log_magi_shadow(
            base_asset=pending.base_asset,
            quote_asset=pending.quote_asset,
            direction=pending.direction,
            qty=pending.pending_qty,
            stage="binance_send",
            reason=reason,
            min_qty=pending.min_qty_threshold,
            min_notional=pending.min_notional_threshold,
            transaction_id=transaction_id,
            exchange=pending.exchange,
            binance_order=order_result,
        )

        # Update pending record after execution
        pending.reset_after_execution(order_result.executed_qty)
        await pending.save()

        logger.debug(order_result.log_str, extra={"notification": True, **order_result.log_extra})

        result = RebalanceResult(
            executed=True,
            reason="Trade executed successfully",
            pending_qty=pending.pending_qty,
            pending_notional=pending.pending_quote_value,
            order_result=order_result,
        )
        await result.save()

        logger.debug(result.log_str, extra={"notification": True, **result.log_extra})
        return result

    except ExchangeBelowMinimumError as e:
        logger.warning(f"{ICON} Rebalance below minimum: {e}")
        if pending is not None and not traded:
            await _log_magi_shadow(
                base_asset=pending.base_asset,
                quote_asset=pending.quote_asset,
                direction=pending.direction,
                qty=pending.pending_qty,
                stage="binance_rejected",
                reason=str(e),
                min_qty=pending.min_qty_threshold,
                min_notional=pending.min_notional_threshold,
                transaction_id=transaction_id,
                exchange=pending.exchange,
                binance_error=str(e),
            )
        return RebalanceResult(
            executed=False,
            reason=str(e),
            error=str(e),
        )
    except ExchangeConnectionError as e:
        logger.error(f"{ICON} Exchange connection error during rebalance: {e}")
        if pending is not None and not traded:
            await _log_magi_shadow(
                base_asset=pending.base_asset,
                quote_asset=pending.quote_asset,
                direction=pending.direction,
                qty=pending.pending_qty,
                stage="binance_rejected",
                reason="Exchange connection error",
                min_qty=pending.min_qty_threshold,
                min_notional=pending.min_notional_threshold,
                transaction_id=transaction_id,
                exchange=pending.exchange,
                binance_error=str(e),
            )
        return RebalanceResult(
            executed=False,
            reason="Exchange connection error",
            error=str(e),
        )
    except Exception as e:
        logger.error(f"{ICON} Unexpected error during rebalance: {e}", exc_info=True)
        if pending is not None and not traded:
            await _log_magi_shadow(
                base_asset=pending.base_asset,
                quote_asset=pending.quote_asset,
                direction=pending.direction,
                qty=pending.pending_qty,
                stage="binance_rejected",
                reason="Unexpected error",
                min_qty=pending.min_qty_threshold,
                min_notional=pending.min_notional_threshold,
                transaction_id=transaction_id,
                exchange=pending.exchange,
                binance_error=str(e),
            )
        return RebalanceResult(
            executed=False,
            reason="Unexpected error",
            error=str(e),
        )


async def execute_rebalance_trade(
    exchange_adapter: BaseExchangeAdapter,
    pending: PendingRebalance,
) -> ExchangeOrderResult:
    """
    Execute the actual trade on the exchange.

    Args:
        exchange_adapter: Exchange adapter
        pending: PendingRebalance with accumulated amount

    Returns:
        ExchangeOrderResult with trade details
    """
    # Use the last transaction_id as the client order ID for tracking
    client_order_id = pending.transaction_ids[-1] if pending.transaction_ids else None

    if pending.direction == RebalanceDirection.SELL_BASE_FOR_QUOTE:
        exchange_result = exchange_adapter.market_sell(
            base_asset=pending.base_asset,
            quote_asset=pending.quote_asset,
            quantity=pending.pending_qty,
            client_order_id=client_order_id,
        )
    else:
        exchange_result = exchange_adapter.market_buy(
            base_asset=pending.base_asset,
            quote_asset=pending.quote_asset,
            quantity=pending.pending_qty,
            client_order_id=client_order_id,
        )
    return exchange_result


async def get_pending_rebalances() -> list[PendingRebalance]:
    """
    Get all pending rebalances with non-zero amounts.

    Returns:
        List of PendingRebalance records
    """
    collection = PendingRebalance.collection()
    cursor = collection.find({"pending_qty": {"$ne": "0"}})
    results = []
    async for doc in cursor:
        results.append(PendingRebalance.model_validate(doc))
    return results


async def force_execute_pending(
    exchange_adapter: BaseExchangeAdapter,
    base_asset: str,
    quote_asset: str,
    direction: RebalanceDirection,
) -> RebalanceResult:
    """
    Force execute one side regardless of minimums.

    This stays a single-side override. It can still send while hold_trades is
    on, and it does not net the other side. Use with caution: the exchange
    rejects an order that is below its own minimum.

    Args:
        exchange_adapter: Exchange adapter
        base_asset: Base asset
        quote_asset: Quote asset
        direction: Trade direction

    Returns:
        RebalanceResult with execution details
    """
    pending = await PendingRebalance.get_or_create(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=direction,
        exchange=exchange_adapter.exchange_name,
    )

    if pending.pending_qty <= Decimal(0):
        return RebalanceResult(
            executed=False,
            reason="No pending quantity to execute",
            pending_qty=pending.pending_qty,
            pending_notional=pending.pending_quote_value,
        )

    traded = False
    try:
        order_result = await execute_rebalance_trade(
            exchange_adapter=exchange_adapter,
            pending=pending,
        )
        traded = True
        await _log_magi_shadow(
            base_asset=pending.base_asset,
            quote_asset=pending.quote_asset,
            direction=pending.direction,
            qty=pending.pending_qty,
            stage="binance_send",
            reason="Forced execution",
            min_qty=pending.min_qty_threshold,
            min_notional=pending.min_notional_threshold,
            transaction_id=pending.transaction_ids[-1] if pending.transaction_ids else None,
            exchange=pending.exchange,
            binance_order=order_result,
        )

        pending.reset_after_execution(order_result.executed_qty)
        await pending.save()

        result = RebalanceResult(
            executed=True,
            reason="Forced execution successful",
            pending_qty=pending.pending_qty,
            pending_notional=pending.pending_quote_value,
            order_result=order_result,
        )
        await result.save()
        return result
    except Exception as e:
        if not traded:
            await _log_magi_shadow(
                base_asset=pending.base_asset,
                quote_asset=pending.quote_asset,
                direction=pending.direction,
                qty=pending.pending_qty,
                stage="binance_rejected",
                reason=f"Forced execution failed: {e}",
                min_qty=pending.min_qty_threshold,
                min_notional=pending.min_notional_threshold,
                transaction_id=pending.transaction_ids[-1] if pending.transaction_ids else None,
                exchange=pending.exchange,
                binance_error=str(e),
            )
        return RebalanceResult(
            executed=False,
            reason=f"Forced execution failed: {e}",
            error=str(e),
            pending_qty=pending.pending_qty,
            pending_notional=pending.pending_quote_value,
        )


async def get_net_position(
    exchange_adapter: BaseExchangeAdapter,
    base_asset: str,
    quote_asset: str,
) -> NetPosition:
    """
    Calculate the net position by netting buy and sell pending amounts.

    This function looks up both the SELL and BUY pending rebalances for a
    trading pair and calculates the net position. If we have 100 HIVE pending
    to sell and 60 HIVE pending to buy, the net is 40 HIVE to sell.

    Args:
        exchange_adapter: Exchange adapter for getting thresholds
        base_asset: Base asset (e.g., 'HIVE')
        quote_asset: Quote asset (e.g., 'BTC')

    Returns:
        NetPosition with detailed breakdown and net calculation
    """
    exchange = exchange_adapter.exchange_name

    # Get both sell and buy pending records
    sell_pending = await PendingRebalance.get_or_create(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        exchange=exchange,
    )

    buy_pending = await PendingRebalance.get_or_create(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
        exchange=exchange,
    )

    # Get exchange minimums
    try:
        minimums = exchange_adapter.get_min_order_requirements(base_asset, quote_asset)
        min_qty = minimums.min_qty
        min_notional = minimums.min_notional
    except ExchangeConnectionError:
        min_qty = Decimal(0)
        min_notional = Decimal(0)
        logger.warning(f"{ICON} Could not get minimums for {base_asset}/{quote_asset}")

    # Calculate net position
    # Positive net_qty = need to sell (more sells than buys)
    # Negative net_qty = need to buy (more buys than sells)
    net_qty = sell_pending.pending_qty - buy_pending.pending_qty

    # Determine direction and check thresholds
    if net_qty > Decimal(0):
        net_direction = RebalanceDirection.SELL_BASE_FOR_QUOTE
        # Estimate notional for the net quantity
        try:
            price = exchange_adapter.get_current_price(base_asset, quote_asset)
            net_notional = net_qty * price
        except ExchangeConnectionError:
            net_notional = sell_pending.pending_quote_value - buy_pending.pending_quote_value
            logger.warning(
                f"{ICON} Could not get price for {base_asset}/{quote_asset}, using pending quote values"
            )
    elif net_qty < Decimal(0):
        net_direction = RebalanceDirection.BUY_BASE_WITH_QUOTE
        net_qty_abs = abs(net_qty)
        try:
            price = exchange_adapter.get_current_price(base_asset, quote_asset)
            net_notional = net_qty_abs * price
        except ExchangeConnectionError:
            net_notional = buy_pending.pending_quote_value - sell_pending.pending_quote_value
            logger.warning(
                f"{ICON} Could not get price for {base_asset}/{quote_asset}, using pending quote values"
            )
    else:
        net_direction = None
        net_notional = Decimal(0)

    # Check if we can execute the net position
    abs_net_qty = abs(net_qty)
    abs_net_notional = abs(net_notional) if net_notional else Decimal(0)

    if abs_net_qty == Decimal(0):
        can_execute = False
        reason = "Balanced: no net position to execute"
    elif abs_net_qty < min_qty:
        can_execute = False
        reason = f"Net qty {abs_net_qty} below minimum {min_qty}"
    elif abs_net_notional < min_notional:
        can_execute = False
        reason = f"Net notional {abs_net_notional:.8f} below minimum {min_notional}"
    else:
        can_execute = True
        reason = f"Ready to {net_direction.value if net_direction else 'N/A'} {abs_net_qty} {base_asset}"

    return NetPosition(
        base_asset=base_asset,
        quote_asset=quote_asset,
        exchange=exchange,
        sell_pending_qty=sell_pending.pending_qty,
        sell_pending_notional=sell_pending.pending_quote_value,
        buy_pending_qty=buy_pending.pending_qty,
        buy_pending_notional=buy_pending.pending_quote_value,
        net_qty=net_qty,
        net_direction=net_direction,
        min_qty_threshold=min_qty,
        min_notional_threshold=min_notional,
        can_execute=can_execute,
        reason=reason,
    )


def _lock_filter(base_asset: str, quote_asset: str, exchange: str) -> dict:
    return {
        "base_asset": base_asset.upper(),
        "quote_asset": quote_asset.upper(),
        "exchange": exchange,
    }


def _lock_collection():
    return InternalConfig.db[LOCK_COLLECTION]


async def _ensure_lock_index() -> None:
    global _lock_index_ready
    if _lock_index_ready:
        return
    collection = _lock_collection()
    await mongo_call(
        lambda: collection.create_index(
            [("base_asset", 1), ("quote_asset", 1), ("exchange", 1)],
            name="rebalance_pair_lock",
            unique=True,
        ),
        notify_on_error=False,
        context="rebalance lock index",
    )
    _lock_index_ready = True


def lock_block_reason(document: dict | None, now: datetime) -> str | None:
    """Why this pair cannot be claimed. None means the caller may take it."""
    if document is None:
        return None
    in_flight = document.get("in_flight")
    if in_flight:
        order_id = in_flight.get("client_order_id") or "unknown"
        return (
            f"A net order may already have been sent ({order_id}). "
            "Sending another can duplicate it."
        )
    expires_at = document.get("expires_at")
    if expires_at is not None and expires_at >= now:
        return "Another net trade is already in progress"
    return None


async def claim_rebalance_pair(
    base_asset: str,
    quote_asset: str,
    exchange: str,
    owner: str,
    *,
    replace_in_flight: bool = False,
) -> tuple[bool, str]:
    """Claim one pair so Hive and Dash processes cannot send the same net.

    ``replace_in_flight`` is only for an operator who confirmed a resend of an
    order that may already have reached Binance. It clears that marker and
    takes the lock. A live claim with no in-flight marker still refuses.
    """
    await _ensure_lock_index()
    now = datetime.now(tz=UTC)
    collection = _lock_collection()
    filt = _lock_filter(base_asset, quote_asset, exchange)
    expires_at = now + LOCK_TTL
    try:
        await mongo_call(
            lambda: collection.insert_one(
                {
                    **filt,
                    "owner": owner,
                    "expires_at": expires_at,
                    "in_flight": None,
                }
            ),
            notify_on_error=False,
            context="rebalance lock insert",
        )
        return True, ""
    except DuplicateKeyError:
        pass

    taken = await mongo_call(
        lambda: collection.find_one_and_update(
            {**filt, "in_flight": None, "expires_at": {"$lt": now}},
            {"$set": {"owner": owner, "expires_at": expires_at}},
        ),
        notify_on_error=False,
        context="rebalance lock takeover",
    )
    if taken is not None:
        return True, ""
    if replace_in_flight:
        replaced = await mongo_call(
            lambda: collection.find_one_and_update(
                {**filt, "in_flight": {"$ne": None}},
                {"$set": {"owner": owner, "expires_at": expires_at, "in_flight": None}},
            ),
            notify_on_error=False,
            context="rebalance lock resend",
        )
        if replaced is not None:
            prior = replaced.get("in_flight") or {}
            prior_id = prior.get("client_order_id") if isinstance(prior, dict) else None
            logger.warning(
                f"{ICON} Confirmed resend replaced in-flight order {prior_id or 'unknown'}",
                extra={
                    "notification": True,
                    "confirm_resend": True,
                    "prior_order_id": prior_id,
                    "base_asset": base_asset,
                    "quote_asset": quote_asset,
                    "exchange": exchange,
                },
            )
            return True, ""
    document = await mongo_call(
        lambda: collection.find_one(filt),
        notify_on_error=False,
        context="rebalance lock read",
    )
    return False, lock_block_reason(document, now) or "Another net trade is already in progress"


async def mark_rebalance_in_flight(
    base_asset: str,
    quote_asset: str,
    exchange: str,
    owner: str,
    client_order_id: str,
    direction: RebalanceDirection,
    qty: Decimal,
) -> None:
    """Record the order before Binance is called. A crash then blocks a second send."""
    collection = _lock_collection()
    result = await mongo_call(
        lambda: collection.update_one(
            {**_lock_filter(base_asset, quote_asset, exchange), "owner": owner, "in_flight": None},
            {
                "$set": {
                    "in_flight": {
                        "client_order_id": client_order_id,
                        "direction": direction.value,
                        "qty": str(qty),
                        "started_at": datetime.now(tz=UTC),
                    }
                }
            },
        ),
        notify_on_error=False,
        context="rebalance lock in-flight",
    )
    if getattr(result, "modified_count", 0) != 1:
        raise RuntimeError("Lost the rebalance lock before the order was sent")


async def clear_rebalance_in_flight(
    base_asset: str,
    quote_asset: str,
    exchange: str,
    owner: str,
) -> None:
    collection = _lock_collection()
    await mongo_call(
        lambda: collection.update_one(
            {**_lock_filter(base_asset, quote_asset, exchange), "owner": owner},
            {"$set": {"in_flight": None}},
        ),
        notify_on_error=False,
        context="rebalance lock clear",
    )


async def release_rebalance_pair(
    base_asset: str,
    quote_asset: str,
    exchange: str,
    owner: str,
) -> None:
    """Drop the claim when no order is in flight. An in-flight marker stays put."""
    collection = _lock_collection()
    now = datetime.now(tz=UTC)
    await mongo_call(
        lambda: collection.update_one(
            {
                **_lock_filter(base_asset, quote_asset, exchange),
                "owner": owner,
                "in_flight": None,
            },
            {"$set": {"owner": "", "expires_at": now}},
        ),
        notify_on_error=False,
        context="rebalance lock release",
    )


def _estimate_trade_notional(
    exchange_adapter: BaseExchangeAdapter,
    net_position: NetPosition,
    trade_qty: Decimal,
) -> Decimal:
    """Quote value of ``trade_qty``. Live price, then the heavier side's average."""
    try:
        price = Decimal(
            exchange_adapter.get_current_price(net_position.base_asset, net_position.quote_asset)
        )
    except Exception:
        price = Decimal(0)
    if price > 0:
        return trade_qty * price
    if net_position.net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE:
        side_qty = net_position.sell_pending_qty
        side_notional = net_position.sell_pending_notional
    else:
        side_qty = net_position.buy_pending_qty
        side_notional = net_position.buy_pending_notional
    if side_qty > 0 and side_notional > 0:
        return trade_qty * (side_notional / side_qty)
    return Decimal(0)


def _chunk_order_refusal(
    net_position: NetPosition,
    quantity: Decimal,
    notional: Decimal,
) -> str | None:
    """Why this chunk must not be sent. None means it can go to the exchange."""
    if (
        net_position.net_direction is None
        or quantity <= Decimal(0)
        or quantity > net_position.abs_net_qty
    ):
        return "Chunk is outside the net"
    if quantity < net_position.min_qty_threshold:
        minimum = format_base_asset(net_position.min_qty_threshold, net_position.base_asset)
        return f"Chunk qty {quantity} below minimum {minimum}"
    if (
        net_position.min_notional_threshold > 0
        and notional < net_position.min_notional_threshold
    ):
        return "Chunk notional is below the exchange minimum"
    return None


async def execute_net_rebalance(
    exchange_adapter: BaseExchangeAdapter,
    base_asset: str,
    quote_asset: str,
    client_order_id: str | None = None,
    quantity: Decimal | None = None,
    *,
    replace_in_flight: bool = False,
) -> RebalanceResult:
    """Trade abs(sell − buy), or a smaller chunk of that net.

    ``quantity`` None sends the whole net and clears the offset side.
    A smaller quantity only reduces the side that was traded. A quantity
    equal to the net still uses the full-net update.

    Claims the pair in Mongo first so two processes cannot send the same net.
    The in-flight marker is written before the order. It is cleared when the
    exchange rejects the size, and left in place if the order may have been sent.
    ``replace_in_flight`` lets a confirmed operator resend replace that marker.
    Automatic callers leave it false.
    """
    owner = uuid4().hex
    exchange = exchange_adapter.exchange_name
    claimed, block_reason = await claim_rebalance_pair(
        base_asset,
        quote_asset,
        exchange,
        owner,
        replace_in_flight=replace_in_flight,
    )
    if not claimed:
        return RebalanceResult(
            executed=False,
            reason=block_reason,
            pending_qty=Decimal(0),
            pending_notional=Decimal(0),
        )

    sent = False
    try:
        net_position = await get_net_position(
            exchange_adapter=exchange_adapter,
            base_asset=base_asset,
            quote_asset=quote_asset,
        )
        logger.debug(
            f"{ICON} Net position: sell={net_position.sell_pending_qty} "
            f"buy={net_position.buy_pending_qty} "
            f"net={net_position.net_qty} {base_asset} "
            f"direction={net_position.net_direction}"
        )

        abs_net_qty = net_position.abs_net_qty
        net_notional = abs(net_position.sell_pending_notional - net_position.buy_pending_notional)
        if quantity is None:
            if not net_position.can_execute:
                if net_position.net_direction is not None:
                    await _log_magi_shadow(
                        base_asset=base_asset,
                        quote_asset=quote_asset,
                        direction=net_position.net_direction,
                        qty=abs_net_qty,
                        stage="below_minimum",
                        reason=net_position.reason,
                        min_qty=net_position.min_qty_threshold,
                        min_notional=net_position.min_notional_threshold,
                        transaction_id=client_order_id,
                        exchange=net_position.exchange,
                    )
                return RebalanceResult(
                    executed=False,
                    reason=net_position.reason,
                    pending_qty=abs_net_qty,
                    pending_notional=net_notional,
                )
            if net_position.net_direction is None:
                return RebalanceResult(
                    executed=False,
                    reason="No net direction (balanced position)",
                    pending_qty=Decimal(0),
                    pending_notional=Decimal(0),
                )
            trade_qty = abs_net_qty
            partial = False
        else:
            chunk_notional = _estimate_trade_notional(exchange_adapter, net_position, quantity)
            refusal = _chunk_order_refusal(net_position, quantity, chunk_notional)
            if refusal is not None:
                if (
                    net_position.net_direction is not None
                    and refusal != "Chunk is outside the net"
                ):
                    await _log_magi_shadow(
                        base_asset=base_asset,
                        quote_asset=quote_asset,
                        direction=net_position.net_direction,
                        qty=quantity,
                        stage="below_minimum",
                        reason=refusal,
                        min_qty=net_position.min_qty_threshold,
                        min_notional=net_position.min_notional_threshold,
                        transaction_id=client_order_id,
                        exchange=net_position.exchange,
                    )
                return RebalanceResult(
                    executed=False,
                    reason=refusal,
                    pending_qty=abs_net_qty,
                    pending_notional=net_notional,
                )
            trade_qty = quantity
            partial = quantity < abs_net_qty

        net_direction = net_position.net_direction
        if net_direction is None:
            return RebalanceResult(
                executed=False,
                reason="No net direction (balanced position)",
                pending_qty=Decimal(0),
                pending_notional=Decimal(0),
            )
        order_id = client_order_id or f"net-{owner[:12]}"
        try:
            await mark_rebalance_in_flight(
                base_asset,
                quote_asset,
                exchange,
                owner,
                order_id,
                net_direction,
                trade_qty,
            )
        except RuntimeError as exc:
            return RebalanceResult(
                executed=False,
                reason=str(exc),
                pending_qty=abs_net_qty,
            )

        try:
            if net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE:
                order_result = exchange_adapter.market_sell(
                    base_asset=base_asset,
                    quote_asset=quote_asset,
                    quantity=trade_qty,
                    client_order_id=order_id,
                )
            else:
                order_result = exchange_adapter.market_buy(
                    base_asset=base_asset,
                    quote_asset=quote_asset,
                    quantity=trade_qty,
                    client_order_id=order_id,
                )
        except ExchangeBelowMinimumError as exc:
            await clear_rebalance_in_flight(base_asset, quote_asset, exchange, owner)
            logger.warning(f"{ICON} Net rebalance below minimum: {exc}")
            await _log_magi_shadow(
                base_asset=base_asset,
                quote_asset=quote_asset,
                direction=net_direction,
                qty=trade_qty,
                stage="binance_rejected",
                reason=str(exc),
                min_qty=net_position.min_qty_threshold,
                min_notional=net_position.min_notional_threshold,
                transaction_id=order_id,
                exchange=exchange,
                binance_error=str(exc),
            )
            return RebalanceResult(
                executed=False,
                reason=str(exc),
                error=str(exc),
                pending_qty=abs_net_qty,
            )
        except Exception as exc:
            # The marker stays. A connection error can mean the order was sent.
            if isinstance(exc, ExchangeConnectionError):
                reason = "Exchange connection error"
                logger.error(f"{ICON} Exchange connection error during net rebalance: {exc}")
            else:
                reason = "Unexpected error"
                logger.error(
                    f"{ICON} Unexpected error during net rebalance: {exc}",
                    exc_info=True,
                )
            await _log_magi_shadow(
                base_asset=base_asset,
                quote_asset=quote_asset,
                direction=net_direction,
                qty=trade_qty,
                stage="binance_rejected",
                reason=reason,
                min_qty=net_position.min_qty_threshold,
                min_notional=net_position.min_notional_threshold,
                transaction_id=order_id,
                exchange=exchange,
                binance_error=str(exc),
            )
            return RebalanceResult(
                executed=False,
                reason=reason,
                error=str(exc),
                pending_qty=abs_net_qty,
            )

        sent = True
        await _log_magi_shadow(
            base_asset=base_asset,
            quote_asset=quote_asset,
            direction=net_direction,
            qty=trade_qty,
            stage="binance_send",
            reason=net_position.reason,
            min_qty=net_position.min_qty_threshold,
            min_notional=net_position.min_notional_threshold,
            transaction_id=order_id,
            exchange=exchange,
            binance_order=order_result,
        )
        logger.info(order_result.log_str, extra={"notification": True, **order_result.log_extra})

        try:
            remainder = await _update_pending_after_net_execution(
                base_asset=base_asset,
                quote_asset=quote_asset,
                exchange=exchange,
                executed_qty=order_result.executed_qty,
                net_direction=net_direction,
                partial=partial,
            )
        except Exception as exc:
            logger.error(
                f"{ICON} Net order was sent but the pending rows were not updated: {exc}",
                exc_info=True,
            )
            return RebalanceResult(
                executed=True,
                reason="Net order was sent but the pending rows were not updated",
                error="pending_update_failed",
                pending_qty=abs_net_qty,
                order_result=order_result,
            )

        await clear_rebalance_in_flight(base_asset, quote_asset, exchange, owner)
        sent = False
        result = RebalanceResult(
            executed=True,
            reason=(
                f"Net rebalance executed: {net_direction.value} "
                f"{order_result.executed_qty} {base_asset}"
            ),
            pending_qty=remainder,
            pending_notional=Decimal(0),
            order_result=order_result,
        )
        try:
            await result.save()
        except Exception as exc:
            logger.error(f"{ICON} Net order was sent but the result was not saved: {exc}")
        return result
    finally:
        if not sent:
            try:
                await release_rebalance_pair(base_asset, quote_asset, exchange, owner)
            except Exception as exc:
                logger.warning(
                    f"{ICON} Could not release rebalance lock: {exc}",
                    extra={"notification": False},
                )


async def _update_pending_after_net_execution(
    base_asset: str,
    quote_asset: str,
    exchange: str,
    executed_qty: Decimal,
    net_direction: RebalanceDirection,
    partial: bool = False,
) -> Decimal:
    """
    Update pending records after a net execution.

    A full net clears the offset side and reduces the traded side by
    offset plus the fill. A smaller chunk only reduces the traded side
    by the fill and leaves the other side in place.

    Example: sell_pending=100, buy_pending=60, net=40 SELL
    After executing a full sell of 40:
    - buy_pending should be cleared (60 was "used" to offset)
    - sell_pending should be reduced by 100 (60 offset + 40 executed)

    After a chunk sell of 20, sell_pending is 80 and buy_pending stays 60.
    """
    sell_pending = await PendingRebalance.get_or_create(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=RebalanceDirection.SELL_BASE_FOR_QUOTE,
        exchange=exchange,
    )

    buy_pending = await PendingRebalance.get_or_create(
        base_asset=base_asset,
        quote_asset=quote_asset,
        direction=RebalanceDirection.BUY_BASE_WITH_QUOTE,
        exchange=exchange,
    )

    if partial:
        traded = (
            sell_pending
            if net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE
            else buy_pending
        )
        traded.reset_after_execution(executed_qty)
        await traded.save()
        return traded.pending_qty

    if net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE:
        # We sold the net amount
        # The buy side is completely consumed (used for offsetting)
        offset_qty = buy_pending.pending_qty
        buy_pending.pending_qty = Decimal(0)
        buy_pending.pending_quote_value = Decimal(0)
        buy_pending.transaction_ids = []
        buy_pending.transaction_count = 0

        # The sell side loses (offset + executed)
        total_consumed = offset_qty + executed_qty
        sell_pending.reset_after_execution(total_consumed)

    else:  # BUY_BASE_WITH_QUOTE
        # We bought the net amount
        # The sell side is completely consumed (used for offsetting)
        offset_qty = sell_pending.pending_qty
        sell_pending.pending_qty = Decimal(0)
        sell_pending.pending_quote_value = Decimal(0)
        sell_pending.transaction_ids = []
        sell_pending.transaction_count = 0

        # The buy side loses (offset + executed)
        total_consumed = offset_qty + executed_qty
        buy_pending.reset_after_execution(total_consumed)

    await sell_pending.save()
    await buy_pending.save()
    traded_side = (
        sell_pending if net_direction == RebalanceDirection.SELL_BASE_FOR_QUOTE else buy_pending
    )
    return traded_side.pending_qty


async def execute_dev_hive_trade(
    exchange_adapter: BaseExchangeAdapter,
    base_asset: str,
    quote_asset: str,
    side: RebalanceDirection,
    quantity: Decimal,
    client_order_id: str | None = None,
    *,
    replace_in_flight: bool = False,
) -> RebalanceResult:
    """Send one base amount in development, in the chosen direction.

    The size is not checked against the net or the exchange minimum. The
    traded pending side is reduced by the fill, and the other side stays.
    The caller must already know ``development.enabled`` is true.
    The function name is historical. HIVE and DASH both use it.
    ``replace_in_flight`` lets a confirmed operator resend replace a marker
    left by an order that may already have reached Binance.
    """
    if quantity <= Decimal(0):
        return RebalanceResult(
            executed=False,
            reason=f"{base_asset.upper()} amount must be greater than zero.",
            pending_qty=Decimal(0),
            pending_notional=Decimal(0),
        )

    owner = uuid4().hex
    exchange = exchange_adapter.exchange_name
    claimed, block_reason = await claim_rebalance_pair(
        base_asset,
        quote_asset,
        exchange,
        owner,
        replace_in_flight=replace_in_flight,
    )
    if not claimed:
        return RebalanceResult(
            executed=False,
            reason=block_reason,
            pending_qty=Decimal(0),
            pending_notional=Decimal(0),
        )

    sent = False
    order_id = client_order_id or f"dev-{owner[:12]}"
    try:
        try:
            await mark_rebalance_in_flight(
                base_asset,
                quote_asset,
                exchange,
                owner,
                order_id,
                side,
                quantity,
            )
        except RuntimeError as exc:
            return RebalanceResult(executed=False, reason=str(exc), pending_qty=quantity)

        try:
            if side == RebalanceDirection.SELL_BASE_FOR_QUOTE:
                order_result = exchange_adapter.market_sell(
                    base_asset=base_asset,
                    quote_asset=quote_asset,
                    quantity=quantity,
                    client_order_id=order_id,
                )
            else:
                order_result = exchange_adapter.market_buy(
                    base_asset=base_asset,
                    quote_asset=quote_asset,
                    quantity=quantity,
                    client_order_id=order_id,
                )
        except ExchangeBelowMinimumError as exc:
            await clear_rebalance_in_flight(base_asset, quote_asset, exchange, owner)
            logger.warning(f"{ICON} Development trade below exchange minimum: {exc}")
            return RebalanceResult(
                executed=False,
                reason=str(exc),
                error=str(exc),
                pending_qty=quantity,
            )
        except Exception as exc:
            if isinstance(exc, ExchangeConnectionError):
                reason = "Exchange connection error"
                logger.error(f"{ICON} Exchange connection error during development trade: {exc}")
            else:
                reason = "Unexpected error"
                logger.error(
                    f"{ICON} Unexpected error during development trade: {exc}",
                    exc_info=True,
                )
            return RebalanceResult(
                executed=False,
                reason=reason,
                error=str(exc),
                pending_qty=quantity,
            )

        sent = True
        logger.info(order_result.log_str, extra={"notification": True, **order_result.log_extra})
        try:
            remainder = await _update_pending_after_net_execution(
                base_asset=base_asset,
                quote_asset=quote_asset,
                exchange=exchange,
                executed_qty=order_result.executed_qty,
                net_direction=side,
                partial=True,
            )
        except Exception as exc:
            logger.error(
                f"{ICON} Development order was sent but the pending rows were not updated: {exc}",
                exc_info=True,
            )
            return RebalanceResult(
                executed=True,
                reason="Development order was sent but the pending rows were not updated",
                error="pending_update_failed",
                pending_qty=quantity,
                order_result=order_result,
            )

        await clear_rebalance_in_flight(base_asset, quote_asset, exchange, owner)
        sent = False
        result = RebalanceResult(
            executed=True,
            reason=(
                f"Development {side.value} executed: "
                f"{order_result.executed_qty} {base_asset}"
            ),
            pending_qty=remainder,
            pending_notional=Decimal(0),
            order_result=order_result,
        )
        try:
            await result.save()
        except Exception as exc:
            logger.error(f"{ICON} Development order was sent but the result was not saved: {exc}")
        return result
    finally:
        if not sent:
            try:
                await release_rebalance_pair(base_asset, quote_asset, exchange, owner)
            except Exception as exc:
                logger.warning(
                    f"{ICON} Could not release rebalance lock: {exc}",
                    extra={"notification": False},
                )

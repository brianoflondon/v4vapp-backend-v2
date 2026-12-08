"""Live exchange-hold flag.

``hold_trades`` in the config file is the boot value. Admin, db_monitor, and
dash_monitor copy it into Redis when they start, so the next restart follows
the file the operator edits. The admin switch writes Redis and does not edit
the file. Every rebalance reads this key, so a change is visible to the Hive
and Dash processes without a restart.

A missing key, or a failed Redis read, uses the config value. That keeps a
config hold in place when Redis is down.
"""

from __future__ import annotations

from v4vapp_backend_v2.config.setup import InternalConfig, logger

HOLD_ON = "1"
HOLD_OFF = "0"


def hold_redis_key() -> str:
    """Redis key for the live hold. ``"1"`` holds, ``"0"`` allows trading."""
    dbs = InternalConfig().config.dbs_config
    return f"exchange:hold_trades:{dbs.default_connection}:{dbs.default_name}"


def _active_network():
    instance = getattr(InternalConfig, "_instance", None)
    if instance is None:
        return None
    return instance.config.exchange_config.get_provider().active_network


def config_hold_trades() -> bool:
    """Config ``hold_trades`` for the default exchange's active network.

    When the config cannot be read, return True so a broken lookup does not
    start sending orders.
    """
    try:
        network = _active_network()
    except Exception as exc:
        logger.warning(
            f"Could not read hold_trades from config: {exc}",
            extra={"notification": False},
        )
        return True
    if network is None:
        return False
    return bool(getattr(network, "hold_trades", False))


def config_no_trade() -> bool:
    """Config ``no_trade`` for the default exchange's active network."""
    try:
        network = _active_network()
    except Exception as exc:
        logger.warning(
            f"Could not read no_trade from config: {exc}",
            extra={"notification": False},
        )
        return False
    if network is None:
        return False
    return bool(getattr(network, "no_trade", False))


def _decode(raw: object) -> str:
    if isinstance(raw, bytes):
        return raw.decode()
    return str(raw)


async def read_exchange_hold(fallback: bool | None = None) -> tuple[bool, str]:
    """Return ``(hold, source)``. ``source`` is ``redis`` or ``config``.

    ``"1"`` and ``"0"`` win. A missing key or a failed read uses ``fallback``,
    or the config file when ``fallback`` is omitted.
    """
    if fallback is None:
        fallback = config_hold_trades()
    try:
        raw = await InternalConfig.redis_async.get(hold_redis_key())
    except Exception as exc:
        logger.warning(
            f"Could not read the exchange hold flag, using config hold_trades={fallback}: {exc}",
            extra={"notification": False},
        )
        return bool(fallback), "config"
    if raw is None:
        return bool(fallback), "config"
    text = _decode(raw).strip()
    if text == HOLD_ON:
        return True, "redis"
    if text == HOLD_OFF:
        return False, "redis"
    return bool(fallback), "config"


async def write_exchange_hold(hold: bool) -> None:
    """Store the live flag. This does not edit the config file or send an order."""
    value = HOLD_ON if hold else HOLD_OFF
    await InternalConfig.redis_async.set(hold_redis_key(), value)


async def seed_exchange_hold_from_config() -> None:
    """Copy config ``hold_trades`` over the Redis flag.

    Called when a process starts. A restart therefore follows the file and
    does not send an order. A failed write leaves the previous flag, and
    trades fall back to config until Redis can be written.
    """
    try:
        hold = config_hold_trades()
        await write_exchange_hold(hold)
    except Exception as exc:
        logger.warning(
            "Could not copy hold_trades into Redis. "
            f"Trades will follow the config file until Redis can be written: {exc}",
            extra={"notification": False},
        )
        return
    logger.info(
        f"Exchange hold set from config hold_trades={hold}. "
        "The admin switch can change this until the next restart. The config file was not changed.",
        extra={"notification": False, "exchange_hold": hold},
    )

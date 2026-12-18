import asyncio
import time
import uuid
from contextlib import asynccontextmanager
from typing import Annotated, AsyncGenerator

from colorama import Fore, Style
from pydantic import AfterValidator
from redis.asyncio.lock import Lock as RedisLock
from redis.exceptions import LockError, LockNotOwnedError

from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.hive_models.account_name_type import AccName

LOCK_REPORTING_TIME = 10
LOOK_POLLING_SLEEP_TIME = 0.5
ICON = "🔒"

# In-process tracking of outstanding lock waiters.
# cust_id -> request_id -> {"details": str, "started": float}
_OUTSTANDING_WAITERS: dict[str, dict[str, dict[str, float | str]]] = {}
_OUTSTANDING_LOCK = asyncio.Lock()

# Per-object rate-limit for wait warnings: cust_id -> next_allowed_epoch
_NEXT_ALLOWED_WARN: dict[str, float] = {}

_REPORTER_TASK: asyncio.Task | None = None
_REPORT_INTERVAL_SEC = 15


class CustIDLockException(Exception):
    """Custom exception for CustID lock acquisition failures."""

    pass


async def _register_waiter(cust_id: str, request_id: str, details: str) -> None:
    async with _OUTSTANDING_LOCK:
        bucket = _OUTSTANDING_WAITERS.setdefault(str(cust_id), {})
        bucket[request_id] = {"details": details, "started": time.time()}
        # Initialize throttle window if not present
        _NEXT_ALLOWED_WARN.setdefault(str(cust_id), 0.0)


async def _unregister_waiter(cust_id: str, request_id: str) -> None:
    async with _OUTSTANDING_LOCK:
        bucket = _OUTSTANDING_WAITERS.get(str(cust_id))
        if bucket and request_id in bucket:
            bucket.pop(request_id, None)
            if not bucket:
                _OUTSTANDING_WAITERS.pop(str(cust_id), None)
                _NEXT_ALLOWED_WARN.pop(str(cust_id), None)


async def _snapshot_waiters() -> dict[str, list[dict[str, float | str]]]:
    async with _OUTSTANDING_LOCK:
        return {
            cid: [
                {"details": info["details"], "started": info["started"]} for info in reqs.values()
            ]
            for cid, reqs in _OUTSTANDING_WAITERS.items()
        }


async def _log_outstanding_locks() -> None:
    # Local waiters (in-process)
    snap = await _snapshot_waiters()
    if snap:
        lines = []
        for cid, items in snap.items():
            ages = [int(time.time() - float(it["started"])) for it in items]
            oldest = max(ages) if ages else 0
            # show up to 3 details
            details = [str(it["details"]) for it in items if it.get("details")]
            preview = ", ".join(details[:3]) if details else ""
            extra_count = max(len(details) - 3, 0)
            suffix = f" (+{extra_count} more)" if extra_count > 0 else ""
            lines.append(
                f"- {cid}: {len(items)} waiter(s), oldest {oldest}s"
                f"{f' | {preview}{suffix}' if preview else ''}"
            )
        logger.info(
            f"{ICON} {Fore.YELLOW}Outstanding lock waiters:{Style.RESET_ALL}",
            extra={"notification": False},
        )
        for line in lines:
            logger.info(
                f"{ICON} {line}",
                extra={"notification": False},
            )

    # Active Redis locks (cross-process visibility)
    try:
        redis = InternalConfig.redis_async
        keys = await redis.keys("lock_str:*")
        if keys:
            lines = []
            for key in keys:
                ttl_ms = await redis.pttl(key)  # -1 no expiry, -2 key does not exist
                if ttl_ms is None:
                    ttl_ms = -2
                ttl_str = (
                    "no-expiry"
                    if ttl_ms == -1
                    else (f"{ttl_ms / 1000:.0f}s" if ttl_ms >= 0 else "expired?")
                )
                lines.append(f"- {key} ttl={ttl_str}")
            logger.info(
                f"{ICON} {Fore.MAGENTA}Active Redis locks:{Style.RESET_ALL}",
                extra={"notification": False, "error_code_clear": "redis_locks"},
            )
            for line in lines:
                logger.info(line, extra={"notification": False})

        # else:
        #     logger.debug(f"{ICON} No active Redis locks.", extra={"notification": False})
    except Exception as e:
        logger.warning(
            f"{ICON} Failed to list Redis locks: {e}",
            extra={"notification": True, "error_code": "redis_error", "error": str(e)},
        )


async def _reporter_loop() -> None:
    while True:
        try:
            await asyncio.sleep(_REPORT_INTERVAL_SEC)
            await _log_outstanding_locks()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"{ICON} Lock reporter error: {e}", extra={"notification": False})


def start_lock_reporter() -> None:
    """Start the periodic reporter if not already started."""
    global _REPORTER_TASK
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop; caller can start later
        return
    if _REPORTER_TASK is None or _REPORTER_TASK.done():
        _REPORTER_TASK = loop.create_task(_reporter_loop(), name="lock-str-reporter")


def lock_key(cust_id: str) -> str:
    return f"lock_str:{cust_id}"


# Compare-and-delete. A plain DEL after GET can remove a lock that replaced ours.
_DELETE_IF_TOKEN = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
end
return 0
"""


async def _drop_abandoned_token(redis, key: str, token: str) -> None:
    """Delete ``key`` only when its value is still this attempt's token.

    ``Lock.acquire()`` can store the token and then be cancelled before Python
    remembers it. The next attempt has a different token, ``SET NX`` fails, and
    a key with no TTL stays forever. Deleting any other value would unlock a
    holder that still owns the lock.
    """
    token_bytes = token.encode()
    eval_cmd = getattr(redis, "eval", None)
    if eval_cmd is not None:
        try:
            await eval_cmd(_DELETE_IF_TOKEN, 1, key, token_bytes)
            return
        except Exception as e:
            logger.debug(
                f"{ICON} Compare-delete failed for abandoned lock {key}: {e}",
                extra={"notification": False},
            )
    try:
        stored = await redis.get(key)
        if stored == token or stored == token_bytes:
            await redis.delete(key)
    except Exception as e:
        logger.debug(
            f"{ICON} Failed to drop abandoned lock token for {key}: {e}",
            extra={"notification": False},
        )


class LockStr(AccName):
    """
    Customer ID class with simplified locking functionality.

    This class provides both context manager and manual methods for acquiring and
    releasing locks on object IDs using Redis. It extends str to allow using
    the object ID string directly.

    Redis lock value note:
    The Redis key value for each lock (for example a 32-char hex string) is an
    ownership token generated by redis-py. It identifies the lock owner instance
    so only that owner can safely release or extend the lock.
    """

    @property
    def lock_key(self) -> str:
        return f"lock_str:{self}"

    async def acquire_lock(
        self,
        timeout: int | None = None,
        blocking_timeout: int | None = 60,
        request_details: str = "",
    ) -> bool:
        """
        Acquire a lock for this object ID.

        Args:
            timeout: Maximum life for the lock in seconds (None for no expiry)
            blocking_timeout: How long to wait before giving up (None waits indefinitely)
            request_details: Context string describing why the lock is requested.

        Notes:
            redis.asyncio.lock.Lock stores an owner token as the Redis value.
            Release and extend scripts allow only that token to change the key.

            ``timeout`` is the lock TTL in seconds, passed through to RedisLock.
            ``None`` leaves the key with no expiry. db_monitor keeps that on
            purpose: ``process_op`` can run longer than any safe TTL.

            ``blocking_timeout`` is how long this caller waits before giving up.
            ``None`` waits until the lock is acquired. Give-up raises
            CustIDLockException.

            The wait logs "Still waiting" every LOCK_REPORTING_TIME seconds.
            That log waits beside the in-flight ``Lock.acquire()`` and does not
            cancel it. Cancelling after Redis has accepted ``SET NX`` drops the
            only copy of the owner token. With no TTL the key then blocks every
            later attempt. Give-up is the one path that cancels, and it deletes
            the key only when the value is still this attempt's token.

        Returns:
            bool: True if lock was acquired successfully
        """
        # Ensure periodic reporter is running
        start_lock_reporter()

        redis_instance = InternalConfig.redis_async

        # Track this waiter (multiple per cust_id supported)
        request_id = f"{uuid.uuid4()}"
        # Known up front so a cancelled acquire can recognise its own Redis value.
        token = uuid.uuid4().hex
        acquired_ok = False
        acquire_task: asyncio.Task | None = None

        try:
            await _register_waiter(str(self), request_id, request_details or "")
            # blocking_timeout stays with this wrapper. Passing it into RedisLock
            # would let acquire() return while a second attempt minted a new token.
            lock = RedisLock(
                redis_instance,
                name=self.lock_key,
                timeout=timeout,
                sleep=LOOK_POLLING_SLEEP_TIME,
                blocking=True,
                blocking_timeout=None,
            )

            start_time = time.time()
            # One acquire for the whole wait. A fresh Lock.acquire() call mints
            # a new token, so retrying after a cancel cannot release the key the
            # cancelled attempt already stored.
            acquire_task = asyncio.create_task(
                lock.acquire(token=token),
                name=f"lock-str-acquire-{self}",
            )

            while True:
                elapsed = time.time() - start_time
                if blocking_timeout is not None and elapsed >= blocking_timeout:
                    raise CustIDLockException(
                        f"Failed to acquire lock for {self} after {blocking_timeout} seconds"
                    )

                remaining = None if blocking_timeout is None else blocking_timeout - elapsed
                slice_timeout = (
                    LOCK_REPORTING_TIME
                    if remaining is None
                    else min(LOCK_REPORTING_TIME, remaining)
                )
                done, _pending = await asyncio.wait({acquire_task}, timeout=slice_timeout)
                if acquire_task not in done:
                    # Per-object deduped wait warning. The acquire task keeps running.
                    should_log, _preview, oldest = await LockStr._should_log_wait(str(self))
                    if should_log:
                        logger.warning(
                            f"{ICON} Still waiting for lock on object {self} after {oldest}s...",
                            extra={"notification": False},
                        )
                        snap = await _snapshot_waiters()
                        waiters = snap.get(str(self), [])
                        for w in waiters:
                            details = str(w.get("details") or "").strip()
                            if details:
                                logger.warning(
                                    f"request: {details}",
                                    extra={"notification": False},
                                )
                    continue

                if acquire_task.cancelled():
                    raise asyncio.CancelledError()
                acquire_error = acquire_task.exception()
                if acquire_error is not None:
                    raise CustIDLockException(
                        f"{ICON} Error acquiring lock for {self}: {acquire_error}"
                    )

                if acquire_task.result():
                    await _unregister_waiter(str(self), request_id)
                    logger.debug(f"{ICON} Lock acquired for object {self}")
                    logger.debug(f"{ICON} {request_details if request_details else ''}")
                    # Set only after the wait state is cleared. If this attempt
                    # still raises, finally drops the token instead of leaving it.
                    acquired_ok = True
                    return True

                if blocking_timeout is not None and (time.time() - start_time) >= blocking_timeout:
                    raise CustIDLockException(
                        f"Failed to acquire lock for {self} after {blocking_timeout} seconds"
                    )
                await asyncio.sleep(LOOK_POLLING_SLEEP_TIME)
                acquire_task = asyncio.create_task(
                    lock.acquire(token=token),
                    name=f"lock-str-acquire-{self}",
                )

        except Exception as e:
            logger.error(f"{ICON} Error setting up lock for {self}: {e}")
            raise CustIDLockException(f"{ICON} Error setting up lock: {e}")
        finally:
            if not acquired_ok:
                await _unregister_waiter(str(self), request_id)
                if acquire_task is not None and not acquire_task.done():
                    acquire_task.cancel()
                    try:
                        await acquire_task
                    except asyncio.CancelledError:
                        pass
                    except Exception as e:
                        logger.debug(
                            f"{ICON} Acquire attempt for {self} ended during give-up: {e}",
                            extra={"notification": False},
                        )
                if acquire_task is not None:
                    await _drop_abandoned_token(redis_instance, self.lock_key, token)

    @staticmethod
    async def release_lock(cust_id: str) -> bool:
        """
        Release a lock for a object ID.

        Args:
            cust_id: Customer ID string

        Returns:
            bool: True if lock was released successfully
        """
        redis_instance = InternalConfig.redis_async
        try:
            lock = RedisLock(redis_instance, name=f"lock_str:{cust_id}", timeout=None)
        except Exception as e:
            logger.error(f"{ICON} Error creating lock for release {cust_id}: {e}")
            return False

        try:
            await lock.release()
            logger.debug(f"{ICON} Lock released for {cust_id}")
            return True
        except LockNotOwnedError:
            logger.warning(f"{ICON} Lock for {cust_id} was not owned by this process")
            return False
        except LockError as e:
            # Older/newer redis implementations may vary the exception text. Treat
            # errors that indicate the lock is not owned or already released as
            # a successful release after cleaning up the key.
            msg = str(e).lower()
            key = f"lock_str:{cust_id}"
            if any(
                sub in msg
                for sub in (
                    "cannot release an unlocked lock",
                    "not owned",
                    "already unlocked",
                    "not owned by this process",
                )
            ):
                try:
                    await redis_instance.delete(key)
                    logger.debug(f"{ICON} Release already expired or not-owned lock for {cust_id}")
                except Exception:
                    logger.debug(f"{ICON} Failed to delete lock key for {cust_id} after LockError")
                return True
            else:
                logger.error(f"{ICON} Lock error for {cust_id}: {e}")
            return False
        except Exception as e:
            logger.error(f"{ICON} Error releasing lock for {cust_id}: {e}")
            return False

    @staticmethod
    async def check_lock_exists(cust_id: str) -> bool:
        """
        Check if a lock exists for a object ID.
        """
        redis_instance = InternalConfig.redis_async
        try:
            exists = await redis_instance.exists(lock_key(cust_id))
            return bool(exists)
        except Exception as e:
            logger.error(f"{ICON} Error checking lock existence for {cust_id}: {e}")
            return False

    @staticmethod
    async def clear_all_locks() -> None:
        """
        Clear all locks in Redis. Intended for testing.
        """
        redis_instance = InternalConfig.redis_async
        try:
            keys = await redis_instance.keys("lock_str:*")
            if keys:
                await redis_instance.delete(*keys)
                logger.info(f"{ICON} All object ID locks cleared.")
            else:
                logger.info(f"{ICON} No object ID locks found to clear.")
        except Exception as e:
            logger.error(f"{ICON} Error clearing all locks: {e}")

    @staticmethod
    async def any_locks_open() -> bool:
        redis_instance = InternalConfig.redis_async
        try:
            keys = await redis_instance.keys("lock_str:*")
            return len(keys) > 0
        except Exception as e:
            logger.error(f"Error checking for open locks: {e}")
            return False

    @asynccontextmanager
    async def locked(
        self,
        timeout: int | None = None,
        blocking_timeout: int | None = 60,
        request_details: str = "",
    ) -> AsyncGenerator[None, None]:
        """
        Async context manager for acquiring and releasing a lock.

        Usage:
            async with LockStr("object_id").locked(
                request_details="processing object_id"
            ):
                # critical section with lock held
                ...

        Args:
            timeout: Maximum life for the lock in seconds (None for no expiry)
            blocking_timeout: How long to wait before giving up (None waits indefinitely)
            request_details: Context string describing why the lock is requested.

        Raises:
            CustIDLockException: If the lock could not be acquired within the blocking timeout



        """
        acquired = False
        try:
            acquired = await self.acquire_lock(
                timeout=timeout,
                blocking_timeout=blocking_timeout,
                request_details=request_details,
            )
            yield
        finally:
            if acquired:
                await LockStr.release_lock(self)

    @staticmethod
    async def _should_log_wait(cust_id: str) -> tuple[bool, str, int]:
        """
        Return (should_log, preview_details, oldest_age_s) for a given object id,
        enforcing a single log per LOCK_REPORTING_TIME across all waiters.
        """
        now = time.time()
        async with _OUTSTANDING_LOCK:
            next_allowed = _NEXT_ALLOWED_WARN.get(cust_id, 0.0)
            if now < next_allowed:
                return False, "", 0
            _NEXT_ALLOWED_WARN[cust_id] = now + LOCK_REPORTING_TIME

            reqs = list(_OUTSTANDING_WAITERS.get(cust_id, {}).values())
            ages = [int(now - float(it["started"])) for it in reqs]
            oldest = max(ages) if ages else 0
            details = [str(it.get("details") or "") for it in reqs if it.get("details")]
            preview = ", ".join(details[:3]) if details else ""
            if len(details) > 3:
                preview += f" (+{len(details) - 3} more)"
            return True, preview, oldest


# Annotated type with validator to cast to CustID
CustIDType = Annotated[str, AfterValidator(lambda x: LockStr(x))]

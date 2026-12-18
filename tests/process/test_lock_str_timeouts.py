import asyncio
import importlib.machinery
import importlib.util
import types
from typing import cast

import pytest


def _import_lock_module_fresh() -> types.ModuleType:
    """Load a fresh lock_str module so tests exercise the real implementation."""
    spec = importlib.util.spec_from_file_location(
        "lock_str_real_timeouts",
        "src/v4vapp_backend_v2/process/lock_str_class.py",
    )
    if spec is None or spec.loader is None:
        raise AssertionError("Unable to import lock_str_class.py for timeout tests")
    spec = cast(importlib.machinery.ModuleSpec, spec)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeRedisLock:
    """In-memory stand-in for redis.asyncio.lock.Lock with TTL support."""

    _LOCKS: dict[str, dict[str, float | None]] = {}

    def __init__(
        self,
        _redis,
        name: str,
        timeout: int | float | None = None,
        sleep: float = 0.01,
        blocking: bool = True,
        blocking_timeout: int | float | None = None,
    ) -> None:
        self.name = name
        self.timeout = timeout
        self.sleep = sleep
        self.blocking = blocking
        self.blocking_timeout = blocking_timeout

    @classmethod
    def clear(cls) -> None:
        cls._LOCKS.clear()

    @classmethod
    def _purge_if_expired(cls, name: str) -> None:
        lock_info = cls._LOCKS.get(name)
        if not lock_info:
            return
        expires_at = cast(float | None, lock_info.get("expires_at"))
        if expires_at is not None and asyncio.get_running_loop().time() >= float(expires_at):
            cls._LOCKS.pop(name, None)

    async def acquire(self, **_kwargs):
        while True:
            self._purge_if_expired(self.name)
            if self.name not in self._LOCKS:
                expires_at = None
                if self.timeout is not None:
                    expires_at = asyncio.get_running_loop().time() + float(self.timeout)
                self._LOCKS[self.name] = {
                    "expires_at": expires_at,
                }
                return True
            if not self.blocking:
                return False
            await asyncio.sleep(self.sleep)

    async def release(self):
        self._LOCKS.pop(self.name, None)


class _FalseOnAcquireRedisLock:
    def __init__(
        self,
        _redis,
        name: str,
        timeout: int | float | None = None,
        sleep: float = 0.01,
        blocking: bool = True,
        blocking_timeout: int | float | None = None,
    ) -> None:
        self.name = name
        self.timeout = timeout
        self.sleep = sleep
        self.blocking = blocking
        self.blocking_timeout = blocking_timeout

    async def acquire(self, **_kwargs):
        await asyncio.sleep(self.sleep)
        return False

    async def release(self):
        return None


class _MemoryRedis:
    """Minimal async Redis so a cancelled acquire can be checked by get and delete."""

    def __init__(self) -> None:
        self.values: dict[str, bytes | str] = {}

    async def get(self, key: str):
        return self.values.get(key)

    async def set(self, key: str, value: bytes | str):
        self.values[key] = value

    async def delete(self, key: str):
        self.values.pop(key, None)


class _SlowAcquireRedisLock:
    """Acquire takes longer than the reporting interval, then stores its token."""

    calls = 0
    delay = 0.06

    def __init__(
        self,
        redis,
        name: str,
        timeout: float | None = None,
        sleep: float = 0.01,
        blocking: bool = True,
        blocking_timeout: float | None = None,
    ) -> None:
        self.redis = redis
        self.name = name
        self.timeout = timeout
        self.sleep = sleep
        self.blocking = blocking
        self.blocking_timeout = blocking_timeout

    async def acquire(self, token=None, **_kwargs):
        type(self).calls += 1
        await asyncio.sleep(type(self).delay)
        if token is not None:
            await self.redis.set(self.name, token)
        return True

    async def release(self):
        return None


class _HangAfterSetRedisLock:
    """SET NX the token, then wait until the acquire task is cancelled."""

    def __init__(
        self,
        redis,
        name: str,
        timeout: float | None = None,
        sleep: float = 0.01,
        blocking: bool = True,
        blocking_timeout: float | None = None,
    ) -> None:
        self.redis = redis
        self.name = name
        self.timeout = timeout
        self.sleep = sleep
        self.blocking = blocking
        self.blocking_timeout = blocking_timeout

    async def acquire(self, token=None, **_kwargs):
        current = await self.redis.get(self.name)
        if current is None and token is not None:
            await self.redis.set(self.name, token)
        await asyncio.Event().wait()

    async def release(self):
        return None


@pytest.mark.asyncio
async def test_acquire_lock_respects_blocking_timeout(monkeypatch: pytest.MonkeyPatch):
    mod = _import_lock_module_fresh()
    _FakeRedisLock.clear()

    # Keep tests deterministic and avoid creating background reporter tasks.
    monkeypatch.setattr(mod, "RedisLock", _FakeRedisLock)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = object()

    lock_name = mod.LockStr("timeout_blocking")

    acquired = await lock_name.acquire_lock(timeout=None, blocking_timeout=0.2)
    assert acquired is True

    with pytest.raises(mod.CustIDLockException, match="Failed to acquire lock"):
        await lock_name.acquire_lock(timeout=None, blocking_timeout=0.1)


@pytest.mark.asyncio
async def test_acquire_lock_raises_when_lock_acquire_returns_false(
    monkeypatch: pytest.MonkeyPatch,
):
    mod = _import_lock_module_fresh()

    monkeypatch.setattr(mod, "RedisLock", _FalseOnAcquireRedisLock)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = object()

    lock_name = mod.LockStr("timeout_false")
    with pytest.raises(mod.CustIDLockException, match="Failed to acquire lock"):
        await lock_name.acquire_lock(timeout=None, blocking_timeout=0.1)


@pytest.mark.asyncio
async def test_acquire_lock_respects_lock_timeout_ttl(monkeypatch: pytest.MonkeyPatch):
    mod = _import_lock_module_fresh()
    _FakeRedisLock.clear()

    monkeypatch.setattr(mod, "RedisLock", _FakeRedisLock)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = object()

    lock_name = mod.LockStr("timeout_ttl")

    first_acquired = await lock_name.acquire_lock(timeout=0.05, blocking_timeout=0.2)
    assert first_acquired is True

    # Wait past TTL; next acquire should succeed even without explicit release.
    await asyncio.sleep(0.08)

    second_acquired = await lock_name.acquire_lock(timeout=0.05, blocking_timeout=0.2)
    assert second_acquired is True


@pytest.mark.asyncio
async def test_reporting_interval_keeps_in_flight_acquire(monkeypatch: pytest.MonkeyPatch):
    """A slow acquire must finish on the same attempt that passes the reporting interval.

    The old wait_for loop cancelled that attempt every LOCK_REPORTING_TIME. If Redis
    had already stored the token, the next attempt could not release it.
    """
    mod = _import_lock_module_fresh()
    _SlowAcquireRedisLock.calls = 0
    redis = _MemoryRedis()

    monkeypatch.setattr(mod, "RedisLock", _SlowAcquireRedisLock)
    monkeypatch.setattr(mod, "LOCK_REPORTING_TIME", 0.02)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = redis

    lock_name = mod.LockStr("reporting_keeps_acquire")
    acquired = await asyncio.wait_for(
        lock_name.acquire_lock(timeout=None, blocking_timeout=None),
        timeout=0.5,
    )

    assert acquired is True
    assert _SlowAcquireRedisLock.calls == 1
    assert redis.values.get(lock_name.lock_key) is not None


@pytest.mark.asyncio
async def test_blocking_timeout_drops_token_from_cancelled_acquire(
    monkeypatch: pytest.MonkeyPatch,
):
    mod = _import_lock_module_fresh()
    redis = _MemoryRedis()

    monkeypatch.setattr(mod, "RedisLock", _HangAfterSetRedisLock)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = redis

    lock_name = mod.LockStr("cancel_drops_token")
    with pytest.raises(mod.CustIDLockException, match="Failed to acquire lock"):
        await lock_name.acquire_lock(timeout=None, blocking_timeout=0.05)

    assert redis.values.get(lock_name.lock_key) is None


@pytest.mark.asyncio
async def test_blocking_timeout_leaves_another_owners_lock(monkeypatch: pytest.MonkeyPatch):
    mod = _import_lock_module_fresh()
    redis = _MemoryRedis()
    key = "lock_str:other_owner"
    redis.values[key] = "holder-token"

    monkeypatch.setattr(mod, "RedisLock", _HangAfterSetRedisLock)
    monkeypatch.setattr(mod, "start_lock_reporter", lambda: None)
    mod.InternalConfig.redis_async = redis

    lock_name = mod.LockStr("other_owner")
    with pytest.raises(mod.CustIDLockException, match="Failed to acquire lock"):
        await lock_name.acquire_lock(timeout=None, blocking_timeout=0.05)

    assert redis.values[key] == "holder-token"

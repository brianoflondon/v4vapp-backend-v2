"""
Async Hive operation streaming.

Wraps Nectar's synchronous ``Blockchain.stream`` with async iteration and
resumes after failures.

Critical design notes (learned the hard way):

- Nectar defaults (timeout=60s, num_retries=100) can block a single RPC for
  tens of minutes. Streaming always uses fail-fast Hive settings.
- ``asyncio.wait_for`` does **not** cancel a worker thread already inside
  ``next()``. Abandoned workers keep retrying; recovery must **not** call
  ``rpc.next()`` on that same client (shared session / pool contention).
- Always **rebuild** a fresh Hive client on recovery instead of rotating the
  poisoned one.
- Use **one** Hive client for both real and virtual ops. Virtual ops are
  fetched **sequentially** between real-op events (same pattern as the stable
  pre-dual-client design). A second permanent client + per-block stream was
  the main overnight EMFILE (Errno 24) amplifier in production.
- Far behind head, those per-block virtual reads go through
  ``account_history_api.enum_virtual_ops`` (one range per window, every
  virtual op). The first blocks of each window must match
  ``get_ops_in_block`` or the stream drops back to the per-block path.
  Near head always uses that path. Both paths count every virtual op into
  ``op_in_trx`` before keeping the tracked types. That count is part of
  ``group_id``.
- All recovery RPCs run via ``asyncio.to_thread`` with a hard asyncio budget.
- Virtual ops of block N are read when block N+2 arrives. A real-stream jump
  (the skipped block had no tracked real op) must also read the block just
  left, or a same-block fill there is never seen.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from nectar.blockchain import Blockchain
from nectar.exceptions import NectarException
from nectar.hive import Hive
from nectarapi.exceptions import NumRetriesReached, UnhandledRPCError, WorkingNodeMissing

from v4vapp_backend_v2.actions.tracked_models import TrackedBaseModel
from v4vapp_backend_v2.config.setup import logger
from v4vapp_backend_v2.helpers.async_wrapper import sync_to_async_iterable
from v4vapp_backend_v2.hive.hive_extras import (
    close_hive_client,
    get_blockchain_instance,
    make_stream_hive,
)
from v4vapp_backend_v2.hive_models.custom_json_data import custom_json_test_data
from v4vapp_backend_v2.hive_models.op_all import OpAny, op_any_or_base
from v4vapp_backend_v2.hive_models.op_base import OP_TRACKED, OpBase, op_realm
from v4vapp_backend_v2.hive_models.op_base_counters import OpInTrxCounter
from v4vapp_backend_v2.hive_models.virtual_ops_range import (
    VIRTUAL_WINDOW_BLOCKS,
    VirtualOpRangeFetcher,
)

ICON = "🔗"

# Hive blocks ~3s; filtered streams can be quiet for several blocks.
STREAM_TIMEOUT_SECONDS = 15
# Budget for one-block virtual-ops interleave on the *same* client (sequential).
VIRTUAL_OPS_TIMEOUT_SECONDS = 12
# After virtual-ops timeout, skip virtual fetch for this many blocks (protect live stream).
VIRTUAL_OPS_SKIP_BLOCKS = 20
# Hard budget for any single sync Nectar call run in a worker thread.
SYNC_RPC_BUDGET_SECONDS = 25
MAX_RESTART_BACKOFF_SECONDS = 8
# Minimum seconds between full Hive rebuilds (rate-limit client churn / FD pressure).
MIN_REBUILD_INTERVAL_SECONDS = 20
# Catch-up only: far-behind scans may use batched get_block_range when the node
# supports it. Live / near-head always uses max_batch_size=None.
CATCHUP_BATCH_SIZE = 50
CATCHUP_NEAR_HEAD_BLOCKS = 50
# Refresh head while approaching the live window so a stale head does not
# keep the filtered range path on after the chain has caught up.
HEAD_CACHE_REFRESH_SECONDS = 20
QUOTE_REFRESH_MIN_INTERVAL_SECONDS = 30


def counted_virtual_op(counter: OpInTrxCounter, op: OpBase, op_names: list[str]) -> OpBase | None:
    """Assign ``op_in_trx`` and return the op when the monitor stores it.

    Call this for every virtual op in the block, including types that are
    not in ``op_names``. For virtual ops the counter is the 1-based count of
    ops seen so far in this block with the same ``trx_id``. ``group_id`` is
    ``{block}_{trx_id}_{op_in_trx}_{realm}``, and ``save()`` upserts on that
    key. Skipping an untracked op here makes catch-up and the per-block
    stream write two hive_ops rows for one operation.
    """
    counter.op_in_trx_inc(op)
    if op.op_type in op_names:
        return op
    return None


def virtual_blocks_to_fetch(last_block: int, new_block: int) -> range:
    """Block numbers whose virtual ops to read when the real stream moves.

    A one-block step from A to A+1 fetches A-1. Virtual ops of block N are
    therefore read when block N+2 arrives. That lag is unchanged.

    A jump from A to B (B > A+1) means one or more blocks had no tracked real
    op. Also fetch A through B-2. The block just left is where a same-block
    fill lives, and a single fetch of A-1 never comes back for it.
    """
    if new_block <= last_block:
        return range(0)
    start = max(1, last_block - 1)
    # Exclusive end. Last included block is new_block - 2.
    end = new_block - 1
    if end <= start:
        return range(0)
    return range(start, end)


def _is_rate_limit_error(error: BaseException) -> bool:
    text = str(error)
    return "429" in text or "Too Many Requests" in text


def _is_batch_not_supported_error(error: BaseException) -> bool:
    text = str(error).lower()
    return (
        "batched calls" in text
        or "batchedcallsnotsupported" in type(error).__name__.lower()
        or "does not support batch" in text
    )


def _rpc_url(hive: Hive | None) -> str:
    if hive is None:
        return "No RPC"
    rpc = getattr(hive, "rpc", None)
    if rpc is None:
        return "No RPC"
    return str(rpc.url)


def _hive_keys(hive: Hive | None) -> Any:
    if hive is None:
        return None
    return getattr(hive, "keys", None) or None


def _rebuild_hive_client(hive: Hive | None) -> tuple[Hive, Blockchain]:
    """
    Build a fresh fail-fast Hive client, abandoning any poisoned pool/session.

    Preserves memo keys from the previous client when available.
    Always closes the old client first so httpx pools / NodePoolMonitor threads
    are not leaked (production symptom: EMFILE on status API port 6001).
    """
    keys = _hive_keys(hive)
    close_hive_client(hive)
    new_hive = make_stream_hive(keys=keys)
    blockchain = get_blockchain_instance(hive_instance=new_hive)
    OpBase.hive_inst = new_hive
    return new_hive, blockchain


def _ensure_stream_hive(hive: Hive | None) -> Hive:
    """Use fail-fast settings; rebuild if caller passed a default (slow) client."""
    if hive is None:
        return make_stream_hive()
    timeout = getattr(getattr(hive, "rpc", None), "timeout", None)
    try:
        if timeout is not None and float(timeout) <= 20:
            return hive
        if timeout is None:
            return hive
    except (TypeError, ValueError):
        return hive
    logger.info(
        f"{ICON} Replacing Hive client (timeout={timeout}) with fail-fast stream settings",
        extra={"notification": False},
    )
    return make_stream_hive(keys=_hive_keys(hive))


async def _run_sync[T](
    fn: Callable[..., T],
    *args: Any,
    timeout: float = SYNC_RPC_BUDGET_SECONDS,
    label: str = "rpc",
    **kwargs: Any,
) -> T:
    """Run a blocking Nectar call off the event loop with a hard timeout."""

    def _call() -> T:
        return fn(*args, **kwargs)

    try:
        return await asyncio.wait_for(asyncio.to_thread(_call), timeout=timeout)
    except TimeoutError as e:
        logger.warning(
            f"{ICON} Sync {label} timed out after {timeout:.0f}s "
            f"(Nectar may still be retrying in a worker thread — client will be discarded)",
            extra={"notification": False, "error_code": "stream_restart"},
        )
        raise TimeoutError(f"{label} timed out after {timeout:.0f}s") from e


class SwitchToLiveStream(Exception):
    """Reserved for callers that want to force a live-mode restart."""


async def stream_ops_async(
    start: int = 0,
    stop: int | None = None,
    stop_now: bool = False,
    look_back: timedelta | None = None,
    hive: Hive | None = None,
    opNames: list[str] = OP_TRACKED,
    filter_custom_json: bool = True,
) -> AsyncGenerator[OpAny, None]:
    """
    Async generator of Hive operations from Nectar's ``Blockchain.stream``.

    Failover strategy:
      1. On any stream idle/error, **discard** the Hive client and rebuild fresh
         (rate-limited). Do not call ``rpc.next()`` on a poisoned client.
      2. Resume from the last successfully processed block number.
      3. Virtual ops are interleaved on the **same** client, sequentially between
         real ops (no second permanent Hive).

    Args:
        filter_custom_json: When True (default), drop ``custom_json`` ops that
            ``custom_json_test_data`` does not model. That includes unknown ids
            and ``vsc.call`` ops that are not transfers to or from the active
            server. Other op types (transfer, producer_reward, …) are never
            filtered by this flag. When False, all ``custom_json`` events are
            passed through to model validation.
    """
    hive = _ensure_stream_hive(hive)
    blockchain = get_blockchain_instance(hive_instance=hive)
    OpBase.hive_inst = hive

    if opNames:
        op_realms = [op_realm(op_type) for op_type in opNames]
        only_virtual_ops = all(realm == "virtual" for realm in op_realms)
    else:
        only_virtual_ops = False

    try:
        current_block = await _run_sync(
            blockchain.get_current_block_num, label="get_current_block_num"
        )
    except Exception as e:  # noqa: BLE001 — any Nectar/transport failure → rebuild
        logger.warning(
            f"{ICON} get_current_block_num failed at stream start: {e}; rebuilding client",
            extra={"notification": False, "error": e, "error_code": "stream_restart"},
        )
        hive, blockchain = await _run_sync(_rebuild_hive_client, hive, label="rebuild_hive_client")
        current_block = await _run_sync(
            blockchain.get_current_block_num, label="get_current_block_num"
        )

    time_now = datetime.now(tz=UTC)
    start_time = time_now

    if look_back:
        start_time = time_now - look_back
        try:
            start_block = await _run_sync(
                blockchain.get_estimated_block_num,
                start_time,
                label="get_estimated_block_num",
            )
        except Exception as e:  # noqa: BLE001 — fall back to time/3 estimate
            start_block = current_block - int(look_back.total_seconds() / 3)
            logger.warning(
                f"{ICON} Error getting start block from time {start_time}; "
                f"using estimate {start_block:,}: {e}"
            )
    else:
        start_block = start or current_block

    if stop_now:
        stop_block = current_block
    else:
        stop_block = stop if stop is not None else (2**31) - 1

    last_block = start_block or 1
    restart_count = 0
    batch_disabled = False
    last_quote_refresh_at: datetime | None = None
    last_rebuild_at: datetime | None = None
    finite_stop = stop is not None or stop_now
    stream_ended_cleanly = False
    # After virtual-ops trouble, skip virtual fetch for a few blocks.
    virtual_ops_skip_until_block = 0
    head_cache = current_block
    head_cache_at = time_now
    virtual_fetcher = VirtualOpRangeFetcher(op_names=list(opNames))

    async def maybe_refresh_quote() -> None:
        nonlocal last_quote_refresh_at
        now = datetime.now(tz=UTC)
        if last_quote_refresh_at and (now - last_quote_refresh_at) < timedelta(
            seconds=QUOTE_REFRESH_MIN_INTERVAL_SECONDS
        ):
            return
        try:
            await asyncio.wait_for(
                TrackedBaseModel.update_quote(),
                timeout=SYNC_RPC_BUDGET_SECONDS,
            )
        except Exception as e:  # noqa: BLE001 — quote is best-effort; stream continues
            logger.warning(
                f"{ICON} Quote refresh failed (continuing stream): {e}",
                extra={"notification": False},
            )
        last_quote_refresh_at = now

    async def choose_batch_size() -> int | None:
        nonlocal head_cache, head_cache_at
        if batch_disabled or only_virtual_ops:
            return None
        try:
            head_now = await _run_sync(
                blockchain.get_current_block_num,
                timeout=min(15.0, SYNC_RPC_BUDGET_SECONDS),
                label="choose_batch_size/head",
            )
        except Exception:  # noqa: BLE001 — fall back to unbatched stream
            return None
        head_cache = head_now
        head_cache_at = datetime.now(tz=UTC)
        gap = head_now - start_block
        if gap >= CATCHUP_NEAR_HEAD_BLOCKS:
            return CATCHUP_BATCH_SIZE
        return None

    async def virtual_range_events(block_nums: range) -> list[dict[str, Any]] | None:
        """Filtered virtual ops for these blocks, or None to use the per-block stream."""
        nonlocal head_cache, head_cache_at
        if not block_nums or virtual_fetcher.disabled or not virtual_fetcher.mask:
            return None
        last_needed = block_nums[-1]
        age = (datetime.now(tz=UTC) - head_cache_at).total_seconds()
        if age >= HEAD_CACHE_REFRESH_SECONDS and head_cache - last_needed < (
            CATCHUP_NEAR_HEAD_BLOCKS + VIRTUAL_WINDOW_BLOCKS
        ):
            try:
                head_cache = await _run_sync(
                    blockchain.get_current_block_num,
                    timeout=min(15.0, SYNC_RPC_BUDGET_SECONDS),
                    label="catchup_head",
                )
                head_cache_at = datetime.now(tz=UTC)
            except Exception as exc:
                logger.debug(
                    f"{ICON} Head refresh skipped during catch-up: {exc}",
                    extra={"notification": False},
                )
        if head_cache - last_needed < CATCHUP_NEAR_HEAD_BLOCKS:
            return None

        collected: list[dict[str, Any]] = []
        pos = block_nums[0]
        end = last_needed + 1
        while pos < end:
            try:
                served = await _run_sync(
                    virtual_fetcher.events_for,
                    hive.rpc,
                    pos,
                    end,
                    head_cache,
                    CATCHUP_NEAR_HEAD_BLOCKS,
                    timeout=SYNC_RPC_BUDGET_SECONDS,
                    label="enum_virtual_ops",
                )
            except TimeoutError:
                virtual_fetcher.disable(f"timed out after {SYNC_RPC_BUDGET_SECONDS:.0f}s")
                return None
            if served is None:
                return None
            events, next_pos = served
            collected.extend(events)
            if next_pos <= pos:
                virtual_fetcher.disable("enum_virtual_ops did not advance")
                return None
            pos = next_pos
        return collected

    async def close_async_stream(agen: Any) -> None:
        """Best-effort close; abandoned next() threads may still run until Nectar exits."""
        aclose = getattr(agen, "aclose", None)
        if aclose is None:
            return
        try:
            await asyncio.wait_for(aclose(), timeout=1.0)
        except Exception:  # noqa: BLE001 — teardown must not raise
            return

    async def yield_virtual_ops_for_block(block_num: int):
        """
        Sequentially stream virtual ops for one block on the *same* blockchain.

        Does not open a second Hive client. Timeout → skip virtual ops briefly.
        """
        nonlocal virtual_ops_skip_until_block
        if block_num < 1:
            return
        virtual_stream = sync_to_async_iterable(
            blockchain.stream(
                start=block_num,
                stop=block_num,
                raw_ops=False,
                only_virtual_ops=True,
                max_batch_size=None,
                threading=False,
            )
        )
        try:
            async with asyncio.timeout(VIRTUAL_OPS_TIMEOUT_SECONDS):
                async for virtual_event in virtual_stream:
                    try:
                        op_virtual_base = op_any_or_base(virtual_event)
                    except ValueError as e:
                        logger.warning(
                            f"{ICON} ValidationError virtual "
                            f"{virtual_event.get('block_num')} "
                            f"{virtual_event.get('trx_id')}: {e}",
                            extra={
                                "notification": True,
                                "virtual_event": virtual_event,
                            },
                        )
                        continue
                    if counted_virtual_op(op_in_trx_counter, op_virtual_base, opNames) is not None:
                        yield op_virtual_base
        except TimeoutError:
            virtual_ops_skip_until_block = last_block + VIRTUAL_OPS_SKIP_BLOCKS
            logger.warning(
                f"{ICON} Virtual-ops for block {block_num:,} timed out after "
                f"{VIRTUAL_OPS_TIMEOUT_SECONDS}s on {_rpc_url(hive)}; "
                f"skipping virtual fetch until block {virtual_ops_skip_until_block:,}",
                extra={"notification": False, "error_code": "stream_restart"},
            )
        except Exception as e:  # noqa: BLE001 — skip virtual briefly; keep real stream
            virtual_ops_skip_until_block = last_block + VIRTUAL_OPS_SKIP_BLOCKS
            logger.warning(
                f"{ICON} Virtual-ops for block {block_num:,} failed on "
                f"{_rpc_url(hive)}: {e}; skipping until {virtual_ops_skip_until_block:,}",
                extra={"notification": False, "error_code": "stream_restart"},
            )
        finally:
            await close_async_stream(virtual_stream)

    async def rebuild_hive_with_rate_limit() -> str:
        """Rebuild single Hive client; rate-limit to reduce FD churn."""
        nonlocal hive, blockchain, last_rebuild_at
        now = datetime.now(tz=UTC)
        if last_rebuild_at is not None:
            elapsed = (now - last_rebuild_at).total_seconds()
            if elapsed < MIN_REBUILD_INTERVAL_SECONDS:
                wait_for = MIN_REBUILD_INTERVAL_SECONDS - elapsed
                logger.info(
                    f"{ICON} Rebuild rate-limit: waiting {wait_for:.1f}s "
                    f"(min interval {MIN_REBUILD_INTERVAL_SECONDS}s)",
                    extra={"notification": False},
                )
                await asyncio.sleep(wait_for)
        hive, blockchain = await _run_sync(
            _rebuild_hive_client,
            hive,
            timeout=SYNC_RPC_BUDGET_SECONDS,
            label="rebuild_hive_client",
        )
        last_rebuild_at = datetime.now(tz=UTC)
        return _rpc_url(hive)

    while last_block is not None and stop_block is not None and last_block < stop_block:
        stream_ended_cleanly = False
        await maybe_refresh_quote()
        rpc_url = _rpc_url(hive)
        try:
            effective_batch = await choose_batch_size()
        except TimeoutError:
            effective_batch = None
        async_stream_real = None
        try:
            op_in_trx_counter = OpInTrxCounter()
            async_stream_real = sync_to_async_iterable(
                blockchain.stream(
                    start=start_block,
                    stop=stop_block,
                    only_virtual_ops=only_virtual_ops,
                    opNames=opNames,
                    max_batch_size=effective_batch,
                    threading=False,
                )
            )
            logger.info(
                f"{ICON} Starting Hive scan at {start_block:,} "
                f"({start_time:%Y-%m-%d %H:%M:%S}) → {stop_block:,} "
                f"via {rpc_url} batch={effective_batch}",
                extra={
                    "error_code_clear": "stream_restart",
                    "notification": False,
                    "opNames": opNames,
                },
            )

            async_iter = async_stream_real.__aiter__()
            while True:
                try:
                    hive_event = await asyncio.wait_for(
                        async_iter.__anext__(), timeout=STREAM_TIMEOUT_SECONDS
                    )
                    restart_count = 0
                except StopAsyncIteration:
                    stream_ended_cleanly = True
                    break
                except TimeoutError:
                    logger.warning(
                        f"{ICON} {start_block:,} Stream idle >{STREAM_TIMEOUT_SECONDS}s "
                        f"on {rpc_url}; discarding client and rebuilding "
                        f"(in-flight next() may still retry on the old client)",
                        extra={"notification": False, "error_code": "stream_restart"},
                    )
                    await close_async_stream(async_stream_real)
                    async_stream_real = None
                    raise

                # Interleave virtual ops (same client, sequential).
                # One-block step: fetch last_block-1. A jump also fetches the
                # block just left and any further skipped blocks.
                new_block = hive_event["block_num"]
                if (
                    not only_virtual_ops
                    and new_block > last_block
                    and new_block <= stop_block
                    and last_block >= virtual_ops_skip_until_block
                ):
                    start_block = last_block
                    virtual_blocks = virtual_blocks_to_fetch(last_block, new_block)
                    if len(virtual_blocks) > 1:
                        logger.info(
                            f"{ICON} Real stream jumped {last_block:,} → {new_block:,}; "
                            f"fetching virtual ops for blocks "
                            f"{virtual_blocks[0]:,}–{virtual_blocks[-1]:,}",
                            extra={"notification": False},
                        )
                    caught_up = True
                    fast_events = await virtual_range_events(virtual_blocks)
                    if fast_events is not None:
                        for virtual_event in fast_events:
                            try:
                                op_virtual_base = op_any_or_base(virtual_event)
                            except ValueError as e:
                                logger.warning(
                                    f"{ICON} ValidationError virtual "
                                    f"{virtual_event.get('block_num')} "
                                    f"{virtual_event.get('trx_id')}: {e}",
                                    extra={
                                        "notification": True,
                                        "block_num": virtual_event.get("block_num"),
                                        "trx_id": virtual_event.get("trx_id"),
                                        "op_type": virtual_event.get("type"),
                                    },
                                )
                                continue
                            if (
                                counted_virtual_op(op_in_trx_counter, op_virtual_base, opNames)
                                is not None
                            ):
                                yield op_virtual_base
                    else:
                        for virtual_block in virtual_blocks:
                            if last_block < virtual_ops_skip_until_block:
                                caught_up = False
                                break
                            async for op_virtual_base in yield_virtual_ops_for_block(
                                virtual_block
                            ):
                                yield op_virtual_base
                            if last_block < virtual_ops_skip_until_block:
                                caught_up = False
                                break
                    # Advance before an unknown custom_json is dropped, so the
                    # next op in this block does not fetch the same virtuals again.
                    # A timeout leaves last_block put and the skip window in force.
                    if caught_up:
                        last_block = new_block

                # Filter custom_json this app does not model. custom_json_test_data()
                # returns None for transfers/etc. (no cj id) and that must not drop
                # them. It also returns None for vsc.call ops that are not transfers
                # to or from the active server; those are dropped here.
                if (
                    filter_custom_json
                    and hive_event.get("type") == "custom_json"
                    and custom_json_test_data(hive_event) is None
                ):
                    continue

                try:
                    op_base = op_any_or_base(hive_event)
                except ValueError as e:
                    logger.warning(
                        f"{ICON} ValidationError "
                        f"{hive_event.get('block_num')} {hive_event.get('trx_id')}: {e}",
                        extra={
                            "notification": False,
                            "block_num": hive_event.get("block_num"),
                            "trx_id": hive_event.get("trx_id"),
                            "op_type": hive_event.get("type"),
                        },
                    )
                    continue

                if only_virtual_ops:
                    start_block = op_base.block_num
                    last_block = op_base.block_num

                op_in_trx_counter.op_in_trx_inc(op_base)
                last_block = op_base.block_num
                yield op_base

        except SwitchToLiveStream as e:
            logger.info(f"{ICON} {start_block:,} | {e} last={last_block:,} {_rpc_url(hive)}")
            continue
        except (asyncio.CancelledError, KeyboardInterrupt) as e:
            logger.info(f"{ICON} Async streamer stopping: {e}")
            return
        except TimeoutError:
            await asyncio.sleep(0.1)
        except (NectarException, NumRetriesReached, UnhandledRPCError, WorkingNodeMissing) as e:
            sleep_for = 1.0
            if _is_batch_not_supported_error(e):
                batch_disabled = True
                logger.warning(
                    f"{ICON} {start_block:,} Node rejects batched calls; "
                    f"disabling max_batch_size for this session ({_rpc_url(hive)})",
                    extra={"notification": False, "error": e},
                )
                sleep_for = 0.2
            elif _is_rate_limit_error(e) or isinstance(e, NumRetriesReached):
                sleep_for = 3.0
                logger.warning(
                    f"{ICON} {start_block:,} Rate limit / retries on {_rpc_url(hive)}: {e}",
                    extra={
                        "notification": False,
                        "error": e,
                        "error_code": "stream_restart",
                    },
                )
            elif isinstance(e, WorkingNodeMissing) or "No working nodes" in str(e):
                sleep_for = 2.0
                logger.warning(
                    f"{ICON} {start_block:,} No working nodes; rebuilding Hive client",
                    extra={
                        "notification": False,
                        "error": e,
                        "error_code": "stream_restart",
                    },
                )
            elif re.search(r"Block \d+ does not exist", str(e)):
                logger.info(
                    f"{ICON} {start_block:,} Block not on node {_rpc_url(hive)}; rebuilding"
                )
            else:
                logger.warning(
                    f"{ICON} {start_block:,} Nectar error: {e}; restarting stream",
                    extra={
                        "notification": False,
                        "error_code": "stream_restart",
                        "error": e,
                    },
                )
            await asyncio.sleep(sleep_for)
        except StopAsyncIteration as e:
            logger.error(f"{ICON} {start_block:,} Stream stopped unexpectedly: {e}")
        except Exception as e:  # noqa: BLE001 — outer recovery for unknown stream faults
            if _is_batch_not_supported_error(e):
                batch_disabled = True
                logger.warning(
                    f"{ICON} {start_block:,} Batch not supported: {e}",
                    extra={"notification": False, "error": e},
                )
            elif _is_rate_limit_error(e):
                logger.warning(
                    f"{ICON} {start_block:,} Rate limit: {e}",
                    extra={
                        "notification": False,
                        "error": e,
                        "error_code": "stream_restart",
                    },
                )
                await asyncio.sleep(3.0)
            else:
                logger.exception(
                    f"{ICON} {start_block:,} Stream error on {_rpc_url(hive)}: {e}",
                    extra={
                        "notification": False,
                        "error": e,
                        "error_code": "stream_restart",
                    },
                )
                await asyncio.sleep(1.0)
        finally:
            if async_stream_real is not None:
                await close_async_stream(async_stream_real)

        # Exit / recovery outside finally so break/continue do not silence exceptions (B012).
        if last_block >= stop_block:
            logger.info(f"{ICON} {start_block:,} Reached stop block {stop_block:,}, stopping.")
            break

        if stream_ended_cleanly and finite_stop:
            logger.info(
                f"{ICON} Stream finished cleanly at block {last_block:,} "
                f"(stop={stop_block:,}); ending catch-up.",
                extra={"notification": False},
            )
            break

        if last_block and last_block > start_block:
            start_block = last_block

        previous_node = rpc_url
        logger.info(
            f"{ICON} {start_block:,} Recovering stream (last_block={last_block:,}, "
            f"was {previous_node}) — abandoning client, rebuilding fresh…",
            extra={"notification": False},
        )
        # Single client only — never open a second permanent Hive for virtual ops.
        try:
            next_url = await rebuild_hive_with_rate_limit()
            logger.info(
                f"{ICON} {start_block:,} Rebuilt Hive client → {next_url}",
                extra={"notification": False},
            )
        except Exception as e:  # noqa: BLE001 — rebuild may raise any transport error
            restart_count += 1
            backoff = min(MAX_RESTART_BACKOFF_SECONDS, 0.5 * restart_count)
            logger.warning(
                f"{ICON} {start_block:,} Rebuild failed ({e}); "
                f"sleeping {backoff:.1f}s before retry",
                extra={"notification": False, "error_code": "stream_restart"},
            )
            await asyncio.sleep(backoff)
            try:
                next_url = await rebuild_hive_with_rate_limit()
            except Exception as e2:  # noqa: BLE001
                logger.warning(
                    f"{ICON} {start_block:,} Rebuild retry failed: {e2}",
                    extra={"notification": False},
                )
                continue

        restart_count += 1
        logger.info(
            f"{ICON} {start_block:,} Resuming from block {last_block:,} "
            f"via {next_url} (was {previous_node})",
            extra={"notification": False},
        )


def get_virtual_ops_block(block_num: int, blockchain: Blockchain):
    """
    Get a block from the blockchain. Can't use this because it doesn't process the ops the way
    the stream method does.
    """
    return blockchain.wait_for_and_get_block(block_number=block_num, only_virtual_ops=True)


async def main() -> None:
    opNames: list[str] = []
    count = 0
    hive = make_stream_hive()
    async for op in stream_ops_async(
        opNames=opNames, look_back=timedelta(days=1), stop_now=True, hive=hive
    ):
        count += 1
        if count % 10_000 == 0:
            logger.info(f"{ICON} {op.block_num:,} Processed {count:,} operations")


if __name__ == "__main__":
    asyncio.run(main())

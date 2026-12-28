import asyncio
import os
import signal
import sys
from collections.abc import Mapping, Sequence
from contextlib import suppress
from datetime import UTC, datetime
from typing import Annotated, Any

import bson
import typer
from pydantic import BaseModel, ConfigDict, Field
from pymongo.errors import (
    ConnectionFailure,
    NetworkTimeout,
    OperationFailure,
    PyMongoError,
    ServerSelectionTimeoutError,
)

from status.status_api import StatusAPI
from v4vapp_backend_v2 import __version__
from v4vapp_backend_v2.accounting.ledger_cache import invalidate_all_ledger_cache
from v4vapp_backend_v2.accounting.ledger_entry_class import LedgerEntry, LedgerEntryException
from v4vapp_backend_v2.accounting.pipelines.simple_pipelines import (
    IGNORED_UPDATE_FIELDS,
    db_monitor_pipelines,
)
from v4vapp_backend_v2.accounting.sanity_checks import log_all_sanity_checks
from v4vapp_backend_v2.actions.tracked_any import tracked_any_filter
from v4vapp_backend_v2.config.setup import (
    DEFAULT_CONFIG_FILENAME,
    InternalConfig,
    StartupFailure,
    logger,
)
from v4vapp_backend_v2.database.db_pymongo import DBConn
from v4vapp_backend_v2.helpers.general_purpose_funcs import truncate_text
from v4vapp_backend_v2.helpers.opening_balances import (
    reset_exchange_opening_balance,
    reset_lightning_opening_balance,
)
from v4vapp_backend_v2.lnd_grpc.payment_log import payment_dict_for_log
from v4vapp_backend_v2.magi.magi_classes import (
    MagiIdentityInconsistency,
    assert_magi_identity_ready,
)
from v4vapp_backend_v2.process.exchange_hold import seed_exchange_hold_from_config
from v4vapp_backend_v2.process.lock_str_class import CustIDLockException, LockStr
from v4vapp_backend_v2.process.overwatch_flows import FLOW_DEFINITIONS
from v4vapp_backend_v2.process.process_overwatch import Overwatch
from v4vapp_backend_v2.process.process_pending_hive import resend_transactions
from v4vapp_backend_v2.process.process_tracked_events import process_tracked_event
from v4vapp_backend_v2.process.processing_pause import (
    apply_pause_flag_from_redis,
    is_processing_paused,
    wait_until_paused_or_shutdown,
    wait_while_paused,
    watch_processing_pause,
)

ICON = "🏆"
# Only Hive transfers that produce no ledger entries should cancel Overwatch
# candidates (untracked accounts). CustomJson / invoice / payment ops often
# return [] because their ledgers are written later via other streams.
_OVERWATCH_CANCEL_ON_EMPTY_OP_TYPES = frozenset({
    "transfer",
    "recurrent_transfer",
    "transfer_to_vesting",
})
app = typer.Typer()


def should_cancel_overwatch_on_empty(op_type: str | None, ledger_count: int) -> bool:
    """True when an empty process_tracked_event result should drop Overwatch candidates."""
    return ledger_count == 0 and op_type in _OVERWATCH_CANCEL_ON_EMPTY_OP_TYPES


async def health_check() -> dict[str, Any]:
    """
    Health check function for the StatusAPI.

    Returns:
        dict: A dictionary containing the health status.
    """
    exceptions = []
    db_pipelines = db_monitor_pipelines()
    for task, pipeline in db_pipelines.items():
        if not any(t.get_name() == task and not t.done() for t in asyncio.all_tasks()):
            exceptions.append(f"{task} task is not running")
            logger.warning(
                f"{ICON} {task} DB Monitor task is not running",
                extra={
                    "notification": True,
                    "error_code": "db_monitor_task_failure",
                    "pipeline": pipeline,
                },
            )
            # Exit the code to allow docker to restart the container
            shutdown_event.set()
            raise RuntimeError(f"{task} DB Monitor task is not running")
    logger.debug(
        f"{ICON} DB Monitor Health check passed",
        extra={"notification": False, "error_code_clear": "db_monitor_task_failure"},
    )
    return {
        "status": "OK",
        "name": __name__,
        "version": __version__,
        "processing_paused": is_processing_paused(),
    }


# Define a global flag to track shutdown
shutdown_event = asyncio.Event()

_overwatch_enabled: bool = True


def set_overwatch_enabled(enabled: bool) -> None:
    """Mark overwatch as enabled/disabled for this process.

    ``main_async_start`` calls this once during startup so that
    ``process_op`` can bail out quickly when we are running in a
    lightweight mode (e.g. during some tests) where we only want to
    exercise the streaming logic without actually ingesting the
    operations.
    """
    global _overwatch_enabled

    _overwatch_enabled = enabled
    logger.info(f"{ICON} Overwatch enabled: {_overwatch_enabled}", extra={"notification": False})


def overwatch_enabled() -> bool:
    """Return the current value of the overwatch flag."""
    return _overwatch_enabled


class ResumeToken(BaseModel):
    """
    ResumeToken is a model for managing MongoDB change stream resume tokens.

    Attributes:
        data (Mapping[str, Any] | None): The resume token data for MongoDB change streams.
        timestamp (datetime): The timestamp when the token was created.

    Methods:
        __init__(collection: str, **data: Any):
            Initialize the ResumeToken instance with a collection name and optional data.

        async set_token(token_data: Mapping[str, Any]):
            Set the resume token, update the timestamp, and store it in Redis.

        async get_token() -> Mapping[str, Any]:
            Retrieve the resume token from Redis and deserialize it.
    """

    data: Mapping[str, Any] | None = Field(
        None, description="Resume token for MongoDB change stream"
    )
    timestamp: datetime = Field(
        datetime.now(tz=UTC), description="Timestamp when the token were created"
    )
    collection: str = Field("", description="Collection name for the change stream")
    redis_key: str = Field("", description="Redis key for storing the resume token")
    start_key: str = Field("", description="Redis key for the watch start time used before a resume token exists")

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __init__(self, collection: str, **data: Any):
        """
        Initialize the ResumeToken instance.

        Args:
            collection (str): The name of the collection for the change stream.
            **data: Keyword arguments to initialize the ResumeToken instance.
        """
        super().__init__(**data)
        self.collection = collection
        dbs_config = InternalConfig().config.dbs_config
        self.redis_key = (
            f"resume_token:{logger.name}:{dbs_config.default_connection}:"
            f"{dbs_config.default_name}:{self.collection}"
        )
        # Used only until the first resume token is saved. A pause before that
        # token exists reopens the watch at this time, so early events are not
        # dropped.
        self.start_key = f"watch_start:{self.redis_key}"

    def set_token(self, token_data: Mapping[str, Any]):
        """
        Set the resume token and update the timestamp.

        Args:
            token_data (Mapping[str, Any]): The resume token data to set.
        """
        self.data = token_data
        self.timestamp = datetime.now(tz=UTC)
        serialized_token = repr(self.data)
        redis_client = InternalConfig.redis
        try:
            # Use the sync_redis client to store the token in Redis
            redis_client.set(self.redis_key, serialized_token)
            redis_client.delete(self.start_key)
        except Exception as e:
            logger.error(
                f"{ICON} Error setting resume token for collection '{self.collection}': {e}",
                extra={"notification": False},
            )
            raise

    def delete_token(self):
        """
        Delete the resume token from Redis.
        """
        redis_client = InternalConfig.redis
        try:
            redis_client.delete(self.redis_key)
            redis_client.delete(self.start_key)
            logger.info(f"{ICON} Resume token deleted for collection '{self.collection}'")
        except Exception as e:
            logger.error(
                f"{ICON} Error deleting resume token for collection '{self.collection}': {e}",
                extra={"notification": False},
            )
            raise

    @property
    def token(self) -> Mapping[str, Any] | None:
        """
        Retrieve the resume token from Redis and deserialize it.

        Returns:
            Mapping[str, Any] | None: The resume token data or None if not found.
        """
        try:
            redis_client = InternalConfig.redis
            serialized_token: str = redis_client.get(self.redis_key)  # type: ignore
            if serialized_token:
                self.data = eval(serialized_token)  # Deserialize the token # type: ignore
                logger.info(
                    f"{ICON} Resume token retrieved for collection '{self.collection}'",
                    extra={"resume_token": self.data},
                )
                return self.data
            else:
                logger.warning(f"{ICON} No resume token found for collection '{self.collection}'.")
                return None
        except Exception as e:
            logger.error(
                f"{ICON} Error retrieving resume token for collection '{self.collection}': {e}",
                extra={"notification": False},
            )
            return None

    def operation_start_time(self) -> int:
        """Return the operation time a fresh watch should start from.

        The first call stores ``now - 60s``. Later calls return that stored
        time until a resume token replaces it.
        """
        unix_ts = int(datetime.now(tz=UTC).timestamp()) - 60
        try:
            redis_client = InternalConfig.redis
            existing = redis_client.get(self.start_key)
            if existing:
                return int(existing)
            redis_client.set(self.start_key, str(unix_ts))
        except Exception as exc:
            logger.error(
                f"{ICON} Error storing watch start for '{self.collection}': {exc}",
                extra={"notification": False},
            )
        return unix_ts


def ignore_changes(change: Mapping[str, Any], collection_name: str) -> bool:
    """
    Determine whether to ignore a change based on the updated fields.
    Args:
        change (Mapping[str, Any]): The change document from the MongoDB change stream.
        collection_name (str): The name of the collection for logging purposes.

    Returns:
        bool: True if the change should be ignored, False otherwise.

    """

    update_description = change.get("updateDescription", {})
    updated_fields = update_description.get("updatedFields", {})
    # removed_fields = update_description.get("removedFields", [])

    if not updated_fields:
        return False

    # Uses the <= operator defined on set – it’s the subset test (issubset).
    # it returns True when every element of the left‑hand set appears in the
    # right‑hand set.
    if set(updated_fields) <= set(IGNORED_UPDATE_FIELDS):
        logger.debug(
            f"{ICON} Ignoring change with only ignored fields updated: {set(updated_fields)} in {collection_name}",
        )
        return True
    logger.debug(f"{ICON} Processing changes to: {set(updated_fields)} in {collection_name}")
    return False


async def process_op(change: Mapping[str, Any], collection: str) -> None:
    """
    Creates a ledger entry based on the document and collection name.

    Args:
        change (Mapping[str, Any]): The document containing the change data.
        collection (str): The name of the collection.

    Returns:
        None
    """
    # server_account_names = InternalConfig().config.hive.server_account_names
    try:
        full_document = change.get("fullDocument", {})
        if not full_document:
            logger.warning(
                f"{ICON} No fullDocument found in change: {change}",
                extra={"notification": False, "extra": {"change": change}},
            )
            return
    except Exception as e:
        logger.error(f"{ICON} Error extracting fullDocument: {e}", extra={"error": e})
        return
    o_id = full_document.get("_id")
    mongo_id = str(o_id) if o_id is not None else "unknown_id"
    lock_str = f"db_monitor_{mongo_id}"
    async with LockStr(lock_str).locked(
        timeout=None, blocking_timeout=None, request_details="db_monitor"
    ):
        try:
            if collection == "ledger":
                try:
                    ledger_entry = LedgerEntry.model_validate(full_document)
                    if overwatch_enabled():
                        await Overwatch().ingest_ledger_entry(ledger_entry=ledger_entry)
                    return
                except Exception as e:
                    logger.warning(
                        f"{ICON} Error validating ledger entry: {e}", extra={"error": e}
                    )
                    return
            else:
                op = tracked_any_filter(full_document)
                if overwatch_enabled():
                    await Overwatch().ingest_op(op=op)

        except ValueError as e:
            logger.warning(
                f"{ICON} {lock_str} Error in tracked_any: {e}", extra={"notification": False}
            )
            return
        logger.debug(f"{ICON} {lock_str} Processing {op.group_id_query}")
        while True:
            try:
                ledger_entries = await process_tracked_event(op)
                logger.debug(
                    f"{ICON} {lock_str} Processed operation: {op.group_id} result: {len(ledger_entries)} Ledger Entries",
                    extra={
                        **op.log_extra,
                        "ledger_entries": [le.model_dump() for le in ledger_entries],
                        "mongo_id": mongo_id,
                    },
                )
                if overwatch_enabled() and should_cancel_overwatch_on_empty(
                    getattr(op, "op_type", None), len(ledger_entries)
                ):
                    trigger_group_id = getattr(op, "group_id_p", None) or getattr(
                        op, "group_id", None
                    )
                    if trigger_group_id is not None:
                        await Overwatch().cancel_flows_for_trigger(trigger_group_id)
                return
            except ValueError as e:
                logger.exception(f"{ICON} Value error in process_tracked: {e}", extra={"error": e})
                return
            except NotImplementedError:
                logger.warning(
                    f"{ICON} Ignoring: {op.op_type} {op.short_id} {truncate_text(op.log_str, 40)}",
                    extra={"notification": False},
                )
                return
            except LedgerEntryException as e:
                logger.warning(f"{ICON} Ledger entry error: {e}", extra={"notification": False})
                return
            except CustIDLockException as e:
                logger.error(f"{ICON} CustID lock error: {e}", extra={"notification": False})
                await asyncio.sleep(5)
            finally:
                logger.debug(f"{ICON} Lock release: {lock_str}")


async def subscribe_stream(
    collection_name: str = "invoices",
    pipeline: Sequence[Mapping[str, Any]] | None = None,
    use_resume=True,
    error_count: int = 0,
    error_code: str = "",
) -> str | None:
    """Watch one collection, and reopen that watch after a processing pause.

    While the Redis pause flag is set this task stays alive and does not pull
    change-stream events. The resume token is left on the last processed
    change, so Hive, Lightning, and other events that land during the pause
    are delivered again after the unpause event.

    Returns:
        None when the watch ends, or an error code when a connection retry was scheduled.
    """
    while True:
        if is_processing_paused():
            await wait_while_paused(shutdown_event, collection_name)
            if shutdown_event.is_set():
                return None
        outcome = await _consume_change_stream(
            collection_name=collection_name,
            pipeline=pipeline,
            use_resume=use_resume,
            error_count=error_count,
            error_code=error_code,
        )
        if outcome is True:
            continue
        return outcome


def change_for_log(change: Mapping[str, Any], collection_name: str) -> Mapping[str, Any]:
    """Return a log copy of a payments change, with ``htlcs`` compacted.

    A long payment retry stores every attempt on ``fullDocument.htlcs``. That
    array alone has exceeded 100 KB on one JSON line. ``payment_dict_for_log``
    keeps the rest of the document and replaces the attempts with ``htlc_count``,
    a short failure record, and the full route on the succeeded or final HTLC.
    Other collections are returned as-is. The original event is not mutated.
    """
    if collection_name != "payments":
        return change
    full_document = change.get("fullDocument")
    if not isinstance(full_document, Mapping):
        return change
    logged = dict(change)
    logged["fullDocument"] = payment_dict_for_log(full_document)
    return logged


async def _consume_change_stream(
    collection_name: str = "invoices",
    pipeline: Sequence[Mapping[str, Any]] | None = None,
    use_resume=True,
    error_count: int = 0,
    error_code: str = "",
) -> str | None | bool:
    """Open one change stream. Return True when it closed because processing is paused."""
    logger.info(f"{ICON} Subscribing to {collection_name} stream...")

    # Use two different mongo clients, one for the stream and the one for
    # the rest of the app.
    collection = InternalConfig.db[collection_name]
    resume = ResumeToken(collection=collection_name)
    # Set by the pause closer or the change loop. The saved resume token is
    # not moved, so the next session replays anything we did not process.
    pause_stop = {"stopped": False}
    try:
        if use_resume:
            resume_token = resume.token
        else:
            resume_token = None

        watch_kwargs = {
            "pipeline": pipeline,
            "full_document": "updateLookup",
        }
        if resume_token:
            watch_kwargs["resume_after"] = resume_token
        else:
            # The second argument (increment) is usually 0 for new watches.
            # operation_start_time keeps the first anchor so a pause before any
            # resume token is saved still replays the events that arrived.
            unix_ts = resume.operation_start_time()
            watch_kwargs["start_at_operation_time"] = bson.Timestamp(unix_ts, 0)
            logger.warning(
                f"{ICON} {collection_name} stream started from operation time {unix_ts}.",
                extra={"notification": False},
            )

        async with await collection.watch(**watch_kwargs) as stream:
            if error_code:
                logger.info(
                    f"{ICON} {collection_name} Resuming after stream error cleared: {error_code}",
                    extra={"notification": True, "error_code_clear": error_code},
                )
                error_count = 0
            error_code = f"db_monitor_{collection_name}"

            # Close the stream immediately when shutdown is requested
            async def _close_on_shutdown():
                await shutdown_event.wait()
                with suppress(Exception):
                    await stream.close()

            async def _close_on_pause():
                await wait_until_paused_or_shutdown(shutdown_event)
                if is_processing_paused():
                    pause_stop["stopped"] = True
                    with suppress(Exception):
                        await stream.close()

            closer = asyncio.create_task(_close_on_shutdown())
            pause_closer = asyncio.create_task(_close_on_pause())

            try:
                async for change in stream:
                    if shutdown_event.is_set():
                        logger.info(
                            f"{ICON} Shutdown requested; exiting {collection_name} stream loop."
                        )
                        break
                    if is_processing_paused():
                        # Leave the resume token on the previous change so this
                        # one is still waiting when the watch opens again.
                        pause_stop["stopped"] = True
                        logger.info(
                            f"{ICON} {collection_name} change left unprocessed while processing is paused.",
                            extra={"notification": False},
                        )
                        break
                    full_document = change.get("fullDocument") or {}
                    group_id = full_document.get("group_id", None) or ""
                    logger.info(
                        f"{ICON}✳️ Change detected in {collection_name} {group_id}",
                        extra={
                            "notification": False,
                            "change": change_for_log(change, collection_name),
                        },
                    )
                    if ignore_changes(change, collection_name=collection_name):
                        pass
                    else:
                        # Process the change if it is not a lock/unlock
                        asyncio.create_task(process_op(change=change, collection=collection_name))
                    resume.set_token(change.get("_id", {}))
                    if shutdown_event.is_set():
                        logger.info(
                            f"{ICON} Shutdown requested; exiting {collection_name} stream loop."
                        )
                        break
                    if is_processing_paused():
                        pause_stop["stopped"] = True
                        break
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if is_processing_paused() or pause_stop["stopped"]:
                    pause_stop["stopped"] = True
                    logger.info(
                        f"{ICON} {collection_name} change stream closed for processing pause: {exc}",
                        extra={"notification": False},
                    )
                else:
                    raise
            finally:
                closer.cancel()
                pause_closer.cancel()
                with suppress(asyncio.CancelledError):
                    await closer
                with suppress(asyncio.CancelledError):
                    await pause_closer

    except (asyncio.CancelledError, KeyboardInterrupt) as e:
        logger.info(f"Keyboard interrupt or Cancelled: {collection_name} {e}")
        InternalConfig.notification_lock = True
        logger.info(f"{ICON} 👋 Received signal to stop. Exiting...")
        if await LockStr.any_locks_open():
            logger.info(f"{ICON} Open locks found. Please release them before shutdown.")
            while await LockStr.any_locks_open():
                logger.info(f"{ICON} Waiting for locks to be released...")
                await asyncio.sleep(5)
        logger.info(
            f"{ICON} 👋 Goodbye! from {collection_name} stream",
            extra={"notification": False},
        )
        raise

    except OperationFailure as e:
        # Mongo will raise OperationFailure for a variety of reasons; one that we
        # commonly see during development is a "ChangeStreamFatalError" with a
        # message like "cannot resume stream; the resume token was not found".
        # In that case the change stream can no longer continue using the old
        # token (often because the pipeline changed) and we just want to drop the
        # token and start over from ``start_at_operation_time``.  The existing
        # code attempted to handle this by looking for the string "resume" and
        # spawning a new task, but we sometimes ended up stuck in a loop or the
        # recursive task would itself pick up a stale token.  The symptoms were
        # exactly what the user reported: restart, see the error, and the stream
        # never recover.

        error_code = f"db_monitor_{collection_name}"
        error_count += 1
        logger.warning(
            f"{ICON} {collection_name} Operation failure in stream subscription: {e}",
            extra={"error_code": error_code, "notification": False},
        )

        # Inspect the error to decide whether it is a non-resumable problem.
        # We treat any message containing "resume" or a specific change-stream
        # fatal code as a cue to drop the stored resume token and re-open the
        # stream fresh.  (Eventually other error conditions could be added.)
        msg = str(e).lower()
        non_resumable = "resume" in msg or getattr(e, "code", None) == 280
        if non_resumable:
            # The resume token stored in Redis (or the driver's internal
            # cursor state) cannot be used anymore.  This is a fatal condition
            # for db_monitor because the pipeline has changed and we cannot
            # guarantee we won't mis-handle events.  The safest option is to
            # terminate the entire process so Docker can restart the container
            # (with a fresh resume token).
            logger.error(
                f"{ICON} {collection_name} non-resumable stream error; failing process",
                extra={"notification": True},
            )
            try:
                resume.delete_token()
            except Exception:
                logger.debug(
                    f"{ICON} {collection_name} Failed to delete resume token; continuing shutdown"
                )
            # signal shutdown in case anything else is watching
            shutdown_event.set()
            # raise something that bubbles up through main_async_start and
            # ultimately causes `asyncio.run` to exit with non-zero.
            raise RuntimeError(f"non-resumable change stream for {collection_name}: {e}")

    except (
        ServerSelectionTimeoutError,
        NetworkTimeout,
        ConnectionFailure,
    ) as e:
        error_count += 1
        error_code = f"db_monitor_{collection_name}"
        sleep_time = min(30 * error_count, 180)
        logger.error(
            f"{ICON} Error {error_count} {collection_name} MongoDB connection error, will retry in {sleep_time}s: {truncate_text(e, 25)}",
            extra={"error_code": error_code, "notification": True, "error": e},
        )
        # Wait before attempting to reconnect
        await asyncio.sleep(sleep_time)
        logger.info(f"{ICON} Attempting to reconnect to {collection_name} stream...")
        if not shutdown_event.is_set():
            asyncio.create_task(
                subscribe_stream(
                    collection_name=collection_name,
                    pipeline=pipeline,
                    error_count=error_count,
                    error_code=error_code,
                )
            )
        return error_code

    except Exception as e:
        logger.error(
            f"{ICON} Error in stream subscription: {e}", extra={"error_code": "stream_error"}
        )
        raise
    finally:
        logger.info(
            f"{ICON} Closed connection to {collection_name} stream. Error:{error_code} {error_count}"
        )

    if pause_stop["stopped"] or is_processing_paused():
        return True
    return None


async def subscribe_overwatch():
    """
    Start the Overwatch periodic report loop.

    Registers all known flow definitions and then runs until *shutdown_event*
    is set, logging flow status every 30 seconds and detecting stalled flows.
    """
    for defn in FLOW_DEFINITIONS.values():
        Overwatch.register_flow(defn)
    logger.info(
        f"{ICON} Overwatch registered {len(FLOW_DEFINITIONS)} flow definition(s)",
        extra={"notification": False},
    )
    await Overwatch().report_loop(
        interval=30,
        shutdown_event=shutdown_event,
    )


async def subscribe_replica_set_versions(db_conn: DBConn, interval_seconds: int = 900) -> None:
    """Periodically log replica-set member versions and health until shutdown."""
    logger.info(
        f"{ICON} Starting replica-set version/health logger every {interval_seconds}s",
        extra={"notification": False},
    )
    while not shutdown_event.is_set():
        try:
            await db_conn.log_replica_set_versions()
        except PyMongoError as exc:
            logger.warning(
                f"{ICON} Replica-set version/health logging failed: {exc}",
                extra={"notification": False},
            )

        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            continue


def handle_shutdown_signal():
    """
    Signal handler to set the shutdown event.
    """
    logger.info("Received shutdown signal. Setting shutdown event.")
    shutdown_event.set()


async def main_async_start(use_resume: bool = True, use_overwatch: bool = False):
    """
    Main function to run Database Monitor app.
    Args:
        node (str): example command line param.

    Returns:
        None
    """
    # flip the global so helpers know whether they should ingest anything
    set_overwatch_enabled(use_overwatch)

    # Ensure notification handler uses the running loop (non-blocking path)
    InternalConfig.notification_loop = asyncio.get_running_loop()

    CONFIG = InternalConfig().config
    logger.info(
        f"{ICON} Notification bot: {CONFIG.logging.default_notification_bot_name} "
        f"🔗 Database Monitor connection: {CONFIG.dbs_config.default_connection} "
        f"🔗 Database Monitor name: {CONFIG.dbs_config.default_name} "
    )

    process_name = os.path.splitext(os.path.basename(__file__))[0]
    health_check_port = os.environ.get("HEALTH_CHECK_PORT", "6001")
    status_api = StatusAPI(
        port=int(health_check_port),
        health_check_func=health_check,
        shutdown_event=shutdown_event,
        process_name=process_name,
        version=__version__,
    )  # Use a port from config if needed

    db_conn = DBConn()
    await db_conn.setup_database()
    await assert_magi_identity_ready()
    await invalidate_all_ledger_cache()

    await reset_lightning_opening_balance()
    await reset_exchange_opening_balance()

    # await LockStr.clear_all_locks()  # Clear any existing locks before starting
    await log_all_sanity_checks(local_logger=logger, log_only_failures=True, notification=True)
    await resend_transactions()

    loop = asyncio.get_event_loop()
    # Register signal handlers for SIGTERM and SIGINT
    loop.add_signal_handler(signal.SIGTERM, handle_shutdown_signal)
    loop.add_signal_handler(signal.SIGINT, handle_shutdown_signal)
    db_pipelines = db_monitor_pipelines()
    try:
        logger.info(f"{ICON} Database Monitor App started.")
        # Read the pause flag before any change stream opens. A flag that is
        # already set keeps the streams from pulling events that should wait.
        await apply_pause_flag_from_redis(reason="startup")
        # A restart follows config hold_trades and does not send an order.
        await seed_exchange_hold_from_config()
        # Start streams once and wait for shutdown_event; then cancel streams
        tasks = []
        tasks.append(asyncio.create_task(status_api.start(), name="status_api"))
        tasks.append(
            asyncio.create_task(
                watch_processing_pause(shutdown_event),
                name="processing_pause_watch",
            )
        )
        for name, pipeline in db_pipelines.items():
            task = asyncio.create_task(
                subscribe_stream(
                    collection_name=name,
                    pipeline=pipeline,
                    use_resume=use_resume,
                ),
                name=name,
            )
            tasks.append(task)
        tasks.append(
            asyncio.create_task(
                subscribe_replica_set_versions(db_conn=db_conn, interval_seconds=900),
                name="replica_set_version_health",
            )
        )
        if overwatch_enabled():
            tasks.append(asyncio.create_task(subscribe_overwatch(), name="overwatch_report_loop"))

        await shutdown_event.wait()
        for t in tasks:
            t.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)

        # NEW: Check for exceptions in task results and re-raise the first one
        for result in results:
            if isinstance(result, BaseException):
                raise result

    except (asyncio.CancelledError, KeyboardInterrupt):
        InternalConfig.notification_lock = True
        logger.info(f"{ICON} 👋 Received signal to stop. Checking for locks...")

    except Exception as e:
        logger.exception(e, extra={"error": e, "notification": False})
        logger.error(f"{ICON} Irregular shutdown in Database Monitor App {e}", extra={"error": e})
        raise
    finally:
        logger.info(f"{ICON} Cleaning up resources...")
        logger.info(
            f"{ICON} 👋 Goodbye from Database Monitor App. Version: {__version__} on {InternalConfig().local_machine_name}",
            extra={"notification": True},
        )
        # Cancel all tasks except the current one
        if hasattr(InternalConfig, "notification_loop"):
            while InternalConfig.notification_lock:
                logger.info(f"{ICON} Waiting for notification loop to complete...")
                await asyncio.sleep(0.5)  # Allow pending notifications to complete
        current_task = asyncio.current_task()
        tasks = [task for task in asyncio.all_tasks() if task is not current_task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        logger.info(f"{ICON} Clearing notifications")
        await asyncio.sleep(2)


@app.command()
def main(
    config_filename: Annotated[
        str,
        typer.Option(
            "-c",
            "--config",
            "--config-filename",
            help="The name of the config file (in a folder called ./config)",
            show_default=True,
        ),
    ] = DEFAULT_CONFIG_FILENAME,
    use_resume: Annotated[
        bool,
        typer.Option(
            "--resume/--no-resume",  # Define both positive and negative flags
            "-r",
            help="Resume the stream from the last known token",
            is_flag=True,  # Mark as a flag option
        ),
    ] = True,
    use_overwatch: Annotated[
        bool,
        typer.Option(
            "--overwatch/--no-overwatch",  # Define both positive and negative flags
            help="Whether to start the overwatch report loop",
            is_flag=True,  # Mark as a flag option
        ),
    ] = False,
):
    """
    DB Monitor App.
    This app monitors the database for changes and processes them accordingly.
    It uses a change stream to listen for changes in the database and processes
    them in real-time.
    Args:
        config_filename (str): The name of the config file (in a folder called ./config).
        resume (bool): Whether to resume the stream from the last known token.
        use_overwatch (bool): Whether to start the overwatch report loop.

    Returns:
        None
    """
    _ = InternalConfig(config_filename=config_filename)
    logger.info(
        f"{ICON}✅ Database Monitor App. Started. Version: {__version__} on {InternalConfig().local_machine_name}",
        extra={"notification": True},
    )
    logger.info(
        f"{ICON} Database Monitor App. Config file: {config_filename}",
        extra={"notification": False},
    )

    try:
        asyncio.run(main_async_start(use_resume=use_resume, use_overwatch=use_overwatch))
    except MagiIdentityInconsistency as e:
        # Exit 0 so Docker restart: on-failure does not bounce and re-process.
        logger.error(f"{ICON} Magi identity gate failed: {e}", extra={"notification": True})
        raise typer.Exit(code=0) from e


if __name__ == "__main__":
    try:
        logger.name = "db_monitor"
        app()
        print("👋 Goodbye!")
    except KeyboardInterrupt:
        print("👋 Goodbye!")
        sys.exit(0)

    except StartupFailure as e:
        print(f"{ICON} Startup failure: {e}")
        sys.exit(0)

    except Exception as e:
        logger.error("🔴 Unhandled exception in db_monitor", exc_info=e, stack_info=True)
        logger.exception(e, extra={"error": e, "notification": True})
        print(e)
        sys.exit(1)


# --- IGNORE ---

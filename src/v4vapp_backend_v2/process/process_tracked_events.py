"""
Central dispatcher for processing tracked blockchain and Lightning Network events into
ledger entries.

The primary entry point is :func:`process_tracked_event`, which receives a
:class:`~v4vapp_backend_v2.actions.tracked_any.TrackedAny` object (representing a single
on-chain or off-chain operation) and routes it to the appropriate handler:

- **Hive operations** (``TransferBase``, ``LimitOrderCreate``, ``LimitOrderCancelled``,
  ``FillOrder``, ``CustomJson``) → :func:`~v4vapp_backend_v2.process.process_hive.process_hive_op`
- **Inbound Lightning invoices** (``Invoice``) → :func:`process_lightning_invoice`
- **Outbound Lightning payments** (``Payment``) → :func:`process_lightning_payment`
- **Settled Dash invoices** (``DashInvoiceEvent``) → :func:`process_dash_invoice`
- **Forward events** (``TrackedForwardEvent``) →
  :func:`~v4vapp_backend_v2.process.process_forward_events.process_forward`
- **Witness events** (``ProducerReward``, ``ProducerMissed``) →
  :func:`~v4vapp_backend_v2.witness_monitor.witness_events.process_witness_event`
- Informational-only types (``AccountUpdate2``, ``AccountWitnessVote``, ``BlockMarker``,
  notification ``CustomJson``) are handled with early returns and no ledger entry created.

Concurrency is managed via :class:`~v4vapp_backend_v2.process.lock_str_class.LockStr` —
the outer lock is keyed on ``group_id`` (preventing duplicate ledger entries) and the inner
lock is keyed on ``cust_id`` (serialising operations per customer). An authorised
custom_json that spends a customer's Keepsats locks on that sending account instead,
because its ``cust_id`` is ``{receiver}:{sender}``. The customer lock has no expiry.
A dead holder leaves ``lock_str:pte_{lock_id}`` until that key is deleted.

``CustomJsonRetryError`` triggers up to 3 automatic retries with an exponential back-off.
Failed Lightning payments trigger a Hive refund via
:func:`~v4vapp_backend_v2.process.hive_notification.reply_with_hive` when no prior reply
has been sent.
"""

import asyncio
import re
from timeit import default_timer as timer
from uuid import uuid4

from v4vapp_backend_v2.accounting.ledger_account_classes import AssetAccount, LiabilityAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import (
    LedgerEntry,
    LedgerEntryCreationException,
    LedgerEntryDuplicateException,
    LedgerEntryException,
)
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType
from v4vapp_backend_v2.actions.tracked_any import TrackedAny, load_tracked_object
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.dash.models.tracked import DashInvoiceEvent
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import from_snake_case
from v4vapp_backend_v2.hive.hive_extras import HiveNotEnoughHiveInAccount
from v4vapp_backend_v2.hive.v4v_config import V4VConfig
from v4vapp_backend_v2.hive_models.block_marker import BlockMarker
from v4vapp_backend_v2.hive_models.op_account_update2 import AccountUpdate2
from v4vapp_backend_v2.hive_models.op_account_witness_vote import AccountWitnessVote
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson
from v4vapp_backend_v2.hive_models.op_fill_order import FillOrder
from v4vapp_backend_v2.hive_models.op_limit_order_cancelled import LimitOrderCancelled
from v4vapp_backend_v2.hive_models.op_limit_order_create import LimitOrderCreate
from v4vapp_backend_v2.hive_models.op_producer_missed import ProducerMissed
from v4vapp_backend_v2.hive_models.op_producer_reward import ProducerReward
from v4vapp_backend_v2.hive_models.op_transfer import TransferBase
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.magi.magi_classes import (
    MagiBTCTransferEvent,
    find_magi_docs,
    magi_ledgers_for,
    select_keeper,
)
from v4vapp_backend_v2.models.invoice_models import Invoice
from v4vapp_backend_v2.models.payment_models import Payment, PaymentStatus
from v4vapp_backend_v2.models.tracked_forward_models import TrackedForwardEvent
from v4vapp_backend_v2.process.hive_notification import reply_with_hive
from v4vapp_backend_v2.process.lock_str_class import CustIDLockException, LockStr
from v4vapp_backend_v2.process.process_dash import process_dash_invoice
from v4vapp_backend_v2.process.process_errors import CustomJsonRetryError
from v4vapp_backend_v2.process.process_forward_events import process_forward
from v4vapp_backend_v2.process.process_hive import HiveLedgerOrderMismatch, process_hive_op
from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt
from v4vapp_backend_v2.process.process_magi import process_magi_btc_transfer_event
from v4vapp_backend_v2.process.process_payment import process_payment_success
from v4vapp_backend_v2.witness_monitor.witness_events import process_witness_event

SUCCESS_ICON = "✅"
FAILURE_ICON = "❌"
ICON = "📊"
CUST_ID_LOCK_PREFIX = "pte"

# Operator-only Lightning memo tags for owner-loan FUNDING ledger entries.
# Customer invoices must not trip this path; generic words like "funding" are ignored.
FUNDING_MEMO_TAGS: tuple[str, ...] = ("v4v-funding", "v4v-balance-adjustment")
FUNDING_MEMO_REGEX = "|".join(re.escape(tag) for tag in FUNDING_MEMO_TAGS)


def _refresh_server_hive_config(tracked_op: AccountUpdate2) -> None:
    """Apply this process's Hive config from the server account update."""
    config = V4VConfig()
    if config.server_accname != tracked_op.account:
        return
    config.apply_posting_metadata(tracked_op.posting_json_metadata)


def _has_valid_cust_id(cust_id: object | None) -> bool:
    """True when a customer identity is actually set (non-empty after strip)."""
    if cust_id is None:
        return False
    return bool(str(cust_id).strip())


def customer_lock_id(tracked_op: TrackedAny, cust_id: str) -> str:
    """Return the account whose Keepsats this operation spends.

    A transfer between two customers has ``cust_id`` ``{receiver}:{sender}``.
    Locking on that id lets one sender run several transfers at once, and each
    of them reads the balance before the others are booked.

    The spender is ``from_account`` on an authorised custom_json, including one
    this server signed for the customer (``#paywithsats``). ``parent_id`` is a
    separate gate and stays unused unless a server account signed. A transfer
    whose ``from_account`` is the server keeps ``cust_id``, which already names
    the other party.
    """
    if not isinstance(tracked_op, CustomJson):
        return cust_id
    sender = tracked_op.from_account
    if not tracked_op.authorized or not sender:
        return cust_id
    if sender == InternalConfig().server_id:
        return cust_id
    return str(sender)


async def process_tracked_event(tracked_op: TrackedAny, attempts: int = 0) -> list[LedgerEntry]:
    """
    Processes a tracked operation and creates a ledger entry if applicable.
    This method handles various types of tracked operations, including
    Hive operations (transfers, limit orders, fill orders) and Lightning
    operations (invoices, payments). It ensures that appropriate debit and
    credit accounts are assigned based on the operation type. If a ledger
    entry with the same group_id already exists, the operation is skipped.
    Args:
        tracked_op (TrackedAny): The tracked operation to process, which can be
            an OpAny, Invoice, or Payment.
    Returns:
        LedgerEntry: The created or existing ledger entry, or None if no entry is created.
    Raises:
        LedgerEntryCreationException: If the ledger entry cannot be created.
        LedgerEntryException: If there is an error processing the tracked operation.
    """
    finalize = True
    retry_task = None
    start = timer()
    if isinstance(tracked_op, MagiBTCTransferEvent):
        outer_lock_key = f"{CUST_ID_LOCK_PREFIX}_{tracked_op.identity_key_p}"
    else:
        outer_lock_key = f"{CUST_ID_LOCK_PREFIX}_{tracked_op.group_id_p}"
    async with LockStr(outer_lock_key).locked(
        timeout=None, blocking_timeout=None, request_details=tracked_op.log_str
    ):
        # Apply before the already-processed return. A replay of this op still
        # has to update this process. The payload is the new config; fetch()
        # can see a stale account or fail and open the gateway.
        if isinstance(tracked_op, AccountUpdate2):
            _refresh_server_hive_config(tracked_op)
            return []

        existing_entry = await LedgerEntry.load(group_id=tracked_op.group_id_p)
        if existing_entry:
            logger.warning(
                f"Ledger entry for {tracked_op.short_id} already exists. {existing_entry.group_id}",
                extra={"notification": False},
            )
            if tracked_op.process_time is None:
                await perform_finalize(
                    tracked_op=tracked_op, start=start, ledger_entries=[existing_entry]
                )
            return [existing_entry]

        ledger_entries: list[LedgerEntry] = []

        existing_op = await load_tracked_object(tracked_obj=tracked_op.group_id_p)
        if (
            existing_op
            and existing_op.process_time
            and not isinstance(tracked_op, MagiBTCTransferEvent)
        ):
            # Magi skips inside try so finally → perform_finalize can migrate
            # identity fields on the keeper without re-running accounting.
            logger.info(
                f"Process time already set for {tracked_op.short_id} already processed.",
                extra={"notification": False},
            )
            return ledger_entries

        if isinstance(tracked_op, AccountWitnessVote):
            # Do nothing with Account witness votes for now
            return ledger_entries

        if isinstance(tracked_op, (ProducerReward, ProducerMissed)):
            # No ledger entry necessary for producer rewards or missed blocks
            asyncio.create_task(process_witness_event(tracked_op=tracked_op))
            return ledger_entries

        if isinstance(tracked_op, BlockMarker):
            # This shouldn't be arrived at.
            logger.warning(
                "BlockMarker is not a valid operation.",
                extra={"notification": False, **tracked_op.log_extra},
            )
            return ledger_entries

        if isinstance(tracked_op, CustomJson) and "notification" in tracked_op.cj_id:
            # CustomJson notification is a special case.
            logger.debug(f"Notification CustomJson: {tracked_op.log_str}")
            return ledger_entries

        unknown_cust_id = f"unknown_cust_id_{uuid4()}"
        cust_id = getattr(tracked_op, "cust_id", str(unknown_cust_id))
        cust_id = str(unknown_cust_id) if not cust_id else cust_id
        logger.debug(f"{'=*=' * 20}")
        logger.debug(
            f"Customer ID {cust_id} {tracked_op.op_type} processing: {tracked_op.log_str}"
        )
        logger.debug(f"{'=*=' * 10} {cust_id} {'=*=' * 10}")
        try:
            # No expiry. The next receipt for this customer waits until this
            # one has booked. Delete lock_str:pte_{lock_id} by hand if the
            # holder dies.
            lock_id = customer_lock_id(tracked_op, cust_id)
            async with LockStr(f"{CUST_ID_LOCK_PREFIX}_{lock_id}").locked(
                timeout=None,
                blocking_timeout=None,
                request_details=tracked_op.log_str,
            ):
                if isinstance(
                    tracked_op,
                    (TransferBase, LimitOrderCreate, LimitOrderCancelled, FillOrder, CustomJson),
                ):
                    ledger_entries = await process_hive_op(op=tracked_op)
                elif isinstance(tracked_op, Invoice):
                    ledger_entries = await process_lightning_invoice(invoice=tracked_op)
                elif isinstance(tracked_op, Payment):
                    ledger_entries = await process_lightning_payment(payment=tracked_op)
                elif isinstance(tracked_op, TrackedForwardEvent):
                    # No ledger entry necessary for HTLC events.  `process_forward`
                    # handles logging for each event when it is added to the
                    # ledger, and the generic summary log below also prints a
                    # success line with timing.  The previous explicit log
                    # here resulted in duplicate messages.
                    ledger_entries = await process_forward(tracked_forward_event=tracked_op)
                elif isinstance(tracked_op, MagiBTCTransferEvent):
                    docs = await find_magi_docs(
                        indexer_tx_hash=tracked_op.indexer_tx_hash,
                        identity_key=tracked_op.identity_key_p,
                    )
                    keeper = await select_keeper(docs)
                    ledgers = await magi_ledgers_for(keeper) if keeper else []
                    if keeper and (keeper.get("process_time") is not None or ledgers):
                        # Already booked under the keeper's stored group_id.
                        # Return inside try so finally → perform_finalize stamps
                        # process_time on the keeper via Magi save() field policy.
                        ledger_entries = (
                            [LedgerEntry.model_validate(x) for x in ledgers] if ledgers else []
                        )
                        return ledger_entries
                    ledger_entries = await process_magi_btc_transfer_event(
                        magi_transfer=tracked_op
                    )
                elif isinstance(tracked_op, DashInvoiceEvent):
                    ledger_entries = await process_dash_invoice(tracked_op)
                else:
                    logger.warning(
                        f"Unknown tracked object type: {type(tracked_op)}",
                        extra={"notification": False, **tracked_op.log_extra},
                    )
                    raise TypeError("Invalid tracked object")

                return ledger_entries

        except HiveLedgerOrderMismatch:
            # The mismatch is already logged. Do not also emit the success line.
            # Still stamp process_time so db_monitor does not retry the drop.
            finalize = False
            await perform_finalize(
                tracked_op=tracked_op,
                start=start,
                ledger_entries=[],
                dropped=True,
            )
            return []

        except CustomJsonRetryError as e:
            attempts += 1
            logger.warning(f"{ICON} CustomJson processing retry error: {e}")
            if attempts <= 3:
                retry_task = process_tracked_event(tracked_op=tracked_op, attempts=attempts)

            if retry_task:
                sleep_time = 10 * attempts
                logger.info(
                    f"{ICON} Retrying operation {tracked_op.short_id} after {sleep_time} seconds."
                )
                await LockStr(tracked_op.group_id_p).release_lock(tracked_op.group_id_p)
                await asyncio.sleep(sleep_time)
                asyncio.create_task(retry_task)
                finalize = False
                return ledger_entries
            else:
                logger.error(
                    f"{FAILURE_ICON} CustomJson processing failed after {e.attempts} attempts: {e}"
                )
                return ledger_entries

        except HiveNotEnoughHiveInAccount as e:
            logger.error(
                f"{FAILURE_ICON} Not enough funds for {cust_id}: {e}",
                extra={"notification": True, "error-code": f"not-enough-funds-{cust_id}"},
            )
            return ledger_entries

        except LedgerEntryDuplicateException as e:
            raise LedgerEntryDuplicateException(f"Ledger entry already exists: {e}") from e

        except NotImplementedError as e:
            raise NotImplementedError(f"Not implemented: {e}") from e

        except LedgerEntryException as e:
            logger.exception(f"{FAILURE_ICON} Error processing tracked operation: {e}")
            raise LedgerEntryException(
                f"{FAILURE_ICON} Error processing tracked operation: {e}"
            ) from e

        except CustIDLockException as e:
            logger.error(f"{FAILURE_ICON} Error acquiring lock for {cust_id}: {e}")
            await asyncio.sleep(10)
            raise CustIDLockException(f"Error acquiring lock for {cust_id}: {e}") from e

        finally:
            if finalize:
                await perform_finalize(
                    tracked_op=tracked_op, start=start, ledger_entries=ledger_entries
                )


async def perform_finalize(
    tracked_op: TrackedAny,
    start: float,
    ledger_entries: list[LedgerEntry],
    dropped: bool = False,
):
    """
    Finalizes the processing of a tracked operation by calculating the processing time,
    saving it to the tracked operation, and logging the results.

    Args:
        tracked_op (TrackedAny): The tracked operation that was processed.
        start (float): The start time of the processing, used to calculate the total time taken.
        ledger_entries (list[LedgerEntry]): The list of ledger entries created during processing.

    This function is called at the end of processing a tracked operation to ensure that
    the processing time is recorded and relevant information is logged for debugging and
    monitoring purposes.

    Side effects:
        - Updates the `process_time` attribute of the tracked operation.
        - Saves the tracked operation to persist the processing time.
        - Logs detailed information about the processing, including the tracked operation
          and any ledger entries created.

    """
    cust_id = getattr(tracked_op, "cust_id", "unknown_cust_id")
    process_time = timer() - start
    tracked_op.process_time = process_time
    await tracked_op.save()
    logger.debug(f"{ICON} {'+++' * 10} {cust_id} {'+++' * 10}")
    logger.debug(f"{ICON} {tracked_op.log_str}")
    ledger_entries_log_extra = []
    for entry in ledger_entries:
        ledger_log_extra = entry.log_extra.copy()
        ledger_entries_log_extra.append(ledger_log_extra)
        logger.debug(
            f"{ICON} {entry.log_str}",
            extra={"notification": False, **ledger_log_extra},
        )
    if dropped:
        logger.warning(
            f"{FAILURE_ICON} dropped {process_time:>7,.2f} s {tracked_op.log_str}",
            extra={"notification": False, "ledger_items": ledger_entries_log_extra},
        )
    else:
        logger.info(
            f"{SUCCESS_ICON} {process_time:>7,.2f} s {tracked_op.log_str}",
            extra={
                "notification": False,
                "ledger_items": ledger_entries_log_extra,
            },
        )
    logger.debug(f"{ICON} {'+++' * 10} {cust_id} {'+++' * 10}")


# MARK: Lightning Transactions

# MARK: Invoice (inbound Lightning)


async def process_lightning_invoice(
    invoice: Invoice, nobroadcast: bool = False
) -> list[LedgerEntry]:
    """
    Processes a Lightning Network invoice and updates the corresponding ledger entry.

    This function handles incoming Lightning invoices, updating the ledger entry with
    the appropriate credit and debit information based on the invoice details. If the
    invoice memo contains ``v4v-funding`` or ``v4v-balance-adjustment``, it assigns the
    correct asset and liability accounts. For other cases, it raises a NotImplementedError.

    Special: If the memo contains ``v4v-funding`` or ``v4v-balance-adjustment``, it records
    this as an incoming Owner's loan, debiting the External Lightning Payments asset account
    and crediting the Owner Loan Payable liability account.

    Args:
        invoice (Invoice): The Lightning invoice object containing payment details.
        ledger_entry (LedgerEntry): The ledger entry to be updated based on the invoice.

    Returns:
        LedgerEntry: The updated ledger entry reflecting the processed invoice.

    Raises:
        NotImplementedError: If the invoice memo does not match implemented cases.
    """
    # Invoice means we are receiving sats from external.
    # Invoice is locked by outer process.
    node_name = InternalConfig().node_name
    if not invoice.conv or invoice.conv.is_unset():
        await invoice.update_conv()
        await invoice.save()
    # MARK: Lightning Invoice Funding
    if check_funding_balance_adjustment(invoice):
        # Treat this as an incoming Owner's loan Funding to Treasury Lightning
        ledger_type = LedgerType.FUNDING
        group_id = f"{invoice.group_id}_{ledger_type.value}"
        ledger_entry = LedgerEntry(
            group_id=group_id,
            short_id=invoice.short_id,
            description=f"{invoice.memo} from invoice {invoice.short_id}",
            timestamp=invoice.timestamp,
            op_type=invoice.op_type,
            ledger_type=ledger_type,
            cust_id=invoice.cust_id or node_name,
            debit=AssetAccount(name="External Lightning Payments", sub=node_name),
            debit_unit=Currency.MSATS,
            debit_amount=float(invoice.amt_paid_msat),
            credit=LiabilityAccount(name="Owner Loan Payable", sub=node_name),
            credit_amount=float(invoice.amt_paid_msat),
            credit_unit=Currency.MSATS,
            link=invoice.link,
        )
        await ledger_entry.save()
        return [ledger_entry]
    # MARK: Regular Invoice LND to Hive or Keepsats
    if invoice.is_lndtohive or invoice.is_magisats:
        ledger_entries = await process_lightning_receipt(invoice=invoice)
        return ledger_entries
    if invoice.is_keysend:
        raise NotImplementedError("Keysend invoice processing is not implemented yet.")
    elif "Exchange" in invoice.memo:
        raise NotImplementedError("Exchange invoice processing is not implemented yet.")

    raise NotImplementedError("process_lightning_op is not implemented yet.")


def check_funding_balance_adjustment(transaction: Invoice | Payment) -> bool:
    """
    True when the Lightning memo is an operator owner-loan tag.

    Only the tokens ``v4v-funding`` and ``v4v-balance-adjustment`` match
    (case-insensitive, may appear in a longer memo). Generic phrases such as
    ``Campaign funding`` do not.

    Outbound payments with a non-empty ``cust_id`` are never owner-loan events;
    they are customer spends even if the destination invoice memo contains a tag.

    Args:
        transaction: Lightning invoice or outbound payment to inspect.
    Returns:
        True if this is an operator funding / balance-adjustment event.
    """
    memo_lower = ""
    if isinstance(transaction, Payment):
        if transaction.status != PaymentStatus.SUCCEEDED:
            return False
        if _has_valid_cust_id(transaction.cust_id):
            return False
        if not transaction.invoice_description:
            return False
        memo_lower = transaction.invoice_description.lower()

    if isinstance(transaction, Invoice):
        memo_lower = transaction.memo.lower()
        if not memo_lower and transaction.custom_records:
            custom_records = transaction.custom_records
            if custom_records and custom_records.keysend_message:
                memo_lower = custom_records.keysend_message.lower()
        # Exclude LND to Hive and MagiSats invoices from being treated as funding or balance adjustments
        if transaction.is_lndtohive or transaction.is_magisats:
            return False

    return any(tag in memo_lower for tag in FUNDING_MEMO_TAGS)


# MARK: Payment (outbound Lightning)


async def process_lightning_payment(
    payment: Payment, nobroadcast: bool = False
) -> list[LedgerEntry]:
    """
    Processes a Lightning Network payment and updates the corresponding ledger entry.

    This function handles outgoing Lightning payments, updating the ledger entry with
    the appropriate credit and debit information based on the payment details. If the
    payment memo contains ``v4v-funding`` or ``v4v-balance-adjustment``, it assigns the
    correct asset and liability accounts. For other cases, it raises a NotImplementedError.

    Payment verification moved to the `process_payment_success` function, which is called
    when the payment is successful.

    Args:
        payment (Payment): The Lightning payment object containing payment details.

    Returns:
        list[LedgerEntry]: The list of ledger entries reflecting the processed payment.

    Raises:
        NotImplementedError: If the payment memo does not match implemented cases.
    """
    if not payment.conv or payment.conv.is_unset():
        await payment.update_conv()
    node_name = InternalConfig().node_name
    if check_funding_balance_adjustment(payment):
        # Treat this as an inbound Owner's loan Funding to External Lightning Payments
        ledger_type = LedgerType.FUNDING
        group_id = f"{payment.group_id}_{ledger_type.value}"
        ledger_entry = LedgerEntry(
            group_id=group_id,
            short_id=payment.short_id,
            description=f"{payment.invoice_description} from payment {payment.short_id}",
            timestamp=payment.timestamp,
            op_type=payment.op_type,
            ledger_type=ledger_type,
            cust_id=payment.cust_id or node_name,
            debit=LiabilityAccount(name="Owner Loan Payable", sub=node_name),
            debit_amount=float(payment.value_msat),
            debit_unit=Currency.MSATS,
            credit=AssetAccount(name="External Lightning Payments", sub=node_name),
            credit_unit=Currency.MSATS,
            credit_amount=float(payment.value_msat),
            link=payment.link,
        )
        await ledger_entry.save()
        return [ledger_entry]

    v4vapp_group_id = ""
    if payment.succeeded and payment.custom_records:
        v4vapp_group_id = payment.custom_records.v4vapp_group_id or ""
        # keysend_message = payment.custom_records.keysend_message or ""
        # existing_ledger_entry = await LedgerEntry.collection().find_one(
        #     filter={"group_id": v4vapp_group_id}
        # )
        initiating_op = await load_tracked_object(tracked_obj=v4vapp_group_id)
        # This is the case for a successful payment
        if initiating_op:
            ledger_entries_list = await process_payment_success(
                payment=payment,
                initiating_op=initiating_op,
                nobroadcast=nobroadcast,
            )
            return ledger_entries_list

    if payment.failed and payment.custom_records:
        v4vapp_group_id = payment.custom_records.v4vapp_group_id or ""
        # keysend_message = payment.custom_records.keysend_message or ""
        existing_ledger_entry = await LedgerEntry.collection().find_one(
            filter={"group_id": v4vapp_group_id}
        )
        if existing_ledger_entry:
            old_ledger_entry = LedgerEntry.model_validate(existing_ledger_entry)
            hive_transfer = await load_tracked_object(tracked_obj=old_ledger_entry.group_id)
            # MARK: Hive to Lightning Payment Failed
            if isinstance(hive_transfer, TransferBase):
                # If a payment fails we need to update the hive_transfer if
                if not hive_transfer.replies:
                    # MARK: Record Failed payment and make a refund
                    # No Journal entry necessary because the Hive Refund will automatically create one
                    failure_reason = from_snake_case(payment.failure_reason.lower())
                    return_hive_message = f"Lightning payment failed {failure_reason}"
                    return_details = HiveReturnDetails(
                        tracked_op=hive_transfer,
                        original_memo=hive_transfer.memo,
                        reason_str=return_hive_message,
                        action=ReturnAction.REFUND,
                        pay_to_cust_id=hive_transfer.cust_id,
                        nobroadcast=nobroadcast,
                    )
                    trx = await reply_with_hive(details=return_details, nobroadcast=nobroadcast)
                    logger.warning(
                        f"Lightning payment failed, refunding Hive transfer. {hive_transfer.short_id}",
                        extra={"notification": True, "trx": trx, **hive_transfer.log_extra},
                    )
                    return []
                else:
                    logger.warning(
                        f"Hive transfer already has replies, skipping update. {hive_transfer.short_id}",
                        extra={"notification": False, **hive_transfer.log_extra},
                    )
                    return []

    if not check_funding_balance_adjustment(payment):
        raise NotImplementedError(
            f"Not implemented yet for Payment: {payment.short_id} {payment.group_id}. "
            f"Payment memo: {payment.invoice_description}"
        )

    if not v4vapp_group_id:
        raise LedgerEntryCreationException(
            "Payment does not have a valid v4vapp_group_id in custom records."
        )
    raise NotImplementedError(
        f"Not implemented yet for Payment: {payment.short_id} {payment.group_id}."
    )


# Last line of file

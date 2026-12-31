from copy import deepcopy
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from colorama import Fore, Style

from v4vapp_backend_v2.accounting.account_balances import keepsats_balance
from v4vapp_backend_v2.accounting.ledger_account_classes import LiabilityAccount, RevenueAccount
from v4vapp_backend_v2.accounting.ledger_entry_class import (
    LedgerEntry,
    LedgerEntryCreationException,
    LedgerType,
)
from v4vapp_backend_v2.actions.tracked_any import load_tracked_object
from v4vapp_backend_v2.actions.tracked_models import ReplyType, TrackedBaseModel
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.bad_actors_list import check_bad_hive_accounts
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import lightning_memo
from v4vapp_backend_v2.hive.hive_extras import perform_transfer_checks
from v4vapp_backend_v2.hive_models.account_name_type import AccName
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson
from v4vapp_backend_v2.hive_models.return_details_class import HiveReturnDetails, ReturnAction
from v4vapp_backend_v2.models.invoice_models import Invoice
from v4vapp_backend_v2.process.hive_notification import reply_with_hive
from v4vapp_backend_v2.process.hold_release_keepsats import release_keepsats
from v4vapp_backend_v2.process.process_errors import (
    CustomJsonAuthorizationError,
    CustomJsonBadHiveAccountError,
    CustomJsonRetryError,
    CustomJsonToLightningError,
    InsufficientBalanceError,
)
from v4vapp_backend_v2.process.process_invoice import process_lightning_receipt_stage_2
from v4vapp_backend_v2.process.process_transfer import follow_on_transfer


def caller_already_returns_parent_hive(
    keepsats_transfer: KeepsatsTransfer, parent_op: object
) -> bool:
    """True when this custom_json must not send the parent's Hive or HBD leftover.

    A receipt refund converts a negative keepsats balance, then returns the
    leftover itself. That conversion marks the keepsats transfer. A transfer
    reply already stored on the parent is the same payout, including a
    custom_json broadcast before the mark existed.
    """
    if keepsats_transfer.hive_change_sent_by_caller:
        return True
    replies = getattr(parent_op, "replies", None) or []
    return any(getattr(reply, "reply_type", None) == ReplyType.TRANSFER for reply in replies)


def drop_untrusted_parent_id(custom_json: CustomJson, keepsats_transfer: KeepsatsTransfer) -> None:
    """Clear ``parent_id`` unless a server account signed this custom_json.

    ``parent_id`` is the link this server writes on its own change and fee
    transfers. Hive lists an account in ``required_auths`` only when that
    account signed. A posting-only operation has an empty list, and a customer
    listed ahead of a server account did not make this server the signer.
    """
    auths = custom_json.required_auths or []
    server_accounts = InternalConfig().config.hive_config.server_account_names
    signed_by_server = bool(auths and auths[0] and auths[0] in server_accounts)
    if not signed_by_server:
        keepsats_transfer.parent_id = None


# MARK: CustomJson Operations
async def process_custom_json_func(
    custom_json: CustomJson, nobroadcast: bool = False
) -> list[LedgerEntry]:
    """
    Processes a CustomJson operation and creates a ledger entry if applicable.

    This method handles CustomJson operations, ensuring that appropriate debit and credit
    accounts are assigned based on the operation type. If a ledger entry with the same group_id
    already exists, the operation is skipped.

    Returns:
        LedgerEntry: The created or existing ledger entry, or None if no entry is created.
    """
    server_id = InternalConfig().server_id
    if (
        custom_json.cj_id
        == InternalConfig().config.hive_config.custom_json_prefix + "_notification"
    ):
        logger.debug(f"Notification CustomJson: {custom_json.json_data.memo}")
        return []

    if custom_json.cj_id == "vsc.call":
        # These are handled based on the Magi instructions, not here.
        logger.debug(f"VSC Call CustomJson: {custom_json.log_str}")
        custom_json.vsc_call_not_needed = True
        await custom_json.save()
        return []

    if not custom_json.authorized:
        message = f"CustomJson operation not authorized. {custom_json.from_account} not in {custom_json.required_auths}"
        logger.warning(message, extra={"notification": False, **custom_json.log_extra})
        raise CustomJsonAuthorizationError(message)

    bad_accounts_check = await check_bad_hive_accounts(check_for=[custom_json.from_account, custom_json.to_account])
    if bad_accounts_check:
        message = f"CustomJson operation involves bad hive accounts. {custom_json.from_account}, {custom_json.to_account}"
        logger.warning(message, extra={"notification": False, **custom_json.log_extra})
        raise CustomJsonBadHiveAccountError(message)

    if custom_json.cj_id == InternalConfig().config.hive_config.custom_json_prefix + "_transfer":
        keepsats_transfer = KeepsatsTransfer.model_validate(custom_json.json_data)
        drop_untrusted_parent_id(custom_json, keepsats_transfer)
        keepsats_transfer.msats = (
            Decimal(keepsats_transfer.sats * 1000)
            if keepsats_transfer.sats and not keepsats_transfer.msats
            else keepsats_transfer.msats
        )
        # MARK: CustomJson Transfer user to user
        """
        BEFORE THIS TEST, if this is a transfer to the server, we need to catch the case of a message to server,
        with a lightning address, and a non zero amount of sats (i.e. out of spec)
        This check is very important and happens in the KeepsatsTransfer model validation,
        but we want to be sure to catch it here as well to avoid any issues with processing these kinds of ops.

        if data["msats"] > Decimal(0) and data["memo"] != "":
            lightning_memo = LightningMemo(data["memo"])
            if lightning_memo.is_lightning_invoice:
                logger.warning(
                    f"KeepsatsTransfer Memo contains a lightning invoice, "
                    f"but msats is set to {data['msats']:,.0f}. "
                    f"Setting msats and sats to 0 to avoid confusion.",
                    extra={"data": data},
                )
                data["msats"] = Decimal(0)
                data["sats"] = Decimal(0)

        This test ensures that a transfer with a lightning memo is handled by the CustomJson to pay a lightning invoice
        logic (below) rather than the transfer logic, which would attempt to process this as a normal transfer.
        """
        if (
            custom_json.from_account
            and custom_json.to_account
            and keepsats_transfer.msats
            and custom_json.from_account != custom_json.to_account
        ):
            try:
                from_account = AccName(keepsats_transfer.from_account)
                to_account = AccName(keepsats_transfer.to_account)
                await perform_transfer_checks(
                    from_account=from_account,
                    to_account=to_account,
                )
            except Exception as e:
                logger.error(
                    f"Error performing transfer checks: {e} {custom_json.short_id}",
                    extra={"notification": False, **custom_json.log_extra},
                )
                raise
            if not custom_json.conv or custom_json.conv.is_unset():
                quote = await TrackedBaseModel.nearest_quote(timestamp=custom_json.timestamp)
                await custom_json.update_conv(quote=quote)
            ledger_entries = await custom_json_internal_transfer(
                custom_json=custom_json, keepsats_transfer=keepsats_transfer
            )
            # Check for a parent id to see if this is a reply transaction
            if keepsats_transfer.parent_id:
                # This is a reply transaction, we need to process it as such

                parent_op = await load_tracked_object(tracked_obj=keepsats_transfer.parent_id)
                if parent_op:
                    parent_op.add_reply(
                        reply_id=custom_json.group_id_p,
                        reply_type=ReplyType.CUSTOM_JSON,
                        reply_msat=int(keepsats_transfer.msats) if keepsats_transfer.msats else 0,
                        reply_message="Reply to transfer",
                    )
                    await parent_op.save()
                    # Now we may need to process if the parent op is an Invoice we need to send the keepsats
                    # to the correct destination.
                    if isinstance(parent_op, Invoice) and custom_json.from_account == server_id:
                        await process_lightning_receipt_stage_2(
                            invoice=parent_op, nobroadcast=nobroadcast
                        )
                        return ledger_entries
                    if isinstance(parent_op, CustomJson) and custom_json.to_account == server_id:
                        # Process this as if it were a request to convert Keepsats to Hive/HBD
                        logger.debug(
                            f"Processing Keepsats to Hive conversion: {custom_json.json_data.memo}"
                        )
                        # await conversion_keepsats_to_hive(server_id= server_id, cust_id=tracked_op=custom_json, nobroadcast=nobroadcast)

            if custom_json.to_account == server_id:
                # Process this as if it were an inbound Hive transfer with a memo.
                try:
                    # This is where the lightning invoice is paid. But at this point we've already transferred the sats to THE SERVER.
                    await follow_on_transfer(tracked_op=custom_json, nobroadcast=nobroadcast)
                    # After this is successful, we will have transferred the sats to the server AND from server to the external.
                    # Need to reverse the c_j_tran transaction
                    logger.info(
                        f"Releasing keepsats after successful follow on transfer for {custom_json.short_id}"
                    )
                    await release_keepsats(tracked_op=custom_json)
                except CustomJsonToLightningError:
                    # here is where we reverse the original transfer to the server if we failed to pay a lightning invoice
                    # or process a lightning address.
                    reverse_transfer = deepcopy(keepsats_transfer)
                    reverse_transfer.to_account = keepsats_transfer.from_account
                    reverse_transfer.from_account = keepsats_transfer.to_account
                    reverse_transfer.memo = f"Reversal of transfer to server due to failure to process lightning invoice or address | Original memo: {keepsats_transfer.memo}"
                    reverse_ledger = await custom_json_internal_transfer(
                        custom_json=custom_json, keepsats_transfer=reverse_transfer, reverse=True
                    )
                    ledger_entries.extend(reverse_ledger)
                    logger.warning(
                        f"Reversed transfer to server due to failure to process lightning invoice or address {custom_json.short_id}",
                        extra={
                            "notification": False,
                            "reverse_transfer": reverse_transfer.dict(),
                            **custom_json.log_extra,
                        },
                    )

            return ledger_entries

        # MARK: CustomJson to pay a lightning invoice
        # If this has a memo that should contain the invoice and the instructions like "#clean"
        # invoice_message we will use to send on if we generate an invoice form a lightning address
        elif keepsats_transfer.memo and keepsats_transfer.to_account == server_id:
            # This is a transfer operation, we need to process it as such

            if not custom_json.conv or custom_json.conv.is_unset():
                await custom_json.update_conv()
                if custom_json.conv and custom_json.conv.is_unset():
                    raise LedgerEntryCreationException(
                        "Conversion not set in CustomJson operation."
                    )

            await follow_on_transfer(tracked_op=custom_json, nobroadcast=nobroadcast)
            return []

    logger.error(
        f"CustomJson operation not implemented for v4vapp_group_id: {custom_json.group_id}.",
        extra={"notification": False, **custom_json.log_extra},
    )
    raise NotImplementedError(
        f"Some other custom_json functionality which hasn't been implemented yet {custom_json.group_id}."
    )


# MARK: CustomJson InternalTransfer Logic
async def custom_json_internal_transfer(
    custom_json: CustomJson,
    keepsats_transfer: KeepsatsTransfer,
    nobroadcast: bool = False,
    reverse: bool = False,
) -> list[LedgerEntry]:
    """
    Must perform balance check before processing the transfer.

    Processes an internal transfer operation based on custom JSON input.
    This asynchronous function handles the transfer of Keepsats between two accounts,
    records the transaction in the ledger, and sends a notification to the recipient if the transfer amount
    exceeds the minimum invoice payment threshold.

    If the original transaction is a Hive transfer, it will perform the return operation.
    Args:
        custom_json (CustomJson): The custom JSON object containing operation details.
        keepsats_transfer (KeepsatsTransfer): The transfer details including source, destination, amount, and memo.
        nobroadcast (bool, optional): If True, suppresses broadcasting the notification. Defaults to False.
        reverse (bool, optional): If True, indicates that this is a reverse transfer. Defaults to False.
    Returns:
        LedgerEntry: The ledger entry representing the transfer transaction.
    Notes:
        - If the transfer amount is below the minimum notification threshold, no notification is sent.
        - The function saves the ledger entry and optionally sends a notification to the recipient.
    """
    # This is a transfer between two accounts
    logger.debug(
        f"{custom_json.short_id} Processing CustomJson transfer: {keepsats_transfer.log_str}"
    )
    if not keepsats_transfer:
        raise CustomJsonToLightningError("Keepsats transfer amount is zero.")

    if keepsats_transfer.msats is None and keepsats_transfer.sats is not None:
        keepsats_transfer.msats = keepsats_transfer.sats * Decimal(1000)

    if keepsats_transfer.sats is None and keepsats_transfer.msats is not None:
        keepsats_transfer.sats = (keepsats_transfer.msats / Decimal(1000)).quantize(
            Decimal(1), rounding=ROUND_HALF_UP
        )

    if (
        (keepsats_transfer.msats is None and keepsats_transfer.sats is None)
        or keepsats_transfer.msats
        and keepsats_transfer.msats <= Decimal(0)
    ):
        raise CustomJsonToLightningError("Keepsats transfer amount is not set.")

    server_id = InternalConfig().server_id
    message = ""
    fee_transfer = False
    fee_sats = custom_json.fee_memo
    if (
        fee_sats > 0
        and keepsats_transfer.sats
        and keepsats_transfer.sats <= fee_sats
        and custom_json.to_account == server_id
    ):
        fee_transfer = True

    net_msats, account_balance = await keepsats_balance(cust_id=keepsats_transfer.from_account)
    # Add a buffer of 1 sat 1_000 msats to avoid rounding issues
    if (
        keepsats_transfer.from_account != server_id
        and keepsats_transfer.msats
        and net_msats + 1_000 < keepsats_transfer.msats
    ):
        message = (
            f"Insufficient Keepsats balance for {'fee' if fee_transfer else 'transfer'}: "
            f"{keepsats_transfer.from_account} has {net_msats // 1000:,.0f} sats, "
            f"but transfer requires {keepsats_transfer.sats:,} sats. {custom_json.short_id}"
        )
        if not fee_transfer:
            raise CustomJsonRetryError(message)

    if message:
        if fee_transfer:
            logger.info(message)
        # The order in which refunds arrive from payment, and fees are taken is not always predictable
        # ALWAYS account for fees when processing refunds
        if not fee_transfer:
            logger.warning(message, extra={"notification": False, **custom_json.log_extra})
            # Sending this to follow_on_transfer which will deal with the balance failure and send notification
            return_details = HiveReturnDetails(
                tracked_op=custom_json,
                original_memo=keepsats_transfer.memo,
                reason_str=message,
                action=ReturnAction.CHANGE,
                pay_to_cust_id=keepsats_transfer.from_account,
                nobroadcast=nobroadcast,
            )
            trx = await reply_with_hive(details=return_details, nobroadcast=nobroadcast)
            logger.warning(
                f"{Fore.WHITE}Reply after custom_json transfer failure due to insufficient balance{Style.RESET_ALL}",
                extra={
                    "notification": False,
                    "trx": trx,
                    **custom_json.log_extra,
                    **return_details.log_extra,
                },
            )
            raise InsufficientBalanceError(message)

    debit_credit_amount_msats = keepsats_transfer.msats or Decimal(0)
    debit_credit_amount_sats = (debit_credit_amount_msats / Decimal(1000)).quantize(
        Decimal(1), rounding=ROUND_HALF_UP
    )

    ledger_entries: list[LedgerEntry] = []

    fee_text = f"Fee {debit_credit_amount_sats:,.0f} sats " if fee_transfer else "Transfer "
    amount_text = (
        f"{debit_credit_amount_sats:,.0f} sats "
        if debit_credit_amount_msats >= Decimal(1000)
        else f"{debit_credit_amount_msats:,.0f} msats "
    )
    description = f"{fee_text}{keepsats_transfer.from_account} -> {keepsats_transfer.to_account} {amount_text}"

    # Do not use a long user_memo if this is a fee transfer, the Description will suffice
    if fee_transfer:
        ledger_type = LedgerType.CUSTOM_JSON_FEE
        user_memo = ""
    elif (
        keepsats_transfer.parent_id
    ):  # if this has a parent, it is from an external inbound transfer
        ledger_type = LedgerType.RECEIVE_LIGHTNING
        user_memo = (
            lightning_memo(keepsats_transfer.user_memo)
            + f" | received {amount_text} from Lightning"
            or f"Received {amount_text} from Lightning"
        )
    else:
        ledger_type = (
            LedgerType.CUSTOM_JSON_TRANSFER if not reverse else LedgerType.CUSTOM_JSON_REVERSAL
        )
        lightning_strip_memo = lightning_memo(keepsats_transfer.user_memo)
        user_memo = (
            lightning_strip_memo
            + f" | {amount_text} from {keepsats_transfer.from_account} -> {keepsats_transfer.to_account}"
            or f"{amount_text} from {keepsats_transfer.from_account} -> {keepsats_transfer.to_account}"
        )

    transfer_ledger_entry = LedgerEntry(
        cust_id=custom_json.cust_id if ledger_type == LedgerType.CUSTOM_JSON_FEE else "",
        # Correctly set from and to for custom json transfers
        cust_id_from=keepsats_transfer.from_account,
        cust_id_to=keepsats_transfer.to_account,
        short_id=custom_json.short_id,
        ledger_type=ledger_type,
        group_id=f"{custom_json.group_id}_{ledger_type.value}",
        user_memo=user_memo,
        timestamp=custom_json.timestamp,
        description=description,
        op_type=custom_json.op_type,
        debit=LiabilityAccount(name="VSC Liability", sub=keepsats_transfer.from_account),
        debit_conv=custom_json.conv,
        debit_amount=debit_credit_amount_msats,
        debit_unit=Currency.MSATS,
        credit=LiabilityAccount(name="VSC Liability", sub=keepsats_transfer.to_account),
        credit_conv=custom_json.conv,
        credit_unit=Currency.MSATS,
        credit_amount=debit_credit_amount_msats,
        link=custom_json.link,
    )
    # TODO: #144 need to look into where else `user_memo` needs to be used
    await transfer_ledger_entry.save()
    ledger_entries.append(transfer_ledger_entry)
    return_details = None
    if keepsats_transfer.parent_id:
        parent_op = await load_tracked_object(tracked_obj=keepsats_transfer.parent_id)
        if (
            hasattr(parent_op, "cust_id")
            and getattr(parent_op, "cust_id", None)
            and parent_op
            and parent_op.op_type
            in [
                "transfer",
                "recurrent_transfer",
                "fill_recurrent_transfer",
            ]
            and not fee_transfer
            and not caller_already_returns_parent_hive(keepsats_transfer, parent_op)
        ):
            return_details = HiveReturnDetails(
                tracked_op=parent_op,
                original_memo=keepsats_transfer.memo,
                reason_str=description,
                action=ReturnAction.CHANGE,
                pay_to_cust_id=parent_op.cust_id,
                amount=parent_op.change_amount,
                nobroadcast=nobroadcast,
            )
        elif (
            parent_op
            and not fee_transfer
            and caller_already_returns_parent_hive(keepsats_transfer, parent_op)
        ):
            logger.info(
                f"Not sending Hive change for {custom_json.short_id}; "
                f"parent {keepsats_transfer.parent_id} already returns that leftover",
                extra={"notification": False, **custom_json.log_extra},
            )
    elif not fee_transfer:
        # If there is no parent_id, we assume this is a new transfer but we don't acknowledge fees
        return_details = HiveReturnDetails(
            tracked_op=custom_json,
            original_memo=keepsats_transfer.memo,
            reason_str=description,
            action=ReturnAction.CUSTOM_JSON,
            pay_to_cust_id=keepsats_transfer.to_account,
            nobroadcast=nobroadcast,
        )

    if fee_transfer:
        await TrackedBaseModel.update_quote()
        fee_direction = custom_json.fee_direction
        quote = TrackedBaseModel.last_quote
        fee_conv = CryptoConversion(
            value=keepsats_transfer.msats or 0, conv_from=Currency.MSATS, quote=quote
        ).conversion
        cust_id = custom_json.from_account
        ledger_type = LedgerType.FEE_INCOME
        fee_ledger_entry = LedgerEntry(
            short_id=custom_json.short_id,
            op_type=custom_json.op_type,
            cust_id=cust_id,
            ledger_type=ledger_type,
            group_id=f"{custom_json.group_id}_{ledger_type.value}",
            timestamp=datetime.now(tz=UTC),
            description=f"Fee for Keepsats {(keepsats_transfer.msats or 0) / 1000:,.0f} sats for {cust_id}",
            debit=LiabilityAccount(
                name="VSC Liability",
                sub=server_id,
            ),
            debit_unit=Currency.MSATS,
            debit_amount=keepsats_transfer.msats or 0,
            debit_conv=fee_conv,
            credit=RevenueAccount(
                name="Fee Income Keepsats",
                sub=fee_direction,
            ),
            credit_unit=Currency.MSATS,
            credit_amount=keepsats_transfer.msats or 0,
            credit_conv=fee_conv,
            link=custom_json.link,
        )
        await fee_ledger_entry.save()
        ledger_entries.append(fee_ledger_entry)
        if keepsats_transfer.parent_id:
            parent_op = await load_tracked_object(tracked_obj=keepsats_transfer.parent_id)
            if parent_op:
                logger.info(f"Releasing keepsats hold for {parent_op.short_id}")
                await release_keepsats(tracked_op=parent_op, fee=True)

    if return_details:
        trx = await reply_with_hive(
            details=return_details,
            nobroadcast=nobroadcast,
        )

    return ledger_entries

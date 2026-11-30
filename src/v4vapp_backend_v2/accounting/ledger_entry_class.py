import textwrap
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from math import isclose
from typing import Any, Self

from pydantic import (
    BaseModel,
    Field,
    ValidationError,
    computed_field,
    field_validator,
    model_validator,
)
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import DuplicateKeyError
from pymongo.results import InsertOneResult, UpdateResult

from v4vapp_backend_v2.accounting.ledger_account_classes import (
    NORMAL_CREDIT_ACCOUNTS,
    NORMAL_DEBIT_ACCOUNTS,
    AssetAccount,
    LedgerAccountAny,
)
from v4vapp_backend_v2.accounting.ledger_cache import invalidate_ledger_cache
from v4vapp_backend_v2.accounting.ledger_type_class import LedgerType, LedgerTypeIcon
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.dash.amounts import DUFFS_PER_DASH
from v4vapp_backend_v2.database.db_tools import convert_decimal128_to_decimal
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConv
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import (
    convert_decimals_for_mongodb,
    snake_case,
)
from v4vapp_backend_v2.helpers.lightning_memo_class import LightningMemo
from v4vapp_backend_v2.hive_models.account_name_type import AccNameType


class LedgerEntryException(Exception):
    """Custom exception for LedgerEntry errors."""


class LedgerEntryCreationException(LedgerEntryException):
    """Custom exception for LedgerEntry creation errors."""


class LedgerEntryConfigurationException(LedgerEntryException):
    """Custom exception for LedgerEntry configuration errors."""


class LedgerEntryDuplicateException(LedgerEntryException):
    """Custom exception for LedgerEntry duplicate errors."""


class LedgerEntryNotFoundException(LedgerEntryException):
    """Custom exception for LedgerEntry not found errors."""


class LedgerEntry(BaseModel):
    """
        short_id (str): Short ID for the ledger entry.
        user_memo (str): A memo which can be shown to users for the ledger entry.
        debit (LedgerAccountAny): Account to be debited.
        credit (LedgerAccountAny): Account to be credited.

        __init__(self, **data): Initializes a LedgerEntry instance.
        debit_amount_signed(self) -> Decimal: Returns the debit amount as a signed value.
        credit_amount_signed(self) -> Decimal: Returns the credit amount as a signed value.
        debit_sign(self) -> int: Returns the sign of the debit amount.
        credit_sign(self) -> int: Returns the sign of the credit amount.
        conv_signed(self) -> Dict[str, CryptoConv]: Returns conversion details as signed values.
        log_str(self) -> str: Returns a string representation for logging purposes.
        collection_name(cls) -> str: Returns the name of the associated database collection.
        collection(cls) -> AsyncCollection: Returns the database collection object.
        save(self) -> InsertOneResult: Asynchronously saves the LedgerEntry to the database.

    Exceptions:
        LedgerEntryCreationException: Raised if the entry is not completed or errors occur during DB operations.
        LedgerEntryConfigurationException: Raised if the database client is not configured.
        LedgerEntryDuplicateException: Raised if a duplicate ledger entry is detected.

    LedgerEntry represents a single accounting transaction in the ledger system, encapsulating both debit and credit sides, conversion details, and metadata for database operations.

    Attributes:
        group_id (str): Group ID for the ledger entry.
        ledger_type (LedgerType): Transaction type of the ledger entry.
        timestamp (datetime): Timestamp of the ledger entry.
        description (str): Description of the ledger entry.
        cust_id (AccNameType): Customer ID associated with the ledger entry.
        debit_amount (float): Amount of the debit transaction.
        debit_unit (Currency): Unit of the debit transaction.
        debit_conv (CryptoConv): Conversion details for the debit transaction.
        credit_amount (float): Amount of the credit transaction.
        credit_unit (Currency): Unit of the credit transaction.
        credit_conv (CryptoConv): Conversion details for the credit transaction.
        debit (LedgerAccountAny | None): Account to be debited.
        credit (LedgerAccountAny | None): Account to be credited.
        op (TrackedAny | None): Associated operation.
        op_type (str): Type of the operation, defaults to 'ledger_entry'.
        reversed (datetime | None): Timestamp of the reversal if the entry has been reversed.
        extra_data (List[Any]): Additional data related to the ledger entry.
        model_config (ConfigDict): Model configuration.

    Methods:
        __init__(self, **data): Initializes a LedgerEntry instance, sets op_type.
        credit_debit_equality(self) -> Self: Validates equality of debit and credit amounts and conversions.
        ledger_type_str(self) -> str: Returns a human-readable string representation of the ledger type.
        is_completed(self) -> bool: Checks if the ledger entry is completed and balanced.
        credit_debit_balance_str(self) -> str: Returns a message if debit and credit conversions mismatch.
        credit_debit(self) -> tuple[LedgerAccountAny | None, LedgerAccountAny | None]: Returns credit and debit accounts.
        __repr__(self) -> str: Returns a data representation of the LedgerEntry.
        __str__(self) -> str: Returns a formatted journal entry string.
        name(cls) -> str: Returns the class name in snake_case format.
        log_extra(self) -> Dict[str, Any]: Generates additional logging information.
        group_id_query(self) -> dict[str, Any]: Returns a MongoDB query for this record.
        short_id(self) -> str: Returns a short identifier for the LedgerEntry.
        collection(cls) -> str: Returns the name of the associated database collection.
        db_checks(self) -> None: Performs checks to ensure the entry is valid for saving.
        update_op(self) -> UpdateResult: Asynchronously updates the ledger entry in the database.
        save(self) -> ObjectId: Saves the LedgerEntry to the database (should only be called once).
        draw_t_diagram(self) -> str: Draws a T-diagram for the LedgerEntry, showing both sides and conversion details.
        print_journal_entry(self) -> str: Prints a formatted journal entry, showing currencies and conversion.

        LedgerEntryCreationException: If the entry is not completed or errors occur during DB operations.

    Usage:
        - Create a LedgerEntry to represent a transaction.
        - Validate and save to the database.
        - Use provided methods for logging, display, and database operations.
    """

    group_id: str = Field("", description="Group ID for the ledger entry")
    short_id: str = Field("", description="Short ID for the ledger entry")
    ledger_type: LedgerType = Field(
        default=LedgerType.UNSET, description="Transaction type of the ledger entry"
    )
    timestamp: datetime = Field(datetime.now(tz=UTC), description="Timestamp of the ledger entry")
    description: str = Field("", description="Description of the ledger entry")
    user_memo: str = Field(
        "", description="A memo which can be shown to users for the ledger entry"
    )
    cust_id: AccNameType = Field(
        "", description="Customer ID of any type associated with the ledger entry"
    )
    cust_id_from: AccNameType = Field(
        "", description="Sender account for peer-to-peer internal transfers"
    )
    cust_id_to: AccNameType = Field(
        "", description="Recipient account for peer-to-peer internal transfers"
    )
    debit_amount: Decimal = Field(Decimal(0), description="Amount of the debit transaction")
    debit_unit: Currency = Field(
        default=Currency.HIVE, description="Unit of the debit transaction"
    )
    debit_conv: CryptoConv = Field(
        default_factory=CryptoConv, description="Conversion details for the debit transaction"
    )
    credit_amount: Decimal = Field(Decimal(0), description="Amount of the credit transaction")
    credit_unit: Currency = Field(
        default=Currency.HIVE, description="Unit of the credit transaction"
    )
    credit_conv: CryptoConv = Field(
        default_factory=CryptoConv, description="Conversion details for the credit transaction"
    )
    debit: LedgerAccountAny = Field(
        AssetAccount(
            name="Unset",
        ),
        description="Account to be debited",
    )
    credit: LedgerAccountAny = Field(
        AssetAccount(
            name="Unset",
        ),
        description="Account to be credited",
    )
    op_type: str = Field(
        default="ledger_entry",
        description="Type of the operation, defaults to 'ledger_entry'",
    )
    reversed: datetime | None = Field(
        None, description="Timestamp of the reversal if the entry has been reversed"
    )
    link: str = Field("", description="Link to the Hive block explorer transaction if appropriate")
    extra_data: list[Any] = Field(
        default_factory=list, description="Additional data related to the ledger entry"
    )
    notes: str = Field("", description="Additional notes for the ledger entry")

    @field_validator("debit_conv", "credit_conv", "credit_amount", "debit_amount", mode="before")
    @classmethod
    def convert_mongodb_decimals(cls, v):
        """Convert Decimal128 objects from MongoDB to Decimal objects for Pydantic validation."""
        return convert_decimal128_to_decimal(v)

    @model_validator(mode="before")
    @classmethod
    def split_peer_cust_id(cls, data: Any) -> Any:
        """Auto-split colon-form cust_id (e.g. 'alice:bob') into cust_id_from/cust_id_to.

        DEPRECIATED AND CAN BE REMOVED ONCE ALL COLON-FORM ENTRIES ARE MIGRATED
        TO THE NEW SCHEMA.

        Handles both new entries (where get_transfer_cust_id returns the colon form)
        and old DB documents (backward-compatible read path). When split, cust_id is
        cleared to '' so the indexed equality queries on the two new fields are used.
        """
        if isinstance(data, dict):
            cust_id = data.get("cust_id", "")
            if (
                isinstance(cust_id, str)
                and ":" in cust_id
                and not data.get("cust_id_from")
                and not data.get("cust_id_to")
            ):
                parts = cust_id.split(":", 1)
                data = dict(data)
                data["cust_id_to"] = parts[0]
                data["cust_id_from"] = parts[1]
                data["cust_id"] = ""
        return data

    def __init__(self, **data):
        super().__init__(**data)

    @model_validator(mode="after")
    def credit_debit_equality(self) -> Self:
        if self.credit_unit == self.debit_unit and self.credit_amount == self.debit_amount:
            return self
        if self.credit_conv == self.debit_conv:
            credit_amount_in_debit_unit = getattr(self.credit_conv, self.debit_unit)
            debit_amount_in_credit_unit = getattr(self.debit_conv, self.credit_unit)
            if isclose(
                self.debit_amount,
                credit_amount_in_debit_unit,
                rel_tol=CryptoConv.REL_TOL,
                abs_tol=CryptoConv.UNIT_TOLERANCE[self.debit_unit.value],
            ):
                return self
            if isclose(
                self.credit_amount,
                debit_amount_in_credit_unit,
                rel_tol=CryptoConv.REL_TOL,
                abs_tol=CryptoConv.UNIT_TOLERANCE[self.credit_unit.value],
            ):
                return self
            logger.warning(
                f"Debit and Credit amounts do not match "
                f"{credit_amount_in_debit_unit} != {self.debit_amount} "
                f"and {debit_amount_in_credit_unit} != {self.credit_amount}",
                extra={"notification": False, **self.log_extra},
            )
        logger.warning(
            "Debit and credit conv values out of tolerance",
            extra={"notification": False, **self.log_extra},
        )
        return self

    @computed_field
    def debit_amount_signed(self) -> Decimal:
        """
        Returns the debit amount as a signed value.
        This is used to ensure that the debit amount is always positive in accounting terms.
        """
        return self.debit_amount * self.debit_sign

    @computed_field
    def credit_amount_signed(self) -> Decimal:
        """
        Returns the credit amount as a signed value.
        This is used to ensure that the credit amount is always positive in accounting terms.
        """
        return self.credit_amount * self.credit_sign

    @computed_field
    def all_cust_ids(self) -> list[AccNameType]:
        """
        Returns a list of all customer IDs associated with this ledger entry, including cust_id, cust_id_from, and cust_id_to.
        This is useful for querying and indexing purposes when we want to find all entries related to a specific customer ID.
        """
        cust_ids = {x for x in (self.cust_id, self.credit.sub, self.debit.sub) if x}
        return list(cust_ids)

    @property
    def icon(self) -> str:
        icon = LedgerTypeIcon.get(self.ledger_type, "❓")
        return icon

    @property
    def debit_sign(self) -> int:
        """
        Returns the sign of the debit amount.
        This is used to determine if the debit amount is positive or negative.

        """
        if self.debit.account_type in NORMAL_DEBIT_ACCOUNTS:
            return 1
        else:
            return -1

    @property
    def credit_sign(self) -> int:
        """
        Returns the sign of the credit amount.
        This is used to determine if the credit amount is positive or negative.
        """
        if self.credit.account_type in NORMAL_CREDIT_ACCOUNTS:
            return 1
        else:
            return -1

    @computed_field
    def conv_signed(self) -> dict[str, CryptoConv]:
        """
        Returns the conversion details as a signed CryptoConv object.
        This is used to ensure that the conversion amounts are correctly signed for accounting.
        """
        return {
            "debit": self.debit_conv * self.debit_sign,
            "credit": self.credit_conv * self.credit_sign,
        }

    @property
    def conv_signed_p(self) -> dict[str, CryptoConv]:
        """
        Returns the conversion details as a property (not computed field)
        this stops type checking problems
        """
        return {
            "debit": self.debit_conv * self.debit_sign,
            "credit": self.credit_conv * self.credit_sign,
        }

    @property
    def ledger_type_str(self) -> str:
        """Returns the string representation of the ledger type.

        This property is used to provide a human-readable format of the ledger type,
        which can be useful for logging or displaying in user interfaces.

        Returns:
            str: The string representation of the ledger type.
        """
        return self.ledger_type.printout
        # ans = " ".join(word.capitalize() for word in self.ledger_type.name.split("_"))
        # ans = f"{ans} ({self.ledger_type.name} {self.ledger_type.value})"
        # return ans

    @property
    def is_completed(self) -> bool:
        if not self.debit and not self.credit:
            return False
        if self.debit_amount is None or self.credit_amount is None:
            return False
        if message := self.credit_debit_balance_str:
            logger.error(message, extra={"notification": False, **self.log_extra})
            return False
        return True

    @property
    def credit_debit_balance_str(self) -> str:
        """
        Returns a message indicating a mismatch between debit and credit conversion amounts if
        their values differ by more than a specified tolerance.

        Returns:
            str: An error message detailing the mismatch between debit and credit conversions,
            including group ID and ledger type, if the amounts differ by more than 10 msats.
            Returns an empty string if the amounts are within the tolerance.
        """
        if not isclose(self.debit_conv.msats, self.credit_conv.msats, rel_tol=0.1, abs_tol=10):
            message = (
                f"Debit and Credit Conversion mismatch {self.group_id} {self.ledger_type_str}: "
                f"{self.debit_conv.msats} vs {self.credit_conv.msats}"
            )
            return message
        return ""

    @property
    def credit_debit(self) -> tuple[LedgerAccountAny | None, LedgerAccountAny | None]:
        """
        Returns a tuple of the credit and debit accounts.
        """
        return self.credit, self.debit

    def __repr__(self) -> str:
        """
        Returns a data representation of the LedgerEntry.
        """
        return (
            f"LedgerEntry(group_id={self.group_id}, timestamp={self.timestamp}, description={self.description}, "
            f"debit_amount={self.debit_amount}, debit_unit={self.debit_unit}, "
            f"credit_amount={self.credit_amount}, credit_unit={self.credit_unit}, "
            f"debit={self.debit}, credit={self.credit})"
        )

    def __str__(self) -> str:
        """
        Returns a string representation of the LedgerEntry.
        """
        return self.print_journal_entry()

    @classmethod
    def name(cls) -> str:
        """
        Returns the name of the class in snake_case format.

        This method converts the class name to a snake_case string
        representation, which is typically used for naming operations
        or identifiers in a consistent and readable format.

        Returns:
            str: The snake_case representation of the class name.
        """
        return snake_case(cls.__name__)

    @property
    def log_extra(self) -> dict[str, Any]:
        """
        Generates a dictionary containing additional logging information.
        Usage: in a log entry use as an unpacked dictionary like this:
        `logger.info(f"{op.block_num} | {op.log_str}", extra={**op.log_extra})`

        Returns:
            Dict[str, Any]: A dictionary where the key is the name of the current instance
            and the value is the serialized representation of the instance, excluding the
            "raw_op" field.
        """
        return {self.name(): self.model_dump(by_alias=True, exclude_none=True, exclude_unset=True)}

    def formatted_amount(self) -> str:
        """
        Returns a formatted string representation of the credit amount with its unit.

        This method formats the credit amount along with its unit for display purposes.
        If the unit is MSATS, it converts the amount to SATS for a more user-friendly display.

        Returns:
            str: A formatted string representing the credit amount and its unit.
        """
        if self.credit_unit == Currency.MSATS:
            return f"{self.credit_amount // 1000:.0f} sats"
        if self.credit_unit == Currency.DUFFS:
            return f"{self.credit_amount / DUFFS_PER_DASH:.3f} DASH"
        else:
            return f"{self.credit_amount:.3f} {self.credit_unit}"

    @property
    def log_str(self) -> str:
        """
        Returns a string representation of the LedgerEntry for logging purposes.

        This method is used to provide a concise and informative string that can be used in logs,
        which includes the group_id, ledger_type, timestamp, and description.

        Returns:
            str: A formatted string representation of the LedgerEntry.
        """
        formatted_time = self.timestamp.strftime("%Y-%m-%d %H:%M:%S")
        formatted_amount = self.formatted_amount()
        return (
            f"{formatted_time} | "
            f"{self.ledger_type_str:<35} | {formatted_amount:>20} | "
            f"{self.credit} | {self.debit} | "
            f"{self.description}"
        )

    @property
    def group_id_query(self) -> dict[str, Any]:
        """
        Returns a Mongodb Query for this record.

        This method is used to determine the key in the database where
        the operation data will be stored. It is typically used for
        database operations and indexing.

        The mongodb is a compound of these three fields (and also the realm)

        Returns:
            dict: A dictionary containing the group_id for the ledger entry.
        """
        ans = {
            "group_id": self.group_id,
        }
        return ans

    # MARK: DB Database Methods

    @classmethod
    def collection_name(cls) -> str:
        """
        Returns the name of the collection associated with this model.

        This method is used to determine where the operation data will be stored
        in the database.

        Returns:
            str: The name of the collection.
        """
        return "ledger"

    @classmethod
    def collection(cls) -> AsyncCollection:
        """
        Returns the collection associated with this model.
        Remember to use this with the parenthesis:
        ```
        existing_entry_raw = await LedgerEntry.collection().find_one(
            filter={"group_id": group_id},
        )
        ```

        This method is used to get the collection from the database client,
        which is necessary for performing database operations.

        Returns:
            AsyncCollection: The collection associated with this model.
        """
        return InternalConfig.db["ledger"]

    @classmethod
    def archived_collection_name(cls) -> str:
        """
        Returns the name of the archive collection associated with this model.

        This method is used to determine where old ledger entries will be archived
        in the database.

        Returns:
            str: The name of the archive collection.
        """
        return "archived_ledger"

    @classmethod
    def archived_collection(cls) -> AsyncCollection:
        """
        Returns the archive collection associated with this model.

        This method is used to get the archive collection from the database client,
        which is necessary for performing database operations related to archiving old entries.

        Returns:
            AsyncCollection: The archive collection associated with this model.
        """
        return InternalConfig.db["archived_ledger"]

    @classmethod
    async def load(cls, group_id: str) -> "LedgerEntry | None":
        """
        Load a single LedgerEntry by group_id or return None if not found.
        """
        doc = await cls.collection().find_one(filter={"group_id": group_id})
        try:
            return cls.model_validate(doc) if doc else None
        except ValidationError as e:
            logger.error(f"Error validating ledger entry: {e}")
            return None

    @classmethod
    async def load_one_by_op_type(cls, short_id: str, op_type: str) -> "LedgerEntry | None":
        """
        Load a single LedgerEntry by short_id only if it has the specified op_type,
        or return None if not found.

        Args:
            short_id (str): The short_id of the LedgerEntry to load.
            op_type (str): The operation type to filter by.

        Returns:
            LedgerEntry | None: The loaded LedgerEntry if found and valid, otherwise None.

        Note: short_id is not unique across all ledger_entries but it. is for limit_order_create entries,
        so this method is specifically for loading those entries.
        """
        doc = await cls.collection().find_one(filter={"short_id": short_id, "op_type": op_type})
        try:
            return cls.model_validate(doc) if doc else None
        except ValidationError as e:
            logger.error(f"Error validating ledger entry: {e}")
            return None

    @classmethod
    async def load_one_by_description_regex(
        cls, regex: str, ledger_type: str
    ) -> "LedgerEntry | None":
        """
        Load a single LedgerEntry by matching a regex against the description field, or return None if not found.
        Written mostly to find `limit_order_create` entries which have the order ID in the description
        but not in a dedicated field, but can be used for other types as well.

        Args:
            regex (str): The regular expression pattern to match against the description field.
            op_type (str): The operation type to filter by important to avoid searching all entries.
        Returns:
            LedgerEntry | None: The loaded LedgerEntry if a match is found and valid, otherwise None.

        Note: This method is useful for finding entries with specific patterns in their descriptions, such as those containing certain identifiers or keywords.
        """
        aggregation_pipeline: Sequence[Mapping[str, Any]] = [
            {"$match": {"ledger_type": ledger_type}},
            {
                "$addFields": {
                    "description_match": {"$regexMatch": {"input": "$description", "regex": regex}}
                }
            },
            {"$match": {"description_match": True}},
            {"$limit": 1},
        ]
        cursor = await cls.collection().aggregate(aggregation_pipeline)
        doc = await cursor.to_list(length=1)
        try:
            return cls.model_validate(doc[0]) if doc else None
        except ValidationError as e:
            logger.error(f"Error validating ledger entry: {e}")
            return None

    def db_checks(self) -> None:
        """
        Performs database checks to ensure the LedgerEntry is valid for saving.
        This method checks if the LedgerEntry is completed and if the database client is configured.
        It raises exceptions if the checks fail.

        Raises:
            LedgerEntryCreationException: If the ledger entry is not completed or if an error occurs during checks.
            LedgerEntryConfigurationException: If the database client is not configured.
        """
        if not self.is_completed:
            raise LedgerEntryCreationException("LedgerEntry is not completed.")

        # Helper to convert values to float safely
        def _to_num(v):
            try:
                return float(v)
            except Exception:
                return 0.0

        # If this is an exchange conversion, ensure the conversion sides net to zero
        if LedgerType is not None and self.ledger_type == LedgerType.EXCHANGE_CONVERSION:
            conv = self.conv_signed_p
            debit_conv = conv.get("debit", None)
            credit_conv = conv.get("credit", None)
            if not debit_conv or not credit_conv:
                raise LedgerEntryCreationException(
                    "Missing conversion details for exc_conv entry."
                )

            # msats should sum to zero (canonical integer unit)
            msats_sum = _to_num(getattr(debit_conv, "msats", 0)) + _to_num(
                getattr(credit_conv, "msats", 0)
            )
            if abs(msats_sum) > 10:  # tolerate up to 10 msats rounding noise
                raise LedgerEntryCreationException(
                    f"exc_conv msats do not net to zero: {msats_sum} msats for {self.group_id}"
                )

            # hive should sum to zero within unit tolerance
            hive_sum = _to_num(getattr(debit_conv, "hive", 0)) + _to_num(
                getattr(credit_conv, "hive", 0)
            )
            if abs(hive_sum) > CryptoConv.UNIT_TOLERANCE[Currency.HIVE.value]:
                raise LedgerEntryCreationException(
                    f"exc_conv hive values do not net to zero: {hive_sum} HIVE for {self.group_id}"
                )

            # Warn if conversion fetch_dates are missing since conversions rely on external quotes
            if not getattr(debit_conv, "fetch_date", None) or not getattr(
                credit_conv, "fetch_date", None
            ):
                logger.warning(
                    "Missing conversion fetch_date on exc_conv entry; fetched prices may be incomplete",
                    extra={"notification": False, **self.log_extra},
                )

        # If this is an exchange fee, ensure msats/netting holds
        if LedgerType is not None and self.ledger_type == LedgerType.EXCHANGE_FEES:
            conv = self.conv_signed_p

            debit_conv = conv.get("debit", None)  # pyright: ignore[reportAttributeAccessIssue]
            credit_conv = conv.get("credit", None)  # pyright: ignore[reportAttributeAccessIssue]
            if debit_conv and credit_conv:
                msats_sum = _to_num(getattr(debit_conv, "msats", 0)) + _to_num(
                    getattr(credit_conv, "msats", 0)
                )
                # Fees should net to zero across debit/credit sides (one side is expense, other asset)
                if abs(msats_sum) > 10:
                    raise LedgerEntryCreationException(
                        f"exc_fee msats do not net to zero: {msats_sum} msats for {self.group_id}"
                    )

    async def _invalidate_cache(self) -> None:
        """
        Invalidates any cache entries that involve the two accounts affected by this ledger entry.
        This is done to ensure that any cached balance lookups for these accounts are updated with the new ledger entry data.

        This method should be called after saving the ledger entry to the database, and it should be very quick to execute.

        Side effects:
            - Invalidates cache entries related to the debit and credit accounts of this ledger entry.
            - Logs any errors that occur during cache invalidation.
        """
        try:
            await invalidate_ledger_cache(
                debit_name=self.debit.name,
                debit_sub=self.debit.sub,
                credit_name=self.credit.name,
                credit_sub=self.credit.sub,
            )
        except Exception as e:
            logger.error(
                f"Error invalidating ledger cache: {e}",
                extra={"notification": True, **self.log_extra},
            )

    async def save(
        self, ignore_duplicates: bool = False, upsert: bool = False, reverse: bool = False
    ) -> InsertOneResult | UpdateResult | None:
        """
        Saves the LedgerEntry to the database. This should only be called after the LedgerEntry is completed.
        and once. If it is called again, it will raise a duplicate exception.

        Args:
            ignore_duplicates (bool): If True, duplicate entries will be ignored and not raise an exception.
            upsert (bool): If True, the entry will be updated if it already exists based on group_id, otherwise it will be inserted. Use with caution as it can overwrite existing entries.
            reverse (bool): If True, the ledger entry will be marked as reversed by setting the 'reversed' timestamp to the current time.

        Raises:
            LedgerEntryCreationException: If the ledger entry is not completed or if an error occurs during saving.
            LedgerEntryConfigurationException: If the database client is not configured.
            LedgerEntryDuplicateException: If a duplicate ledger entry is detected.
        Returns:
            InsertOneResult: The result of the insert operation.
        Side effects:
            - Inserts the LedgerEntry into the database.
            - Logs the operation details.

        """
        self.db_checks()
        if reverse:
            self.set_reversed()
            logger.info(
                f"Ledger entry is being reversed {self.short_id} {self.group_id}",
                extra={"notification": False, **self.log_extra},
            )
        try:
            # Get the model dump and convert Decimal objects to strings for MongoDB compatibility
            document: Any = self.model_dump(by_alias=True, exclude_none=True, exclude_unset=True)
            document = convert_decimals_for_mongodb(document)

            ans: InsertOneResult | UpdateResult | None = None
            if not upsert:
                ans = await InternalConfig.db["ledger"].insert_one(document=document)
            else:
                ans = await InternalConfig.db["ledger"].update_one(
                    filter=self.group_id_query,
                    update={"$set": document},
                    upsert=True,
                )
                logger.info(
                    f"Ledger Entry upserted: {self.short_id} {self.group_id}",
                    extra={"notification": False, "db_ans": ans},
                )
            logger.debug(f"Ledger Entry saved: {self.short_id} {self.group_id}")
            logger.debug(
                f"\n{self}",
                extra={"notification": False, "db_ans": ans, **self.log_extra},
            )
            # Invalidate cache AFTER the DB write so any subsequent cache miss
            # re-reads the DB with the new entry already committed. Invalidating
            # before the write creates a race: another coroutine can repopulate
            # the cache from DB (missing the new entry) before insert_one completes.
            await self._invalidate_cache()
            from v4vapp_backend_v2.accounting.ledger_checkpoints import (
                invalidate_checkpoints_for_accounts_by_date,
            )

            await invalidate_checkpoints_for_accounts_by_date(
                accounts=[self.debit, self.credit], timestamp=self.timestamp
            )
            return ans
        except DuplicateKeyError as e:
            if not ignore_duplicates:
                logger.warning(
                    f"Duplicate ledger entry detected: {e} {self.short_id}",
                    extra={"notification": False, **self.log_extra},
                )
                raise LedgerEntryDuplicateException(
                    f"Duplicate ledger entry detected: {e} {self.short_id}"
                )
            else:
                logger.debug(f"Duplicate ledger entry ignored: {self.short_id}")
                return None

        except Exception as e:
            logger.error(
                f"Error saving ledger entry to database: {e}",
                extra={"notification": True, **self.log_extra},
            )
            raise LedgerEntryCreationException(f"Error saving ledger entry: {e}") from e

    def set_reversed(self) -> None:
        """
        Sets the reversed timestamp to the current time, indicating that this ledger entry has been reversed.
        This method should be called when reversing a ledger entry to mark it as reversed in the database.

        Side effects:
            - Updates the 'reversed' field of the LedgerEntry to the current timestamp.
            - Logs the reversal action.
        """
        self.reversed = datetime.now(tz=UTC)
        logger.info(
            f"Ledger Entry marked as reversed: {self.short_id} {self.debit_amount} {self.debit_unit} {self.debit} {self.credit} {self.group_id}",
            extra={"notification": False, **self.log_extra},
        )

    def draw_t_diagram(self) -> str:
        """
        Draws a T-diagram for the LedgerEntry, showing account names, sub-values, account types, memo,
        and conversion values for both debit and credit sides.
        """
        # Extract fields
        debit_name = self.debit.name if self.debit else ""
        debit_sub = self.debit.sub if self.debit and self.debit.sub else ""
        debit_type = (
            self.debit.account_type if self.debit and self.debit.account_type else "Unknown"
        )
        credit_name = self.credit.name if self.credit else ""
        credit_sub = self.credit.sub if self.credit and self.credit.sub else ""
        credit_type = (
            self.credit.account_type if self.credit and self.credit.account_type else "Unknown"
        )
        description = self.description or ""
        debit_amount = self.debit_amount
        debit_unit = self.debit_unit.value if self.debit_unit else ""
        credit_amount = self.credit_amount
        credit_unit = self.credit_unit.value if self.credit_unit else ""
        debit_conv = self.debit_conv
        credit_conv = self.credit_conv

        # Truncate description if too long
        max_desc_len = 50
        if len(description) > max_desc_len:
            description = description[: max_desc_len - 3] + "..."

        # Define column widths
        account_width = max(len(debit_name), len(credit_name), 35)
        sub_width = max(len(debit_sub), len(credit_sub), 20)
        type_width = max(len(debit_type), len(credit_type), 10)
        side_width = account_width + type_width + sub_width + 4
        total_width = side_width * 2 + 4 + 3

        # Build T-diagram
        lines = []

        # Header
        lines.append("=" * total_width)
        lines.append(f"{self.group_id:^{total_width}}")
        lines.append("=" * total_width)

        # Account headers
        lines.append(f"| {'Debit':<{side_width}} | {'Credit':<{side_width}} |")
        lines.append(f"| {'-' * side_width} | {'-' * side_width} |")

        # Account names, types, and sub-values
        debit_display = f"{debit_name} ({debit_type})"
        credit_display = f"{credit_name} ({credit_type})"
        lines.append(
            f"| {debit_display:<{account_width + type_width + 2}} {debit_sub:<{sub_width + 1}} | "
            f"{credit_display:<{account_width + type_width + 2}} {credit_sub:<{sub_width + 1}} |"
        )

        # Amounts and units
        debit_amount_str = f"{debit_amount:.3f} {debit_unit}"
        credit_amount_str = f"{credit_amount:.3f} {credit_unit}"
        lines.append(f"| {debit_amount_str:<{side_width}} | {credit_amount_str:<{side_width}} |")

        # Footer
        lines.append("=" * total_width)

        # Description
        lines.append(f"Description: {description}")
        lines.append("-" * total_width)

        # Conversion values for debit
        if debit_conv:
            lines.append("Debit Conversion Values (at time of entry):")
            lines.append(f"{'Currency':<10} | {'Value':>10} | {'Rate':>15}")
            lines.append(f"{'-' * 10}-+-{'-' * 10}-+-{'-' * 15}")
            lines.append(
                f"{'HIVE':<10} | {debit_conv.hive:>10.3f} | {debit_conv.sats_hive:>15.2f} Sats/HIVE"
            )
            lines.append(
                f"{'HBD':<10} | {debit_conv.hbd:>10.3f} | {debit_conv.sats_hbd:>15.2f} Sats/HBD"
            )
            lines.append(f"{'USD':<10} | {debit_conv.usd:>10.3f} |")
            lines.append(f"{'SATS':<10} | {debit_conv.sats:>10} |")
            lines.append(f"{'BTC':<10} | {debit_conv.btc:>10.8f} |")
            if debit_conv.fetch_date:
                lines.append(f"Fetched: {debit_conv.fetch_date.strftime('%Y-%m-%d %H:%M:%S')}")
            lines.append(f"Source: {debit_conv.source}")
            lines.append("-" * total_width)

        # Conversion values for credit
        if credit_conv:
            lines.append("Credit Conversion Values (at time of entry):")
            lines.append(f"{'Currency':<10} | {'Value':>10} | {'Rate':>15}")
            lines.append(f"{'-' * 10}-+-{'-' * 10}-+-{'-' * 15}")
            lines.append(
                f"{'HIVE':<10} | {credit_conv.hive:>10.3f} | {credit_conv.sats_hive:>15.2f} Sats/HIVE"
            )
            lines.append(
                f"{'HBD':<10} | {credit_conv.hbd:>10.3f} | {credit_conv.sats_hbd:>15.2f} Sats/HBD"
            )
            lines.append(f"{'USD':<10} | {credit_conv.usd:>10.3f} |")
            lines.append(f"{'SATS':<10} | {credit_conv.sats:>10} |")
            lines.append(f"{'BTC':<10} | {credit_conv.btc:>10.8f} |")
            if credit_conv.fetch_date:
                lines.append(f"Fetched: {credit_conv.fetch_date.strftime('%Y-%m-%d %H:%M:%S')}")
            lines.append(f"Source: {credit_conv.source}")
        lines.append("=" * total_width)

        return "\n".join(lines)

    def print_journal_entry(self) -> str:
        """
        Prints a formatted journal entry, showing different currencies for debit and credit if applicable.

        Returns:
            str: A string representation of the journal entry.
        """
        max_width = 100
        if not self.is_completed or not self.debit or not self.credit:
            # If the entry is not completed, show a warning
            return (
                f"WARNING: LedgerEntry is not completed. Missing debit or credit account.\n"
                f"{'=' * max_width}\n"
            )

        # Prepare the account names with type in parentheses
        debit_account = self.debit.name if self.debit else "N/A"
        debit_type = (
            self.debit.account_type
            if self.debit and hasattr(self.debit, "account_type")
            else "N/A"
        )
        credit_account = self.credit.name if self.credit else "N/A"
        credit_type = (
            self.credit.account_type
            if self.credit and hasattr(self.credit, "account_type")
            else "N/A"
        )
        debit_account_with_type = f"{debit_account} ({debit_type})"
        credit_account_with_type = f"{credit_account} ({credit_type})"

        # Determine display units and conversion for debit and credit
        debit_display_unit = (
            "SATS"
            if self.debit_unit and self.debit_unit.value.upper() == "MSATS"
            else "DASH"
            if self.debit_unit and self.debit_unit.value.upper() == "DUFFS"
            else self.debit_unit.value
            if self.debit_unit
            else ""
        )
        credit_display_unit = (
            "SATS"
            if self.credit_unit and self.credit_unit.value.upper() == "MSATS"
            else "DASH"
            if self.credit_unit and self.credit_unit.value.upper() == "DUFFS"
            else self.credit_unit.value
            if self.credit_unit
            else ""
        )
        if self.debit_unit and self.debit_unit.value.upper() == "MSATS":
            debit_conversion_factor = 1000
        elif self.debit_unit and self.debit_unit.value.upper() == "DUFFS":
            debit_conversion_factor = int(DUFFS_PER_DASH)
        else:
            debit_conversion_factor = 1
        if self.credit_unit and self.credit_unit.value.upper() == "MSATS":
            credit_conversion_factor = 1000
        elif self.credit_unit and self.credit_unit.value.upper() == "DUFFS":
            credit_conversion_factor = int(DUFFS_PER_DASH)
        else:
            credit_conversion_factor = 1

        debit_contra_str = "-c-" if self.debit.contra else "   "
        credit_contra_str = "-c-" if self.credit.contra else "   "

        # Format the amounts: SATS with no decimals and commas, others with 2 decimals
        debit_amount = self.debit_amount if self.debit_amount else 0.00
        credit_amount = self.credit_amount if self.credit_amount else 0.00

        if (
            debit_display_unit.upper() == "SATS"
            and (debit_amount / debit_conversion_factor) < 5
            or debit_display_unit.upper() == "DASH"
        ):
            formatted_debit_amount = (
                f"{debit_amount / debit_conversion_factor:,.3f} {debit_display_unit.upper()}"
            )
        elif debit_conversion_factor == 1000:
            formatted_debit_amount = (
                f"{debit_amount / debit_conversion_factor:,.0f} {debit_display_unit.upper()}"
            )
        else:
            formatted_debit_amount = f"{debit_amount:,.3f} {debit_display_unit.upper()}"

        if (
            credit_display_unit.upper() == "SATS"
            and (credit_amount / credit_conversion_factor) < 5
        ) or credit_display_unit.upper() == "DASH":
            formatted_credit_amount = (
                f"{credit_amount / credit_conversion_factor:,.3f} {credit_display_unit.upper()}"
            )
        elif credit_conversion_factor == 1000:
            formatted_credit_amount = (
                f"{credit_amount / credit_conversion_factor:,.0f} {credit_display_unit.upper()}"
            )
        else:
            formatted_credit_amount = f"{credit_amount:,.3f} {credit_display_unit.upper()}"

        formatted_credit_amount = f"{credit_contra_str} {formatted_credit_amount}"
        formatted_debit_amount = f"{debit_contra_str} {formatted_debit_amount}"

        description = LightningMemo(self.description).short_memo
        if len(description) > 100:
            # Split description into lines at word boundaries, max 100 chars per line
            description = "\n".join(textwrap.wrap(description, width=100))
        if self.credit_debit_balance_str:
            description += f"{description}\n{self.credit_debit_balance_str}"

        # Create a conversion line which looks
        # like Converted              -0.000 HIVE       -0.000 HBD       -0.000 DASH       -0.000 USD           -0 SATS
        if self.debit_conv and self.credit_conv:
            conversion_line = (
                f"Converted   "
                f"{self.debit_conv.hive:>11,.3f} HIVE "
                f"{self.debit_conv.hbd:>11,.3f} HBD "
                f"{getattr(self.debit_conv, 'dash', 0):>11,.3f} DASH "
                f"{self.debit_conv.usd:>11,.3f} USD "
                f"{self.debit_conv.sats_rounded:>18,.3f} SATS "
            )
        else:
            conversion_line = "Converted              N/A"

        entry = f"J/E NUMBER  : {self.group_id or '#####'}\nLEDGER TYPE : {self.icon}{self.ledger_type_str:<40}\n"
        # Build combined CUSTOMER_ID + right-aligned date line
        line_width = 100  # matches separator width below

        formatted_date = f"{self.timestamp:%b %d, %Y %H:%M:%S}"
        if self.cust_id_from and self.cust_id_to:
            cust_display = f"{self.cust_id_from} \u2192 {self.cust_id_to}"
        else:
            cust_display = self.cust_id
        customer_left = f"CUSTOMER_ID : {cust_display:<20}"
        # construct base line with right-aligned date (ignoring reversed word)
        if len(customer_left) + len(formatted_date) + 1 > line_width:
            base_line = f"{customer_left} {formatted_date}"
        else:
            base_line = f"{customer_left}{formatted_date:>{line_width - len(customer_left)}}"
        # if reversed, insert the word into the space before the date without moving
        # the date's rightmost column
        if self.reversed:
            word = "REVERSED"
            idx = base_line.rfind(formatted_date)
            if idx == -1:
                customer_line = f"{base_line} {word}"
            else:
                customer_line = base_line[:idx] + word + " " + base_line[idx:]
        else:
            customer_line = base_line

        entry += (
            f"{customer_line}\n\n"
            f"{'ACCOUNT':<40} {' ' * 20} {'DEBIT':>15} {'CREDIT':>15}\n"
            f"{'-' * line_width}\n"
            f"{debit_account_with_type:<40} {self.debit.sub:>20} {formatted_debit_amount:>15} {'':>15}\n"
            f"{' ' * 4}{credit_account_with_type:<40} {self.credit.sub:>20} {'':>15} {formatted_credit_amount:>15}\n\n"
            f"{conversion_line}\n"
            f"DESCRIPTION\n{description or 'N/A'}"
            f"\n{'=' * line_width}\n"
        )
        return entry


# end of the file stop adding stuff.

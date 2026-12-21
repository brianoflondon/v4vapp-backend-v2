import json
import re
from decimal import Decimal
from typing import List

from pydantic import Field

from v4vapp_backend_v2.actions.tracked_models import TrackedBaseModel
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.helpers.crypto_conversion import CryptoConversion
from v4vapp_backend_v2.helpers.crypto_prices import QuoteResponse
from v4vapp_backend_v2.helpers.currency_class import Currency
from v4vapp_backend_v2.helpers.general_purpose_funcs import (
    detect_hbd,
    detect_keepsats,
    paywithsats_amount,
)
from v4vapp_backend_v2.hive.hive_extras import get_transfer_cust_id, process_user_memo
from v4vapp_backend_v2.hive_models.custom_json_data import (
    CustomJsonData,
    KeepsatsTransfer,
    all_custom_json_ids,
    custom_json_test_data,
)
from v4vapp_backend_v2.hive_models.op_base import OpBase
from v4vapp_backend_v2.process.lock_str_class import CustIDType


def _validation_detail(exc: BaseException) -> str:
    """Field locations and error types, without the raw input value."""
    errors = getattr(exc, "errors", None)
    if not callable(errors):
        return type(exc).__name__
    parts: list[str] = []
    for err in errors():
        if not isinstance(err, dict):
            continue
        loc = ".".join(str(part) for part in err.get("loc", ()))
        kind = str(err.get("type", "value_error"))
        parts.append(f"{loc}: {kind}" if loc else kind)
    return "; ".join(parts) if parts else type(exc).__name__


class CustomJson(OpBase):
    cj_type: str = Field(alias="type")
    cj_id: str = Field(alias="id")
    json_data: CustomJsonData = Field(alias="json")
    required_auths: List[str]
    required_posting_auths: List[str]

    authorized: bool = Field(
        default=False,
        description="Is the operation authorized (`required_auths` matches the `from_account` or server account names)",
    )

    cust_id: CustIDType = Field(
        default="", description="Customer ID determined from the `required_auths` field"
    )

    vsc_call_not_needed: bool | None = Field(
        default=None,
        description="Indicates if a VSC call is external to V4V.app Magi and can be cleaned later",
    )
    vsc_call_pending: bool = Field(
        False, description="Indicates if a VSC call is pending for this operation"
    )
    vsc_call_success: bool | None = Field(
        default=None,
        description="Indicates if the VSC call was successful. Only relevant if `vsc_call_not_needed` is False or None.",
    )

    def __init__(self, **data):
        """
        Initializes an instance of the class with the provided data.

        Args:
            **data: Arbitrary keyword arguments containing the data to initialize the instance.

        Raises:
            ValueError: If the provided JSON data is invalid or cannot be parsed.

        Notes:
            - If `custom_json_test_data` returns a `SpecialJsonType`, the `json` field in the data
              is validated and parsed using the `model_validate` method of `SpecialJsonType`.
            - If the `json_data` attribute contains a `sats` field and `last_quote` is available,
              a cryptocurrency conversion is performed using the `CryptoConversion` class.
              ONLY if `last_quote` is not None and `last_quote.hive_hbd` is not 0.
            - The `super().__init__(**data)` call initializes the base class with the provided data.
            - The `conv` attribute is set to `None` by default.
        """
        SpecialJsonType = custom_json_test_data(data)
        if SpecialJsonType is not None:
            try:
                if isinstance(data["json"], str):
                    json_data = json.loads(data["json"])
                else:
                    json_data = data["json"]
                json_object = SpecialJsonType.model_validate(json_data)
                data["json"] = json_object
            except ValueError as e:
                # Keep the chain body out of the message and the traceback.
                # Pydantic includes the raw input in str(e). from None stops that
                # chained exception from being printed with this ValueError.
                raise ValueError(
                    f"Invalid JSON data for operation ID {data.get('id', '')}: "
                    f"{_validation_detail(e)}"
                ) from None
        super().__init__(**data)

        # Only if the from is the required auth account OR the server can we send sats around
        # The customer is the from account.
        try:
            if self.json_data and (
                hasattr(self.json_data, "from_account") or hasattr(self.json_data, "to_account")
            ):
                # TODO: #201 Setting the cust_id in custom_json needs to follow the same logic as in transfer operation
                if self.required_auths and self.required_auths[0]:
                    if (
                        self.json_data.from_account in self.required_auths
                        or self.required_auths[0]
                        in InternalConfig().config.hive_config.server_account_names
                    ):
                        # Use the shared transfer logic so custom_json follows the same cust_id rules
                        from_acc = getattr(self.json_data, "from_account", "")
                        to_acc = getattr(self.json_data, "to_account", "")

                        self.cust_id = get_transfer_cust_id(from_acc, to_acc)
                        self.authorized = True
                    else:
                        self.cust_id = InternalConfig().server_id
                        self.authorized = False

                if self.conv is not None and self.conv.is_unset():
                    if (
                        getattr(self.json_data, "sats", None) is not None
                        or getattr(self.json_data, "msats", None) is not None
                    ):
                        quote = TrackedBaseModel.last_quote
                        if getattr(self.json_data, "sats", None) is not None and not hasattr(
                            self.json_data, "msats"
                        ):
                            setattr(
                                self.json_data, "msats", getattr(self.json_data, "sats", 0) * 1000
                            )

                        msats_value = (
                            getattr(self.json_data, "msats", 0)
                            if hasattr(self.json_data, "msats")
                            else 0
                        )
                        self.conv = CryptoConversion(
                            value=msats_value,
                            conv_from=Currency.MSATS,
                            quote=quote,
                        ).conversion
        except Exception as e:
            logger.error(
                f"Error initializing CustomJson: {e}",
                extra={"notification": False, **self.log_extra},
            )

    @property
    def is_watched(self) -> bool:
        """
        Check if the transfer is to a watched user.

        A ``vsc.call`` is watched only when its model says so. Signing with
        another server-role account does not make an unselected call watched.
        Other custom JSON types still treat any server-role signer as watched.

        Returns:
            bool: True if the transfer is to a watched user, False otherwise.
        """
        if self.cj_id == "vsc.call":
            return bool(getattr(self.json_data, "is_watched", False))
        if (
            self.required_auths
            and self.required_auths[0] in InternalConfig().config.hive_config.server_account_names
        ):
            return True
        if self.cj_id is None:
            return False
        if self.cj_id in all_custom_json_ids() and getattr(self.json_data, "is_watched", False):  # noqa: SIM103
            return True
        return False

    @property
    def do_not_pay(self) -> bool:
        """
        Determines if this CustomJson operation is a follow-on transfer.
        This check is used in the #process_transfer logic to determine if we should skip creating a transfer operation
        for this CustomJson because it will be followed by a transfer operation that has the same cust_id and transfer details.
        Replaces this logic in the process_transfer:
        ```
            if (
                isinstance(tracked_op, CustomJson)
                and isinstance(tracked_op.json_data, KeepsatsTransfer)
                and tracked_op.json_data.do_not_pay
            ):
        ```

        Returns:
            bool: True if this operation is a follow-on transfer, False otherwise.
        """
        # A follow-on transfer is defined as a CustomJson that has a json_data with a from_account and to_account
        # where either the from_account or to_account is the server account, and the other is not the server account.
        if self.json_data:
            if isinstance(self.json_data, KeepsatsTransfer):
                return self.json_data.do_not_pay
        return False

    # MARK: Methods to surface if it exists
    @property
    def paywithsats(self) -> bool:
        """
        Checks if the transfer memo indicates a paywithsats operation.

        Returns:
            bool: True if there is a memo, custom_json operations are always paywithsats.
        """
        return True if self.memo else False

    @property
    def paywithsats_amount(self) -> Decimal:
        """
        Extracts and returns the 'paywithsats' amount from the memo if present.
        This is in sats, not msats.

        Returns:
            Decimal: The amount specified in the memo after 'paywithsats:', or 0 if not present or not applicable.

        Notes:
            - The memo is expected to be in the format "paywithsats:amount".
            - If 'paywithsats' is not enabled or the memo does not match the expected format, returns 0.
        """
        return paywithsats_amount(self.memo)

    def max_send_amount_msats(self) -> Decimal:
        """
        Returns the maximum amount in msats that can be sent.

        Returns:
            Decimal: The maximum amount in msats.
        """
        msats = getattr(self.json_data, "msats", None)
        if self.json_data and msats is not None:
            return Decimal(msats)
        return Decimal(0)

    @property
    def memo(self) -> str:
        """
        Returns the memo associated with the transfer.

        Returns:
            str: The memo string.
        """
        if hasattr(self.json_data, "memo"):
            return self.json_data.memo
        return ""

    @property
    def fee_memo(self) -> Decimal:
        """
        Extracts the fee amount in sats from a memo string in the format:
        "Fee for Keepsats {number} sats for {username} #Fee"
        where {number} can include commas (e.g., "1,234").

        Args:
            memo (str): The memo string to parse.

        Returns:
            Decimal: The extracted fee amount in sats, or 0 if the format doesn't match.
        """
        if not self.memo:
            return Decimal(0)
        # Updated pattern to be more flexible with username format and ignore everything after #Fee
        pattern = r"Fee for Keepsats (\d+(?:,\d{3})*) sats for [^#]+ #Fee"
        match = re.search(pattern, self.memo)
        if match:
            sats_str = match.group(1)
            return Decimal(sats_str.replace(",", ""))
        return Decimal(0)  # Return 0 if the memo doesn't match the expected format

    @property
    def fee_direction(self) -> str:
        """
        Returns the fee direction based on the memo.

        Returns:
            str: The fee direction, either "to_keepsats" or "from_keepsats".
        """
        if "#to_keepsats" in self.memo:
            return "to_keepsats"
        return "from_keepsats"

    @property
    def d_memo(self) -> str:
        """
        Returns the decoded memo associated with the transfer.
        CustomJsonData doesn't have encoded memo, so just return the memo.

        Returns:
            str: The decoded memo string.
        """
        return self.memo

    @property
    def user_memo(self) -> str:
        """
        Returns the user memo, which is the decoded memo if available,
        otherwise returns the original memo.

        Returns:
            str: The user memo.
        """
        # this is where #clean needs to be evaluated
        return process_user_memo(self.memo)

    @property
    def lightning_memo(self) -> str:
        """
        Removes and shortens a lightning invoice from a memo for output.

        Returns:
            str: The shortened memo string.
        """
        # Regex pattern to capture 'lnbc' followed by numbers and one letter
        if not self.d_memo:
            return ""
        pattern = r"(lnbc\d+[a-zA-Z])"
        match = re.search(pattern, self.d_memo)
        if match:
            # Replace the entire memo with the matched lnbc pattern
            memo = f"⚡️{match.group(1)}...{self.d_memo[-5:]}"
        else:
            memo = f"💬{self.d_memo}"
        return memo

    @property
    def detect_hbd(self) -> bool:
        """
        Checks if the transfer is in HBD (Hive Backed Dollar).

        Returns:
            bool: True if the transfer is in HBD, False otherwise.
        """
        if hasattr(self.json_data, "memo"):
            return detect_hbd(self.json_data.memo)
        return False

    @property
    def to_account(self) -> str:
        """
        Returns the account to which the transfer is made.

        Returns:
            str: The account to which the transfer is made.
        """
        if hasattr(self.json_data, "to_account"):
            return self.json_data.to_account
        return ""

    @property
    def from_account(self) -> str:
        """
        Returns the account from which the transfer is made.

        Returns:
            str: The account from which the transfer is made.
        """
        if hasattr(self.json_data, "from_account"):
            return self.json_data.from_account
        return ""

    @property
    def keepsats(self) -> bool:
        """
        Checks if the transfer memo indicates a keepsats operation.

        Returns:
            bool: True if the memo indicates a keepsats operation, False otherwise.
        """
        return detect_keepsats(self.memo)

    async def update_conv(self, quote: QuoteResponse | None = None) -> None:
        """
        Updates the conversion for the transaction.

        If the subclass has a `conv` object, update it with the latest quote.
        If a quote is provided, it sets the conversion to the provided quote.
        If no quote is provided, it uses the last quote to set the conversion.

        Args:
            quote (QuoteResponse | None): The quote to update.
                If None, uses the last quote.
        """
        if (
            getattr(self.json_data, "sats", None) is not None
            or getattr(self.json_data, "msats", None) is not None
        ):
            if not quote:
                quote = await TrackedBaseModel.nearest_quote(self.timestamp)
            if getattr(self.json_data, "sats", None) is not None and not hasattr(
                self.json_data, "msats"
            ):
                setattr(self.json_data, "msats", getattr(self.json_data, "sats", 0) * 1000)

            msats_value = (
                getattr(self.json_data, "msats", 0) if hasattr(self.json_data, "msats") else 0
            )
            self.conv = CryptoConversion(
                value=msats_value,
                conv_from=Currency.MSATS,
                quote=quote,
            ).conversion

    @property
    def log_str(self) -> str:
        # check if self.json_data has method log_str
        if hasattr(self.json_data, "log_str"):
            return f"{self.json_data.log_str} {self.link} {self.short_id}"
        return f"{self.block_num:,} | {self.age:.2f} | {self.timestamp:%Y-%m-%d %H:%M:%S} {self.realm:<8} | {self.cj_id[:19]:>20} | {self.op_in_trx:<3} | {self.link} {self.short_id}"

    @property
    def notification_str(self) -> str:
        if hasattr(self.json_data, "notification_str"):
            return f"{self.json_data.notification_str} {self.markdown_link}"
        return f"{self.block_num:,} | {self.age:.2f} | {self.timestamp:%Y-%m-%d %H:%M:%S} {self.realm:<8} | {self.cj_id[:19]:>20} | {self.op_in_trx:<3} | {self.markdown_link}"


# Last line of the file

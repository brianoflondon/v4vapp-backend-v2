import json as json_module
from decimal import Decimal
from typing import Any, Dict, List, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.helpers.general_purpose_funcs import ProcessedMemo
from v4vapp_backend_v2.helpers.lightning_memo_class import LightningMemo
from v4vapp_backend_v2.hive.hive_extras import process_user_memo
from v4vapp_backend_v2.hive_models.account_name_type import HIVE_PREFIX, AccName


def _coerce_numeric_fields(data: dict, *field_names: str) -> dict:
    for field_name in field_names:
        if field_name in data and isinstance(data[field_name], (int, float)):
            data[field_name] = str(data[field_name])
    return data


def _coerce_batch_to(value: Any) -> Any:
    """Turn mintBatch rows into 3-string tuples. A transfer address is left as-is."""
    if not isinstance(value, list):
        return value
    rows = []
    for row in value:
        if isinstance(row, (list, tuple)):
            rows.append(tuple(str(part) for part in row))
        else:
            rows.append(row)
    return rows


class VSCCallPayload(BaseModel):
    """
    Payload for ``vsc.call`` **transfer** actions.

    Example::

        {"amount": "25", "to": "hive:devser.v4vapp", "memo": "user@lnaddr.com #v4vapp"}
    """

    amount: str | None = Field(None, description="Amount to transfer (as a string, e.g. '2500').")
    to: str | list[tuple[str, str, str]] | None = Field(
        None,
        description=(
            "Transfer recipient ('hive:<name>', '0x...' for EVM) or a mintBatch list of "
            "[account, amount, badge] rows."
        ),
    )
    # V4VAPP specific fields not the necessary part of  Magi Payload
    memo: str = Field("", description="Optional memo attached to the transfer.")
    msats_fee: str | None = Field(
        None,
        description="Optional fee in millisats (as a string, e.g. '250'). Only used for magi transfers.",
    )
    parent_id: str | None = Field(
        None, description="The group_id of the parent transaction, if applicable"
    )

    model_config = ConfigDict(populate_by_name=True, extra="allow")

    def __init__(self, **data: Any):
        data = _coerce_numeric_fields(data, "amount", "msats_fee")
        super().__init__(**data)

    @model_validator(mode="before")
    @classmethod
    def normalise(cls, data: Any) -> Any:
        if isinstance(data, dict):
            data = dict(data)
            _coerce_numeric_fields(data, "amount", "msats_fee")
            if "to" in data:
                data["to"] = _coerce_batch_to(data["to"])
        return data

    @property
    def log_str(self) -> str:
        if isinstance(self.to, list):
            to = f" to=<{len(self.to)} recipients>"
        elif self.to:
            to = f" to={self.to}"
        else:
            to = ""
        memo = f" memo={self.memo}" if self.memo else ""
        return f"🔗 VSC transfer amount={self.amount}{to}{memo}"

    @property
    def log_extra(self) -> Dict[str, Any]:
        return {"vsc_call_payload": self.model_dump(exclude_none=True, exclude_unset=True)}

    @property
    def sats(self) -> Decimal:
        """Returns the amount in sats as a Decimal, assuming the amount is in whole sats."""
        if self.amount is None:
            return Decimal(0)
        return Decimal(self.amount)


class VSCSwapPayload(BaseModel):
    """
    Payload for ``vsc.call`` **execute** actions that perform a token swap.

    When the outer ``action`` is ``"execute"``, the ``payload`` field arrives as a
    JSON-encoded *string* on the blockchain.  After deserialisation it contains
    these fields.

    Example (decoded)::

        {
            "type": "swap",
            "version": "1.0.0",
            "asset_in": "HIVE",
            "asset_out": "BTC",
            "amount_in": "26772",
            "min_amount_out": "2041",
            "recipient": "bc1qskmt62sh6ej2tl4ak9wqpr69z7e50yexp2jna9",
            "destination_chain": "BTC"
        }
    """

    type: str = Field(..., description="Payload type (e.g. 'swap').")
    version: str = Field("", description="Protocol version string.")
    asset_in: str = Field(..., description="Input asset ticker (e.g. 'HIVE', 'HBD').")
    asset_out: str = Field(..., description="Output asset ticker (e.g. 'BTC', 'HIVE').")
    amount_in: str = Field(
        ..., description="Amount of the input asset (integer string, no decimal)."
    )
    min_amount_out: str | None = Field(None, description="Minimum acceptable output amount.")
    recipient: str = Field("", description="Destination address or account for the output asset.")
    destination_chain: str = Field("", description="Target chain (e.g. 'BTC', 'HIVE').")

    model_config = ConfigDict(extra="allow")

    @model_validator(mode="before")
    @classmethod
    def normalise(cls, data: Any) -> Any:
        if isinstance(data, dict):
            data = dict(data)
            _coerce_numeric_fields(data, "amount_in", "min_amount_out")
        return data


class VSCIntentArgs(BaseModel):
    """Arguments attached to a single ``VSCIntent``."""

    limit: str = Field("", description="Maximum token amount the intent permits.")
    token: str = Field("", description="Token type (e.g. 'hive', 'hbd').")

    @model_validator(mode="before")
    @classmethod
    def normalise(cls, data: Any) -> Any:
        if isinstance(data, dict):
            data = dict(data)
            _coerce_numeric_fields(data, "limit")
        return data

    model_config = ConfigDict(extra="allow")


class VSCIntent(BaseModel):
    """
    An intent declaration that accompanies a ``vsc.call`` execute operation.

    Example::

        {"type": "transfer.allow", "args": {"limit": "26.772", "token": "hive"}}
    """

    type: str = Field(..., description="Intent type (e.g. 'transfer.allow').")
    args: VSCIntentArgs = Field(
        default_factory=lambda: VSCIntentArgs(), description="Intent-specific arguments."
    )

    model_config = ConfigDict(extra="allow")


def hive_account_name(account: Any) -> str:
    """Bare Hive account, or ``""`` when ``account`` is not a Hive account.

    Accepts ``name`` and ``hive:name`` in any case. A value that still contains
    ``:`` after one ``hive:`` prefix is an EVM DID, a BTC DID, or a ``contract:``
    address. Those are not Hive accounts, even when the tail equals a Hive name.
    """
    if not isinstance(account, str) or not account:
        return ""
    name = account.lower().removeprefix(HIVE_PREFIX)
    if not name or ":" in name:
        return ""
    return name


def account_is_active_server(account: Any) -> bool:
    """True when ``account`` is the active Hive server, bare or ``hive:``-prefixed.

    Magi booking uses ``InternalConfig().server_id`` only. Other accounts that
    merely have the server role are not the gateway. ``AccName.no_prefix`` is not
    used here: it also strips EVM, BTC, and contract prefixes.
    """
    server_id = (InternalConfig().server_id or "").lower()
    if not server_id:
        return False
    return hive_account_name(account) == server_id


def magi_transfer_route(caller: Any, to: Any) -> str | None:
    """How a VSC transfer is booked for the active server.

    ``outbound`` — the server is the caller and not the recipient.
    ``inbound`` — the recipient is the server. Funding top-ups are inbound;
    the caller decides which inbound handler runs.
    ``self`` — the server is both sides. That transfer is not booked.
    ``None`` — the active server is not a party. A mintBatch recipient list is not a party.
    """
    if to is not None and not isinstance(to, str):
        return None
    caller_is_server = account_is_active_server(caller)
    to_is_server = account_is_active_server(to)
    if caller_is_server and to_is_server:
        return "self"
    if caller_is_server:
        return "outbound"
    if to_is_server:
        return "inbound"
    return None


def vsc_call_is_server_transfer(raw: Any) -> bool:
    """Return True when this ``vsc.call`` is a transfer to or from the active server.

    The outer custom_json object is decoded once so ``action`` and ``caller`` can
    be read. The payload string is decoded only when ``action`` is ``transfer``
    and the caller is not the active server, and only to read a string ``to``.
    Other actions, including ``mintBatch``, are ignored. Their payloads are not
    decoded and are not validated as models.
    """
    if isinstance(raw, str):
        try:
            raw = json_module.loads(raw)
        except (json_module.JSONDecodeError, ValueError):
            return False
    if not isinstance(raw, dict) or raw.get("action") != "transfer":
        return False
    if not InternalConfig().server_id:
        return False
    if account_is_active_server(raw.get("caller")):
        return True
    payload = raw.get("payload")
    if isinstance(payload, str):
        try:
            payload = json_module.loads(payload)
        except (json_module.JSONDecodeError, ValueError):
            return False
    if not isinstance(payload, dict):
        return False
    return account_is_active_server(payload.get("to"))


def _parse_payload(
    raw: Any,
    action: str | None = None,
) -> Union["VSCCallPayload", "VSCSwapPayload", Any]:
    """
    Deserialise a payload for an action this app models.

    ``transfer`` and ``mintBatch`` become ``VSCCallPayload``. A transfer ``to`` is one
    address. A mintBatch ``to`` is a list of ``[account, amount, badge]`` rows.
    ``execute`` becomes ``VSCSwapPayload`` when the body is a swap.
    Any other action is returned unchanged, still encoded when it arrived as a
    string, so unrelated contract calls are not interpreted.
    """
    if isinstance(raw, (VSCCallPayload, VSCSwapPayload)):
        return raw
    if action not in ("transfer", "execute", "mintBatch"):
        return raw
    if isinstance(raw, str):
        try:
            raw = json_module.loads(raw)
        except (json_module.JSONDecodeError, ValueError):
            return raw
    if not isinstance(raw, dict):
        return raw
    if action == "execute" and ("asset_in" in raw or raw.get("type") == "swap"):
        return VSCSwapPayload.model_validate(raw)
    if action in ("transfer", "mintBatch"):
        return VSCCallPayload.model_validate(raw)
    return raw


class VSCCall(BaseModel):
    """
    Represents a ``vsc.call`` custom_json operation on the Hive blockchain.

    Three payload shapes are supported:

    **Transfer** — ``action == "transfer"``, payload is a dict::

        {
            "net_id": "vsc-mainnet",
            "caller": "hive:v4vapp-test",
            "contract_id": "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
            "action": "transfer",
            "payload": {"amount": "25", "to": "hive:devser.v4vapp", "memo": "user@ln.com"},
            "rc_limit": 1000
        }

    **Execute / swap** — ``action == "execute"``, payload is a *JSON string*::

        {
            "net_id": "vsc-mainnet",
            "caller": "hive:zphrs",
            "contract_id": "vsc1Brvi4YZHLkocYNAFd7Gf1JpsPjzNnv4i45",
            "action": "execute",
            "payload": "{\\"type\\":\\"swap\\", \\"asset_in\\":\\"HIVE\\", ...}",
            "rc_limit": 10000,
            "intents": [{"type": "transfer.allow", "args": {"limit": "26.772", "token": "hive"}}]
        }
    """

    net_id: str = Field(
        "vsc-mainnet", description="The VSC network identifier (e.g. 'vsc-mainnet')."
    )
    caller: str = Field(
        "",
        description="The calling account in its original network format (e.g. 'hive:<name>'). May be empty for non-user VSC actions.",
    )
    contract_id: str = Field(
        "vsc1BdrQ6EtbQ64rq2PkPd21x4MaLnVRcJj85d",
        description="The VSC smart contract address. Defaults to sats on BTC Magi.",
    )
    action: str = Field(
        "transfer", description="The contract action to invoke (e.g. 'transfer', 'execute')."
    )
    payload: Any = Field(
        ..., description="Action-specific payload (VSCCallPayload, VSCSwapPayload, or raw)."
    )
    rc_limit: int = Field(2000, description="Resource credit limit for the operation.")
    intents: List[VSCIntent] = Field(
        default_factory=list,
        description="Optional list of intent declarations (only present on execute calls).",
    )

    model_config = ConfigDict(populate_by_name=True)

    @model_validator(mode="before")
    @classmethod
    def normalise(cls, data: Any) -> Any:
        """Deserialise the payload field."""
        if isinstance(data, dict):
            data = dict(data)
            if "payload" in data:
                data["payload"] = _parse_payload(data["payload"], action=data.get("action"))
        return data

    @model_validator(mode="after")
    def recipient_matches_action(self) -> "VSCCall":
        """A transfer has one address. A recipient list is only valid for mintBatch.

        ``VSCCallPayload.to`` accepts both shapes so mintBatch can be parsed.
        A transfer that validates with a list would then be watched and produce
        no accounting route. Reject that here, without copying the recipient
        into the error text.
        """
        if not isinstance(self.payload, VSCCallPayload):
            return self
        recipient = self.payload.to
        if self.action == "transfer" and not isinstance(recipient, str):
            raise ValueError("transfer recipient must be a string")
        if self.action == "mintBatch" and not isinstance(recipient, list):
            raise ValueError("mintBatch recipient must be a list")
        return self

    # ------------------------------------------------------------------
    # Convenience properties
    # ------------------------------------------------------------------

    @property
    def do_not_pay(self) -> bool:
        """
        Determines if this call should not be paid based on the presence of the "#do_not_pay" tag in the memo.

        Returns:
            bool: True if the "#do_not_pay" tag is found in the memo, False otherwise.
        """
        # if isinstance(self.payload, VSCCallPayload) and self.payload.memo:
        #     lightning_memo = LightningMemo(self.payload.memo)
        #     if lightning_memo.is_ln
        return False

    @property
    def from_account(self) -> str:
        """
        Returns the caller stripped of the network prefix, if present.
        For example, "hive:alice" becomes "alice". If the caller does not have a known prefix,
        it is returned unchanged.
        """
        acc_name = AccName(self.caller)
        return acc_name.no_prefix

    @property
    def to_account(self) -> str:
        """
        Returns the recipient account (if applicable) stripped of the network prefix.
        For example, "hive:alice" becomes "alice".
        If the recipient does not have a known prefix, it is returned unchanged.
        If the payload does not have a recipient (e.g. it's not a transfer), returns an empty string.
        """
        if isinstance(self.payload, VSCCallPayload) and isinstance(self.payload.to, str):
            if self.payload.to:
                return AccName(self.payload.to).no_prefix
        return ""

    @property
    def is_watched(self) -> bool:
        """
        Determines if this call should be processed based on the caller and recipient.

        A call is considered "watched" if either the caller or recipient matches the server ID
        or is in the watch list of users.

        Returns:
            bool: True if the call is watched, False otherwise.
        """
        # Use the original caller and recipient. from_account/to_account already
        # run AccName.no_prefix, which would turn a DID tail back into the server.
        to = self.payload.to if isinstance(self.payload, VSCCallPayload) else None
        if account_is_active_server(self.caller) or account_is_active_server(to):
            return True
        watch_users = InternalConfig().config.hive_config.watch_users
        caller_name = hive_account_name(self.caller)
        to_name = hive_account_name(to)
        if caller_name and caller_name in watch_users:
            return True
        if to_name and to_name in watch_users:
            return True
        return False

    @property
    def amount(self) -> str:
        """Returns the relevant amount string from the payload."""
        if isinstance(self.payload, VSCCallPayload) and self.payload.amount:
            return self.payload.amount
        if isinstance(self.payload, VSCSwapPayload):
            return self.payload.amount_in
        return ""

    @property
    def memo(self) -> str:
        """Returns the memo for transfer payloads, empty string otherwise."""
        if isinstance(self.payload, VSCCallPayload):
            return self.payload.memo
        return ""

    @property
    def log_str(self) -> str:
        if isinstance(self.payload, VSCCallPayload):
            if self.payload.memo:
                processed_memo = ProcessedMemo(self.payload.memo)
            else:
                processed_memo = ProcessedMemo("")
            to = f" to={self.to_account}" if self.to_account else ""
            memo = f" memo={processed_memo.short_memo}" if processed_memo.short_memo else ""
            return (
                f"🔗 VSC transfer {self.from_account} → {self.contract_id}"
                f" amount={self.amount}{to}{memo} [{self.net_id}]"
            )
        if isinstance(self.payload, VSCSwapPayload):
            return (
                f"🔗 VSC execute {self.from_account} → {self.contract_id}"
                f" swap {self.payload.asset_in}→{self.payload.asset_out}"
                f" amount_in={self.payload.amount_in} [{self.net_id}]"
            )
        return (
            f"🔗 VSC call {self.from_account} → {self.contract_id}"
            f" action={self.action} [{self.net_id}]"
        )

    @property
    def lightning_memo(self) -> LightningMemo:
        """
        If the memo contains a lightning address, this property returns a LightningMemo object representing it.
        Otherwise, it returns None.

        Returns:
            LightningMemo | None: A LightningMemo object if a lightning address is found in the memo, or None if not.
        """
        lightning_memo = LightningMemo(self.memo)
        return lightning_memo

    @property
    def description(self) -> str:
        """
        Returns a description string for the Keepsats transfer.
        Used in the LedgerEntry creation.
        If the invoice_message is set, it returns that; otherwise, it returns the memo.
        """
        return self.log_str

    @property
    def user_memo(self) -> str:
        """
        Returns the user memo, which is the decoded memo if available,
        otherwise returns the original memo.

        Returns:
            str: The user memo.
        """
        return process_user_memo(self.memo)

    @property
    def notification_str(self) -> str:
        return self.log_str

    @property
    def log_extra(self) -> Dict[str, Any]:
        return {"vsc_call": self.model_dump(exclude_none=True, exclude_unset=True)}

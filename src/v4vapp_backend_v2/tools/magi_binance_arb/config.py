"""Load the home play config. Secrets are not accepted in the file."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any, Self

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from v4vapp_backend_v2.conversion.magi_quote import FEE_ABORT_BPS
from v4vapp_backend_v2.tools.magi_binance_arb.guard import (
    GuardError,
    assert_config_path,
    assert_ledger_path,
)

# A typed cap so a home config cannot paper a gateway-sized book.
MAX_PLAY_USDT = Decimal(100)
MAX_HIVE_SIZE = Decimal(100)
MAX_POOL_FRACTION = Decimal("0.10")
FORBIDDEN_CONFIG_KEYS = frozenset(
    {
        "api_key",
        "api_secret",
        "secret",
        "token",
        "binance_api_key",
        "binance_api_secret",
        "api_key_name",
    }
)


class ArbConfig(BaseModel):
    """Paper-only settings for one home play book."""

    model_config = ConfigDict(extra="forbid")

    execution: str
    play_usdt: Decimal
    hive_size: Decimal
    min_edge_bps: int = 50
    fee_abort_bps: int = FEE_ABORT_BPS
    max_pool_fraction: Decimal = MAX_POOL_FRACTION
    binance_taker_fee_bps: int = 10
    slippage_bps: int = 50
    poll_seconds: int = 30
    max_loss_usdt: Decimal
    allowed_hosts: list[str] = Field(min_length=1)
    ledger_path: str = "var/magi_binance_arb/ledger.json"

    @field_validator("play_usdt", "hive_size", "max_loss_usdt", "max_pool_fraction", mode="before")
    @classmethod
    def _decimal(cls, value: object) -> Decimal:
        return Decimal(str(value))

    @model_validator(mode="after")
    def _caps(self) -> Self:
        if self.execution != "paper":
            raise ValueError("execution must be paper. Live orders are not implemented.")
        if self.play_usdt <= 0 or self.play_usdt > MAX_PLAY_USDT:
            raise ValueError(f"play_usdt must be greater than 0 and at most {MAX_PLAY_USDT}")
        if self.hive_size <= 0 or self.hive_size > MAX_HIVE_SIZE:
            raise ValueError(f"hive_size must be greater than 0 and at most {MAX_HIVE_SIZE}")
        if self.hive_size != self.hive_size.quantize(Decimal("0.001")):
            raise ValueError("hive_size must be a multiple of 0.001 HIVE")
        if self.max_loss_usdt <= 0 or self.max_loss_usdt > self.play_usdt:
            raise ValueError("max_loss_usdt must be greater than 0 and at most play_usdt")
        if not 0 <= self.min_edge_bps <= 1_000:
            raise ValueError("min_edge_bps must be from 0 to 1000")
        if not 1 <= self.fee_abort_bps <= FEE_ABORT_BPS:
            raise ValueError(f"fee_abort_bps must be from 1 to {FEE_ABORT_BPS}")
        if self.max_pool_fraction <= 0 or self.max_pool_fraction > MAX_POOL_FRACTION:
            raise ValueError(f"max_pool_fraction must be greater than 0 and at most {MAX_POOL_FRACTION}")
        if not 0 <= self.binance_taker_fee_bps <= 100:
            raise ValueError("binance_taker_fee_bps must be from 0 to 100")
        if not 0 <= self.slippage_bps <= 500:
            raise ValueError("slippage_bps must be from 0 to 500")
        if not 5 <= self.poll_seconds <= 3_600:
            raise ValueError("poll_seconds must be from 5 to 3600")
        if any(not host.strip() for host in self.allowed_hosts):
            raise ValueError("allowed_hosts cannot contain a blank name")
        assert_ledger_path(self.ledger_path)
        return self


def _reject_floats(value: object) -> None:
    """YAML 1.1 turns an unquoted 0.10 into a binary float."""
    if isinstance(value, float):
        raise GuardError("quote decimals in the yaml so they are not binary floats")
    if isinstance(value, dict):
        for child in value.values():
            _reject_floats(child)
    elif isinstance(value, list):
        for child in value:
            _reject_floats(child)


def _walk_keys(value: object, found: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if str(key).lower() in FORBIDDEN_CONFIG_KEYS:
                found.append(str(key))
            _walk_keys(child, found)
    elif isinstance(value, list):
        for child in value:
            _walk_keys(child, found)


def load_config(path: Path) -> ArbConfig:
    """Load a home play file. Rejects app configs, secrets, and live mode."""
    assert_config_path(path)
    if not path.is_file():
        raise GuardError(
            f"No config at {path}. Copy config/magi_binance_arb.example.yaml there."
        )
    try:
        raw = yaml.safe_load(path.read_text())
    except yaml.YAMLError as exc:
        raise GuardError(f"Could not read {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise GuardError(f"{path} must be a YAML mapping.")
    data: dict[str, Any] = raw
    _reject_floats(data)
    secret_keys: list[str] = []
    _walk_keys(data, secret_keys)
    if secret_keys:
        names = ", ".join(secret_keys)
        raise GuardError(
            f"{path} contains {names}. Put the play-account key in the environment, not the file."
        )
    if data.get("execution") != "paper":
        raise GuardError("execution must be paper. Live orders are not implemented.")
    try:
        return ArbConfig.model_validate(data)
    except ValidationError as exc:
        raise GuardError(str(exc)) from exc

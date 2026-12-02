"""Home-dev checks. This module does not read application config."""

from __future__ import annotations

import os
import socket
from pathlib import Path

# gad-v4vapp is the production host. A home config cannot add it back.
PRODUCTION_HOST = "gad-v4vapp"
FORBIDDEN_PATH_MARKERS = ("production", "fromhome", "live-v4vapp", "gad")
CONFIG_ENV_VARS = ("DOCKER_COMPOSE_CONFIG", "V4VAPP_CONFIG", "CONFIG_FILE")
ALLOWED_CONFIG_NAMES = frozenset(
    {"magi_binance_arb.yaml", "magi_binance_arb.example.yaml"}
)


class GuardError(Exception):
    """The tool refused to run."""


def _norm_host(hostname: str) -> str:
    return hostname.strip().lower().rstrip(".")


def host_is_production(hostname: str) -> bool:
    """True for the production server and names that start with its prefix."""
    host = _norm_host(hostname)
    short = host.split(".")[0]
    return short == "gad" or short.startswith("gad-") or PRODUCTION_HOST in host


def host_allowed(hostname: str, allowed: list[str]) -> bool:
    host = _norm_host(hostname)
    short = host.split(".")[0]
    for entry in allowed:
        item = _norm_host(entry)
        if host == item or short == item:
            return True
    return False


def current_hostname() -> str:
    return socket.gethostname()


def assert_home(hostname: str, allowed_hosts: list[str]) -> str:
    """Refuse production hosts and any machine the home config did not name."""
    if host_is_production(hostname):
        raise GuardError(
            f"{hostname} is a production host. This tool stays on the home dev machine."
        )
    for entry in allowed_hosts:
        if host_is_production(entry):
            raise GuardError("allowed_hosts cannot include the production host.")
    if not host_allowed(hostname, allowed_hosts):
        names = ", ".join(allowed_hosts) or "(none)"
        raise GuardError(
            f"{hostname} is not in allowed_hosts ({names}). "
            "This tool runs only on the home dev machine."
        )
    assert_process_env()
    return hostname


def assert_process_env() -> None:
    """Refuse a shell that is pointed at a production app config."""
    for name in CONFIG_ENV_VARS:
        value = os.environ.get(name, "")
        if value and path_is_forbidden(value):
            raise GuardError(
                f"{name} points at a production config. Unset it before running this tool."
            )


def path_is_forbidden(path: str | Path) -> bool:
    for part in Path(path).parts:
        folded = part.lower()
        if any(marker in folded for marker in FORBIDDEN_PATH_MARKERS):
            return True
    return False


def assert_config_path(path: Path) -> None:
    if path.name not in ALLOWED_CONFIG_NAMES:
        raise GuardError(
            "Config file must be named magi_binance_arb.yaml "
            "(or the committed example). Do not point this tool at an app config."
        )
    if path_is_forbidden(path):
        raise GuardError(f"{path} looks like a production config path.")


def assert_ledger_path(ledger_path: str) -> None:
    raw = Path(ledger_path)
    if raw.is_absolute() or ".." in raw.parts:
        raise GuardError("ledger_path must be a relative path under var/magi_binance_arb.")
    if raw.parts[:2] != ("var", "magi_binance_arb"):
        raise GuardError("ledger_path must stay under var/magi_binance_arb.")

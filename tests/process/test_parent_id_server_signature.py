"""parent_id on a customer-signed v4vapp_transfer must be ignored."""

from types import SimpleNamespace

import pytest

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.process.process_custom_json import drop_untrusted_parent_id

SERVER = "devser.v4vapp"


@pytest.fixture(scope="session", autouse=True)
def shutdown_without_redis():
    """Leave a stand-in so session shutdown does not open the test Redis.

    ``tests/conftest.py`` calls ``InternalConfig()`` after the suite. These
    tests stub that singleton and never connect. Restoring an empty instance
    here runs before that shutdown.
    """
    yield
    if InternalConfig._instance is None:
        InternalConfig._instance = SimpleNamespace(db_client=None)


@pytest.fixture(autouse=True)
def server_accounts(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        InternalConfig,
        "_instance",
        SimpleNamespace(
            config=SimpleNamespace(
                hive_config=SimpleNamespace(server_account_names=[SERVER, "someaccount"])
            )
        ),
    )


def _transfer() -> KeepsatsTransfer:
    return KeepsatsTransfer(
        from_account="customer",
        to_account="other",
        sats=1,
        memo="",
        parent_id="gid_deposit",
    )


def _op(required_auths: list[str]):
    return SimpleNamespace(required_auths=required_auths)


def test_server_signature_keeps_parent_id():
    transfer = _transfer()
    drop_untrusted_parent_id(_op([SERVER]), transfer)
    assert transfer.parent_id == "gid_deposit"


def test_customer_signature_drops_parent_id():
    transfer = _transfer()
    drop_untrusted_parent_id(_op(["customer"]), transfer)
    assert transfer.parent_id is None


def test_empty_required_auths_drops_parent_id():
    transfer = _transfer()
    drop_untrusted_parent_id(_op([]), transfer)
    assert transfer.parent_id is None


def test_customer_listed_before_server_drops_parent_id():
    transfer = _transfer()
    drop_untrusted_parent_id(_op(["customer", SERVER]), transfer)
    assert transfer.parent_id is None

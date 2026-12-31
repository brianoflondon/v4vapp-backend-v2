"""Customer custom_json spends lock on the sender, not receiver:sender."""

from types import SimpleNamespace

import pytest

from v4vapp_backend_v2.config.setup import InternalConfig
from v4vapp_backend_v2.hive_models.custom_json_data import KeepsatsTransfer
from v4vapp_backend_v2.hive_models.op_custom_json import CustomJson
from v4vapp_backend_v2.process.process_tracked_events import customer_lock_id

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
def server_id(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        InternalConfig,
        "_instance",
        SimpleNamespace(server_id=SERVER),
    )


def _transfer(from_account: str, authorized: bool) -> CustomJson:
    return CustomJson.model_construct(
        authorized=authorized,
        json_data=KeepsatsTransfer(
            from_account=from_account,
            to_account="bob",
            sats=1,
            memo="",
        ),
    )


def test_user_to_user_locks_on_sender():
    # Same key when this server signed the custom_json for the customer
    # (#paywithsats). from_account is still the customer. parent_id trust
    # is a separate check and is not consulted here.
    op = _transfer("alice", authorized=True)
    assert customer_lock_id(op, "bob:alice") == "alice"


def test_different_receivers_share_the_sender_lock():
    first = _transfer("alice", authorized=True)
    second = _transfer("alice", authorized=True)
    assert customer_lock_id(first, "bob:alice") == customer_lock_id(second, "carol:alice")


def test_server_from_account_keeps_cust_id():
    op = _transfer(SERVER, authorized=True)
    assert customer_lock_id(op, "alice") == "alice"


def test_unauthorised_custom_json_keeps_cust_id():
    op = _transfer("alice", authorized=False)
    assert customer_lock_id(op, SERVER) == SERVER


def test_missing_from_account_keeps_cust_id():
    op = _transfer("", authorized=True)
    assert customer_lock_id(op, "bob:alice") == "bob:alice"


def test_other_operations_keep_cust_id():
    op = SimpleNamespace(from_account="alice", authorized=True)
    assert customer_lock_id(op, "alice") == "alice"

"""db_monitor applies a server account_update2 even when the op was already processed."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest

from v4vapp_backend_v2.hive.v4v_config import CONFIG_ROOT_KEY, V4VConfig, V4VConfigData
from v4vapp_backend_v2.hive_models.op_account_update2 import AccountUpdate2
from v4vapp_backend_v2.process.process_tracked_events import process_tracked_event


@pytest.fixture
def config(monkeypatch):
    previous = V4VConfig._instance
    monkeypatch.setattr(V4VConfig, "_seed_quote_service_flags", lambda self: None)
    bare = V4VConfig.__new__(V4VConfig)
    bare._initialized = True
    bare.server_accname = "someaccount"
    bare.data = V4VConfigData(closed_get_lnd=False)
    bare.timestamp = datetime.now(tz=UTC)
    bare.hive = None
    bare.profile = None
    bare.loaded_quote_services_from_hive = True
    V4VConfig._instance = bare
    yield bare
    V4VConfig._instance = previous


def _account_update(account: str, closed: bool) -> AccountUpdate2:
    return AccountUpdate2(
        type="account_update2",
        account=account,
        trx_id="abcdef1234567890abcdef1234567890abcdef12",
        block_num=10,
        posting_json_metadata={CONFIG_ROOT_KEY: {"closed_get_lnd": closed}},
    )


@pytest.mark.asyncio
async def test_processed_account_update_still_refreshes_config(config, monkeypatch):
    @asynccontextmanager
    async def _dummy_locked(self, timeout=None, blocking_timeout=None, request_details=None):
        yield

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_tracked_events.LockStr.locked",
        _dummy_locked,
    )

    await process_tracked_event(_account_update("someaccount", closed=True))

    assert config.data.closed_get_lnd is True


@pytest.mark.asyncio
async def test_other_account_update_does_not_change_config(config, monkeypatch):
    @asynccontextmanager
    async def _dummy_locked(self, timeout=None, blocking_timeout=None, request_details=None):
        yield

    monkeypatch.setattr(
        "v4vapp_backend_v2.process.process_tracked_events.LockStr.locked",
        _dummy_locked,
    )

    await process_tracked_event(_account_update("someoneelse", closed=True))

    assert config.data.closed_get_lnd is False

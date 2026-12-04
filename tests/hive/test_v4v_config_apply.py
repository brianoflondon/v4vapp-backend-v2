"""Hive config updates from an account_update2 payload, without a second Hive read."""

from datetime import UTC, datetime

import httpx
import pytest

from v4vapp_backend_v2.hive.v4v_config import CONFIG_ROOT_KEY, V4VConfig, V4VConfigData


@pytest.fixture
def config(monkeypatch):
    previous = V4VConfig._instance
    monkeypatch.setattr(V4VConfig, "_seed_quote_service_flags", lambda self: None)
    bare = V4VConfig.__new__(V4VConfig)
    bare._initialized = True
    bare.server_accname = "someaccount"
    bare.data = V4VConfigData(closed_get_lnd=False, closed_get_hive=False)
    bare.timestamp = datetime.now(tz=UTC)
    bare.hive = None
    bare.profile = {"name": "kept"}
    bare.loaded_quote_services_from_hive = True
    V4VConfig._instance = bare
    yield bare
    V4VConfig._instance = previous


def test_apply_posting_metadata_updates_gateway_flags(config):
    applied = config.apply_posting_metadata(
        {
            "profile": {"name": "server"},
            CONFIG_ROOT_KEY: {"closed_get_lnd": True, "closed_get_hive": True},
        }
    )

    assert applied is True
    assert config.data.closed_get_lnd is True
    assert config.data.closed_get_hive is True
    assert config.profile == {"name": "server"}


def test_apply_without_config_key_keeps_the_loaded_config(config):
    config.data.closed_get_lnd = True

    applied = config.apply_posting_metadata({"profile": {"name": "only"}})

    assert applied is False
    assert config.data.closed_get_lnd is True


def test_invalid_config_payload_keeps_the_loaded_config(config):
    config.data.closed_get_lnd = True

    applied = config.apply_posting_metadata({CONFIG_ROOT_KEY: {"lightning_rate_limits": "nope"}})

    assert applied is False
    assert config.data.closed_get_lnd is True


def test_failed_fetch_keeps_a_loaded_config(config, monkeypatch):
    config.data.closed_get_lnd = True

    def _boom(self):
        raise RuntimeError("hafsql down")

    monkeypatch.setattr(V4VConfig, "_fetch_metadata_from_hive", _boom)

    assert config.fetch() is True
    assert config.data.closed_get_lnd is True


def test_successful_metadata_fetch_marks_that_endpoint_healthy(config, monkeypatch):
    """A working HAFBE node is cleared from the down cache. A failed node is not."""
    marked: list[str] = []
    monkeypatch.setattr(
        "v4vapp_backend_v2.hive.v4v_config.get_hive_api_endpoints",
        lambda: ["https://down.example/", "https://up.example/"],
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.hive.v4v_config.mark_hive_api_endpoint_healthy",
        lambda endpoint: marked.append(endpoint),
    )

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"posting_json_metadata": '{"profile": {"name": "server"}}'}

    def fake_get(url, timeout=None):
        if "down.example" in url:
            raise httpx.HTTPError("down")
        return Response()

    monkeypatch.setattr("v4vapp_backend_v2.hive.v4v_config.httpx.get", fake_get)

    metadata = config._fetch_metadata_from_hive()

    assert metadata == {"profile": {"name": "server"}}
    assert marked == ["https://up.example/"]


def test_failed_fetch_uses_defaults_before_the_first_load(config, monkeypatch):
    config.timestamp = None
    config.data.closed_get_lnd = True
    monkeypatch.setattr(V4VConfig, "_fetch_metadata_from_hive", lambda self: None)

    assert config.fetch() is False
    assert config.data.closed_get_lnd is False

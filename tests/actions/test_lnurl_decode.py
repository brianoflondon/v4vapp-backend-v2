import json
import socket
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from pytest_mock import MockerFixture

import v4vapp_backend_v2.lnd_grpc.lightning_pb2 as lnrpc
from v4vapp_backend_v2.actions.lnurl_decode import (
    LnurlException,
    LnurlLookupRejected,
    _PublicAddressBackend,
    _PublicLnurlTransport,
    _resolve_public_addresses,
    decode_any_lightning_string,
    decode_any_lnurp_or_lightning_address,
    perform_lnaddress_proxy,
)
from v4vapp_backend_v2.actions.lnurl_models import (
    LnurlPayResponseComment,
    lnurl_encode,
    strip_lightning,
)
from v4vapp_backend_v2.models.pay_req import PayReq

_KNOWN_DESTINATION = "0266ad2656c7a19a219d37e82b280046660f4d7f3ae0c00b64a1629de4ea567668"
_KNOWN_INVOICE = "lnbc20720n1p5pwchppp5cc7umgmnekpym25sss7tpld8dgn3f8ymcj5wt7hk8xevdsa8myzsdzawc68vctswqhxgetkyp7zqa35wckhsjjstfzjqlpqydf5z4znyqerqdejyp7zqg6ng929xgprgdxy2s2wyq3hvdrkv9c8qcqzzsxqzxgsp57gv9xfay4lmgqgkrtydews0kr88qajj84gf4x4lraz38966rs2yq9qxpqysgqwjqhkuj0g5anqxe0tqun2hckw504q5q9cej6j4vsvav0alkrp3er06qgtxkq8v0d0s0d8jx0ucme5dlu4m77qxlllq5fy0qn3k0ameqp69a6cs"

# @pytest.fixture(autouse=True)
# def set_base_config_path_combined(monkeypatch: pytest.MonkeyPatch):
#     test_config_path = Path("tests/data/config")
#     monkeypatch.setattr("v4vapp_backend_v2.config.setup.BASE_CONFIG_PATH", test_config_path)
#     test_config_logging_path = Path(test_config_path, "logging/")
#     monkeypatch.setattr(
#         "v4vapp_backend_v2.config.setup.BASE_LOGGING_CONFIG_PATH",
#         test_config_logging_path,
#     )
#     monkeypatch.setattr("v4vapp_backend_v2.config.setup.InternalConfig._instance", None)
#     yield
#     monkeypatch.setattr(
#         "v4vapp_backend_v2.config.setup.InternalConfig._instance", None
#     )  # Resetting InternalConfig instance


def test_strip_lightning():
    test_word = "lightning:" + uuid4().hex
    assert "lightning:" not in strip_lightning(test_word)
    test_word = "lig" + uuid4().hex
    assert "lightning:" not in strip_lightning(test_word)
    test_word = "⚡️" + uuid4().hex
    assert "lightning:" not in strip_lightning(test_word)


# Note this test relies on walletofsatoshi.com getalby.com
# coincorner.io being up and running and the LNURLp endpoint being enabled.
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "data, result",
    [
        ("brianoflondon@walletofsatoshi.com", "LightningAddress"),
        ("brianoflondon@coincorner.io", "LightningAddress"),
        ("v4vapp.dev@v4v.app", "LightningAddress"),
        ("adam@getalby.com", "LightningAddress"),
        (
            "lightning:LNURL1DP68GURN8GHJ7A35WCHXZURS9UH8WETVDSKKKMN0WAHZ7MRWW4EXCUP0WC68VCTSWQHXGETKM68ZVR",
            "bech32Lnurl",
        ),
        ("brianoflondon@sats.v4v.app", "LightningAddress"),
        ("brianoflondon@failure.v4v.app", "LightningAddress"),
    ],
    ids=[
        "wallet of satoshi",
        "sendsats",
        "v4vapp",
        "getalby",
        "bech32",
        "v4vapp sats",
        "v4vapp failure",
    ],
)
async def test_lnurlp_proxy_lightning_addresses(
    mocker: MockerFixture, request, data: str, result: str
):
    # Patch the network call to avoid external HTTP in tests
    async def fake_proxy(url: str, failure: dict):
        # Simulate an upstream failure for addresses with 'failure' in them
        if "failure" in str(url):
            raise LnurlException(failure={"error": "simulated failure"})
        return LnurlPayResponseComment(
            callback="https://example.com/callback",
            minSendable=1000,
            maxSendable=2_000_000,
            metadata="[]",
        )

    mocker.patch(
        "v4vapp_backend_v2.actions.lnurl_decode.perform_lnaddress_proxy",
        side_effect=fake_proxy,
    )

    for param in ["LightningAddress", "bech32Lnurl", "decodedUrl", "anything"]:
        json_data = {param: data}

        if (result == param or param == "anything") and "failure" not in request.node.name:
            answer = await decode_any_lnurp_or_lightning_address(json_data)
            assert answer.tag == "payRequest"

        elif "failure" in request.node.name:
            with pytest.raises(LnurlException) as ex:
                await decode_any_lnurp_or_lightning_address(json_data)
            print(ex)
        else:
            with pytest.raises(LnurlException) as ex:
                await decode_any_lnurp_or_lightning_address(json_data)
            print(ex)


def _install_lnd_decode(monkeypatch: pytest.MonkeyPatch) -> dict:
    """Return a decoded invoice without opening LND or Redis."""
    seen: dict[str, str] = {}

    async def fake_get_pay_req(pay_request: str, lnd_client) -> lnrpc.PayReq:
        seen["pay_request"] = pay_request
        return lnrpc.PayReq(
            destination=_KNOWN_DESTINATION,
            num_satoshis=2072,
            num_msat=2_072_000,
        )

    async def fake_alias(pub_key: str, lnd_client) -> str:
        return "v4vapp"

    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.get_pay_req_from_pay_request",
        fake_get_pay_req,
    )
    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.get_node_alias_from_pub_key",
        fake_alias,
    )
    return seen


@pytest.mark.asyncio
async def test_decode_any_lightning_string(monkeypatch: pytest.MonkeyPatch):
    """Decode a bolt11 invoice and a lightning address without LND or Redis."""
    seen = _install_lnd_decode(monkeypatch)
    lnd_client = object()

    result = await decode_any_lightning_string(_KNOWN_INVOICE, lnd_client=lnd_client)
    assert isinstance(result, PayReq)
    assert result.destination == _KNOWN_DESTINATION
    assert result.dest_alias == "v4vapp"
    assert seen["pay_request"] == _KNOWN_INVOICE

    async def fake_proxy(url: str, failure: dict):
        return LnurlPayResponseComment(
            callback="https://example.com/callback",
            minSendable=1000,
            maxSendable=2_000_000,
            metadata="[]",
            commentAllowed=140,
        )

    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.perform_lnaddress_proxy",
        fake_proxy,
    )
    _install_dns(monkeypatch, {"example.com": "1.1.1.1"})
    captured = _install_client(
        monkeypatch,
        _FakeLnurlResponse(json.dumps({"pr": _KNOWN_INVOICE}).encode()),
    )

    result = await decode_any_lightning_string(
        "brianoflondon@sats.v4v.app",
        lnd_client=lnd_client,
        zero_amount_invoice_send_msats=Decimal(1_356_000),
        comment="test comment",
    )
    assert isinstance(result, PayReq)
    assert result.destination == _KNOWN_DESTINATION
    assert captured["follow_redirects"] is False
    assert captured["trust_env"] is False
    assert isinstance(captured["transport"], _PublicLnurlTransport)
    assert captured["url"] == "https://example.com/callback"
    assert captured["params"]["amount"] == 1_356_000
    assert captured["params"]["comment"] == "test comment"
    assert seen["pay_request"] == _KNOWN_INVOICE


def _addrinfo(ip: str, port: int) -> list:
    if ":" in ip:
        return [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", (ip, port, 0, 0))]
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]


def _install_dns(monkeypatch: pytest.MonkeyPatch, mapping: dict[str, str | list[str]]) -> None:
    def fake_getaddrinfo(host, port, *args, **kwargs):
        answer = mapping[host]
        ips = answer if isinstance(answer, list) else [answer]
        rows = []
        for ip in ips:
            rows.extend(_addrinfo(ip, port))
        return rows

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)


class _FakeLnurlResponse:
    def __init__(
        self,
        body: bytes,
        status_code: int = 200,
        content_type: str = "application/json",
        is_redirect: bool = False,
    ):
        self.status_code = status_code
        self.is_redirect = is_redirect
        self.headers = {"content-type": content_type}
        self._body = body
        self.request = httpx.Request("GET", "https://pay.example/.well-known/lnurlp/user")

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            response = httpx.Response(self.status_code, request=self.request)
            raise httpx.HTTPStatusError("lookup failed", request=self.request, response=response)

    async def aiter_bytes(self):
        yield self._body

    async def aclose(self) -> None:
        return None


class _StreamContext:
    def __init__(self, response: _FakeLnurlResponse):
        self._response = response

    async def __aenter__(self) -> _FakeLnurlResponse:
        return self._response

    async def __aexit__(self, *args) -> None:
        return None


def _install_client(monkeypatch: pytest.MonkeyPatch, response: _FakeLnurlResponse) -> dict:
    captured: dict = {}

    class FakeClient:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        def stream(self, method, url, headers=None, params=None):
            captured["method"] = method
            captured["url"] = url
            captured["headers"] = headers
            captured["params"] = params
            return _StreamContext(response)

    def sync_get(*args, **kwargs):
        raise AssertionError("sync httpx.get must not be used")

    monkeypatch.setattr("v4vapp_backend_v2.actions.lnurl_decode.httpx.AsyncClient", FakeClient)
    monkeypatch.setattr("v4vapp_backend_v2.actions.lnurl_decode.httpx.get", sync_get)
    return captured


def _pay_body(callback: str = "https://pay.example/lnurl/cb") -> bytes:
    return json.dumps(
        {
            "callback": callback,
            "minSendable": 1000,
            "maxSendable": 2_000_000,
            "metadata": "[]",
            "tag": "payRequest",
            "commentAllowed": 140,
        }
    ).encode()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, message",
    [
        ("http://pay.example/.well-known/lnurlp/user", "https"),
        ("https://user:pass@pay.example/.well-known/lnurlp/user", "credentials"),
        ("https://pay.example:8443/.well-known/lnurlp/user", "port 443"),
        ("https://pay.example/.well-known/lnurlp/user?x=1", "query"),
        ("https://pay.example/.well-known/lnurlp/user#frag", "fragment"),
        ("https://127.0.0.1/.well-known/lnurlp/user", "domain name"),
        ("https://[::1]/.well-known/lnurlp/user", "domain name"),
        ("https://localhost/.well-known/lnurlp/user", "not allowed"),
        ("https://printer.local/.well-known/lnurlp/user", "not allowed"),
        ("https://metadata.google.internal/.well-known/lnurlp/user", "not allowed"),
        ("https://pay.example/.well-known/lnurlp/../admin", "must use"),
        ("https://pay.example/.well-known/lnurlp/%2e%2e", "name is not allowed"),
        ("https://pay.example/api/lnurl", "must use"),
        ("https://pay.example/.well-known/lnurlp/user/extra", "must use"),
    ],
)
async def test_well_known_lookup_rejects_unsafe_urls(
    monkeypatch: pytest.MonkeyPatch, url: str, message: str
):
    def explode(*args, **kwargs):
        raise AssertionError("DNS should not be queried for a rejected URL")

    monkeypatch.setattr(socket, "getaddrinfo", explode)
    failure: dict[str, str] = {}
    with pytest.raises(LnurlException, match=message):
        await perform_lnaddress_proxy(url, failure)
    assert message in failure["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ip",
    ["10.0.0.1", "127.0.0.1", "169.254.169.254", "100.64.0.1", "224.0.0.1", "0.0.0.0"],
)
async def test_resolve_rejects_non_public_ipv4(monkeypatch: pytest.MonkeyPatch, ip: str):
    _install_dns(monkeypatch, {"pay.example": ip})
    with pytest.raises(LnurlLookupRejected, match="not public"):
        await _resolve_public_addresses("pay.example")


@pytest.mark.asyncio
@pytest.mark.parametrize("ip", ["::1", "::ffff:127.0.0.1", "fec0::1", "fe80::1"])
async def test_resolve_rejects_non_public_ipv6(monkeypatch: pytest.MonkeyPatch, ip: str):
    _install_dns(monkeypatch, {"pay.example": ip})
    with pytest.raises(LnurlLookupRejected, match="not public"):
        await _resolve_public_addresses("pay.example")


@pytest.mark.asyncio
async def test_resolve_rejects_mixed_public_and_private(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": ["1.1.1.1", "10.0.0.1"]})
    with pytest.raises(LnurlLookupRejected, match="not public"):
        await _resolve_public_addresses("pay.example")


@pytest.mark.asyncio
async def test_resolve_failure_is_not_a_lookup(monkeypatch: pytest.MonkeyPatch):
    def fake_getaddrinfo(host, port, *args, **kwargs):
        raise socket.gaierror("no such host")

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    with pytest.raises(LnurlLookupRejected, match="did not resolve"):
        await _resolve_public_addresses("missing.example")


@pytest.mark.asyncio
async def test_backend_connects_to_checked_public_address(monkeypatch: pytest.MonkeyPatch):
    async def fake_resolve(host: str) -> list[str]:
        assert host == "pay.example"
        return ["1.1.1.1", "8.8.8.8"]

    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode._resolve_public_addresses",
        fake_resolve,
    )
    seen: list[str] = []

    class FakeInner:
        async def connect_tcp(
            self, host, port, timeout=None, local_address=None, socket_options=None
        ):
            seen.append(host)
            if host == "1.1.1.1":
                raise OSError("connection refused")
            return "stream"

        async def sleep(self, seconds: float) -> None:
            return None

    backend = _PublicAddressBackend()
    backend._inner = FakeInner()
    result = await backend.connect_tcp("pay.example", 443)
    assert result == "stream"
    assert seen == ["1.1.1.1", "8.8.8.8"]


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_uses_async_client(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1", "v4v.app": "1.1.1.1"})
    captured = _install_client(monkeypatch, _FakeLnurlResponse(_pay_body()))
    failure: dict[str, str] = {}

    parsed = await perform_lnaddress_proxy(
        "https://pay.example/.well-known/lnurlp/v4vapp.dev",
        failure,
    )

    assert parsed.tag == "payRequest"
    assert str(parsed.callback).rstrip("/") == "https://pay.example/lnurl/cb"
    assert captured["follow_redirects"] is False
    assert captured["trust_env"] is False
    assert isinstance(captured["transport"], _PublicLnurlTransport)
    assert captured["method"] == "GET"
    assert captured["url"] == "https://pay.example/.well-known/lnurlp/v4vapp.dev"
    assert "error" not in failure


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_uses_idna_hostname(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"xn--bcher-kva.example": "1.1.1.1"})
    captured = _install_client(
        monkeypatch,
        _FakeLnurlResponse(_pay_body("https://xn--bcher-kva.example/lnurl/cb")),
    )
    await perform_lnaddress_proxy(
        "https://bücher.example/.well-known/lnurlp/user",
        {},
    )
    assert captured["url"] == "https://xn--bcher-kva.example/.well-known/lnurlp/user"


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_allows_own_domain(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"v4v.app": "1.1.1.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(_pay_body("https://v4v.app/lnurl/cb")),
    )
    parsed = await perform_lnaddress_proxy(
        "https://V4V.app/.well-known/lnurlp/v4vapp.dev",
        {},
    )
    assert parsed.min_sendable == 1000


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_refuses_redirect(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(b"", status_code=302, is_redirect=True),
    )
    failure: dict[str, str] = {}
    with pytest.raises(LnurlException, match="must not redirect"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", failure)
    assert "redirect" in failure["error"]


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_caps_body(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    _install_client(monkeypatch, _FakeLnurlResponse(b"{" + b"a" * (64 * 1024)))
    failure: dict[str, str] = {}
    with pytest.raises(LnurlException, match="too large"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", failure)


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_rejects_html(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(_pay_body(), content_type="text/html"),
    )
    with pytest.raises(LnurlException, match="did not return JSON"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", {})


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_reports_lnurl_error(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    body = json.dumps({"status": "ERROR", "reason": "no such user"}).encode()
    _install_client(monkeypatch, _FakeLnurlResponse(body))
    failure: dict[str, str] = {}
    with pytest.raises(LnurlException, match="no such user"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", failure)
    assert failure["error"] == "no such user"


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_rejects_private_callback(
    monkeypatch: pytest.MonkeyPatch,
):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1", "evil.example": "127.0.0.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(_pay_body("https://evil.example/callback")),
    )
    failure: dict[str, str] = {}
    with pytest.raises(LnurlException, match="callback is not allowed"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", failure)


@pytest.mark.asyncio
async def test_perform_lnaddress_proxy_rejects_http_callback(monkeypatch: pytest.MonkeyPatch):
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(_pay_body("http://pay.example/callback")),
    )
    with pytest.raises(LnurlException, match="callback is not allowed"):
        await perform_lnaddress_proxy("https://pay.example/.well-known/lnurlp/user", {})


@pytest.mark.asyncio
async def test_bech32_lnurl_must_be_well_known(monkeypatch: pytest.MonkeyPatch):
    async def must_not_fetch(url: str, failure: dict):
        raise AssertionError(f"should not fetch {url}")

    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.perform_lnaddress_proxy",
        must_not_fetch,
    )
    encoded = lnurl_encode("https://evil.example/admin")
    with pytest.raises(LnurlException, match="not valid lnurl"):
        await decode_any_lnurp_or_lightning_address({"bech32Lnurl": encoded})


def _proxy_with_callback(callback: str):
    async def fake_proxy(url: str, failure: dict):
        return LnurlPayResponseComment(
            callback=callback,
            minSendable=1000,
            maxSendable=2_000_000,
            metadata="[]",
        )

    return fake_proxy


@pytest.mark.asyncio
async def test_invoice_fetch_refuses_private_callback(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.perform_lnaddress_proxy",
        _proxy_with_callback("https://evil.example/callback"),
    )
    _install_dns(monkeypatch, {"evil.example": "127.0.0.1"})

    def sync_client(*args, **kwargs):
        raise AssertionError("sync httpx.Client must not be used")

    monkeypatch.setattr("v4vapp_backend_v2.actions.lnurl_decode.httpx.Client", sync_client)
    with pytest.raises(LnurlException, match="not public"):
        await decode_any_lightning_string(
            "user@pay.example",
            lnd_client=object(),
            zero_amount_invoice_send_msats=Decimal(1000),
        )


@pytest.mark.asyncio
async def test_invoice_fetch_refuses_redirect(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        "v4vapp_backend_v2.actions.lnurl_decode.perform_lnaddress_proxy",
        _proxy_with_callback("https://pay.example/callback"),
    )
    _install_dns(monkeypatch, {"pay.example": "1.1.1.1"})
    _install_client(
        monkeypatch,
        _FakeLnurlResponse(b"", status_code=302, is_redirect=True),
    )
    with pytest.raises(LnurlException, match="must not redirect"):
        await decode_any_lightning_string(
            "user@pay.example",
            lnd_client=object(),
            zero_amount_invoice_send_msats=Decimal(1000),
        )

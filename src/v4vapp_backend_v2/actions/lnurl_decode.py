import asyncio
import ipaddress
import json
import re
import socket
from decimal import Decimal
from urllib.parse import parse_qs, unquote, urlparse, urlsplit

import httpcore
import httpx
from bech32 import convertbits
from pydantic import AnyUrl, ValidationError

from v4vapp_backend_v2.actions.lnurl_models import (
    LNURL_WELL_KNOWN_REGEX,
    LnurlPayResponseComment,
    LnurlProxyData,
    lnurl_bech32_decode,
    strip_lightning,
)
from v4vapp_backend_v2.config.setup import InternalConfig, logger
from v4vapp_backend_v2.lnd_grpc.lnd_client import LNDClient
from v4vapp_backend_v2.lnd_grpc.lnd_functions import (
    get_node_alias_from_pub_key,
    get_pay_req_from_pay_request,
)
from v4vapp_backend_v2.models.pay_req import PayReq, protobuf_pay_req_to_pydantic

# Get this from the config
LNURL_BASE_URL = "https://v4v.app/"

# LUD-16 lookup limits. A payRequest document is a small JSON object.
_LNURL_TIMEOUT = httpx.Timeout(5.0, connect=3.0)
_MAX_LNURL_BODY = 64 * 1024
_JSON_MEDIA_TYPES = frozenset({"application/json", "text/plain", "application/ld+json"})
_WELL_KNOWN_PATH = re.compile(r"^/\.well-known/lnurlp/([^/]+)$")
_LNURL_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$")
_DNS_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")
_BLOCKED_HOSTS = frozenset({
    "localhost",
    "localhost.localdomain",
    "metadata",
    "metadata.google.internal",
})
_BLOCKED_SUFFIXES = (
    ".local",
    ".localhost",
    ".internal",
    ".home",
    ".lan",
    ".localdomain",
    ".arpa",
)
# Python's ipaddress marks deprecated IPv6 site-local fec0::/10 as global.
_IPV6_SITE_LOCAL = ipaddress.IPv6Network("fec0::/10")


class LnurlLookupRejected(Exception):
    """Caller-facing reason a lightning-address lookup was refused."""


class LnurlException(Exception):
    """Custom exception for LNURL errors."""

    def __init__(self, message: str | None = None, failure: dict[str, str] | None = None):
        if message is None and failure:
            message = failure.get("error", "Unknown error")
        super().__init__(message)


def check_lightning_address(lightning_address: str, get_url: bool = False) -> str:
    """
    Return the lightning_address URL if the lightning address is valid.

    Args:
        lightning_address (str): The lightning address to check.
        get_url (bool, optional): Whether to return the URL instead of the
        lightning address.
            Defaults to False.

    Returns:
        str: The lightning_address URL if the lightning address is valid,
            or the lightning address itself if `get_url` is False.

    """
    try:
        username, path = lightning_address.split("@")
        found_url = AnyUrl(f"https://{path}/.well-known/lnurlp/{username}")
        if get_url:
            return str(found_url)
        return lightning_address
    except Exception:
        return ""


def check_bech32_lnurl(bech32_lnurl: str) -> str:
    """
    Test for a bech32 string as a valid lnurl. Returns a decoded URL
    or empty string if not a bech32 url.

    Parameters:
    - bech32_lnurl (str): The bech32 string to be checked.

    Returns:
    - str: The decoded URL if the bech32 string is valid, otherwise an empty string.
    """
    try:
        # decoded_url = lnurl_decode(bech32_lnurl)
        bech32_lnurl = strip_lightning(bech32_lnurl)
        _, data = lnurl_bech32_decode(bech32_lnurl)
        try:
            bech32_data = convertbits(data, 5, 8, False)
            assert bech32_data
            url = bytes(bech32_data).decode("utf-8")
            return url
        except UnicodeDecodeError:
            logger.debug("LNURL bech32 payload was not valid UTF-8")

    except Exception as ex:
        logger.debug(f"LNURL bech32 string could not be decoded: {ex}")
    return ""


def check_bech32_or_lightning_address(anything: str) -> tuple[str, str]:
    """
    Checks if the given string is a valid lightning address or bech32 address.

    Args:
        anything (str): The string to be checked.

    Returns:
        tuple[str, str]: A tuple containing the result of checking the lightning address
        and the bech32 address, respectively.
    """
    return check_lightning_address(anything), check_bech32_lnurl(anything)


async def decode_any_lightning_string(
    input: str,
    zero_amount_invoice_send_msats: Decimal = Decimal(0),
    comment: str = "",
    lnd_client: LNDClient | None = None,
) -> PayReq:
    """
    Takes in a string and checks if it is a valid LNURL or a valid Lightning Address.

    Args:
        input (str): The input string to decode.
        zero_amount_invoice_send_msats (int, optional): The amount in millisatoshis. Defaults to 0.
                this amount is used for zero amount invoices and ignored if not a zero amount invoice.
        comment (str, optional): A comment to include. Defaults to "".

    Returns:
        PayReq: Returns a PayReq object if the input is a valid Lightning invoice,
                  otherwise raises an exception.

        the value which will be paid is pay_req.value_msat, which is the amount in millisatoshis.

    Raises:
        LNDInvoiceError: If the amount is out of the allowed range or the comment is too long
        some other error with the LNDInvoice.
    """
    input = strip_lightning(input)
    extras = input.split(" ", 1)
    if len(extras) > 1:
        comment = extras[1] if not comment else comment
        input = extras[0]

    _owns_client = not lnd_client
    if _owns_client:
        lnd_config = InternalConfig().config.lnd_config
        lnd_client = LNDClient(connection_name=lnd_config.default)

    try:
        return await _decode_any_lightning_string_inner(
            input=input,
            lnd_client=lnd_client,
            zero_amount_invoice_send_msats=zero_amount_invoice_send_msats,
            comment=comment,
        )
    finally:
        if _owns_client:
            await lnd_client.disconnect()


async def _decode_any_lightning_string_inner(
    input: str,
    lnd_client: LNDClient,
    zero_amount_invoice_send_msats: Decimal = Decimal(0),
    comment: str = "",
) -> "PayReq":
    if input.startswith("lnbc"):
        lnrpc_pay_req = await get_pay_req_from_pay_request(
            pay_request=input, lnd_client=lnd_client
        )
        # # Dealing with a zero sat invoice record the amount to be sent.
        # if ln_invoice.zero_sat:
        #     ln_invoice.force_send_sats = sats
        pay_req = protobuf_pay_req_to_pydantic(lnrpc_pay_req, pay_req_str=input)
        pay_req.dest_alias = await get_node_alias_from_pub_key(
            pay_req.destination, lnd_client=lnd_client
        )
        pay_req.send_everything = pay_req.is_zero_value or False
        return pay_req

    data = LnurlProxyData(
        anything=input,
    )
    try:
        response = await decode_any_lnurp_or_lightning_address(data)
        if response.tag != "payRequest":
            raise LnurlException("Not a valid LNURLp or Lightning Address")
        if not (response.min_sendable <= zero_amount_invoice_send_msats <= response.max_sendable):
            message = f"Amount {zero_amount_invoice_send_msats // 1_000:,} out of range: {response.min_sendable // 1_000:,} -> {response.max_sendable // 1_000:,}"
            logger.warning(message, extra={"notification": False})
            raise LnurlException(
                message=message,
                failure={"error": "amount out of range"},
            )
        if not response.comment_allowed:
            params = {"amount": int(zero_amount_invoice_send_msats)}
        else:
            if comment and len(comment) > response.comment_allowed:
                comment = comment[: response.comment_allowed]
            params = {"amount": int(zero_amount_invoice_send_msats), "comment": comment}

    except LnurlException as ex:
        logger.debug(
            f"LnurlException: {ex}", extra={"notification": False, "lnurl_failure": str(ex)}
        )
        # Bare raise to avoid chaining exceptions
        raise

    # Our amount and comment replace any values already on the callback.
    parsed_callback = urlsplit(str(response.callback))
    query_params = {key: value[0] for key, value in parse_qs(parsed_callback.query).items()}
    merged_params = {**query_params, **params}

    try:
        callback_host = _validated_callback_url(str(response.callback))
        await _resolve_public_addresses(callback_host)
        callback_url = f"https://{callback_host}{parsed_callback.path}"
        body = await _fetch_lnurl_body(callback_url, params=merged_params)
        response_data = json.loads(body)
    except LnurlLookupRejected as ex:
        logger.warning(f"LNURL invoice request refused: {ex}")
        raise LnurlException(failure={"error": str(ex)}) from ex
    except json.JSONDecodeError as ex:
        logger.warning(f"LNURL invoice response was not JSON: {ex}")
        raise LnurlException(failure={"error": "lightning address invoice was not JSON"}) from ex
    except httpx.HTTPStatusError as ex:
        logger.warning(f"LNURL invoice HTTP status {ex.response.status_code}")
        raise LnurlException(failure={"error": "lightning address invoice was rejected"}) from ex
    except httpx.RequestError as ex:
        logger.warning(f"LNURL invoice request failed: {ex}")
        raise LnurlException(failure={"error": "lightning address invoice request failed"}) from ex
    except Exception as ex:
        logger.exception(
            f"Unexpected error fetching lightning address invoice: {ex}",
            extra={"notification": False},
        )
        raise LnurlException(failure={"error": "lightning address invoice request failed"}) from ex

    invoice = response_data.get("pr") if isinstance(response_data, dict) else None
    if not isinstance(invoice, str) or not invoice:
        raise LnurlException("No payment request found in response")
    lnrpc_pay_req = await get_pay_req_from_pay_request(pay_request=invoice, lnd_client=lnd_client)
    if lnrpc_pay_req:
        return protobuf_pay_req_to_pydantic(lnrpc_pay_req, pay_req_str=invoice)
    raise LnurlException("No payment request found in response")


async def decode_any_lnurp_or_lightning_address(
    data: dict[str, str] | LnurlProxyData,
) -> LnurlPayResponseComment:
    """
    Decode any of LNURLp or Lightning Address. Raises HTTPException
    if the data is not valid.

    Args:
        data (LnurlProxyData): The data to be decoded.

    Returns:
        LnurlPayResponseComment: The decoded LNURLp response.

    Raises:
        HTTPException: If the data is not valid.

    """
    found = False
    failure: dict[str, str] = {}
    if not isinstance(data, LnurlProxyData):
        try:
            data = LnurlProxyData(**data)
        except Exception as ex:
            failure["error"] = str(ex)
            raise LnurlException(failure=failure)

    if data.anything:
        try:
            data.anything = strip_lightning(data.anything)
        except Exception as ex:
            logger.warning(f"Error decoding URL from lightning address: {ex}")
            failure["error"] = "processing anything failed"

        data.lightning_address = data.anything  # type: ignore

    if data.lightning_address:
        la = strip_lightning(data.lightning_address)
        data.decoded_url = check_lightning_address(la, get_url=True)
        if data.decoded_url:
            found = True
        else:
            failure["error"] = "not lightning address"

    if not found and data.anything:
        data.bech32_lnurl = data.anything

    if not data.decoded_url and data.bech32_lnurl:
        data.decoded_url = check_bech32_lnurl(data.bech32_lnurl)
        if data.decoded_url:
            found = True
            failure["message"] = "processing as bech32 lnurl"
        else:
            failure["error"] = "not lnurl"

    if not found and data.anything:
        data.decoded_url = data.anything

    if data.decoded_url:
        # Bech32 only proves the string decoded. It does not make an arbitrary URL safe.
        if not re.search(LNURL_WELL_KNOWN_REGEX, str(data.decoded_url)):
            failure["error"] = "not valid lnurl"
            failure["message"] = "Can't process"
            raise LnurlException(failure=failure)
        logger.info(f"Proxying: {data.decoded_url}")
        try:
            failure["message"] = "processing as lightning address"
            lpr = await perform_lnaddress_proxy(url=data.decoded_url, failure=failure)
        except Exception as ex:
            logger.error(f"Error in proxy {ex}")
            raise LnurlException(failure=failure)
        return lpr
    failure["message"] = "nothing to process"
    raise LnurlException(failure=failure)


def _fail(failure: dict[str, str], message: str) -> LnurlException:
    failure["error"] = message
    return LnurlException(failure=failure)


def _is_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """True for a global unicast address that is safe to open a connection to."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if isinstance(ip, ipaddress.IPv6Address) and ip in _IPV6_SITE_LOCAL:
        return False
    return bool(
        ip.is_global
        and not ip.is_multicast
        and not ip.is_reserved
        and not ip.is_loopback
        and not ip.is_link_local
        and not ip.is_private
        and not ip.is_unspecified
    )


def _reject_blocked_host(host: str) -> str:
    """Return an IDNA ASCII hostname, or reject IP literals and internal names."""
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError as ex:
        raise LnurlLookupRejected("lightning address host is not allowed") from ex
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise LnurlLookupRejected("lightning address host must be a domain name")
    if host in _BLOCKED_HOSTS or host.endswith(_BLOCKED_SUFFIXES):
        raise LnurlLookupRejected("lightning address host is not allowed")
    labels = host.split(".")
    if len(labels) < 2 or any(not _DNS_LABEL.fullmatch(label) for label in labels):
        raise LnurlLookupRejected("lightning address host is not allowed")
    if labels[-1].isdigit():
        raise LnurlLookupRejected("lightning address host is not allowed")
    return host


def _validated_well_known_url(url: str) -> str:
    """Accept only a LUD-16 https://host/.well-known/lnurlp/<name> URL."""
    parsed = urlsplit(url.strip())
    if parsed.scheme != "https":
        raise LnurlLookupRejected("lightning address lookup must use https")
    if parsed.username is not None or parsed.password is not None:
        raise LnurlLookupRejected("lightning address lookup URL must not include credentials")
    if parsed.port not in (None, 443):
        raise LnurlLookupRejected("lightning address lookup must use port 443")
    if parsed.query or parsed.fragment:
        raise LnurlLookupRejected(
            "lightning address lookup URL must not include a query or fragment"
        )
    host = parsed.hostname
    if host is None:
        raise LnurlLookupRejected("lightning address host is not allowed")
    host = _reject_blocked_host(host.rstrip(".").lower())
    match = _WELL_KNOWN_PATH.fullmatch(unquote(parsed.path))
    if match is None:
        raise LnurlLookupRejected("lightning address lookup must use /.well-known/lnurlp/<name>")
    username = match.group(1)
    if ".." in username or _LNURL_NAME.fullmatch(username) is None:
        raise LnurlLookupRejected("lightning address name is not allowed")
    return f"https://{host}/.well-known/lnurlp/{username}"


def _validated_callback_url(url: str) -> str:
    """Accept the payRequest callback only when it is public https on port 443."""
    parsed = urlsplit(url.strip())
    if parsed.scheme != "https":
        raise LnurlLookupRejected("lightning address callback must use https")
    if parsed.username is not None or parsed.password is not None:
        raise LnurlLookupRejected("lightning address callback must not include credentials")
    if parsed.port not in (None, 443):
        raise LnurlLookupRejected("lightning address callback must use port 443")
    if parsed.fragment or not parsed.path or parsed.path.startswith("//"):
        raise LnurlLookupRejected("lightning address callback is not allowed")
    host = parsed.hostname
    if host is None:
        raise LnurlLookupRejected("lightning address callback is not allowed")
    return _reject_blocked_host(host.rstrip(".").lower())


async def _resolve_public_addresses(host: str) -> list[str]:
    """Resolve host and refuse the name if any address is not public unicast.

    A mixed answer that includes a private address is refused entirely, so the
    caller cannot be steered onto a local or link-local target.
    """
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except socket.gaierror as ex:
        logger.info(f"LNURL host {host} did not resolve: {ex}")
        raise LnurlLookupRejected("lightning address host did not resolve") from ex
    addresses: list[str] = []
    for info in infos:
        ip_text = str(info[4][0]).split("%", 1)[0]
        try:
            ip = ipaddress.ip_address(ip_text)
        except ValueError as ex:
            raise LnurlLookupRejected("lightning address host is not allowed") from ex
        if not _is_public_ip(ip):
            logger.info(f"LNURL host {host} resolved to non-public {ip}")
            raise LnurlLookupRejected("lightning address host is not public")
        peer: ipaddress.IPv4Address | ipaddress.IPv6Address = ip
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
            peer = ip.ipv4_mapped
        rendered = str(peer)
        if rendered not in addresses:
            addresses.append(rendered)
    if not addresses:
        raise LnurlLookupRejected("lightning address host did not resolve")
    return addresses


class _PublicAddressBackend(httpcore.AsyncNetworkBackend):
    """Connect to a public address checked at connect time.

    The TLS handshake still uses the original hostname. Only the TCP peer is
    pinned, which closes the gap where DNS is checked and then resolved again.
    """

    def __init__(self) -> None:
        self._inner = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: object = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            addresses = await _resolve_public_addresses(host)
        except LnurlLookupRejected as ex:
            raise httpcore.ConnectError(str(ex)) from ex
        last_error: Exception | None = None
        for address in addresses:
            try:
                return await self._inner.connect_tcp(
                    address,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,  # type: ignore[arg-type]
                )
            except Exception as ex:
                last_error = ex
        if last_error is None:
            raise httpcore.ConnectError("lightning address host did not resolve")
        raise last_error

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: object = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("unix sockets are not used for lightning address lookups")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _PublicLnurlTransport(httpx.AsyncHTTPTransport):
    """HTTPS transport that opens lightning-address lookups only to public addresses.

    httpx does not accept a network backend, so the pool created by
    AsyncHTTPTransport is replaced. Certificate checks still use the hostname.
    """

    def __init__(self) -> None:
        super().__init__(retries=0, trust_env=False)
        ssl_context = httpx.create_ssl_context(verify=True, trust_env=False)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context,
            retries=0,
            max_connections=10,
            network_backend=_PublicAddressBackend(),
        )


def _json_media_type(content_type: str) -> bool:
    if not content_type:
        return True
    media = content_type.split(";", 1)[0].strip().lower()
    return media in _JSON_MEDIA_TYPES or media.endswith("+json")


async def _fetch_lnurl_body(
    url: str,
    params: dict[str, str | int] | None = None,
) -> bytes:
    request_args: dict[str, object] = {"headers": {"Accept": "application/json"}}
    if params:
        request_args["params"] = params
    async with (
        httpx.AsyncClient(
            transport=_PublicLnurlTransport(),
            timeout=_LNURL_TIMEOUT,
            follow_redirects=False,
            trust_env=False,
        ) as client,
        client.stream("GET", url, **request_args) as response,
    ):
        if response.is_redirect or response.status_code >= 300:
            raise LnurlLookupRejected("lightning address request must not redirect")
        response.raise_for_status()
        if not _json_media_type(response.headers.get("content-type", "")):
            raise LnurlLookupRejected("lightning address lookup did not return JSON")
        size = 0
        chunks: list[bytes] = []
        async for chunk in response.aiter_bytes():
            size += len(chunk)
            if size > _MAX_LNURL_BODY:
                raise LnurlLookupRejected("lightning address lookup response is too large")
            chunks.append(chunk)
        return b"".join(chunks)


async def perform_lnaddress_proxy(url: str, failure: dict[str, str]) -> LnurlPayResponseComment:
    """
    Fetch the LUD-16 payRequest document for a lightning address.

    The URL must be https on port 443, with no credentials, query, or fragment,
    and a single name under /.well-known/lnurlp/. The host must be a public DNS
    name. If any resolved address is not public unicast, the lookup is refused.
    The TCP connection uses an address checked at connect time. Redirects and
    HTTP(S)_PROXY are ignored, and the body is capped. The callback inside the
    document must also be public https.

    Addresses on this service's own domain are still fetched. They are real
    payees, and this lookup is already limited to the public well-known URL.

    Args:
        url: The .well-known/lnurlp URL to look up.
        failure: Updated with a short error string when the lookup is refused.

    Returns:
        LnurlPayResponseComment: The validated pay request.

    Raises:
        LnurlException: If the URL, the response, or the callback is not acceptable.
    """
    lookup_url = ""
    try:
        lookup_url = _validated_well_known_url(url)
        lookup_host = urlsplit(lookup_url).hostname
        if lookup_host is None:
            raise LnurlLookupRejected("lightning address host is not allowed")
        await _resolve_public_addresses(lookup_host)
        body = await _fetch_lnurl_body(lookup_url)
    except LnurlLookupRejected as ex:
        raise _fail(failure, str(ex)) from ex
    except httpx.HTTPStatusError as ex:
        logger.warning(
            f"LNURL lookup HTTP status {ex.response.status_code} for {lookup_url}",
        )
        raise _fail(failure, "lightning address lookup was rejected") from ex
    except httpx.RequestError as ex:
        logger.warning(f"LNURL lookup request failed for {lookup_url}: {ex}")
        raise _fail(failure, "lightning address lookup failed") from ex
    except Exception as ex:
        logger.warning(f"LNURL lookup failed for {lookup_url}: {ex}")
        raise _fail(failure, "lightning address lookup failed") from ex

    try:
        payload = json.loads(body)
    except json.JSONDecodeError as ex:
        logger.warning(f"LNURL lookup returned invalid JSON for {lookup_url}: {ex}")
        raise _fail(failure, "lightning address lookup returned invalid JSON") from ex
    if not isinstance(payload, dict):
        raise _fail(failure, "lightning address lookup returned invalid JSON")
    if payload.get("status") == "ERROR":
        reason = " ".join(str(payload.get("reason", "lightning address lookup failed")).split())
        raise _fail(failure, reason[:200] or "lightning address lookup failed")

    try:
        parsed = LnurlPayResponseComment.model_validate(payload)
    except (ValidationError, TypeError, ValueError) as ex:
        logger.warning(f"LNURL lookup failed validation for {lookup_url}: {ex}")
        raise _fail(failure, "lightning address lookup returned an invalid pay request") from ex

    callback = str(parsed.callback)
    try:
        callback_host = _validated_callback_url(callback)
        await _resolve_public_addresses(callback_host)
    except LnurlLookupRejected as ex:
        logger.warning(f"LNURL callback refused for {lookup_url}: {ex}")
        raise _fail(failure, "lightning address callback is not allowed") from ex
    return parsed


def lightning_address_url(hive_accname: str, prefix: str = "") -> str:
    """Return the lightning address URL."""
    blob = urlparse(LNURL_BASE_URL)
    if prefix:
        lightning_address = f"{hive_accname}@{prefix}.{blob.netloc}"
    else:
        lightning_address = f"{hive_accname}{blob.netloc}"
    return lightning_address

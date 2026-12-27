"""The outbound HTTP boundary. Swap it via ``RULE_ENGINE_HTTP_SENDER`` (tests use a fake)."""

import ipaddress
import socket
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import requests

from flow_common import conf


@dataclass
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes
    truncated: bool = False


class HttpError(Exception):
    pass


class HttpNetworkError(HttpError):
    """``request_sent`` is False when the connection never opened, so a retry is always safe."""

    def __init__(self, message: str, request_sent: bool):
        super().__init__(message)
        self.request_sent = request_sent


class HttpTimeout(HttpError):
    pass


class BlockedDestination(HttpError):
    pass


@dataclass
class SendRequest:
    method: str
    url: str
    headers: dict[str, str] = field(default_factory=dict)
    params: dict | None = None
    body: bytes | None = None
    timeout: float = 10.0
    max_bytes: int = 1_000_000


def assert_public_host(url: str) -> None:
    """Reject destinations that resolve to private, loopback or link-local addresses."""
    host = urlsplit(url).hostname
    if not host:
        raise BlockedDestination("URL has no host")
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror as exc:
        raise HttpNetworkError(str(exc), request_sent=False) from exc
    for info in infos:
        address = ipaddress.ip_address(info[4][0])
        if (
            address.is_private
            or address.is_loopback
            or address.is_link_local
            or address.is_reserved
            or address.is_multicast
        ):
            raise BlockedDestination("Destination resolves to a non-public address")


class RequestsSender:
    def send(self, request: SendRequest) -> HttpResponse:
        if not conf.get("ALLOW_INSECURE_HTTP") and urlsplit(request.url).scheme != "https":
            raise BlockedDestination("Only https destinations are allowed")
        if not conf.get("ALLOW_PRIVATE_NETWORKS"):
            assert_public_host(request.url)
        try:
            response = requests.request(
                request.method,
                request.url,
                headers=request.headers,
                params=request.params,
                data=request.body,
                timeout=request.timeout,
                allow_redirects=False,
                stream=True,
            )
        except requests.ConnectTimeout as exc:
            raise HttpNetworkError(str(exc), request_sent=False) from exc
        except requests.Timeout as exc:
            raise HttpTimeout(str(exc)) from exc
        except requests.ConnectionError as exc:
            raise HttpNetworkError(str(exc), request_sent=True) from exc
        try:
            body = response.raw.read(request.max_bytes + 1, decode_content=True)
        finally:
            response.close()
        truncated = len(body) > request.max_bytes
        return HttpResponse(
            status=response.status_code,
            headers={key.lower(): value for key, value in response.headers.items()},
            body=body[: request.max_bytes],
            truncated=truncated,
        )

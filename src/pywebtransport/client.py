"""WebTransport client."""

from __future__ import annotations

__all__: list[str] = ["WebTransportClient"]

import asyncio
import ipaddress
import logging
import re
import socket
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Final, Self, cast

from pywebtransport._controller.controller import EndpointController
from pywebtransport.config import ClientConfig
from pywebtransport.connection import WebTransportConnection
from pywebtransport.exceptions import ClientError, ConnectionError, TimeoutError
from pywebtransport.session import WebTransportSession
from pywebtransport.types import Address, ConnectionHandle, Headers
from pywebtransport.version import __version__

_HTTPS_DEFAULT_PORT: Final[int] = 443
_NAT64_PREFIX_LENGTHS: Final[tuple[int, ...]] = (32, 40, 48, 56, 64, 96)
_NAT64_WELL_KNOWN_IPV4_ADDRESSES: Final[tuple[ipaddress.IPv4Address, ...]] = (
    ipaddress.IPv4Address(address="192.0.0.170"),
    ipaddress.IPv4Address(address="192.0.0.171"),
)
_NAT64_WELL_KNOWN_IPV4_ONLY_NAME: Final[bytes] = b"ipv4only.arpa."
_NAT64_WELL_KNOWN_PREFIX: Final[ipaddress.IPv6Network] = ipaddress.IPv6Network(address="64:ff9b::/96")
_URL_SYNTAX: Final[re.Pattern[str]] = re.compile(
    pattern=(
        r"(?P<scheme>[^:/?#]+)://"
        r"(?:(?:[A-Za-z0-9\-._~!$&'()*+,;=:]|%[0-9A-Fa-f]{2})*@)?"
        r"(?:\[(?P<ip_address>[0-9A-Fa-f:.]+)\]"
        r"|(?P<registered_name>(?:[A-Za-z0-9\-._~!$&'()*+,;=]|%[0-9A-Fa-f]{2})+))"
        r"(?::(?P<port>[0-9]+)?)?"
        r"(?P<path>/(?:[A-Za-z0-9\-._~!$&'()*+,;=:@/]|%[0-9A-Fa-f]{2})*)?"
        r"(?:\?(?P<query>(?:[A-Za-z0-9\-._~!$&'()*+,;=:@/?]|%[0-9A-Fa-f]{2})*))?"
        r"(?:#(?:[A-Za-z0-9\-._~!$&'()*+,;=:@/?]|%[0-9A-Fa-f]{2})*)?"
    )
)

_logger = logging.getLogger(name=__name__)


class WebTransportClient:
    """Manage WebTransport connections."""

    def __init__(self, *, config: ClientConfig | None = None) -> None:
        """Initialize the instance."""
        self._config = config if config is not None else ClientConfig()

        self._closed = False
        self._controller = EndpointController(
            connection_factory=self._create_connection, config=self._config, is_client=True
        )

        self._close_task: asyncio.Task[None] | None = None

        _logger.info("app_client create")

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        await self.close()

    @property
    def config(self) -> ClientConfig:
        """Return the client configuration."""
        return self._config

    @property
    def is_closed(self) -> bool:
        """Return True if the client is closed."""
        return self._closed

    @property
    def local_addresses(self) -> list[Address]:
        """Return the local addresses."""
        return self._controller.get_local_addresses()

    async def close(self) -> None:
        """Terminate the client."""
        if self._close_task is not None and not self._close_task.done():
            await self._close_task
            return

        if self._closed:
            return

        self._close_task = asyncio.create_task(coro=self._close())
        await self._close_task

    async def connect(
        self,
        *,
        url: str,
        headers: Headers | None = None,
        wt_available_protocols: list[str] | None = None,
        timeout: float | None = None,
    ) -> WebTransportSession:
        """Establish a session."""
        if self._close_task is not None:
            raise ClientError(message="app_client validate failed")

        target = _parse_webtransport_url(url=url)
        connect_timeout = timeout if timeout is not None else self._config.connect_timeout

        connection: WebTransportConnection | None = None
        success = False

        try:
            async with asyncio.timeout(delay=connect_timeout):
                default_headers = _merge_headers(
                    base=[(b"user-agent", f"PyWebTransport/{__version__}")], update=self._config.headers
                )
                request_headers = _merge_headers(base=default_headers, update=headers if headers is not None else [])

                effective_wt_available_protocols = (
                    list(self._config.wt_available_protocols)
                    if self._config.wt_available_protocols is not None
                    else None
                )
                effective_wt_available_protocols = (
                    wt_available_protocols if wt_available_protocols is not None else effective_wt_available_protocols
                )

                await self._controller.start()

                resolved_addresses = await _resolve_host(host=target.host, port=target.port)

                connection = await self._controller.create_connection(
                    authority=target.authority, remote_addresses=resolved_addresses, server_name=target.host
                )

                session = await connection.create_session(
                    path=target.path, headers=request_headers, wt_available_protocols=effective_wt_available_protocols
                )

                success = True
                return session

        except asyncio.TimeoutError:
            if connection is not None:
                raise TimeoutError(message=f"wt_session open failed actual={target.host}") from None
            raise TimeoutError(message=f"wt_connection open failed actual={target.host}") from None
        except ConnectionRefusedError as e:
            raise ConnectionError.from_cause(message=f"wt_connection open failed actual={target.host}", cause=e) from e
        except Exception as e:
            if "certificate verify failed" in str(e):
                raise ConnectionError.from_cause(
                    message=f"wt_connection validate failed actual={target.host}", cause=e
                ) from e
            raise ClientError.from_cause(message=f"wt_connection open failed actual={target.host}", cause=e) from e
        finally:
            if not success and connection is not None:
                await connection.close()

    async def _close(self) -> None:
        try:
            await self._controller.close()
        finally:
            self._closed = True

            _logger.info("app_client close")

    def _create_connection(self, controller: EndpointController, handle: ConnectionHandle) -> WebTransportConnection:
        return WebTransportConnection(handle=handle, controller=controller, config=self._config, is_client=True)


@dataclass(frozen=True, kw_only=True, slots=True)
class _ConnectionTarget:

    authority: str
    host: str
    path: str
    port: int


async def _discover_nat64_prefixes() -> list[ipaddress.IPv6Network]:
    loop = asyncio.get_running_loop()
    try:
        resolution_results = await loop.getaddrinfo(
            host=_NAT64_WELL_KNOWN_IPV4_ONLY_NAME, port=None, family=socket.AF_INET6, type=socket.SOCK_DGRAM
        )
    except socket.gaierror:
        return []

    nat64_prefixes: list[ipaddress.IPv6Network] = []
    for resolution_result in resolution_results:
        ip_address = ipaddress.IPv6Address(address=cast(Address, resolution_result[4])[0])
        nat64_prefix = _extract_nat64_prefix(ip_address=ip_address)
        if nat64_prefix is not None and nat64_prefix not in nat64_prefixes:
            nat64_prefixes.append(nat64_prefix)
    return nat64_prefixes


def _extract_nat64_prefix(*, ip_address: ipaddress.IPv6Address) -> ipaddress.IPv6Network | None:
    if ip_address.packed[8] != 0:
        return None

    octets = ip_address.packed[:8] + ip_address.packed[9:]
    for well_known_address in _NAT64_WELL_KNOWN_IPV4_ADDRESSES:
        if octets.count(well_known_address.packed) == 1:
            offset = octets.index(well_known_address.packed)
            prefix_length = offset * 8 if offset <= 8 else (offset + 1) * 8
            if prefix_length in _NAT64_PREFIX_LENGTHS:
                return ipaddress.IPv6Network(
                    address=(ip_address.packed[: prefix_length // 8].ljust(16, b"\x00"), prefix_length)
                )
    return None


def _has_source_address(*, family: socket.AddressFamily, address: Address) -> bool:
    with socket.socket(family=family, type=socket.SOCK_DGRAM) as datagram_socket:
        try:
            datagram_socket.connect(address)
        except OSError:
            return False
    return True


def _merge_headers(
    *, base: list[tuple[str | bytes, str | bytes]], update: Headers | tuple[tuple[str | bytes, str | bytes], ...]
) -> list[tuple[str | bytes, str | bytes]]:
    items = update.items() if isinstance(update, Mapping) else update
    update_headers: list[tuple[str | bytes, str | bytes]] = [
        ((key.encode() if isinstance(key, str) else key).lower(), value) for key, value in items
    ]
    update_keys = {key for key, _ in update_headers}
    return [(key, value) for key, value in base if key not in update_keys] + update_headers


def _parse_webtransport_url(*, url: str) -> _ConnectionTarget:
    components = _URL_SYNTAX.fullmatch(string=url)
    if components is None:
        raise ClientError(message=f"wt_url validate invalid actual={url}")

    if components["scheme"].lower() != "https":
        raise ClientError(message=f"wt_url validate invalid actual={components['scheme']} expected=https")

    try:
        port = int(components["port"]) if components["port"] is not None else _HTTPS_DEFAULT_PORT
    except ValueError as e:
        raise ClientError.from_cause(message=f"wt_url validate invalid actual={components['port']}", cause=e) from e
    if port > 65535:
        raise ClientError(message=f"wt_url validate invalid actual={components['port']}")

    if components["ip_address"] is not None:
        try:
            ipaddress.IPv6Address(address=components["ip_address"])
        except ValueError as e:
            raise ClientError.from_cause(
                message=f"wt_url validate invalid actual={components['ip_address']}", cause=e
            ) from e
        host = components["ip_address"].lower()
    else:
        host = urllib.parse.unquote(string=components["registered_name"])
        if urllib.parse.quote(string=host, safe="!$&'()*+,;=") != host:
            raise ClientError(message=f"wt_url validate invalid actual={components['registered_name']}")
        host = host.lower()

    authority = f"[{host}]" if components["ip_address"] is not None else host
    if port != _HTTPS_DEFAULT_PORT:
        authority += f":{port}"

    path = _remove_dot_segments(path=components["path"]) if components["path"] is not None else "/"
    if components["query"] is not None:
        path += f"?{components['query']}"

    return _ConnectionTarget(authority=authority, host=host, path=path, port=port)


def _remove_dot_segments(*, path: str) -> str:
    output: list[str] = []
    for segment in path.split(sep="/")[1:]:
        if segment == "..":
            if output:
                output.pop()
        elif segment != ".":
            output.append(segment)

    if path.endswith(("/.", "/..")):
        output.append("")

    return "/" + "/".join(output)


async def _resolve_host(*, host: str, port: int) -> list[Address]:
    try:
        resolution_results = socket.getaddrinfo(
            host=host.encode(), port=port, family=socket.AF_UNSPEC, type=socket.SOCK_DGRAM, flags=socket.AI_NUMERICHOST
        )
    except socket.gaierror:
        loop = asyncio.get_running_loop()
        try:
            resolution_results = await loop.getaddrinfo(
                host=host.encode(), port=port, family=socket.AF_UNSPEC, type=socket.SOCK_DGRAM
            )
        except socket.gaierror as e:
            raise ConnectionError(message=f"sys resolve failed actual={host}") from e

    nat64_prefixes: list[ipaddress.IPv6Network] | None = None
    resolved_addresses: list[Address] = []
    for resolution_result in resolution_results:
        address = cast(Address, resolution_result[4])
        synthesized_addresses: list[Address] = []

        if resolution_result[0] == socket.AF_INET and not _has_source_address(family=socket.AF_INET, address=address):
            if nat64_prefixes is None:
                nat64_prefixes = await _discover_nat64_prefixes()

            ip_address = ipaddress.IPv4Address(address=address[0])
            synthesized_addresses = [
                (str(_synthesize_nat64_address(prefix=prefix, ip_address=ip_address)), port, 0, 0)
                for prefix in nat64_prefixes
                if prefix != _NAT64_WELL_KNOWN_PREFIX or ip_address.is_global
            ]

        for resolved_address in synthesized_addresses or [address]:
            if resolved_address not in resolved_addresses:
                resolved_addresses.append(resolved_address)
    return resolved_addresses


def _synthesize_nat64_address(
    *, prefix: ipaddress.IPv6Network, ip_address: ipaddress.IPv4Address
) -> ipaddress.IPv6Address:
    octets = prefix.network_address.packed[: prefix.prefixlen // 8] + ip_address.packed
    if prefix.prefixlen < 96:
        octets = octets[:8] + b"\x00" + octets[8:]
    return ipaddress.IPv6Address(address=octets.ljust(16, b"\x00"))

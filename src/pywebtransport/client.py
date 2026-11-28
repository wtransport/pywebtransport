"""WebTransport client."""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import re
import socket
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Final, Self, cast

from pywebtransport._controller.controller import EndpointController
from pywebtransport.config import ClientConfig
from pywebtransport.connection import WebTransportConnection
from pywebtransport.exceptions import ClientError, ConnectionError, TimeoutError
from pywebtransport.session import WebTransportSession
from pywebtransport.types import Address, ConnectionHandle, Headers
from pywebtransport.version import __version__

__all__: list[str] = ["WebTransportClient"]

_HTTPS_DEFAULT_PORT: Final[int] = 443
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

        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._closed = False
        self._controller_lock = asyncio.Lock()

        self._close_task: asyncio.Task[None] | None = None
        self._controller: EndpointController | None = None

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
        if self._controller is not None:
            return self._controller.get_local_addresses()
        return []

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
        if self._closed:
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

                if self._controller is None:
                    async with self._controller_lock:
                        if self._controller is None:
                            controller = EndpointController(
                                connection_factory=self._create_connection, config=self._config, is_client=True
                            )
                            await controller.start()
                            self._controller = controller

                resolved_addresses = await _resolve_host(host=target.host, port=target.port)

                connection = await self._race_addresses(
                    addresses=resolved_addresses, host=target.host, connection_config=self._config
                )

                session = await connection.create_session(
                    authority=target.authority,
                    path=target.path,
                    headers=request_headers,
                    wt_available_protocols=effective_wt_available_protocols,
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
        self._closed = True

        try:
            for task in self._background_tasks:
                if not task.done():
                    task.cancel()

            if self._background_tasks:
                await asyncio.gather(*self._background_tasks, return_exceptions=True)

            if self._controller is not None:
                await self._controller.close()
                self._controller = None
        finally:
            _logger.info("app_client close")

    def _create_connection(self, controller: EndpointController, handle: ConnectionHandle) -> WebTransportConnection:
        return WebTransportConnection(handle=handle, controller=controller, config=self._config, is_client=True)

    async def _race_addresses(
        self, *, addresses: list[Address], host: str, connection_config: ClientConfig
    ) -> WebTransportConnection:
        winner: WebTransportConnection | None = None
        last_error: Exception | None = None
        tasks: set[asyncio.Task[WebTransportConnection]] = set()

        def discard(*, connection: WebTransportConnection) -> None:
            task = asyncio.create_task(coro=connection.close())
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

        async def attempt(*, address: Address) -> WebTransportConnection:
            if self._controller is None:
                raise ClientError(message="app_client validate failed")

            return await self._controller.connect(remote_address=address, server_name=host)

        def collect(*, done: set[asyncio.Task[WebTransportConnection]]) -> None:
            nonlocal winner, last_error

            for finished_task in done:
                try:
                    connection = finished_task.result()
                    if winner is None:
                        winner = connection
                    else:
                        discard(connection=connection)
                except Exception as e:
                    if winner is None:
                        last_error = e

        def on_attempt_done(task: asyncio.Task[WebTransportConnection]) -> None:
            self._background_tasks.discard(task)
            if not task.cancelled() and task.exception() is None:
                discard(connection=task.result())

        try:
            for index, address in enumerate(addresses):
                task = asyncio.create_task(coro=attempt(address=address))
                tasks.add(task)

                timeout = connection_config.connection_attempt_delay if index < len(addresses) - 1 else None

                done, pending = await asyncio.wait(fs=tasks, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                tasks = pending
                collect(done=done)

                if winner is not None:
                    break

            while tasks and winner is None:
                done, pending = await asyncio.wait(fs=tasks, return_when=asyncio.FIRST_COMPLETED)
                tasks = pending
                collect(done=done)

            if winner is None:
                if last_error is not None:
                    raise ConnectionError.from_cause(
                        message=f"wt_connection open failed actual={host}", cause=last_error
                    ) from last_error
                raise ConnectionError(message=f"wt_connection open failed actual={host}")

            return winner
        finally:
            for task in tasks:
                self._background_tasks.add(task)
                task.add_done_callback(on_attempt_done)


@dataclass(frozen=True, kw_only=True, slots=True)
class _ConnectionTarget:
    authority: str
    host: str
    path: str
    port: int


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

    resolved_addresses: list[Address] = []
    for resolution_result in resolution_results:
        address = cast(Address, resolution_result[4])
        if address not in resolved_addresses:
            resolved_addresses.append(address)
    return resolved_addresses

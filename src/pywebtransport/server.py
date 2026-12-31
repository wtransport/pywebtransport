"""WebTransport server."""

from __future__ import annotations

__all__: list[str] = ["WebTransportServer"]

import asyncio
import copy
import dataclasses
from collections import OrderedDict
from collections.abc import AsyncGenerator
from types import TracebackType
from typing import Self

from pywebtransport._controller.controller import EndpointController
from pywebtransport.configuration import ServerConfiguration
from pywebtransport.connection import WebTransportConnection
from pywebtransport.types import Address, ConnectionHandle


class WebTransportServer:
    """Manage WebTransport connections."""

    def __init__(self, *, configuration: ServerConfiguration) -> None:
        """Initialize the instance."""
        if not isinstance(configuration, ServerConfiguration):
            raise TypeError("wt_server validate invalid")

        self._configuration = configuration

        self._closed = False
        self._error: RuntimeError | None = None
        self._incoming_connections: OrderedDict[ConnectionHandle, WebTransportConnection] = OrderedDict()
        self._incoming_connections_updated = asyncio.Event()

        self._close_future: asyncio.Future[None] | None = None
        self._controller: EndpointController | None = None

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        await self.close()

    @property
    def configuration(self) -> ServerConfiguration:
        """Return the server configuration."""
        return self._configuration

    @property
    def is_closed(self) -> bool:
        """Return True if the server is closed."""
        return self._closed

    @property
    def is_serving(self) -> bool:
        """Return True if the server is serving."""
        return self._controller is not None and self._controller.is_running

    @property
    def local_addresses(self) -> list[Address]:
        """Return the local addresses."""
        if self._controller is not None:
            return self._controller.local_addresses
        return []

    async def close(self) -> None:
        """Terminate the server."""
        if self._close_future is not None:
            await asyncio.shield(arg=self._close_future)
            return

        self._close_future = asyncio.get_running_loop().create_future()

        try:
            if self._controller is not None:
                await self._controller.close()
                self._controller = None
        finally:
            self._closed = True
            self._incoming_connections_updated.set()
            self._close_future.set_result(None)

    async def incoming_connections(self) -> AsyncGenerator[WebTransportConnection, None]:
        """Yield incoming connections until the server is closed."""
        while True:
            if self._incoming_connections:
                _, connection = self._incoming_connections.popitem(last=False)
                yield connection
            elif self._error is not None:
                raise copy.copy(self._error)
            elif self._closed:
                return
            else:
                self._incoming_connections_updated.clear()
                await self._incoming_connections_updated.wait()

    async def listen(self, *, host: str | None = None, port: int | None = None) -> None:
        """Start listening for connections."""
        if self._close_future is not None or self._controller is not None:
            raise ValueError("wt_server validate failed")

        if host is not None or port is not None:
            bind_host = host if host is not None else self.configuration.bind_host
            bind_port = port if port is not None else self.configuration.bind_port
            self._configuration = dataclasses.replace(self._configuration, bind_host=bind_host, bind_port=bind_port)

        controller = EndpointController(
            connection_factory=self._create_connection,
            configuration=self.configuration,
            is_client=False,
            abort_handler=self._handle_runtime_aborted,
            connection_close_handler=self._handle_connection_closed,
        )
        self._controller = controller
        success = False

        try:
            await controller.start()

            success = True
        finally:
            if not success:
                self._controller = None
                await controller.close()

    def _create_connection(self, controller: EndpointController, handle: ConnectionHandle) -> WebTransportConnection:
        connection = WebTransportConnection(
            handle=handle, controller=controller, configuration=self.configuration, is_client=False
        )
        self._incoming_connections[handle] = connection
        self._incoming_connections_updated.set()
        return connection

    def _handle_connection_closed(self, handle: ConnectionHandle) -> None:
        self._incoming_connections.pop(key=handle, default=None)

    def _handle_runtime_aborted(self, error: RuntimeError) -> None:
        self._error = error
        self._incoming_connections_updated.set()

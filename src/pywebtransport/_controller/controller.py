"""Endpoint controller."""

from __future__ import annotations

__all__: list[str] = []

import asyncio
import functools
import logging
import socket
from collections.abc import Callable, Coroutine
from typing import TYPE_CHECKING, Any, cast

from pywebtransport._controller import conversion
from pywebtransport._controller.events import (
    CommandFailed,
    CommandId,
    CompleteUserCommand,
    ConnectionEffects,
    ConnectionSpawned,
    EmitConnectionEvent,
    EmitSessionEvent,
    EmitStreamEvent,
    FailUserCommand,
    ProtocolEvent,
    ReactorShutdown,
    ReturnUserCommand,
)
from pywebtransport._controller.pending import PendingCommandManager
from pywebtransport._pywebtransport import Endpoint, Waker
from pywebtransport.configuration import ClientConfiguration, ServerConfiguration
from pywebtransport.events import ConnectionClosed
from pywebtransport.types import Address, ConnectionHandle

if TYPE_CHECKING:
    from pywebtransport.connection import WebTransportConnection

type _ConnectionFactory = Callable[[EndpointController, ConnectionHandle], WebTransportConnection]

_logger = logging.getLogger(name=__name__)


class EndpointController:

    def __init__(
        self,
        *,
        connection_factory: _ConnectionFactory,
        configuration: ClientConfiguration | ServerConfiguration,
        is_client: bool,
        abort_handler: Callable[[RuntimeError], None] | None = None,
        connection_close_handler: Callable[[ConnectionHandle], None] | None = None,
    ) -> None:
        self._connection_factory = connection_factory
        self._configuration = configuration
        self._is_client = is_client
        self._abort_handler = abort_handler
        self._connection_close_handler = connection_close_handler

        self._background_tasks: set[asyncio.Task[None]] = set()
        self._connections: dict[ConnectionHandle, WebTransportConnection] = {}
        self._is_aborted = False
        self._is_closed = False
        self._pending_manager = PendingCommandManager()
        self._runtime_lock = asyncio.Lock()

        self._endpoint: Endpoint | None = None
        self._read_transport: asyncio.Transport | None = None
        self._write_socket: socket.socket | None = None

    @property
    def is_running(self) -> bool:
        return self._endpoint is not None and not self._is_aborted and not self._is_closed

    @property
    def local_addresses(self) -> list[Address]:
        if self._endpoint is not None and not self._is_aborted:
            return self._endpoint.local_addresses
        return []

    async def close(self) -> None:
        self._is_closed = True

        async with self._runtime_lock:
            if self._endpoint is None:
                return

            close_future = asyncio.get_running_loop().run_in_executor(executor=None, func=self._endpoint.close)
            try:
                await _wait_until_done(future=close_future)
            finally:
                close_future.result()
                self._process_runtime_events()
                self._endpoint = None
                cast(asyncio.Transport, self._read_transport).close()
                cast(socket.socket, self._write_socket).close()

    async def create_connection(
        self, *, authority: str, remote_addresses: list[Address], server_name: str
    ) -> WebTransportConnection:
        endpoint = self._endpoint
        if endpoint is None or self._is_closed:
            raise ValueError("runtime_reactor validate failed")
        if self._is_aborted:
            raise RuntimeError("runtime_reactor abort")

        def dispatch(command_id: CommandId) -> None:
            endpoint.create_connection(
                command_id=command_id,
                authority=authority,
                remote_addresses=remote_addresses,
                server_name=server_name,
            )

        def cancel(command_id: CommandId) -> None:
            endpoint.cancel_create_connection_command(command_id=command_id)

        def release(connection: WebTransportConnection) -> None:
            self.create_task(coro=connection.close())

        connection: WebTransportConnection = await self.execute_command(
            dispatcher=dispatch,
            exception_factory=lambda: RuntimeError("runtime_reactor abort"),
            resolver=lambda handle: self._connections[handle],
            canceller=cancel,
            releaser=release,
        )
        return connection

    def create_task(self, *, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(coro=coro)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def execute_command(
        self,
        *,
        dispatcher: Callable[[CommandId], None],
        exception_factory: Callable[[], Exception] | None,
        resolver: Callable[[Any], Any] | None = None,
        canceller: Callable[[CommandId], None] | None = None,
        releaser: Callable[[Any], None] | None = None,
    ) -> Any:
        command_id, future = self._pending_manager.create_command(
            exception_factory=exception_factory, resolver=resolver, releaser=releaser
        )

        try:
            dispatcher(command_id)
        except BaseException:
            self._pending_manager.evict_command(command_id=command_id)
            raise

        try:
            return await future
        except asyncio.CancelledError:
            if canceller is None:
                self._pending_manager.evict_command(command_id=command_id)
            elif future.cancelled():
                canceller(command_id)
            elif releaser is not None and future.exception() is None:
                releaser(future.result())
            raise

    def send_protocol_event(
        self, *, handle: ConnectionHandle, command_id: CommandId | None, event: ProtocolEvent
    ) -> None:
        event_tuple = conversion.convert_protocol_event(event=event)
        cast(Endpoint, self._endpoint).handle_protocol_event(handle=handle, command_id=command_id, event=event_tuple)

    async def start(self) -> None:
        async with self._runtime_lock:
            if self._endpoint is not None:
                return

            read_socket, write_socket = socket.socketpair()
            write_socket.setblocking(False)

            endpoint_future: asyncio.Future[Endpoint] | None = None
            read_transport: asyncio.Transport | None = None

            try:
                waker = Waker(fd=write_socket.fileno())
                read_transport, _ = await asyncio.get_running_loop().create_connection(
                    protocol_factory=lambda: _WakerProtocol(waker=waker, wake_handler=self._process_runtime_events),
                    sock=read_socket,
                )
                endpoint_future = asyncio.get_running_loop().run_in_executor(
                    executor=None,
                    func=functools.partial(
                        Endpoint, configuration=self._configuration, is_client=self._is_client, waker=waker
                    ),
                )
                await _wait_until_done(future=endpoint_future)
                endpoint = endpoint_future.result()
                if self._is_closed:
                    raise ValueError("runtime_reactor validate failed")
            except BaseException:
                if (
                    endpoint_future is not None
                    and not endpoint_future.cancelled()
                    and endpoint_future.exception() is None
                ):
                    endpoint_future.result().close()

                if read_transport is not None:
                    read_transport.close()
                else:
                    read_socket.close()

                write_socket.close()
                raise

            self._read_transport = read_transport
            self._write_socket = write_socket
            self._endpoint = endpoint
            self._process_runtime_events()

    @staticmethod
    def validate_protocol_event(*, event: ProtocolEvent) -> None:
        Endpoint.validate_protocol_event(event=conversion.convert_protocol_event(event=event))

    def _process_effects(self, *, handle: ConnectionHandle, effects: list[tuple[int, Any]]) -> None:
        for effect_tuple in effects:
            try:
                effect = conversion.convert_effect(effect_tuple=effect_tuple)

                match effect:
                    case CompleteUserCommand():
                        self._pending_manager.complete_command(command_id=effect.command_id, result=effect.result)
                    case EmitConnectionEvent():
                        self._connections[handle]._emit_connection_event(event=effect.event)
                        if isinstance(effect.event, ConnectionClosed):
                            del self._connections[handle]
                            if self._connection_close_handler is not None:
                                self._connection_close_handler(handle)
                    case EmitSessionEvent():
                        self._connections[handle]._emit_session_event(event=effect.event)
                    case EmitStreamEvent():
                        self._connections[handle]._emit_stream_event(event=effect.event)
                    case FailUserCommand():
                        self._pending_manager.fail_command(command_id=effect.command_id, exception=effect.exception)
                    case ReturnUserCommand():
                        self._pending_manager.return_command(command_id=effect.command_id)
            except Exception:
                _logger.warning(
                    "runtime_effect receive failed actual=%r connection_handle=%d",
                    effect_tuple[0],
                    handle,
                    exc_info=True,
                )

    def _process_runtime_event(self, *, event_tuple: tuple[int, Any]) -> None:
        try:
            runtime_event = conversion.convert_runtime_event(event_tuple=event_tuple)

            match runtime_event:
                case CommandFailed():
                    self._pending_manager.fail_command(
                        command_id=runtime_event.command_id, exception=runtime_event.exception
                    )
                case ConnectionEffects():
                    self._process_effects(handle=runtime_event.handle, effects=runtime_event.effects)
                case ConnectionSpawned():
                    self._connections[runtime_event.handle] = self._connection_factory(self, runtime_event.handle)
                case ReactorShutdown():
                    for handle, connection in self._connections.items():
                        connection._emit_connection_event(
                            event=ConnectionClosed(
                                connection_handle=handle,
                                h3_error_code=None,
                                quic_error_code=None,
                                reason=None,
                                termination=None,
                            )
                        )
                        if self._connection_close_handler is not None:
                            self._connection_close_handler(handle)
                    self._connections.clear()
                    self._pending_manager.return_all()

                    if runtime_event.is_panicking:
                        self._is_aborted = True
                        _logger.warning("runtime_reactor abort")
                        if self._abort_handler is not None:
                            self._abort_handler(RuntimeError("runtime_reactor abort"))
        except Exception:
            _logger.warning("runtime_event receive failed actual=%r", event_tuple[0], exc_info=True)

    def _process_runtime_events(self) -> None:
        if self._endpoint is None:
            return

        try:
            for event_tuple in self._endpoint.poll_runtime_events():
                self._process_runtime_event(event_tuple=event_tuple)
        except Exception:
            _logger.warning("runtime_event receive failed", exc_info=True)


class _WakerProtocol(asyncio.Protocol):

    def __init__(self, *, waker: Waker, wake_handler: Callable[[], None]) -> None:
        self._waker = waker
        self._wake_handler = wake_handler

    def data_received(self, data: bytes) -> None:
        self._waker.clear()
        self._wake_handler()


async def _wait_until_done(*, future: asyncio.Future[Any]) -> None:
    try:
        await asyncio.wait(fs={future})
    except asyncio.CancelledError:
        await _wait_until_done(future=future)
        raise

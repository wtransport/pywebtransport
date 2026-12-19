"""Endpoint controller."""

from __future__ import annotations

__all__: list[str] = []

import asyncio
import functools
import logging
import socket
from collections.abc import Callable, Coroutine
from typing import TYPE_CHECKING, Any, Final

from pywebtransport._controller import conversion
from pywebtransport._controller.events import (
    CommandFailed,
    CompleteUserCommand,
    ConnectionEffects,
    ConnectionSpawned,
    EmitConnectionEvent,
    EmitSessionEvent,
    EmitStreamEvent,
    FailUserCommand,
    ProtocolEvent,
    ReactorShutdown,
)
from pywebtransport._controller.pending import PendingCommandManager
from pywebtransport._pywebtransport import Endpoint, Waker
from pywebtransport.config import ClientConfig, ServerConfig
from pywebtransport.events import ConnectionClosed
from pywebtransport.exceptions import ConnectionError
from pywebtransport.types import Address, CommandId, ConnectionHandle

if TYPE_CHECKING:
    from pywebtransport.connection import WebTransportConnection

type _ConnectionFactory = Callable[[EndpointController, ConnectionHandle], WebTransportConnection]

_RUNTIME_SHUTDOWN_TIMEOUT: Final[float] = 5.0
_WAKER_DRAIN_BUFFER_SIZE: Final[int] = 8192

_logger = logging.getLogger(name=__name__)


class EndpointController:

    def __init__(
        self, *, connection_factory: _ConnectionFactory, config: ClientConfig | ServerConfig, is_client: bool
    ) -> None:
        self._connection_factory = connection_factory
        self._config = config
        self._is_client = is_client

        self._background_tasks: set[asyncio.Task[None]] = set()
        self._connections: dict[ConnectionHandle, WebTransportConnection] = {}
        self._endpoint: Endpoint | None = None
        self._is_closed = False
        self._pending_manager = PendingCommandManager()
        self._remote_addresses: dict[ConnectionHandle, Address] = {}
        self._runtime_lock = asyncio.Lock()
        self._runtime_shutdown_event = asyncio.Event()
        self._read_socket: socket.socket | None = None
        self._waker_task: asyncio.Task[None] | None = None
        self._write_socket: socket.socket | None = None

    @property
    def is_running(self) -> bool:
        return self._endpoint is not None and not self._is_closed

    async def close(self) -> None:
        if self._is_closed:
            return

        self._is_closed = True

        task = asyncio.create_task(coro=self._release_runtime())
        try:
            await asyncio.shield(arg=task)
        except asyncio.CancelledError:
            await asyncio.shield(arg=task)
            raise

    async def create_connection(
        self, *, authority: str, remote_addresses: list[Address], server_name: str
    ) -> WebTransportConnection:

        def dispatch(command_id: CommandId) -> None:
            try:
                if self._endpoint is None:
                    raise RuntimeError("rt validate failed")
                self._endpoint.create_connection(
                    command_id=command_id,
                    authority=authority,
                    remote_addresses=remote_addresses,
                    server_name=server_name,
                )
            except ConnectionError:
                raise
            except Exception as e:
                raise ConnectionError.from_cause(message="wt_connection open failed", cause=e) from e

        def cancel(command_id: CommandId) -> None:
            try:
                if self._endpoint is None:
                    raise RuntimeError("rt validate failed")
                self._endpoint.cancel_create_connection_command(command_id=command_id)
            except Exception as e:
                raise ConnectionError.from_cause(message="rt_event send failed", cause=e) from e

        def release(connection: WebTransportConnection) -> None:
            self.create_task(coro=connection.close())

        connection: WebTransportConnection = await self.execute_command(
            dispatcher=dispatch, resolver=lambda handle: self._connections[handle], canceller=cancel, releaser=release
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
        resolver: Callable[[Any], Any] | None = None,
        canceller: Callable[[CommandId], None] | None = None,
        releaser: Callable[[Any], None] | None = None,
    ) -> Any:
        command_id, future = self._pending_manager.create_command(resolver=resolver, releaser=releaser)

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
                try:
                    canceller(command_id)
                except ConnectionError as e:
                    self._pending_manager.evict_command(command_id=command_id)
                    _logger.warning("rt_event send failed command_id=%d err=%s", command_id, e, exc_info=True)
            elif releaser is not None and future.exception() is None:
                releaser(future.result())
            raise

    def get_local_addresses(self) -> list[Address]:
        if self._endpoint is not None:
            return self._endpoint.get_local_addresses()
        return []

    def get_remote_address(self, *, handle: ConnectionHandle) -> Address | None:
        return self._remote_addresses.get(handle)

    def send_protocol_event(self, *, handle: ConnectionHandle, command_id: CommandId, event: ProtocolEvent) -> None:
        try:
            event_tuple = conversion.convert_protocol_event(event=event)
            if self._endpoint is None:
                raise RuntimeError("rt validate failed")
            self._endpoint.handle_protocol_event(handle=handle, command_id=command_id, event=event_tuple)
        except Exception as e:
            raise ConnectionError.from_cause(
                message=f"rt_event send failed actual={type(event).__name__} connection_handle={handle}",
                cause=e,
                connection_handle=handle,
            ) from e

    async def start(self) -> None:
        task = asyncio.create_task(coro=self._acquire_runtime())
        try:
            await asyncio.shield(arg=task)
        except asyncio.CancelledError:
            await asyncio.shield(arg=task)
            raise

    async def _acquire_runtime(self) -> None:
        async with self._runtime_lock:
            if self._endpoint is not None:
                return

            read_socket, write_socket = socket.socketpair()
            read_socket.setblocking(False)
            write_socket.setblocking(False)

            endpoint: Endpoint | None = None

            try:
                waker = Waker(fd=write_socket.fileno())
                endpoint = await asyncio.get_running_loop().run_in_executor(
                    executor=None,
                    func=functools.partial(Endpoint, config=self._config, is_client=self._is_client, waker=waker),
                )
                if self._is_closed:
                    raise RuntimeError("rt validate failed")

                waker_task = asyncio.get_running_loop().create_task(
                    coro=self._run_waker_loop(endpoint=endpoint, waker=waker, read_socket=read_socket)
                )
            except BaseException:
                if endpoint is not None:
                    endpoint.close()

                read_socket.close()
                write_socket.close()
                raise

            self._read_socket = read_socket
            self._write_socket = write_socket
            self._endpoint = endpoint
            self._waker_task = waker_task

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
                            del self._remote_addresses[handle]
                    case EmitSessionEvent():
                        self._connections[handle]._emit_session_event(event=effect.event)
                    case EmitStreamEvent():
                        self._connections[handle]._emit_stream_event(event=effect.event)
                    case FailUserCommand():
                        self._pending_manager.fail_command(command_id=effect.command_id, exception=effect.exception)
            except Exception as e:
                _logger.warning(
                    "rt_event receive failed actual=%s connection_handle=%s err=%s",
                    effect_tuple[0],
                    handle,
                    e,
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
                    self._remote_addresses[runtime_event.handle] = runtime_event.remote_address
                    self._connections[runtime_event.handle] = self._connection_factory(self, runtime_event.handle)
                    self._process_effects(handle=runtime_event.handle, effects=runtime_event.effects)
                case ReactorShutdown():
                    _logger.debug("rt close")
                    self._runtime_shutdown_event.set()
        except Exception as e:
            _logger.warning("rt_event receive failed err=%s", e, exc_info=True)

    async def _release_runtime(self) -> None:
        async with self._runtime_lock:
            if self._endpoint is not None:
                await asyncio.get_running_loop().run_in_executor(executor=None, func=self._endpoint.close)

                try:
                    async with asyncio.timeout(delay=_RUNTIME_SHUTDOWN_TIMEOUT):
                        await self._runtime_shutdown_event.wait()
                except asyncio.TimeoutError:
                    _logger.warning("rt close failed")

                self._endpoint = None

            for connection in self._connections.values():
                connection._handle_closed()
            self._connections.clear()
            self._remote_addresses.clear()
            self._pending_manager.fail_all(exception=ConnectionError(message="rt close"))

            if self._waker_task is not None and not self._waker_task.done():
                self._waker_task.cancel()

                try:
                    await self._waker_task
                except asyncio.CancelledError:
                    pass

            for pipe_socket in (self._read_socket, self._write_socket):
                if pipe_socket is not None:
                    try:
                        pipe_socket.close()
                    except OSError as e:
                        _logger.debug("sys_socket destroy failed err=%s", e, exc_info=True)

    async def _run_waker_loop(self, *, endpoint: Endpoint, waker: Waker, read_socket: socket.socket) -> None:
        try:
            while True:
                data = await asyncio.get_running_loop().sock_recv(read_socket, _WAKER_DRAIN_BUFFER_SIZE)
                if not data:
                    break

                try:
                    while True:
                        if not read_socket.recv(_WAKER_DRAIN_BUFFER_SIZE):
                            break
                except BlockingIOError:
                    pass

                waker.clear()

                try:
                    runtime_events = endpoint.poll_runtime_events()
                    for event_tuple in runtime_events:
                        self._process_runtime_event(event_tuple=event_tuple)
                except Exception as e:
                    _logger.warning("rt_event receive failed err=%s", e, exc_info=True)
        except OSError as e:
            if not self._is_closed:
                _logger.debug("sys_socket drain failed err=%s", e, exc_info=True)

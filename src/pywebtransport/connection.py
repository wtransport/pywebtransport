"""WebTransport connection."""

from __future__ import annotations

__all__: list[str] = ["ConnectionDiagnostics", "WebTransportConnection"]

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Final, Self, cast

from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    ConnectionEvent,
    ProtocolEvent,
    SessionEvent,
    StreamEvent,
    UserCancelCreateSessionCommand,
    UserCloseConnection,
    UserCreateSession,
    UserDrainConnection,
    UserGetConnectionDiagnostics,
    UserGetPeerCertificates,
)
from pywebtransport.config import ClientConfig, ServerConfig
from pywebtransport.constants import ErrorCodes
from pywebtransport.events import (
    ConnectionClosed,
    EventEmitter,
    SessionClosed,
    SessionPending,
    SessionReady,
    SessionRequestReceived,
    StreamClosed,
    StreamOpened,
)
from pywebtransport.exceptions import ConnectionError, SessionError, StreamError, TimeoutError
from pywebtransport.session import WebTransportSession
from pywebtransport.stream import (
    WebTransportBidirectionalStream,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportStream,
)
from pywebtransport.types import (
    Address,
    CommandId,
    ConnectionHandle,
    ConnectionState,
    ErrorCode,
    Headers,
    SessionId,
    StreamDirection,
    StreamId,
)

_STREAM_HANDLE_CLASSES: Final[Mapping[StreamDirection, type[WebTransportStream]]] = {
    StreamDirection.BIDIRECTIONAL: WebTransportBidirectionalStream,
    StreamDirection.RECEIVE_ONLY: WebTransportReceiveStream,
    StreamDirection.SEND_ONLY: WebTransportSendStream,
}

_logger = logging.getLogger(name=__name__)


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionDiagnostics:
    """Encapsulate connection diagnostic data."""

    close_code: ErrorCode | None
    close_reason: str | None
    closed_at: float | None
    connected_at: float | None
    connection_handle: ConnectionHandle
    is_client: bool
    local_goaway_sent: bool
    peer_enable_connect_protocol: int
    peer_goaway_received: bool
    peer_h3_datagram: int
    peer_initial_max_data: int
    peer_initial_max_streams_bidi: int
    peer_initial_max_streams_uni: int
    peer_max_datagram_frame_size_received: bool
    peer_max_field_section_size: int | None
    peer_settings_received: bool
    peer_wt_enabled: int
    state: ConnectionState


class WebTransportConnection:
    """Manage the high-level WebTransport connection."""

    __slots__ = (
        "__weakref__",
        "_handle",
        "_controller",
        "_config",
        "_is_client",
        "_incoming_sessions",
        "_is_closed",
        "_session_handles",
        "_stream_handles",
        "events",
    )

    def __init__(
        self,
        *,
        handle: ConnectionHandle,
        controller: EndpointController,
        config: ClientConfig | ServerConfig,
        is_client: bool,
    ) -> None:
        """Initialize the instance."""
        self._handle = handle
        self._controller = controller
        self._config = config
        self._is_client = is_client

        self._incoming_sessions: asyncio.Queue[WebTransportSession | None] = asyncio.Queue()
        self._is_closed = False
        self._session_handles: dict[SessionId, WebTransportSession] = {}
        self._stream_handles: dict[StreamId, WebTransportStream] = {}
        self.events = EventEmitter()

        _logger.debug("wt_connection create connection_handle=%d", self._handle)

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        error_code: ErrorCode = ErrorCodes.H3_NO_ERROR

        if isinstance(exc_value, BaseException) and not isinstance(exc_value, asyncio.CancelledError):
            error_code = getattr(exc_value, "error_code", ErrorCodes.H3_INTERNAL_ERROR)

        await self.close(error_code=error_code)

    @property
    def config(self) -> ClientConfig | ServerConfig:
        """Return the configuration."""
        return self._config

    @property
    def handle(self) -> ConnectionHandle:
        """Return the connection handle."""
        return self._handle

    @property
    def is_client(self) -> bool:
        """Return True if the connection is client-side."""
        return self._is_client

    @property
    def is_closed(self) -> bool:
        """Return True if the connection is closed."""
        return self._is_closed

    @property
    def remote_address(self) -> Address | None:
        """Return the remote address."""
        return self._controller.get_remote_address(handle=self.handle)

    @property
    def sessions(self) -> list[WebTransportSession]:
        """Return the sessions."""
        return list(self._session_handles.values())

    async def close(self, *, error_code: ErrorCode = ErrorCodes.H3_NO_ERROR, reason: str | None = None) -> None:
        """Terminate the connection."""
        if self._is_closed:
            return

        _logger.debug("wt_connection close connection_handle=%d", self.handle)

        try:
            await self._execute_command(
                event_factory=lambda command_id: UserCloseConnection(
                    command_id=command_id, error_code=error_code, reason=reason
                )
            )
        except ConnectionError as e:
            if "channel closed" not in str(e):
                _logger.warning("wt_connection close failed connection_handle=%d err=%s", self.handle, e, exc_info=True)
        except Exception as e:
            _logger.warning("wt_connection close failed connection_handle=%d err=%s", self.handle, e, exc_info=True)

    async def create_session(
        self, *, path: str, headers: Headers | None = None, wt_available_protocols: list[str] | None = None
    ) -> WebTransportSession:
        """Instantiate a session."""
        if self._is_closed:
            raise ConnectionError(
                message=f"wt_connection resolve failed connection_handle={self.handle}", connection_handle=self.handle
            )

        try:
            return cast(
                WebTransportSession,
                await self._execute_command(
                    event_factory=lambda command_id: UserCreateSession(
                        command_id=command_id,
                        headers=headers if headers is not None else {},
                        path=path,
                        wt_available_protocols=wt_available_protocols,
                    ),
                    resolver=lambda session_id: self._session_handles[session_id],
                    cancel_event_factory=lambda command_id: UserCancelCreateSessionCommand(command_id=command_id),
                ),
            )
        except (ConnectionError, asyncio.CancelledError):
            raise
        except asyncio.TimeoutError:
            raise TimeoutError(message=f"wt_session create failed connection_handle={self.handle}") from None
        except Exception as e:
            raise SessionError.from_cause(
                message=f"wt_session create failed connection_handle={self.handle}", cause=e
            ) from e

    async def diagnose(self) -> ConnectionDiagnostics:
        """Diagnose the connection."""
        if self._is_closed:
            raise ConnectionError(
                message=f"wt_connection resolve failed connection_handle={self.handle}", connection_handle=self.handle
            )

        try:
            diagnostic_data: dict[str, Any] = await self._execute_command(
                event_factory=lambda command_id: UserGetConnectionDiagnostics(command_id=command_id)
            )
        except (ConnectionError, asyncio.CancelledError):
            raise
        except Exception as e:
            raise ConnectionError.from_cause(
                message=f"wt_connection resolve failed connection_handle={self.handle}",
                cause=e,
                connection_handle=self.handle,
            ) from e

        return ConnectionDiagnostics(**diagnostic_data)

    async def drain(self) -> None:
        """Drain the connection."""
        if self._is_closed:
            raise ConnectionError(
                message=f"wt_connection resolve failed connection_handle={self.handle}", connection_handle=self.handle
            )

        await self._execute_command(event_factory=lambda command_id: UserDrainConnection(command_id=command_id))

    async def get_peer_certificates(self) -> list[bytes]:
        """Return the peer certificates."""
        if self._is_closed:
            raise ConnectionError(
                message=f"wt_connection resolve failed connection_handle={self.handle}", connection_handle=self.handle
            )

        return cast(
            list[bytes],
            await self._execute_command(
                event_factory=lambda command_id: UserGetPeerCertificates(command_id=command_id)
            ),
        )

    async def incoming_sessions(self) -> AsyncGenerator[WebTransportSession, None]:
        """Yield incoming sessions until the connection is closed."""
        while True:
            session = await self._incoming_sessions.get()
            if session is None:
                self._incoming_sessions.put_nowait(item=None)
                return
            yield session

    def _emit_connection_event(self, *, event: ConnectionEvent) -> None:
        if isinstance(event, ConnectionClosed):
            self._handle_closed()

        self.events._emit(event=event)

    def _emit_session_event(self, *, event: SessionEvent) -> None:
        if isinstance(event, (SessionPending, SessionRequestReceived)):
            session = WebTransportSession(
                session_id=event.session_id,
                connection=self,
                path=event.path,
                headers=event.headers,
                wt_available_protocols=event.wt_available_protocols,
            )
            self._session_handles[event.session_id] = session

            if isinstance(event, SessionRequestReceived):
                self._incoming_sessions.put_nowait(item=session)
        else:
            session = self._session_handles[event.session_id]

            if isinstance(event, SessionClosed):
                del self._session_handles[event.session_id]
                session._handle_closed(
                    response_headers=event.response_headers, status_code=event.status_code, error_code=event.error_code
                )
            elif isinstance(event, SessionReady):
                session._handle_ready(
                    response_headers=event.response_headers,
                    wt_protocol=event.wt_protocol,
                    status_code=event.status_code,
                )

            session.events._emit(event=event)

        self.events._emit(event=event)

    def _emit_stream_event(self, *, event: StreamEvent) -> None:
        if isinstance(event, StreamOpened):
            session = self._session_handles[event.session_id]
            handle_class = _STREAM_HANDLE_CLASSES[event.direction]
            stream = handle_class(stream_id=event.stream_id, session=session, is_peer_initiated=event.is_peer_initiated)
            self._stream_handles[event.stream_id] = stream

            session._handle_stream_opened(stream=stream)
            session.events._emit(event=event)
        else:
            stream = self._stream_handles[event.stream_id]

            if isinstance(event, StreamClosed):
                del self._stream_handles[event.stream_id]
                stream._handle_closed()

            stream.events._emit(event=event)

        self.events._emit(event=event)

    async def _execute_command(
        self,
        *,
        event_factory: Callable[[CommandId], ProtocolEvent],
        resolver: Callable[[Any], Any] | None = None,
        cancel_event_factory: Callable[[CommandId], ProtocolEvent] | None = None,
    ) -> Any:
        def dispatch(command_id: CommandId) -> None:
            self._controller.send_protocol_event(
                handle=self.handle, command_id=command_id, event=event_factory(command_id)
            )

        if cancel_event_factory is None:
            return await self._controller.execute_command(dispatcher=dispatch, resolver=resolver)

        def cancel(command_id: CommandId) -> None:
            self._controller.send_protocol_event(
                handle=self.handle, command_id=command_id, event=cancel_event_factory(command_id)
            )

        def release(handle: WebTransportSession | WebTransportSendStream) -> None:
            self._controller.create_task(coro=self._release_handle(handle=handle))

        return await self._controller.execute_command(
            dispatcher=dispatch, resolver=resolver, canceller=cancel, releaser=release
        )

    def _handle_closed(self) -> None:
        self._is_closed = True
        for session in self._session_handles.values():
            session._handle_closed(response_headers=None, status_code=None, error_code=None)
        for stream in self._stream_handles.values():
            stream._handle_closed()
        self._session_handles.clear()
        self._stream_handles.clear()
        self._incoming_sessions.put_nowait(item=None)
        _logger.info("wt_connection close connection_handle=%d", self.handle)

    async def _release_handle(self, *, handle: WebTransportSession | WebTransportSendStream) -> None:
        if isinstance(handle, WebTransportSession):
            await handle.close()
            return

        try:
            await handle.close(error_code=ErrorCodes.APP_NO_ERROR)
        except (ConnectionError, StreamError) as e:
            _logger.warning("wt_stream abort failed stream_id=%d err=%s", handle.stream_id, e, exc_info=True)

    def _resolve_stream_handle(self, stream_id: StreamId) -> WebTransportStream:
        return self._stream_handles[stream_id]

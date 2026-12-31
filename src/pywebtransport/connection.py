"""WebTransport connection."""

from __future__ import annotations

__all__: list[str] = ["ConnectionDiagnostics", "WebTransportConnection"]

import asyncio
import copy
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Final, Self, cast

from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    CommandId,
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
    UserGetRemoteAddress,
)
from pywebtransport.configuration import ClientConfiguration, ServerConfiguration
from pywebtransport.constants import H3ErrorCode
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
from pywebtransport.exceptions import WebTransportConnectionError, WebTransportSessionError
from pywebtransport.session import WebTransportSession
from pywebtransport.stream import (
    WebTransportBidirectionalStream,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportStream,
)
from pywebtransport.types import (
    Address,
    ConnectionHandle,
    ConnectionState,
    Headers,
    SessionId,
    StreamDirection,
    StreamId,
)
from pywebtransport.version import __version__

_STREAM_HANDLE_CLASSES: Final[Mapping[StreamDirection, type[WebTransportStream]]] = {
    StreamDirection.BIDIRECTIONAL: WebTransportBidirectionalStream,
    StreamDirection.RECEIVE_ONLY: WebTransportReceiveStream,
    StreamDirection.SEND_ONLY: WebTransportSendStream,
}


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionDiagnostics:
    """Encapsulate connection diagnostic data."""

    connected_at: float | None
    connection_handle: ConnectionHandle
    error: WebTransportConnectionError | None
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
        "_configuration",
        "_is_client",
        "_error",
        "_incoming_sessions",
        "_incoming_sessions_updated",
        "_session_handles",
        "_stream_handles",
        "events",
    )

    def __init__(
        self,
        *,
        handle: ConnectionHandle,
        controller: EndpointController,
        configuration: ClientConfiguration | ServerConfiguration,
        is_client: bool,
    ) -> None:
        """Initialize the instance."""
        self._handle = handle
        self._controller = controller
        self._configuration = configuration
        self._is_client = is_client

        self._error: RuntimeError | WebTransportConnectionError | None = None
        self._incoming_sessions: OrderedDict[SessionId, WebTransportSession] = OrderedDict()
        self._incoming_sessions_updated = asyncio.Event()
        self._session_handles: dict[SessionId, WebTransportSession] = {}
        self._stream_handles: dict[StreamId, WebTransportStream] = {}
        self.events = EventEmitter()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        await self.close()

    @property
    def configuration(self) -> ClientConfiguration | ServerConfiguration:
        """Return the configuration."""
        return self._configuration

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
        return self._error is not None

    @property
    def sessions(self) -> list[WebTransportSession]:
        """Return the sessions."""
        return list(self._session_handles.values())

    async def close(self, *, error_code: int = H3ErrorCode.H3_NO_ERROR, reason: str | None = None) -> None:
        """Terminate the connection."""
        await self._execute_command(
            event_factory=lambda command_id: UserCloseConnection(
                command_id=command_id, error_code=error_code, reason=reason
            ),
            exception_factory=None,
        )

    async def create_session(
        self, *, path: str, headers: Headers | None = None, wt_available_protocols: list[str] | None = None
    ) -> WebTransportSession:
        """Instantiate a session."""
        session_request = self._build_session_request(
            configuration=self.configuration, path=path, headers=headers, wt_available_protocols=wt_available_protocols
        )

        async with asyncio.timeout(delay=self.configuration.stream_create_timeout):
            return await self._execute_create_session_command(session_request=session_request)

    async def diagnose(self) -> ConnectionDiagnostics:
        """Diagnose the connection."""
        diagnostic_data: dict[str, Any] = await self._execute_command(
            event_factory=lambda command_id: UserGetConnectionDiagnostics(command_id=command_id),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

        return ConnectionDiagnostics(**diagnostic_data)

    async def drain(self) -> None:
        """Drain the connection."""
        await self._execute_command(
            event_factory=lambda command_id: UserDrainConnection(command_id=command_id),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

    async def get_peer_certificates(self) -> list[bytes]:
        """Return the peer certificates."""
        return cast(
            list[bytes],
            await self._execute_command(
                event_factory=lambda command_id: UserGetPeerCertificates(command_id=command_id),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
            ),
        )

    async def get_remote_address(self) -> Address:
        """Return the remote address."""
        return cast(
            Address,
            await self._execute_command(
                event_factory=lambda command_id: UserGetRemoteAddress(command_id=command_id),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
            ),
        )

    async def incoming_sessions(self) -> AsyncGenerator[WebTransportSession, None]:
        """Yield incoming sessions until the connection is closed."""
        while True:
            if self._incoming_sessions:
                _, session = self._incoming_sessions.popitem(last=False)
                yield session
            elif self._error is not None:
                return
            else:
                self._incoming_sessions_updated.clear()
                await self._incoming_sessions_updated.wait()

    @staticmethod
    def _build_session_request(
        *,
        configuration: ClientConfiguration | ServerConfiguration,
        path: str,
        headers: Headers | None,
        wt_available_protocols: list[str] | None,
    ) -> _SessionRequest:
        headers = headers if headers is not None else {}
        EndpointController.validate_protocol_event(
            event=UserCreateSession(
                command_id=0, headers=headers, path=path, wt_available_protocols=wt_available_protocols
            )
        )

        if isinstance(configuration, ServerConfiguration):
            return _SessionRequest(headers=headers, path=path, wt_available_protocols=wt_available_protocols)

        default_headers = _merge_headers(
            base=[(b"user-agent", f"PyWebTransport/{__version__}")], update=configuration.headers
        )
        effective_wt_available_protocols = (
            wt_available_protocols if wt_available_protocols is not None else configuration.wt_available_protocols
        )

        return _SessionRequest(
            headers=_merge_headers(base=default_headers, update=headers),
            path=path,
            wt_available_protocols=(
                list(effective_wt_available_protocols) if effective_wt_available_protocols is not None else None
            ),
        )

    def _emit_connection_event(self, *, event: ConnectionEvent) -> None:
        if isinstance(event, ConnectionClosed):
            self._handle_closed(
                error=(
                    WebTransportConnectionError(
                        message="wt_connection validate failed",
                        termination=event.termination,
                        h3_error_code=event.h3_error_code,
                        quic_error_code=event.quic_error_code,
                        reason=event.reason,
                    )
                    if event.termination is not None
                    else RuntimeError("runtime_reactor abort")
                )
            )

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
                self._incoming_sessions[event.session_id] = session
                self._incoming_sessions_updated.set()
        else:
            session = self._session_handles[event.session_id]

            if isinstance(event, SessionClosed):
                del self._session_handles[event.session_id]
                self._incoming_sessions.pop(key=event.session_id, default=None)
                session._handle_closed(
                    error=(
                        event.connection_error
                        if event.connection_error is not None
                        else WebTransportSessionError(
                            message="wt_session validate failed",
                            response_headers=event.response_headers,
                            status_code=event.status_code,
                            error_code=event.error_code,
                            reason=event.reason,
                        )
                    )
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
                stream._handle_closed(receive_error=event.receive_error, send_error=event.send_error)

            stream.events._emit(event=event)

        self.events._emit(event=event)

    async def _execute_command(
        self,
        *,
        event_factory: Callable[[CommandId], ProtocolEvent],
        exception_factory: Callable[[], Exception] | None,
        resolver: Callable[[Any], Any] | None = None,
        cancel_event_factory: Callable[[CommandId], ProtocolEvent] | None = None,
    ) -> Any:
        if self._error is not None:
            EndpointController.validate_protocol_event(event=event_factory(0))
            if exception_factory is not None:
                raise exception_factory()
            return None

        def dispatch(command_id: CommandId) -> None:
            self._controller.send_protocol_event(
                handle=self.handle, command_id=command_id, event=event_factory(command_id)
            )

        if cancel_event_factory is None:
            return await self._controller.execute_command(
                dispatcher=dispatch, exception_factory=exception_factory, resolver=resolver
            )

        def cancel(command_id: CommandId) -> None:
            if self._error is None:
                self._controller.send_protocol_event(
                    handle=self.handle, command_id=None, event=cancel_event_factory(command_id)
                )

        def release(handle: WebTransportSession | WebTransportSendStream) -> None:
            self._controller.create_task(coro=handle.close(error_code=0))

        return await self._controller.execute_command(
            dispatcher=dispatch,
            exception_factory=exception_factory,
            resolver=resolver,
            canceller=cancel,
            releaser=release,
        )

    async def _execute_create_session_command(self, *, session_request: _SessionRequest) -> WebTransportSession:
        return cast(
            WebTransportSession,
            await self._execute_command(
                event_factory=lambda command_id: UserCreateSession(
                    command_id=command_id,
                    headers=session_request.headers,
                    path=session_request.path,
                    wt_available_protocols=session_request.wt_available_protocols,
                ),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
                resolver=lambda session_id: self._session_handles[session_id],
                cancel_event_factory=lambda command_id: UserCancelCreateSessionCommand(command_id=command_id),
            ),
        )

    def _handle_closed(self, *, error: RuntimeError | WebTransportConnectionError) -> None:
        self._error = error
        for stream_id, stream in list(self._stream_handles.items()):
            self._emit_stream_event(
                event=StreamClosed(
                    receive_error=error if isinstance(stream, WebTransportReceiveStream) else None,
                    send_error=error if isinstance(stream, WebTransportSendStream) else None,
                    stream_id=stream_id,
                )
            )
        for session_id in list(self._session_handles):
            self._emit_session_event(
                event=SessionClosed(
                    connection_error=error,
                    error_code=None,
                    reason=None,
                    response_headers=None,
                    session_id=session_id,
                    status_code=None,
                )
            )
        self._incoming_sessions_updated.set()

    def _resolve_stream_handle(self, stream_id: StreamId) -> WebTransportStream:
        return self._stream_handles[stream_id]


@dataclass(frozen=True, kw_only=True, slots=True)
class _SessionRequest:

    headers: Headers
    path: str
    wt_available_protocols: list[str] | None


def _merge_headers(
    *, base: list[tuple[str | bytes, str | bytes]], update: Headers | tuple[tuple[str | bytes, str | bytes], ...]
) -> list[tuple[str | bytes, str | bytes]]:
    items = update.items() if isinstance(update, Mapping) else update
    update_headers: list[tuple[str | bytes, str | bytes]] = [
        ((key.encode() if isinstance(key, str) else bytes(key)).lower(), value) for key, value in items
    ]
    update_keys = {key for key, _ in update_headers}
    return [(key, value) for key, value in base if key not in update_keys] + update_headers

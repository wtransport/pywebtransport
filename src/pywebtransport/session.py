"""WebTransport session."""

from __future__ import annotations

__all__: list[str] = ["SessionDiagnostics", "WebTransportSession"]

import asyncio
import copy
import http
import weakref
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    CommandId,
    ProtocolEvent,
    UserAcceptSession,
    UserCancelCreateStreamCommand,
    UserCloseSession,
    UserCreateStream,
    UserDrainSession,
    UserGetKeyingMaterial,
    UserGetMaxDatagramSize,
    UserGetSessionDiagnostics,
    UserReadDatagram,
    UserRejectSession,
    UserSendDatagram,
)
from pywebtransport.events import EventEmitter
from pywebtransport.exceptions import WebTransportConnectionError, WebTransportSessionError
from pywebtransport.stream import (
    WebTransportBidirectionalStream,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportStream,
)
from pywebtransport.types import ApplicationErrorCode, Buffer, Headers, SessionId, SessionState

if TYPE_CHECKING:
    from pywebtransport.connection import WebTransportConnection


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionDiagnostics:
    """Encapsulate session diagnostic data."""

    created_at: float
    data_consumed: int
    data_received: int
    data_sent: int
    flow_control_negotiated: bool
    headers: tuple[tuple[bytes, bytes], ...]
    is_client: bool
    local_max_data: int
    local_max_streams_bidi: int
    local_max_streams_uni: int
    local_streams_bidi_opened: int
    local_streams_uni_opened: int
    path: str
    peer_max_data: int
    peer_max_streams_bidi: int
    peer_max_streams_uni: int
    peer_streams_bidi_closed: int
    peer_streams_bidi_opened: int
    peer_streams_uni_closed: int
    peer_streams_uni_opened: int
    ready_at: float | None
    response_headers: tuple[tuple[bytes, bytes], ...] | None
    session_id: SessionId
    state: SessionState
    status_code: int | None
    wt_available_protocols: tuple[str, ...] | None
    wt_protocol: str | None


class WebTransportSession:
    """Manage the high-level WebTransport session."""

    __slots__ = (
        "__weakref__",
        "_session_id",
        "_connection",
        "_path",
        "_headers",
        "_wt_available_protocols",
        "_datagram_read_lock",
        "_datagram_read_task",
        "_error",
        "_incoming_bidirectional_streams",
        "_incoming_unidirectional_streams",
        "_ready",
        "_response_headers",
        "_status_code",
        "_wt_protocol",
        "events",
    )

    def __init__(
        self,
        *,
        session_id: SessionId,
        connection: WebTransportConnection,
        path: str,
        headers: tuple[tuple[bytes, bytes], ...],
        wt_available_protocols: tuple[str, ...] | None,
    ) -> None:
        """Initialize the instance."""
        self._session_id = session_id
        self._connection = weakref.ref(connection)
        self._path = path
        self._headers = headers
        self._wt_available_protocols = wt_available_protocols

        self._datagram_read_lock = asyncio.Lock()
        self._datagram_read_task: asyncio.Task[bytes | Exception] | None = None
        self._error: RuntimeError | WebTransportConnectionError | WebTransportSessionError | None = None
        self._incoming_bidirectional_streams: asyncio.Queue[WebTransportBidirectionalStream | None] = asyncio.Queue()
        self._incoming_unidirectional_streams: asyncio.Queue[WebTransportReceiveStream | None] = asyncio.Queue()
        self._ready: asyncio.Future[RuntimeError | WebTransportConnectionError | WebTransportSessionError | None] = (
            asyncio.get_running_loop().create_future()
        )
        self._response_headers: tuple[tuple[bytes, bytes], ...] | None = None
        self._status_code: int | None = None
        self._wt_protocol: str | None = None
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
    def connection(self) -> WebTransportConnection:
        """Return the connection."""
        connection = self._connection()
        if connection is None:
            raise WebTransportConnectionError(message="wt_connection resolve failed")
        return connection

    @property
    def headers(self) -> tuple[tuple[bytes, bytes], ...]:
        """Return the headers."""
        return self._headers

    @property
    def is_closed(self) -> bool:
        """Return True if the session is closed."""
        return self._error is not None

    @property
    def path(self) -> str:
        """Return the path."""
        return self._path

    @property
    def response_headers(self) -> tuple[tuple[bytes, bytes], ...] | None:
        """Return the response headers."""
        return self._response_headers

    @property
    def session_id(self) -> SessionId:
        """Return the session ID."""
        return self._session_id

    @property
    def status_code(self) -> int | None:
        """Return the response status code."""
        return self._status_code

    @property
    def wt_available_protocols(self) -> tuple[str, ...] | None:
        """Return the wt_available_protocols."""
        return self._wt_available_protocols

    @property
    def wt_protocol(self) -> str | None:
        """Return the negotiated wt_protocol."""
        return self._wt_protocol

    async def accept(self, *, headers: Headers | None = None, wt_protocol: str | None = None) -> None:
        """Accept the session request."""
        await self._execute_command(
            event_factory=lambda command_id: UserAcceptSession(
                command_id=command_id,
                headers=headers if headers is not None else {},
                session_id=self.session_id,
                wt_protocol=wt_protocol,
            ),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

    async def close(self, *, error_code: ApplicationErrorCode = 0, reason: str | None = None) -> None:
        """Terminate the session."""
        await self._execute_command(
            event_factory=lambda command_id: UserCloseSession(
                command_id=command_id, error_code=error_code, reason=reason, session_id=self.session_id
            ),
            exception_factory=None,
        )

    async def create_bidirectional_stream(self) -> WebTransportBidirectionalStream:
        """Instantiate a bidirectional stream."""
        return cast(WebTransportBidirectionalStream, await self._create_stream(is_unidirectional=False))

    async def create_unidirectional_stream(self) -> WebTransportSendStream:
        """Instantiate a unidirectional stream."""
        return await self._create_stream(is_unidirectional=True)

    async def diagnose(self) -> SessionDiagnostics:
        """Diagnose the session."""
        diagnostic_data: dict[str, Any] = await self._execute_command(
            event_factory=lambda command_id: UserGetSessionDiagnostics(
                command_id=command_id, session_id=self.session_id
            ),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

        return SessionDiagnostics(**diagnostic_data)

    async def drain(self) -> None:
        """Drain the session."""
        await self._execute_command(
            event_factory=lambda command_id: UserDrainSession(command_id=command_id, session_id=self.session_id),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

    async def export_keying_material(self, *, label: str, context: Buffer, length: int) -> bytes:
        """Export TLS keying material."""
        return cast(
            bytes,
            await self._execute_command(
                event_factory=lambda command_id: UserGetKeyingMaterial(
                    command_id=command_id, context=context, label=label, length=length, session_id=self.session_id
                ),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
            ),
        )

    async def get_max_datagram_size(self) -> int:
        """Return the maximum datagram size."""
        return cast(
            int,
            await self._execute_command(
                event_factory=lambda command_id: UserGetMaxDatagramSize(
                    command_id=command_id, session_id=self.session_id
                ),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
            ),
        )

    async def incoming_bidirectional_streams(self) -> AsyncGenerator[WebTransportBidirectionalStream, None]:
        """Yield incoming bidirectional streams until the session is closed."""
        while True:
            stream = await self._incoming_bidirectional_streams.get()
            if stream is None:
                self._incoming_bidirectional_streams.put_nowait(item=None)
                return
            yield stream

    async def incoming_unidirectional_streams(self) -> AsyncGenerator[WebTransportReceiveStream, None]:
        """Yield incoming unidirectional streams until the session is closed."""
        while True:
            stream = await self._incoming_unidirectional_streams.get()
            if stream is None:
                self._incoming_unidirectional_streams.put_nowait(item=None)
                return
            yield stream

    async def read_datagram(self) -> bytes:
        """Read a datagram."""
        async with self._datagram_read_lock:
            if self._datagram_read_task is None:
                command = self._execute_command(
                    event_factory=lambda command_id: UserReadDatagram(
                        command_id=command_id, session_id=self.session_id
                    ),
                    exception_factory=lambda: copy.copy(cast(Exception, self._error)),
                )

                async def receive(*, command: Awaitable[bytes]) -> bytes | Exception:
                    try:
                        return await command
                    except Exception as e:
                        return e

                self._datagram_read_task = asyncio.create_task(coro=receive(command=command))

            outcome = await asyncio.shield(arg=self._datagram_read_task)
            self._datagram_read_task = None

        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def reject(self, *, headers: Headers | None = None, status_code: int = http.HTTPStatus.FORBIDDEN) -> None:
        """Reject the session request."""
        await self._execute_command(
            event_factory=lambda command_id: UserRejectSession(
                command_id=command_id,
                headers=headers if headers is not None else {},
                session_id=self.session_id,
                status_code=status_code,
            ),
            exception_factory=lambda: copy.copy(cast(Exception, self._error)),
        )

    async def send_datagram(self, *, data: Buffer) -> bool:
        """Transmit a datagram and return True if it was sent."""
        return cast(
            bool,
            await self._execute_command(
                event_factory=lambda command_id: UserSendDatagram(
                    command_id=command_id, data=data, session_id=self.session_id
                ),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
            ),
        )

    async def wait_ready(self) -> None:
        """Wait until the session is ready."""
        error = await asyncio.shield(arg=self._ready)
        if error is not None:
            raise copy.copy(error)

    async def _create_stream(self, *, is_unidirectional: bool) -> WebTransportSendStream:
        if self._error is not None:
            raise copy.copy(self._error)

        connection = self.connection
        timeout = connection.configuration.stream_create_timeout

        async with asyncio.timeout(delay=timeout):
            stream_handle: WebTransportSendStream = await self._execute_command(
                event_factory=lambda command_id: UserCreateStream(
                    command_id=command_id, is_unidirectional=is_unidirectional, session_id=self.session_id
                ),
                exception_factory=lambda: copy.copy(cast(Exception, self._error)),
                resolver=connection._resolve_stream_handle,
                cancel_event_factory=lambda command_id: UserCancelCreateStreamCommand(
                    command_id=command_id, session_id=self.session_id
                ),
            )

        return stream_handle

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

        return await self.connection._execute_command(
            event_factory=event_factory,
            exception_factory=exception_factory,
            resolver=resolver,
            cancel_event_factory=cancel_event_factory,
        )

    def _handle_closed(self, *, error: RuntimeError | WebTransportConnectionError | WebTransportSessionError) -> None:
        self._error = error
        self._incoming_bidirectional_streams.put_nowait(item=None)
        self._incoming_unidirectional_streams.put_nowait(item=None)
        if isinstance(error, WebTransportSessionError) and error.response_headers is not None:
            self._response_headers = error.response_headers
            self._status_code = error.status_code
        if not self._ready.done():
            ready_error = copy.copy(error)
            ready_error.args = ("wt_session establish failed",)
            self._ready.set_result(ready_error)

    def _handle_ready(
        self, *, response_headers: tuple[tuple[bytes, bytes], ...], wt_protocol: str | None, status_code: int
    ) -> None:
        self._response_headers = response_headers
        self._status_code = status_code
        self._wt_protocol = wt_protocol
        self._ready.set_result(None)

    def _handle_stream_opened(self, *, stream: WebTransportStream) -> None:
        if isinstance(stream, WebTransportBidirectionalStream):
            if stream.is_peer_initiated:
                self._incoming_bidirectional_streams.put_nowait(item=stream)
        elif isinstance(stream, WebTransportReceiveStream):
            self._incoming_unidirectional_streams.put_nowait(item=stream)

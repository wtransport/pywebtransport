"""WebTransport stream."""

from __future__ import annotations

__all__: list[str] = [
    "StreamDiagnostics",
    "WebTransportBidirectionalStream",
    "WebTransportReceiveStream",
    "WebTransportSendStream",
    "WebTransportStream",
]

import asyncio
import copy
import operator
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    CommandId,
    ProtocolEvent,
    UserGetStreamDiagnostics,
    UserReadStream,
    UserResetStream,
    UserStopStream,
    UserWriteStream,
)
from pywebtransport.events import EventEmitter
from pywebtransport.exceptions import (
    WebTransportConnectionError,
    WebTransportError,
    WebTransportSessionError,
    WebTransportStreamError,
)
from pywebtransport.types import (
    ApplicationErrorCode,
    Buffer,
    SessionId,
    StreamDirection,
    StreamId,
    StreamReceiveState,
    StreamSendState,
)

if TYPE_CHECKING:
    from pywebtransport.session import WebTransportSession


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamDiagnostics:
    """Encapsulate stream diagnostic data."""

    created_at: float
    direction: StreamDirection
    is_peer_initiated: bool
    receive_error: WebTransportError | None
    receive_state: StreamReceiveState | None
    send_error: WebTransportError | None
    send_state: StreamSendState | None
    session_id: SessionId
    stream_id: StreamId


class WebTransportStream:
    """Manage the high-level WebTransport stream."""

    __slots__ = (
        "_stream_id",
        "_session",
        "_is_peer_initiated",
        "_is_closed",
        "_receive_error",
        "_send_error",
        "events",
    )

    def __init__(self, *, stream_id: StreamId, session: WebTransportSession, is_peer_initiated: bool) -> None:
        """Initialize the instance."""
        self._stream_id = stream_id
        self._session = weakref.ref(session)
        self._is_peer_initiated = is_peer_initiated

        self._is_closed = False
        self._receive_error: RuntimeError | WebTransportError | None = None
        self._send_error: RuntimeError | WebTransportError | None = None
        self.events = EventEmitter()

    @property
    def is_closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._is_closed

    @property
    def is_peer_initiated(self) -> bool:
        """Return True if the stream was initiated by the peer."""
        return self._is_peer_initiated

    @property
    def session(self) -> WebTransportSession:
        """Return the session."""
        session = self._session()
        if session is None:
            raise WebTransportSessionError(message="wt_session resolve failed")
        return session

    @property
    def stream_id(self) -> StreamId:
        """Return the stream ID."""
        return self._stream_id

    async def diagnose(self) -> StreamDiagnostics:
        """Diagnose the stream."""
        diagnostic_data: dict[str, Any] = await self._execute_command(
            event_factory=lambda command_id: UserGetStreamDiagnostics(command_id=command_id, stream_id=self.stream_id),
            exception_factory=lambda: copy.copy(
                next(
                    (
                        error
                        for error in (self._receive_error, self._send_error)
                        if isinstance(error, (RuntimeError, WebTransportConnectionError, WebTransportSessionError))
                    ),
                    WebTransportStreamError(message="wt_stream validate failed"),
                )
            ),
        )

        return StreamDiagnostics(**diagnostic_data)

    async def _execute_command(
        self, *, event_factory: Callable[[CommandId], ProtocolEvent], exception_factory: Callable[[], Exception] | None
    ) -> Any:
        if self._is_closed:
            EndpointController.validate_protocol_event(event=event_factory(0))
            if exception_factory is not None:
                raise exception_factory()
            return None

        return await self.session.connection._execute_command(
            event_factory=event_factory, exception_factory=exception_factory
        )

    def _handle_closed(
        self,
        *,
        receive_error: RuntimeError | WebTransportError | None,
        send_error: RuntimeError | WebTransportError | None,
    ) -> None:
        self._is_closed = True
        self._receive_error = receive_error
        self._send_error = send_error


class WebTransportReceiveStream(WebTransportStream):
    """Manage the receiving part of a WebTransport stream."""

    __slots__ = ("_buffer", "_eof", "_read_lock", "_read_task")

    def __init__(self, *, stream_id: StreamId, session: WebTransportSession, is_peer_initiated: bool) -> None:
        """Initialize the instance."""
        super().__init__(stream_id=stream_id, session=session, is_peer_initiated=is_peer_initiated)

        self._buffer: list[bytes | memoryview] = []
        self._eof = False
        self._read_lock = asyncio.Lock()
        self._read_task: asyncio.Task[bytes | Exception] | None = None

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        await self.close()

    @property
    def direction(self) -> StreamDirection:
        """Return the stream direction."""
        return StreamDirection.RECEIVE_ONLY

    async def close(self, *, error_code: ApplicationErrorCode = 0) -> None:
        """Terminate the receiving part of the stream."""
        await self.stop_receiving(error_code=error_code)

    async def read(self, *, max_size: int = -1) -> bytes:
        """Read data from the stream."""
        max_size = operator.index(max_size)
        if max_size < -1:
            raise ValueError("wt_receive_stream validate invalid")

        size = max_size if max_size >= 0 else None

        async with self._read_lock:
            buffer = self._buffer
            if not buffer and not self._eof:
                buffer.append(await self._execute_read_command(max_size=size))
            return _take_data(buffer=buffer, size=size)

    async def read_all(self) -> bytes:
        """Read all data from the stream until EOF."""
        async with self._read_lock:
            buffer = self._buffer
            while not self._eof:
                buffer.append(await self._execute_read_command(max_size=None))
            return _take_data(buffer=buffer, size=None)

    async def readexactly(self, *, size: int) -> bytes:
        """Read the exact size from the stream."""
        size = operator.index(size)
        if size < 0:
            raise ValueError("wt_receive_stream validate invalid")
        if size == 0:
            await self.read(max_size=0)
            return b""

        async with self._read_lock:
            buffer = self._buffer
            data_length = sum(map(len, buffer))
            while data_length < size and not self._eof:
                chunk = await self._execute_read_command(max_size=size - data_length)
                buffer.append(chunk)
                data_length += len(chunk)
            data = _take_data(buffer=buffer, size=size)

        if len(data) < size:
            raise asyncio.IncompleteReadError(data, size)
        return data

    async def stop_receiving(self, *, error_code: ApplicationErrorCode = 0) -> None:
        """Signal the peer to stop sending data."""
        await self._execute_command(
            event_factory=lambda command_id: UserStopStream(
                command_id=command_id, error_code=error_code, stream_id=self.stream_id
            ),
            exception_factory=None,
        )

        self._buffer = []
        self._read_task = None

    async def _execute_read_command(self, *, max_size: int | None) -> bytes:
        if self._read_task is None or max_size == 0:
            command = self._execute_command(
                event_factory=lambda command_id: UserReadStream(
                    command_id=command_id, max_size=max_size, stream_id=self.stream_id
                ),
                exception_factory=lambda: (
                    copy.copy(self._receive_error)
                    if self._receive_error is not None
                    else WebTransportStreamError(message="wt_receive_stream validate failed")
                ),
            )

            if max_size == 0:
                await command
                return b""

            async def receive(*, command: Awaitable[bytes]) -> bytes | Exception:
                try:
                    return await command
                except Exception as e:
                    return e

            self._read_task = asyncio.create_task(coro=receive(command=command))

        outcome = await asyncio.shield(arg=self._read_task)
        self._read_task = None

        if isinstance(outcome, Exception):
            raise outcome

        self._eof = not outcome
        return outcome

    def __aiter__(self) -> AsyncIterator[bytes]:
        """Iterate over the stream chunks."""
        return self

    async def __anext__(self) -> bytes:
        """Get the next chunk of data."""
        data = await self.read()
        if not data:
            raise StopAsyncIteration
        return data


class WebTransportSendStream(WebTransportStream):
    """Manage the sending part of a WebTransport stream."""

    __slots__ = ()

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context."""
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_value: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Exit the asynchronous context."""
        await self.close(error_code=0 if exc_value is not None else None)

    @property
    def direction(self) -> StreamDirection:
        """Return the stream direction."""
        return StreamDirection.SEND_ONLY

    async def close(self, *, error_code: ApplicationErrorCode | None = None) -> None:
        """Terminate the sending part of the stream."""
        if error_code is not None:
            await self.reset(error_code=error_code)
            return

        await self.write(data=b"", end_stream=True)

    async def reset(self, *, error_code: ApplicationErrorCode = 0) -> None:
        """Abandon stream transmission."""
        await self._execute_command(
            event_factory=lambda command_id: UserResetStream(
                command_id=command_id, error_code=error_code, stream_id=self.stream_id
            ),
            exception_factory=None,
        )

    async def write(self, *, data: Buffer, end_stream: bool = False) -> None:
        """Write data to the stream."""
        await self._execute_command(
            event_factory=lambda command_id: UserWriteStream(
                command_id=command_id, data=data, end_stream=end_stream, stream_id=self.stream_id
            ),
            exception_factory=(
                None
                if end_stream and not data
                else lambda: (
                    copy.copy(self._send_error)
                    if self._send_error is not None
                    else WebTransportStreamError(message="wt_send_stream validate failed")
                )
            ),
        )


class WebTransportBidirectionalStream(WebTransportSendStream, WebTransportReceiveStream):
    """Manage the sending and receiving parts of a WebTransport stream."""

    __slots__ = ()

    @property
    def direction(self) -> StreamDirection:
        """Return the stream direction."""
        return StreamDirection.BIDIRECTIONAL

    async def close(self, *, error_code: ApplicationErrorCode | None = None) -> None:
        """Terminate the sending and receiving parts of the stream."""
        if error_code is None:
            await self.stop_receiving()
        else:
            await self.stop_receiving(error_code=error_code)
        await super().close(error_code=error_code)


def _take_data(*, buffer: list[bytes | memoryview], size: int | None) -> bytes:
    data = buffer[0] if len(buffer) == 1 else b"".join(buffer)
    buffer.clear()
    if size is None or len(data) <= size:
        return bytes(data)

    view = memoryview(data)
    buffer.append(view[size:])
    return bytes(view[:size])

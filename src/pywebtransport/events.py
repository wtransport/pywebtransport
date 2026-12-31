"""Events and event emitter."""

from __future__ import annotations

__all__: list[str] = [
    "ConnectionClosed",
    "ConnectionEstablished",
    "ConnectionMaxStreamsBidiUpdated",
    "ConnectionMaxStreamsUniUpdated",
    "Event",
    "EventEmitter",
    "EventHandler",
    "SessionClosed",
    "SessionDataBlocked",
    "SessionDraining",
    "SessionMaxDataUpdated",
    "SessionMaxStreamsBidiUpdated",
    "SessionMaxStreamsUniUpdated",
    "SessionPending",
    "SessionReady",
    "SessionRequestReceived",
    "SessionStreamsBlockedBidi",
    "SessionStreamsBlockedUni",
    "StreamAllDataCommitted",
    "StreamClosed",
    "StreamOpened",
    "StreamResetReceived",
    "StreamStopSendingReceived",
]

import asyncio
import functools
import logging
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pywebtransport.exceptions import WebTransportConnectionError, WebTransportError
from pywebtransport.types import (
    ApplicationErrorCode,
    ConnectionHandle,
    ConnectionTermination,
    SessionId,
    StreamDirection,
    StreamId,
)

type EventHandler[E: Event] = Callable[[E], None]
"""Callable invoked with an emitted event."""

_logger = logging.getLogger(name=__name__)


@dataclass(frozen=True, kw_only=True, slots=True)
class Event:
    """Encapsulate the base event."""


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionClosed(Event):
    """Encapsulate connection closed event data."""

    connection_handle: ConnectionHandle
    h3_error_code: int | None
    quic_error_code: int | None
    reason: str | None
    termination: ConnectionTermination | None


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionEstablished(Event):
    """Encapsulate connection established event data."""

    connection_handle: ConnectionHandle


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionMaxStreamsBidiUpdated(Event):
    """Encapsulate connection max streams bidi updated event data."""

    connection_handle: ConnectionHandle


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionMaxStreamsUniUpdated(Event):
    """Encapsulate connection max streams uni updated event data."""

    connection_handle: ConnectionHandle


class EventEmitter:
    """Manage event subscriptions and dispatching."""

    __slots__ = ("_handlers", "_once_handlers")

    def __init__(self) -> None:
        """Initialize the instance."""
        self._handlers: dict[type[Event], list[EventHandler[Any]]] = defaultdict(list)
        self._once_handlers: dict[type[Event], list[EventHandler[Any]]] = defaultdict(list)

    def off[E: Event](self, *, event_type: type[E], handler: EventHandler[E] | None = None) -> None:
        """Unregister handlers for an event."""
        if handler is None:
            self._handlers.pop(event_type, None)
            self._once_handlers.pop(event_type, None)
        else:
            handlers = self._handlers.get(event_type)
            if handlers is not None and handler in handlers:
                handlers.remove(handler)
            once_handlers = self._once_handlers.get(event_type)
            if once_handlers is not None and handler in once_handlers:
                once_handlers.remove(handler)

    def on[E: Event](self, *, event_type: type[E], handler: EventHandler[E]) -> None:
        """Register a persistent event handler."""
        handlers = self._handlers[event_type]

        if handler not in handlers:
            handlers.append(handler)

    def once[E: Event](self, *, event_type: type[E], handler: EventHandler[E]) -> None:
        """Register a one-time event handler."""
        once_handlers = self._once_handlers[event_type]

        if handler not in once_handlers:
            once_handlers.append(handler)

    async def wait_for[E: Event](self, *, event_type: type[E] | tuple[type[E], ...], timeout: float | None = None) -> E:
        """Await the next matching event."""
        future: asyncio.Future[E] = asyncio.get_running_loop().create_future()
        event_types = event_type if isinstance(event_type, tuple) else (event_type,)

        def handler(event: E) -> None:
            if not future.done():
                future.set_result(event)

        for subscribed_event_type in event_types:
            self.on(event_type=subscribed_event_type, handler=handler)

        try:
            async with asyncio.timeout(delay=timeout):
                return await future
        finally:
            for subscribed_event_type in event_types:
                self.off(event_type=subscribed_event_type, handler=handler)

    def _emit(self, *, event: Event) -> None:
        asyncio.get_running_loop().call_soon(callback=functools.partial(self._process_event, event=event))

    def _process_event(self, *, event: Event) -> None:
        handlers = self._handlers.get(type(event), [])[:]
        once_handlers = self._once_handlers.pop(type(event), [])

        for handler in handlers + once_handlers:
            try:
                handler(event)
            except Exception:
                _logger.warning("runtime_handler receive failed actual=%r", type(event).__name__, exc_info=True)


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionClosed(Event):
    """Encapsulate session closed event data."""

    connection_error: RuntimeError | WebTransportConnectionError | None
    error_code: ApplicationErrorCode | None
    reason: str | None
    response_headers: tuple[tuple[bytes, bytes], ...] | None
    session_id: SessionId
    status_code: int | None


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionDataBlocked(Event):
    """Encapsulate session data blocked event data."""

    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionDraining(Event):
    """Encapsulate session draining event data."""

    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionMaxDataUpdated(Event):
    """Encapsulate session max data updated event data."""

    peer_max_data: int
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionMaxStreamsBidiUpdated(Event):
    """Encapsulate session max streams bidi updated event data."""

    peer_max_streams_bidi: int
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionMaxStreamsUniUpdated(Event):
    """Encapsulate session max streams uni updated event data."""

    peer_max_streams_uni: int
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionPending(Event):
    """Encapsulate session pending event data."""

    headers: tuple[tuple[bytes, bytes], ...]
    path: str
    session_id: SessionId
    wt_available_protocols: tuple[str, ...] | None


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionReady(Event):
    """Encapsulate session ready event data."""

    response_headers: tuple[tuple[bytes, bytes], ...]
    session_id: SessionId
    status_code: int
    wt_protocol: str | None


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionRequestReceived(Event):
    """Encapsulate session request received event data."""

    headers: tuple[tuple[bytes, bytes], ...]
    path: str
    session_id: SessionId
    wt_available_protocols: tuple[str, ...] | None


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionStreamsBlockedBidi(Event):
    """Encapsulate session streams blocked bidi event data."""

    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class SessionStreamsBlockedUni(Event):
    """Encapsulate session streams blocked uni event data."""

    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamAllDataCommitted(Event):
    """Encapsulate stream all data committed event data."""

    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamClosed(Event):
    """Encapsulate stream closed event data."""

    receive_error: RuntimeError | WebTransportError | None
    send_error: RuntimeError | WebTransportError | None
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamOpened(Event):
    """Encapsulate stream opened event data."""

    direction: StreamDirection
    is_peer_initiated: bool
    session_id: SessionId
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamResetReceived(Event):
    """Encapsulate stream reset received event data."""

    error_code: ApplicationErrorCode | None
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class StreamStopSendingReceived(Event):
    """Encapsulate stream stop sending received event data."""

    error_code: ApplicationErrorCode | None
    stream_id: StreamId

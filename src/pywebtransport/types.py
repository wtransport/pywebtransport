"""Common types."""

from __future__ import annotations

__all__: list[str] = [
    "Address",
    "Buffer",
    "CommandId",
    "ConnectionHandle",
    "ConnectionState",
    "ErrorCode",
    "Headers",
    "SessionId",
    "SessionState",
    "StreamDirection",
    "StreamId",
    "StreamReceiveState",
    "StreamSendState",
]

from enum import StrEnum

type Address = tuple[str, int] | tuple[str, int, int, int]
"""Socket address of an endpoint."""
type Buffer = bytes | bytearray | memoryview
"""Bytes-like object."""
type CommandId = int
"""Identifier correlating a command with its result."""
type ConnectionHandle = int
"""Identifier of a connection within its endpoint."""
type ErrorCode = int
"""Numeric error code."""
type Headers = dict[str | bytes, str | bytes] | list[tuple[str | bytes, str | bytes]]
"""HTTP fields as a mapping or a list of name-value pairs."""
type SessionId = int
"""WebTransport session ID."""
type StreamId = int
"""QUIC stream ID."""


class ConnectionState(StrEnum):
    """Enumeration of connection states."""

    CLOSED = "closed"
    CLOSING = "closing"
    CONNECTED = "connected"
    CONNECTING = "connecting"
    HANDSHAKING = "handshaking"


class SessionState(StrEnum):
    """Enumeration of session states."""

    CLOSED = "closed"
    CLOSING = "closing"
    CONNECTED = "connected"
    CONNECTING = "connecting"
    DRAINING = "draining"


class StreamDirection(StrEnum):
    """Enumeration of stream directions."""

    BIDIRECTIONAL = "bidirectional"
    RECEIVE_ONLY = "receive_only"
    SEND_ONLY = "send_only"


class StreamReceiveState(StrEnum):
    """Enumeration of stream receive states."""

    DATA_READ = "data_read"
    DATA_RECEIVED = "data_received"
    RECEIVE = "receive"
    RESET_READ = "reset_read"


class StreamSendState(StrEnum):
    """Enumeration of stream send states."""

    DATA_RECEIVED = "data_received"
    DATA_SENT = "data_sent"
    READY = "ready"
    RESET_SENT = "reset_sent"

"""FFI event definitions."""

from __future__ import annotations

__all__: list[str] = []

from dataclasses import dataclass
from typing import Any

from pywebtransport.events import (
    ConnectionClosed,
    ConnectionEstablished,
    ConnectionMaxStreamsBidiUpdated,
    ConnectionMaxStreamsUniUpdated,
    SessionClosed,
    SessionDataBlocked,
    SessionDraining,
    SessionMaxDataUpdated,
    SessionMaxStreamsBidiUpdated,
    SessionMaxStreamsUniUpdated,
    SessionPending,
    SessionReady,
    SessionRequestReceived,
    SessionStreamsBlockedBidi,
    SessionStreamsBlockedUni,
    StreamAllDataCommitted,
    StreamClosed,
    StreamOpened,
    StreamResetReceived,
    StreamStopSendingReceived,
)
from pywebtransport.types import (
    ApplicationErrorCode,
    Buffer,
    ConnectionHandle,
    Headers,
    SessionId,
    StreamId,
)

type CommandId = int
type ConnectionEvent = (
    ConnectionClosed | ConnectionEstablished | ConnectionMaxStreamsBidiUpdated | ConnectionMaxStreamsUniUpdated
)
type Effect = (
    CompleteUserCommand | EmitConnectionEvent | EmitSessionEvent | EmitStreamEvent | FailUserCommand | ReturnUserCommand
)
type ProtocolEvent = (
    UserAcceptSession
    | UserCancelCreateSessionCommand
    | UserCancelCreateStreamCommand
    | UserCloseConnection
    | UserCloseSession
    | UserCreateSession
    | UserCreateStream
    | UserDrainConnection
    | UserDrainSession
    | UserGetConnectionDiagnostics
    | UserGetKeyingMaterial
    | UserGetMaxDatagramSize
    | UserGetPeerCertificates
    | UserGetRemoteAddress
    | UserGetSessionDiagnostics
    | UserGetStreamDiagnostics
    | UserReadDatagram
    | UserReadStream
    | UserRejectSession
    | UserResetStream
    | UserSendDatagram
    | UserStopStream
    | UserWriteStream
)
type RuntimeEvent = CommandFailed | ConnectionEffects | ConnectionSpawned | ReactorShutdown
type SessionEvent = (
    SessionClosed
    | SessionDataBlocked
    | SessionDraining
    | SessionMaxDataUpdated
    | SessionMaxStreamsBidiUpdated
    | SessionMaxStreamsUniUpdated
    | SessionPending
    | SessionReady
    | SessionRequestReceived
    | SessionStreamsBlockedBidi
    | SessionStreamsBlockedUni
)
type StreamEvent = (
    StreamAllDataCommitted | StreamClosed | StreamOpened | StreamResetReceived | StreamStopSendingReceived
)


@dataclass(frozen=True, kw_only=True, slots=True)
class CommandFailed:

    command_id: CommandId
    exception: BaseException


@dataclass(frozen=True, kw_only=True, slots=True)
class CompleteUserCommand:

    command_id: CommandId
    result: Any


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionEffects:

    effects: list[tuple[int, Any]]
    handle: ConnectionHandle


@dataclass(frozen=True, kw_only=True, slots=True)
class ConnectionSpawned:

    handle: ConnectionHandle


@dataclass(frozen=True, kw_only=True, slots=True)
class EmitConnectionEvent:

    event: ConnectionEvent


@dataclass(frozen=True, kw_only=True, slots=True)
class EmitSessionEvent:

    event: SessionEvent


@dataclass(frozen=True, kw_only=True, slots=True)
class EmitStreamEvent:

    event: StreamEvent


@dataclass(frozen=True, kw_only=True, slots=True)
class FailUserCommand:

    command_id: CommandId
    exception: BaseException


@dataclass(frozen=True, kw_only=True, slots=True)
class ReactorShutdown:

    is_panicking: bool


@dataclass(frozen=True, kw_only=True, slots=True)
class ReturnUserCommand:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserAcceptSession:

    command_id: CommandId
    headers: Headers
    session_id: SessionId
    wt_protocol: str | None


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCancelCreateSessionCommand:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCancelCreateStreamCommand:

    command_id: CommandId
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCloseConnection:

    command_id: CommandId
    error_code: int
    reason: str | None


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCloseSession:

    command_id: CommandId
    error_code: ApplicationErrorCode
    reason: str | None
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCreateSession:

    command_id: CommandId
    headers: Headers
    path: str
    wt_available_protocols: list[str] | None


@dataclass(frozen=True, kw_only=True, slots=True)
class UserCreateStream:

    command_id: CommandId
    is_unidirectional: bool
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserDrainConnection:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserDrainSession:

    command_id: CommandId
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetConnectionDiagnostics:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetKeyingMaterial:

    command_id: CommandId
    context: Buffer
    label: str
    length: int
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetMaxDatagramSize:

    command_id: CommandId
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetPeerCertificates:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetRemoteAddress:

    command_id: CommandId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetSessionDiagnostics:

    command_id: CommandId
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserGetStreamDiagnostics:

    command_id: CommandId
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserReadDatagram:

    command_id: CommandId
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserReadStream:

    command_id: CommandId
    max_size: int | None
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserRejectSession:

    command_id: CommandId
    headers: Headers
    session_id: SessionId
    status_code: int


@dataclass(frozen=True, kw_only=True, slots=True)
class UserResetStream:

    command_id: CommandId
    error_code: ApplicationErrorCode
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserSendDatagram:

    command_id: CommandId
    data: Buffer
    session_id: SessionId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserStopStream:

    command_id: CommandId
    error_code: ApplicationErrorCode
    stream_id: StreamId


@dataclass(frozen=True, kw_only=True, slots=True)
class UserWriteStream:

    command_id: CommandId
    data: Buffer
    end_stream: bool
    stream_id: StreamId

"""FFI event conversion."""

from __future__ import annotations

__all__: list[str] = []

from typing import Any

from pywebtransport._controller import abi
from pywebtransport._controller.events import (
    CommandFailed,
    CompleteUserCommand,
    ConnectionEffects,
    ConnectionEvent,
    ConnectionSpawned,
    Effect,
    EmitConnectionEvent,
    EmitSessionEvent,
    EmitStreamEvent,
    FailUserCommand,
    ProtocolEvent,
    ReactorShutdown,
    ReturnUserCommand,
    RuntimeEvent,
    SessionEvent,
    StreamEvent,
    UserAcceptSession,
    UserCancelCreateSessionCommand,
    UserCancelCreateStreamCommand,
    UserCloseConnection,
    UserCloseSession,
    UserCreateSession,
    UserCreateStream,
    UserDrainConnection,
    UserDrainSession,
    UserGetConnectionDiagnostics,
    UserGetKeyingMaterial,
    UserGetMaxDatagramSize,
    UserGetPeerCertificates,
    UserGetRemoteAddress,
    UserGetSessionDiagnostics,
    UserGetStreamDiagnostics,
    UserReadDatagram,
    UserReadStream,
    UserRejectSession,
    UserResetStream,
    UserSendDatagram,
    UserStopStream,
    UserWriteStream,
)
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
from pywebtransport.types import ConnectionHandle, SessionId, StreamId


def convert_effect(*, effect_tuple: tuple[int, Any]) -> Effect:
    opcode, payload = effect_tuple

    match opcode:
        case abi.COMPLETE_USER_COMMAND:
            command_id, result = payload
            return CompleteUserCommand(command_id=command_id, result=result)
        case abi.EMIT_CONNECTION_EVENT:
            connection_handle, event_tuple = payload
            return EmitConnectionEvent(
                event=_convert_connection_event(connection_handle=connection_handle, event_tuple=event_tuple)
            )
        case abi.EMIT_SESSION_EVENT:
            event_tuple, session_id = payload
            return EmitSessionEvent(event=_convert_session_event(session_id=session_id, event_tuple=event_tuple))
        case abi.EMIT_STREAM_EVENT:
            event_tuple, stream_id = payload
            return EmitStreamEvent(event=_convert_stream_event(stream_id=stream_id, event_tuple=event_tuple))
        case abi.FAIL_USER_COMMAND:
            command_id, exception = payload
            return FailUserCommand(command_id=command_id, exception=exception)
        case abi.RETURN_USER_COMMAND:
            (command_id,) = payload
            return ReturnUserCommand(command_id=command_id)
        case _:
            raise RuntimeError("runtime_effect convert invalid")


def convert_protocol_event(*, event: ProtocolEvent) -> tuple[int, tuple[Any, ...]]:
    match event:
        case UserAcceptSession():
            return abi.USER_ACCEPT_SESSION, (event.command_id, event.headers, event.session_id, event.wt_protocol)
        case UserCancelCreateSessionCommand():
            return abi.USER_CANCEL_CREATE_SESSION_COMMAND, (event.command_id,)
        case UserCancelCreateStreamCommand():
            return abi.USER_CANCEL_CREATE_STREAM_COMMAND, (event.command_id, event.session_id)
        case UserCloseConnection():
            return abi.USER_CLOSE_CONNECTION, (event.command_id, event.error_code, event.reason)
        case UserCloseSession():
            return abi.USER_CLOSE_SESSION, (event.command_id, event.error_code, event.reason, event.session_id)
        case UserCreateSession():
            return abi.USER_CREATE_SESSION, (event.command_id, event.headers, event.path, event.wt_available_protocols)
        case UserCreateStream():
            return abi.USER_CREATE_STREAM, (event.command_id, event.is_unidirectional, event.session_id)
        case UserDrainConnection():
            return abi.USER_DRAIN_CONNECTION, (event.command_id,)
        case UserDrainSession():
            return abi.USER_DRAIN_SESSION, (event.command_id, event.session_id)
        case UserGetConnectionDiagnostics():
            return abi.USER_GET_CONNECTION_DIAGNOSTICS, (event.command_id,)
        case UserGetKeyingMaterial():
            return abi.USER_GET_KEYING_MATERIAL, (
                event.command_id,
                event.context,
                event.label,
                event.length,
                event.session_id,
            )
        case UserGetMaxDatagramSize():
            return abi.USER_GET_MAX_DATAGRAM_SIZE, (event.command_id, event.session_id)
        case UserGetPeerCertificates():
            return abi.USER_GET_PEER_CERTIFICATES, (event.command_id,)
        case UserGetRemoteAddress():
            return abi.USER_GET_REMOTE_ADDRESS, (event.command_id,)
        case UserGetSessionDiagnostics():
            return abi.USER_GET_SESSION_DIAGNOSTICS, (event.command_id, event.session_id)
        case UserGetStreamDiagnostics():
            return abi.USER_GET_STREAM_DIAGNOSTICS, (event.command_id, event.stream_id)
        case UserReadDatagram():
            return abi.USER_READ_DATAGRAM, (event.command_id, event.session_id)
        case UserReadStream():
            return abi.USER_READ_STREAM, (event.command_id, event.max_size, event.stream_id)
        case UserRejectSession():
            return abi.USER_REJECT_SESSION, (event.command_id, event.headers, event.session_id, event.status_code)
        case UserResetStream():
            return abi.USER_RESET_STREAM, (event.command_id, event.error_code, event.stream_id)
        case UserSendDatagram():
            return abi.USER_SEND_DATAGRAM, (event.command_id, event.data, event.session_id)
        case UserStopStream():
            return abi.USER_STOP_STREAM, (event.command_id, event.error_code, event.stream_id)
        case UserWriteStream():
            return abi.USER_WRITE_STREAM, (event.command_id, event.data, event.end_stream, event.stream_id)


def convert_runtime_event(*, event_tuple: tuple[int, Any]) -> RuntimeEvent:
    opcode, payload = event_tuple

    match opcode:
        case abi.COMMAND_FAILED:
            command_id, exception = payload
            return CommandFailed(command_id=command_id, exception=exception)
        case abi.CONNECTION_EFFECTS:
            effects, handle = payload
            return ConnectionEffects(effects=effects, handle=handle)
        case abi.CONNECTION_SPAWNED:
            (handle,) = payload
            return ConnectionSpawned(handle=handle)
        case abi.REACTOR_SHUTDOWN:
            (is_panicking,) = payload
            return ReactorShutdown(is_panicking=is_panicking)
        case _:
            raise RuntimeError("runtime_event convert invalid")


def _convert_connection_event(*, connection_handle: ConnectionHandle, event_tuple: tuple[int, Any]) -> ConnectionEvent:
    opcode, payload = event_tuple

    match opcode:
        case abi.CONNECTION_CLOSED:
            h3_error_code, quic_error_code, reason, termination = payload
            return ConnectionClosed(
                connection_handle=connection_handle,
                h3_error_code=h3_error_code,
                quic_error_code=quic_error_code,
                reason=reason,
                termination=termination,
            )
        case abi.CONNECTION_ESTABLISHED:
            return ConnectionEstablished(connection_handle=connection_handle)
        case abi.CONNECTION_MAX_STREAMS_BIDI_UPDATED:
            return ConnectionMaxStreamsBidiUpdated(connection_handle=connection_handle)
        case abi.CONNECTION_MAX_STREAMS_UNI_UPDATED:
            return ConnectionMaxStreamsUniUpdated(connection_handle=connection_handle)
        case _:
            raise RuntimeError("runtime_event convert invalid")


def _convert_session_event(*, session_id: SessionId, event_tuple: tuple[int, Any]) -> SessionEvent:
    opcode, payload = event_tuple

    match opcode:
        case abi.SESSION_CLOSED:
            connection_error, error_code, reason, response_headers, status_code = payload
            return SessionClosed(
                connection_error=connection_error,
                error_code=error_code,
                reason=reason,
                response_headers=response_headers,
                session_id=session_id,
                status_code=status_code,
            )
        case abi.SESSION_DATA_BLOCKED:
            return SessionDataBlocked(session_id=session_id)
        case abi.SESSION_DRAINING:
            return SessionDraining(session_id=session_id)
        case abi.SESSION_MAX_DATA_UPDATED:
            (peer_max_data,) = payload
            return SessionMaxDataUpdated(peer_max_data=peer_max_data, session_id=session_id)
        case abi.SESSION_MAX_STREAMS_BIDI_UPDATED:
            (peer_max_streams_bidi,) = payload
            return SessionMaxStreamsBidiUpdated(peer_max_streams_bidi=peer_max_streams_bidi, session_id=session_id)
        case abi.SESSION_MAX_STREAMS_UNI_UPDATED:
            (peer_max_streams_uni,) = payload
            return SessionMaxStreamsUniUpdated(peer_max_streams_uni=peer_max_streams_uni, session_id=session_id)
        case abi.SESSION_PENDING:
            headers, path, wt_available_protocols = payload
            return SessionPending(
                headers=headers, path=path, session_id=session_id, wt_available_protocols=wt_available_protocols
            )
        case abi.SESSION_READY:
            response_headers, status_code, wt_protocol = payload
            return SessionReady(
                response_headers=response_headers,
                session_id=session_id,
                status_code=status_code,
                wt_protocol=wt_protocol,
            )
        case abi.SESSION_REQUEST_RECEIVED:
            headers, path, wt_available_protocols = payload
            return SessionRequestReceived(
                headers=headers, path=path, session_id=session_id, wt_available_protocols=wt_available_protocols
            )
        case abi.SESSION_STREAMS_BLOCKED_BIDI:
            return SessionStreamsBlockedBidi(session_id=session_id)
        case abi.SESSION_STREAMS_BLOCKED_UNI:
            return SessionStreamsBlockedUni(session_id=session_id)
        case _:
            raise RuntimeError("runtime_event convert invalid")


def _convert_stream_event(*, stream_id: StreamId, event_tuple: tuple[int, Any]) -> StreamEvent:
    opcode, payload = event_tuple

    match opcode:
        case abi.STREAM_ALL_DATA_COMMITTED:
            return StreamAllDataCommitted(stream_id=stream_id)
        case abi.STREAM_CLOSED:
            receive_error, send_error = payload
            return StreamClosed(receive_error=receive_error, send_error=send_error, stream_id=stream_id)
        case abi.STREAM_OPENED:
            direction, is_peer_initiated, session_id = payload
            return StreamOpened(
                direction=direction, is_peer_initiated=is_peer_initiated, session_id=session_id, stream_id=stream_id
            )
        case abi.STREAM_RESET_RECEIVED:
            (error_code,) = payload
            return StreamResetReceived(error_code=error_code, stream_id=stream_id)
        case abi.STREAM_STOP_SENDING_RECEIVED:
            (error_code,) = payload
            return StreamStopSendingReceived(error_code=error_code, stream_id=stream_id)
        case _:
            raise RuntimeError("runtime_event convert invalid")

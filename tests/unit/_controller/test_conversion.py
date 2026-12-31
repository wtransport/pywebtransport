"""Unit tests for the pywebtransport._controller.conversion module."""

from typing import Any, cast

import pytest

from pywebtransport import (
    ConnectionClosed,
    ConnectionEstablished,
    ConnectionMaxStreamsBidiUpdated,
    ConnectionMaxStreamsUniUpdated,
    ConnectionTermination,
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
    StreamDirection,
    StreamOpened,
    StreamResetReceived,
    StreamStopSendingReceived,
    WebTransportConnectionError,
    WebTransportStreamError,
)
from pywebtransport._controller.abi import (
    COMMAND_FAILED,
    COMPLETE_USER_COMMAND,
    CONNECTION_CLOSED,
    CONNECTION_EFFECTS,
    CONNECTION_ESTABLISHED,
    CONNECTION_MAX_STREAMS_BIDI_UPDATED,
    CONNECTION_MAX_STREAMS_UNI_UPDATED,
    CONNECTION_SPAWNED,
    EMIT_CONNECTION_EVENT,
    EMIT_SESSION_EVENT,
    EMIT_STREAM_EVENT,
    FAIL_USER_COMMAND,
    REACTOR_SHUTDOWN,
    RETURN_USER_COMMAND,
    SESSION_CLOSED,
    SESSION_DATA_BLOCKED,
    SESSION_DRAINING,
    SESSION_MAX_DATA_UPDATED,
    SESSION_MAX_STREAMS_BIDI_UPDATED,
    SESSION_MAX_STREAMS_UNI_UPDATED,
    SESSION_PENDING,
    SESSION_READY,
    SESSION_REQUEST_RECEIVED,
    SESSION_STREAMS_BLOCKED_BIDI,
    SESSION_STREAMS_BLOCKED_UNI,
    STREAM_ALL_DATA_COMMITTED,
    STREAM_CLOSED,
    STREAM_OPENED,
    STREAM_RESET_RECEIVED,
    STREAM_STOP_SENDING_RECEIVED,
    USER_ACCEPT_SESSION,
    USER_CANCEL_CREATE_SESSION_COMMAND,
    USER_CANCEL_CREATE_STREAM_COMMAND,
    USER_CLOSE_CONNECTION,
    USER_CLOSE_SESSION,
    USER_CREATE_SESSION,
    USER_CREATE_STREAM,
    USER_DRAIN_CONNECTION,
    USER_DRAIN_SESSION,
    USER_GET_CONNECTION_DIAGNOSTICS,
    USER_GET_KEYING_MATERIAL,
    USER_GET_MAX_DATAGRAM_SIZE,
    USER_GET_PEER_CERTIFICATES,
    USER_GET_REMOTE_ADDRESS,
    USER_GET_SESSION_DIAGNOSTICS,
    USER_GET_STREAM_DIAGNOSTICS,
    USER_READ_DATAGRAM,
    USER_READ_STREAM,
    USER_REJECT_SESSION,
    USER_RESET_STREAM,
    USER_SEND_DATAGRAM,
    USER_STOP_STREAM,
    USER_WRITE_STREAM,
)
from pywebtransport._controller.conversion import convert_effect, convert_protocol_event, convert_runtime_event
from pywebtransport._controller.events import (
    CommandFailed,
    CompleteUserCommand,
    ConnectionEffects,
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


class TestConversion:

    @pytest.mark.parametrize(
        argnames="effect_tuple, expected",
        argvalues=[
            (
                (COMPLETE_USER_COMMAND, (5, "result_value")),
                CompleteUserCommand(command_id=5, result="result_value"),
            ),
            (
                (
                    EMIT_CONNECTION_EVENT,
                    (1, (CONNECTION_CLOSED, (100, None, "reason", ConnectionTermination.PEER_CLOSE))),
                ),
                EmitConnectionEvent(
                    event=ConnectionClosed(
                        connection_handle=1,
                        h3_error_code=100,
                        quic_error_code=None,
                        reason="reason",
                        termination=ConnectionTermination.PEER_CLOSE,
                    )
                ),
            ),
            (
                (EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ()))),
                EmitConnectionEvent(event=ConnectionEstablished(connection_handle=1)),
            ),
            (
                (EMIT_CONNECTION_EVENT, (1, (CONNECTION_MAX_STREAMS_BIDI_UPDATED, ()))),
                EmitConnectionEvent(event=ConnectionMaxStreamsBidiUpdated(connection_handle=1)),
            ),
            (
                (EMIT_CONNECTION_EVENT, (1, (CONNECTION_MAX_STREAMS_UNI_UPDATED, ()))),
                EmitConnectionEvent(event=ConnectionMaxStreamsUniUpdated(connection_handle=1)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_CLOSED, (None, 7, "bye", ((b":status", b"200"),), 200)), 10)),
                EmitSessionEvent(
                    event=SessionClosed(
                        connection_error=None,
                        error_code=7,
                        reason="bye",
                        response_headers=((b":status", b"200"),),
                        session_id=10,
                        status_code=200,
                    )
                ),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_DATA_BLOCKED, ()), 10)),
                EmitSessionEvent(event=SessionDataBlocked(session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_DRAINING, ()), 10)),
                EmitSessionEvent(event=SessionDraining(session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_MAX_DATA_UPDATED, (4096,)), 10)),
                EmitSessionEvent(event=SessionMaxDataUpdated(peer_max_data=4096, session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_MAX_STREAMS_BIDI_UPDATED, (8,)), 10)),
                EmitSessionEvent(event=SessionMaxStreamsBidiUpdated(peer_max_streams_bidi=8, session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_MAX_STREAMS_UNI_UPDATED, (4,)), 10)),
                EmitSessionEvent(event=SessionMaxStreamsUniUpdated(peer_max_streams_uni=4, session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_PENDING, (((b":path", b"/p"),), "/p", ("h3",))), 10)),
                EmitSessionEvent(
                    event=SessionPending(
                        headers=((b":path", b"/p"),), path="/p", session_id=10, wt_available_protocols=("h3",)
                    )
                ),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_READY, (((b":status", b"200"),), 200, "h3")), 10)),
                EmitSessionEvent(
                    event=SessionReady(
                        response_headers=((b":status", b"200"),), session_id=10, status_code=200, wt_protocol="h3"
                    )
                ),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_REQUEST_RECEIVED, (((b":path", b"/p"),), "/p", None)), 10)),
                EmitSessionEvent(
                    event=SessionRequestReceived(
                        headers=((b":path", b"/p"),), path="/p", session_id=10, wt_available_protocols=None
                    )
                ),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_STREAMS_BLOCKED_BIDI, ()), 10)),
                EmitSessionEvent(event=SessionStreamsBlockedBidi(session_id=10)),
            ),
            (
                (EMIT_SESSION_EVENT, ((SESSION_STREAMS_BLOCKED_UNI, ()), 10)),
                EmitSessionEvent(event=SessionStreamsBlockedUni(session_id=10)),
            ),
            (
                (EMIT_STREAM_EVENT, ((STREAM_ALL_DATA_COMMITTED, ()), 20)),
                EmitStreamEvent(event=StreamAllDataCommitted(stream_id=20)),
            ),
            (
                (EMIT_STREAM_EVENT, ((STREAM_OPENED, (StreamDirection.BIDIRECTIONAL, True, 10)), 20)),
                EmitStreamEvent(
                    event=StreamOpened(
                        direction=StreamDirection.BIDIRECTIONAL, is_peer_initiated=True, session_id=10, stream_id=20
                    )
                ),
            ),
            (
                (EMIT_STREAM_EVENT, ((STREAM_RESET_RECEIVED, (1,)), 20)),
                EmitStreamEvent(event=StreamResetReceived(error_code=1, stream_id=20)),
            ),
            (
                (EMIT_STREAM_EVENT, ((STREAM_STOP_SENDING_RECEIVED, (2,)), 20)),
                EmitStreamEvent(event=StreamStopSendingReceived(error_code=2, stream_id=20)),
            ),
            (
                (RETURN_USER_COMMAND, (7,)),
                ReturnUserCommand(command_id=7),
            ),
        ],
    )
    def test_convert_effect_success(self, effect_tuple: tuple[int, Any], expected: Effect) -> None:
        result = convert_effect(effect_tuple=effect_tuple)

        assert result == expected

    def test_convert_effect_success_fail_user_command(self) -> None:
        exception = ValueError("boom")
        effect_tuple = (FAIL_USER_COMMAND, (6, exception))

        result = convert_effect(effect_tuple=effect_tuple)

        assert result == FailUserCommand(command_id=6, exception=exception)

    def test_convert_effect_success_session_closed_by_connection(self) -> None:
        connection_error = WebTransportConnectionError(message="wt_connection validate failed")
        effect_tuple = (EMIT_SESSION_EVENT, ((SESSION_CLOSED, (connection_error, None, None, None, None)), 10))

        result = convert_effect(effect_tuple=effect_tuple)

        assert result == EmitSessionEvent(
            event=SessionClosed(
                connection_error=connection_error,
                error_code=None,
                reason=None,
                response_headers=None,
                session_id=10,
                status_code=None,
            )
        )

    def test_convert_effect_success_stream_closed(self) -> None:
        receive_error = WebTransportStreamError(message="wt_receive_stream validate failed", error_code=1)
        send_error = WebTransportStreamError(message="wt_send_stream validate failed", error_code=2)
        effect_tuple = (EMIT_STREAM_EVENT, ((STREAM_CLOSED, (receive_error, send_error)), 20))

        result = convert_effect(effect_tuple=effect_tuple)

        assert result == EmitStreamEvent(
            event=StreamClosed(receive_error=receive_error, send_error=send_error, stream_id=20)
        )

    @pytest.mark.parametrize(
        argnames="effect_tuple, expected_message",
        argvalues=[
            ((999, None), "runtime_effect convert invalid"),
            ((EMIT_CONNECTION_EVENT, (1, (999, ()))), "runtime_event convert invalid"),
            ((EMIT_SESSION_EVENT, ((999, ()), 10)), "runtime_event convert invalid"),
            ((EMIT_STREAM_EVENT, ((999, ()), 20)), "runtime_event convert invalid"),
        ],
    )
    def test_convert_effect_unsupported(self, effect_tuple: tuple[int, Any], expected_message: str) -> None:
        with pytest.raises(expected_exception=RuntimeError, match=expected_message):
            convert_effect(effect_tuple=effect_tuple)

    @pytest.mark.parametrize(
        argnames="event, expected",
        argvalues=[
            (
                UserAcceptSession(
                    command_id=2, headers={b"server": b"pywebtransport"}, session_id=10, wt_protocol="h3"
                ),
                (USER_ACCEPT_SESSION, (2, {b"server": b"pywebtransport"}, 10, "h3")),
            ),
            (
                UserCancelCreateSessionCommand(command_id=21),
                (USER_CANCEL_CREATE_SESSION_COMMAND, (21,)),
            ),
            (
                UserCancelCreateStreamCommand(command_id=22, session_id=10),
                (USER_CANCEL_CREATE_STREAM_COMMAND, (22, 10)),
            ),
            (
                UserCloseConnection(command_id=1, error_code=100, reason="closing"),
                (USER_CLOSE_CONNECTION, (1, 100, "closing")),
            ),
            (
                UserCloseSession(command_id=3, error_code=0, reason=None, session_id=10),
                (USER_CLOSE_SESSION, (3, 0, None, 10)),
            ),
            (
                UserCreateSession(
                    command_id=5, headers={b":method": b"CONNECT"}, path="/test", wt_available_protocols=["h3"]
                ),
                (USER_CREATE_SESSION, (5, {b":method": b"CONNECT"}, "/test", ["h3"])),
            ),
            (
                UserCreateStream(command_id=6, is_unidirectional=True, session_id=10),
                (USER_CREATE_STREAM, (6, True, 10)),
            ),
            (
                UserDrainConnection(command_id=4),
                (USER_DRAIN_CONNECTION, (4,)),
            ),
            (
                UserDrainSession(command_id=20, session_id=10),
                (USER_DRAIN_SESSION, (20, 10)),
            ),
            (
                UserGetConnectionDiagnostics(command_id=7),
                (USER_GET_CONNECTION_DIAGNOSTICS, (7,)),
            ),
            (
                UserGetKeyingMaterial(command_id=70, context=b"ctx", label="EXPORTER-test", length=32, session_id=10),
                (USER_GET_KEYING_MATERIAL, (70, b"ctx", "EXPORTER-test", 32, 10)),
            ),
            (
                UserGetMaxDatagramSize(command_id=19, session_id=10),
                (USER_GET_MAX_DATAGRAM_SIZE, (19, 10)),
            ),
            (
                UserGetPeerCertificates(command_id=23),
                (USER_GET_PEER_CERTIFICATES, (23,)),
            ),
            (
                UserGetRemoteAddress(command_id=24),
                (USER_GET_REMOTE_ADDRESS, (24,)),
            ),
            (
                UserGetSessionDiagnostics(command_id=8, session_id=10),
                (USER_GET_SESSION_DIAGNOSTICS, (8, 10)),
            ),
            (
                UserGetStreamDiagnostics(command_id=9, stream_id=20),
                (USER_GET_STREAM_DIAGNOSTICS, (9, 20)),
            ),
            (
                UserReadDatagram(command_id=18, session_id=10),
                (USER_READ_DATAGRAM, (18, 10)),
            ),
            (
                UserReadStream(command_id=17, max_size=4096, stream_id=20),
                (USER_READ_STREAM, (17, 4096, 20)),
            ),
            (
                UserRejectSession(command_id=12, headers={b"retry-after": b"120"}, session_id=10, status_code=429),
                (USER_REJECT_SESSION, (12, {b"retry-after": b"120"}, 10, 429)),
            ),
            (
                UserResetStream(command_id=13, error_code=1, stream_id=20),
                (USER_RESET_STREAM, (13, 1, 20)),
            ),
            (
                UserSendDatagram(command_id=14, data=b"datagram", session_id=10),
                (USER_SEND_DATAGRAM, (14, b"datagram", 10)),
            ),
            (
                UserStopStream(command_id=16, error_code=2, stream_id=20),
                (USER_STOP_STREAM, (16, 2, 20)),
            ),
            (
                UserWriteStream(command_id=15, data=b"chunk", end_stream=True, stream_id=20),
                (USER_WRITE_STREAM, (15, b"chunk", True, 20)),
            ),
        ],
    )
    def test_convert_protocol_event_success(self, event: ProtocolEvent, expected: tuple[int, tuple[Any, ...]]) -> None:
        result = convert_protocol_event(event=event)

        assert result == expected

    def test_convert_protocol_event_unmatched_event(self) -> None:
        result = convert_protocol_event(event=cast(Any, object()))

        assert result is None

    @pytest.mark.parametrize(
        argnames="event_tuple, expected",
        argvalues=[
            (
                (CONNECTION_EFFECTS, ([(EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ())))], 4)),
                ConnectionEffects(effects=[(EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ())))], handle=4),
            ),
            (
                (CONNECTION_SPAWNED, (5,)),
                ConnectionSpawned(handle=5),
            ),
            (
                (REACTOR_SHUTDOWN, (True,)),
                ReactorShutdown(is_panicking=True),
            ),
        ],
    )
    def test_convert_runtime_event_success(self, event_tuple: tuple[int, Any], expected: RuntimeEvent) -> None:
        result = convert_runtime_event(event_tuple=event_tuple)

        assert result == expected

    def test_convert_runtime_event_success_command_failed(self) -> None:
        exception = ValueError("failed")
        event_tuple = (COMMAND_FAILED, (3, exception))

        result = convert_runtime_event(event_tuple=event_tuple)

        assert result == CommandFailed(command_id=3, exception=exception)

    def test_convert_runtime_event_unsupported(self) -> None:
        with pytest.raises(expected_exception=RuntimeError, match="runtime_event convert invalid"):
            convert_runtime_event(event_tuple=(999, None))

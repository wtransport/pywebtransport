"""Unit tests for the pywebtransport._controller.events module."""

from typing import Any

import pytest

from pywebtransport import ConnectionClosed, ConnectionTermination, SessionReady, StreamDirection, StreamOpened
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
    ReturnUserCommand,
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


class TestEffect:

    @pytest.mark.parametrize(
        argnames="event_class, kwargs",
        argvalues=[
            (CompleteUserCommand, {"command_id": 5, "result": "result_value"}),
            (
                EmitConnectionEvent,
                {
                    "event": ConnectionClosed(
                        connection_handle=1,
                        h3_error_code=100,
                        quic_error_code=None,
                        reason="reason",
                        termination=ConnectionTermination.PEER_CLOSE,
                    )
                },
            ),
            (
                EmitSessionEvent,
                {
                    "event": SessionReady(
                        response_headers=((b":status", b"200"),), session_id=10, status_code=200, wt_protocol="h3"
                    )
                },
            ),
            (
                EmitStreamEvent,
                {
                    "event": StreamOpened(
                        direction=StreamDirection.BIDIRECTIONAL, is_peer_initiated=True, session_id=10, stream_id=20
                    )
                },
            ),
            (ReturnUserCommand, {"command_id": 7}),
        ],
    )
    def test_instantiation(self, event_class: type[Any], kwargs: dict[str, Any]) -> None:
        event = event_class(**kwargs)

        for attribute, expected_value in kwargs.items():
            assert getattr(event, attribute) == expected_value

    def test_instantiation_fail_user_command(self) -> None:
        exception = ValueError("boom")

        event = FailUserCommand(command_id=6, exception=exception)

        assert event.command_id == 6
        assert event.exception is exception


class TestProtocolEvent:

    @pytest.mark.parametrize(
        argnames="event_class, kwargs",
        argvalues=[
            (
                UserAcceptSession,
                {"command_id": 1, "headers": {b"server": b"pywebtransport"}, "session_id": 1, "wt_protocol": "h3"},
            ),
            (UserCancelCreateSessionCommand, {"command_id": 1}),
            (UserCancelCreateStreamCommand, {"command_id": 1, "session_id": 1}),
            (UserCloseConnection, {"command_id": 1, "error_code": 100, "reason": "closing"}),
            (UserCloseSession, {"command_id": 1, "error_code": 100, "reason": "test", "session_id": 1}),
            (
                UserCreateSession,
                {
                    "command_id": 1,
                    "headers": {b":path": b"/test"},
                    "path": "/test",
                    "wt_available_protocols": ["p1", "p2"],
                },
            ),
            (UserCreateStream, {"command_id": 1, "is_unidirectional": True, "session_id": 1}),
            (UserDrainConnection, {"command_id": 1}),
            (UserDrainSession, {"command_id": 1, "session_id": 1}),
            (UserGetConnectionDiagnostics, {"command_id": 1}),
            (
                UserGetKeyingMaterial,
                {"command_id": 1, "context": b"ctx", "label": "test", "length": 32, "session_id": 10},
            ),
            (UserGetMaxDatagramSize, {"command_id": 1, "session_id": 1}),
            (UserGetPeerCertificates, {"command_id": 1}),
            (UserGetRemoteAddress, {"command_id": 1}),
            (UserGetSessionDiagnostics, {"command_id": 1, "session_id": 1}),
            (UserGetStreamDiagnostics, {"command_id": 1, "stream_id": 4}),
            (UserReadDatagram, {"command_id": 1, "session_id": 1}),
            (UserReadStream, {"command_id": 1, "max_size": 1024, "stream_id": 4}),
            (
                UserRejectSession,
                {"command_id": 1, "headers": {b"retry-after": b"120"}, "session_id": 1, "status_code": 429},
            ),
            (UserResetStream, {"command_id": 1, "error_code": 100, "stream_id": 4}),
            (UserSendDatagram, {"command_id": 1, "data": b"datagram", "session_id": 1}),
            (UserStopStream, {"command_id": 1, "error_code": 100, "stream_id": 4}),
            (UserWriteStream, {"command_id": 1, "data": b"data", "end_stream": True, "stream_id": 4}),
        ],
    )
    def test_instantiation(self, event_class: type[Any], kwargs: dict[str, Any]) -> None:
        event = event_class(**kwargs)

        assert isinstance(event, ProtocolEvent.__value__)
        for attribute, expected_value in kwargs.items():
            assert getattr(event, attribute) == expected_value


class TestRuntimeEvent:

    @pytest.mark.parametrize(
        argnames="event_class, kwargs",
        argvalues=[
            (CommandFailed, {"command_id": 3, "exception": ValueError("failed")}),
            (ConnectionEffects, {"effects": [], "handle": 4}),
            (ConnectionSpawned, {"handle": 5}),
            (ReactorShutdown, {"is_panicking": True}),
        ],
    )
    def test_instantiation(self, event_class: type[Any], kwargs: dict[str, Any]) -> None:
        event = event_class(**kwargs)

        for attribute, expected_value in kwargs.items():
            assert getattr(event, attribute) == expected_value

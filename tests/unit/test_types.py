"""Unit tests for the pywebtransport.types module."""

import pytest

from pywebtransport import (
    ConnectionState,
    ConnectionTermination,
    SessionState,
    StreamDirection,
    StreamReceiveState,
    StreamSendState,
)


class TestEnumerations:

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (ConnectionState.CLOSED, "closed"),
            (ConnectionState.CLOSING, "closing"),
            (ConnectionState.CONNECTED, "connected"),
            (ConnectionState.CONNECTING, "connecting"),
            (ConnectionState.HANDSHAKING, "handshaking"),
        ],
    )
    def test_connection_state(self, member: ConnectionState, expected_value: str) -> None:
        assert member.value == expected_value

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (ConnectionTermination.IDLE_TIMEOUT, "idle_timeout"),
            (ConnectionTermination.LOCAL_CLOSE, "local_close"),
            (ConnectionTermination.PEER_CLOSE, "peer_close"),
            (ConnectionTermination.STATELESS_RESET, "stateless_reset"),
            (ConnectionTermination.VERSION_NEGOTIATION, "version_negotiation"),
        ],
    )
    def test_connection_termination(self, member: ConnectionTermination, expected_value: str) -> None:
        assert member.value == expected_value

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (SessionState.CLOSED, "closed"),
            (SessionState.CLOSING, "closing"),
            (SessionState.CONNECTED, "connected"),
            (SessionState.CONNECTING, "connecting"),
            (SessionState.DRAINING, "draining"),
        ],
    )
    def test_session_state(self, member: SessionState, expected_value: str) -> None:
        assert member.value == expected_value

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (StreamDirection.BIDIRECTIONAL, "bidirectional"),
            (StreamDirection.RECEIVE_ONLY, "receive_only"),
            (StreamDirection.SEND_ONLY, "send_only"),
        ],
    )
    def test_stream_direction(self, member: StreamDirection, expected_value: str) -> None:
        assert member.value == expected_value

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (StreamReceiveState.DATA_READ, "data_read"),
            (StreamReceiveState.DATA_RECEIVED, "data_received"),
            (StreamReceiveState.RECEIVE, "receive"),
            (StreamReceiveState.RESET_READ, "reset_read"),
        ],
    )
    def test_stream_receive_state(self, member: StreamReceiveState, expected_value: str) -> None:
        assert member.value == expected_value

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (StreamSendState.DATA_RECEIVED, "data_received"),
            (StreamSendState.DATA_SENT, "data_sent"),
            (StreamSendState.READY, "ready"),
            (StreamSendState.RESET_SENT, "reset_sent"),
        ],
    )
    def test_stream_send_state(self, member: StreamSendState, expected_value: str) -> None:
        assert member.value == expected_value

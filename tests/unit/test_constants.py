"""Unit tests for the pywebtransport.constants module."""

from enum import IntEnum

import pytest

from pywebtransport import ErrorCodes
from pywebtransport.constants import (
    DEFAULT_BIND_HOST,
    DEFAULT_BIND_PORT,
    DEFAULT_CLOSE_TIMEOUT,
    DEFAULT_CONGESTION_CONTROL_ALGORITHM,
    DEFAULT_CONNECTION_ATTEMPT_DELAY,
    DEFAULT_CONNECTION_RECEIVE_WINDOW,
    DEFAULT_CONNECTION_SEND_WINDOW,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_DATAGRAM_SEND_BUFFER_SIZE,
    DEFAULT_EARLY_EVENT_TTL,
    DEFAULT_INITIAL_MAX_DATA,
    DEFAULT_INITIAL_MAX_STREAMS_BIDI,
    DEFAULT_INITIAL_MAX_STREAMS_UNI,
    DEFAULT_INITIAL_RTT,
    DEFAULT_KEEP_ALIVE_INTERVAL,
    DEFAULT_MAX_CAPSULE_SIZE,
    DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_CONNECTION_EARLY_EVENTS,
    DEFAULT_MAX_FIELD_SECTION_SIZE,
    DEFAULT_MAX_IDLE_TIMEOUT,
    DEFAULT_MAX_PENDING_DATAGRAMS,
    DEFAULT_MAX_PENDING_STREAMS,
    DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE,
    DEFAULT_MAX_SESSIONS,
    DEFAULT_MAX_SESSION_EARLY_EVENTS,
    DEFAULT_MAX_STREAMS_BIDI,
    DEFAULT_MAX_STREAMS_UNI,
    DEFAULT_MAX_UDP_PAYLOAD_SIZE,
    DEFAULT_MAX_WRITE_BUFFER_SIZE,
    DEFAULT_READ_TIMEOUT,
    DEFAULT_SESSION_RECEIVE_WINDOW,
    DEFAULT_STREAM_CREATE_TIMEOUT,
    DEFAULT_STREAM_RECEIVE_WINDOW,
    H3_MIN_UNIDIRECTIONAL_STREAM_COUNT,
    QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT,
    QUIC_UDP_PAYLOAD_SIZE_LIMIT,
    QUIC_VARINT_LIMIT,
    UDP_IPV4_PAYLOAD_SIZE_LIMIT,
    WT_SESSION_CONNECT_STREAM_COUNT,
    WT_STREAMS_LIMIT,
)


class TestConstantsValues:

    def test_top_level_constants_values(self) -> None:
        assert DEFAULT_BIND_HOST == "::"
        assert DEFAULT_BIND_PORT == 4433
        assert DEFAULT_CLOSE_TIMEOUT == 5.0
        assert DEFAULT_CONGESTION_CONTROL_ALGORITHM == "cubic"
        assert DEFAULT_CONNECTION_ATTEMPT_DELAY == 0.250
        assert DEFAULT_CONNECTION_RECEIVE_WINDOW == 16 * 1024 * 1024
        assert DEFAULT_CONNECTION_SEND_WINDOW == 16 * 1024 * 1024
        assert DEFAULT_CONNECT_TIMEOUT == 30.0
        assert DEFAULT_DATAGRAM_SEND_BUFFER_SIZE == 128 * 1024
        assert DEFAULT_EARLY_EVENT_TTL == 5.0
        assert DEFAULT_INITIAL_MAX_DATA == 4 * 1024 * 1024
        assert DEFAULT_INITIAL_MAX_STREAMS_BIDI == 10
        assert DEFAULT_INITIAL_MAX_STREAMS_UNI == 10
        assert DEFAULT_INITIAL_RTT == 0.333
        assert DEFAULT_KEEP_ALIVE_INTERVAL == 30.0
        assert DEFAULT_MAX_CAPSULE_SIZE == 65536
        assert DEFAULT_MAX_CONNECTIONS == 100
        assert DEFAULT_MAX_CONNECTION_EARLY_EVENTS == 1000
        assert DEFAULT_MAX_FIELD_SECTION_SIZE == 65536
        assert DEFAULT_MAX_IDLE_TIMEOUT == 60.0
        assert DEFAULT_MAX_PENDING_DATAGRAMS == 100
        assert DEFAULT_MAX_PENDING_STREAMS == 10
        assert DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE == 1452
        assert DEFAULT_MAX_SESSIONS == 10
        assert DEFAULT_MAX_SESSION_EARLY_EVENTS == 100
        assert DEFAULT_MAX_STREAMS_BIDI == 100
        assert DEFAULT_MAX_STREAMS_UNI == 100
        assert DEFAULT_MAX_UDP_PAYLOAD_SIZE == 1472
        assert DEFAULT_MAX_WRITE_BUFFER_SIZE == 1024 * 1024
        assert DEFAULT_READ_TIMEOUT == 60.0
        assert DEFAULT_SESSION_RECEIVE_WINDOW == 4 * 1024 * 1024
        assert DEFAULT_STREAM_CREATE_TIMEOUT == 10.0
        assert DEFAULT_STREAM_RECEIVE_WINDOW == 1024 * 1024
        assert H3_MIN_UNIDIRECTIONAL_STREAM_COUNT == 3
        assert QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT == 1200
        assert QUIC_UDP_PAYLOAD_SIZE_LIMIT == 65527
        assert QUIC_VARINT_LIMIT == (1 << 62) - 1
        assert UDP_IPV4_PAYLOAD_SIZE_LIMIT == 65507
        assert WT_SESSION_CONNECT_STREAM_COUNT == 1
        assert WT_STREAMS_LIMIT == 1 << 60


class TestErrorCodes:

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (ErrorCodes.APP_AUTHENTICATION_FAILED, 0x1004),
            (ErrorCodes.APP_CANCELLED, 0x1000),
            (ErrorCodes.APP_CONNECTION_TIMEOUT, 0x1002),
            (ErrorCodes.APP_GENERIC_ERROR, 0x1001),
            (ErrorCodes.APP_INVALID_REQUEST, 0x1007),
            (ErrorCodes.APP_NO_ERROR, 0x0),
            (ErrorCodes.APP_OPERATION_TIMEOUT, 0x1003),
            (ErrorCodes.APP_PERMISSION_DENIED, 0x1005),
            (ErrorCodes.APP_RESOURCE_EXHAUSTED, 0x1006),
            (ErrorCodes.APP_SERVICE_UNAVAILABLE, 0x1008),
            (ErrorCodes.H3_CLOSED_CRITICAL_STREAM, 0x0104),
            (ErrorCodes.H3_CONNECT_ERROR, 0x010F),
            (ErrorCodes.H3_DATAGRAM_ERROR, 0x0033),
            (ErrorCodes.H3_EXCESSIVE_LOAD, 0x0107),
            (ErrorCodes.H3_FRAME_ERROR, 0x0106),
            (ErrorCodes.H3_FRAME_UNEXPECTED, 0x0105),
            (ErrorCodes.H3_GENERAL_PROTOCOL_ERROR, 0x0101),
            (ErrorCodes.H3_ID_ERROR, 0x0108),
            (ErrorCodes.H3_INTERNAL_ERROR, 0x0102),
            (ErrorCodes.H3_MESSAGE_ERROR, 0x010E),
            (ErrorCodes.H3_MISSING_SETTINGS, 0x010A),
            (ErrorCodes.H3_NO_ERROR, 0x0100),
            (ErrorCodes.H3_REQUEST_CANCELLED, 0x010C),
            (ErrorCodes.H3_REQUEST_INCOMPLETE, 0x010D),
            (ErrorCodes.H3_REQUEST_REJECTED, 0x010B),
            (ErrorCodes.H3_SETTINGS_ERROR, 0x0109),
            (ErrorCodes.H3_STREAM_CREATION_ERROR, 0x0103),
            (ErrorCodes.H3_VERSION_FALLBACK, 0x0110),
            (ErrorCodes.LIB_CONNECTION_LIMIT_EXCEEDED, 0x11000002),
            (ErrorCodes.LIB_CONNECTION_STATE_ERROR, 0x11000001),
            (ErrorCodes.LIB_INTERNAL_ERROR, 0x10000001),
            (ErrorCodes.LIB_SESSION_STATE_ERROR, 0x12000001),
            (ErrorCodes.LIB_STREAM_STATE_ERROR, 0x13000001),
            (ErrorCodes.QPACK_DECODER_STREAM_ERROR, 0x0202),
            (ErrorCodes.QPACK_DECOMPRESSION_FAILED, 0x0200),
            (ErrorCodes.QPACK_ENCODER_STREAM_ERROR, 0x0201),
            (ErrorCodes.QUIC_AEAD_LIMIT_REACHED, 0x0F),
            (ErrorCodes.QUIC_APPLICATION_ERROR, 0x0C),
            (ErrorCodes.QUIC_CONNECTION_ID_LIMIT_ERROR, 0x09),
            (ErrorCodes.QUIC_CONNECTION_REFUSED, 0x02),
            (ErrorCodes.QUIC_CRYPTO_BUFFER_EXCEEDED, 0x0D),
            (ErrorCodes.QUIC_CRYPTO_ERROR_FIRST, 0x0100),
            (ErrorCodes.QUIC_CRYPTO_ERROR_LAST, 0x01FF),
            (ErrorCodes.QUIC_FINAL_SIZE_ERROR, 0x06),
            (ErrorCodes.QUIC_FLOW_CONTROL_ERROR, 0x03),
            (ErrorCodes.QUIC_FRAME_ENCODING_ERROR, 0x07),
            (ErrorCodes.QUIC_INTERNAL_ERROR, 0x01),
            (ErrorCodes.QUIC_INVALID_TOKEN, 0x0B),
            (ErrorCodes.QUIC_KEY_UPDATE_ERROR, 0x0E),
            (ErrorCodes.QUIC_NO_ERROR, 0x00),
            (ErrorCodes.QUIC_NO_VIABLE_PATH, 0x10),
            (ErrorCodes.QUIC_PROTOCOL_VIOLATION, 0x0A),
            (ErrorCodes.QUIC_STREAM_LIMIT_ERROR, 0x04),
            (ErrorCodes.QUIC_STREAM_STATE_ERROR, 0x05),
            (ErrorCodes.QUIC_TRANSPORT_PARAMETER_ERROR, 0x08),
            (ErrorCodes.WT_ALPN_ERROR, 0x0817B3DD),
            (ErrorCodes.WT_APPLICATION_ERROR_FIRST, 0x52E4A40FA8DB),
            (ErrorCodes.WT_APPLICATION_ERROR_LAST, 0x52E5AC983162),
            (ErrorCodes.WT_BUFFERED_STREAM_REJECTED, 0x3994BD84),
            (ErrorCodes.WT_FLOW_CONTROL_ERROR, 0x045D4487),
            (ErrorCodes.WT_REQUIREMENTS_NOT_MET, 0x212C0D48),
            (ErrorCodes.WT_SESSION_GONE, 0x170D7B68),
        ],
    )
    def test_error_code_values(self, member: ErrorCodes, expected_value: int) -> None:
        assert member.value == expected_value

    def test_error_codes_is_int_enum(self) -> None:
        assert issubclass(ErrorCodes, IntEnum)

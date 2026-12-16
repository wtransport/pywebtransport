"""Common constants."""

from __future__ import annotations

__all__: list[str] = [
    "DEFAULT_BIND_HOST",
    "DEFAULT_BIND_PORT",
    "DEFAULT_CLOSE_TIMEOUT",
    "DEFAULT_CONGESTION_CONTROL_ALGORITHM",
    "DEFAULT_CONNECTION_ATTEMPT_DELAY",
    "DEFAULT_CONNECTION_RECEIVE_WINDOW",
    "DEFAULT_CONNECTION_SEND_WINDOW",
    "DEFAULT_CONNECT_TIMEOUT",
    "DEFAULT_DATAGRAM_SEND_BUFFER_SIZE",
    "DEFAULT_EARLY_EVENT_TTL",
    "DEFAULT_INITIAL_MAX_DATA",
    "DEFAULT_INITIAL_MAX_STREAMS_BIDI",
    "DEFAULT_INITIAL_MAX_STREAMS_UNI",
    "DEFAULT_INITIAL_RTT",
    "DEFAULT_KEEP_ALIVE_INTERVAL",
    "DEFAULT_MAX_CAPSULE_SIZE",
    "DEFAULT_MAX_CONNECTIONS",
    "DEFAULT_MAX_CONNECTION_EARLY_EVENTS",
    "DEFAULT_MAX_FIELD_SECTION_SIZE",
    "DEFAULT_MAX_IDLE_TIMEOUT",
    "DEFAULT_MAX_PENDING_DATAGRAMS",
    "DEFAULT_MAX_PENDING_STREAMS",
    "DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE",
    "DEFAULT_MAX_SESSIONS",
    "DEFAULT_MAX_SESSION_EARLY_EVENTS",
    "DEFAULT_MAX_STREAMS_BIDI",
    "DEFAULT_MAX_STREAMS_UNI",
    "DEFAULT_MAX_UDP_PAYLOAD_SIZE",
    "DEFAULT_MAX_WRITE_BUFFER_SIZE",
    "DEFAULT_READ_TIMEOUT",
    "DEFAULT_SESSION_RECEIVE_WINDOW",
    "DEFAULT_STREAM_CREATE_TIMEOUT",
    "DEFAULT_STREAM_RECEIVE_WINDOW",
    "ErrorCodes",
    "H3_MIN_UNIDIRECTIONAL_STREAM_COUNT",
    "QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT",
    "QUIC_UDP_PAYLOAD_SIZE_LIMIT",
    "QUIC_VARINT_LIMIT",
    "UDP_IPV4_PAYLOAD_SIZE_LIMIT",
    "WT_SESSION_CONNECT_STREAM_COUNT",
    "WT_STREAMS_LIMIT",
]

from enum import IntEnum
from typing import Final

from pywebtransport import _pywebtransport

DEFAULT_BIND_HOST: Final[str] = _pywebtransport.DEFAULT_BIND_HOST
"""Default value of the ``bind_host`` configuration field."""
DEFAULT_BIND_PORT: Final[int] = _pywebtransport.DEFAULT_BIND_PORT
"""Default value of the ``bind_port`` configuration field."""
DEFAULT_CLOSE_TIMEOUT: Final[float] = _pywebtransport.DEFAULT_CLOSE_TIMEOUT
"""Default value of the ``close_timeout`` configuration field."""
DEFAULT_CONGESTION_CONTROL_ALGORITHM: Final[str] = _pywebtransport.DEFAULT_CONGESTION_CONTROL_ALGORITHM
"""Default value of the ``congestion_control_algorithm`` configuration field."""
DEFAULT_CONNECTION_ATTEMPT_DELAY: Final[float] = _pywebtransport.DEFAULT_CONNECTION_ATTEMPT_DELAY
"""Default value of the ``connection_attempt_delay`` configuration field."""
DEFAULT_CONNECTION_RECEIVE_WINDOW: Final[int] = _pywebtransport.DEFAULT_CONNECTION_RECEIVE_WINDOW
"""Default value of the ``connection_receive_window`` configuration field."""
DEFAULT_CONNECTION_SEND_WINDOW: Final[int] = _pywebtransport.DEFAULT_CONNECTION_SEND_WINDOW
"""Default value of the ``connection_send_window`` configuration field."""
DEFAULT_CONNECT_TIMEOUT: Final[float] = _pywebtransport.DEFAULT_CONNECT_TIMEOUT
"""Default value of the ``connect_timeout`` configuration field."""
DEFAULT_DATAGRAM_SEND_BUFFER_SIZE: Final[int] = _pywebtransport.DEFAULT_DATAGRAM_SEND_BUFFER_SIZE
"""Default value of the ``datagram_send_buffer_size`` configuration field."""
DEFAULT_EARLY_EVENT_TTL: Final[float] = _pywebtransport.DEFAULT_EARLY_EVENT_TTL
"""Default value of the ``early_event_ttl`` configuration field."""
DEFAULT_INITIAL_MAX_DATA: Final[int] = _pywebtransport.DEFAULT_INITIAL_MAX_DATA
"""Default value of the ``initial_max_data`` configuration field."""
DEFAULT_INITIAL_MAX_STREAMS_BIDI: Final[int] = _pywebtransport.DEFAULT_INITIAL_MAX_STREAMS_BIDI
"""Default value of the ``initial_max_streams_bidi`` configuration field."""
DEFAULT_INITIAL_MAX_STREAMS_UNI: Final[int] = _pywebtransport.DEFAULT_INITIAL_MAX_STREAMS_UNI
"""Default value of the ``initial_max_streams_uni`` configuration field."""
DEFAULT_INITIAL_RTT: Final[float] = _pywebtransport.DEFAULT_INITIAL_RTT
"""Default value of the ``initial_rtt`` configuration field."""
DEFAULT_KEEP_ALIVE_INTERVAL: Final[float] = _pywebtransport.DEFAULT_KEEP_ALIVE_INTERVAL
"""Default value of the ``keep_alive_interval`` configuration field."""
DEFAULT_MAX_CAPSULE_SIZE: Final[int] = _pywebtransport.DEFAULT_MAX_CAPSULE_SIZE
"""Default value of the ``max_capsule_size`` configuration field."""
DEFAULT_MAX_CONNECTIONS: Final[int] = _pywebtransport.DEFAULT_MAX_CONNECTIONS
"""Default value of the ``max_connections`` configuration field."""
DEFAULT_MAX_CONNECTION_EARLY_EVENTS: Final[int] = _pywebtransport.DEFAULT_MAX_CONNECTION_EARLY_EVENTS
"""Default value of the ``max_connection_early_events`` configuration field."""
DEFAULT_MAX_FIELD_SECTION_SIZE: Final[int] = _pywebtransport.DEFAULT_MAX_FIELD_SECTION_SIZE
"""Default value of the ``max_field_section_size`` configuration field."""
DEFAULT_MAX_IDLE_TIMEOUT: Final[float] = _pywebtransport.DEFAULT_MAX_IDLE_TIMEOUT
"""Default value of the ``max_idle_timeout`` configuration field."""
DEFAULT_MAX_PENDING_DATAGRAMS: Final[int] = _pywebtransport.DEFAULT_MAX_PENDING_DATAGRAMS
"""Default value of the ``max_pending_datagrams`` configuration field."""
DEFAULT_MAX_PENDING_STREAMS: Final[int] = _pywebtransport.DEFAULT_MAX_PENDING_STREAMS
"""Default value of the ``max_pending_streams`` configuration field."""
DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE: Final[int] = _pywebtransport.DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE
"""Default value of the ``max_send_udp_payload_size`` configuration field."""
DEFAULT_MAX_SESSIONS: Final[int] = _pywebtransport.DEFAULT_MAX_SESSIONS
"""Default value of the ``max_sessions`` configuration field."""
DEFAULT_MAX_SESSION_EARLY_EVENTS: Final[int] = _pywebtransport.DEFAULT_MAX_SESSION_EARLY_EVENTS
"""Default value of the ``max_session_early_events`` configuration field."""
DEFAULT_MAX_STREAMS_BIDI: Final[int] = _pywebtransport.DEFAULT_MAX_STREAMS_BIDI
"""Default value of the ``max_streams_bidi`` configuration field."""
DEFAULT_MAX_STREAMS_UNI: Final[int] = _pywebtransport.DEFAULT_MAX_STREAMS_UNI
"""Default value of the ``max_streams_uni`` configuration field."""
DEFAULT_MAX_UDP_PAYLOAD_SIZE: Final[int] = _pywebtransport.DEFAULT_MAX_UDP_PAYLOAD_SIZE
"""Default value of the ``max_udp_payload_size`` configuration field."""
DEFAULT_MAX_WRITE_BUFFER_SIZE: Final[int] = _pywebtransport.DEFAULT_MAX_WRITE_BUFFER_SIZE
"""Default value of the ``max_write_buffer_size`` configuration field."""
DEFAULT_READ_TIMEOUT: Final[float] = _pywebtransport.DEFAULT_READ_TIMEOUT
"""Default value of the ``read_timeout`` configuration field."""
DEFAULT_SESSION_RECEIVE_WINDOW: Final[int] = _pywebtransport.DEFAULT_SESSION_RECEIVE_WINDOW
"""Default value of the ``session_receive_window`` configuration field."""
DEFAULT_STREAM_CREATE_TIMEOUT: Final[float] = _pywebtransport.DEFAULT_STREAM_CREATE_TIMEOUT
"""Default value of the ``stream_create_timeout`` configuration field."""
DEFAULT_STREAM_RECEIVE_WINDOW: Final[int] = _pywebtransport.DEFAULT_STREAM_RECEIVE_WINDOW
"""Default value of the ``stream_receive_window`` configuration field."""
H3_MIN_UNIDIRECTIONAL_STREAM_COUNT: Final[int] = _pywebtransport.H3_MIN_UNIDIRECTIONAL_STREAM_COUNT
"""HTTP/3 minimum number of unidirectional streams allowed to the peer."""
QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT: Final[int] = _pywebtransport.QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT
"""QUIC smallest permitted maximum UDP payload size."""
QUIC_UDP_PAYLOAD_SIZE_LIMIT: Final[int] = _pywebtransport.QUIC_UDP_PAYLOAD_SIZE_LIMIT
"""QUIC largest permitted UDP payload size."""
QUIC_VARINT_LIMIT: Final[int] = _pywebtransport.QUIC_VARINT_LIMIT
"""QUIC largest value of a variable-length integer."""
UDP_IPV4_PAYLOAD_SIZE_LIMIT: Final[int] = _pywebtransport.UDP_IPV4_PAYLOAD_SIZE_LIMIT
"""UDP largest payload size over IPv4."""
WT_SESSION_CONNECT_STREAM_COUNT: Final[int] = _pywebtransport.WT_SESSION_CONNECT_STREAM_COUNT
"""WebTransport number of ``CONNECT`` streams per session."""
WT_STREAMS_LIMIT: Final[int] = _pywebtransport.WT_STREAMS_LIMIT
"""WebTransport largest permitted stream limit."""


class ErrorCodes(IntEnum):
    """Enumeration of error codes."""

    APP_AUTHENTICATION_FAILED = _pywebtransport.ERR_APP_AUTHENTICATION_FAILED
    APP_CANCELLED = _pywebtransport.ERR_APP_CANCELLED
    APP_CONNECTION_TIMEOUT = _pywebtransport.ERR_APP_CONNECTION_TIMEOUT
    APP_GENERIC_ERROR = _pywebtransport.ERR_APP_GENERIC_ERROR
    APP_INVALID_REQUEST = _pywebtransport.ERR_APP_INVALID_REQUEST
    APP_NO_ERROR = _pywebtransport.ERR_APP_NO_ERROR
    APP_OPERATION_TIMEOUT = _pywebtransport.ERR_APP_OPERATION_TIMEOUT
    APP_PERMISSION_DENIED = _pywebtransport.ERR_APP_PERMISSION_DENIED
    APP_RESOURCE_EXHAUSTED = _pywebtransport.ERR_APP_RESOURCE_EXHAUSTED
    APP_SERVICE_UNAVAILABLE = _pywebtransport.ERR_APP_SERVICE_UNAVAILABLE
    H3_CLOSED_CRITICAL_STREAM = _pywebtransport.ERR_H3_CLOSED_CRITICAL_STREAM
    H3_CONNECT_ERROR = _pywebtransport.ERR_H3_CONNECT_ERROR
    H3_DATAGRAM_ERROR = _pywebtransport.ERR_H3_DATAGRAM_ERROR
    H3_EXCESSIVE_LOAD = _pywebtransport.ERR_H3_EXCESSIVE_LOAD
    H3_FRAME_ERROR = _pywebtransport.ERR_H3_FRAME_ERROR
    H3_FRAME_UNEXPECTED = _pywebtransport.ERR_H3_FRAME_UNEXPECTED
    H3_GENERAL_PROTOCOL_ERROR = _pywebtransport.ERR_H3_GENERAL_PROTOCOL_ERROR
    H3_ID_ERROR = _pywebtransport.ERR_H3_ID_ERROR
    H3_INTERNAL_ERROR = _pywebtransport.ERR_H3_INTERNAL_ERROR
    H3_MESSAGE_ERROR = _pywebtransport.ERR_H3_MESSAGE_ERROR
    H3_MISSING_SETTINGS = _pywebtransport.ERR_H3_MISSING_SETTINGS
    H3_NO_ERROR = _pywebtransport.ERR_H3_NO_ERROR
    H3_REQUEST_CANCELLED = _pywebtransport.ERR_H3_REQUEST_CANCELLED
    H3_REQUEST_INCOMPLETE = _pywebtransport.ERR_H3_REQUEST_INCOMPLETE
    H3_REQUEST_REJECTED = _pywebtransport.ERR_H3_REQUEST_REJECTED
    H3_SETTINGS_ERROR = _pywebtransport.ERR_H3_SETTINGS_ERROR
    H3_STREAM_CREATION_ERROR = _pywebtransport.ERR_H3_STREAM_CREATION_ERROR
    H3_VERSION_FALLBACK = _pywebtransport.ERR_H3_VERSION_FALLBACK
    LIB_CONNECTION_LIMIT_EXCEEDED = _pywebtransport.ERR_LIB_CONNECTION_LIMIT_EXCEEDED
    LIB_CONNECTION_STATE_ERROR = _pywebtransport.ERR_LIB_CONNECTION_STATE_ERROR
    LIB_INTERNAL_ERROR = _pywebtransport.ERR_LIB_INTERNAL_ERROR
    LIB_SESSION_STATE_ERROR = _pywebtransport.ERR_LIB_SESSION_STATE_ERROR
    LIB_STREAM_STATE_ERROR = _pywebtransport.ERR_LIB_STREAM_STATE_ERROR
    QPACK_DECODER_STREAM_ERROR = _pywebtransport.ERR_QPACK_DECODER_STREAM_ERROR
    QPACK_DECOMPRESSION_FAILED = _pywebtransport.ERR_QPACK_DECOMPRESSION_FAILED
    QPACK_ENCODER_STREAM_ERROR = _pywebtransport.ERR_QPACK_ENCODER_STREAM_ERROR
    QUIC_AEAD_LIMIT_REACHED = _pywebtransport.ERR_QUIC_AEAD_LIMIT_REACHED
    QUIC_APPLICATION_ERROR = _pywebtransport.ERR_QUIC_APPLICATION_ERROR
    QUIC_CONNECTION_ID_LIMIT_ERROR = _pywebtransport.ERR_QUIC_CONNECTION_ID_LIMIT_ERROR
    QUIC_CONNECTION_REFUSED = _pywebtransport.ERR_QUIC_CONNECTION_REFUSED
    QUIC_CRYPTO_BUFFER_EXCEEDED = _pywebtransport.ERR_QUIC_CRYPTO_BUFFER_EXCEEDED
    QUIC_CRYPTO_ERROR_FIRST = _pywebtransport.ERR_QUIC_CRYPTO_ERROR_FIRST
    QUIC_CRYPTO_ERROR_LAST = _pywebtransport.ERR_QUIC_CRYPTO_ERROR_LAST
    QUIC_FINAL_SIZE_ERROR = _pywebtransport.ERR_QUIC_FINAL_SIZE_ERROR
    QUIC_FLOW_CONTROL_ERROR = _pywebtransport.ERR_QUIC_FLOW_CONTROL_ERROR
    QUIC_FRAME_ENCODING_ERROR = _pywebtransport.ERR_QUIC_FRAME_ENCODING_ERROR
    QUIC_INTERNAL_ERROR = _pywebtransport.ERR_QUIC_INTERNAL_ERROR
    QUIC_INVALID_TOKEN = _pywebtransport.ERR_QUIC_INVALID_TOKEN
    QUIC_KEY_UPDATE_ERROR = _pywebtransport.ERR_QUIC_KEY_UPDATE_ERROR
    QUIC_NO_ERROR = _pywebtransport.ERR_QUIC_NO_ERROR
    QUIC_NO_VIABLE_PATH = _pywebtransport.ERR_QUIC_NO_VIABLE_PATH
    QUIC_PROTOCOL_VIOLATION = _pywebtransport.ERR_QUIC_PROTOCOL_VIOLATION
    QUIC_STREAM_LIMIT_ERROR = _pywebtransport.ERR_QUIC_STREAM_LIMIT_ERROR
    QUIC_STREAM_STATE_ERROR = _pywebtransport.ERR_QUIC_STREAM_STATE_ERROR
    QUIC_TRANSPORT_PARAMETER_ERROR = _pywebtransport.ERR_QUIC_TRANSPORT_PARAMETER_ERROR
    WT_ALPN_ERROR = _pywebtransport.ERR_WT_ALPN_ERROR
    WT_APPLICATION_ERROR_FIRST = _pywebtransport.ERR_WT_APPLICATION_ERROR_FIRST
    WT_APPLICATION_ERROR_LAST = _pywebtransport.ERR_WT_APPLICATION_ERROR_LAST
    WT_BUFFERED_STREAM_REJECTED = _pywebtransport.ERR_WT_BUFFERED_STREAM_REJECTED
    WT_FLOW_CONTROL_ERROR = _pywebtransport.ERR_WT_FLOW_CONTROL_ERROR
    WT_REQUIREMENTS_NOT_MET = _pywebtransport.ERR_WT_REQUIREMENTS_NOT_MET
    WT_SESSION_GONE = _pywebtransport.ERR_WT_SESSION_GONE

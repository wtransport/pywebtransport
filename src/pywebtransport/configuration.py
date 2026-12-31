"""Common configuration."""

from __future__ import annotations

__all__: list[str] = ["ClientConfiguration", "ServerConfiguration"]

import ssl
from abc import ABC
from dataclasses import dataclass
from typing import Final

from pywebtransport._pywebtransport import (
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
    DEFAULT_SESSION_RECEIVE_WINDOW,
    DEFAULT_STREAM_CREATE_TIMEOUT,
    DEFAULT_STREAM_RECEIVE_WINDOW,
    H3_MIN_STREAM_DATA_UNI_LIMIT,
    H3_MIN_UNIDIRECTIONAL_STREAM_COUNT,
    QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT,
    QUIC_UDP_PAYLOAD_SIZE_LIMIT,
    QUIC_VARINT_LIMIT,
    UDP_IPV4_PAYLOAD_SIZE_LIMIT,
    WT_SESSION_CONNECT_STREAM_COUNT,
    WT_STREAMS_LIMIT,
)
from pywebtransport.types import Headers

_CONGESTION_CONTROL_ALGORITHMS: Final[tuple[str, ...]] = ("bbr", "cubic", "reno")
_H3_FIELD_SECTION_SIZE_LIMIT: Final[int] = 16 * 1024 * 1024
_HAPPY_EYEBALLS_MAX_CONNECTION_ATTEMPT_DELAY: Final[float] = 2.0
_HAPPY_EYEBALLS_MIN_CONNECTION_ATTEMPT_DELAY: Final[float] = 0.100
_SHA256_DIGEST_SIZE: Final[int] = 32


@dataclass(frozen=True, kw_only=True, slots=True)
class _BaseConfiguration(ABC):

    close_timeout: float = DEFAULT_CLOSE_TIMEOUT
    congestion_control_algorithm: str = DEFAULT_CONGESTION_CONTROL_ALGORITHM
    connection_receive_window: int = DEFAULT_CONNECTION_RECEIVE_WINDOW
    connection_send_window: int = DEFAULT_CONNECTION_SEND_WINDOW
    datagram_send_buffer_size: int = DEFAULT_DATAGRAM_SEND_BUFFER_SIZE
    initial_max_data: int = DEFAULT_INITIAL_MAX_DATA
    initial_max_streams_bidi: int = DEFAULT_INITIAL_MAX_STREAMS_BIDI
    initial_max_streams_uni: int = DEFAULT_INITIAL_MAX_STREAMS_UNI
    initial_rtt: float = DEFAULT_INITIAL_RTT
    max_capsule_size: int = DEFAULT_MAX_CAPSULE_SIZE
    max_connections: int = DEFAULT_MAX_CONNECTIONS
    max_field_section_size: int = DEFAULT_MAX_FIELD_SECTION_SIZE
    max_idle_timeout: float = DEFAULT_MAX_IDLE_TIMEOUT
    max_pending_datagrams: int = DEFAULT_MAX_PENDING_DATAGRAMS
    max_pending_streams: int = DEFAULT_MAX_PENDING_STREAMS
    max_send_udp_payload_size: int = DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE
    max_sessions: int = DEFAULT_MAX_SESSIONS
    max_streams_bidi: int = DEFAULT_MAX_STREAMS_BIDI
    max_streams_uni: int = DEFAULT_MAX_STREAMS_UNI
    max_udp_payload_size: int = DEFAULT_MAX_UDP_PAYLOAD_SIZE
    pending_datagram_ttl: float | None = None
    session_receive_window: int = DEFAULT_SESSION_RECEIVE_WINDOW
    stream_create_timeout: float = DEFAULT_STREAM_CREATE_TIMEOUT
    stream_receive_window: int = DEFAULT_STREAM_RECEIVE_WINDOW

    def __post_init__(self) -> None:
        """Validate the configuration after initialization."""
        self._validate()

    def _validate(self) -> None:
        if not isinstance(self.close_timeout, (int, float)) or isinstance(self.close_timeout, bool):
            raise TypeError("configuration_close_timeout validate invalid")
        if not (0.001 <= self.close_timeout <= QUIC_VARINT_LIMIT // 1000):
            raise ValueError("configuration_close_timeout validate invalid")

        if not isinstance(self.congestion_control_algorithm, str):
            raise TypeError("configuration_congestion_control_algorithm validate invalid")
        if self.congestion_control_algorithm not in _CONGESTION_CONTROL_ALGORITHMS:
            raise ValueError("configuration_congestion_control_algorithm validate invalid")

        if not isinstance(self.connection_receive_window, int) or isinstance(self.connection_receive_window, bool):
            raise TypeError("configuration_connection_receive_window validate invalid")
        if self.connection_receive_window <= 0 or self.connection_receive_window > QUIC_VARINT_LIMIT:
            raise ValueError("configuration_connection_receive_window validate invalid")

        if not isinstance(self.connection_send_window, int) or isinstance(self.connection_send_window, bool):
            raise TypeError("configuration_connection_send_window validate invalid")
        if self.connection_send_window <= 0:
            raise ValueError("configuration_connection_send_window validate invalid")

        if not isinstance(self.datagram_send_buffer_size, int) or isinstance(self.datagram_send_buffer_size, bool):
            raise TypeError("configuration_datagram_send_buffer_size validate invalid")
        if self.datagram_send_buffer_size <= 0:
            raise ValueError("configuration_datagram_send_buffer_size validate invalid")

        if not isinstance(self.initial_max_data, int) or isinstance(self.initial_max_data, bool):
            raise TypeError("configuration_initial_max_data validate invalid")
        if self.initial_max_data < 0 or self.initial_max_data > QUIC_VARINT_LIMIT:
            raise ValueError("configuration_initial_max_data validate invalid")

        if not isinstance(self.initial_max_streams_bidi, int) or isinstance(self.initial_max_streams_bidi, bool):
            raise TypeError("configuration_initial_max_streams_bidi validate invalid")
        if self.initial_max_streams_bidi < 0 or self.initial_max_streams_bidi > WT_STREAMS_LIMIT:
            raise ValueError("configuration_initial_max_streams_bidi validate invalid")

        if not isinstance(self.initial_max_streams_uni, int) or isinstance(self.initial_max_streams_uni, bool):
            raise TypeError("configuration_initial_max_streams_uni validate invalid")
        if self.initial_max_streams_uni < 0 or self.initial_max_streams_uni > WT_STREAMS_LIMIT:
            raise ValueError("configuration_initial_max_streams_uni validate invalid")

        if not isinstance(self.initial_rtt, (int, float)) or isinstance(self.initial_rtt, bool):
            raise TypeError("configuration_initial_rtt validate invalid")
        if not (0.001 <= self.initial_rtt <= QUIC_VARINT_LIMIT // 1000):
            raise ValueError("configuration_initial_rtt validate invalid")

        if not isinstance(self.max_capsule_size, int) or isinstance(self.max_capsule_size, bool):
            raise TypeError("configuration_max_capsule_size validate invalid")
        if self.max_capsule_size <= 0:
            raise ValueError("configuration_max_capsule_size validate invalid")

        if not isinstance(self.max_connections, int) or isinstance(self.max_connections, bool):
            raise TypeError("configuration_max_connections validate invalid")
        if self.max_connections <= 0:
            raise ValueError("configuration_max_connections validate invalid")

        if not isinstance(self.max_field_section_size, int) or isinstance(self.max_field_section_size, bool):
            raise TypeError("configuration_max_field_section_size validate invalid")
        if self.max_field_section_size <= 0 or self.max_field_section_size > _H3_FIELD_SECTION_SIZE_LIMIT:
            raise ValueError("configuration_max_field_section_size validate invalid")

        if not isinstance(self.max_idle_timeout, (int, float)) or isinstance(self.max_idle_timeout, bool):
            raise TypeError("configuration_max_idle_timeout validate invalid")
        if not (0.001 <= self.max_idle_timeout <= QUIC_VARINT_LIMIT // 1000):
            raise ValueError("configuration_max_idle_timeout validate invalid")

        if not isinstance(self.max_pending_datagrams, int) or isinstance(self.max_pending_datagrams, bool):
            raise TypeError("configuration_max_pending_datagrams validate invalid")
        if self.max_pending_datagrams <= 0:
            raise ValueError("configuration_max_pending_datagrams validate invalid")

        if not isinstance(self.max_pending_streams, int) or isinstance(self.max_pending_streams, bool):
            raise TypeError("configuration_max_pending_streams validate invalid")
        if self.max_pending_streams <= 0:
            raise ValueError("configuration_max_pending_streams validate invalid")

        if not isinstance(self.max_send_udp_payload_size, int) or isinstance(self.max_send_udp_payload_size, bool):
            raise TypeError("configuration_max_send_udp_payload_size validate invalid")
        if (
            self.max_send_udp_payload_size < QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT
            or self.max_send_udp_payload_size > UDP_IPV4_PAYLOAD_SIZE_LIMIT
        ):
            raise ValueError("configuration_max_send_udp_payload_size validate invalid")

        if not isinstance(self.max_sessions, int) or isinstance(self.max_sessions, bool):
            raise TypeError("configuration_max_sessions validate invalid")
        if self.max_sessions <= 0:
            raise ValueError("configuration_max_sessions validate invalid")

        if not isinstance(self.max_streams_bidi, int) or isinstance(self.max_streams_bidi, bool):
            raise TypeError("configuration_max_streams_bidi validate invalid")
        if self.max_streams_bidi < WT_SESSION_CONNECT_STREAM_COUNT or self.max_streams_bidi > WT_STREAMS_LIMIT:
            raise ValueError("configuration_max_streams_bidi validate invalid")

        if not isinstance(self.max_streams_uni, int) or isinstance(self.max_streams_uni, bool):
            raise TypeError("configuration_max_streams_uni validate invalid")
        if self.max_streams_uni < H3_MIN_UNIDIRECTIONAL_STREAM_COUNT or self.max_streams_uni > WT_STREAMS_LIMIT:
            raise ValueError("configuration_max_streams_uni validate invalid")

        if not isinstance(self.max_udp_payload_size, int) or isinstance(self.max_udp_payload_size, bool):
            raise TypeError("configuration_max_udp_payload_size validate invalid")
        if (
            self.max_udp_payload_size < QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT
            or self.max_udp_payload_size > QUIC_UDP_PAYLOAD_SIZE_LIMIT
        ):
            raise ValueError("configuration_max_udp_payload_size validate invalid")

        if self.pending_datagram_ttl is not None:
            if not isinstance(self.pending_datagram_ttl, (int, float)) or isinstance(self.pending_datagram_ttl, bool):
                raise TypeError("configuration_pending_datagram_ttl validate invalid")
            if not (0.001 <= self.pending_datagram_ttl <= QUIC_VARINT_LIMIT // 1000):
                raise ValueError("configuration_pending_datagram_ttl validate invalid")

        if not isinstance(self.session_receive_window, int) or isinstance(self.session_receive_window, bool):
            raise TypeError("configuration_session_receive_window validate invalid")
        if self.session_receive_window <= 0 or self.session_receive_window > QUIC_VARINT_LIMIT:
            raise ValueError("configuration_session_receive_window validate invalid")

        if not isinstance(self.stream_create_timeout, (int, float)) or isinstance(self.stream_create_timeout, bool):
            raise TypeError("configuration_stream_create_timeout validate invalid")
        if not (self.stream_create_timeout > 0):
            raise ValueError("configuration_stream_create_timeout validate invalid")

        if not isinstance(self.stream_receive_window, int) or isinstance(self.stream_receive_window, bool):
            raise TypeError("configuration_stream_receive_window validate invalid")
        if self.stream_receive_window < H3_MIN_STREAM_DATA_UNI_LIMIT or self.stream_receive_window > QUIC_VARINT_LIMIT:
            raise ValueError("configuration_stream_receive_window validate invalid")


@dataclass(frozen=True, kw_only=True, slots=True)
class ClientConfiguration(_BaseConfiguration):
    """Encapsulate client configuration."""

    cafile: str | None = None
    certfile: str | None = None
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT
    connection_attempt_delay: float = DEFAULT_CONNECTION_ATTEMPT_DELAY
    headers: Headers | tuple[tuple[str | bytes, str | bytes], ...] = ()
    keep_alive_interval: float | None = DEFAULT_KEEP_ALIVE_INTERVAL
    keyfile: str | None = None
    server_certificate_hashes: list[bytes] | tuple[bytes, ...] | None = None
    verify_mode: ssl.VerifyMode = ssl.CERT_REQUIRED
    wt_available_protocols: list[str] | tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        """Validate the configuration after initialization."""
        super(ClientConfiguration, self).__post_init__()

        if isinstance(self.headers, dict):
            object.__setattr__(self, "headers", tuple(self.headers.items()))
        else:
            object.__setattr__(self, "headers", tuple(self.headers))

        if self.server_certificate_hashes is not None:
            object.__setattr__(self, "server_certificate_hashes", tuple(self.server_certificate_hashes))

        if self.wt_available_protocols is not None:
            object.__setattr__(self, "wt_available_protocols", tuple(self.wt_available_protocols))

    def _validate(self) -> None:
        super(ClientConfiguration, self)._validate()

        if self.cafile is not None and not isinstance(self.cafile, str):
            raise TypeError("configuration_cafile validate invalid")

        if self.certfile is not None and not isinstance(self.certfile, str):
            raise TypeError("configuration_certfile validate invalid")
        if self.keyfile is not None and self.certfile is None:
            raise ValueError("configuration_certfile validate invalid")

        if not isinstance(self.connect_timeout, (int, float)) or isinstance(self.connect_timeout, bool):
            raise TypeError("configuration_connect_timeout validate invalid")
        if not (self.connect_timeout > 0):
            raise ValueError("configuration_connect_timeout validate invalid")

        if not isinstance(self.connection_attempt_delay, (int, float)) or isinstance(
            self.connection_attempt_delay, bool
        ):
            raise TypeError("configuration_connection_attempt_delay validate invalid")
        if not (
            _HAPPY_EYEBALLS_MIN_CONNECTION_ATTEMPT_DELAY
            <= self.connection_attempt_delay
            <= _HAPPY_EYEBALLS_MAX_CONNECTION_ATTEMPT_DELAY
        ):
            raise ValueError("configuration_connection_attempt_delay validate invalid")

        if not isinstance(self.headers, (dict, list, tuple)):
            raise TypeError("configuration_headers validate invalid")
        items = self.headers.items() if isinstance(self.headers, dict) else self.headers
        if not all(isinstance(item, tuple) and all(isinstance(part, (str, bytes)) for part in item) for item in items):
            raise TypeError("configuration_headers validate invalid")
        if any(len(item) != 2 for item in items):
            raise ValueError("configuration_headers validate invalid")

        if self.keep_alive_interval is not None:
            if not isinstance(self.keep_alive_interval, (int, float)) or isinstance(self.keep_alive_interval, bool):
                raise TypeError("configuration_keep_alive_interval validate invalid")
            if not (0.001 <= self.keep_alive_interval <= QUIC_VARINT_LIMIT // 1000):
                raise ValueError("configuration_keep_alive_interval validate invalid")

        if self.keyfile is not None and not isinstance(self.keyfile, str):
            raise TypeError("configuration_keyfile validate invalid")
        if self.certfile is not None and self.keyfile is None:
            raise ValueError("configuration_keyfile validate invalid")

        if self.server_certificate_hashes is not None:
            if not isinstance(self.server_certificate_hashes, (list, tuple)):
                raise TypeError("configuration_server_certificate_hashes validate invalid")
            if not all(isinstance(certificate_hash, bytes) for certificate_hash in self.server_certificate_hashes):
                raise TypeError("configuration_server_certificate_hashes validate invalid")
            if (
                not self.server_certificate_hashes
                or any(
                    len(certificate_hash) != _SHA256_DIGEST_SIZE for certificate_hash in self.server_certificate_hashes
                )
                or self.cafile is not None
            ):
                raise ValueError("configuration_server_certificate_hashes validate invalid")

        if not isinstance(self.verify_mode, ssl.VerifyMode):
            raise TypeError("configuration_verify_mode validate invalid")

        if self.wt_available_protocols is not None:
            if not isinstance(self.wt_available_protocols, (list, tuple)):
                raise TypeError("configuration_wt_available_protocols validate invalid")
            if not all(isinstance(protocol, str) for protocol in self.wt_available_protocols):
                raise TypeError("configuration_wt_available_protocols validate invalid")


@dataclass(frozen=True, kw_only=True, slots=True)
class ServerConfiguration(_BaseConfiguration):
    """Encapsulate server configuration."""

    bind_host: str = DEFAULT_BIND_HOST
    bind_port: int = DEFAULT_BIND_PORT
    cafile: str | None = None
    certfile: str
    early_event_ttl: float = DEFAULT_EARLY_EVENT_TTL
    keyfile: str
    max_connection_early_events: int = DEFAULT_MAX_CONNECTION_EARLY_EVENTS
    max_session_early_events: int = DEFAULT_MAX_SESSION_EARLY_EVENTS
    verify_mode: ssl.VerifyMode = ssl.CERT_NONE

    def _validate(self) -> None:
        super(ServerConfiguration, self)._validate()

        if not isinstance(self.bind_host, str):
            raise TypeError("configuration_bind_host validate invalid")
        if not self.bind_host:
            raise ValueError("configuration_bind_host validate invalid")

        if not isinstance(self.bind_port, int) or isinstance(self.bind_port, bool):
            raise TypeError("configuration_bind_port validate invalid")
        if self.bind_port < 0 or self.bind_port > 65535:
            raise ValueError("configuration_bind_port validate invalid")

        if self.cafile is not None and not isinstance(self.cafile, str):
            raise TypeError("configuration_cafile validate invalid")
        if self.verify_mode in (ssl.CERT_OPTIONAL, ssl.CERT_REQUIRED) and not self.cafile:
            raise ValueError("configuration_cafile validate invalid")

        if not isinstance(self.certfile, str):
            raise TypeError("configuration_certfile validate invalid")
        if not self.certfile:
            raise ValueError("configuration_certfile validate invalid")

        if not isinstance(self.early_event_ttl, (int, float)) or isinstance(self.early_event_ttl, bool):
            raise TypeError("configuration_early_event_ttl validate invalid")
        if not (0.001 <= self.early_event_ttl <= QUIC_VARINT_LIMIT // 1000):
            raise ValueError("configuration_early_event_ttl validate invalid")

        if not isinstance(self.keyfile, str):
            raise TypeError("configuration_keyfile validate invalid")
        if not self.keyfile:
            raise ValueError("configuration_keyfile validate invalid")

        if not isinstance(self.max_connection_early_events, int) or isinstance(self.max_connection_early_events, bool):
            raise TypeError("configuration_max_connection_early_events validate invalid")
        if self.max_connection_early_events <= 0:
            raise ValueError("configuration_max_connection_early_events validate invalid")

        if not isinstance(self.max_session_early_events, int) or isinstance(self.max_session_early_events, bool):
            raise TypeError("configuration_max_session_early_events validate invalid")
        if self.max_session_early_events <= 0:
            raise ValueError("configuration_max_session_early_events validate invalid")

        if not isinstance(self.verify_mode, ssl.VerifyMode):
            raise TypeError("configuration_verify_mode validate invalid")

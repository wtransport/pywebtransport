"""Type stubs for the PyWebTransport extension."""

from __future__ import annotations

from typing import Any, Self, final

from pywebtransport.configuration import ClientConfiguration, ServerConfiguration

ABI_VERSION: int

DEFAULT_BIND_HOST: str
DEFAULT_BIND_PORT: int
DEFAULT_CLOSE_TIMEOUT: float
DEFAULT_CONGESTION_CONTROL_ALGORITHM: str
DEFAULT_CONNECTION_ATTEMPT_DELAY: float
DEFAULT_CONNECTION_RECEIVE_WINDOW: int
DEFAULT_CONNECTION_SEND_WINDOW: int
DEFAULT_CONNECT_TIMEOUT: float
DEFAULT_DATAGRAM_SEND_BUFFER_SIZE: int
DEFAULT_EARLY_EVENT_TTL: float
DEFAULT_INITIAL_MAX_DATA: int
DEFAULT_INITIAL_MAX_STREAMS_BIDI: int
DEFAULT_INITIAL_MAX_STREAMS_UNI: int
DEFAULT_INITIAL_RTT: float
DEFAULT_KEEP_ALIVE_INTERVAL: float
DEFAULT_MAX_CAPSULE_SIZE: int
DEFAULT_MAX_CONNECTIONS: int
DEFAULT_MAX_CONNECTION_EARLY_EVENTS: int
DEFAULT_MAX_FIELD_SECTION_SIZE: int
DEFAULT_MAX_IDLE_TIMEOUT: float
DEFAULT_MAX_PENDING_DATAGRAMS: int
DEFAULT_MAX_PENDING_STREAMS: int
DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE: int
DEFAULT_MAX_SESSIONS: int
DEFAULT_MAX_SESSION_EARLY_EVENTS: int
DEFAULT_MAX_STREAMS_BIDI: int
DEFAULT_MAX_STREAMS_UNI: int
DEFAULT_MAX_UDP_PAYLOAD_SIZE: int
DEFAULT_SESSION_RECEIVE_WINDOW: int
DEFAULT_STREAM_CREATE_TIMEOUT: float
DEFAULT_STREAM_RECEIVE_WINDOW: int
ERR_H3_CLOSED_CRITICAL_STREAM: int
ERR_H3_CONNECT_ERROR: int
ERR_H3_DATAGRAM_ERROR: int
ERR_H3_EXCESSIVE_LOAD: int
ERR_H3_FRAME_ERROR: int
ERR_H3_FRAME_UNEXPECTED: int
ERR_H3_GENERAL_PROTOCOL_ERROR: int
ERR_H3_ID_ERROR: int
ERR_H3_INTERNAL_ERROR: int
ERR_H3_MESSAGE_ERROR: int
ERR_H3_MISSING_SETTINGS: int
ERR_H3_NO_ERROR: int
ERR_H3_REQUEST_CANCELLED: int
ERR_H3_REQUEST_INCOMPLETE: int
ERR_H3_REQUEST_REJECTED: int
ERR_H3_SETTINGS_ERROR: int
ERR_H3_STREAM_CREATION_ERROR: int
ERR_H3_VERSION_FALLBACK: int
ERR_QPACK_DECODER_STREAM_ERROR: int
ERR_QPACK_DECOMPRESSION_FAILED: int
ERR_QPACK_ENCODER_STREAM_ERROR: int
ERR_QUIC_AEAD_LIMIT_REACHED: int
ERR_QUIC_APPLICATION_ERROR: int
ERR_QUIC_CONNECTION_ID_LIMIT_ERROR: int
ERR_QUIC_CONNECTION_REFUSED: int
ERR_QUIC_CRYPTO_BUFFER_EXCEEDED: int
ERR_QUIC_CRYPTO_ERROR_FIRST: int
ERR_QUIC_CRYPTO_ERROR_LAST: int
ERR_QUIC_FINAL_SIZE_ERROR: int
ERR_QUIC_FLOW_CONTROL_ERROR: int
ERR_QUIC_FRAME_ENCODING_ERROR: int
ERR_QUIC_INTERNAL_ERROR: int
ERR_QUIC_INVALID_TOKEN: int
ERR_QUIC_KEY_UPDATE_ERROR: int
ERR_QUIC_NO_ERROR: int
ERR_QUIC_NO_VIABLE_PATH: int
ERR_QUIC_PROTOCOL_VIOLATION: int
ERR_QUIC_STREAM_LIMIT_ERROR: int
ERR_QUIC_STREAM_STATE_ERROR: int
ERR_QUIC_TRANSPORT_PARAMETER_ERROR: int
ERR_WT_ALPN_ERROR: int
ERR_WT_APPLICATION_ERROR_FIRST: int
ERR_WT_APPLICATION_ERROR_LAST: int
ERR_WT_BUFFERED_STREAM_REJECTED: int
ERR_WT_FLOW_CONTROL_ERROR: int
ERR_WT_REQUIREMENTS_NOT_MET: int
ERR_WT_SESSION_GONE: int
H3_MIN_STREAM_DATA_UNI_LIMIT: int
H3_MIN_UNIDIRECTIONAL_STREAM_COUNT: int
QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT: int
QUIC_UDP_PAYLOAD_SIZE_LIMIT: int
QUIC_VARINT_LIMIT: int
UDP_IPV4_PAYLOAD_SIZE_LIMIT: int
WT_SESSION_CONNECT_STREAM_COUNT: int
WT_STREAMS_LIMIT: int

@final
class Endpoint:
    def __new__(
        cls, *, configuration: ClientConfiguration | ServerConfiguration, is_client: bool, waker: Waker
    ) -> Self: ...
    @property
    def local_addresses(self) -> list[tuple[str, int] | tuple[str, int, int, int]]: ...
    def cancel_create_connection_command(self, *, command_id: int) -> None: ...
    def close(self) -> None: ...
    def create_connection(
        self,
        *,
        command_id: int,
        authority: str,
        remote_addresses: list[tuple[str, int] | tuple[str, int, int, int]],
        server_name: str,
    ) -> None: ...
    def handle_protocol_event(self, *, handle: int, command_id: int | None, event: tuple[int, Any]) -> None: ...
    def poll_runtime_events(self) -> list[tuple[int, Any]]: ...
    @staticmethod
    def validate_protocol_event(*, event: tuple[int, Any]) -> None: ...

@final
class Waker:
    def __new__(cls, *, fd: int) -> Self: ...
    def clear(self) -> None: ...

def generate_certificate(
    *, host: str, cafile: str, certfile: str, keyfile: str, is_client: bool, validity_days: int
) -> None: ...
def initialize_tracing() -> None: ...

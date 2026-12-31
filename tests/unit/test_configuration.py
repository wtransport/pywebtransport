"""Unit tests for the pywebtransport.configuration module."""

import dataclasses
import math
import ssl
from typing import Any

import pytest

from pywebtransport import ClientConfiguration, Headers, ServerConfiguration
from pywebtransport._pywebtransport import (
    DEFAULT_CONNECTION_ATTEMPT_DELAY,
    DEFAULT_CONNECTION_RECEIVE_WINDOW,
    DEFAULT_CONNECTION_SEND_WINDOW,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_INITIAL_MAX_DATA,
    DEFAULT_INITIAL_RTT,
    DEFAULT_KEEP_ALIVE_INTERVAL,
    DEFAULT_MAX_CAPSULE_SIZE,
    DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_FIELD_SECTION_SIZE,
    DEFAULT_MAX_PENDING_DATAGRAMS,
    DEFAULT_MAX_PENDING_STREAMS,
    DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE,
    DEFAULT_MAX_SESSIONS,
    DEFAULT_MAX_STREAMS_BIDI,
    DEFAULT_MAX_STREAMS_UNI,
    DEFAULT_SESSION_RECEIVE_WINDOW,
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
from pywebtransport.configuration import _H3_FIELD_SECTION_SIZE_LIMIT


class TestClientConfiguration:

    def test_default_initialization(self) -> None:
        configuration = ClientConfiguration()

        assert configuration.congestion_control_algorithm == "cubic"
        assert configuration.connect_timeout == DEFAULT_CONNECT_TIMEOUT
        assert configuration.connection_attempt_delay == DEFAULT_CONNECTION_ATTEMPT_DELAY
        assert configuration.connection_receive_window == DEFAULT_CONNECTION_RECEIVE_WINDOW
        assert configuration.connection_send_window == DEFAULT_CONNECTION_SEND_WINDOW
        assert configuration.headers == ()
        assert configuration.initial_max_data == DEFAULT_INITIAL_MAX_DATA
        assert configuration.initial_rtt == DEFAULT_INITIAL_RTT
        assert configuration.keep_alive_interval == DEFAULT_KEEP_ALIVE_INTERVAL
        assert configuration.max_capsule_size == DEFAULT_MAX_CAPSULE_SIZE
        assert configuration.max_connections == DEFAULT_MAX_CONNECTIONS
        assert configuration.max_field_section_size == DEFAULT_MAX_FIELD_SECTION_SIZE
        assert configuration.max_pending_datagrams == DEFAULT_MAX_PENDING_DATAGRAMS
        assert configuration.max_pending_streams == DEFAULT_MAX_PENDING_STREAMS
        assert configuration.max_send_udp_payload_size == DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE
        assert configuration.max_sessions == DEFAULT_MAX_SESSIONS
        assert configuration.max_streams_bidi == DEFAULT_MAX_STREAMS_BIDI
        assert configuration.max_streams_uni == DEFAULT_MAX_STREAMS_UNI
        assert configuration.pending_datagram_ttl is None
        assert configuration.server_certificate_hashes is None
        assert configuration.session_receive_window == DEFAULT_SESSION_RECEIVE_WINDOW
        assert configuration.stream_receive_window == DEFAULT_STREAM_RECEIVE_WINDOW
        assert configuration.wt_available_protocols is None
        assert configuration.verify_mode == ssl.CERT_REQUIRED

    def test_headers_as_list_accepted(self) -> None:
        headers: Headers = [("User-Agent", "Custom/1.0")]

        configuration = ClientConfiguration(cafile="dummy.pem", headers=headers)

        assert configuration.headers == (("User-Agent", "Custom/1.0"),)

    def test_headers_values_preserved(self) -> None:
        headers: Headers = {"User-Agent": "Custom/1.0", "X-Custom": "Value"}

        configuration = ClientConfiguration(headers=headers)

        assert configuration.headers == (("User-Agent", "Custom/1.0"), ("X-Custom", "Value"))

    @pytest.mark.parametrize(
        argnames="field", argvalues=["early_event_ttl", "max_connection_early_events", "max_session_early_events"]
    )
    def test_initialization_fails_with_early_event_fields(self, field: str) -> None:
        with pytest.raises(expected_exception=TypeError, match=field):
            ClientConfiguration(**{field: 1})  # type: ignore[arg-type]

    @pytest.mark.parametrize(argnames="connection_attempt_delay", argvalues=[0.1, 2.0])
    def test_initialization_with_connection_attempt_delay_bounds(self, connection_attempt_delay: float) -> None:
        configuration = ClientConfiguration(connection_attempt_delay=connection_attempt_delay)

        assert configuration.connection_attempt_delay == connection_attempt_delay

    @pytest.mark.parametrize(argnames="duration", argvalues=[0.001, QUIC_VARINT_LIMIT // 1000])
    def test_initialization_with_duration_bounds(self, duration: float) -> None:
        configuration = ClientConfiguration(
            close_timeout=duration,
            initial_rtt=duration,
            keep_alive_interval=duration,
            max_idle_timeout=duration,
            pending_datagram_ttl=duration,
        )

        assert configuration.close_timeout == duration
        assert configuration.initial_rtt == duration
        assert configuration.keep_alive_interval == duration
        assert configuration.max_idle_timeout == duration
        assert configuration.pending_datagram_ttl == duration

    def test_initialization_with_infinite_timeout(self) -> None:
        configuration = ClientConfiguration(stream_create_timeout=math.inf, connect_timeout=math.inf)

        assert configuration.stream_create_timeout == math.inf
        assert configuration.connect_timeout == math.inf

    def test_initialization_with_none_keep_alive_interval(self) -> None:
        configuration = ClientConfiguration(keep_alive_interval=None)

        assert configuration.keep_alive_interval is None

    @pytest.mark.parametrize(
        argnames="max_send_udp_payload_size",
        argvalues=[QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT, UDP_IPV4_PAYLOAD_SIZE_LIMIT],
    )
    def test_initialization_with_send_udp_payload_size_bounds(self, max_send_udp_payload_size: int) -> None:
        configuration = ClientConfiguration(max_send_udp_payload_size=max_send_udp_payload_size)

        assert configuration.max_send_udp_payload_size == max_send_udp_payload_size

    @pytest.mark.parametrize(
        argnames="stream_receive_window",
        argvalues=[H3_MIN_STREAM_DATA_UNI_LIMIT, QUIC_VARINT_LIMIT],
    )
    def test_initialization_with_stream_receive_window_bounds(self, stream_receive_window: int) -> None:
        configuration = ClientConfiguration(stream_receive_window=stream_receive_window)

        assert configuration.stream_receive_window == stream_receive_window

    def test_is_frozen(self) -> None:
        configuration = ClientConfiguration()

        with pytest.raises(expected_exception=Exception):
            setattr(configuration, "max_connections", 1)

    def test_replace_preserves_normalized_fields(self) -> None:
        configuration = ClientConfiguration(
            headers={"User-Agent": "Custom/1.0"},
            server_certificate_hashes=[bytes(32)],
            wt_available_protocols=["dummy", "h3"],
        )

        replaced = dataclasses.replace(configuration, connect_timeout=1.0)

        assert replaced.headers == configuration.headers
        assert replaced.server_certificate_hashes == configuration.server_certificate_hashes
        assert replaced.wt_available_protocols == configuration.wt_available_protocols

    def test_server_certificate_hashes_values_preserved(self) -> None:
        configuration = ClientConfiguration(server_certificate_hashes=[bytes(32), bytes([1] * 32)])

        assert configuration.server_certificate_hashes == (bytes(32), bytes([1] * 32))

    @pytest.mark.parametrize(
        argnames="invalid_attributes, expected_exception, error_match",
        argvalues=[
            (
                {"cafile": "dummy.pem", "server_certificate_hashes": [bytes(32)]},
                ValueError,
                "configuration_server_certificate_hashes validate invalid",
            ),
            ({"cafile": 123}, TypeError, "configuration_cafile validate invalid"),
            (
                {"cafile": None, "server_certificate_hashes": ["0" * 32]},
                TypeError,
                "configuration_server_certificate_hashes validate invalid",
            ),
            (
                {"cafile": None, "server_certificate_hashes": []},
                ValueError,
                "configuration_server_certificate_hashes validate invalid",
            ),
            (
                {"cafile": None, "server_certificate_hashes": [bytes(31)]},
                ValueError,
                "configuration_server_certificate_hashes validate invalid",
            ),
            (
                {"cafile": None, "server_certificate_hashes": {bytes(32)}},
                TypeError,
                "configuration_server_certificate_hashes validate invalid",
            ),
            ({"certfile": "a.pem", "keyfile": 123}, TypeError, "configuration_keyfile validate invalid"),
            ({"certfile": "a.pem", "keyfile": None}, ValueError, "configuration_keyfile validate invalid"),
            ({"certfile": 123}, TypeError, "configuration_certfile validate invalid"),
            ({"certfile": None, "keyfile": "k.key"}, ValueError, "configuration_certfile validate invalid"),
            ({"close_timeout": "invalid"}, TypeError, "configuration_close_timeout validate invalid"),
            ({"close_timeout": -1}, ValueError, "configuration_close_timeout validate invalid"),
            ({"close_timeout": 0.0005}, ValueError, "configuration_close_timeout validate invalid"),
            (
                {"close_timeout": QUIC_VARINT_LIMIT // 1000 + 1},
                ValueError,
                "configuration_close_timeout validate invalid",
            ),
            ({"close_timeout": math.inf}, ValueError, "configuration_close_timeout validate invalid"),
            ({"close_timeout": math.nan}, ValueError, "configuration_close_timeout validate invalid"),
            (
                {"congestion_control_algorithm": "invalid_algo"},
                ValueError,
                "configuration_congestion_control_algorithm validate invalid",
            ),
            (
                {"congestion_control_algorithm": 123},
                TypeError,
                "configuration_congestion_control_algorithm validate invalid",
            ),
            ({"connect_timeout": "invalid"}, TypeError, "configuration_connect_timeout validate invalid"),
            ({"connect_timeout": -1}, ValueError, "configuration_connect_timeout validate invalid"),
            ({"connect_timeout": math.nan}, ValueError, "configuration_connect_timeout validate invalid"),
            (
                {"connection_attempt_delay": "invalid"},
                TypeError,
                "configuration_connection_attempt_delay validate invalid",
            ),
            ({"connection_attempt_delay": 0.05}, ValueError, "configuration_connection_attempt_delay validate invalid"),
            ({"connection_attempt_delay": 2.5}, ValueError, "configuration_connection_attempt_delay validate invalid"),
            (
                {"connection_attempt_delay": math.nan},
                ValueError,
                "configuration_connection_attempt_delay validate invalid",
            ),
            ({"connection_receive_window": 0}, ValueError, "configuration_connection_receive_window validate invalid"),
            ({"connection_receive_window": 5.5}, TypeError, "configuration_connection_receive_window validate invalid"),
            (
                {"connection_receive_window": QUIC_VARINT_LIMIT + 1},
                ValueError,
                "configuration_connection_receive_window validate invalid",
            ),
            ({"connection_send_window": 0}, ValueError, "configuration_connection_send_window validate invalid"),
            ({"connection_send_window": 5.5}, TypeError, "configuration_connection_send_window validate invalid"),
            ({"datagram_send_buffer_size": 0}, ValueError, "configuration_datagram_send_buffer_size validate invalid"),
            ({"datagram_send_buffer_size": 5.5}, TypeError, "configuration_datagram_send_buffer_size validate invalid"),
            ({"headers": "not-a-dict-or-list"}, TypeError, "configuration_headers validate invalid"),
            ({"headers": (("User-Agent",),)}, ValueError, "configuration_headers validate invalid"),
            ({"headers": [("User-Agent", 1)]}, TypeError, "configuration_headers validate invalid"),
            ({"initial_max_data": -1}, ValueError, "configuration_initial_max_data validate invalid"),
            ({"initial_max_data": 5.5}, TypeError, "configuration_initial_max_data validate invalid"),
            (
                {"initial_max_data": QUIC_VARINT_LIMIT + 1},
                ValueError,
                "configuration_initial_max_data validate invalid",
            ),
            ({"initial_max_streams_bidi": -1}, ValueError, "configuration_initial_max_streams_bidi validate invalid"),
            ({"initial_max_streams_bidi": 5.5}, TypeError, "configuration_initial_max_streams_bidi validate invalid"),
            (
                {"initial_max_streams_bidi": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_initial_max_streams_bidi validate invalid",
            ),
            ({"initial_max_streams_uni": -1}, ValueError, "configuration_initial_max_streams_uni validate invalid"),
            ({"initial_max_streams_uni": 5.5}, TypeError, "configuration_initial_max_streams_uni validate invalid"),
            (
                {"initial_max_streams_uni": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_initial_max_streams_uni validate invalid",
            ),
            ({"initial_rtt": "invalid"}, TypeError, "configuration_initial_rtt validate invalid"),
            ({"initial_rtt": 0}, ValueError, "configuration_initial_rtt validate invalid"),
            ({"initial_rtt": 0.0005}, ValueError, "configuration_initial_rtt validate invalid"),
            ({"initial_rtt": QUIC_VARINT_LIMIT // 1000 + 1}, ValueError, "configuration_initial_rtt validate invalid"),
            ({"initial_rtt": math.nan}, ValueError, "configuration_initial_rtt validate invalid"),
            ({"keep_alive_interval": "invalid"}, TypeError, "configuration_keep_alive_interval validate invalid"),
            ({"keep_alive_interval": -1}, ValueError, "configuration_keep_alive_interval validate invalid"),
            ({"keep_alive_interval": 0.0005}, ValueError, "configuration_keep_alive_interval validate invalid"),
            (
                {"keep_alive_interval": QUIC_VARINT_LIMIT // 1000 + 1},
                ValueError,
                "configuration_keep_alive_interval validate invalid",
            ),
            ({"keep_alive_interval": math.nan}, ValueError, "configuration_keep_alive_interval validate invalid"),
            ({"max_capsule_size": 0}, ValueError, "configuration_max_capsule_size validate invalid"),
            ({"max_capsule_size": 5.5}, TypeError, "configuration_max_capsule_size validate invalid"),
            ({"max_connections": 0}, ValueError, "configuration_max_connections validate invalid"),
            ({"max_connections": 5.5}, TypeError, "configuration_max_connections validate invalid"),
            ({"max_field_section_size": 0}, ValueError, "configuration_max_field_section_size validate invalid"),
            ({"max_field_section_size": 5.5}, TypeError, "configuration_max_field_section_size validate invalid"),
            (
                {"max_field_section_size": _H3_FIELD_SECTION_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_field_section_size validate invalid",
            ),
            ({"max_idle_timeout": "invalid"}, TypeError, "configuration_max_idle_timeout validate invalid"),
            ({"max_idle_timeout": 0}, ValueError, "configuration_max_idle_timeout validate invalid"),
            ({"max_idle_timeout": 0.0005}, ValueError, "configuration_max_idle_timeout validate invalid"),
            (
                {"max_idle_timeout": QUIC_VARINT_LIMIT // 1000 + 1},
                ValueError,
                "configuration_max_idle_timeout validate invalid",
            ),
            ({"max_idle_timeout": math.nan}, ValueError, "configuration_max_idle_timeout validate invalid"),
            ({"max_pending_datagrams": 0}, ValueError, "configuration_max_pending_datagrams validate invalid"),
            ({"max_pending_datagrams": 5.5}, TypeError, "configuration_max_pending_datagrams validate invalid"),
            ({"max_pending_streams": 0}, ValueError, "configuration_max_pending_streams validate invalid"),
            ({"max_pending_streams": 5.5}, TypeError, "configuration_max_pending_streams validate invalid"),
            (
                {"max_send_udp_payload_size": 5000.5},
                TypeError,
                "configuration_max_send_udp_payload_size validate invalid",
            ),
            (
                {"max_send_udp_payload_size": QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT - 1},
                ValueError,
                "configuration_max_send_udp_payload_size validate invalid",
            ),
            (
                {"max_send_udp_payload_size": UDP_IPV4_PAYLOAD_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_send_udp_payload_size validate invalid",
            ),
            ({"max_sessions": 0}, ValueError, "configuration_max_sessions validate invalid"),
            ({"max_sessions": 5.5}, TypeError, "configuration_max_sessions validate invalid"),
            ({"max_streams_bidi": 5.5}, TypeError, "configuration_max_streams_bidi validate invalid"),
            (
                {"max_streams_bidi": WT_SESSION_CONNECT_STREAM_COUNT - 1},
                ValueError,
                "configuration_max_streams_bidi validate invalid",
            ),
            (
                {"max_streams_bidi": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_max_streams_bidi validate invalid",
            ),
            ({"max_streams_uni": 5.5}, TypeError, "configuration_max_streams_uni validate invalid"),
            (
                {"max_streams_uni": H3_MIN_UNIDIRECTIONAL_STREAM_COUNT - 1},
                ValueError,
                "configuration_max_streams_uni validate invalid",
            ),
            (
                {"max_streams_uni": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_max_streams_uni validate invalid",
            ),
            ({"max_udp_payload_size": 5000.5}, TypeError, "configuration_max_udp_payload_size validate invalid"),
            (
                {"max_udp_payload_size": QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT - 1},
                ValueError,
                "configuration_max_udp_payload_size validate invalid",
            ),
            (
                {"max_udp_payload_size": QUIC_UDP_PAYLOAD_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_udp_payload_size validate invalid",
            ),
            ({"pending_datagram_ttl": "invalid"}, TypeError, "configuration_pending_datagram_ttl validate invalid"),
            ({"pending_datagram_ttl": -1}, ValueError, "configuration_pending_datagram_ttl validate invalid"),
            ({"pending_datagram_ttl": 0.0005}, ValueError, "configuration_pending_datagram_ttl validate invalid"),
            (
                {"pending_datagram_ttl": QUIC_VARINT_LIMIT // 1000 + 1},
                ValueError,
                "configuration_pending_datagram_ttl validate invalid",
            ),
            ({"pending_datagram_ttl": math.nan}, ValueError, "configuration_pending_datagram_ttl validate invalid"),
            ({"session_receive_window": 0}, ValueError, "configuration_session_receive_window validate invalid"),
            ({"session_receive_window": 5.5}, TypeError, "configuration_session_receive_window validate invalid"),
            (
                {"session_receive_window": QUIC_VARINT_LIMIT + 1},
                ValueError,
                "configuration_session_receive_window validate invalid",
            ),
            ({"stream_create_timeout": "invalid"}, TypeError, "configuration_stream_create_timeout validate invalid"),
            ({"stream_create_timeout": -1}, ValueError, "configuration_stream_create_timeout validate invalid"),
            ({"stream_create_timeout": math.nan}, ValueError, "configuration_stream_create_timeout validate invalid"),
            ({"stream_receive_window": 5.5}, TypeError, "configuration_stream_receive_window validate invalid"),
            (
                {"stream_receive_window": H3_MIN_STREAM_DATA_UNI_LIMIT - 1},
                ValueError,
                "configuration_stream_receive_window validate invalid",
            ),
            (
                {"stream_receive_window": QUIC_VARINT_LIMIT + 1},
                ValueError,
                "configuration_stream_receive_window validate invalid",
            ),
            ({"verify_mode": "INVALID"}, TypeError, "configuration_verify_mode validate invalid"),
            ({"verify_mode": 2}, TypeError, "configuration_verify_mode validate invalid"),
            (
                {"wt_available_protocols": "not_a_list"},
                TypeError,
                "configuration_wt_available_protocols validate invalid",
            ),
            ({"wt_available_protocols": [1, 2]}, TypeError, "configuration_wt_available_protocols validate invalid"),
        ],
    )
    def test_validation_failures(
        self, invalid_attributes: dict[str, Any], expected_exception: type[Exception], error_match: str
    ) -> None:
        base_attributes: dict[str, Any] = {"cafile": "dummy.pem", "verify_mode": ssl.CERT_REQUIRED}

        with pytest.raises(expected_exception=expected_exception, match=error_match):
            ClientConfiguration(**{**base_attributes, **invalid_attributes})

    def test_wt_available_protocols_values_preserved(self) -> None:
        configuration = ClientConfiguration(cafile="dummy.pem", wt_available_protocols=["dummy", "h3"])

        assert configuration.wt_available_protocols == ("dummy", "h3")


class TestServerConfiguration:

    def test_default_initialization(self) -> None:
        configuration = ServerConfiguration(certfile="dummy.crt", keyfile="dummy.key")

        assert configuration.bind_host == "::"
        assert configuration.congestion_control_algorithm == "cubic"
        assert configuration.initial_max_data == DEFAULT_INITIAL_MAX_DATA
        assert configuration.initial_rtt == DEFAULT_INITIAL_RTT
        assert configuration.max_capsule_size == DEFAULT_MAX_CAPSULE_SIZE
        assert configuration.max_connections == DEFAULT_MAX_CONNECTIONS
        assert configuration.max_field_section_size == DEFAULT_MAX_FIELD_SECTION_SIZE
        assert configuration.max_pending_datagrams == DEFAULT_MAX_PENDING_DATAGRAMS
        assert configuration.max_pending_streams == DEFAULT_MAX_PENDING_STREAMS
        assert configuration.max_send_udp_payload_size == DEFAULT_MAX_SEND_UDP_PAYLOAD_SIZE
        assert configuration.pending_datagram_ttl is None
        assert configuration.session_receive_window == DEFAULT_SESSION_RECEIVE_WINDOW

    def test_initialization_fails_with_keep_alive_interval(self) -> None:
        with pytest.raises(expected_exception=TypeError, match="keep_alive_interval"):
            ServerConfiguration(certfile="c", keyfile="k", keep_alive_interval=1.0)  # type: ignore[call-arg]

    def test_initialization_fails_without_certificates(self) -> None:
        with pytest.raises(expected_exception=TypeError, match="configuration_certfile validate invalid"):
            ServerConfiguration(certfile=None, keyfile="k")  # type: ignore[arg-type]

        with pytest.raises(expected_exception=TypeError, match="configuration_keyfile validate invalid"):
            ServerConfiguration(certfile="c", keyfile=None)  # type: ignore[arg-type]

    @pytest.mark.parametrize(argnames="bind_port", argvalues=[0, 65535])
    def test_initialization_with_bind_port_bounds(self, bind_port: int) -> None:
        configuration = ServerConfiguration(bind_port=bind_port, certfile="dummy.crt", keyfile="dummy.key")

        assert configuration.bind_port == bind_port

    @pytest.mark.parametrize(argnames="early_event_ttl", argvalues=[0.001, QUIC_VARINT_LIMIT // 1000])
    def test_initialization_with_early_event_ttl_bounds(self, early_event_ttl: float) -> None:
        configuration = ServerConfiguration(certfile="dummy.crt", early_event_ttl=early_event_ttl, keyfile="dummy.key")

        assert configuration.early_event_ttl == early_event_ttl

    def test_is_frozen(self) -> None:
        configuration = ServerConfiguration(certfile="dummy.crt", keyfile="dummy.key")

        with pytest.raises(expected_exception=Exception):
            setattr(configuration, "bind_port", 1)

    @pytest.mark.parametrize(argnames="verify_mode", argvalues=[ssl.CERT_OPTIONAL, ssl.CERT_REQUIRED])
    def test_validate_success_with_verify_mode(self, verify_mode: ssl.VerifyMode) -> None:
        configuration = ServerConfiguration(
            cafile="ca.pem", certfile="dummy.crt", keyfile="dummy.key", verify_mode=verify_mode
        )

        assert configuration.verify_mode == verify_mode

    @pytest.mark.parametrize(
        argnames="invalid_attributes, expected_exception, error_match",
        argvalues=[
            ({"bind_host": ""}, ValueError, "configuration_bind_host validate invalid"),
            ({"bind_host": 12345}, TypeError, "configuration_bind_host validate invalid"),
            ({"bind_port": "invalid"}, TypeError, "configuration_bind_port validate invalid"),
            ({"bind_port": -1}, ValueError, "configuration_bind_port validate invalid"),
            ({"bind_port": 65536}, ValueError, "configuration_bind_port validate invalid"),
            ({"cafile": 123}, TypeError, "configuration_cafile validate invalid"),
            ({"cafile": None, "verify_mode": ssl.CERT_OPTIONAL}, ValueError, "configuration_cafile validate invalid"),
            ({"cafile": None, "verify_mode": ssl.CERT_REQUIRED}, ValueError, "configuration_cafile validate invalid"),
            ({"certfile": ""}, ValueError, "configuration_certfile validate invalid"),
            (
                {"congestion_control_algorithm": "invalid_algo"},
                ValueError,
                "configuration_congestion_control_algorithm validate invalid",
            ),
            ({"connection_receive_window": 0}, ValueError, "configuration_connection_receive_window validate invalid"),
            ({"connection_send_window": 0}, ValueError, "configuration_connection_send_window validate invalid"),
            ({"datagram_send_buffer_size": 0}, ValueError, "configuration_datagram_send_buffer_size validate invalid"),
            ({"early_event_ttl": "invalid"}, TypeError, "configuration_early_event_ttl validate invalid"),
            ({"early_event_ttl": -1.0}, ValueError, "configuration_early_event_ttl validate invalid"),
            ({"early_event_ttl": 0.0005}, ValueError, "configuration_early_event_ttl validate invalid"),
            (
                {"early_event_ttl": QUIC_VARINT_LIMIT // 1000 + 1},
                ValueError,
                "configuration_early_event_ttl validate invalid",
            ),
            ({"early_event_ttl": math.nan}, ValueError, "configuration_early_event_ttl validate invalid"),
            ({"initial_max_data": -1}, ValueError, "configuration_initial_max_data validate invalid"),
            (
                {"initial_max_data": QUIC_VARINT_LIMIT + 1},
                ValueError,
                "configuration_initial_max_data validate invalid",
            ),
            ({"initial_max_streams_bidi": -1}, ValueError, "configuration_initial_max_streams_bidi validate invalid"),
            (
                {"initial_max_streams_bidi": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_initial_max_streams_bidi validate invalid",
            ),
            ({"initial_max_streams_uni": -1}, ValueError, "configuration_initial_max_streams_uni validate invalid"),
            (
                {"initial_max_streams_uni": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_initial_max_streams_uni validate invalid",
            ),
            ({"initial_rtt": -1}, ValueError, "configuration_initial_rtt validate invalid"),
            ({"keyfile": ""}, ValueError, "configuration_keyfile validate invalid"),
            ({"max_capsule_size": 0}, ValueError, "configuration_max_capsule_size validate invalid"),
            (
                {"max_connection_early_events": 0},
                ValueError,
                "configuration_max_connection_early_events validate invalid",
            ),
            (
                {"max_connection_early_events": 5.5},
                TypeError,
                "configuration_max_connection_early_events validate invalid",
            ),
            ({"max_connections": 0}, ValueError, "configuration_max_connections validate invalid"),
            ({"max_field_section_size": 0}, ValueError, "configuration_max_field_section_size validate invalid"),
            (
                {"max_field_section_size": _H3_FIELD_SECTION_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_field_section_size validate invalid",
            ),
            ({"max_pending_datagrams": 0}, ValueError, "configuration_max_pending_datagrams validate invalid"),
            ({"max_pending_streams": 0}, ValueError, "configuration_max_pending_streams validate invalid"),
            (
                {"max_send_udp_payload_size": QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT - 1},
                ValueError,
                "configuration_max_send_udp_payload_size validate invalid",
            ),
            (
                {"max_send_udp_payload_size": UDP_IPV4_PAYLOAD_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_send_udp_payload_size validate invalid",
            ),
            ({"max_session_early_events": 0}, ValueError, "configuration_max_session_early_events validate invalid"),
            ({"max_session_early_events": 5.5}, TypeError, "configuration_max_session_early_events validate invalid"),
            ({"max_sessions": 0}, ValueError, "configuration_max_sessions validate invalid"),
            (
                {"max_streams_bidi": WT_SESSION_CONNECT_STREAM_COUNT - 1},
                ValueError,
                "configuration_max_streams_bidi validate invalid",
            ),
            (
                {"max_streams_bidi": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_max_streams_bidi validate invalid",
            ),
            (
                {"max_streams_uni": H3_MIN_UNIDIRECTIONAL_STREAM_COUNT - 1},
                ValueError,
                "configuration_max_streams_uni validate invalid",
            ),
            (
                {"max_streams_uni": WT_STREAMS_LIMIT + 1},
                ValueError,
                "configuration_max_streams_uni validate invalid",
            ),
            (
                {"max_udp_payload_size": QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT - 1},
                ValueError,
                "configuration_max_udp_payload_size validate invalid",
            ),
            (
                {"max_udp_payload_size": QUIC_UDP_PAYLOAD_SIZE_LIMIT + 1},
                ValueError,
                "configuration_max_udp_payload_size validate invalid",
            ),
            ({"pending_datagram_ttl": -1}, ValueError, "configuration_pending_datagram_ttl validate invalid"),
            ({"session_receive_window": 0}, ValueError, "configuration_session_receive_window validate invalid"),
            (
                {"stream_receive_window": H3_MIN_STREAM_DATA_UNI_LIMIT - 1},
                ValueError,
                "configuration_stream_receive_window validate invalid",
            ),
            ({"verify_mode": "INVALID"}, TypeError, "configuration_verify_mode validate invalid"),
            ({"verify_mode": 0}, TypeError, "configuration_verify_mode validate invalid"),
        ],
    )
    def test_validation_failures(
        self, invalid_attributes: dict[str, Any], expected_exception: type[Exception], error_match: str
    ) -> None:
        base_attributes: dict[str, Any] = {
            "certfile": "dummy.crt",
            "keyfile": "dummy.key",
            "verify_mode": ssl.CERT_NONE,
        }

        with pytest.raises(expected_exception=expected_exception, match=error_match):
            ServerConfiguration(**{**base_attributes, **invalid_attributes})

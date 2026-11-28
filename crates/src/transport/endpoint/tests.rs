//! Unit tests for the `crate::transport::endpoint` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use quinn_proto::{ConnectionHandle as QuicConnectionHandle, Transmit as QuicTransmit};
use rstest::rstest;

use super::*;
use crate::common::config::{RustBaseConfig, RustClientConfig, RustServerConfig};
use crate::common::constants::{
    ERR_H3_NO_ERROR, ERR_LIB_CONNECTION_LIMIT_EXCEEDED, ERR_LIB_CONNECTION_STATE_ERROR,
    ERR_LIB_INTERNAL_ERROR,
};
use crate::protocol::events::{Effect, ProtocolEvent};
use crate::tls::certificate;

static CERTIFICATE_PATHS: LazyLock<(PathBuf, PathBuf)> = LazyLock::new(|| {
    let output_dir = env::temp_dir().join("pywebtransport_test_transport_endpoint");
    let ca_path = output_dir.join("ca.pem");
    let cert_path = output_dir.join("cert.pem");
    let key_path = output_dir.join("key.pem");
    let Ok(()) = fs::create_dir_all(&output_dir) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(()) = certificate::generate_server_cert("localhost", &ca_path, &cert_path, &key_path, 1)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (cert_path, key_path)
});

fn create_test_client_endpoint() -> TransportEndpoint {
    let Ok(endpoint) = TransportEndpoint::new_client(mock_client_config(), false) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    endpoint
}

fn create_test_server_endpoint() -> TransportEndpoint {
    let Ok(endpoint) = TransportEndpoint::new_server(mock_server_config(), false) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    endpoint
}

fn create_unsupported_version_datagram() -> BytesMut {
    let mut data = BytesMut::new();
    data.extend_from_slice(&[0xC0, 0x1A, 0x2A, 0x3A, 0x4A, 0x08]);
    data.extend_from_slice(&[0x01; 8]);
    data.extend_from_slice(&[0x08]);
    data.extend_from_slice(&[0x02; 8]);
    data.resize(1200, 0);

    data
}

fn deliver_transmits(
    source: &mut TransportEndpoint,
    destination: &mut TransportEndpoint,
    source_address: SocketAddr,
    now: Instant,
) -> Vec<Option<QuicTransmit>> {
    let mut responses = Vec::new();

    while let Some(transmit) = source.poll_transmit(usize::MAX, now) {
        let payload = source
            .transmit_workspace()
            .get(..transmit.size)
            .unwrap_or_default();
        let segment_size = transmit.segment_size.unwrap_or(transmit.size);

        for datagram in payload.chunks(segment_size) {
            responses.push(destination.handle_datagram(
                source_address,
                None,
                None,
                BytesMut::from(datagram),
                0.0,
                now,
            ));
        }
    }

    responses
}

fn drain_transport_events(endpoint: &mut TransportEndpoint) -> Vec<TransportEvent> {
    let mut events = Vec::new();

    while let Some(event) = endpoint.poll_transport_event() {
        events.push(event);
    }

    events
}

fn mock_base_config() -> RustBaseConfig {
    RustBaseConfig {
        congestion_control_algorithm: "cubic".to_owned(),
        connection_receive_window: 16 * 1024 * 1024,
        connection_send_window: 16 * 1024 * 1024,
        datagram_send_buffer_size: 128 * 1024,
        early_event_ttl: Duration::from_secs_f64(5.0),
        initial_max_data: 4 * 1024 * 1024,
        initial_max_streams_bidi: 10,
        initial_max_streams_uni: 10,
        initial_rtt: Duration::from_secs_f64(0.333),
        keep_alive_interval: Some(Duration::from_secs_f64(30.0)),
        max_capsule_size: 65536,
        max_connection_early_events: 1000,
        max_connections: 100,
        max_field_section_size: 65536,
        max_idle_timeout: Duration::from_secs_f64(60.0),
        max_pending_datagrams: 100,
        max_pending_streams: 10,
        max_send_udp_payload_size: 1452,
        max_session_early_events: 100,
        max_sessions: 10,
        max_streams_bidi: 100,
        max_streams_uni: 100,
        max_udp_payload_size: 1472,
        max_write_buffer_size: 1024 * 1024,
        pending_datagram_ttl: Some(Duration::from_secs_f64(30.0)),
        session_receive_window: 4 * 1024 * 1024,
        stream_receive_window: 1024 * 1024,
    }
}

fn mock_client_config() -> RustClientConfig {
    RustClientConfig {
        base: mock_base_config(),
        ca_certs: None,
        certfile: None,
        keyfile: None,
        server_cert_hashes: None,
        verify_server_certificate: false,
    }
}

fn mock_server_config() -> RustServerConfig {
    let (certfile, keyfile) = CERTIFICATE_PATHS.clone();

    RustServerConfig {
        base: mock_base_config(),
        bind_host: "127.0.0.1".to_owned(),
        bind_port: 4433,
        ca_certs: None,
        certfile,
        keyfile,
        require_client_auth: false,
    }
}

#[rstest]
#[case("127.0.0.1", 8080)]
#[case("localhost", 443)]
fn test_connect_creates_connection_and_routes_correctly(#[case] host: &str, #[case] port: u16) {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port);
    let now = Instant::now();

    endpoint.connect(1, remote_address, host, now);

    let Some(TransportEvent::ConnectionSpawned {
        remote_address: spawned_remote_address,
        ..
    }) = endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert_eq!(spawned_remote_address.port(), port);
}

#[test]
fn test_connect_exceeding_max_connections_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    endpoint.base_config.max_connections = 1;
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.connect(1, remote_address, "localhost", now);
    endpoint.connect(2, remote_address, "localhost", now);

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::ConnectionSpawned { .. },
            TransportEvent::CommandFailed {
                request_id: 2,
                error_code: Some(ERR_LIB_CONNECTION_LIMIT_EXCEEDED),
                ..
            }
        ]
    ));
    assert_eq!(endpoint.connections.len(), 1);
}

#[test]
fn test_connect_on_server_endpoint_reports_command_failed() {
    let mut endpoint = create_test_server_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.connect(1, remote_address, "localhost", now);

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed {
            request_id: 1,
            error_code: Some(ERR_LIB_INTERNAL_ERROR),
            ..
        })
    ));
}

#[test]
fn test_connect_with_invalid_server_name_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.connect(1, remote_address, "", now);

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed {
            request_id: 1,
            error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
            ..
        })
    ));
}

#[test]
fn test_handle_datagram_accepts_new_connection() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.connect(1, server_address, "localhost", now);

    deliver_transmits(&mut client, &mut server, client_address, now);
    loop {
        if deliver_transmits(&mut server, &mut client, server_address, now).is_empty() {
            break;
        }
        deliver_transmits(&mut client, &mut server, client_address, now);
    }

    assert!(matches!(
        drain_transport_events(&mut server).first(),
        Some(TransportEvent::ConnectionSpawned {
            remote_address,
            ..
        }) if *remote_address == client_address
    ));
    assert_eq!(server.connections.len(), 1);
    assert!(
        drain_transport_events(&mut client)
            .iter()
            .any(|event| matches!(
                event,
                TransportEvent::ConnectionEffects { effects, .. }
                    if effects.iter().any(|effect| matches!(
                        effect,
                        Effect::CompleteUserRequest { request_id: 1, .. }
                    ))
            ))
    );
}

#[test]
fn test_handle_datagram_exceeding_max_connections_refuses() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    server.base_config.max_connections = 0;
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.connect(1, server_address, "localhost", now);

    let responses = deliver_transmits(&mut client, &mut server, client_address, now);

    assert!(matches!(
        responses.as_slice(),
        [Some(transmit)] if transmit.destination == client_address
    ));
    assert!(server.connections.is_empty());
}

#[test]
fn test_handle_datagram_repeated_response_resets_workspace() {
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let now = Instant::now();
    let first_transmit = server.handle_datagram(
        client_address,
        None,
        None,
        create_unsupported_version_datagram(),
        0.0,
        now,
    );

    let second_transmit = server.handle_datagram(
        client_address,
        None,
        None,
        create_unsupported_version_datagram(),
        0.0,
        now,
    );

    assert!(matches!(
        (first_transmit, second_transmit),
        (Some(first_transmit), Some(second_transmit))
            if first_transmit.size == second_transmit.size
                && second_transmit.size == server.transmit_workspace().len()
    ));
}

#[test]
fn test_handle_datagram_unauthenticated_initial_returns_none() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.connect(1, server_address, "localhost", now);
    let Some(initial) = client.poll_transmit(1, now) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut data = BytesMut::from(
        client
            .transmit_workspace()
            .get(..initial.size)
            .unwrap_or_default(),
    );
    if let Some(byte) = data.last_mut() {
        *byte ^= 0xFF;
    }

    let transmit = server.handle_datagram(client_address, None, None, data, 0.0, now);

    assert!(transmit.is_none());
    assert!(server.connections.is_empty());
    assert!(server.poll_transport_event().is_none());
}

#[test]
fn test_handle_datagram_unknown_connection_returns_none() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.connect(1, server_address, "localhost", now);
    deliver_transmits(&mut client, &mut server, client_address, now);
    deliver_transmits(&mut server, &mut client, server_address, now);
    drain_transport_events(&mut server);
    server.connections.clear();

    let responses = deliver_transmits(&mut client, &mut server, client_address, now);

    assert!(!responses.is_empty());
    assert!(responses.iter().all(Option::is_none));
    assert!(server.poll_transport_event().is_none());
}

#[test]
fn test_handle_datagram_unsupported_version_returns_transmit() {
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let local_ip = IpAddr::from(Ipv4Addr::LOCALHOST);
    let data = create_unsupported_version_datagram();

    let transmit = server.handle_datagram(
        client_address,
        Some(local_ip),
        None,
        data,
        0.0,
        Instant::now(),
    );

    assert!(matches!(
        transmit,
        Some(transmit)
            if transmit.destination == client_address && transmit.src_ip == Some(local_ip)
    ));
}

#[test]
fn test_handle_datagram_without_connections_returns_none() {
    let mut endpoint = create_test_client_endpoint();
    let data = BytesMut::from(&b"dummy_packet"[..]);
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now_instant = Instant::now();

    let transmit = endpoint.handle_datagram(remote_address, None, None, data, 0.0, now_instant);

    assert!(transmit.is_none());
    assert!(endpoint.poll_transport_event().is_none());
}

#[test]
fn test_handle_protocol_event_with_invalid_handle_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let handle = QuicConnectionHandle(999);
    let event = ProtocolEvent::InternalPruneEarlyEvents;
    let now = Instant::now();

    endpoint.handle_protocol_event(handle, 100, event, 0.0, now);

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed {
            request_id: 100,
            error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
            ..
        })
    ));
}

#[test]
fn test_handle_protocol_event_yielding_effects_collects_properly() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.connect(1, remote_address, "localhost", now);
    let Some(TransportEvent::ConnectionSpawned { handle, .. }) = endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let event = ProtocolEvent::UserGetConnectionDiagnostics { request_id: 100 };

    endpoint.handle_protocol_event(handle, 100, event, 0.0, now);

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::ConnectionEffects { effects, .. })
            if effects.iter().any(|effect| matches!(
                effect,
                Effect::CompleteUserRequest { request_id: 100, .. }
            ))
    ));
}

#[test]
fn test_handle_timeout_removes_drained_connection() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.connect(1, remote_address, "localhost", now);
    let Some(TransportEvent::ConnectionSpawned { handle, .. }) = endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    endpoint.handle_protocol_event(
        handle,
        2,
        ProtocolEvent::UserCloseConnection {
            request_id: 2,
            error_code: 0,
            reason: None,
        },
        0.0,
        now,
    );

    endpoint.handle_timeout(60.0, now + Duration::from_mins(1));

    assert!(endpoint.connections.is_empty());
}

#[test]
fn test_handle_timeout_reports_connection_effects() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.connect(1, server_address, "localhost", now);
    let Some(TransportEvent::ConnectionSpawned { handle, .. }) = client.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    loop {
        let server_responses = deliver_transmits(&mut client, &mut server, client_address, now);
        let client_responses = deliver_transmits(&mut server, &mut client, server_address, now);
        if server_responses.is_empty() && client_responses.is_empty() {
            break;
        }
    }
    drain_transport_events(&mut client);

    client.handle_timeout(120.0, now + Duration::from_mins(2));

    assert!(matches!(
        drain_transport_events(&mut client).as_slice(),
        [TransportEvent::ConnectionEffects {
            handle: event_handle,
            effects,
        }] if *event_handle == handle
            && effects.iter().any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    ..
                }
            ))
    ));
}

#[test]
fn test_handle_timeout_with_no_connections_reports_nothing() {
    let mut endpoint = create_test_client_endpoint();
    let now = Instant::now();

    endpoint.handle_timeout(0.0, now);

    assert!(endpoint.poll_transport_event().is_none());
}

#[rstest]
#[case::invalid_ca_certs(
    RustClientConfig {
        ca_certs: Some(PathBuf::from("/non/existent/ca.pem")),
        verify_server_certificate: true,
        ..mock_client_config()
    },
    ErrorKind::NotFound
)]
#[case::invalid_max_udp_payload_size(
    RustClientConfig {
        base: RustBaseConfig {
            max_udp_payload_size: 0,
            ..mock_base_config()
        },
        ..mock_client_config()
    },
    ErrorKind::InvalidInput
)]
fn test_new_client_with_invalid_config_returns_error(
    #[case] config: RustClientConfig,
    #[case] expected_kind: ErrorKind,
) {
    let result = TransportEndpoint::new_client(config, false);

    assert!(matches!(result, Err(e) if e.kind() == expected_kind));
}

#[rstest]
#[case::invalid_certfile(
    RustServerConfig {
        certfile: PathBuf::from("/non/existent/cert.pem"),
        ..mock_server_config()
    },
    ErrorKind::NotFound
)]
#[case::invalid_max_udp_payload_size(
    RustServerConfig {
        base: RustBaseConfig {
            max_udp_payload_size: 0,
            ..mock_base_config()
        },
        ..mock_server_config()
    },
    ErrorKind::InvalidInput
)]
fn test_new_server_with_invalid_config_returns_error(
    #[case] config: RustServerConfig,
    #[case] expected_kind: ErrorKind,
) {
    let result = TransportEndpoint::new_server(config, false);

    assert!(matches!(result, Err(e) if e.kind() == expected_kind));
}

#[test]
fn test_poll_timeout_with_multiple_connections_returns_minimum() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address1 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let remote_address2 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444);
    let now = Instant::now();
    endpoint.connect(1, remote_address1, "localhost", now);
    endpoint.connect(2, remote_address2, "localhost", now);

    let timeout = endpoint.poll_timeout();

    assert!(timeout.is_some());
    assert_eq!(endpoint.connections.len(), 2);
}

#[test]
fn test_poll_timeout_with_no_connections_returns_none() {
    let mut endpoint = create_test_client_endpoint();

    let timeout = endpoint.poll_timeout();

    assert!(timeout.is_none());
}

#[rstest]
#[case(false, false, true)]
#[case(false, true, true)]
#[case(true, false, false)]
#[case(true, true, false)]
fn test_poll_transmit_sends_mtu_probe_unless_may_fragment(
    #[case] expected_probe: bool,
    #[case] is_client: bool,
    #[case] may_fragment: bool,
) {
    let Ok(mut client) = TransportEndpoint::new_client(mock_client_config(), may_fragment) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(mut server) = TransportEndpoint::new_server(mock_server_config(), may_fragment) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let mut max_size = 0;
    client.connect(1, server_address, "localhost", now);
    let (source, destination, source_address, destination_address) = if is_client {
        (&mut client, &mut server, client_address, server_address)
    } else {
        (&mut server, &mut client, server_address, client_address)
    };

    loop {
        let mut is_delivered = false;
        while let Some(transmit) = source.poll_transmit(1, now) {
            let payload = source
                .transmit_workspace()
                .get(..transmit.size)
                .unwrap_or_default();
            max_size = max_size.max(transmit.size);
            destination.handle_datagram(
                source_address,
                None,
                None,
                BytesMut::from(payload),
                0.0,
                now,
            );
            is_delivered = true;
        }
        if deliver_transmits(destination, source, destination_address, now).is_empty()
            && !is_delivered
        {
            break;
        }
    }

    assert_eq!(max_size > 1200, expected_probe);
}

#[test]
fn test_poll_transmit_with_no_connections_returns_none() {
    let mut endpoint = create_test_client_endpoint();
    let now = Instant::now();

    let transmit = endpoint.poll_transmit(usize::MAX, now);

    assert!(transmit.is_none());
}

#[test]
fn test_routing_with_active_connection() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.connect(1, remote_address, "localhost", now);
    let Some(TransportEvent::ConnectionSpawned { handle, .. }) = endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let event = ProtocolEvent::InternalPruneEarlyEvents;
    let future_time = now + Duration::from_secs_f64(60.0);

    endpoint.handle_protocol_event(handle, 100, event, 0.0, now);
    let earliest_timeout = endpoint.poll_timeout();
    endpoint.handle_timeout(60.0, future_time);
    let transmit = endpoint.poll_transmit(usize::MAX, now);
    assert!(endpoint.poll_transport_event().is_none());
    assert!(earliest_timeout.is_some());
    assert!(transmit.is_some());
    assert_eq!(endpoint.connections.len(), 1);
}

#[test]
fn test_shutdown_closes_connections_through_protocol_core() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.connect(1, remote_address, "localhost", now);
    let Some(TransportEvent::ConnectionSpawned { handle, .. }) = endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };

    endpoint.shutdown(0.0, now);

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::ConnectionEffects {
            handle: event_handle,
            effects,
        }] if *event_handle == handle && matches!(
            effects.as_slice(),
            [
                Effect::EmitConnectionEvent {
                    error_code: Some(ERR_H3_NO_ERROR),
                    ..
                },
                Effect::FailUserRequest {
                    request_id: 1,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason,
                    ..
                }
            ] if reason == "wt_connection close"
        )
    ));
}

#[test]
fn test_transmit_workspace_is_initially_empty() {
    let endpoint = create_test_client_endpoint();

    let workspace = endpoint.transmit_workspace();

    assert!(workspace.is_empty());
}

//! Unit tests for the `crate::transport::endpoint` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use quinn_proto::crypto::rustls::QuicClientConfig as QuicCryptoClientConfig;
use quinn_proto::{
    ClientConfig as QuicClientConfig, Endpoint as QuicEndpoint,
    EndpointConfig as QuicEndpointConfig, TokenMemoryCache as QuicTokenMemoryCache,
    TokenStore as QuicTokenStore, Transmit as QuicTransmit,
};
use rstest::rstest;
use rustls::crypto::aws_lc_rs;
use rustls::crypto::aws_lc_rs::kx_group::X25519;
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore};

use super::*;
use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};
use crate::common::constants::{ERR_H3_GREASE, ERR_H3_NO_ERROR, H3_ALPN_PROTOCOL_ID};
use crate::common::types::ConnectionTermination;
use crate::protocol::events::{CommandError, CommandResult, Effect, ProtocolEvent};
use crate::protocol::{ConnectionEvent, SessionEvent};
use crate::tls::certificate;

static CERTIFICATE_PATHS: LazyLock<(PathBuf, PathBuf)> = LazyLock::new(|| {
    let output_directory = env::temp_dir().join("pywebtransport_test_transport_endpoint");
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    let Ok(()) = fs::create_dir_all(&output_directory) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(()) = certificate::generate_certificate(
        "localhost",
        &ca_path,
        &certificate_path,
        &key_path,
        false,
        1,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (certificate_path, key_path)
});

fn create_complete_client_hello_datagram() -> BytesMut {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![X25519];
    let Ok(builder) =
        ClientConfig::builder_with_provider(Arc::new(provider)).with_protocol_versions(&[&TLS13])
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut crypto = builder
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();
    crypto.alpn_protocols = vec![H3_ALPN_PROTOCOL_ID.to_vec()];
    let Ok(crypto) = QuicCryptoClientConfig::try_from(crypto) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut endpoint =
        QuicEndpoint::new(Arc::new(QuicEndpointConfig::default()), None, false, None);
    let now = Instant::now();
    let Ok((_, mut connection)) = endpoint.connect(
        now,
        QuicClientConfig::new(Arc::new(crypto)),
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443),
        "localhost",
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut data = Vec::new();
    let Some(transmit) = connection.poll_transmit(now, 1, &mut data) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(connection.poll_transmit(now, 1, &mut Vec::new()).is_none());

    BytesMut::from(data.get(..transmit.size).unwrap_or_default())
}

fn create_test_client_endpoint() -> TransportEndpoint {
    let Ok(endpoint) =
        TransportEndpoint::new_client(mock_client_configuration(), mock_local_addresses(), false)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    endpoint
}

fn create_test_server_endpoint() -> TransportEndpoint {
    let Ok(endpoint) =
        TransportEndpoint::new_server(mock_server_configuration(), mock_local_addresses(), false)
    else {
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

    while let Some(transmit) = source.poll_transmit(usize::MAX, 0.0, now) {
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

fn mock_base_configuration() -> RustBaseConfiguration {
    RustBaseConfiguration {
        close_timeout: Duration::from_secs_f64(5.0),
        congestion_control_algorithm: "cubic".to_owned(),
        connection_receive_window: 16 * 1024 * 1024,
        connection_send_window: 16 * 1024 * 1024,
        datagram_send_buffer_size: 128 * 1024,
        initial_max_data: 4 * 1024 * 1024,
        initial_max_streams_bidi: 10,
        initial_max_streams_uni: 10,
        initial_rtt: Duration::from_secs_f64(0.333),
        max_capsule_size: 65536,
        max_connections: 100,
        max_field_section_size: 65536,
        max_idle_timeout: Duration::from_secs_f64(60.0),
        max_pending_datagrams: 100,
        max_pending_streams: 10,
        max_send_udp_payload_size: 1452,
        max_sessions: 10,
        max_streams_bidi: 100,
        max_streams_uni: 100,
        max_udp_payload_size: 1472,
        pending_datagram_ttl: Some(Duration::from_secs_f64(30.0)),
        session_receive_window: 4 * 1024 * 1024,
        stream_receive_window: 1024 * 1024,
    }
}

fn mock_client_configuration() -> RustClientConfiguration {
    RustClientConfiguration {
        base: mock_base_configuration(),
        cafile: None,
        certfile: None,
        connection_attempt_delay: Duration::from_secs_f64(0.25),
        keep_alive_interval: Some(Duration::from_secs_f64(30.0)),
        keyfile: None,
        server_certificate_hashes: None,
        verify_server_certificate: false,
    }
}

fn mock_local_addresses() -> Vec<SocketAddr> {
    vec![
        SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
        SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0),
    ]
}

fn mock_server_configuration() -> RustServerConfiguration {
    let (certfile, keyfile) = CERTIFICATE_PATHS.clone();

    RustServerConfiguration {
        base: mock_base_configuration(),
        bind_host: "127.0.0.1".to_owned(),
        bind_port: 4433,
        cafile: None,
        certfile,
        early_event_ttl: Duration::from_secs_f64(5.0),
        keyfile,
        max_connection_early_events: 1000,
        max_session_early_events: 100,
        require_client_certificate: false,
        verify_client_certificate: false,
    }
}

#[test]
fn test_cancel_create_connection_command_closes_attempts_and_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };

    endpoint.cancel_create_connection_command(1, 0.0, now);

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::CommandFailed {
                command_id: 1,
                error: CommandError::Cancelled,
                reason,
            },
            TransportEvent::ConnectionEffects {
                effects,
                handle: event_handle,
            }
        ] if reason == "wt_connection establish failed"
            && *event_handle == handle
            && matches!(
                effects.as_slice(),
                [Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        h3_error_code: Some(ERR_H3_GREASE | ERR_H3_NO_ERROR),
                        ..
                    },
                    ..
                }]
            )
    ));
    assert!(endpoint.create_connection_commands.is_empty());
}

#[test]
fn test_cancel_create_connection_command_with_unknown_command_reports_nothing() {
    let mut endpoint = create_test_client_endpoint();

    endpoint.cancel_create_connection_command(1, 0.0, Instant::now());

    assert!(endpoint.poll_transport_event().is_none());
}

#[test]
fn test_create_connection_after_removal_allocates_new_handle() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let later = now + Duration::from_mins(1);
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some((&quic_handle, &removed_handle)) = endpoint.handles.iter().next() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    endpoint.cancel_create_connection_command(1, 0.0, now);
    endpoint.handle_timeout(60.0, later);

    endpoint.create_connection(
        2,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        later,
    );

    assert!(
        endpoint
            .handles
            .get(&quic_handle)
            .is_some_and(|handle| *handle != removed_handle)
    );
}

#[test]
fn test_create_connection_exceeding_max_connections_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    endpoint.base_configuration.max_connections = 1;
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    endpoint.create_connection(
        2,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::ConnectionSpawned { .. },
            TransportEvent::CommandFailed {
                command_id: 2,
                error: CommandError::ConnectionTerminated { error: None },
                reason,
            }
        ] if reason == "wt_connection validate exceeded"
    ));
    assert_eq!(endpoint.connections.len(), 1);
}

#[test]
fn test_create_connection_on_server_endpoint_reports_command_failed() {
    let mut endpoint = create_test_server_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed {
            command_id: 1,
            error: CommandError::Invalid,
            ..
        })
    ));
}

#[test]
fn test_create_connection_sets_session_request_authority() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 4433);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost:4433".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = client.poll_transport_event() else {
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

    client.handle_protocol_event(
        handle,
        Some(2),
        ProtocolEvent::UserCreateSession {
            command_id: 2,
            headers: vec![],
            path: "/".to_owned(),
            wt_available_protocols: None,
        },
        0.0,
        now,
    );
    deliver_transmits(&mut client, &mut server, client_address, now);

    assert!(
        drain_transport_events(&mut server)
            .iter()
            .any(|event| matches!(
                event,
                TransportEvent::ConnectionEffects { effects, .. }
                    if effects.iter().any(|effect| matches!(
                        effect,
                        Effect::EmitSessionEvent {
                            event: SessionEvent::RequestReceived { headers, .. },
                            ..
                        } if headers.iter().any(|(key, value)| {
                            key.as_ref() == b":authority" && value.as_ref() == b"localhost:4433"
                        })
                    ))
            ))
    );
}

#[rstest]
#[case("127.0.0.1", 8080)]
#[case("localhost", 443)]
fn test_create_connection_spawns_connection_and_routes_correctly(
    #[case] host: &str,
    #[case] port: u16,
) {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        host.to_owned(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::ConnectionSpawned { .. }]
    ));
    assert!(matches!(
        endpoint.poll_transmit(usize::MAX, 0.0, now),
        Some(transmit) if transmit.destination == remote_address
    ));
}

#[test]
fn test_create_connection_with_invalid_remote_address_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let invalid_address = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![invalid_address],
        "localhost".to_owned(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::CommandFailed {
            command_id: 1,
            error: CommandError::ConnectionTerminated { error: None },
            reason,
        }] if reason == "wt_connection create failed"
    ));
}

#[test]
fn test_create_connection_with_invalid_remote_address_starts_next_address() {
    let mut endpoint = create_test_client_endpoint();
    let invalid_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![invalid_address, remote_address],
        "localhost".to_owned(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::ConnectionSpawned { .. }]
    ));
    assert!(matches!(
        endpoint.poll_transmit(usize::MAX, 0.0, now),
        Some(transmit) if transmit.destination == remote_address
    ));
}

#[test]
fn test_create_connection_with_invalid_server_name_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        String::new(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::CommandFailed {
            command_id: 1,
            error: CommandError::Invalid,
            reason,
        }] if reason == "tls_server_name validate invalid"
    ));
}

#[test]
fn test_create_connection_without_local_address_family_reports_command_failed() {
    let local_addresses = vec![SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0)];
    let Ok(mut endpoint) =
        TransportEndpoint::new_client(mock_client_configuration(), local_addresses, false)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let remote_address = SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 443);
    let now = Instant::now();

    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::CommandFailed {
            command_id: 1,
            error: CommandError::ConnectionTerminated { error: None },
            reason,
        }] if reason == "runtime_socket resolve failed"
    ));
}

#[test]
fn test_handle_datagram_accepts_new_connection() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );

    deliver_transmits(&mut client, &mut server, client_address, now);
    loop {
        if deliver_transmits(&mut server, &mut client, server_address, now).is_empty() {
            break;
        }
        deliver_transmits(&mut client, &mut server, client_address, now);
    }

    assert!(matches!(
        drain_transport_events(&mut server).first(),
        Some(TransportEvent::ConnectionSpawned { .. })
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
                        Effect::CompleteUserCommand { command_id: 1, .. }
                    ))
            ))
    );
}

#[test]
fn test_handle_datagram_after_shutdown_refuses() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    server.shutdown(0.0, now);
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );

    let responses = deliver_transmits(&mut client, &mut server, client_address, now);

    assert!(!responses.is_empty());
    assert!(responses.iter().all(|response| matches!(
        response,
        Some(transmit) if transmit.destination == client_address
    )));
    assert!(server.connections.is_empty());
}

#[rstest]
#[case(false, vec![SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444)])]
#[case(true, vec![])]
fn test_handle_datagram_closed_attempt_fails_command_without_remaining_addresses(
    #[case] expected_failed: bool,
    #[case] remaining_addresses: Vec<SocketAddr>,
) {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    server.base_configuration.max_connections = 0;
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let mut remote_addresses = vec![server_address];
    remote_addresses.extend(remaining_addresses);
    client.create_connection(
        1,
        "localhost".to_owned(),
        remote_addresses,
        "localhost".to_owned(),
        now,
    );
    let responses = deliver_transmits(&mut client, &mut server, client_address, now);
    let [.., Some(transmit)] = responses.as_slice() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let data = BytesMut::from(
        server
            .transmit_workspace()
            .get(..transmit.size)
            .unwrap_or_default(),
    );

    client.handle_datagram(server_address, None, None, data, 0.0, now);

    assert_eq!(
        drain_transport_events(&mut client)
            .iter()
            .any(|event| matches!(
                event,
                TransportEvent::CommandFailed {
                    command_id: 1,
                    error: CommandError::ConnectionTerminated { error: Some(error) },
                    reason,
                } if error.termination == ConnectionTermination::PeerClose
                    && reason == "wt_connection establish failed"
            )),
        expected_failed
    );
    assert_eq!(
        client.create_connection_commands.contains_key(&1),
        !expected_failed
    );
}

#[test]
fn test_handle_datagram_complete_client_hello_processes_endpoint_events() {
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let now = Instant::now();
    let data = create_complete_client_hello_datagram();

    server.handle_datagram(client_address, None, None, data, 0.0, now);

    assert!(
        server
            .connections
            .values_mut()
            .all(|connection| connection.poll_endpoint_events().is_none())
    );
    assert!(matches!(
        drain_transport_events(&mut server).as_slice(),
        [TransportEvent::ConnectionSpawned { .. }]
    ));
}

#[test]
fn test_handle_datagram_established_attempt_closes_other_attempts() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let unreachable_address = SocketAddr::new(Ipv4Addr::new(192, 0, 2, 1).into(), 443);
    let start = Instant::now();
    let now = start + Duration::from_secs_f64(0.25);
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![unreachable_address, server_address],
        "localhost".to_owned(),
        start,
    );
    client.handle_timeout(0.25, now);
    let events = drain_transport_events(&mut client);
    let [
        TransportEvent::ConnectionSpawned {
            handle: closed_handle,
        },
        TransportEvent::ConnectionSpawned {
            handle: established_handle,
        },
    ] = events.as_slice()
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

    let events = drain_transport_events(&mut client);
    assert!(events.iter().any(|event| matches!(
        event,
        TransportEvent::ConnectionEffects { effects, handle }
            if handle == established_handle && matches!(
                effects.as_slice(),
                [Effect::CompleteUserCommand {
                    command_id: 1,
                    result: CommandResult::ConnectionHandle(connection_handle),
                }] if connection_handle == established_handle
            )
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        TransportEvent::ConnectionEffects { effects, handle }
            if handle == closed_handle && matches!(
                effects.as_slice(),
                [Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        h3_error_code: Some(ERR_H3_GREASE | ERR_H3_NO_ERROR),
                        ..
                    },
                    ..
                }]
            )
    )));
    assert!(client.create_connection_commands.is_empty());
}

#[test]
fn test_handle_datagram_exceeding_max_connections_refuses() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    server.base_configuration.max_connections = 0;
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );

    let responses = deliver_transmits(&mut client, &mut server, client_address, now);

    assert!(!responses.is_empty());
    assert!(responses.iter().all(|response| matches!(
        response,
        Some(transmit) if transmit.destination == client_address
    )));
    assert!(server.connections.is_empty());
}

#[test]
fn test_handle_datagram_initial_with_close_reports_termination() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    client.cancel_create_connection_command(1, 0.0, now);

    let responses = deliver_transmits(&mut client, &mut server, client_address, now);

    assert_eq!(responses.len(), 1);
    assert!(matches!(
        drain_transport_events(&mut server).as_slice(),
        [
            TransportEvent::ConnectionSpawned { handle },
            TransportEvent::ConnectionEffects {
                effects,
                handle: event_handle,
            }
        ] if event_handle == handle
            && matches!(
                effects.as_slice(),
                [Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        termination: ConnectionTermination::PeerClose,
                        ..
                    },
                    ..
                }]
            )
    ));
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

#[rstest]
#[case(false)]
#[case(true)]
fn test_handle_datagram_stateless_reset_removes_connection(#[case] is_client: bool) {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let later = now + Duration::from_mins(1);
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    loop {
        let server_responses = deliver_transmits(&mut client, &mut server, client_address, now);
        let client_responses = deliver_transmits(&mut server, &mut client, server_address, now);
        if server_responses.is_empty() && client_responses.is_empty() {
            break;
        }
    }
    let (endpoint, peer, local_address, remote_address) = if is_client {
        (&mut client, &mut server, client_address, server_address)
    } else {
        (&mut server, &mut client, server_address, client_address)
    };
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    drain_transport_events(endpoint);
    peer.shutdown(0.0, now);
    peer.handle_timeout(60.0, later);
    endpoint.handle_protocol_event(
        handle,
        Some(2),
        ProtocolEvent::UserDrainConnection { command_id: 2 },
        60.0,
        later,
    );
    drain_transport_events(endpoint);
    let responses = deliver_transmits(endpoint, peer, local_address, later);
    let [Some(transmit)] = responses.as_slice() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let data = BytesMut::from(
        peer.transmit_workspace()
            .get(..transmit.size)
            .unwrap_or_default(),
    );

    endpoint.handle_datagram(remote_address, None, None, data, 60.0, later);

    assert!(endpoint.handles.is_empty());
    assert!(endpoint.connections.is_empty());
    assert!(matches!(
        drain_transport_events(endpoint).as_slice(),
        [TransportEvent::ConnectionEffects {
            effects,
            handle: event_handle,
        }] if *event_handle == handle
            && matches!(
                effects.as_slice(),
                [Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        termination: ConnectionTermination::StatelessReset,
                        ..
                    },
                    ..
                }]
            )
    ));
}

#[test]
fn test_handle_datagram_unauthenticated_initial_returns_none() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    let Some(initial) = client.poll_transmit(1, 0.0, now) else {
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
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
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
fn test_handle_protocol_event_with_invalid_handle_returns_command() {
    let mut endpoint = create_test_client_endpoint();
    let handle = 999;
    let event = ProtocolEvent::UserGetConnectionDiagnostics { command_id: 100 };
    let now = Instant::now();

    endpoint.handle_protocol_event(handle, Some(100), event, 0.0, now);

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [TransportEvent::ConnectionEffects {
            effects,
            handle: event_handle,
        }] if *event_handle == handle
            && matches!(
                effects.as_slice(),
                [Effect::ReturnUserCommand { command_id: 100 }]
            )
    ));
}

#[test]
fn test_handle_protocol_event_with_invalid_handle_without_command_reports_nothing() {
    let mut endpoint = create_test_client_endpoint();
    let handle = 999;
    let event = ProtocolEvent::UserCancelCreateSessionCommand { command_id: 100 };
    let now = Instant::now();

    endpoint.handle_protocol_event(handle, None, event, 0.0, now);

    assert!(endpoint.poll_transport_event().is_none());
}

#[test]
fn test_handle_protocol_event_yielding_effects_collects_properly() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let event = ProtocolEvent::UserGetConnectionDiagnostics { command_id: 100 };

    endpoint.handle_protocol_event(handle, Some(100), event, 0.0, now);

    assert!(matches!(
        endpoint.poll_transport_event(),
        Some(TransportEvent::ConnectionEffects { effects, .. })
            if effects.iter().any(|effect| matches!(
                effect,
                Effect::CompleteUserCommand { command_id: 100, .. }
            ))
    ));
}

#[test]
fn test_handle_timeout_closed_attempt_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(endpoint.poll_transmit(usize::MAX, 0.0, now).is_some());

    endpoint.handle_timeout(120.0, now + Duration::from_mins(2));

    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::ConnectionEffects {
                handle: event_handle,
                ..
            },
            TransportEvent::CommandFailed {
                command_id: 1,
                error: CommandError::ConnectionTerminated { error: Some(error) },
                reason,
            }
        ] if *event_handle == handle
            && error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection establish failed"
    ));
    assert!(endpoint.create_connection_commands.is_empty());
}

#[test]
fn test_handle_timeout_exceeding_max_connections_postpones_connection_attempt() {
    let mut endpoint = create_test_client_endpoint();
    endpoint.base_configuration.max_connections = 1;
    let remote_address1 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let remote_address2 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444);
    let connection_attempt_delay = Duration::from_secs_f64(0.25);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address1, remote_address2],
        "localhost".to_owned(),
        now,
    );

    endpoint.handle_timeout(0.25, now + connection_attempt_delay);

    assert_eq!(endpoint.connections.len(), 1);
    assert_eq!(
        endpoint.poll_timeout(),
        Some(now + connection_attempt_delay + connection_attempt_delay)
    );
}

#[test]
fn test_handle_timeout_removes_drained_connection() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    endpoint.handle_protocol_event(
        handle,
        Some(2),
        ProtocolEvent::UserCloseConnection {
            command_id: 2,
            error_code: 0,
            reason: None,
        },
        0.0,
        now,
    );

    endpoint.handle_timeout(60.0, now + Duration::from_mins(1));

    assert!(endpoint.connections.is_empty());
    assert!(endpoint.handles.is_empty());
}

#[test]
fn test_handle_timeout_reports_connection_effects() {
    let mut client = create_test_client_endpoint();
    let mut server = create_test_server_endpoint();
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = client.poll_transport_event() else {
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
            effects,
            handle: event_handle,
        }] if *event_handle == handle
            && effects.iter().any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        termination: ConnectionTermination::IdleTimeout,
                        ..
                    },
                    ..
                }
            ))
    ));
}

#[rstest]
#[case(Duration::from_secs_f64(0.1), 1)]
#[case(Duration::from_secs_f64(0.25), 2)]
fn test_handle_timeout_starts_connection_attempt_after_delay(
    #[case] elapsed: Duration,
    #[case] expected_connections: usize,
) {
    let mut endpoint = create_test_client_endpoint();
    let remote_address1 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let remote_address2 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address1, remote_address2],
        "localhost".to_owned(),
        now,
    );

    endpoint.handle_timeout(elapsed.as_secs_f64(), now + elapsed);

    assert_eq!(endpoint.connections.len(), expected_connections);
}

#[test]
fn test_handle_timeout_with_no_connections_reports_nothing() {
    let mut endpoint = create_test_client_endpoint();
    let now = Instant::now();

    endpoint.handle_timeout(0.0, now);

    assert!(endpoint.poll_transport_event().is_none());
}

#[rstest]
#[case(
    &["127.0.0.1:1", "[::1]:1", "[::1]:2"],
    &["127.0.0.1:1", "[::1]:1", "[::1]:2"]
)]
#[case(
    &["[::1]:1", "127.0.0.1:1", "[::1]:2", "127.0.0.1:2", "127.0.0.1:3"],
    &["[::1]:1", "[::1]:2", "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"]
)]
#[case(
    &["[::1]:1", "127.0.0.1:1", "[::1]:2", "[::1]:3"],
    &["[::1]:1", "[::1]:2", "[::1]:3", "127.0.0.1:1"]
)]
fn test_interleave_addresses_alternates_address_families(
    #[case] expected_addresses: &[&str],
    #[case] remote_addresses: &[&str],
) {
    let expected_addresses: Vec<SocketAddr> = expected_addresses
        .iter()
        .filter_map(|expected_address| expected_address.parse().ok())
        .collect();
    let remote_addresses: Vec<SocketAddr> = remote_addresses
        .iter()
        .filter_map(|remote_address| remote_address.parse().ok())
        .collect();

    let interleaved_addresses = TransportEndpoint::interleave_addresses(remote_addresses);

    assert_eq!(interleaved_addresses, expected_addresses);
}

#[test]
fn test_local_addresses_returns_given_addresses() {
    let endpoint = create_test_client_endpoint();

    let local_addresses = endpoint.local_addresses();

    assert_eq!(local_addresses, mock_local_addresses());
}

#[rstest]
#[case::invalid_cafile(
    RustClientConfiguration {
        cafile: Some(PathBuf::from("/non/existent/ca.pem")),
        verify_server_certificate: true,
        ..mock_client_configuration()
    },
    ErrorKind::NotFound
)]
#[case::invalid_max_udp_payload_size(
    RustClientConfiguration {
        base: RustBaseConfiguration {
            max_udp_payload_size: 0,
            ..mock_base_configuration()
        },
        ..mock_client_configuration()
    },
    ErrorKind::InvalidInput
)]
fn test_new_client_with_invalid_configuration_returns_error(
    #[case] configuration: RustClientConfiguration,
    #[case] expected_kind: ErrorKind,
) {
    let result = TransportEndpoint::new_client(configuration, mock_local_addresses(), false);

    assert!(matches!(result, Err(e) if e.kind() == expected_kind));
}

#[test]
fn test_new_server_enables_early_events() {
    let endpoint = create_test_server_endpoint();

    assert!(endpoint.early_event_parameters.is_some());
}

#[rstest]
#[case::invalid_certfile(
    RustServerConfiguration {
        certfile: PathBuf::from("/non/existent/cert.pem"),
        ..mock_server_configuration()
    },
    ErrorKind::NotFound
)]
#[case::invalid_max_udp_payload_size(
    RustServerConfiguration {
        base: RustBaseConfiguration {
            max_udp_payload_size: 0,
            ..mock_base_configuration()
        },
        ..mock_server_configuration()
    },
    ErrorKind::InvalidInput
)]
fn test_new_server_with_invalid_configuration_returns_error(
    #[case] configuration: RustServerConfiguration,
    #[case] expected_kind: ErrorKind,
) {
    let result = TransportEndpoint::new_server(configuration, mock_local_addresses(), false);

    assert!(matches!(result, Err(e) if e.kind() == expected_kind));
}

#[test]
fn test_poll_timeout_with_multiple_connections_returns_minimum() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address1 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let remote_address2 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address1],
        "localhost".to_owned(),
        now,
    );
    endpoint.create_connection(
        2,
        "localhost".to_owned(),
        vec![remote_address2],
        "localhost".to_owned(),
        now,
    );
    assert!(matches!(
        endpoint.poll_transmit(usize::MAX, 0.0, now),
        Some(transmit) if transmit.destination == remote_address1
    ));
    let Some(first_timeout) = endpoint.poll_timeout() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(matches!(
        endpoint.poll_transmit(usize::MAX, 0.0, now + Duration::from_millis(100)),
        Some(transmit) if transmit.destination == remote_address2
    ));

    let timeout = endpoint.poll_timeout();

    assert_eq!(timeout, Some(first_timeout));
    assert_eq!(endpoint.connections.len(), 2);
}

#[test]
fn test_poll_timeout_with_no_connections_returns_none() {
    let mut endpoint = create_test_client_endpoint();

    let timeout = endpoint.poll_timeout();

    assert!(timeout.is_none());
}

#[test]
fn test_poll_timeout_with_pending_address_returns_next_attempt_time() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address1 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let remote_address2 = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 444);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address1, remote_address2],
        "localhost".to_owned(),
        now,
    );

    let timeout = endpoint.poll_timeout();

    assert_eq!(timeout, Some(now + Duration::from_secs_f64(0.25)));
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
    let Ok(mut client) = TransportEndpoint::new_client(
        mock_client_configuration(),
        mock_local_addresses(),
        may_fragment,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(mut server) = TransportEndpoint::new_server(
        mock_server_configuration(),
        mock_local_addresses(),
        may_fragment,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let client_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000);
    let server_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let mut max_size = 0;
    client.create_connection(
        1,
        "localhost".to_owned(),
        vec![server_address],
        "localhost".to_owned(),
        now,
    );
    let (source, destination, source_address, destination_address) = if is_client {
        (&mut client, &mut server, client_address, server_address)
    } else {
        (&mut server, &mut client, server_address, client_address)
    };

    loop {
        let mut is_delivered = false;
        while let Some(transmit) = source.poll_transmit(1, 0.0, now) {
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
fn test_poll_transmit_terminated_connection_reports_command_failed() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    let token_store = QuicTokenMemoryCache::default();
    token_store.insert("localhost", Bytes::from_static(&[0; 1200]));
    let Some((configuration, _)) = &mut endpoint.client_configuration else {
        assert_eq!("some", "none");
        unreachable!()
    };
    configuration.token_store(Arc::new(token_store));
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };

    let transmit = endpoint.poll_transmit(usize::MAX, 0.0, now);

    assert!(transmit.is_none());
    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::ConnectionEffects {
                handle: event_handle,
                ..
            },
            TransportEvent::CommandFailed {
                command_id: 1,
                error: CommandError::ConnectionTerminated { error: Some(error) },
                reason,
            }
        ] if *event_handle == handle
            && error.termination == ConnectionTermination::LocalClose
            && reason == "wt_connection establish failed"
    ));
    assert!(endpoint.connections.is_empty());
    assert!(endpoint.handles.is_empty());
}

#[test]
fn test_poll_transmit_with_no_connections_returns_none() {
    let mut endpoint = create_test_client_endpoint();
    let now = Instant::now();

    let transmit = endpoint.poll_transmit(usize::MAX, 0.0, now);

    assert!(transmit.is_none());
}

#[test]
fn test_routing_with_active_connection() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let event = ProtocolEvent::InternalPruneEarlyEvents;
    let future_time = now + Duration::from_secs_f64(60.0);

    endpoint.handle_protocol_event(handle, None, event, 0.0, now);
    let earliest_timeout = endpoint.poll_timeout();
    endpoint.handle_timeout(60.0, future_time);
    let transmit = endpoint.poll_transmit(usize::MAX, 0.0, now);
    assert!(endpoint.poll_transport_event().is_none());
    assert!(earliest_timeout.is_none());
    assert!(transmit.is_some());
    assert_eq!(endpoint.connections.len(), 1);
}

#[test]
fn test_shutdown_closes_connections_through_protocol_core() {
    let mut endpoint = create_test_client_endpoint();
    let remote_address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443);
    let now = Instant::now();
    endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) = endpoint.poll_transport_event() else {
        assert_eq!("some", "none");
        unreachable!()
    };

    endpoint.shutdown(0.0, now);

    assert!(endpoint.is_shutdown());
    assert!(endpoint.has_connections());
    assert!(matches!(
        drain_transport_events(&mut endpoint).as_slice(),
        [
            TransportEvent::CommandFailed {
                command_id: 1,
                error: CommandError::ConnectionTerminated { error: None },
                reason,
            },
            TransportEvent::ConnectionEffects {
                effects,
                handle: event_handle,
            }
        ] if reason == "wt_connection establish failed"
            && *event_handle == handle
            && matches!(
                effects.as_slice(),
                [Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        h3_error_code: Some(ERR_H3_GREASE | ERR_H3_NO_ERROR),
                        ..
                    },
                    ..
                }]
            )
    ));
}

#[test]
fn test_transmit_workspace_is_initially_empty() {
    let endpoint = create_test_client_endpoint();

    let workspace = endpoint.transmit_workspace();

    assert!(workspace.is_empty());
}

//! Unit tests for the `crate::transport::connection` module.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use quinn_proto::crypto::rustls::{
    QuicClientConfig as QuicCryptoClientConfig, QuicServerConfig as QuicCryptoServerConfig,
};
use quinn_proto::{
    ClientConfig as QuicClientConfig, Connection as QuicConnection,
    ConnectionHandle as QuicConnectionHandle, DatagramEvent as QuicDatagramEvent, Dir as QuicDir,
    Endpoint as QuicEndpoint, EndpointConfig as QuicEndpointConfig,
    ServerConfig as QuicServerConfig, StreamId as QuicStreamId, Transmit as QuicTransmit,
    TransportConfig as QuicTransportConfig, VarInt as QuicVarInt,
};
use rcgen::generate_simple_self_signed;
use rstest::rstest;
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::version::TLS13;
use rustls::{ClientConfig, RootCertStore, ServerConfig};

use super::*;
use crate::common::constants::{
    ERR_H3_DATAGRAM_ERROR, ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_INTERNAL_ERROR,
    ERR_WT_REQUIREMENTS_NOT_MET, QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT, UDP_IPV4_PAYLOAD_SIZE_LIMIT,
};
use crate::common::types::ErrorSource;
use crate::protocol::engine::{EngineParameters, WebTransportEngine};
use crate::protocol::events::{CommandResult, Effect, ProtocolEvent};
use crate::protocol::{ConnectionEvent, EarlyEventParameters};
use crate::tls::certificate::NoCertificateVerification;

struct ConnectedPair {
    client: TransportConnection,
    client_endpoint: QuicEndpoint,
    client_handle: QuicConnectionHandle,
    now: Instant,
    server: TransportConnection,
    server_endpoint: QuicEndpoint,
    server_handle: QuicConnectionHandle,
}

impl ConnectedPair {
    fn drive(&mut self) {
        let mut workspace = Vec::new();

        loop {
            let mut is_progressed = false;

            while let Some(transmit) =
                self.client
                    .poll_transmit(&mut workspace, usize::MAX, self.now)
            {
                is_progressed = true;
                deliver(
                    &workspace,
                    &transmit,
                    client_address(),
                    &mut self.server_endpoint,
                    &mut self.server,
                    self.now,
                );
                workspace.clear();
            }

            while let Some(transmit) =
                self.server
                    .poll_transmit(&mut workspace, usize::MAX, self.now)
            {
                is_progressed = true;
                deliver(
                    &workspace,
                    &transmit,
                    server_address(),
                    &mut self.client_endpoint,
                    &mut self.client,
                    self.now,
                );
                workspace.clear();
            }

            for (connection, endpoint, handle) in [
                (
                    &mut self.client,
                    &mut self.client_endpoint,
                    self.client_handle,
                ),
                (
                    &mut self.server,
                    &mut self.server_endpoint,
                    self.server_handle,
                ),
            ] {
                while let Some(event) = connection.poll_endpoint_events() {
                    if let Some(event) = endpoint.handle_event(handle, event) {
                        connection.handle_quic_connection_event(event, 0.0, self.now);
                    }
                }
            }

            if is_progressed {
                continue;
            }

            let deadline = self.now + Duration::from_millis(100);
            let Some(timeout) = [self.client.poll_timeout(), self.server.poll_timeout()]
                .into_iter()
                .flatten()
                .filter(|&timeout| timeout <= deadline)
                .min()
            else {
                break;
            };
            self.now = self.now.max(timeout);
            self.client.handle_timeout(0.0, self.now);
            self.server.handle_timeout(0.0, self.now);
        }
    }
}

fn client_address() -> SocketAddr {
    SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 50000)
}

fn create_client_config() -> QuicClientConfig {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let Ok(builder) = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&TLS13])
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let root_store = RootCertStore::empty();
    let mut crypto = builder
        .with_root_certificates(root_store)
        .with_no_client_auth();
    crypto
        .dangerous()
        .set_certificate_verifier(Arc::new(NoCertificateVerification::new(&provider)));
    let Ok(crypto) = QuicCryptoClientConfig::try_from(crypto) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut client_config = QuicClientConfig::new(Arc::new(crypto));
    client_config.transport_config(Arc::new(QuicTransportConfig::default()));

    client_config
}

fn create_connected_pair(server_transport_config: QuicTransportConfig) -> ConnectedPair {
    let mut pair = create_pair(server_transport_config);

    assert!(!pair.client.connection.is_handshaking());
    assert!(!pair.server.connection.is_handshaking());
    for connection in [&mut pair.client, &mut pair.server] {
        assert!(matches!(
            drain_effects(connection).as_slice(),
            [Effect::EmitConnectionEvent {
                event: ConnectionEvent::Established,
                ..
            }]
        ));
    }

    pair
}

fn create_dummy_quic_connection() -> QuicConnection {
    let mut endpoint =
        QuicEndpoint::new(Arc::new(QuicEndpointConfig::default()), None, false, None);

    let Ok((_, connection)) = endpoint.connect(
        Instant::now(),
        create_client_config(),
        server_address(),
        "localhost",
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    connection
}

fn create_pair(server_transport_config: QuicTransportConfig) -> ConnectedPair {
    let now = Instant::now();
    let mut client_endpoint =
        QuicEndpoint::new(Arc::new(QuicEndpointConfig::default()), None, false, None);
    let mut server_endpoint = QuicEndpoint::new(
        Arc::new(QuicEndpointConfig::default()),
        Some(Arc::new(create_server_config(server_transport_config))),
        false,
        None,
    );

    let Ok((client_handle, quic)) =
        client_endpoint.connect(now, create_client_config(), server_address(), "localhost")
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut client = create_transport_connection(Some("localhost".to_owned()), quic, now);

    let mut workspace = Vec::new();
    let Some(transmit) = client.poll_transmit(&mut workspace, 1, now) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut response = Vec::new();
    let Some(QuicDatagramEvent::NewConnection(incoming)) = server_endpoint.handle(
        now,
        client_address(),
        None,
        None,
        BytesMut::from(workspace.get(..transmit.size).unwrap_or_default()),
        &mut response,
    ) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let Ok((server_handle, quic)) = server_endpoint.accept(incoming, now, &mut response, None)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let server = create_transport_connection(None, quic, now);

    let mut pair = ConnectedPair {
        client,
        client_endpoint,
        client_handle,
        now,
        server,
        server_endpoint,
        server_handle,
    };
    pair.drive();

    pair
}

fn create_server_config(transport_config: QuicTransportConfig) -> QuicServerConfig {
    let Ok(certified_key) = generate_simple_self_signed(vec!["localhost".to_owned()]) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let certificate = certified_key.cert.der().clone();
    let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
        certified_key.signing_key.serialize_der(),
    ));
    let provider = Arc::new(aws_lc_rs::default_provider());
    let Ok(builder) =
        ServerConfig::builder_with_provider(provider).with_protocol_versions(&[&TLS13])
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(crypto) = builder
        .with_no_client_auth()
        .with_single_cert(vec![certificate], private_key)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(crypto) = QuicCryptoServerConfig::try_from(crypto) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut server_config = QuicServerConfig::with_crypto(Arc::new(crypto));
    server_config.transport_config(Arc::new(transport_config));

    server_config
}

fn create_test_connection() -> TransportConnection {
    let quic = create_dummy_quic_connection();
    let now = Instant::now();

    create_transport_connection(Some("localhost".to_owned()), quic, now)
}

fn create_test_engine(authority: Option<String>) -> WebTransportEngine {
    let parameters = EngineParameters {
        close_timeout: 5.0,
        early_event_parameters: authority.is_none().then_some(EarlyEventParameters {
            early_event_ttl: 5.0,
            max_connection_early_events: 1000,
            max_session_early_events: 100,
        }),
        initial_max_data: 4 * 1024 * 1024,
        initial_max_streams_bidi: 10,
        initial_max_streams_uni: 10,
        max_capsule_size: 65536,
        max_field_section_size: 65536,
        max_pending_datagrams: 100,
        max_pending_streams: 10,
        max_sessions: 10,
        max_streams_bidi: 100,
        max_write_buffer_size: 1024 * 1024,
        pending_datagram_ttl: None,
        session_receive_window: 4 * 1024 * 1024,
    };

    WebTransportEngine::new(42, authority, parameters)
}

fn create_transport_connection(
    authority: Option<String>,
    quic: QuicConnection,
    now: Instant,
) -> TransportConnection {
    let early_event_ttl = authority.is_none().then_some(Duration::from_secs(5));

    TransportConnection::new(quic, create_test_engine(authority), early_event_ttl, now)
}

fn deliver(
    workspace: &[u8],
    transmit: &QuicTransmit,
    source_address: SocketAddr,
    endpoint: &mut QuicEndpoint,
    connection: &mut TransportConnection,
    now: Instant,
) {
    let payload = workspace.get(..transmit.size).unwrap_or_default();
    let segment_size = transmit.segment_size.unwrap_or(transmit.size);

    for datagram in payload.chunks(segment_size) {
        let mut response = Vec::new();
        if let Some(QuicDatagramEvent::ConnectionEvent(_, event)) = endpoint.handle(
            now,
            source_address,
            None,
            None,
            BytesMut::from(datagram),
            &mut response,
        ) {
            connection.handle_quic_connection_event(event, 0.0, now);
        }
    }
}

fn drain_effects(connection: &mut TransportConnection) -> Vec<Effect> {
    let mut effects = Vec::new();

    while let Some(effect) = connection.poll_effect() {
        effects.push(effect);
    }

    effects
}

fn open_server_webtransport_stream(pair: &mut ConnectedPair, payload: &[u8]) -> QuicStreamId {
    pair.client.handle_protocol_event(
        ProtocolEvent::UserCreateSession {
            command_id: 1,
            headers: vec![],
            path: "/".to_owned(),
            wt_available_protocols: None,
        },
        0.0,
        pair.now,
    );
    pair.drive();
    let Some(stream_id) = pair.server.connection.streams().open(QuicDir::Uni) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut data = vec![0x40, 0x54, 0x00];
    data.extend_from_slice(payload);
    let mut send_stream = pair.server.connection.send_stream(stream_id);
    assert!(
        send_stream
            .write(&data)
            .is_ok_and(|written| written == data.len())
    );
    pair.drive();

    stream_id
}

fn server_address() -> SocketAddr {
    SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443)
}

#[test]
fn test_flush_stream_blocked_resumes_on_writable() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Uni) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut payload = BytesMut::new();
    payload.put_slice(&[0x40, 0x54, 0x00]);
    payload.put_slice(&vec![0u8; 4 * 1024 * 1024]);
    let mut event_queue = VecDeque::new();

    pair.client.process_effects(
        vec![Effect::SendQuicStreamData {
            data: payload.freeze(),
            end_stream: true,
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(event_queue.is_empty());
    assert!(pair.client.send_buffers.contains_key(&stream_id));

    let mut received = 0;
    let mut stream_ended = false;
    while !stream_ended {
        pair.drive();
        let mut stream = pair.server.connection.recv_stream(stream_id);
        let Ok(mut chunks) = stream.read(true) else {
            assert_eq!("ok", "err");
            unreachable!()
        };
        loop {
            match chunks.next(usize::MAX) {
                Err(_) => break,
                Ok(None) => {
                    stream_ended = true;
                    break;
                }
                Ok(Some(chunk)) => received += chunk.bytes.len(),
            }
        }
        let _transmit = chunks.finalize();
    }
    pair.drive();

    assert_eq!(received, 4 * 1024 * 1024);
    assert!(!pair.client.send_buffers.contains_key(&stream_id));
}

#[test]
fn test_flush_stream_closed_stream_discards_buffer() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Uni) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut event_queue = VecDeque::new();
    pair.client.process_effects(
        vec![Effect::ResetQuicStream {
            error_code: 0,
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );
    let mut buffer = SendBuffer::default();
    buffer.chunks.push_back(Bytes::from_static(b"data"));
    pair.client.send_buffers.insert(stream_id, buffer);

    let event = pair.client.flush_stream(stream_id);

    assert!(event.is_none());
    assert!(!pair.client.send_buffers.contains_key(&stream_id));
}

#[test]
fn test_flush_stream_end_stream_buffer_removes_from_map() {
    let mut connection = create_test_connection();
    let stream_id = QuicStreamId::from(QuicVarInt::from_u32(1));
    let buffer = SendBuffer {
        end_stream: true,
        ..Default::default()
    };
    connection.send_buffers.insert(stream_id, buffer);

    let event = connection.flush_stream(stream_id);

    assert!(matches!(
        event,
        Some(ProtocolEvent::QuicStreamDataSent { stream_id: 1 })
    ));
    assert!(!connection.send_buffers.contains_key(&stream_id));
}

#[test]
fn test_flush_stream_without_buffer_returns_none() {
    let mut connection = create_test_connection();
    let stream_id = QuicStreamId::from(QuicVarInt::from_u32(1));

    let event = connection.flush_stream(stream_id);

    assert!(event.is_none());
}

#[test]
fn test_handle_protocol_event_dispatches_cleanly() {
    let mut connection = create_test_connection();
    let event = ProtocolEvent::InternalPruneEarlyEvents;

    connection.handle_protocol_event(event, 0.0, Instant::now());

    assert!(connection.pending_effects.is_empty());
}

#[test]
fn test_handle_timeout_due_close_time_closes_connection() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let now = Instant::now();
    let effects = vec![Effect::CloseQuicConnection {
        error_code: 7,
        reason: None,
        timeout: Some(0.001),
    }];
    connection.process_effects(effects, &mut event_queue, now);

    connection.handle_timeout(0.0, now + Duration::from_millis(1));

    assert!(connection.is_closed());
    assert!(connection.pending_close.is_none());
}

#[test]
fn test_handle_timeout_idle_connection_reports_termination() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());

    pair.client
        .handle_timeout(0.0, pair.now + Duration::from_mins(2));

    assert!(
        drain_effects(&mut pair.client)
            .iter()
            .any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        error_code: ERR_LIB_CONNECTION_STATE_ERROR,
                        ..
                    },
                    ..
                }
            ))
    );
}

#[test]
fn test_handle_timeout_past_early_event_prune_time_updates_next_ttl() {
    let quic = create_dummy_quic_connection();
    let engine = create_test_engine(None);
    let now = Instant::now();
    let interval = Duration::from_secs(2);
    let Some(past_time) = now.checked_sub(Duration::from_secs(3)) else {
        assert_eq!("valid", "underflow");
        unreachable!()
    };
    let mut connection = TransportConnection::new(quic, engine, Some(interval), past_time);

    connection.handle_timeout(0.0, now);

    assert_eq!(
        connection.early_event_prune,
        Some((now + interval, interval))
    );
}

#[test]
fn test_is_closed_reflects_connection_close() {
    let mut connection = create_test_connection();
    let event = ProtocolEvent::InternalCloseConnection;

    assert!(!connection.is_closed());

    connection.handle_protocol_event(event, 0.0, Instant::now());

    assert!(connection.is_closed());
}

#[test]
fn test_is_handshaking_reflects_handshake_completion() {
    let connection = create_test_connection();
    let pair = create_connected_pair(QuicTransportConfig::default());

    assert!(connection.is_handshaking());
    assert!(!pair.client.is_handshaking());
}

#[test]
fn test_new_initialization_sets_correct_timer_states() {
    let quic = create_dummy_quic_connection();
    let engine = create_test_engine(None);
    let now = Instant::now();
    let early_event_ttl = Duration::from_secs(10);

    let connection = TransportConnection::new(quic, engine, Some(early_event_ttl), now);

    assert_eq!(
        connection.early_event_prune,
        Some((now + early_event_ttl, early_event_ttl))
    );
}

#[test]
fn test_poll_effect_returns_none_initially() {
    let mut connection = create_test_connection();

    assert!(connection.poll_effect().is_none());
}

#[test]
fn test_poll_endpoint_events_initially_returns_none() {
    let mut connection = create_test_connection();

    let endpoint_event = connection.poll_endpoint_events();

    assert!(endpoint_event.is_none());
}

#[test]
fn test_poll_timeout_connection_timer_precedes_timers() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(connection_timeout) = pair.server.connection.poll_timeout() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    pair.server.early_event_prune = Some((
        connection_timeout + Duration::from_hours(1),
        Duration::from_secs(5),
    ));

    let result = pair.server.poll_timeout();

    assert_eq!(result, Some(connection_timeout));
}

#[test]
fn test_poll_timeout_returns_early_event_prune_time() {
    let quic = create_dummy_quic_connection();
    let engine = create_test_engine(None);
    let now = Instant::now();
    let early_event_ttl = Duration::from_secs(5);
    let mut connection = TransportConnection::new(quic, engine, Some(early_event_ttl), now);

    let result = connection.poll_timeout();

    assert_eq!(result, Some(now + early_event_ttl));
}

#[test]
fn test_poll_transmit_limits_batch_to_udp_payload_size() {
    let mut connection = create_test_connection();
    let mut workspace = Vec::new();

    let transmit = connection.poll_transmit(&mut workspace, usize::MAX, Instant::now());

    assert!(transmit.is_some());
    assert!(
        u64::try_from(workspace.capacity())
            .is_ok_and(|capacity| capacity <= UDP_IPV4_PAYLOAD_SIZE_LIMIT)
    );
}

#[test]
fn test_poll_transmit_returns_padded_initial_packet() {
    let mut connection = create_test_connection();
    let mut workspace = Vec::new();

    let transmit = connection.poll_transmit(&mut workspace, usize::MAX, Instant::now());

    assert!(transmit.is_some());
    assert!(
        u64::try_from(workspace.len())
            .is_ok_and(|length| length >= QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT)
    );
}

#[test]
fn test_process_effects_close_quic_connection_already_closed_skipped() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![
        Effect::CloseQuicConnection {
            error_code: 0,
            reason: None,
            timeout: None,
        },
        Effect::CloseQuicConnection {
            error_code: 1,
            reason: None,
            timeout: None,
        },
    ];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicConnectionClosed { error_code: 0, .. })
    ));
    assert!(event_queue.is_empty());
}

#[test]
fn test_process_effects_close_quic_connection_replaces_deferred_close() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![
        Effect::CloseQuicConnection {
            error_code: 7,
            reason: None,
            timeout: Some(5.0),
        },
        Effect::CloseQuicConnection {
            error_code: 7,
            reason: None,
            timeout: None,
        },
    ];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(connection.is_closed());
    assert!(connection.pending_close.is_none());
    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicConnectionClosed { error_code: 7, .. })
    ));
}

#[test]
fn test_process_effects_close_quic_connection_reports_termination() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::CloseQuicConnection {
        error_code: 0,
        reason: None,
        timeout: None,
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(connection.pending_effects.is_empty());
    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicConnectionClosed {
            error_code: 0,
            reason,
        }) if reason.is_empty()
    ));
}

#[rstest]
#[case::borrowed(Cow::Borrowed("shutdown"))]
#[case::owned(Cow::Owned("shutdown".to_owned()))]
fn test_process_effects_close_quic_connection_with_reason_reports_termination(
    #[case] reason: Cow<'static, str>,
) {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::CloseQuicConnection {
        error_code: 0,
        reason: Some(reason),
        timeout: None,
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(connection.pending_effects.is_empty());
    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicConnectionClosed {
            error_code: 0,
            reason,
        }) if reason == "shutdown"
    ));
}

#[test]
fn test_process_effects_close_quic_connection_with_timeout_defers_close() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let now = Instant::now();
    let effects = vec![Effect::CloseQuicConnection {
        error_code: 7,
        reason: None,
        timeout: Some(0.001),
    }];

    connection.process_effects(effects, &mut event_queue, now);

    assert!(!connection.is_closed());
    assert!(event_queue.is_empty());
    assert!(matches!(
        connection.pending_close,
        Some((
            close_time,
            Effect::CloseQuicConnection {
                error_code: 7,
                reason: None,
                timeout: None,
            },
        )) if close_time == now + Duration::from_millis(1)
    ));
    assert_eq!(
        connection.poll_timeout(),
        Some(now + Duration::from_millis(1))
    );
}

#[rstest]
#[case::bidirectional(false, 0)]
#[case::unidirectional(true, 14)]
fn test_process_effects_create_quic_stream_opens_stream(
    #[case] is_unidirectional: bool,
    #[case] expected_stream_id: u64,
) {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::CreateQuicStream {
        command_id: Some(1),
        is_unidirectional,
        session_id: Some(0),
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamCreated {
            command_id: Some(1),
            is_unidirectional: bound_unidirectional,
            session_id: Some(0),
            stream_id,
        }) if stream_id == expected_stream_id && bound_unidirectional == is_unidirectional
    ));

    assert!(pair.client.send_buffers.is_empty());
}

#[test]
fn test_process_effects_create_quic_stream_unconnected_reports_blocked() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::CreateQuicStream {
        command_id: Some(1),
        is_unidirectional: false,
        session_id: Some(2),
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamBlocked {
            command_id: Some(1),
            is_unidirectional: false,
            session_id: Some(2),
        })
    ));
    assert!(event_queue.is_empty());
}

#[test]
fn test_process_effects_get_quic_max_datagram_size_connected_succeeds() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(max_size) = pair.client.connection.datagrams().max_size() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetQuicMaxDatagramSize {
        command_id: 1,
        header_length: 1,
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.client).as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 1,
            result: CommandResult::MaxDatagramSize(max_datagram_size),
        }] if u64::try_from(max_size - 1).is_ok_and(|expected| expected == *max_datagram_size)
    ));
}

#[test]
fn test_process_effects_get_quic_max_datagram_size_header_exceeded_fails() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetQuicMaxDatagramSize {
        command_id: 1,
        header_length: usize::MAX,
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.client).as_slice(),
        [Effect::FailUserCommand {
            command_id: 1,
            error_code: None,
            reason,
            source: ErrorSource::Datagram,
        }] if reason == "quic_datagram resolve exceeded"
    ));
}

#[test]
fn test_process_effects_get_quic_max_datagram_size_unconnected_fails() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetQuicMaxDatagramSize {
        command_id: 1,
        header_length: 1,
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut connection).as_slice(),
        [Effect::FailUserCommand {
            command_id: 1,
            error_code: None,
            reason,
            source: ErrorSource::Datagram,
        }] if reason == "quic_datagram resolve failed"
    ));
}

#[test]
fn test_process_effects_get_tls_keying_material_connected_succeeds() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    drain_effects(&mut pair.client);
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetTlsKeyingMaterial {
        command_id: 1,
        context: Bytes::from_static(b"context"),
        label: "label".to_owned(),
        length: 32,
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(matches!(
        pair.client.pending_effects.pop_front(),
        Some(Effect::CompleteUserCommand {
            command_id: 1,
            result: CommandResult::KeyingMaterial(material),
        }) if material.len() == 32
    ));
}

#[test]
fn test_process_effects_get_tls_keying_material_unconnected_fails() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetTlsKeyingMaterial {
        command_id: 1,
        context: Bytes::from_static(b"context"),
        label: "label".to_owned(),
        length: 32,
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(matches!(
        connection.pending_effects.pop_front(),
        Some(Effect::FailUserCommand {
            command_id: 1,
            error_code: Some(ERR_LIB_INTERNAL_ERROR),
            source: ErrorSource::Session,
            ..
        })
    ));
}

#[test]
fn test_process_effects_get_tls_peer_certificates_with_peer_identity_returns_certificates() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetTlsPeerCertificates { command_id: 1 }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.client).as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 1,
            result: CommandResult::PeerCertificates(peer_certificates),
        }] if matches!(peer_certificates.as_slice(), [certificate] if !certificate.is_empty())
    ));
}

#[test]
fn test_process_effects_get_tls_peer_certificates_without_peer_identity_returns_empty() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::GetTlsPeerCertificates { command_id: 1 }];

    pair.server
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.server).as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 1,
            result: CommandResult::PeerCertificates(peer_certificates),
        }] if peer_certificates.is_empty()
    ));
}

#[test]
fn test_process_effects_receive_quic_stop_sending_reports_stop_sending() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Bi) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(matches!(
        pair.client
            .connection
            .recv_stream(stream_id)
            .stop(QuicVarInt::from_u32(7)),
        Ok(())
    ));
    pair.drive();
    let mut event_queue = VecDeque::new();

    pair.server.process_effects(
        vec![Effect::ReceiveQuicStopSending {
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStopSendingReceived { error_code: 7, .. })
    ));
    assert!(event_queue.is_empty());
}

#[test]
fn test_process_effects_receive_quic_stop_sending_without_stop_sending_ignored() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Bi) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut send_stream = pair.client.connection.send_stream(stream_id);
    assert!(matches!(send_stream.write(&[0x40]), Ok(1)));
    pair.drive();
    let mut event_queue = VecDeque::new();

    pair.server.process_effects(
        vec![Effect::ReceiveQuicStopSending {
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(event_queue.is_empty());
}

#[test]
fn test_process_effects_receive_quic_stream_data_closed_stream_ignored() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let quic_stream_id = open_server_webtransport_stream(&mut pair, b"abc");
    let mut send_stream = pair.server.connection.send_stream(quic_stream_id);
    assert!(matches!(send_stream.finish(), Ok(())));
    pair.drive();
    let stream_id = u64::from(quic_stream_id);
    let mut event_queue = VecDeque::new();
    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 100,
            stream_id,
        }],
        &mut event_queue,
        pair.now,
    );
    event_queue.clear();

    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 100,
            stream_id,
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(event_queue.is_empty());
    assert!(!pair.client.pending_receives.contains_key(&quic_stream_id));
}

#[test]
fn test_process_effects_receive_quic_stream_data_concatenates_chunks() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let stream_id = open_server_webtransport_stream(&mut pair, b"abc");
    let mut send_stream = pair.server.connection.send_stream(stream_id);
    assert!(matches!(send_stream.write(b"def"), Ok(3)));
    assert!(matches!(send_stream.finish(), Ok(())));
    pair.drive();
    let mut event_queue = VecDeque::new();

    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 100,
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamDataReceived {
            data,
            stream_ended: true,
            ..
        }) if data.as_ref() == b"abcdef"
    ));
    assert!(!pair.client.pending_receives.contains_key(&stream_id));
}

#[test]
fn test_process_effects_receive_quic_stream_data_reads_up_to_limit() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let quic_stream_id = open_server_webtransport_stream(&mut pair, b"hello");
    let stream_id = u64::from(quic_stream_id);
    let mut event_queue = VecDeque::new();

    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 3,
            stream_id,
        }],
        &mut event_queue,
        pair.now,
    );
    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 100,
            stream_id,
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamDataReceived {
            data,
            stream_ended: false,
            ..
        }) if data.as_ref() == b"hel"
    ));
    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamDataReceived {
            data,
            stream_ended: false,
            ..
        }) if data.as_ref() == b"lo"
    ));
    assert!(!pair.client.pending_receives.contains_key(&quic_stream_id));
}

#[test]
fn test_process_effects_receive_quic_stream_data_reports_reset() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let stream_id = open_server_webtransport_stream(&mut pair, b"");
    let mut send_stream = pair.server.connection.send_stream(stream_id);
    assert!(matches!(send_stream.reset(QuicVarInt::from_u32(7)), Ok(())));
    pair.drive();
    let mut event_queue = VecDeque::new();

    pair.client.process_effects(
        vec![Effect::ReceiveQuicStreamData {
            max_size: 100,
            stream_id: u64::from(stream_id),
        }],
        &mut event_queue,
        pair.now,
    );

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicResetStreamReceived { error_code: 7, .. })
    ));
    assert!(!pair.client.pending_receives.contains_key(&stream_id));
}

#[test]
fn test_process_effects_receive_quic_stream_data_waits_for_data() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.server.connection.streams().open(QuicDir::Uni) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut send_stream = pair.server.connection.send_stream(stream_id);
    assert!(matches!(send_stream.write(&[0x40]), Ok(1)));
    pair.drive();

    assert_eq!(pair.client.pending_receives.get(&stream_id), Some(&1));

    let mut send_stream = pair.server.connection.send_stream(stream_id);
    assert!(matches!(send_stream.write(&[0x54, 0x00]), Ok(2)));
    pair.drive();

    assert!(!pair.client.pending_receives.contains_key(&stream_id));
}

#[test]
fn test_process_effects_reset_quic_stream_removes_send_buffer() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let stream_id = QuicStreamId::from(QuicVarInt::from_u32(1));
    let effects = vec![Effect::ResetQuicStream {
        error_code: 0,
        stream_id: 1,
    }];
    connection
        .send_buffers
        .insert(stream_id, SendBuffer::default());

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(!connection.send_buffers.contains_key(&stream_id));
}

#[test]
fn test_process_effects_send_quic_datagram_buffer_full_fails() {
    let mut server_transport_config = QuicTransportConfig::default();
    server_transport_config.datagram_send_buffer_size(64);
    let mut pair = create_connected_pair(server_transport_config);
    drain_effects(&mut pair.server);
    let mut event_queue = VecDeque::new();
    let effects = vec![
        Effect::SendQuicDatagram {
            command_id: 1,
            header: Bytes::from_static(&[0x00]),
            payload: Bytes::from_static(b"datagram"),
        },
        Effect::SendQuicDatagram {
            command_id: 2,
            header: Bytes::from_static(&[0x00]),
            payload: Bytes::from_static(b"datagram"),
        },
    ];

    pair.server
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.server).as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 1,
                result: CommandResult::None,
            },
            Effect::FailUserCommand {
                command_id: 2,
                error_code: None,
                reason,
                source: ErrorSource::Datagram,
            }
        ] if reason == "quic_datagram send exhausted"
    ));
}

#[test]
fn test_process_effects_send_quic_datagram_connected_succeeds() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    drain_effects(&mut pair.client);
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::SendQuicDatagram {
        command_id: 1,
        header: Bytes::from_static(&[0x00]),
        payload: Bytes::from_static(b"datagram"),
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);
    pair.drive();

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.client).as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 1,
            result: CommandResult::None,
        }]
    ));
    assert_eq!(pair.client.connection.stats().frame_tx.datagram, 1);
    assert_eq!(pair.server.connection.stats().frame_rx.datagram, 1);
}

#[test]
fn test_process_effects_send_quic_datagram_oversized_fails() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    drain_effects(&mut pair.client);
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::SendQuicDatagram {
        command_id: 1,
        header: Bytes::from_static(&[0x00]),
        payload: Bytes::from(vec![0u8; 65535]),
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut pair.client).as_slice(),
        [Effect::FailUserCommand {
            command_id: 1,
            error_code: None,
            reason,
            source: ErrorSource::Datagram,
        }] if reason == "quic_datagram send exceeded"
    ));
}

#[test]
fn test_process_effects_send_quic_datagram_unconnected_fails() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::SendQuicDatagram {
        command_id: 1,
        header: Bytes::from_static(b"head"),
        payload: Bytes::from_static(b"load"),
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(event_queue.is_empty());
    assert!(matches!(
        drain_effects(&mut connection).as_slice(),
        [Effect::FailUserCommand {
            command_id: 1,
            error_code: None,
            reason,
            source: ErrorSource::Datagram,
        }] if reason == "quic_datagram send failed"
    ));
}

#[test]
fn test_process_effects_send_quic_stream_data_appends_to_send_buffer() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let stream_id = 1u64;
    let data = Bytes::from_static(b"payload");
    let effects = vec![Effect::SendQuicStreamData {
        data,
        end_stream: true,
        stream_id,
    }];
    let quic_stream_id = QuicStreamId::from(QuicVarInt::from_u32(1));

    connection.process_effects(effects, &mut event_queue, Instant::now());

    let Some(buffer) = connection.send_buffers.get(&quic_stream_id) else {
        assert_eq!("found", "missing");
        unreachable!()
    };
    assert!(buffer.end_stream);
    assert_eq!(buffer.chunks.len(), 1);
}

#[test]
fn test_process_effects_send_quic_stream_data_writes_stream() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Bi) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::SendQuicStreamData {
        data: Bytes::from_static(b"test"),
        end_stream: false,
        stream_id: u64::from(stream_id),
    }];

    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    assert!(matches!(
        event_queue.pop_front(),
        Some(ProtocolEvent::QuicStreamDataSent { stream_id: 0 })
    ));
    assert!(event_queue.is_empty());
    assert!(pair.client.send_buffers.is_empty());
}

#[test]
fn test_process_effects_stop_quic_stream_processes_safely() {
    let mut connection = create_test_connection();
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::StopQuicStream {
        error_code: 0,
        stream_id: 1,
    }];

    connection.process_effects(effects, &mut event_queue, Instant::now());

    assert!(connection.pending_effects.is_empty());
}

#[test]
fn test_process_quic_events_connected_without_peer_datagrams_closes_connection() {
    let mut server_transport_config = QuicTransportConfig::default();
    server_transport_config.datagram_receive_buffer_size(None);

    let mut pair = create_pair(server_transport_config);

    assert!(
        drain_effects(&mut pair.client)
            .iter()
            .any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        error_code: ERR_WT_REQUIREMENTS_NOT_MET,
                        ..
                    },
                    ..
                }
            ))
    );
}

#[test]
fn test_process_quic_events_connection_lost_discards_deferred_close() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::CloseQuicConnection {
        error_code: 0,
        reason: None,
        timeout: Some(10.0),
    }];
    pair.client
        .process_effects(effects, &mut event_queue, pair.now);

    pair.server.handle_protocol_event(
        ProtocolEvent::UserCloseConnection {
            command_id: 1,
            error_code: 7,
            reason: None,
        },
        0.0,
        pair.now,
    );
    pair.drive();

    assert!(pair.client.is_closed());
    assert!(pair.client.pending_close.is_none());
}

#[test]
fn test_process_quic_events_connection_lost_reports_application_close() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());

    pair.server.handle_protocol_event(
        ProtocolEvent::UserCloseConnection {
            command_id: 1,
            error_code: 7,
            reason: None,
        },
        0.0,
        pair.now,
    );
    pair.drive();

    assert!(
        drain_effects(&mut pair.client)
            .iter()
            .any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed { error_code: 7, .. },
                    ..
                }
            ))
    );
}

#[test]
fn test_process_quic_events_connection_refused_reports_transport_close() {
    let now = Instant::now();
    let mut client_endpoint =
        QuicEndpoint::new(Arc::new(QuicEndpointConfig::default()), None, false, None);
    let mut server_endpoint = QuicEndpoint::new(
        Arc::new(QuicEndpointConfig::default()),
        Some(Arc::new(create_server_config(
            QuicTransportConfig::default(),
        ))),
        false,
        None,
    );
    let Ok((_, quic)) =
        client_endpoint.connect(now, create_client_config(), server_address(), "localhost")
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut client = create_transport_connection(Some("localhost".to_owned()), quic, now);
    let mut workspace = Vec::new();
    let Some(transmit) = client.poll_transmit(&mut workspace, 1, now) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut response = Vec::new();
    let Some(QuicDatagramEvent::NewConnection(incoming)) = server_endpoint.handle(
        now,
        client_address(),
        None,
        None,
        BytesMut::from(workspace.get(..transmit.size).unwrap_or_default()),
        &mut response,
    ) else {
        assert_eq!("some", "none");
        unreachable!()
    };

    let refusal = server_endpoint.refuse(incoming, &mut response);
    deliver(
        &response,
        &refusal,
        server_address(),
        &mut client_endpoint,
        &mut client,
        now,
    );

    assert!(drain_effects(&mut client).iter().any(|effect| matches!(
        effect,
        Effect::EmitConnectionEvent {
            event: ConnectionEvent::Closed {
                error_code: 0x2,
                ..
            },
            ..
        }
    )));
}

#[test]
fn test_process_quic_events_malformed_datagram_closes_connection() {
    let mut pair = create_connected_pair(QuicTransportConfig::default());
    assert!(matches!(
        pair.server.connection.datagrams().send(Bytes::new(), false),
        Ok(())
    ));

    pair.drive();

    assert!(
        drain_effects(&mut pair.client)
            .iter()
            .any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed {
                        error_code: ERR_H3_DATAGRAM_ERROR,
                        ..
                    },
                    ..
                }
            ))
    );
}

#[test]
fn test_process_quic_events_stream_available_opens_blocked_request_stream() {
    let mut server_transport_config = QuicTransportConfig::default();
    server_transport_config.max_concurrent_bidi_streams(QuicVarInt::from_u32(0));
    let mut pair = create_connected_pair(server_transport_config);
    let send_streams = pair.client.connection.streams().send_streams();

    pair.client.handle_protocol_event(
        ProtocolEvent::UserCreateSession {
            command_id: 1,
            headers: vec![],
            path: "/".to_owned(),
            wt_available_protocols: None,
        },
        0.0,
        pair.now,
    );
    pair.drive();

    assert!(drain_effects(&mut pair.client).is_empty());
    assert_eq!(
        pair.client.connection.streams().send_streams(),
        send_streams
    );

    pair.server
        .connection
        .set_max_concurrent_streams(QuicDir::Bi, QuicVarInt::from_u32(1));
    pair.drive();

    assert_eq!(
        pair.client.connection.streams().send_streams(),
        send_streams + 1
    );
    assert!(pair.client.send_buffers.is_empty());
}

#[test]
fn test_process_quic_events_stream_stopped_discards_send_buffer() {
    let mut server_transport_config = QuicTransportConfig::default();
    server_transport_config.stream_receive_window(QuicVarInt::from_u32(16));
    let mut pair = create_connected_pair(server_transport_config);
    let Some(stream_id) = pair.client.connection.streams().open(QuicDir::Bi) else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let mut data = vec![0x40, 0x41, 0x00];
    data.extend_from_slice(&[0u8; 1024]);
    let mut event_queue = VecDeque::new();
    let effects = vec![Effect::SendQuicStreamData {
        data: Bytes::from(data),
        end_stream: false,
        stream_id: u64::from(stream_id),
    }];
    pair.client
        .process_effects(effects, &mut event_queue, pair.now);
    pair.drive();
    assert!(pair.client.send_buffers.contains_key(&stream_id));

    assert!(matches!(
        pair.server
            .connection
            .recv_stream(stream_id)
            .stop(QuicVarInt::from_u32(0)),
        Ok(())
    ));
    pair.drive();

    assert!(!pair.client.send_buffers.contains_key(&stream_id));
    assert!(drain_effects(&mut pair.client).is_empty());
}

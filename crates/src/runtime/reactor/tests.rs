//! Unit tests for the `crate::runtime::reactor` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::panic;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use crossbeam_queue::SegQueue;
use quinn_proto::{EcnCodepoint as QuicEcnCodepoint, Transmit as QuicTransmit};
use quinn_udp::UdpSocketState;
use rstest::rstest;
use tokio::net::UdpSocket as TokioUdpSocket;
use tokio::sync::mpsc::{self, UnboundedSender};
use tokio::task::{self, LocalSet};
use tokio::test as tokio_test;
use tokio::time;

use super::*;
use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};
use crate::common::types::{CommandId, ConnectionTermination};
use crate::protocol::ConnectionEvent;
use crate::protocol::events::{CommandError, Effect, ProtocolEvent};
use crate::runtime::channel::{RuntimeCommand, RuntimeEvent};
use crate::tls::certificate;
use crate::transport::endpoint::{TransportEndpoint, TransportEvent};

static CERTIFICATE_PATHS: LazyLock<(PathBuf, PathBuf)> = LazyLock::new(|| {
    let output_directory = env::temp_dir().join("pywebtransport_test_runtime_reactor");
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

fn bind_socket() -> (UdpSocket, UdpSocketState) {
    let Ok(socket) = UdpSocket::bind("127.0.0.1:0") else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(()) = socket.set_nonblocking(true) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(state) = UdpSocketState::new((&socket).into()) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (socket, state)
}

fn create_client_reactor() -> (
    Reactor,
    UnboundedSender<RuntimeCommand>,
    Arc<SegQueue<RuntimeEvent>>,
    Arc<AtomicBool>,
) {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let event_tx = Arc::new(SegQueue::new());
    let waker_called = Arc::new(AtomicBool::new(false));
    let waker_called_clone = Arc::clone(&waker_called);
    let waker: WakerCallback = Arc::new(move || {
        waker_called_clone.store(true, Ordering::SeqCst);
    });
    let endpoint = create_dummy_endpoint(false);
    let Ok(reactor) = Reactor::new(
        command_rx,
        endpoint,
        Arc::clone(&event_tx),
        vec![bind_socket()],
        waker,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (reactor, command_tx, event_tx, waker_called)
}

fn create_dummy_endpoint(is_server: bool) -> TransportEndpoint {
    let result = if is_server {
        TransportEndpoint::new_server(
            mock_server_configuration(),
            vec![create_dummy_socket_address()],
            false,
        )
    } else {
        TransportEndpoint::new_client(
            mock_client_configuration(),
            vec![create_dummy_socket_address()],
            false,
        )
    };
    let Ok(endpoint) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    endpoint
}

fn create_dummy_socket_address() -> SocketAddr {
    SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443)
}

fn create_idle_client_reactor() -> (
    Reactor,
    UnboundedSender<RuntimeCommand>,
    Arc<SegQueue<RuntimeEvent>>,
    Arc<AtomicBool>,
) {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let event_tx = Arc::new(SegQueue::new());
    let waker_called = Arc::new(AtomicBool::new(false));
    let waker_called_clone = Arc::clone(&waker_called);
    let waker: WakerCallback = Arc::new(move || {
        waker_called_clone.store(true, Ordering::SeqCst);
    });
    let mut configuration = mock_client_configuration();
    configuration.base.initial_rtt = Duration::from_millis(1);
    configuration.base.max_idle_timeout = Duration::from_millis(10);
    let Ok(endpoint) =
        TransportEndpoint::new_client(configuration, vec![create_dummy_socket_address()], false)
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(reactor) = Reactor::new(
        command_rx,
        endpoint,
        Arc::clone(&event_tx),
        vec![bind_socket()],
        waker,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (reactor, command_tx, event_tx, waker_called)
}

fn create_test_reactor() -> (
    Reactor,
    UnboundedSender<RuntimeCommand>,
    Arc<SegQueue<RuntimeEvent>>,
    Arc<AtomicBool>,
) {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let event_tx = Arc::new(SegQueue::new());
    let waker_called = Arc::new(AtomicBool::new(false));
    let waker_called_clone = Arc::clone(&waker_called);
    let waker: WakerCallback = Arc::new(move || {
        waker_called_clone.store(true, Ordering::SeqCst);
    });
    let endpoint = create_dummy_endpoint(true);
    let Ok(reactor) = Reactor::new(
        command_rx,
        endpoint,
        Arc::clone(&event_tx),
        vec![bind_socket()],
        waker,
    ) else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    (reactor, command_tx, event_tx, waker_called)
}

fn create_unsupported_version_datagram() -> Vec<u8> {
    let mut datagram = vec![0xc0, 0x0a, 0x0a, 0x0a, 0x0a];
    datagram.resize(1200, 0);

    datagram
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
        pending_datagram_ttl: None,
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

fn mock_server_configuration() -> RustServerConfiguration {
    let (certfile, keyfile) = CERTIFICATE_PATHS.clone();

    RustServerConfiguration {
        base: mock_base_configuration(),
        bind_host: "127.0.0.1".to_owned(),
        bind_port: 0,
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

async fn wait_until(mut condition: impl FnMut() -> bool) {
    let result = time::timeout(Duration::from_secs(5), async {
        while !condition() {
            time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;

    assert!(matches!(result, Ok(())));
}

async fn wait_until_readable(reactor: &Reactor) {
    for bound_socket in &reactor.sockets {
        let Ok(()) = bound_socket.socket.readable().await else {
            assert_eq!("ok", "err");
            unreachable!()
        };
    }
}

#[rstest]
#[case::ipv4(Ipv4Addr::LOCALHOST.into())]
#[case::ipv6(Ipv6Addr::LOCALHOST.into())]
fn test_bind_sockets_duplicate_address_family_binds_first_address(#[case] ip: IpAddr) {
    let addresses = [SocketAddr::new(ip, 0), SocketAddr::new(ip, 0)];

    let result = Reactor::bind_sockets(&addresses, false);

    let Ok(sockets) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert!(matches!(
        sockets.as_slice(),
        [(socket, _)] if socket.local_addr().is_ok_and(|address| address.ip() == ip)
    ));
}

#[test]
fn test_bind_sockets_failed_address_falls_back_to_next_address() {
    let (occupied_socket, _) = bind_socket();
    let Ok(occupied_address) = occupied_socket.local_addr() else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let addresses = [
        occupied_address,
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0),
    ];

    let result = Reactor::bind_sockets(&addresses, false);

    let Ok(sockets) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert!(matches!(
        sockets.as_slice(),
        [(socket, _)] if socket.local_addr().is_ok_and(|address| address != occupied_address)
    ));
}

#[test]
fn test_bind_sockets_with_shared_port_binds_same_port() {
    let addresses = [
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0),
        SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0),
    ];

    let result = Reactor::bind_sockets(&addresses, true);

    let Ok(sockets) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert!(matches!(
        sockets.as_slice(),
        [(ipv4_socket, _), (ipv6_socket, _)] if ipv4_socket.local_addr().is_ok_and(|ipv4_address| {
            ipv6_socket
                .local_addr()
                .is_ok_and(|ipv6_address| ipv6_address.port() == ipv4_address.port())
        })
    ));
}

#[test]
fn test_bind_sockets_without_addresses_returns_error() {
    let result = Reactor::bind_sockets(&[], false);

    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::InvalidInput));
}

#[test]
fn test_bind_sockets_without_bindable_address_returns_last_error() {
    let (occupied_socket, _) = bind_socket();
    let Ok(occupied_address) = occupied_socket.local_addr() else {
        assert_eq!("ok", "err");
        unreachable!()
    };

    let result = Reactor::bind_sockets(&[occupied_address], false);

    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::AddrInUse));
}

#[tokio_test]
async fn test_flush_transmits_after_create_connection_sends_data() {
    let (mut reactor, _, _, _) = create_client_reactor();
    let remote_address = create_dummy_socket_address();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );

    reactor.flush_transmits().await;

    assert!(
        reactor
            .endpoint
            .poll_transmit(usize::MAX, 0.0, now)
            .is_none()
    );
}

#[tokio_test]
async fn test_flush_transmits_empty() {
    let (mut reactor, _, event_tx, _) = create_test_reactor();

    reactor.flush_transmits().await;

    assert!(event_tx.is_empty());
}

#[tokio_test]
async fn test_flush_transport_events_relays_events_and_wakes() {
    let (mut reactor, _, event_tx, waker_called) = create_test_reactor();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![create_dummy_socket_address()],
        "localhost".to_owned(),
        Instant::now(),
    );

    reactor.flush_transport_events();

    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::TransportEvent(
            TransportEvent::CommandFailed { command_id: 1, .. }
        ))
    ));
    assert!(event_tx.is_empty());
    assert!(waker_called.load(Ordering::SeqCst));
}

#[tokio_test]
async fn test_flush_transport_events_without_events_skips_waker() {
    let (mut reactor, _, event_tx, waker_called) = create_test_reactor();

    reactor.flush_transport_events();

    assert!(event_tx.is_empty());
    assert!(!waker_called.load(Ordering::SeqCst));
}

#[tokio_test]
async fn test_handle_command_cancel_create_connection_reports_command_failed() {
    let (mut reactor, _, _, _) = create_client_reactor();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![create_dummy_socket_address()],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { .. }) = reactor.endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let command = RuntimeCommand::CancelCreateConnectionCommand {
        command_id: CommandId::from(1u64),
    };

    reactor.handle_command(command);

    assert!(matches!(
        reactor.endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed {
            command_id: 1,
            error: CommandError::Cancelled,
            ..
        })
    ));
}

#[tokio_test]
async fn test_handle_command_create_connection_failure_reports_command_failed() {
    let (mut reactor, _, _, _) = create_test_reactor();
    let command = RuntimeCommand::CreateConnection {
        authority: "localhost".to_owned(),
        command_id: CommandId::from(1u64),
        remote_addresses: vec![create_dummy_socket_address()],
        server_name: "localhost".to_owned(),
    };

    reactor.handle_command(command);

    assert!(matches!(
        reactor.endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed { command_id: 1, .. })
    ));
}

#[tokio_test]
async fn test_handle_command_protocol_dispatches_event() {
    let (mut reactor, _, _, _) = create_client_reactor();
    let remote_address = create_dummy_socket_address();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) =
        reactor.endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let command = RuntimeCommand::ProtocolEvent {
        command_id: Some(100),
        event: ProtocolEvent::UserGetConnectionDiagnostics { command_id: 100 },
        handle,
    };

    reactor.handle_command(command);

    assert!(matches!(
        reactor.endpoint.poll_transport_event(),
        Some(TransportEvent::ConnectionEffects {
            effects,
            handle: event_handle,
        }) if event_handle == handle && effects.iter().any(|effect| matches!(
            effect,
            Effect::CompleteUserCommand { command_id: 100, .. }
        ))
    ));
}

#[tokio_test]
async fn test_handle_command_shutdown_marks_endpoint_shutdown() {
    let (mut reactor, _, _, _) = create_test_reactor();
    let command = RuntimeCommand::ShutdownReactor;

    reactor.handle_command(command);

    assert!(reactor.endpoint.poll_transport_event().is_none());
    assert!(reactor.endpoint.is_shutdown());
}

#[tokio_test]
async fn test_handle_command_shutdown_reports_final_effects() {
    let (mut reactor, _, _, _) = create_client_reactor();
    let remote_address = create_dummy_socket_address();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![remote_address],
        "localhost".to_owned(),
        now,
    );
    let Some(TransportEvent::ConnectionSpawned { handle }) =
        reactor.endpoint.poll_transport_event()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };

    reactor.handle_command(RuntimeCommand::ShutdownReactor);

    assert!(matches!(
        reactor.endpoint.poll_transport_event(),
        Some(TransportEvent::CommandFailed { command_id: 1, .. })
    ));
    assert!(matches!(
        reactor.endpoint.poll_transport_event(),
        Some(TransportEvent::ConnectionEffects {
            effects,
            handle: event_handle,
        }) if event_handle == handle && effects.iter().any(|effect| matches!(
            effect,
            Effect::EmitConnectionEvent {
                event: ConnectionEvent::Closed { .. },
                ..
            }
        ))
    ));
}

#[tokio_test]
async fn test_reactor_run_loop_emits_final_effects_on_shutdown() {
    let (reactor, command_tx, event_tx, waker_called) = create_client_reactor();
    let command_create = RuntimeCommand::CreateConnection {
        authority: "localhost".to_owned(),
        command_id: CommandId::from(1u64),
        remote_addresses: vec![create_dummy_socket_address()],
        server_name: "localhost".to_owned(),
    };
    let local = LocalSet::new();

    local
        .run_until(async {
            let handle = task::spawn_local(reactor.run());
            let Ok(()) = command_tx.send(command_create) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            wait_until(|| !event_tx.is_empty()).await;
            waker_called.store(false, Ordering::SeqCst);
            let Ok(()) = command_tx.send(RuntimeCommand::ShutdownReactor) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            let Ok(()) = handle.await else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            assert!(waker_called.load(Ordering::SeqCst));
        })
        .await;

    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::TransportEvent(
            TransportEvent::ConnectionSpawned { .. }
        ))
    ));
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::TransportEvent(
            TransportEvent::CommandFailed { command_id: 1, .. }
        ))
    ));
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::TransportEvent(TransportEvent::ConnectionEffects { effects, .. }))
            if effects.iter().any(|effect| matches!(
                effect,
                Effect::EmitConnectionEvent {
                    event: ConnectionEvent::Closed { .. },
                    ..
                }
            ))
    ));
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::ReactorShutdown {
            is_panicking: false
        })
    ));
}

#[tokio_test]
async fn test_reactor_run_loop_full_tick_and_waker() {
    let (reactor, command_tx, event_tx, waker_called) = create_test_reactor();
    let command_create = RuntimeCommand::CreateConnection {
        authority: "localhost".to_owned(),
        command_id: CommandId::from(99u64),
        remote_addresses: vec![create_dummy_socket_address()],
        server_name: "localhost".to_owned(),
    };
    let command_shutdown = RuntimeCommand::ShutdownReactor;
    let local = LocalSet::new();

    local
        .run_until(async {
            let handle = task::spawn_local(reactor.run());
            let Ok(()) = command_tx.send(command_create) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            wait_until(|| waker_called.load(Ordering::SeqCst)).await;
            let Ok(()) = command_tx.send(command_shutdown) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            let Ok(()) = handle.await else {
                assert_eq!("ok", "err");
                unreachable!()
            };
        })
        .await;

    let Some(event) = event_tx.pop() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(waker_called.load(Ordering::SeqCst));
    assert!(matches!(
        event,
        RuntimeEvent::TransportEvent(TransportEvent::CommandFailed { .. })
    ));
}

#[tokio_test]
async fn test_reactor_run_loop_handles_timeout() {
    let (reactor, command_tx, event_tx, waker_called) = create_idle_client_reactor();
    let command_create = RuntimeCommand::CreateConnection {
        authority: "localhost".to_owned(),
        command_id: CommandId::from(1u64),
        remote_addresses: vec![create_dummy_socket_address()],
        server_name: "localhost".to_owned(),
    };
    let local = LocalSet::new();

    local
        .run_until(async move {
            let handle = task::spawn_local(reactor.run());
            let Ok(()) = command_tx.send(command_create) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            wait_until(|| event_tx.len() == 3).await;

            assert!(waker_called.load(Ordering::SeqCst));
            assert!(matches!(
                event_tx.pop(),
                Some(RuntimeEvent::TransportEvent(
                    TransportEvent::ConnectionSpawned { .. }
                ))
            ));
            assert!(matches!(
                event_tx.pop(),
                Some(RuntimeEvent::TransportEvent(TransportEvent::ConnectionEffects {
                    effects,
                    ..
                })) if effects.iter().any(|effect| matches!(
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
            assert!(matches!(
                event_tx.pop(),
                Some(RuntimeEvent::TransportEvent(
                    TransportEvent::CommandFailed { command_id: 1, .. }
                ))
            ));

            let Ok(()) = command_tx.send(RuntimeCommand::ShutdownReactor) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            let Ok(()) = handle.await else {
                assert_eq!("ok", "err");
                unreachable!()
            };
        })
        .await;
}

#[tokio_test]
async fn test_reactor_run_loop_processes_multiple_datagrams() {
    let (reactor, command_tx, event_tx, _) = create_test_reactor();
    let local = LocalSet::new();
    let Some(bound_socket) = reactor.sockets.first() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let Ok(address) = bound_socket.socket.local_addr() else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(sender) = TokioUdpSocket::bind("127.0.0.1:0").await else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let datagram = create_unsupported_version_datagram();
    let mut buffer = [0u8; 1200];
    let mut responses = 0;

    local
        .run_until(async move {
            let handle = task::spawn_local(reactor.run());
            for _ in 0..3 {
                let Ok(_) = sender.send_to(&datagram, address).await else {
                    assert_eq!("ok", "err");
                    unreachable!()
                };
            }
            wait_until(|| {
                while sender.try_recv_from(&mut buffer).is_ok() {
                    responses += 1;
                }
                responses == 3
            })
            .await;
            let Ok(()) = command_tx.send(RuntimeCommand::ShutdownReactor) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            let Ok(()) = handle.await else {
                assert_eq!("ok", "err");
                unreachable!()
            };
        })
        .await;

    let Some(event) = event_tx.pop() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(matches!(
        event,
        RuntimeEvent::ReactorShutdown {
            is_panicking: false
        }
    ));
}

#[tokio_test]
async fn test_reactor_run_loop_reports_panic() {
    let (mut reactor, command_tx, event_tx, _) = create_test_reactor();
    let waker_calls = Arc::new(AtomicUsize::new(0));
    let waker_calls_clone = Arc::clone(&waker_calls);
    reactor.waker = Arc::new(move || {
        if waker_calls_clone.fetch_add(1, Ordering::SeqCst) == 0 {
            panic::resume_unwind(Box::new(()));
        }
    });
    let command_create = RuntimeCommand::CreateConnection {
        authority: "localhost".to_owned(),
        command_id: CommandId::from(1u64),
        remote_addresses: vec![create_dummy_socket_address()],
        server_name: "localhost".to_owned(),
    };
    let local = LocalSet::new();

    local
        .run_until(async {
            let handle = task::spawn_local(reactor.run());
            let Ok(()) = command_tx.send(command_create) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            assert!(matches!(handle.await, Err(e) if e.is_panic()));
        })
        .await;

    assert_eq!(waker_calls.load(Ordering::SeqCst), 2);
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::TransportEvent(
            TransportEvent::CommandFailed { command_id: 1, .. }
        ))
    ));
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::ReactorShutdown { is_panicking: true })
    ));
}

#[tokio_test]
async fn test_reactor_run_loop_terminates_on_shutdown() {
    let (reactor, command_tx, event_tx, waker_called) = create_test_reactor();
    let local = LocalSet::new();
    let command_shutdown = RuntimeCommand::ShutdownReactor;

    local
        .run_until(async move {
            let handle = task::spawn_local(reactor.run());
            let Ok(()) = command_tx.send(command_shutdown) else {
                assert_eq!("ok", "err");
                unreachable!()
            };
            let Ok(()) = handle.await else {
                assert_eq!("ok", "err");
                unreachable!()
            };
        })
        .await;

    let Some(event) = event_tx.pop() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert!(waker_called.load(Ordering::SeqCst));
    assert!(matches!(
        event,
        RuntimeEvent::ReactorShutdown {
            is_panicking: false
        }
    ));
}

#[tokio_test]
async fn test_receive_datagrams_empty_datagram_counts_toward_limit() {
    let (mut reactor, _, _, _) = create_test_reactor();
    let Some(bound_socket) = reactor.sockets.first() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let Ok(address) = bound_socket.socket.local_addr() else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let (sender, _) = bind_socket();
    let mut buffer = [0u8; 1200];
    for _ in 0..UDP_POLL_DATAGRAMS {
        let Ok(_) = sender.send_to(&[], address) else {
            assert_eq!("ok", "err");
            unreachable!()
        };
    }
    let Ok(_) = sender.send_to(&create_unsupported_version_datagram(), address) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    wait_until_readable(&reactor).await;

    reactor.receive_datagrams().await;

    assert!(matches!(
        sender.recv_from(&mut buffer),
        Err(e) if e.kind() == ErrorKind::WouldBlock
    ));

    wait_until_readable(&reactor).await;
    reactor.receive_datagrams().await;

    wait_until(|| {
        matches!(
            sender.recv_from(&mut buffer),
            Ok((_, remote_address)) if remote_address == address
        )
    })
    .await;
    assert!(reactor.endpoint.poll_transport_event().is_none());
}

#[tokio_test]
async fn test_receive_datagrams_with_ecn_codepoint_forwards_datagram() {
    let (mut reactor, _, _, _) = create_test_reactor();
    let Some(bound_socket) = reactor.sockets.first() else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let Ok(address) = bound_socket.socket.local_addr() else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(sender) = TokioUdpSocket::bind("127.0.0.1:0").await else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(()) = sender.set_tos_v4(QuicEcnCodepoint::Ect0 as u32) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let mut buffer = [0u8; 1200];
    let Ok(_) = sender
        .send_to(&create_unsupported_version_datagram(), address)
        .await
    else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    wait_until_readable(&reactor).await;

    reactor.receive_datagrams().await;

    wait_until(|| {
        matches!(
            sender.try_recv_from(&mut buffer),
            Ok((_, remote_address)) if remote_address == address
        )
    })
    .await;
    assert!(reactor.endpoint.poll_transport_event().is_none());
}

#[tokio_test]
async fn test_send_transmit_beyond_workspace_skipped() {
    let (reactor, _, _, _) = create_test_reactor();
    let transmit = QuicTransmit {
        destination: create_dummy_socket_address(),
        ecn: None,
        size: 10,
        segment_size: None,
        src_ip: None,
    };

    reactor.send_transmit(&transmit).await;

    assert!(reactor.endpoint.transmit_workspace().is_empty());
}

#[tokio_test]
async fn test_send_transmit_executes_safely() {
    let (reactor, _, event_tx, _) = create_test_reactor();
    let transmit = QuicTransmit {
        destination: create_dummy_socket_address(),
        ecn: None,
        size: 0,
        segment_size: None,
        src_ip: None,
    };

    reactor.send_transmit(&transmit).await;

    assert!(event_tx.is_empty());
}

#[tokio_test]
async fn test_send_transmit_with_unsendable_destination_skipped() {
    let (mut reactor, _, event_tx, _) = create_client_reactor();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![create_dummy_socket_address()],
        "localhost".to_owned(),
        now,
    );
    let Some(mut transmit) = reactor.endpoint.poll_transmit(usize::MAX, 0.0, now) else {
        assert_eq!("some", "none");
        unreachable!()
    };

    transmit.destination = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
    reactor.send_transmit(&transmit).await;

    assert!(event_tx.is_empty());
}

#[tokio_test]
async fn test_send_transmit_without_matching_socket_skipped() {
    let (mut reactor, _, event_tx, _) = create_client_reactor();
    let now = Instant::now();
    reactor.endpoint.create_connection(
        1,
        "localhost".to_owned(),
        vec![create_dummy_socket_address()],
        "localhost".to_owned(),
        now,
    );
    let Some(mut transmit) = reactor.endpoint.poll_transmit(usize::MAX, 0.0, now) else {
        assert_eq!("some", "none");
        unreachable!()
    };

    transmit.destination = SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 443);
    reactor.send_transmit(&transmit).await;

    assert!(event_tx.is_empty());
}

#[test]
fn test_start_client_binds_wildcard_addresses() {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let event_tx = Arc::new(SegQueue::new());
    let waker: WakerCallback = Arc::new(|| {});

    let result = Reactor::start_client(
        command_rx,
        mock_client_configuration(),
        Arc::clone(&event_tx),
        waker,
    );

    let Ok((reactor_thread, local_addresses)) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert!(!local_addresses.is_empty());
    assert!(
        local_addresses
            .iter()
            .all(|address| address.ip().is_unspecified())
    );
    assert!(matches!(
        command_tx.send(RuntimeCommand::ShutdownReactor),
        Ok(())
    ));
    assert!(matches!(reactor_thread.join(), Ok(())));
    assert!(matches!(
        event_tx.pop(),
        Some(RuntimeEvent::ReactorShutdown {
            is_panicking: false
        })
    ));
}

#[test]
fn test_start_client_with_invalid_configuration_returns_error() {
    let (_command_tx, command_rx) = mpsc::unbounded_channel();
    let waker: WakerCallback = Arc::new(|| {});
    let mut configuration = mock_client_configuration();
    configuration.cafile = Some(PathBuf::from("/non/existent/ca.pem"));
    configuration.verify_server_certificate = true;

    let result = Reactor::start_client(command_rx, configuration, Arc::new(SegQueue::new()), waker);

    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::NotFound));
}

#[test]
fn test_start_server_binds_configured_address() {
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let waker: WakerCallback = Arc::new(|| {});

    let result = Reactor::start_server(
        command_rx,
        mock_server_configuration(),
        Arc::new(SegQueue::new()),
        waker,
    );

    let Ok((reactor_thread, local_addresses)) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    assert!(matches!(
        local_addresses.as_slice(),
        [address] if address.ip() == Ipv4Addr::LOCALHOST
    ));
    assert!(matches!(
        command_tx.send(RuntimeCommand::ShutdownReactor),
        Ok(())
    ));
    assert!(matches!(reactor_thread.join(), Ok(())));
}

#[test]
fn test_start_server_with_invalid_configuration_returns_error() {
    let (_command_tx, command_rx) = mpsc::unbounded_channel();
    let waker: WakerCallback = Arc::new(|| {});
    let mut configuration = mock_server_configuration();
    configuration.certfile = PathBuf::from("/non/existent/cert.pem");

    let result = Reactor::start_server(command_rx, configuration, Arc::new(SegQueue::new()), waker);

    assert!(matches!(result, Err(e) if e.kind() == ErrorKind::NotFound));
}

#[test]
fn test_start_server_with_unresolvable_host_returns_error() {
    let (_command_tx, command_rx) = mpsc::unbounded_channel();
    let waker: WakerCallback = Arc::new(|| {});
    let mut configuration = mock_server_configuration();
    configuration.bind_host = "invalid host".to_owned();

    let result = Reactor::start_server(command_rx, configuration, Arc::new(SegQueue::new()), waker);

    let Err(_) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
}

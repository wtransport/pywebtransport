//! Unit tests for the `crate::common::configuration` module.

use std::path::PathBuf;
use std::time::Duration;

use super::*;

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn test_configuration_memory_footprint() {
    let base_size = size_of::<RustBaseConfiguration>();
    assert!(base_size <= 384);

    let client_size = size_of::<RustClientConfiguration>();
    assert!(client_size <= 512);

    let server_size = size_of::<RustServerConfiguration>();
    assert!(server_size <= 512);
}

#[test]
fn test_configuration_structures_are_thread_safe() {
    assert_send_sync::<RustBaseConfiguration>();
    assert_send_sync::<RustClientConfiguration>();
    assert_send_sync::<RustServerConfiguration>();
}

#[test]
fn test_configuration_structures_instantiation_and_derives() {
    let base = RustBaseConfiguration {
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
    };

    let server = RustServerConfiguration {
        base: base.clone(),
        bind_host: "127.0.0.1".to_owned(),
        bind_port: 4433,
        cafile: None,
        certfile: PathBuf::from("/dummy/cert.pem"),
        early_event_ttl: Duration::from_secs_f64(5.0),
        keyfile: PathBuf::from("/dummy/key.pem"),
        max_connection_early_events: 1000,
        max_session_early_events: 100,
        require_client_certificate: false,
        verify_client_certificate: false,
    };

    assert_eq!(server.bind_port, 4433);
    assert!(server.certfile.ends_with("cert.pem"));

    let server_debug_output = format!("{server:?}");
    assert!(server_debug_output.contains("RustServerConfiguration"));
    assert!(server_debug_output.contains("bind_port: 4433"));

    let client = RustClientConfiguration {
        base: base.clone(),
        cafile: None,
        certfile: None,
        connection_attempt_delay: Duration::from_secs_f64(0.25),
        keep_alive_interval: Some(Duration::from_secs_f64(30.0)),
        keyfile: None,
        server_certificate_hashes: None,
        verify_server_certificate: true,
    };

    assert!(client.verify_server_certificate);

    let client_debug_output = format!("{client:?}");
    assert!(client_debug_output.contains("RustClientConfiguration"));
    assert!(client_debug_output.contains("verify_server_certificate: true"));
}

//! Unit tests for the `crate::transport::config` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rstest::rstest;

use super::*;
use crate::common::config::{RustBaseConfig, RustClientConfig, RustServerConfig};
use crate::tls::certificate;

fn create_test_certificates(output_directory: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let ca_path = output_directory.join("ca.pem");
    let certificate_path = output_directory.join("cert.pem");
    let key_path = output_directory.join("key.pem");
    assert!(
        fs::create_dir_all(output_directory).is_ok(),
        "should succeed"
    );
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

    (ca_path, certificate_path, key_path)
}

fn mock_base_config() -> RustBaseConfig {
    RustBaseConfig {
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
        max_write_buffer_size: 1024 * 1024,
        pending_datagram_ttl: None,
        session_receive_window: 4 * 1024 * 1024,
        stream_receive_window: 1024 * 1024,
    }
}

fn mock_client_config() -> RustClientConfig {
    RustClientConfig {
        base: mock_base_config(),
        cafile: None,
        certfile: None,
        connection_attempt_delay: Duration::from_secs_f64(0.25),
        keep_alive_interval: Some(Duration::from_secs_f64(30.0)),
        keyfile: None,
        server_certificate_hashes: None,
        verify_server_certificate: true,
    }
}

fn mock_server_config() -> RustServerConfig {
    RustServerConfig {
        base: mock_base_config(),
        bind_host: "127.0.0.1".to_owned(),
        bind_port: 4433,
        cafile: None,
        certfile: PathBuf::from("dummy.crt"),
        early_event_ttl: Duration::from_secs_f64(5.0),
        keyfile: PathBuf::from("dummy.key"),
        max_connection_early_events: 1000,
        max_session_early_events: 100,
        require_client_certificate: false,
        verify_client_certificate: false,
    }
}

#[rstest]
fn test_build_client_config_fails_with_invalid_ca_certificate() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_invalid_ca");
    let ca_path = output_directory.join("ca.pem");
    assert!(
        fs::create_dir_all(&output_directory).is_ok(),
        "should succeed"
    );
    assert!(
        fs::write(
            &ca_path,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
        )
        .is_ok(),
        "should succeed"
    );

    let mut config = mock_client_config();
    config.cafile = Some(ca_path);

    let result = build_client_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
#[case(
    None,
    Some(PathBuf::from("/non/existent/cert.pem")),
    Some(PathBuf::from("/non/existent/key.pem"))
)]
#[case(Some(PathBuf::from("/non/existent/ca.pem")), None, None)]
fn test_build_client_config_fails_with_invalid_paths(
    #[case] cafile: Option<PathBuf>,
    #[case] certfile: Option<PathBuf>,
    #[case] keyfile: Option<PathBuf>,
) {
    let mut config = mock_client_config();
    config.cafile = cafile;
    config.certfile = certfile;
    config.keyfile = keyfile;

    let result = build_client_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[rstest]
fn test_build_client_config_fails_with_mismatched_client_auth_key() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_mismatched_key");
    let (ca_path, _certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_client_config();
    config.certfile = Some(ca_path);
    config.keyfile = Some(key_path);

    let result = build_client_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
fn test_build_client_config_with_client_auth_certificate_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_auth");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_client_config();
    config.certfile = Some(certificate_path);
    config.keyfile = Some(key_path);

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_config_with_custom_ca_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_ca");
    let (ca_path, _certificate_path, _key_path) = create_test_certificates(&output_directory);

    let mut config = mock_client_config();
    config.cafile = Some(ca_path);

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_config_with_server_certificate_hashes_succeeds() {
    let mut config = mock_client_config();
    config.server_certificate_hashes = Some(vec![vec![0; 32]]);

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_config_with_verify_server_certificate_succeeds() {
    let mut config = mock_client_config();
    config.verify_server_certificate = true;

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_config_without_certificates_succeeds() {
    let mut config = mock_client_config();
    config.verify_server_certificate = false;

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_config_without_verification_ignores_cafile() {
    let mut config = mock_client_config();
    config.cafile = Some(PathBuf::from("/non/existent/ca.pem"));
    config.verify_server_certificate = false;

    let result = build_client_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_endpoint_config_fails_with_oversized_max_udp_payload_size() {
    let mut config = mock_base_config();
    config.max_udp_payload_size = u64::from(u16::MAX) + 1;

    let result = build_endpoint_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_endpoint_config_fails_with_undersized_max_udp_payload_size() {
    let mut config = mock_base_config();
    config.max_udp_payload_size = 100;

    let result = build_endpoint_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_endpoint_config_with_default_succeeds() {
    let config = mock_base_config();

    let result = build_endpoint_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_server_config_fails_with_invalid_ca_certificate() {
    let output_directory = env::temp_dir().join("pywebtransport_test_server_invalid_ca");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);
    let ca_path = output_directory.join("invalid_ca.pem");
    assert!(
        fs::write(
            &ca_path,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
        )
        .is_ok(),
        "should succeed"
    );

    let mut config = mock_server_config();
    config.certfile = certificate_path;
    config.keyfile = key_path;
    config.verify_client_certificate = true;
    config.cafile = Some(ca_path);

    let result = build_server_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
#[case(false, None)]
#[case(true, None)]
#[case(true, Some(PathBuf::from("/non/existent/path/ca.pem")))]
fn test_build_server_config_fails_with_invalid_certificate_paths(
    #[case] verify_client_certificate: bool,
    #[case] cafile: Option<PathBuf>,
) {
    let mut config = mock_server_config();
    config.cafile = cafile;
    config.certfile = PathBuf::from("/non/existent/path/cert.pem");
    config.keyfile = PathBuf::from("/non/existent/path/key.pem");
    config.verify_client_certificate = verify_client_certificate;

    let result = build_server_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_build_server_config_fails_with_mismatched_key(#[case] verify_client_certificate: bool) {
    let output_directory = env::temp_dir().join(format!(
        "pywebtransport_test_server_mismatched_key_{verify_client_certificate}"
    ));
    let (ca_path, _certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_server_config();
    config.certfile = ca_path.clone();
    config.keyfile = key_path;
    config.verify_client_certificate = verify_client_certificate;
    config.cafile = Some(ca_path);

    let result = build_server_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_build_server_config_with_client_auth_succeeds(#[case] require_client_certificate: bool) {
    let output_directory = env::temp_dir().join(format!(
        "pywebtransport_test_server_client_auth_{require_client_certificate}"
    ));
    let (ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_server_config();
    config.certfile = certificate_path;
    config.keyfile = key_path;
    config.require_client_certificate = require_client_certificate;
    config.verify_client_certificate = true;
    config.cafile = Some(ca_path);

    let result = build_server_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_server_config_with_client_auth_without_ca_fails() {
    let output_directory =
        env::temp_dir().join("pywebtransport_test_server_client_auth_without_ca");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_server_config();
    config.certfile = certificate_path;
    config.keyfile = key_path;
    config.verify_client_certificate = true;
    config.cafile = None;

    let result = build_server_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
fn test_build_server_config_with_valid_certificates_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_server_valid");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut config = mock_server_config();
    config.certfile = certificate_path;
    config.keyfile = key_path;
    config.verify_client_certificate = false;

    let result = build_server_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_transport_config_fails_with_invalid_bidirectional_streams() {
    let mut config = mock_base_config();
    config.max_streams_bidi = u64::MAX;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_fails_with_invalid_connection_receive_window() {
    let mut config = mock_base_config();
    config.connection_receive_window = u64::MAX;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_fails_with_invalid_idle_timeout() {
    let mut config = mock_base_config();
    config.max_idle_timeout = Duration::MAX;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_fails_with_invalid_stream_receive_window() {
    let mut config = mock_base_config();
    config.stream_receive_window = u64::MAX;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_fails_with_invalid_unidirectional_streams() {
    let mut config = mock_base_config();
    config.max_streams_uni = u64::MAX;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_fails_with_oversized_max_send_udp_payload_size() {
    let mut config = mock_base_config();
    config.max_send_udp_payload_size = u64::from(u16::MAX) + 1;

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_config_with_default_succeeds() {
    let config = mock_base_config();

    let result = build_transport_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_transport_config_with_invalid_congestion_control_fails() {
    let mut config = mock_base_config();
    config.congestion_control_algorithm = "invalid_algo".to_owned();

    let result = build_transport_config(&config);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
#[case("bbr")]
#[case("cubic")]
#[case("reno")]
fn test_build_transport_config_with_valid_congestion_control(#[case] algorithm: &str) {
    let mut config = mock_base_config();
    config.congestion_control_algorithm = algorithm.to_owned();

    let result = build_transport_config(&config);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

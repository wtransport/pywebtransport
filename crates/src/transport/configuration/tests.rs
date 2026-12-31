//! Unit tests for the `crate::transport::configuration` module.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rstest::rstest;

use super::*;
use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};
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
        verify_server_certificate: true,
    }
}

fn mock_server_configuration() -> RustServerConfiguration {
    RustServerConfiguration {
        base: mock_base_configuration(),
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
fn test_build_client_configuration_fails_with_invalid_ca_certificate() {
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

    let mut configuration = mock_client_configuration();
    configuration.cafile = Some(ca_path);

    let result = build_client_configuration(&configuration);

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
fn test_build_client_configuration_fails_with_invalid_paths(
    #[case] cafile: Option<PathBuf>,
    #[case] certfile: Option<PathBuf>,
    #[case] keyfile: Option<PathBuf>,
) {
    let mut configuration = mock_client_configuration();
    configuration.cafile = cafile;
    configuration.certfile = certfile;
    configuration.keyfile = keyfile;

    let result = build_client_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[rstest]
fn test_build_client_configuration_fails_with_mismatched_client_auth_key() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_mismatched_key");
    let (ca_path, _certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_client_configuration();
    configuration.certfile = Some(ca_path);
    configuration.keyfile = Some(key_path);

    let result = build_client_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
fn test_build_client_configuration_with_client_auth_certificate_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_auth");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_client_configuration();
    configuration.certfile = Some(certificate_path);
    configuration.keyfile = Some(key_path);

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_configuration_with_custom_ca_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_client_ca");
    let (ca_path, _certificate_path, _key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_client_configuration();
    configuration.cafile = Some(ca_path);

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_configuration_with_server_certificate_hashes_succeeds() {
    let mut configuration = mock_client_configuration();
    configuration.server_certificate_hashes = Some(vec![vec![0; 32]]);

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_configuration_with_verify_server_certificate_succeeds() {
    let mut configuration = mock_client_configuration();
    configuration.verify_server_certificate = true;

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_configuration_without_certificates_succeeds() {
    let mut configuration = mock_client_configuration();
    configuration.verify_server_certificate = false;

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_client_configuration_without_verification_ignores_cafile() {
    let mut configuration = mock_client_configuration();
    configuration.cafile = Some(PathBuf::from("/non/existent/ca.pem"));
    configuration.verify_server_certificate = false;

    let result = build_client_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_endpoint_configuration_fails_with_oversized_max_udp_payload_size() {
    let mut configuration = mock_base_configuration();
    configuration.max_udp_payload_size = u64::from(u16::MAX) + 1;

    let result = build_endpoint_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_endpoint_configuration_fails_with_undersized_max_udp_payload_size() {
    let mut configuration = mock_base_configuration();
    configuration.max_udp_payload_size = 100;

    let result = build_endpoint_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_endpoint_configuration_with_default_succeeds() {
    let configuration = mock_base_configuration();

    let result = build_endpoint_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_server_configuration_fails_with_invalid_ca_certificate() {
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

    let mut configuration = mock_server_configuration();
    configuration.certfile = certificate_path;
    configuration.keyfile = key_path;
    configuration.verify_client_certificate = true;
    configuration.cafile = Some(ca_path);

    let result = build_server_configuration(&configuration);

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
fn test_build_server_configuration_fails_with_invalid_certificate_paths(
    #[case] verify_client_certificate: bool,
    #[case] cafile: Option<PathBuf>,
) {
    let mut configuration = mock_server_configuration();
    configuration.cafile = cafile;
    configuration.certfile = PathBuf::from("/non/existent/path/cert.pem");
    configuration.keyfile = PathBuf::from("/non/existent/path/key.pem");
    configuration.verify_client_certificate = verify_client_certificate;

    let result = build_server_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::NotFound);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_build_server_configuration_fails_with_mismatched_key(
    #[case] verify_client_certificate: bool,
) {
    let output_directory = env::temp_dir().join(format!(
        "pywebtransport_test_server_mismatched_key_{verify_client_certificate}"
    ));
    let (ca_path, _certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_server_configuration();
    configuration.certfile = ca_path.clone();
    configuration.keyfile = key_path;
    configuration.verify_client_certificate = verify_client_certificate;
    configuration.cafile = Some(ca_path);

    let result = build_server_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
#[case(false)]
#[case(true)]
fn test_build_server_configuration_with_client_auth_succeeds(
    #[case] require_client_certificate: bool,
) {
    let output_directory = env::temp_dir().join(format!(
        "pywebtransport_test_server_client_auth_{require_client_certificate}"
    ));
    let (ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_server_configuration();
    configuration.certfile = certificate_path;
    configuration.keyfile = key_path;
    configuration.require_client_certificate = require_client_certificate;
    configuration.verify_client_certificate = true;
    configuration.cafile = Some(ca_path);

    let result = build_server_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_server_configuration_with_client_auth_without_ca_fails() {
    let output_directory =
        env::temp_dir().join("pywebtransport_test_server_client_auth_without_ca");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_server_configuration();
    configuration.certfile = certificate_path;
    configuration.keyfile = key_path;
    configuration.verify_client_certificate = true;
    configuration.cafile = None;

    let result = build_server_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidData);
}

#[rstest]
fn test_build_server_configuration_with_valid_certificates_succeeds() {
    let output_directory = env::temp_dir().join("pywebtransport_test_server_valid");
    let (_ca_path, certificate_path, key_path) = create_test_certificates(&output_directory);

    let mut configuration = mock_server_configuration();
    configuration.certfile = certificate_path;
    configuration.keyfile = key_path;
    configuration.verify_client_certificate = false;

    let result = build_server_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_transport_configuration_fails_with_invalid_bidirectional_streams() {
    let mut configuration = mock_base_configuration();
    configuration.max_streams_bidi = u64::MAX;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_fails_with_invalid_connection_receive_window() {
    let mut configuration = mock_base_configuration();
    configuration.connection_receive_window = u64::MAX;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_fails_with_invalid_idle_timeout() {
    let mut configuration = mock_base_configuration();
    configuration.max_idle_timeout = Duration::MAX;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_fails_with_invalid_stream_receive_window() {
    let mut configuration = mock_base_configuration();
    configuration.stream_receive_window = u64::MAX;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_fails_with_invalid_unidirectional_streams() {
    let mut configuration = mock_base_configuration();
    configuration.max_streams_uni = u64::MAX;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_fails_with_oversized_max_send_udp_payload_size() {
    let mut configuration = mock_base_configuration();
    configuration.max_send_udp_payload_size = u64::from(u16::MAX) + 1;

    let result = build_transport_configuration(&configuration);

    let Err(e) = result else {
        assert_eq!("err", "ok");
        unreachable!()
    };
    assert_eq!(e.kind(), ErrorKind::InvalidInput);
}

#[rstest]
fn test_build_transport_configuration_with_default_succeeds() {
    let configuration = mock_base_configuration();

    let result = build_transport_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

#[rstest]
fn test_build_transport_configuration_with_invalid_congestion_control_fails() {
    let mut configuration = mock_base_configuration();
    configuration.congestion_control_algorithm = "invalid_algo".to_owned();

    let result = build_transport_configuration(&configuration);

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
fn test_build_transport_configuration_with_valid_congestion_control(#[case] algorithm: &str) {
    let mut configuration = mock_base_configuration();
    configuration.congestion_control_algorithm = algorithm.to_owned();

    let result = build_transport_configuration(&configuration);

    let Ok(_) = result else {
        assert_eq!("ok", "err");
        unreachable!()
    };
}

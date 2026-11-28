//! FFI conversion logic for common configuration.

use std::path::PathBuf;
use std::time::Duration;

use pyo3::prelude::*;

use crate::common::config::{RustBaseConfig, RustClientConfig, RustServerConfig};

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustBaseConfig {
    type Error = PyErr;

    fn try_from(config: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let congestion_control_algorithm: String =
            config.getattr("congestion_control_algorithm")?.extract()?;
        let connection_receive_window: u64 =
            config.getattr("connection_receive_window")?.extract()?;
        let connection_send_window: u64 = config.getattr("connection_send_window")?.extract()?;
        let datagram_send_buffer_size: u64 =
            config.getattr("datagram_send_buffer_size")?.extract()?;
        let early_event_ttl: f64 = config.getattr("early_event_ttl")?.extract()?;
        let initial_max_data: u64 = config.getattr("initial_max_data")?.extract()?;
        let initial_max_streams_bidi: u64 =
            config.getattr("initial_max_streams_bidi")?.extract()?;
        let initial_max_streams_uni: u64 = config.getattr("initial_max_streams_uni")?.extract()?;
        let initial_rtt: f64 = config.getattr("initial_rtt")?.extract()?;
        let keep_alive_interval: Option<f64> = config.getattr("keep_alive_interval")?.extract()?;
        let max_capsule_size: u64 = config.getattr("max_capsule_size")?.extract()?;
        let max_connection_early_events: u64 =
            config.getattr("max_connection_early_events")?.extract()?;
        let max_connections: u64 = config.getattr("max_connections")?.extract()?;
        let max_field_section_size: u64 = config.getattr("max_field_section_size")?.extract()?;
        let max_idle_timeout: f64 = config.getattr("max_idle_timeout")?.extract()?;
        let max_pending_datagrams: u64 = config.getattr("max_pending_datagrams")?.extract()?;
        let max_pending_streams: u64 = config.getattr("max_pending_streams")?.extract()?;
        let max_send_udp_payload_size: u64 =
            config.getattr("max_send_udp_payload_size")?.extract()?;
        let max_session_early_events: u64 =
            config.getattr("max_session_early_events")?.extract()?;
        let max_sessions: u64 = config.getattr("max_sessions")?.extract()?;
        let max_streams_bidi: u64 = config.getattr("max_streams_bidi")?.extract()?;
        let max_streams_uni: u64 = config.getattr("max_streams_uni")?.extract()?;
        let max_udp_payload_size: u64 = config.getattr("max_udp_payload_size")?.extract()?;
        let max_write_buffer_size: u64 = config.getattr("max_write_buffer_size")?.extract()?;
        let pending_datagram_ttl: Option<f64> =
            config.getattr("pending_datagram_ttl")?.extract()?;
        let session_receive_window: u64 = config.getattr("session_receive_window")?.extract()?;
        let stream_receive_window: u64 = config.getattr("stream_receive_window")?.extract()?;

        Ok(RustBaseConfig {
            congestion_control_algorithm,
            connection_receive_window,
            connection_send_window,
            datagram_send_buffer_size,
            early_event_ttl: Duration::from_secs_f64(early_event_ttl),
            initial_max_data,
            initial_max_streams_bidi,
            initial_max_streams_uni,
            initial_rtt: Duration::from_secs_f64(initial_rtt),
            keep_alive_interval: keep_alive_interval.map(Duration::from_secs_f64),
            max_capsule_size,
            max_connection_early_events,
            max_connections,
            max_field_section_size,
            max_idle_timeout: Duration::from_secs_f64(max_idle_timeout),
            max_pending_datagrams,
            max_pending_streams,
            max_send_udp_payload_size,
            max_session_early_events,
            max_sessions,
            max_streams_bidi,
            max_streams_uni,
            max_udp_payload_size,
            max_write_buffer_size,
            pending_datagram_ttl: pending_datagram_ttl.map(Duration::from_secs_f64),
            session_receive_window,
            stream_receive_window,
        })
    }
}

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustClientConfig {
    type Error = PyErr;

    fn try_from(config: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let base = RustBaseConfig::try_from(config)?;

        let ca_certs: Option<String> = config.getattr("ca_certs")?.extract()?;
        let certfile: Option<String> = config.getattr("certfile")?.extract()?;
        let keyfile: Option<String> = config.getattr("keyfile")?.extract()?;
        let server_cert_hashes: Option<Vec<Vec<u8>>> =
            config.getattr("server_cert_hashes")?.extract()?;
        let verify_mode: i32 = config.getattr("verify_mode")?.extract()?;

        Ok(RustClientConfig {
            base,
            ca_certs: ca_certs.map(PathBuf::from),
            certfile: certfile.map(PathBuf::from),
            keyfile: keyfile.map(PathBuf::from),
            server_cert_hashes,
            verify_server_certificate: verify_mode != 0,
        })
    }
}

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustServerConfig {
    type Error = PyErr;

    fn try_from(config: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let base = RustBaseConfig::try_from(config)?;

        let bind_host: String = config.getattr("bind_host")?.extract()?;
        let bind_port: u16 = config.getattr("bind_port")?.extract()?;
        let ca_certs: Option<String> = config.getattr("ca_certs")?.extract()?;
        let certfile: String = config.getattr("certfile")?.extract()?;
        let keyfile: String = config.getattr("keyfile")?.extract()?;
        let verify_mode: i32 = config.getattr("verify_mode")?.extract()?;

        Ok(RustServerConfig {
            base,
            bind_host,
            bind_port,
            ca_certs: ca_certs.map(PathBuf::from),
            certfile: PathBuf::from(certfile),
            keyfile: PathBuf::from(keyfile),
            require_client_auth: verify_mode == 2,
        })
    }
}

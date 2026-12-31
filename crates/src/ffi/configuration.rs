//! FFI conversion logic for common configuration.

use std::path::PathBuf;
use std::time::Duration;

use pyo3::prelude::*;

use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustBaseConfiguration {
    type Error = PyErr;

    fn try_from(configuration: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let close_timeout: f64 = configuration.getattr("close_timeout")?.extract()?;
        let congestion_control_algorithm: String = configuration
            .getattr("congestion_control_algorithm")?
            .extract()?;
        let connection_receive_window: u64 = configuration
            .getattr("connection_receive_window")?
            .extract()?;
        let connection_send_window: u64 =
            configuration.getattr("connection_send_window")?.extract()?;
        let datagram_send_buffer_size: u64 = configuration
            .getattr("datagram_send_buffer_size")?
            .extract()?;
        let initial_max_data: u64 = configuration.getattr("initial_max_data")?.extract()?;
        let initial_max_streams_bidi: u64 = configuration
            .getattr("initial_max_streams_bidi")?
            .extract()?;
        let initial_max_streams_uni: u64 = configuration
            .getattr("initial_max_streams_uni")?
            .extract()?;
        let initial_rtt: f64 = configuration.getattr("initial_rtt")?.extract()?;
        let max_capsule_size: u64 = configuration.getattr("max_capsule_size")?.extract()?;
        let max_connections: u64 = configuration.getattr("max_connections")?.extract()?;
        let max_field_section_size: u64 =
            configuration.getattr("max_field_section_size")?.extract()?;
        let max_idle_timeout: f64 = configuration.getattr("max_idle_timeout")?.extract()?;
        let max_pending_datagrams: u64 =
            configuration.getattr("max_pending_datagrams")?.extract()?;
        let max_pending_streams: u64 = configuration.getattr("max_pending_streams")?.extract()?;
        let max_send_udp_payload_size: u64 = configuration
            .getattr("max_send_udp_payload_size")?
            .extract()?;
        let max_sessions: u64 = configuration.getattr("max_sessions")?.extract()?;
        let max_streams_bidi: u64 = configuration.getattr("max_streams_bidi")?.extract()?;
        let max_streams_uni: u64 = configuration.getattr("max_streams_uni")?.extract()?;
        let max_udp_payload_size: u64 = configuration.getattr("max_udp_payload_size")?.extract()?;
        let pending_datagram_ttl: Option<f64> =
            configuration.getattr("pending_datagram_ttl")?.extract()?;
        let session_receive_window: u64 =
            configuration.getattr("session_receive_window")?.extract()?;
        let stream_receive_window: u64 =
            configuration.getattr("stream_receive_window")?.extract()?;

        Ok(RustBaseConfiguration {
            close_timeout: Duration::from_secs_f64(close_timeout),
            congestion_control_algorithm,
            connection_receive_window,
            connection_send_window,
            datagram_send_buffer_size,
            initial_max_data,
            initial_max_streams_bidi,
            initial_max_streams_uni,
            initial_rtt: Duration::from_secs_f64(initial_rtt),
            max_capsule_size,
            max_connections,
            max_field_section_size,
            max_idle_timeout: Duration::from_secs_f64(max_idle_timeout),
            max_pending_datagrams,
            max_pending_streams,
            max_send_udp_payload_size,
            max_sessions,
            max_streams_bidi,
            max_streams_uni,
            max_udp_payload_size,
            pending_datagram_ttl: pending_datagram_ttl.map(Duration::from_secs_f64),
            session_receive_window,
            stream_receive_window,
        })
    }
}

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustClientConfiguration {
    type Error = PyErr;

    fn try_from(configuration: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let base = RustBaseConfiguration::try_from(configuration)?;

        let cafile: Option<String> = configuration.getattr("cafile")?.extract()?;
        let certfile: Option<String> = configuration.getattr("certfile")?.extract()?;
        let connection_attempt_delay: f64 = configuration
            .getattr("connection_attempt_delay")?
            .extract()?;
        let keep_alive_interval: Option<f64> =
            configuration.getattr("keep_alive_interval")?.extract()?;
        let keyfile: Option<String> = configuration.getattr("keyfile")?.extract()?;
        let server_certificate_hashes: Option<Vec<Vec<u8>>> = configuration
            .getattr("server_certificate_hashes")?
            .extract()?;
        let verify_mode: i32 = configuration.getattr("verify_mode")?.extract()?;

        let ssl = configuration.py().import("ssl")?;
        let verify_server_certificate =
            verify_mode != ssl.getattr("CERT_NONE")?.extract::<i32>()?;

        Ok(RustClientConfiguration {
            base,
            cafile: cafile.map(PathBuf::from),
            certfile: certfile.map(PathBuf::from),
            connection_attempt_delay: Duration::from_secs_f64(connection_attempt_delay),
            keep_alive_interval: keep_alive_interval.map(Duration::from_secs_f64),
            keyfile: keyfile.map(PathBuf::from),
            server_certificate_hashes,
            verify_server_certificate,
        })
    }
}

impl<'a> TryFrom<&Bound<'a, PyAny>> for RustServerConfiguration {
    type Error = PyErr;

    fn try_from(configuration: &Bound<'a, PyAny>) -> Result<Self, Self::Error> {
        let base = RustBaseConfiguration::try_from(configuration)?;

        let bind_host: String = configuration.getattr("bind_host")?.extract()?;
        let bind_port: u16 = configuration.getattr("bind_port")?.extract()?;
        let cafile: Option<String> = configuration.getattr("cafile")?.extract()?;
        let certfile: String = configuration.getattr("certfile")?.extract()?;
        let early_event_ttl: f64 = configuration.getattr("early_event_ttl")?.extract()?;
        let keyfile: String = configuration.getattr("keyfile")?.extract()?;
        let max_connection_early_events: u64 = configuration
            .getattr("max_connection_early_events")?
            .extract()?;
        let max_session_early_events: u64 = configuration
            .getattr("max_session_early_events")?
            .extract()?;
        let verify_mode: i32 = configuration.getattr("verify_mode")?.extract()?;

        let ssl = configuration.py().import("ssl")?;
        let require_client_certificate =
            verify_mode == ssl.getattr("CERT_REQUIRED")?.extract::<i32>()?;
        let verify_client_certificate =
            verify_mode != ssl.getattr("CERT_NONE")?.extract::<i32>()?;

        Ok(RustServerConfiguration {
            base,
            bind_host,
            bind_port,
            cafile: cafile.map(PathBuf::from),
            certfile: PathBuf::from(certfile),
            early_event_ttl: Duration::from_secs_f64(early_event_ttl),
            keyfile: PathBuf::from(keyfile),
            max_connection_early_events,
            max_session_early_events,
            require_client_certificate,
            verify_client_certificate,
        })
    }
}

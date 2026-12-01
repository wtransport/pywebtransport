//! FFI conversion logic for common types.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyString, PyTuple};

use crate::common::types::{
    ConnectionState, EventType, SessionState, StreamDirection, StreamReceiveState, StreamSendState,
};

impl<'py> IntoPyObject<'py> for ConnectionState {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Closed => "closed",
            Self::Closing => "closing",
            Self::Connected => "connected",
            Self::Connecting => "connecting",
            Self::Idle => "idle",
        };

        Ok(PyString::intern(py, value))
    }
}

impl<'py> IntoPyObject<'py> for EventType {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::ConnectionClosed => "connection_closed",
            Self::ConnectionEstablished => "connection_established",
            Self::SessionClosed => "session_closed",
            Self::SessionDataBlocked => "session_data_blocked",
            Self::SessionDraining => "session_draining",
            Self::SessionMaxDataUpdated => "session_max_data_updated",
            Self::SessionMaxStreamsBidiUpdated => "session_max_streams_bidi_updated",
            Self::SessionMaxStreamsUniUpdated => "session_max_streams_uni_updated",
            Self::SessionPending => "session_pending",
            Self::SessionReady => "session_ready",
            Self::SessionRequestReceived => "session_request_received",
            Self::SessionStreamsBlocked => "session_streams_blocked",
            Self::StreamAllDataCommitted => "stream_all_data_committed",
            Self::StreamClosed => "stream_closed",
            Self::StreamOpened => "stream_opened",
            Self::StreamResetReceived => "stream_reset_received",
            Self::StreamStopSendingReceived => "stream_stop_sending_received",
        };

        Ok(PyString::intern(py, value))
    }
}

impl<'py> IntoPyObject<'py> for SessionState {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Closed => "closed",
            Self::Closing => "closing",
            Self::Connected => "connected",
            Self::Connecting => "connecting",
            Self::Draining => "draining",
        };

        Ok(PyString::intern(py, value))
    }
}

impl<'py> IntoPyObject<'py> for StreamDirection {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Bidirectional => "bidirectional",
            Self::ReceiveOnly => "receive_only",
            Self::SendOnly => "send_only",
        };

        Ok(PyString::intern(py, value))
    }
}

impl<'py> IntoPyObject<'py> for StreamReceiveState {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::DataRead => "data_read",
            Self::DataReceived => "data_received",
            Self::Receive => "receive",
            Self::ResetRead => "reset_read",
        };

        Ok(PyString::intern(py, value))
    }
}

impl<'py> IntoPyObject<'py> for StreamSendState {
    type Target = PyString;
    type Output = Bound<'py, PyString>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::DataReceived => "data_received",
            Self::DataSent => "data_sent",
            Self::Ready => "ready",
            Self::ResetSent => "reset_sent",
        };

        Ok(PyString::intern(py, value))
    }
}

pub(super) fn extract_socket_address(object: &Bound<'_, PyAny>) -> PyResult<SocketAddr> {
    if let Ok((ip, port, flowinfo, scope_id)) = object.extract::<(String, u16, u32, u32)>() {
        let ip: Ipv6Addr = ip.parse().map_err(|e| {
            PyValueError::new_err(format!(
                "socket_address convert invalid actual={ip} err={e}"
            ))
        })?;

        Ok(SocketAddr::V6(SocketAddrV6::new(
            ip,
            port,
            flowinfo.to_be(),
            scope_id,
        )))
    } else if let Ok((ip, port)) = object.extract::<(String, u16)>() {
        let ip: Ipv4Addr = ip.parse().map_err(|e| {
            PyValueError::new_err(format!(
                "socket_address convert invalid actual={ip} err={e}"
            ))
        })?;

        Ok(SocketAddr::V4(SocketAddrV4::new(ip, port)))
    } else {
        Err(PyValueError::new_err(format!(
            "socket_address convert invalid actual={object}"
        )))
    }
}

pub(super) fn socket_address_to_py(
    py: Python<'_>,
    address: SocketAddr,
) -> PyResult<Bound<'_, PyTuple>> {
    match address {
        SocketAddr::V4(address) => (address.ip().to_string(), address.port()).into_pyobject(py),
        SocketAddr::V6(address) => (
            address.ip().to_string(),
            address.port(),
            u32::from_be(address.flowinfo()),
            address.scope_id(),
        )
            .into_pyobject(py),
    }
}

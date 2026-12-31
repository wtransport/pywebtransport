//! FFI conversion logic for common types.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyTuple;

use crate::common::types::{
    ConnectionState, ConnectionTermination, SessionState, StreamDirection, StreamReceiveState,
    StreamSendState,
};

static TYPE_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();

impl<'py> IntoPyObject<'py> for ConnectionState {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Closed => "closed",
            Self::Closing => "closing",
            Self::Connected => "connected",
            Self::Connecting => "connecting",
            Self::Handshaking => "handshaking",
        };

        enumeration_to_py(py, "ConnectionState", value)
    }
}

impl<'py> IntoPyObject<'py> for ConnectionTermination {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::IdleTimeout => "idle_timeout",
            Self::LocalClose => "local_close",
            Self::PeerClose => "peer_close",
            Self::StatelessReset => "stateless_reset",
            Self::VersionNegotiation => "version_negotiation",
        };

        enumeration_to_py(py, "ConnectionTermination", value)
    }
}

impl<'py> IntoPyObject<'py> for SessionState {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Closed => "closed",
            Self::Closing => "closing",
            Self::Connected => "connected",
            Self::Connecting => "connecting",
            Self::Draining => "draining",
        };

        enumeration_to_py(py, "SessionState", value)
    }
}

impl<'py> IntoPyObject<'py> for StreamDirection {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::Bidirectional => "bidirectional",
            Self::ReceiveOnly => "receive_only",
            Self::SendOnly => "send_only",
        };

        enumeration_to_py(py, "StreamDirection", value)
    }
}

impl<'py> IntoPyObject<'py> for StreamReceiveState {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::DataRead => "data_read",
            Self::DataReceived => "data_received",
            Self::Receive => "receive",
            Self::ResetRead => "reset_read",
        };

        enumeration_to_py(py, "StreamReceiveState", value)
    }
}

impl<'py> IntoPyObject<'py> for StreamSendState {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let value = match self {
            Self::DataReceived => "data_received",
            Self::DataSent => "data_sent",
            Self::Ready => "ready",
            Self::ResetSent => "reset_sent",
        };

        enumeration_to_py(py, "StreamSendState", value)
    }
}

pub(super) fn extract_socket_address(object: &Bound<'_, PyAny>) -> PyResult<SocketAddr> {
    if let Ok((ip, port, flowinfo, scope_id)) = object.extract::<(String, u16, u32, u32)>()
        && let Ok(ip) = ip.parse::<Ipv6Addr>()
    {
        Ok(SocketAddr::V6(SocketAddrV6::new(
            ip,
            port,
            flowinfo.to_be(),
            scope_id,
        )))
    } else if let Ok((ip, port)) = object.extract::<(String, u16)>()
        && let Ok(ip) = ip.parse::<Ipv4Addr>()
    {
        Ok(SocketAddr::V4(SocketAddrV4::new(ip, port)))
    } else {
        Err(PyRuntimeError::new_err(
            "runtime_socket_address convert invalid",
        ))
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

fn enumeration_to_py<'py>(
    py: Python<'py>,
    class_name: &str,
    value: &str,
) -> PyResult<Bound<'py, PyAny>> {
    TYPE_MODULE
        .get_or_try_init(py, || py.import("pywebtransport.types").map(Into::into))?
        .bind(py)
        .getattr(class_name)?
        .call1((value,))
}

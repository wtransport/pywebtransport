//! FFI conversion logic for events.

use bytes::Bytes;
use pyo3::IntoPyObjectExt;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::asyncio::CancelledError;
use pyo3::exceptions::{PyOverflowError, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};

use crate::common::constants::QUIC_VARINT_LIMIT;
use crate::common::types::{H3ErrorCode, Headers};
use crate::ffi::abi::{
    COMMAND_FAILED, COMPLETE_USER_COMMAND, CONNECTION_CLOSED, CONNECTION_EFFECTS,
    CONNECTION_ESTABLISHED, CONNECTION_MAX_STREAMS_BIDI_UPDATED,
    CONNECTION_MAX_STREAMS_UNI_UPDATED, CONNECTION_SPAWNED, EMIT_CONNECTION_EVENT,
    EMIT_SESSION_EVENT, EMIT_STREAM_EVENT, FAIL_USER_COMMAND, REACTOR_SHUTDOWN,
    RETURN_USER_COMMAND, SESSION_CLOSED, SESSION_DATA_BLOCKED, SESSION_DRAINING,
    SESSION_MAX_DATA_UPDATED, SESSION_MAX_STREAMS_BIDI_UPDATED, SESSION_MAX_STREAMS_UNI_UPDATED,
    SESSION_PENDING, SESSION_READY, SESSION_REQUEST_RECEIVED, SESSION_STREAMS_BLOCKED_BIDI,
    SESSION_STREAMS_BLOCKED_UNI, STREAM_ALL_DATA_COMMITTED, STREAM_CLOSED, STREAM_OPENED,
    STREAM_RESET_RECEIVED, STREAM_STOP_SENDING_RECEIVED, USER_ACCEPT_SESSION,
    USER_CANCEL_CREATE_SESSION_COMMAND, USER_CANCEL_CREATE_STREAM_COMMAND, USER_CLOSE_CONNECTION,
    USER_CLOSE_SESSION, USER_CREATE_SESSION, USER_CREATE_STREAM, USER_DRAIN_CONNECTION,
    USER_DRAIN_SESSION, USER_GET_CONNECTION_DIAGNOSTICS, USER_GET_KEYING_MATERIAL,
    USER_GET_MAX_DATAGRAM_SIZE, USER_GET_PEER_CERTIFICATES, USER_GET_REMOTE_ADDRESS,
    USER_GET_SESSION_DIAGNOSTICS, USER_GET_STREAM_DIAGNOSTICS, USER_READ_DATAGRAM,
    USER_READ_STREAM, USER_REJECT_SESSION, USER_RESET_STREAM, USER_SEND_DATAGRAM, USER_STOP_STREAM,
    USER_WRITE_STREAM,
};
use crate::ffi::types;
use crate::protocol::events::{CommandError, CommandResult, Effect, ProtocolEvent};
use crate::protocol::{ConnectionEvent, SessionEvent, StreamEvent};
use crate::runtime::channel::RuntimeEvent;
use crate::transport::endpoint::TransportEvent;

static EXCEPTION_MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();

impl<'py> IntoPyObject<'py> for ConnectionEvent {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            ConnectionEvent::Closed {
                h3_error_code,
                quic_error_code,
                reason,
                termination,
            } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        h3_error_code.into_pyobject(py)?.into_any(),
                        quic_error_code.into_pyobject(py)?.into_any(),
                        reason.into_pyobject(py)?.into_any(),
                        termination.into_pyobject(py)?,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_CLOSED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            ConnectionEvent::Established => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_ESTABLISHED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            ConnectionEvent::MaxStreamsBidiUpdated => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_MAX_STREAMS_BIDI_UPDATED
                            .into_pyobject(py)?
                            .into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            ConnectionEvent::MaxStreamsUniUpdated => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_MAX_STREAMS_UNI_UPDATED
                            .into_pyobject(py)?
                            .into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
        }
    }
}

impl<'py> IntoPyObject<'py> for Effect {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            Effect::CompleteUserCommand { command_id, result } => {
                let result = match result {
                    CommandResult::ConnectionDiagnostics(diagnostics) => {
                        let py_diagnostics = PyDict::new(py);

                        py_diagnostics.set_item("connected_at", diagnostics.connected_at)?;
                        py_diagnostics
                            .set_item("connection_handle", diagnostics.connection_handle)?;
                        py_diagnostics.set_item(
                            "error",
                            diagnostics.error.map(|error| {
                                create_py_exception(
                                    py,
                                    CommandError::ConnectionTerminated { error: Some(error) },
                                    "wt_connection validate failed",
                                )
                            }),
                        )?;
                        py_diagnostics.set_item("is_client", diagnostics.is_client)?;
                        py_diagnostics
                            .set_item("local_goaway_sent", diagnostics.local_goaway_sent)?;
                        py_diagnostics.set_item(
                            "peer_enable_connect_protocol",
                            diagnostics.peer_enable_connect_protocol,
                        )?;
                        py_diagnostics
                            .set_item("peer_goaway_received", diagnostics.peer_goaway_received)?;
                        py_diagnostics
                            .set_item("peer_h3_datagram", diagnostics.peer_h3_datagram)?;
                        py_diagnostics
                            .set_item("peer_initial_max_data", diagnostics.peer_initial_max_data)?;
                        py_diagnostics.set_item(
                            "peer_initial_max_streams_bidi",
                            diagnostics.peer_initial_max_streams_bidi,
                        )?;
                        py_diagnostics.set_item(
                            "peer_initial_max_streams_uni",
                            diagnostics.peer_initial_max_streams_uni,
                        )?;
                        py_diagnostics.set_item(
                            "peer_max_datagram_frame_size_received",
                            diagnostics.peer_max_datagram_frame_size_received,
                        )?;
                        py_diagnostics.set_item(
                            "peer_max_field_section_size",
                            diagnostics.peer_max_field_section_size,
                        )?;
                        py_diagnostics.set_item(
                            "peer_settings_received",
                            diagnostics.peer_settings_received,
                        )?;
                        py_diagnostics.set_item("peer_wt_enabled", diagnostics.peer_wt_enabled)?;
                        py_diagnostics.set_item("state", diagnostics.state)?;

                        py_diagnostics.into_any()
                    }
                    CommandResult::ConnectionHandle(handle) => handle.into_pyobject(py)?.into_any(),
                    CommandResult::Datagram(bytes)
                    | CommandResult::KeyingMaterial(bytes)
                    | CommandResult::StreamData(bytes) => PyBytes::new(py, &bytes).into_any(),
                    CommandResult::DatagramSent(datagram_sent) => {
                        datagram_sent.into_bound_py_any(py)?
                    }
                    CommandResult::MaxDatagramSize(max_datagram_size) => {
                        max_datagram_size.into_pyobject(py)?.into_any()
                    }
                    CommandResult::None => py.None().into_bound(py).into_any(),
                    CommandResult::PeerCertificates(peer_certificates) => PyList::new(
                        py,
                        peer_certificates
                            .iter()
                            .map(|certificate| PyBytes::new(py, certificate)),
                    )?
                    .into_any(),
                    CommandResult::RemoteAddress(remote_address) => {
                        types::socket_address_to_py(py, remote_address)?.into_any()
                    }
                    CommandResult::SessionDiagnostics(diagnostics) => {
                        let py_diagnostics = PyDict::new(py);

                        py_diagnostics.set_item("created_at", diagnostics.created_at)?;
                        py_diagnostics.set_item("data_consumed", diagnostics.data_consumed)?;
                        py_diagnostics.set_item("data_received", diagnostics.data_received)?;
                        py_diagnostics.set_item("data_sent", diagnostics.data_sent)?;
                        py_diagnostics.set_item(
                            "flow_control_negotiated",
                            diagnostics.flow_control_negotiated,
                        )?;
                        py_diagnostics.set_item(
                            "headers",
                            PyTuple::new(
                                py,
                                diagnostics.headers.iter().map(|(key, value)| {
                                    (PyBytes::new(py, key), PyBytes::new(py, value))
                                }),
                            )?,
                        )?;
                        py_diagnostics.set_item("is_client", diagnostics.is_client)?;
                        py_diagnostics.set_item("local_max_data", diagnostics.local_max_data)?;
                        py_diagnostics.set_item(
                            "local_max_streams_bidi",
                            diagnostics.local_max_streams_bidi,
                        )?;
                        py_diagnostics
                            .set_item("local_max_streams_uni", diagnostics.local_max_streams_uni)?;
                        py_diagnostics.set_item(
                            "local_streams_bidi_opened",
                            diagnostics.local_streams_bidi_opened,
                        )?;
                        py_diagnostics.set_item(
                            "local_streams_uni_opened",
                            diagnostics.local_streams_uni_opened,
                        )?;
                        py_diagnostics.set_item("path", &diagnostics.path)?;
                        py_diagnostics.set_item("peer_max_data", diagnostics.peer_max_data)?;
                        py_diagnostics
                            .set_item("peer_max_streams_bidi", diagnostics.peer_max_streams_bidi)?;
                        py_diagnostics
                            .set_item("peer_max_streams_uni", diagnostics.peer_max_streams_uni)?;
                        py_diagnostics.set_item(
                            "peer_streams_bidi_closed",
                            diagnostics.peer_streams_bidi_closed,
                        )?;
                        py_diagnostics.set_item(
                            "peer_streams_bidi_opened",
                            diagnostics.peer_streams_bidi_opened,
                        )?;
                        py_diagnostics.set_item(
                            "peer_streams_uni_closed",
                            diagnostics.peer_streams_uni_closed,
                        )?;
                        py_diagnostics.set_item(
                            "peer_streams_uni_opened",
                            diagnostics.peer_streams_uni_opened,
                        )?;
                        py_diagnostics.set_item("ready_at", diagnostics.ready_at)?;
                        py_diagnostics.set_item(
                            "response_headers",
                            diagnostics
                                .response_headers
                                .as_ref()
                                .map(|response_headers| {
                                    PyTuple::new(
                                        py,
                                        response_headers.iter().map(|(key, value)| {
                                            (PyBytes::new(py, key), PyBytes::new(py, value))
                                        }),
                                    )
                                })
                                .transpose()?,
                        )?;
                        py_diagnostics.set_item("session_id", diagnostics.session_id)?;
                        py_diagnostics.set_item("state", diagnostics.state)?;
                        py_diagnostics.set_item("status_code", diagnostics.status_code)?;
                        py_diagnostics.set_item(
                            "wt_available_protocols",
                            diagnostics
                                .wt_available_protocols
                                .as_ref()
                                .map(|wt_available_protocols| {
                                    PyTuple::new(py, wt_available_protocols)
                                })
                                .transpose()?,
                        )?;
                        py_diagnostics.set_item("wt_protocol", &diagnostics.wt_protocol)?;

                        py_diagnostics.into_any()
                    }
                    CommandResult::SessionId(session_id) => {
                        session_id.into_pyobject(py)?.into_any()
                    }
                    CommandResult::StreamDiagnostics(diagnostics) => {
                        let py_diagnostics = PyDict::new(py);

                        py_diagnostics.set_item("created_at", diagnostics.created_at)?;
                        py_diagnostics.set_item("direction", diagnostics.direction)?;
                        py_diagnostics
                            .set_item("is_peer_initiated", diagnostics.is_peer_initiated)?;
                        py_diagnostics.set_item(
                            "receive_error",
                            termination_error_to_py(
                                py,
                                diagnostics.receive_error,
                                "wt_receive_stream validate failed",
                            )?,
                        )?;
                        py_diagnostics.set_item("receive_state", diagnostics.receive_state)?;
                        py_diagnostics.set_item(
                            "send_error",
                            termination_error_to_py(
                                py,
                                diagnostics.send_error,
                                "wt_send_stream validate failed",
                            )?,
                        )?;
                        py_diagnostics.set_item("send_state", diagnostics.send_state)?;
                        py_diagnostics.set_item("session_id", diagnostics.session_id)?;
                        py_diagnostics.set_item("stream_id", diagnostics.stream_id)?;

                        py_diagnostics.into_any()
                    }
                    CommandResult::StreamId(stream_id) => stream_id.into_pyobject(py)?.into_any(),
                };

                let payload =
                    PyTuple::new(py, &[command_id.into_pyobject(py)?.into_any(), result])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        COMPLETE_USER_COMMAND.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            Effect::EmitConnectionEvent {
                connection_handle,
                event,
            } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        connection_handle.into_pyobject(py)?.into_any(),
                        event.into_pyobject(py)?,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        EMIT_CONNECTION_EVENT.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            Effect::EmitSessionEvent { event, session_id } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        event.into_pyobject(py)?,
                        session_id.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        EMIT_SESSION_EVENT.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            Effect::EmitStreamEvent { event, stream_id } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        event.into_pyobject(py)?,
                        stream_id.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        EMIT_STREAM_EVENT.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            Effect::FailUserCommand {
                command_id,
                error,
                reason,
            } => {
                let py_exception = create_py_exception(py, error, &reason);
                let payload = PyTuple::new(
                    py,
                    &[
                        command_id.into_pyobject(py)?.into_any(),
                        py_exception.into_bound_py_any(py)?,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        FAIL_USER_COMMAND.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            Effect::ReturnUserCommand { command_id } => {
                let payload = PyTuple::new(py, &[command_id.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        RETURN_USER_COMMAND.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            _ => Err(PyRuntimeError::new_err("runtime_effect convert invalid")),
        }
    }
}

impl<'a, 'py> FromPyObject<'a, 'py> for ProtocolEvent {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        let Ok((opcode, payload)) = obj.extract::<(u8, Bound<'_, PyTuple>)>() else {
            return Err(PyRuntimeError::new_err("runtime_event convert invalid"));
        };

        match opcode {
            USER_ACCEPT_SESSION => Ok(ProtocolEvent::UserAcceptSession {
                command_id: payload.get_item(0)?.extract()?,
                headers: extract_headers(&payload.get_item(1)?)?,
                session_id: payload.get_item(2)?.extract()?,
                wt_protocol: payload.get_item(3)?.extract()?,
            }),
            USER_CANCEL_CREATE_SESSION_COMMAND => {
                Ok(ProtocolEvent::UserCancelCreateSessionCommand {
                    command_id: payload.get_item(0)?.extract()?,
                })
            }
            USER_CANCEL_CREATE_STREAM_COMMAND => Ok(ProtocolEvent::UserCancelCreateStreamCommand {
                command_id: payload.get_item(0)?.extract()?,
                session_id: payload.get_item(1)?.extract()?,
            }),
            USER_CLOSE_CONNECTION => Ok(ProtocolEvent::UserCloseConnection {
                command_id: payload.get_item(0)?.extract()?,
                error_code: extract_h3_error_code(&payload.get_item(1)?)?,
                reason: payload
                    .get_item(2)?
                    .extract::<Option<String>>()?
                    .map(Into::into),
            }),
            USER_CLOSE_SESSION => Ok(ProtocolEvent::UserCloseSession {
                command_id: payload.get_item(0)?.extract()?,
                error_code: payload.get_item(1)?.extract()?,
                reason: payload
                    .get_item(2)?
                    .extract::<Option<String>>()?
                    .map(Into::into),
                session_id: payload.get_item(3)?.extract()?,
            }),
            USER_CREATE_SESSION => Ok(ProtocolEvent::UserCreateSession {
                command_id: payload.get_item(0)?.extract()?,
                headers: extract_headers(&payload.get_item(1)?)?,
                path: payload.get_item(2)?.extract()?,
                wt_available_protocols: payload.get_item(3)?.extract()?,
            }),
            USER_CREATE_STREAM => Ok(ProtocolEvent::UserCreateStream {
                command_id: payload.get_item(0)?.extract()?,
                is_unidirectional: payload.get_item(1)?.extract()?,
                session_id: payload.get_item(2)?.extract()?,
            }),
            USER_DRAIN_CONNECTION => Ok(ProtocolEvent::UserDrainConnection {
                command_id: payload.get_item(0)?.extract()?,
            }),
            USER_DRAIN_SESSION => Ok(ProtocolEvent::UserDrainSession {
                command_id: payload.get_item(0)?.extract()?,
                session_id: payload.get_item(1)?.extract()?,
            }),
            USER_GET_CONNECTION_DIAGNOSTICS => Ok(ProtocolEvent::UserGetConnectionDiagnostics {
                command_id: payload.get_item(0)?.extract()?,
            }),
            USER_GET_KEYING_MATERIAL => Ok(ProtocolEvent::UserGetKeyingMaterial {
                command_id: payload.get_item(0)?.extract()?,
                context: extract_bytes(&payload.get_item(1)?)?,
                label: payload.get_item(2)?.extract()?,
                length: payload.get_item(3)?.extract()?,
                session_id: payload.get_item(4)?.extract()?,
            }),
            USER_GET_MAX_DATAGRAM_SIZE => Ok(ProtocolEvent::UserGetMaxDatagramSize {
                command_id: payload.get_item(0)?.extract()?,
                session_id: payload.get_item(1)?.extract()?,
            }),
            USER_GET_PEER_CERTIFICATES => Ok(ProtocolEvent::UserGetPeerCertificates {
                command_id: payload.get_item(0)?.extract()?,
            }),
            USER_GET_REMOTE_ADDRESS => Ok(ProtocolEvent::UserGetRemoteAddress {
                command_id: payload.get_item(0)?.extract()?,
            }),
            USER_GET_SESSION_DIAGNOSTICS => Ok(ProtocolEvent::UserGetSessionDiagnostics {
                command_id: payload.get_item(0)?.extract()?,
                session_id: payload.get_item(1)?.extract()?,
            }),
            USER_GET_STREAM_DIAGNOSTICS => Ok(ProtocolEvent::UserGetStreamDiagnostics {
                command_id: payload.get_item(0)?.extract()?,
                stream_id: payload.get_item(1)?.extract()?,
            }),
            USER_READ_DATAGRAM => Ok(ProtocolEvent::UserReadDatagram {
                command_id: payload.get_item(0)?.extract()?,
                session_id: payload.get_item(1)?.extract()?,
            }),
            USER_READ_STREAM => Ok(ProtocolEvent::UserReadStream {
                command_id: payload.get_item(0)?.extract()?,
                max_size: payload
                    .get_item(1)?
                    .extract::<Option<u64>>()?
                    .unwrap_or(u64::MAX),
                stream_id: payload.get_item(2)?.extract()?,
            }),
            USER_REJECT_SESSION => Ok(ProtocolEvent::UserRejectSession {
                command_id: payload.get_item(0)?.extract()?,
                headers: extract_headers(&payload.get_item(1)?)?,
                session_id: payload.get_item(2)?.extract()?,
                status_code: payload.get_item(3)?.extract()?,
            }),
            USER_RESET_STREAM => Ok(ProtocolEvent::UserResetStream {
                command_id: payload.get_item(0)?.extract()?,
                error_code: payload.get_item(1)?.extract()?,
                stream_id: payload.get_item(2)?.extract()?,
            }),
            USER_SEND_DATAGRAM => Ok(ProtocolEvent::UserSendDatagram {
                command_id: payload.get_item(0)?.extract()?,
                data: extract_bytes(&payload.get_item(1)?)?,
                session_id: payload.get_item(2)?.extract()?,
            }),
            USER_STOP_STREAM => Ok(ProtocolEvent::UserStopStream {
                command_id: payload.get_item(0)?.extract()?,
                error_code: payload.get_item(1)?.extract()?,
                stream_id: payload.get_item(2)?.extract()?,
            }),
            USER_WRITE_STREAM => Ok(ProtocolEvent::UserWriteStream {
                command_id: payload.get_item(0)?.extract()?,
                data: extract_bytes(&payload.get_item(1)?)?,
                end_stream: payload.get_item(2)?.extract()?,
                stream_id: payload.get_item(3)?.extract()?,
            }),
            _ => Err(PyRuntimeError::new_err("runtime_event convert invalid")),
        }
    }
}

impl<'py> IntoPyObject<'py> for RuntimeEvent {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            RuntimeEvent::ReactorShutdown { is_panicking } => {
                let payload = PyTuple::new(py, &[is_panicking.into_bound_py_any(py)?])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        REACTOR_SHUTDOWN.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            RuntimeEvent::TransportEvent(TransportEvent::CommandFailed {
                command_id,
                error,
                reason,
            }) => {
                let py_exception = create_py_exception(py, error, &reason);
                let payload = PyTuple::new(
                    py,
                    &[
                        command_id.into_pyobject(py)?.into_any(),
                        py_exception.into_bound_py_any(py)?,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        COMMAND_FAILED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            RuntimeEvent::TransportEvent(TransportEvent::ConnectionEffects { effects, handle }) => {
                let payload = PyTuple::new(
                    py,
                    &[
                        effects.into_pyobject(py)?.into_any(),
                        handle.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_EFFECTS.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            RuntimeEvent::TransportEvent(TransportEvent::ConnectionSpawned { handle }) => {
                let payload = PyTuple::new(py, &[handle.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        CONNECTION_SPAWNED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
        }
    }
}

impl<'py> IntoPyObject<'py> for SessionEvent {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            SessionEvent::Closed {
                connection_error,
                error_code,
                reason,
                response_headers,
                status_code,
            } => {
                let connection_error = connection_error.map(|error| {
                    create_py_exception(
                        py,
                        CommandError::ConnectionTerminated { error: Some(error) },
                        "wt_connection validate failed",
                    )
                });
                let response_headers = match response_headers {
                    None => py.None().into_bound(py).into_any(),
                    Some(response_headers) => PyTuple::new(
                        py,
                        response_headers
                            .iter()
                            .map(|(key, value)| (PyBytes::new(py, key), PyBytes::new(py, value))),
                    )?
                    .into_any(),
                };

                let payload = PyTuple::new(
                    py,
                    &[
                        connection_error.into_pyobject(py)?.into_any(),
                        error_code.into_pyobject(py)?.into_any(),
                        reason.into_pyobject(py)?.into_any(),
                        response_headers,
                        status_code.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_CLOSED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::DataBlocked => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_DATA_BLOCKED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::Draining => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_DRAINING.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::MaxDataUpdated { peer_max_data } => {
                let payload = PyTuple::new(py, &[peer_max_data.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_MAX_DATA_UPDATED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::MaxStreamsBidiUpdated {
                peer_max_streams_bidi,
            } => {
                let payload =
                    PyTuple::new(py, &[peer_max_streams_bidi.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_MAX_STREAMS_BIDI_UPDATED
                            .into_pyobject(py)?
                            .into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::MaxStreamsUniUpdated {
                peer_max_streams_uni,
            } => {
                let payload =
                    PyTuple::new(py, &[peer_max_streams_uni.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_MAX_STREAMS_UNI_UPDATED
                            .into_pyobject(py)?
                            .into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::Pending {
                headers,
                path,
                wt_available_protocols,
            } => {
                let wt_available_protocols = match wt_available_protocols {
                    None => py.None().into_bound(py).into_any(),
                    Some(wt_available_protocols) => {
                        PyTuple::new(py, wt_available_protocols)?.into_any()
                    }
                };

                let payload = PyTuple::new(
                    py,
                    &[
                        PyTuple::new(
                            py,
                            headers.iter().map(|(key, value)| {
                                (PyBytes::new(py, key), PyBytes::new(py, value))
                            }),
                        )?
                        .into_any(),
                        path.into_pyobject(py)?.into_any(),
                        wt_available_protocols,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_PENDING.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::Ready {
                response_headers,
                status_code,
                wt_protocol,
            } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        PyTuple::new(
                            py,
                            response_headers.iter().map(|(key, value)| {
                                (PyBytes::new(py, key), PyBytes::new(py, value))
                            }),
                        )?
                        .into_any(),
                        status_code.into_pyobject(py)?.into_any(),
                        wt_protocol.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_READY.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::RequestReceived {
                headers,
                path,
                wt_available_protocols,
            } => {
                let wt_available_protocols = match wt_available_protocols {
                    None => py.None().into_bound(py).into_any(),
                    Some(wt_available_protocols) => {
                        PyTuple::new(py, wt_available_protocols)?.into_any()
                    }
                };

                let payload = PyTuple::new(
                    py,
                    &[
                        PyTuple::new(
                            py,
                            headers.iter().map(|(key, value)| {
                                (PyBytes::new(py, key), PyBytes::new(py, value))
                            }),
                        )?
                        .into_any(),
                        path.into_pyobject(py)?.into_any(),
                        wt_available_protocols,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_REQUEST_RECEIVED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::StreamsBlockedBidi => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_STREAMS_BLOCKED_BIDI.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            SessionEvent::StreamsBlockedUni => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        SESSION_STREAMS_BLOCKED_UNI.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
        }
    }
}

impl<'py> IntoPyObject<'py> for StreamEvent {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        match self {
            StreamEvent::AllDataCommitted => {
                let payload = PyTuple::empty(py);

                Ok(PyTuple::new(
                    py,
                    &[
                        STREAM_ALL_DATA_COMMITTED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            StreamEvent::Closed {
                receive_error,
                send_error,
            } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        termination_error_to_py(
                            py,
                            receive_error,
                            "wt_receive_stream validate failed",
                        )?,
                        termination_error_to_py(py, send_error, "wt_send_stream validate failed")?,
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        STREAM_CLOSED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            StreamEvent::Opened {
                direction,
                is_peer_initiated,
                session_id,
            } => {
                let payload = PyTuple::new(
                    py,
                    &[
                        direction.into_pyobject(py)?,
                        is_peer_initiated.into_bound_py_any(py)?,
                        session_id.into_pyobject(py)?.into_any(),
                    ],
                )?;

                Ok(PyTuple::new(
                    py,
                    &[
                        STREAM_OPENED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            StreamEvent::ResetReceived { error_code } => {
                let payload = PyTuple::new(py, &[error_code.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        STREAM_RESET_RECEIVED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
            StreamEvent::StopSendingReceived { error_code } => {
                let payload = PyTuple::new(py, &[error_code.into_pyobject(py)?.into_any()])?;

                Ok(PyTuple::new(
                    py,
                    &[
                        STREAM_STOP_SENDING_RECEIVED.into_pyobject(py)?.into_any(),
                        payload.into_any(),
                    ],
                )?
                .into_any())
            }
        }
    }
}

fn create_py_exception(py: Python<'_>, error: CommandError, reason: &str) -> PyErr {
    let kwargs = PyDict::new(py);
    let class_name = match error {
        CommandError::Cancelled => return CancelledError::new_err(reason.to_owned()),
        CommandError::ConnectionTerminated { error } => {
            if let Some(error) = error {
                kwargs.set_item("termination", error.termination).ok();
                kwargs.set_item("h3_error_code", error.h3_error_code).ok();
                kwargs
                    .set_item("quic_error_code", error.quic_error_code)
                    .ok();
                kwargs.set_item("reason", &error.reason).ok();
            }
            "WebTransportConnectionError"
        }
        CommandError::Invalid => return PyValueError::new_err(reason.to_owned()),
        CommandError::SessionTerminated { error } => {
            if let Some(error) = error {
                if let Some(response_headers) = &error.response_headers
                    && let Ok(response_headers) = PyTuple::new(
                        py,
                        response_headers
                            .iter()
                            .map(|(key, value)| (PyBytes::new(py, key), PyBytes::new(py, value))),
                    )
                {
                    kwargs.set_item("response_headers", response_headers).ok();
                }
                kwargs.set_item("status_code", error.status_code).ok();
                kwargs.set_item("error_code", error.error_code).ok();
                kwargs.set_item("reason", &error.reason).ok();
            }
            "WebTransportSessionError"
        }
        CommandError::StreamTerminated { error_code } => {
            kwargs.set_item("error_code", error_code).ok();
            "WebTransportStreamError"
        }
    };

    let instance = EXCEPTION_MODULE
        .get_or_try_init(py, || {
            py.import("pywebtransport.exceptions").map(Into::into)
        })
        .and_then(|module| module.bind(py).getattr(class_name))
        .and_then(|class| class.call((reason,), Some(&kwargs)));

    match instance {
        Err(e) => e,
        Ok(instance) => PyErr::from_value(instance),
    }
}

fn extract_bytes(object: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    let buffer = object
        .extract::<PyBuffer<u8>>()
        .map_err(PyTypeError::new_err)?;

    Ok(Bytes::from(buffer.to_vec(object.py())?))
}

fn extract_field_string(object: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(object) = object.extract::<Bound<'_, PyString>>() {
        return Ok(Bytes::copy_from_slice(object.to_str()?.as_bytes()));
    }

    extract_bytes(object)
}

fn extract_h3_error_code(object: &Bound<'_, PyAny>) -> PyResult<H3ErrorCode> {
    let error_code: H3ErrorCode = object.extract()?;

    if error_code > QUIC_VARINT_LIMIT {
        return Err(PyOverflowError::new_err("h3_error_code validate exceeded"));
    }

    Ok(error_code)
}

fn extract_headers(object: &Bound<'_, PyAny>) -> PyResult<Headers> {
    let mut headers = Vec::new();

    if let Ok(object) = object.extract::<Bound<'_, PyDict>>() {
        for (key, value) in object {
            process_header_item(&key, &value, &mut headers)?;
        }
    } else {
        for item in object.extract::<Bound<'_, PyList>>()? {
            let (key, value) = item.extract::<(Bound<'_, PyAny>, Bound<'_, PyAny>)>()?;
            process_header_item(&key, &value, &mut headers)?;
        }
    }

    Ok(headers)
}

fn process_header_item(
    key: &Bound<'_, PyAny>,
    value: &Bound<'_, PyAny>,
    headers: &mut Headers,
) -> PyResult<()> {
    let key = extract_field_string(key)?;
    let value = extract_field_string(value)?;

    let key = if key.iter().any(u8::is_ascii_uppercase) {
        Bytes::from(key.to_ascii_lowercase())
    } else {
        key
    };

    headers.push((key, value));

    Ok(())
}

fn termination_error_to_py<'py>(
    py: Python<'py>,
    error: Option<CommandError>,
    reason: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let Some(error) = error else {
        return Ok(py.None().into_bound(py));
    };

    let reason = match error {
        CommandError::ConnectionTerminated { .. } => "wt_connection validate failed",
        CommandError::SessionTerminated { .. } => "wt_session validate failed",
        _ => reason,
    };

    create_py_exception(py, error, reason).into_bound_py_any(py)
}

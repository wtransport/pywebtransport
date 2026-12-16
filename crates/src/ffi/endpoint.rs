//! FFI bindings for the endpoint.

use std::fmt::{self, Debug, Formatter};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::thread::JoinHandle;

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyList;
use quinn_proto::ConnectionHandle as QuicConnectionHandle;

use crate::common::config::{RustClientConfig, RustServerConfig};
use crate::ffi::types;
use crate::ffi::waker::PyWaker;
use crate::protocol::events::ProtocolEvent;
use crate::runtime::channel::{RuntimeChannels, RuntimeCommand, RuntimeCommandTx, RuntimeEventRx};
use crate::runtime::reactor::Reactor;

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<PyEndpoint>()?;

    Ok(())
}

#[pyclass(name = "Endpoint", module = "pywebtransport._pywebtransport")]
struct PyEndpoint {
    command_tx: RuntimeCommandTx,
    event_rx: RuntimeEventRx,
    local_addresses: Vec<SocketAddr>,
    reactor_thread: Mutex<Option<JoinHandle<()>>>,
}

#[pymethods]
impl PyEndpoint {
    #[new]
    #[pyo3(signature = (*, config, is_client, waker))]
    fn new(
        py: Python<'_>,
        config: &Bound<'_, PyAny>,
        is_client: bool,
        waker: &PyWaker,
    ) -> PyResult<Self> {
        let RuntimeChannels {
            command_rx,
            command_tx,
            event_rx,
            event_tx,
        } = RuntimeChannels::new();

        let waker_callback = waker.clone_waker_callback();

        let (reactor_thread, local_addresses) = if is_client {
            let config = RustClientConfig::try_from(config)?;

            py.detach(move || Reactor::start_client(command_rx, config, event_tx, waker_callback))?
        } else {
            let config = RustServerConfig::try_from(config)?;

            py.detach(move || Reactor::start_server(command_rx, config, event_tx, waker_callback))?
        };

        Ok(Self {
            command_tx,
            event_rx,
            local_addresses,
            reactor_thread: Mutex::new(Some(reactor_thread)),
        })
    }

    #[pyo3(signature = (*, command_id))]
    fn cancel_create_connection_command(&self, command_id: u64) -> PyResult<()> {
        self.command_tx
            .send(RuntimeCommand::CancelCreateConnectionCommand { command_id })
            .map_err(|e| PyRuntimeError::new_err(format!("rt_event send failed err={e}")))?;

        Ok(())
    }

    #[pyo3(signature = ())]
    fn close(&self, py: Python<'_>) {
        self.command_tx.send(RuntimeCommand::ShutdownReactor).ok();

        let reactor_thread = self
            .reactor_thread
            .lock()
            .ok()
            .and_then(|mut reactor_thread| reactor_thread.take());

        if let Some(handle) = reactor_thread {
            py.detach(|| handle.join()).ok();
        }
    }

    #[pyo3(signature = (*, command_id, authority, remote_addresses, server_name))]
    fn create_connection(
        &self,
        command_id: u64,
        authority: String,
        remote_addresses: &Bound<'_, PyAny>,
        server_name: String,
    ) -> PyResult<()> {
        let remote_addresses = remote_addresses
            .try_iter()?
            .map(|remote_address| types::extract_socket_address(&remote_address?))
            .collect::<PyResult<Vec<_>>>()?;

        self.command_tx
            .send(RuntimeCommand::CreateConnection {
                authority,
                command_id,
                remote_addresses,
                server_name,
            })
            .map_err(|e| PyRuntimeError::new_err(format!("rt_event send failed err={e}")))?;

        Ok(())
    }

    #[pyo3(signature = (*, handle, command_id, event))]
    fn handle_protocol_event(
        &self,
        handle: usize,
        command_id: u64,
        event: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let event: ProtocolEvent = event.extract()?;
        let handle = QuicConnectionHandle(handle);

        self.command_tx
            .send(RuntimeCommand::ProtocolEvent {
                command_id,
                event,
                handle,
            })
            .map_err(|e| PyRuntimeError::new_err(format!("rt_event send failed err={e}")))?;

        Ok(())
    }

    #[pyo3(name = "get_local_addresses", signature = ())]
    fn local_addresses<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let py_local_addresses = PyList::empty(py);

        for address in &self.local_addresses {
            py_local_addresses.append(types::socket_address_to_py(py, *address)?)?;
        }

        Ok(py_local_addresses)
    }

    #[pyo3(signature = ())]
    fn poll_runtime_events<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let runtime_events = PyList::empty(py);

        while let Some(event) = self.event_rx.pop() {
            runtime_events.append(event.into_pyobject(py)?)?;
        }

        Ok(runtime_events)
    }
}

impl Debug for PyEndpoint {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PyEndpoint")
            .field("proxy_state", &"Active")
            .finish()
    }
}

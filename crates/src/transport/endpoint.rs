//! QUIC endpoint manager.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::iter;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use quinn_proto::{
    ClientConfig as QuicClientConfig, ConnectError as QuicConnectError,
    Connection as QuicConnection, ConnectionHandle as QuicConnectionHandle,
    DatagramEvent as QuicDatagramEvent, EcnCodepoint as QuicEcnCodepoint, Endpoint as QuicEndpoint,
    Transmit as QuicTransmit,
};
use rustc_hash::FxHashMap;
use tracing::{debug, debug_span};

use crate::common::configuration::{
    RustBaseConfiguration, RustClientConfiguration, RustServerConfiguration,
};
use crate::common::types::{CommandId, ConnectionHandle};
use crate::protocol::EarlyEventParameters;
use crate::protocol::engine::{EngineParameters, WebTransportEngine};
use crate::protocol::events::{
    CommandError, CommandResult, ConnectionError, Effect, ProtocolEvent,
};
use crate::transport::configuration;
use crate::transport::connection::TransportConnection;

pub(crate) struct TransportEndpoint {
    base_configuration: RustBaseConfiguration,
    client_configuration: Option<(QuicClientConfig, Duration)>,
    connections: FxHashMap<ConnectionHandle, TransportConnection>,
    create_connection_commands: FxHashMap<CommandId, CreateConnectionCommand>,
    early_event_parameters: Option<EarlyEventParameters>,
    endpoint: QuicEndpoint,
    handles: FxHashMap<QuicConnectionHandle, ConnectionHandle>,
    handles_workspace: Vec<ConnectionHandle>,
    is_shutdown: bool,
    local_addresses: Vec<SocketAddr>,
    next_handle: ConnectionHandle,
    transmit_workspace: Vec<u8>,
    transport_events: VecDeque<TransportEvent>,
}

impl TransportEndpoint {
    pub(crate) fn new_client(
        configuration: RustClientConfiguration,
        local_addresses: Vec<SocketAddr>,
        may_fragment: bool,
    ) -> io::Result<Self> {
        let client_configuration = configuration::build_client_configuration(&configuration)?;
        let endpoint_configuration =
            configuration::build_endpoint_configuration(&configuration.base)?;
        let endpoint =
            QuicEndpoint::new(Arc::new(endpoint_configuration), None, !may_fragment, None);

        Ok(Self {
            base_configuration: configuration.base,
            client_configuration: Some((
                client_configuration,
                configuration.connection_attempt_delay,
            )),
            connections: FxHashMap::default(),
            create_connection_commands: FxHashMap::default(),
            early_event_parameters: None,
            endpoint,
            handles: FxHashMap::default(),
            handles_workspace: Vec::new(),
            is_shutdown: false,
            local_addresses,
            next_handle: 0,
            transmit_workspace: Vec::new(),
            transport_events: VecDeque::new(),
        })
    }

    pub(crate) fn new_server(
        configuration: RustServerConfiguration,
        local_addresses: Vec<SocketAddr>,
        may_fragment: bool,
    ) -> io::Result<Self> {
        let server_configuration = configuration::build_server_configuration(&configuration)?;
        let endpoint_configuration =
            configuration::build_endpoint_configuration(&configuration.base)?;
        let endpoint = QuicEndpoint::new(
            Arc::new(endpoint_configuration),
            Some(Arc::new(server_configuration)),
            !may_fragment,
            None,
        );

        Ok(Self {
            base_configuration: configuration.base,
            client_configuration: None,
            connections: FxHashMap::default(),
            create_connection_commands: FxHashMap::default(),
            early_event_parameters: Some(EarlyEventParameters {
                early_event_ttl: configuration.early_event_ttl.as_secs_f64(),
                max_connection_early_events: configuration.max_connection_early_events,
                max_session_early_events: configuration.max_session_early_events,
            }),
            endpoint,
            handles: FxHashMap::default(),
            handles_workspace: Vec::new(),
            is_shutdown: false,
            local_addresses,
            next_handle: 0,
            transmit_workspace: Vec::new(),
            transport_events: VecDeque::new(),
        })
    }

    pub(crate) fn cancel_create_connection_command(
        &mut self,
        command_id: CommandId,
        now: f64,
        now_instant: Instant,
    ) {
        let Some(command) = self.create_connection_commands.remove(&command_id) else {
            return;
        };

        debug!("wt_connection establish failed command_id={command_id}");
        self.transport_events
            .push_back(TransportEvent::CommandFailed {
                command_id,
                error: CommandError::Cancelled,
                reason: "wt_connection establish failed".into(),
            });

        for handle in command.attempt_handles {
            self.handle_protocol_event(
                handle,
                None,
                ProtocolEvent::InternalCloseConnection,
                now,
                now_instant,
            );
        }
    }

    pub(crate) fn create_connection(
        &mut self,
        command_id: CommandId,
        authority: String,
        mut remote_addresses: Vec<SocketAddr>,
        server_name: String,
        now_instant: Instant,
    ) {
        let Some((configuration, connection_attempt_delay)) = self.client_configuration.clone()
        else {
            debug!("quic_endpoint validate invalid command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error: CommandError::Invalid,
                    reason: "quic_endpoint validate invalid".into(),
                });
            return;
        };

        remote_addresses.retain(|remote_address| {
            self.local_addresses
                .iter()
                .any(|local_address| local_address.is_ipv4() == remote_address.is_ipv4())
        });

        if remote_addresses.is_empty() {
            debug!("runtime_socket resolve failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error: CommandError::ConnectionTerminated { error: None },
                    reason: "runtime_socket resolve failed".into(),
                });
            return;
        }

        let command = CreateConnectionCommand {
            attempt_handles: Vec::new(),
            authority,
            next_attempt_time: now_instant,
            remote_addresses: Self::interleave_addresses(remote_addresses),
            server_name,
        };

        self.start_connection_attempt(
            command_id,
            command,
            &configuration,
            connection_attempt_delay,
            now_instant,
        );
    }

    pub(crate) fn handle_datagram(
        &mut self,
        remote_address: SocketAddr,
        local_ip: Option<IpAddr>,
        ecn: Option<QuicEcnCodepoint>,
        data: BytesMut,
        now: f64,
        now_instant: Instant,
    ) -> Option<QuicTransmit> {
        self.transmit_workspace.clear();

        match self.endpoint.handle(
            now_instant,
            remote_address,
            local_ip,
            ecn,
            data,
            &mut self.transmit_workspace,
        ) {
            None => None,
            Some(QuicDatagramEvent::ConnectionEvent(quic_handle, event)) => {
                let handle = *self.handles.get(&quic_handle)?;
                let connection = self.connections.get_mut(&handle)?;

                connection.handle_quic_connection_event(event);
                self.flush_connection(handle, now, now_instant);

                None
            }
            Some(QuicDatagramEvent::NewConnection(incoming)) => {
                if self.is_shutdown {
                    debug!("quic_endpoint validate failed");
                    let transmit = self.endpoint.refuse(incoming, &mut self.transmit_workspace);

                    return Some(transmit);
                }

                if self.connections.len() as u64 >= self.base_configuration.max_connections {
                    debug!(
                        "wt_connection validate exceeded actual={:?} expected=max_connections limit={:?}",
                        self.connections.len(),
                        self.base_configuration.max_connections
                    );
                    let transmit = self.endpoint.refuse(incoming, &mut self.transmit_workspace);

                    return Some(transmit);
                }

                match self.endpoint.accept(
                    incoming,
                    now_instant,
                    &mut self.transmit_workspace,
                    None,
                ) {
                    Err(e) => {
                        debug!(
                            "wt_connection create failed actual={remote_address:?} error={:?}",
                            e.cause
                        );
                        e.response
                    }
                    Ok((quic_handle, quic_connection)) => {
                        let handle =
                            self.spawn_connection(quic_handle, None, quic_connection, now_instant);
                        self.flush_connection(handle, now, now_instant);

                        None
                    }
                }
            }
            Some(QuicDatagramEvent::Response(transmit)) => Some(transmit),
        }
    }

    pub(crate) fn handle_protocol_event(
        &mut self,
        handle: ConnectionHandle,
        command_id: Option<CommandId>,
        event: ProtocolEvent,
        now: f64,
        now_instant: Instant,
    ) {
        let Some(connection) = self.connections.get_mut(&handle) else {
            if let Some(command_id) = command_id {
                debug!(
                    "wt_connection resolve failed command_id={command_id} connection_handle={handle}"
                );
                self.transport_events
                    .push_back(TransportEvent::ConnectionEffects {
                        effects: vec![Effect::ReturnUserCommand { command_id }],
                        handle,
                    });
            }
            return;
        };

        let _entered =
            debug_span!(parent: None, "connection", connection_handle = handle).entered();
        connection.handle_protocol_event(event, now, now_instant);
        self.flush_connection(handle, now, now_instant);
    }

    pub(crate) fn handle_timeout(&mut self, now: f64, now_instant: Instant) {
        let mut handles: Vec<ConnectionHandle> = self
            .connections
            .iter_mut()
            .filter_map(|(handle, connection)| {
                connection
                    .poll_timeout()
                    .is_some_and(|timeout| now_instant >= timeout)
                    .then_some(*handle)
            })
            .collect();
        handles.sort_unstable();

        for handle in handles {
            let Some(connection) = self.connections.get_mut(&handle) else {
                continue;
            };

            let _entered =
                debug_span!(parent: None, "connection", connection_handle = handle).entered();
            connection.handle_timeout(now, now_instant);
            self.flush_connection(handle, now, now_instant);
        }

        if !self.create_connection_commands.is_empty()
            && let Some((configuration, connection_attempt_delay)) =
                self.client_configuration.clone()
        {
            let mut commands: Vec<(CommandId, CreateConnectionCommand)> = self
                .create_connection_commands
                .extract_if(|_, command| {
                    !command.remote_addresses.is_empty() && now_instant >= command.next_attempt_time
                })
                .collect();
            commands.sort_unstable_by_key(|(command_id, _)| *command_id);

            for (command_id, command) in commands {
                self.start_connection_attempt(
                    command_id,
                    command,
                    &configuration,
                    connection_attempt_delay,
                    now_instant,
                );
            }
        }
    }

    pub(crate) fn has_connections(&self) -> bool {
        !self.connections.is_empty()
    }

    pub(crate) fn is_shutdown(&self) -> bool {
        self.is_shutdown
    }

    pub(crate) fn local_addresses(&self) -> &[SocketAddr] {
        &self.local_addresses
    }

    pub(crate) fn poll_timeout(&mut self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;

        self.handles_workspace.clear();
        self.handles_workspace
            .extend(self.connections.keys().copied());
        self.handles_workspace.sort_unstable();

        for handle in &self.handles_workspace {
            if let Some(timeout) = self
                .connections
                .get_mut(handle)
                .and_then(TransportConnection::poll_timeout)
            {
                earliest = Some(
                    earliest.map_or(timeout, |earliest_timeout| earliest_timeout.min(timeout)),
                );
            }
        }

        self.create_connection_commands
            .values()
            .filter(|command| !command.remote_addresses.is_empty())
            .map(|command| command.next_attempt_time)
            .chain(earliest)
            .min()
    }

    pub(crate) fn poll_transmit(
        &mut self,
        max_datagrams: usize,
        now: f64,
        now_instant: Instant,
    ) -> Option<QuicTransmit> {
        let mut drained_handles = Vec::new();

        self.transmit_workspace.clear();

        self.handles_workspace.clear();
        self.handles_workspace
            .extend(self.connections.keys().copied());
        self.handles_workspace.sort_unstable();

        for handle in &self.handles_workspace {
            let Some(connection) = self.connections.get_mut(handle) else {
                continue;
            };

            if let Some(transmit) =
                connection.poll_transmit(&mut self.transmit_workspace, max_datagrams, now_instant)
            {
                return Some(transmit);
            }

            if connection.is_drained() {
                drained_handles.push(*handle);
            }
        }

        for handle in drained_handles {
            self.flush_connection(handle, now, now_instant);
        }

        None
    }

    pub(crate) fn poll_transport_event(&mut self) -> Option<TransportEvent> {
        self.transport_events.pop_front()
    }

    pub(crate) fn shutdown(&mut self, now: f64, now_instant: Instant) {
        self.is_shutdown = true;

        let mut command_ids: Vec<CommandId> = self
            .create_connection_commands
            .drain()
            .map(|(command_id, _)| command_id)
            .collect();
        command_ids.sort_unstable();

        for command_id in command_ids {
            debug!("wt_connection establish failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error: CommandError::ConnectionTerminated { error: None },
                    reason: "wt_connection establish failed".into(),
                });
        }

        let mut handles: Vec<ConnectionHandle> = self.connections.keys().copied().collect();
        handles.sort_unstable();

        for handle in handles {
            self.handle_protocol_event(
                handle,
                None,
                ProtocolEvent::InternalCloseConnection,
                now,
                now_instant,
            );
        }
    }

    pub(crate) fn transmit_workspace(&self) -> &[u8] {
        &self.transmit_workspace
    }

    fn flush_connection(&mut self, handle: ConnectionHandle, now: f64, now_instant: Instant) {
        let Some(connection) = self.connections.get_mut(&handle) else {
            return;
        };
        let _entered =
            debug_span!(parent: None, "connection", connection_handle = handle).entered();
        let quic_handle = connection.quic_handle();

        loop {
            connection.process_quic_events(now, now_instant);

            let Some(endpoint_event) = connection.poll_endpoint_events() else {
                break;
            };

            if let Some(event) = self.endpoint.handle_event(quic_handle, endpoint_event) {
                connection.handle_quic_connection_event(event);
            }
        }

        let effects: Vec<Effect> = iter::from_fn(|| connection.poll_effect()).collect();
        let error = connection.error().cloned();
        let is_drained = connection.is_drained();
        let is_handshaking = connection.is_handshaking();

        if !effects.is_empty() {
            self.transport_events
                .push_back(TransportEvent::ConnectionEffects { effects, handle });
        }

        if let Some(error) = error {
            self.handle_connection_closed(handle, error);
        } else if !is_handshaking {
            self.handle_connection_established(handle, now, now_instant);
        }

        if is_drained {
            debug!("wt_connection destroy");
            self.handles.remove(&quic_handle);
            self.connections.remove(&handle);
        }
    }

    fn handle_connection_closed(&mut self, handle: ConnectionHandle, error: Arc<ConnectionError>) {
        let Some((command_id, mut command)) = self
            .create_connection_commands
            .extract_if(|_, command| command.attempt_handles.contains(&handle))
            .next()
        else {
            return;
        };

        command
            .attempt_handles
            .retain(|attempt_handle| *attempt_handle != handle);

        if command.attempt_handles.is_empty() && command.remote_addresses.is_empty() {
            debug!("wt_connection establish failed command_id={command_id} error={error:?}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error: CommandError::ConnectionTerminated { error: Some(error) },
                    reason: "wt_connection establish failed".into(),
                });
            return;
        }

        self.create_connection_commands.insert(command_id, command);
    }

    fn handle_connection_established(
        &mut self,
        handle: ConnectionHandle,
        now: f64,
        now_instant: Instant,
    ) {
        let Some((command_id, command)) = self
            .create_connection_commands
            .extract_if(|_, command| command.attempt_handles.contains(&handle))
            .next()
        else {
            return;
        };

        self.transport_events
            .push_back(TransportEvent::ConnectionEffects {
                effects: vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::ConnectionHandle(handle),
                }],
                handle,
            });

        for attempt_handle in command.attempt_handles {
            if attempt_handle != handle {
                self.handle_protocol_event(
                    attempt_handle,
                    None,
                    ProtocolEvent::InternalCloseConnection,
                    now,
                    now_instant,
                );
            }
        }
    }

    fn interleave_addresses(remote_addresses: Vec<SocketAddr>) -> VecDeque<SocketAddr> {
        let is_ipv4 = remote_addresses.first().is_some_and(SocketAddr::is_ipv4);
        let (mut first_family_addresses, mut other_family_addresses): (
            VecDeque<SocketAddr>,
            VecDeque<SocketAddr>,
        ) = remote_addresses
            .into_iter()
            .partition(|remote_address| remote_address.is_ipv4() == is_ipv4);

        let mut interleaved_addresses =
            VecDeque::with_capacity(first_family_addresses.len() + other_family_addresses.len());

        while let Some(remote_address) = first_family_addresses.pop_front() {
            interleaved_addresses.push_back(remote_address);
            interleaved_addresses.extend(other_family_addresses.pop_front());
        }
        interleaved_addresses.extend(other_family_addresses);

        interleaved_addresses
    }

    fn spawn_connection(
        &mut self,
        quic_handle: QuicConnectionHandle,
        authority: Option<String>,
        quic_connection: QuicConnection,
        now_instant: Instant,
    ) -> ConnectionHandle {
        let handle = self.next_handle;
        self.next_handle += 1;

        let _entered =
            debug_span!(parent: None, "connection", connection_handle = handle).entered();
        debug!(
            "wt_connection create actual={:?}",
            quic_connection.remote_address()
        );

        let parameters = EngineParameters {
            close_timeout: self.base_configuration.close_timeout.as_secs_f64(),
            early_event_parameters: self.early_event_parameters,
            initial_max_data: self.base_configuration.initial_max_data,
            initial_max_streams_bidi: self.base_configuration.initial_max_streams_bidi,
            initial_max_streams_uni: self.base_configuration.initial_max_streams_uni,
            max_capsule_size: self.base_configuration.max_capsule_size,
            max_field_section_size: self.base_configuration.max_field_section_size,
            max_pending_datagrams: self.base_configuration.max_pending_datagrams,
            max_pending_streams: self.base_configuration.max_pending_streams,
            max_sessions: self.base_configuration.max_sessions,
            max_streams_bidi: self.base_configuration.max_streams_bidi,
            pending_datagram_ttl: self
                .base_configuration
                .pending_datagram_ttl
                .map(|pending_datagram_ttl| pending_datagram_ttl.as_secs_f64()),
            session_receive_window: self.base_configuration.session_receive_window,
        };

        let engine = WebTransportEngine::new(handle, authority, parameters, rand::random());

        let transport_connection = TransportConnection::new(
            quic_handle,
            quic_connection,
            engine,
            self.early_event_parameters.map(|early_event_parameters| {
                Duration::from_secs_f64(early_event_parameters.early_event_ttl)
            }),
            now_instant,
        );

        self.handles.insert(quic_handle, handle);
        self.connections.insert(handle, transport_connection);

        self.transport_events
            .push_back(TransportEvent::ConnectionSpawned { handle });

        handle
    }

    fn start_connection_attempt(
        &mut self,
        command_id: CommandId,
        mut command: CreateConnectionCommand,
        configuration: &QuicClientConfig,
        connection_attempt_delay: Duration,
        now_instant: Instant,
    ) {
        if self.connections.len() as u64 >= self.base_configuration.max_connections {
            if command.attempt_handles.is_empty() {
                debug!(
                    "wt_connection validate exceeded actual={:?} command_id={command_id} expected=max_connections limit={:?}",
                    self.connections.len(),
                    self.base_configuration.max_connections
                );
                self.transport_events
                    .push_back(TransportEvent::CommandFailed {
                        command_id,
                        error: CommandError::ConnectionTerminated { error: None },
                        reason: "wt_connection validate exceeded".into(),
                    });
                return;
            }

            command.next_attempt_time = now_instant + connection_attempt_delay;
        } else {
            while let Some(remote_address) = command.remote_addresses.pop_front() {
                match self.endpoint.connect(
                    now_instant,
                    configuration.clone(),
                    remote_address,
                    &command.server_name,
                ) {
                    Err(e @ QuicConnectError::InvalidServerName(_)) => {
                        debug!(
                            "tls_server_name validate invalid actual={:?} command_id={command_id} error={e:?}",
                            command.server_name
                        );
                        self.transport_events
                            .push_back(TransportEvent::CommandFailed {
                                command_id,
                                error: CommandError::Invalid,
                                reason: "tls_server_name validate invalid".into(),
                            });
                        return;
                    }
                    Err(e) => {
                        debug!(
                            "wt_connection create failed actual={remote_address:?} command_id={command_id} error={e:?}"
                        );
                    }
                    Ok((quic_handle, quic_connection)) => {
                        let handle = self.spawn_connection(
                            quic_handle,
                            Some(command.authority.clone()),
                            quic_connection,
                            now_instant,
                        );

                        command.attempt_handles.push(handle);
                        command.next_attempt_time = now_instant + connection_attempt_delay;
                        break;
                    }
                }
            }

            if command.attempt_handles.is_empty() {
                self.transport_events
                    .push_back(TransportEvent::CommandFailed {
                        command_id,
                        error: CommandError::ConnectionTerminated { error: None },
                        reason: "wt_connection create failed".into(),
                    });
                return;
            }
        }

        self.create_connection_commands.insert(command_id, command);
    }
}

#[derive(Debug)]
pub(crate) enum TransportEvent {
    CommandFailed {
        command_id: CommandId,
        error: CommandError,
        reason: Cow<'static, str>,
    },
    ConnectionEffects {
        effects: Vec<Effect>,
        handle: ConnectionHandle,
    },
    ConnectionSpawned {
        handle: ConnectionHandle,
    },
}

struct CreateConnectionCommand {
    attempt_handles: Vec<ConnectionHandle>,
    authority: String,
    next_attempt_time: Instant,
    remote_addresses: VecDeque<SocketAddr>,
    server_name: String,
}

#[cfg(test)]
mod tests;

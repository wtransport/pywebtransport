//! QUIC endpoint manager.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use quinn_proto::{
    ClientConfig as QuicClientConfig, Connection as QuicConnection,
    ConnectionHandle as QuicConnectionHandle, DatagramEvent as QuicDatagramEvent,
    EcnCodepoint as QuicEcnCodepoint, Endpoint as QuicEndpoint, Transmit as QuicTransmit,
};
use rustc_hash::FxHashMap;
use tracing::debug;

use crate::common::config::{RustBaseConfig, RustClientConfig, RustServerConfig};
use crate::common::constants::{
    ERR_LIB_CONNECTION_LIMIT_EXCEEDED, ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_INTERNAL_ERROR,
};
use crate::common::types::{CommandId, ErrorCode};
use crate::protocol::EarlyEventParameters;
use crate::protocol::engine::{EngineParameters, WebTransportEngine};
use crate::protocol::events::{CommandResult, Effect, ProtocolEvent};
use crate::transport::config;
use crate::transport::connection::TransportConnection;

pub(crate) struct TransportEndpoint {
    base_config: RustBaseConfig,
    client_config: Option<(QuicClientConfig, Duration)>,
    connections: FxHashMap<QuicConnectionHandle, TransportConnection>,
    create_connection_commands: FxHashMap<CommandId, CreateConnectionCommand>,
    early_event_parameters: Option<EarlyEventParameters>,
    endpoint: QuicEndpoint,
    handles_workspace: Vec<QuicConnectionHandle>,
    is_shutdown: bool,
    local_addresses: Vec<SocketAddr>,
    transmit_workspace: Vec<u8>,
    transport_events: VecDeque<TransportEvent>,
}

impl TransportEndpoint {
    pub(crate) fn new_client(
        config: RustClientConfig,
        local_addresses: Vec<SocketAddr>,
        may_fragment: bool,
    ) -> io::Result<Self> {
        let client_config = config::build_client_config(&config)?;
        let endpoint_config = config::build_endpoint_config(&config.base)?;
        let endpoint = QuicEndpoint::new(Arc::new(endpoint_config), None, !may_fragment, None);

        Ok(Self {
            base_config: config.base,
            client_config: Some((client_config, config.connection_attempt_delay)),
            connections: FxHashMap::default(),
            create_connection_commands: FxHashMap::default(),
            early_event_parameters: None,
            endpoint,
            handles_workspace: Vec::new(),
            is_shutdown: false,
            local_addresses,
            transmit_workspace: Vec::new(),
            transport_events: VecDeque::new(),
        })
    }

    pub(crate) fn new_server(
        config: RustServerConfig,
        local_addresses: Vec<SocketAddr>,
        may_fragment: bool,
    ) -> io::Result<Self> {
        let server_config = config::build_server_config(&config)?;
        let endpoint_config = config::build_endpoint_config(&config.base)?;
        let endpoint = QuicEndpoint::new(
            Arc::new(endpoint_config),
            Some(Arc::new(server_config)),
            !may_fragment,
            None,
        );

        Ok(Self {
            base_config: config.base,
            client_config: None,
            connections: FxHashMap::default(),
            create_connection_commands: FxHashMap::default(),
            early_event_parameters: Some(EarlyEventParameters {
                early_event_ttl: config.early_event_ttl.as_secs_f64(),
                max_connection_early_events: config.max_connection_early_events,
                max_session_early_events: config.max_session_early_events,
            }),
            endpoint,
            handles_workspace: Vec::new(),
            is_shutdown: false,
            local_addresses,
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

        debug!("quic_connection open failed command_id={command_id}");
        self.transport_events
            .push_back(TransportEvent::CommandFailed {
                command_id,
                error_code: None,
                reason: "quic_connection open failed".into(),
            });

        for handle in command.attempt_handles {
            self.close_connection(handle, now, now_instant);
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
        let Some((config, connection_attempt_delay)) = self.client_config.clone() else {
            debug!("quic_endpoint validate failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_INTERNAL_ERROR),
                    reason: "quic_endpoint validate failed".into(),
                });
            return;
        };

        if self.is_shutdown {
            debug!(
                "quic_endpoint validate failed actual={} command_id={command_id} expected=false",
                self.is_shutdown
            );
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason: "quic_endpoint validate failed".into(),
                });
            return;
        }

        remote_addresses.retain(|remote_address| {
            self.local_addresses
                .iter()
                .any(|local_address| local_address.is_ipv4() == remote_address.is_ipv4())
        });

        if remote_addresses.is_empty() {
            debug!("quic_connection validate failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason: "quic_connection validate failed".into(),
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
            &config,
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
            Some(QuicDatagramEvent::ConnectionEvent(handle, event)) => {
                let mut is_drained = false;

                let connection = self.connections.get_mut(&handle)?;

                connection.handle_quic_connection_event(event, now, now_instant);

                let is_closed = connection.is_closed();
                let is_handshaking = connection.is_handshaking();

                while let Some(endpoint_event) = connection.poll_endpoint_events() {
                    if endpoint_event.is_drained() {
                        is_drained = true;
                    }

                    self.endpoint.handle_event(handle, endpoint_event);
                }

                let effects = Self::collect_effects(connection);

                if is_drained {
                    self.connections.remove(&handle);
                }

                if !effects.is_empty() {
                    self.transport_events
                        .push_back(TransportEvent::ConnectionEffects { effects, handle });
                }

                if is_closed {
                    self.handle_connection_closed(handle);
                } else if !is_handshaking {
                    self.handle_connection_established(handle, now, now_instant);
                }

                None
            }
            Some(QuicDatagramEvent::NewConnection(incoming)) => {
                if self.is_shutdown {
                    debug!(
                        "quic_endpoint validate failed actual={} expected=false",
                        self.is_shutdown
                    );
                    let transmit = self.endpoint.refuse(incoming, &mut self.transmit_workspace);

                    return Some(transmit);
                }

                if self.connections.len() as u64 >= self.base_config.max_connections {
                    debug!(
                        "quic_connection validate exceeded actual={} expected=max_connections",
                        self.connections.len()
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
                    Err(e) => e.response,
                    Ok((handle, quic_connection)) => {
                        self.spawn_connection(handle, None, quic_connection, now_instant);

                        None
                    }
                }
            }
            Some(QuicDatagramEvent::Response(transmit)) => Some(transmit),
        }
    }

    pub(crate) fn handle_protocol_event(
        &mut self,
        handle: QuicConnectionHandle,
        command_id: CommandId,
        event: ProtocolEvent,
        now: f64,
        now_instant: Instant,
    ) {
        let mut is_drained = false;

        let Some(connection) = self.connections.get_mut(&handle) else {
            debug!(
                "quic_connection resolve failed command_id={command_id} connection_handle={}",
                handle.0
            );
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason: "quic_connection resolve failed".into(),
                });
            return;
        };

        connection.handle_protocol_event(event, now, now_instant);

        while let Some(endpoint_event) = connection.poll_endpoint_events() {
            if endpoint_event.is_drained() {
                is_drained = true;
            }

            self.endpoint.handle_event(handle, endpoint_event);
        }

        let effects = Self::collect_effects(connection);

        if is_drained {
            self.connections.remove(&handle);
        }

        if !effects.is_empty() {
            self.transport_events
                .push_back(TransportEvent::ConnectionEffects { effects, handle });
        }
    }

    pub(crate) fn handle_timeout(&mut self, now: f64, now_instant: Instant) {
        let mut closed_handles = Vec::new();
        let mut drained_handles = Vec::new();

        self.handles_workspace.clear();
        self.handles_workspace
            .extend(self.connections.keys().copied());
        self.handles_workspace.sort_unstable();

        for handle in &self.handles_workspace {
            let Some(connection) = self.connections.get_mut(handle) else {
                continue;
            };

            if connection
                .poll_timeout()
                .is_some_and(|timeout| now_instant >= timeout)
            {
                connection.handle_timeout(now, now_instant);

                if connection.is_closed() {
                    closed_handles.push(*handle);
                }

                let effects = Self::collect_effects(connection);

                if !effects.is_empty() {
                    self.transport_events
                        .push_back(TransportEvent::ConnectionEffects {
                            effects,
                            handle: *handle,
                        });
                }
            }

            while let Some(endpoint_event) = connection.poll_endpoint_events() {
                if endpoint_event.is_drained() {
                    drained_handles.push(*handle);
                }

                self.endpoint.handle_event(*handle, endpoint_event);
            }
        }

        for handle in drained_handles {
            self.connections.remove(&handle);
        }

        for handle in closed_handles {
            self.handle_connection_closed(handle);
        }

        if !self.create_connection_commands.is_empty()
            && let Some((config, connection_attempt_delay)) = self.client_config.clone()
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
                    &config,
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
        now_instant: Instant,
    ) -> Option<QuicTransmit> {
        self.transmit_workspace.clear();

        self.handles_workspace.clear();
        self.handles_workspace
            .extend(self.connections.keys().copied());
        self.handles_workspace.sort_unstable();

        for handle in &self.handles_workspace {
            if let Some(connection) = self.connections.get_mut(handle)
                && let Some(transmit) = connection.poll_transmit(
                    &mut self.transmit_workspace,
                    max_datagrams,
                    now_instant,
                )
            {
                return Some(transmit);
            }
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
            debug!("quic_connection open failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason: "quic_connection open failed".into(),
                });
        }

        let mut handles: Vec<QuicConnectionHandle> = self.connections.keys().copied().collect();
        handles.sort_unstable();

        for handle in handles {
            self.close_connection(handle, now, now_instant);
        }
    }

    pub(crate) fn transmit_workspace(&self) -> &[u8] {
        &self.transmit_workspace
    }

    fn build_engine_parameters(
        config: &RustBaseConfig,
        early_event_parameters: Option<EarlyEventParameters>,
    ) -> EngineParameters {
        EngineParameters {
            close_timeout: config.close_timeout.as_secs_f64(),
            early_event_parameters,
            initial_max_data: config.initial_max_data,
            initial_max_streams_bidi: config.initial_max_streams_bidi,
            initial_max_streams_uni: config.initial_max_streams_uni,
            max_capsule_size: config.max_capsule_size,
            max_field_section_size: config.max_field_section_size,
            max_pending_datagrams: config.max_pending_datagrams,
            max_pending_streams: config.max_pending_streams,
            max_sessions: config.max_sessions,
            max_streams_bidi: config.max_streams_bidi,
            max_write_buffer_size: config.max_write_buffer_size,
            pending_datagram_ttl: config
                .pending_datagram_ttl
                .map(|pending_datagram_ttl| pending_datagram_ttl.as_secs_f64()),
            session_receive_window: config.session_receive_window,
        }
    }

    fn close_connection(&mut self, handle: QuicConnectionHandle, now: f64, now_instant: Instant) {
        let mut is_drained = false;

        let Some(connection) = self.connections.get_mut(&handle) else {
            return;
        };

        connection.handle_protocol_event(ProtocolEvent::InternalCloseConnection, now, now_instant);

        let effects = Self::collect_effects(connection);

        while let Some(endpoint_event) = connection.poll_endpoint_events() {
            if endpoint_event.is_drained() {
                is_drained = true;
            }

            self.endpoint.handle_event(handle, endpoint_event);
        }

        if is_drained {
            self.connections.remove(&handle);
        }

        if !effects.is_empty() {
            self.transport_events
                .push_back(TransportEvent::ConnectionEffects { effects, handle });
        }
    }

    fn collect_effects(connection: &mut TransportConnection) -> Vec<Effect> {
        let mut effects = Vec::new();

        while let Some(effect) = connection.poll_effect() {
            effects.push(effect);
        }

        effects
    }

    fn handle_connection_closed(&mut self, handle: QuicConnectionHandle) {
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
            debug!("quic_connection open failed command_id={command_id}");
            self.transport_events
                .push_back(TransportEvent::CommandFailed {
                    command_id,
                    error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    reason: "quic_connection open failed".into(),
                });
            return;
        }

        self.create_connection_commands.insert(command_id, command);
    }

    fn handle_connection_established(
        &mut self,
        handle: QuicConnectionHandle,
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

        debug!(
            "quic_connection open command_id={command_id} connection_handle={}",
            handle.0
        );
        self.transport_events
            .push_back(TransportEvent::ConnectionEffects {
                effects: vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::ConnectionHandle(handle.0 as u64),
                }],
                handle,
            });

        for attempt_handle in command.attempt_handles {
            if attempt_handle != handle {
                self.close_connection(attempt_handle, now, now_instant);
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
        handle: QuicConnectionHandle,
        authority: Option<String>,
        quic_connection: QuicConnection,
        now_instant: Instant,
    ) {
        let remote_address = quic_connection.remote_address();

        let engine = WebTransportEngine::new(
            handle.0 as u64,
            authority,
            Self::build_engine_parameters(&self.base_config, self.early_event_parameters),
        );

        let mut transport_connection = TransportConnection::new(
            quic_connection,
            engine,
            self.early_event_parameters.map(|early_event_parameters| {
                Duration::from_secs_f64(early_event_parameters.early_event_ttl)
            }),
            now_instant,
        );

        while let Some(endpoint_event) = transport_connection.poll_endpoint_events() {
            self.endpoint.handle_event(handle, endpoint_event);
        }

        let effects = Self::collect_effects(&mut transport_connection);

        self.connections.insert(handle, transport_connection);

        self.transport_events
            .push_back(TransportEvent::ConnectionSpawned {
                effects,
                handle,
                remote_address,
            });
    }

    fn start_connection_attempt(
        &mut self,
        command_id: CommandId,
        mut command: CreateConnectionCommand,
        config: &QuicClientConfig,
        connection_attempt_delay: Duration,
        now_instant: Instant,
    ) {
        if self.connections.len() as u64 >= self.base_config.max_connections {
            debug!(
                "quic_connection validate exceeded actual={} command_id={command_id} expected=max_connections",
                self.connections.len()
            );

            if command.attempt_handles.is_empty() {
                self.transport_events
                    .push_back(TransportEvent::CommandFailed {
                        command_id,
                        error_code: Some(ERR_LIB_CONNECTION_LIMIT_EXCEEDED),
                        reason: "quic_connection validate exceeded".into(),
                    });
                return;
            }

            command.next_attempt_time = now_instant + connection_attempt_delay;
        } else {
            while let Some(remote_address) = command.remote_addresses.pop_front() {
                match self.endpoint.connect(
                    now_instant,
                    config.clone(),
                    remote_address,
                    &command.server_name,
                ) {
                    Err(e) => {
                        debug!(
                            "quic_connection create failed actual={remote_address} command_id={command_id} err={e:?}"
                        );
                    }
                    Ok((handle, quic_connection)) => {
                        self.spawn_connection(
                            handle,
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
                        error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                        reason: "quic_connection create failed".into(),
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
        error_code: Option<ErrorCode>,
        reason: Cow<'static, str>,
    },
    ConnectionEffects {
        effects: Vec<Effect>,
        handle: QuicConnectionHandle,
    },
    ConnectionSpawned {
        effects: Vec<Effect>,
        handle: QuicConnectionHandle,
        remote_address: SocketAddr,
    },
}

struct CreateConnectionCommand {
    attempt_handles: Vec<QuicConnectionHandle>,
    authority: String,
    next_attempt_time: Instant,
    remote_addresses: VecDeque<SocketAddr>,
    server_name: String,
}

#[cfg(test)]
mod tests;

//! WebTransport engine orchestrator.

use std::collections::VecDeque;

use tracing::debug;

use crate::common::constants::{ERR_H3_NO_ERROR, ERR_LIB_CONNECTION_STATE_ERROR};
use crate::common::types::{CommandId, ConnectionHandle, ErrorCode, ErrorSource};
use crate::protocol::connection::{
    Connection, ConnectionParameters, EarlyEventParameters, SessionRequest,
};
use crate::protocol::events::{Effect, ProtocolEvent};
use crate::protocol::h3::{H3, H3Parameters};

#[derive(Clone, Copy, Debug)]
pub(crate) struct EngineParameters {
    pub(crate) close_timeout: f64,
    pub(crate) early_event_parameters: Option<EarlyEventParameters>,
    pub(crate) initial_max_data: u64,
    pub(crate) initial_max_streams_bidi: u64,
    pub(crate) initial_max_streams_uni: u64,
    pub(crate) max_capsule_size: u64,
    pub(crate) max_field_section_size: u64,
    pub(crate) max_pending_datagrams: u64,
    pub(crate) max_pending_streams: u64,
    pub(crate) max_sessions: u64,
    pub(crate) max_streams_bidi: u64,
    pub(crate) max_write_buffer_size: u64,
    pub(crate) pending_datagram_ttl: Option<f64>,
    pub(crate) session_receive_window: u64,
}

pub(crate) struct WebTransportEngine {
    connection: Connection,
    h3: H3,
    pending_user_events: VecDeque<ProtocolEvent>,
}

impl WebTransportEngine {
    pub(crate) fn new(
        handle: ConnectionHandle,
        authority: Option<String>,
        parameters: EngineParameters,
    ) -> Self {
        let connection = Connection::new(
            handle,
            authority,
            ConnectionParameters {
                close_timeout: parameters.close_timeout,
                early_event_parameters: parameters.early_event_parameters,
                initial_max_data: parameters.initial_max_data,
                initial_max_streams_bidi: parameters.initial_max_streams_bidi,
                initial_max_streams_uni: parameters.initial_max_streams_uni,
                max_pending_datagrams: parameters.max_pending_datagrams,
                max_pending_streams: parameters.max_pending_streams,
                max_sessions: parameters.max_sessions,
                max_streams_bidi: parameters.max_streams_bidi,
                max_write_buffer_size: parameters.max_write_buffer_size,
                pending_datagram_ttl: parameters.pending_datagram_ttl,
                session_receive_window: parameters.session_receive_window,
            },
        );

        let h3 = H3::new(
            connection.is_client(),
            H3Parameters {
                initial_max_data: parameters.initial_max_data,
                initial_max_streams_bidi: parameters.initial_max_streams_bidi,
                initial_max_streams_uni: parameters.initial_max_streams_uni,
                max_capsule_size: parameters.max_capsule_size,
                max_field_section_size: parameters.max_field_section_size,
            },
        );

        Self {
            connection,
            h3,
            pending_user_events: VecDeque::new(),
        }
    }

    pub(crate) fn handle_event(&mut self, event: ProtocolEvent, now: f64) -> Vec<Effect> {
        let mut new_effects = Vec::new();
        let mut replay_pending_user_events = false;

        match event {
            ProtocolEvent::H3CapsuleReceived { capsule, stream_id } => {
                new_effects.extend(self.connection.receive_capsule(stream_id, capsule, now));
            }
            ProtocolEvent::H3DatagramReceived { data, session_id } => {
                new_effects.extend(self.connection.receive_datagram(session_id, data, now, now));
            }
            ProtocolEvent::H3GoawayReceived => {
                new_effects.extend(self.connection.receive_goaway(now));
            }
            ProtocolEvent::H3HeadersReceived { headers, stream_id } => {
                new_effects.extend(self.connection.receive_headers(stream_id, headers, now));
            }
            ProtocolEvent::H3RequestStreamBlocked { command_id } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_blocked(command_id, now),
                );
            }
            ProtocolEvent::H3RequestStreamClosed {
                error_code,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_closed(stream_id, error_code, now),
                );
            }
            ProtocolEvent::H3RequestStreamCreated {
                command_id,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_created(stream_id, command_id),
                );
            }
            ProtocolEvent::H3RequestStreamRejected { stream_id } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_rejected(stream_id, now),
                );
            }
            ProtocolEvent::H3ResetStreamReceived {
                error_code,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .receive_reset_stream(stream_id, error_code, now),
                );
            }
            ProtocolEvent::H3SettingsReceived { settings } => {
                new_effects.extend(self.connection.receive_settings(&settings, now));
                if self.connection.is_client() && self.connection.is_connected() {
                    replay_pending_user_events = true;
                }
            }
            ProtocolEvent::H3StopSendingReceived {
                error_code,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .receive_stop_sending(stream_id, error_code, now),
                );
            }
            ProtocolEvent::H3WebTransportStreamBlocked {
                command_id,
                is_unidirectional,
                session_id,
            } => {
                new_effects.extend(self.connection.handle_stream_blocked(
                    session_id,
                    command_id,
                    is_unidirectional,
                ));
            }
            ProtocolEvent::H3WebTransportStreamCreated {
                command_id,
                is_unidirectional,
                session_id,
                stream_id,
            } => {
                new_effects.extend(self.connection.handle_stream_created(
                    session_id,
                    stream_id,
                    command_id,
                    is_unidirectional,
                    now,
                ));
            }
            ProtocolEvent::H3WebTransportStreamReceived {
                session_id,
                stream_id,
            } => {
                new_effects.extend(self.connection.receive_stream(session_id, stream_id, now));
            }
            ProtocolEvent::InternalCloseConnection => {
                new_effects.extend(self.connection.close(None, ERR_H3_NO_ERROR, None, now));
                new_effects.extend(self.fail_pending_user_events(
                    Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    "wt_connection close",
                ));
            }
            ProtocolEvent::InternalPruneEarlyEvents => {
                new_effects.extend(self.connection.prune_early_events(now));
            }
            ProtocolEvent::QuicConnectionClosed { error_code, reason } => {
                new_effects.extend(self.connection.handle_closed(error_code, reason, now));
                new_effects.extend(self.fail_pending_user_events(
                    Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    "wt_connection abort",
                ));
            }
            ProtocolEvent::QuicConnectionEstablished {
                max_datagram_frame_size_received,
            } => {
                new_effects.extend(H3::handle_connection_established());
                new_effects.extend(
                    self.connection
                        .handle_established(max_datagram_frame_size_received, now),
                );

                if self.connection.is_client() && self.connection.is_connected() {
                    replay_pending_user_events = true;
                }
            }
            ProtocolEvent::QuicMaxStreamsReceived { is_unidirectional } => {
                new_effects.extend(self.connection.receive_max_streams(is_unidirectional));
            }
            ProtocolEvent::QuicResetStreamReceived {
                error_code,
                stream_id,
            } if self.connection.has_stream(stream_id) => {
                new_effects.extend(
                    self.connection
                        .receive_reset_stream(stream_id, error_code, now),
                );
            }
            ProtocolEvent::QuicStopSendingReceived {
                error_code,
                stream_id,
            } if self.connection.has_stream(stream_id) => {
                new_effects.extend(
                    self.connection
                        .receive_stop_sending(stream_id, error_code, now),
                );
            }
            ProtocolEvent::QuicStreamDataAcknowledged { stream_id }
                if self.connection.has_stream(stream_id) =>
            {
                new_effects.extend(self.connection.handle_stream_data_acknowledged(stream_id));
            }
            ProtocolEvent::QuicStreamDataReceived {
                data,
                stream_ended,
                stream_id,
            } if self.connection.has_stream(stream_id) => {
                new_effects.extend(self.connection.receive_stream_data(
                    stream_id,
                    data,
                    stream_ended,
                    now,
                ));
            }
            ProtocolEvent::QuicDatagramReceived { .. }
            | ProtocolEvent::QuicResetStreamReceived { .. }
            | ProtocolEvent::QuicStopSendingReceived { .. }
            | ProtocolEvent::QuicStreamBlocked { .. }
            | ProtocolEvent::QuicStreamCreated { .. }
            | ProtocolEvent::QuicStreamDataAcknowledged { .. }
            | ProtocolEvent::QuicStreamDataReceived { .. }
            | ProtocolEvent::QuicStreamReceived { .. } => {
                let (events, effects) = self.h3.handle_quic_event(&event);

                for event in events {
                    new_effects.extend(self.handle_event(event, now));
                }
                new_effects.extend(effects);
            }
            ProtocolEvent::QuicStreamDataSent { stream_id } => {
                new_effects.extend(self.connection.handle_stream_data_sent(stream_id));
            }
            ProtocolEvent::UserAcceptSession {
                command_id,
                headers,
                session_id,
                wt_protocol,
            } => {
                new_effects.extend(self.connection.accept_session(
                    session_id,
                    command_id,
                    headers,
                    wt_protocol,
                    now,
                ));
            }
            ProtocolEvent::UserCancelCreateSessionCommand { command_id } => {
                new_effects.extend(self.cancel_pending_user_event(command_id));
                new_effects.extend(
                    self.connection
                        .cancel_create_session_command(command_id, now),
                );
            }
            ProtocolEvent::UserCancelCreateStreamCommand {
                command_id,
                session_id,
            } => {
                new_effects.extend(self.cancel_pending_user_event(command_id));
                new_effects.extend(
                    self.connection
                        .cancel_create_stream_command(session_id, command_id),
                );
            }
            ProtocolEvent::UserCloseConnection {
                command_id,
                error_code,
                reason,
            } => {
                new_effects.extend(self.connection.close(
                    Some(command_id),
                    error_code,
                    reason,
                    now,
                ));
                new_effects.extend(self.fail_pending_user_events(
                    Some(ERR_LIB_CONNECTION_STATE_ERROR),
                    "wt_connection close",
                ));
            }
            ProtocolEvent::UserCloseSession {
                command_id,
                error_code,
                reason,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .close_session(session_id, command_id, error_code, reason, now),
                );
            }
            ProtocolEvent::UserCreateSession {
                command_id,
                headers,
                path,
                wt_available_protocols,
            } => {
                if self.connection.is_client() && self.connection.is_pre_connected() {
                    self.pending_user_events
                        .push_back(ProtocolEvent::UserCreateSession {
                            command_id,
                            headers,
                            path,
                            wt_available_protocols,
                        });
                } else {
                    new_effects.extend(self.connection.create_session(
                        command_id,
                        SessionRequest {
                            created_at: now,
                            headers,
                            path,
                            wt_available_protocols,
                        },
                        now,
                    ));
                }
            }
            ProtocolEvent::UserCreateStream {
                command_id,
                is_unidirectional,
                session_id,
            } => {
                if self.connection.is_client() && self.connection.is_pre_connected() {
                    self.pending_user_events
                        .push_back(ProtocolEvent::UserCreateStream {
                            command_id,
                            is_unidirectional,
                            session_id,
                        });
                } else {
                    new_effects.extend(self.connection.create_stream(
                        session_id,
                        command_id,
                        is_unidirectional,
                    ));
                }
            }
            ProtocolEvent::UserDrainConnection { command_id } => {
                new_effects.extend(self.connection.drain(command_id, now));
            }
            ProtocolEvent::UserDrainSession {
                command_id,
                session_id,
            } => {
                new_effects.extend(self.connection.drain_session(session_id, command_id));
            }
            ProtocolEvent::UserGetConnectionDiagnostics { command_id } => {
                new_effects.extend(self.connection.get_diagnostics(command_id));
            }
            ProtocolEvent::UserGetKeyingMaterial {
                command_id,
                context,
                label,
                length,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_keying_material(session_id, command_id, &label, &context, length),
                );
            }
            ProtocolEvent::UserGetMaxDatagramSize {
                command_id,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_max_datagram_size(session_id, command_id),
                );
            }
            ProtocolEvent::UserGetPeerCertificates { command_id } => {
                new_effects.extend(self.connection.get_peer_certificates(command_id));
            }
            ProtocolEvent::UserGetSessionDiagnostics {
                command_id,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_session_diagnostics(session_id, command_id),
                );
            }
            ProtocolEvent::UserGetStreamDiagnostics {
                command_id,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_stream_diagnostics(stream_id, command_id),
                );
            }
            ProtocolEvent::UserReadDatagram {
                command_id,
                session_id,
            } => {
                new_effects.extend(self.connection.read_datagram(session_id, command_id, now));
            }
            ProtocolEvent::UserReadStream {
                command_id,
                max_size,
                stream_id,
            } => {
                new_effects.extend(self.connection.read_stream(stream_id, command_id, max_size));
            }
            ProtocolEvent::UserRejectSession {
                command_id,
                headers,
                session_id,
                status_code,
            } => {
                new_effects.extend(self.connection.reject_session(
                    session_id,
                    command_id,
                    headers,
                    status_code,
                    now,
                ));
            }
            ProtocolEvent::UserResetStream {
                command_id,
                error_code,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .reset_stream(stream_id, command_id, error_code),
                );
            }
            ProtocolEvent::UserSendDatagram {
                command_id,
                data,
                session_id,
            } => {
                new_effects.extend(self.connection.send_datagram(session_id, command_id, data));
            }
            ProtocolEvent::UserStopStream {
                command_id,
                error_code,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .stop_stream(stream_id, command_id, error_code),
                );
            }
            ProtocolEvent::UserWriteStream {
                command_id,
                data,
                end_stream,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .write_stream(stream_id, command_id, data, end_stream),
                );
            }
        }

        let mut effects = Vec::with_capacity(new_effects.len());

        for effect in new_effects {
            match effect {
                Effect::CloseH3RequestStream { stream_id } => {
                    effects.extend(H3::close_request_stream(stream_id));
                }
                Effect::CreateH3RequestStream { command_id } => {
                    effects.extend(H3::create_request_stream(command_id));
                }
                Effect::CreateH3WebTransportStream {
                    command_id,
                    is_unidirectional,
                    session_id,
                } => effects.extend(H3::create_webtransport_stream(
                    session_id,
                    command_id,
                    is_unidirectional,
                )),
                Effect::GetH3MaxDatagramSize {
                    command_id,
                    session_id,
                } => {
                    effects.extend(H3::get_max_datagram_size(session_id, command_id));
                }
                Effect::ReceiveH3Capsule { stream_id } => {
                    effects.extend(self.h3.receive_capsule(stream_id));
                }
                Effect::ResetH3RequestStream {
                    error_code,
                    stream_id,
                } => effects.extend(self.h3.reset_request_stream(stream_id, error_code)),
                Effect::SendH3Capsule {
                    capsule,
                    end_stream,
                    stream_id,
                } => effects.extend(H3::send_capsule(stream_id, &capsule, end_stream)),
                Effect::SendH3Datagram {
                    command_id,
                    data,
                    session_id,
                } => {
                    effects.extend(H3::send_datagram(session_id, command_id, data));
                }
                Effect::SendH3Goaway => effects.extend(self.h3.send_goaway()),
                Effect::SendH3Headers {
                    end_stream,
                    headers,
                    stream_id,
                } => effects.extend(self.h3.send_headers(stream_id, &headers, end_stream)),
                Effect::StopH3RequestStream {
                    error_code,
                    stream_id,
                } => effects.extend(self.h3.stop_request_stream(stream_id, error_code)),
                effect => effects.push(effect),
            }
        }

        if replay_pending_user_events {
            while let Some(pending_event) = self.pending_user_events.pop_front() {
                effects.extend(self.handle_event(pending_event, now));
            }
        }

        effects
    }

    fn cancel_pending_user_event(&mut self, command_id: CommandId) -> Vec<Effect> {
        let Some(index) = self.pending_user_events.iter().position(|event| {
            matches!(
                event,
                ProtocolEvent::UserCreateSession { command_id: pending_command_id, .. }
                | ProtocolEvent::UserCreateStream { command_id: pending_command_id, .. }
                    if *pending_command_id == command_id
            )
        }) else {
            return Vec::new();
        };

        let reason = if matches!(
            self.pending_user_events.remove(index),
            Some(ProtocolEvent::UserCreateStream { .. })
        ) {
            debug!("wt_stream create failed command_id={command_id}");
            "wt_stream create failed"
        } else {
            debug!("wt_session create failed command_id={command_id}");
            "wt_session create failed"
        };

        vec![Effect::FailUserCommand {
            command_id,
            error_code: None,
            reason: reason.into(),
            source: ErrorSource::Connection,
        }]
    }

    fn fail_pending_user_events(
        &mut self,
        error_code: Option<ErrorCode>,
        reason: &'static str,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        while let Some(event) = self.pending_user_events.pop_front() {
            let command_id = match event {
                ProtocolEvent::UserCreateSession { command_id, .. }
                | ProtocolEvent::UserCreateStream { command_id, .. } => Some(command_id),
                _ => None,
            };

            if let Some(command_id) = command_id {
                effects.push(Effect::FailUserCommand {
                    command_id,
                    error_code,
                    reason: reason.into(),
                    source: ErrorSource::Connection,
                });
            }
        }

        effects
    }
}

#[cfg(test)]
mod tests;

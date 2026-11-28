//! WebTransport engine orchestrator.

use std::collections::VecDeque;

use crate::common::constants::{ERR_H3_NO_ERROR, ERR_LIB_CONNECTION_STATE_ERROR};
use crate::common::types::{ConnectionHandle, ErrorCode, ErrorSource, RequestId};
use crate::protocol::connection::{Connection, ConnectionParameters, SessionRequest};
use crate::protocol::events::{Effect, ProtocolEvent};
use crate::protocol::h3::{H3, H3Parameters};

#[derive(Clone, Copy, Debug)]
pub(crate) struct EngineParameters {
    pub(crate) early_event_ttl: f64,
    pub(crate) initial_max_data: u64,
    pub(crate) initial_max_streams_bidi: u64,
    pub(crate) initial_max_streams_uni: u64,
    pub(crate) max_capsule_size: u64,
    pub(crate) max_connection_early_events: u64,
    pub(crate) max_field_section_size: u64,
    pub(crate) max_pending_datagrams: u64,
    pub(crate) max_pending_streams: u64,
    pub(crate) max_session_early_events: u64,
    pub(crate) max_sessions: u64,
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
        request_id: Option<RequestId>,
        is_client: bool,
        parameters: EngineParameters,
    ) -> Self {
        let connection = Connection::new(
            handle,
            request_id,
            is_client,
            ConnectionParameters {
                early_event_ttl: parameters.early_event_ttl,
                initial_max_data: parameters.initial_max_data,
                initial_max_streams_bidi: parameters.initial_max_streams_bidi,
                initial_max_streams_uni: parameters.initial_max_streams_uni,
                max_connection_early_events: parameters.max_connection_early_events,
                max_pending_datagrams: parameters.max_pending_datagrams,
                max_pending_streams: parameters.max_pending_streams,
                max_session_early_events: parameters.max_session_early_events,
                max_sessions: parameters.max_sessions,
                max_write_buffer_size: parameters.max_write_buffer_size,
                pending_datagram_ttl: parameters.pending_datagram_ttl,
                session_receive_window: parameters.session_receive_window,
            },
        );

        let h3 = H3::new(
            is_client,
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
            ProtocolEvent::H3CapsuleReceived {
                stream_id,
                capsule_type,
                capsule_value,
            } => {
                new_effects.extend(self.connection.receive_capsule(
                    stream_id,
                    capsule_type,
                    &capsule_value,
                    now,
                ));
            }
            ProtocolEvent::H3DatagramReceived { session_id, data } => {
                new_effects.extend(self.connection.receive_datagram(session_id, data, now, now));
            }
            ProtocolEvent::H3GoawayReceived => {
                new_effects.extend(self.connection.receive_goaway());
            }
            ProtocolEvent::H3HeadersReceived { stream_id, headers } => {
                new_effects.extend(self.connection.receive_headers(stream_id, headers, now));
            }
            ProtocolEvent::H3RequestStreamBlocked { request_id } => {
                new_effects.extend(self.connection.handle_request_stream_blocked(request_id));
            }
            ProtocolEvent::H3RequestStreamClosed {
                stream_id,
                error_code,
            } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_closed(stream_id, error_code, now),
                );
            }
            ProtocolEvent::H3RequestStreamCreated {
                request_id,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_created(stream_id, request_id, now),
                );
            }
            ProtocolEvent::H3RequestStreamRejected { stream_id } => {
                new_effects.extend(
                    self.connection
                        .handle_request_stream_rejected(stream_id, now),
                );
            }
            ProtocolEvent::H3ResetStreamReceived {
                stream_id,
                error_code,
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
                stream_id,
                error_code,
            } => {
                new_effects.extend(
                    self.connection
                        .receive_stop_sending(stream_id, error_code, now),
                );
            }
            ProtocolEvent::H3WebTransportStreamBlocked {
                request_id,
                session_id,
                is_unidirectional,
            } => {
                new_effects.extend(self.connection.handle_stream_blocked(
                    session_id,
                    request_id,
                    is_unidirectional,
                ));
            }
            ProtocolEvent::H3WebTransportStreamCreated {
                request_id,
                stream_id,
                session_id,
                is_unidirectional,
            } => {
                new_effects.extend(self.connection.handle_stream_created(
                    session_id,
                    stream_id,
                    request_id,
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
            ProtocolEvent::QuicConnectionEstablished => {
                new_effects.extend(H3::handle_connection_established());
                new_effects.extend(self.connection.handle_established(now));

                if self.connection.is_client() && self.connection.is_connected() {
                    replay_pending_user_events = true;
                }
            }
            ProtocolEvent::QuicMaxStreamsReceived { is_unidirectional } => {
                new_effects.extend(self.connection.receive_max_streams(is_unidirectional));
            }
            ProtocolEvent::QuicResetStreamReceived {
                stream_id,
                error_code,
            } if self.connection.has_stream(stream_id) => {
                new_effects.extend(
                    self.connection
                        .receive_reset_stream(stream_id, error_code, now),
                );
            }
            ProtocolEvent::QuicStopSendingReceived {
                stream_id,
                error_code,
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
                stream_id,
                data,
                stream_ended,
            } if self.connection.has_stream(stream_id) => {
                new_effects.extend(self.connection.receive_stream_data(
                    stream_id,
                    data,
                    stream_ended,
                    now,
                ));
            }
            ProtocolEvent::QuicStreamDataSent { stream_id } => {
                new_effects.extend(self.connection.handle_stream_data_sent(stream_id));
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
            ProtocolEvent::UserAcceptSession {
                request_id,
                session_id,
                headers,
                wt_protocol,
            } => {
                new_effects.extend(self.connection.accept_session(
                    session_id,
                    request_id,
                    headers,
                    wt_protocol,
                    now,
                ));
            }
            ProtocolEvent::UserCloseConnection {
                request_id,
                error_code,
                reason,
            } => {
                new_effects.extend(self.connection.close(
                    Some(request_id),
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
                request_id,
                session_id,
                error_code,
                reason,
            } => {
                new_effects.extend(
                    self.connection
                        .close_session(session_id, request_id, error_code, reason, now),
                );
            }
            ProtocolEvent::UserCreateSession {
                request_id,
                authority,
                path,
                headers,
                wt_available_protocols,
            } => {
                if self.connection.is_client() && self.connection.is_pre_connected() {
                    self.pending_user_events
                        .push_back(ProtocolEvent::UserCreateSession {
                            request_id,
                            authority,
                            path,
                            headers,
                            wt_available_protocols,
                        });
                } else {
                    new_effects.extend(self.connection.create_session(
                        request_id,
                        SessionRequest {
                            authority,
                            created_at: now,
                            headers,
                            path,
                            wt_available_protocols,
                        },
                    ));
                }
            }
            ProtocolEvent::UserCreateStream {
                request_id,
                session_id,
                is_unidirectional,
            } => {
                if self.connection.is_client() && self.connection.is_pre_connected() {
                    self.pending_user_events
                        .push_back(ProtocolEvent::UserCreateStream {
                            request_id,
                            session_id,
                            is_unidirectional,
                        });
                } else {
                    new_effects.extend(self.connection.create_stream(
                        session_id,
                        request_id,
                        is_unidirectional,
                    ));
                }
            }
            ProtocolEvent::UserDrainConnection { request_id } => {
                new_effects.extend(self.connection.drain(request_id, now));
            }
            ProtocolEvent::UserGetConnectionDiagnostics { request_id } => {
                new_effects.extend(self.connection.get_diagnostics(request_id));
            }
            ProtocolEvent::UserGetKeyingMaterial {
                request_id,
                session_id,
                label,
                context,
                length,
            } => {
                new_effects.extend(
                    self.connection
                        .get_keying_material(session_id, request_id, &label, &context, length),
                );
            }
            ProtocolEvent::UserGetMaxDatagramSize {
                request_id,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_max_datagram_size(session_id, request_id),
                );
            }
            ProtocolEvent::UserGetSessionDiagnostics {
                request_id,
                session_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_session_diagnostics(session_id, request_id),
                );
            }
            ProtocolEvent::UserGetStreamDiagnostics {
                request_id,
                stream_id,
            } => {
                new_effects.extend(
                    self.connection
                        .get_stream_diagnostics(stream_id, request_id),
                );
            }
            ProtocolEvent::UserReadDatagram {
                request_id,
                session_id,
            } => {
                new_effects.extend(self.connection.read_datagram(session_id, request_id, now));
            }
            ProtocolEvent::UserReadStream {
                request_id,
                stream_id,
                max_size,
            } => {
                new_effects.extend(self.connection.read_stream(stream_id, request_id, max_size));
            }
            ProtocolEvent::UserRejectSession {
                request_id,
                session_id,
                headers,
                status_code,
            } => {
                new_effects.extend(self.connection.reject_session(
                    session_id,
                    request_id,
                    headers,
                    status_code,
                    now,
                ));
            }
            ProtocolEvent::UserResetStream {
                request_id,
                stream_id,
                error_code,
            } => {
                new_effects.extend(
                    self.connection
                        .reset_stream(stream_id, request_id, error_code),
                );
            }
            ProtocolEvent::UserSendDatagram {
                request_id,
                session_id,
                data,
            } => {
                new_effects.extend(self.connection.send_datagram(session_id, request_id, data));
            }
            ProtocolEvent::UserStopStream {
                request_id,
                stream_id,
                error_code,
            } => {
                new_effects.extend(
                    self.connection
                        .stop_stream(stream_id, request_id, error_code),
                );
            }
            ProtocolEvent::UserWriteStream {
                request_id,
                stream_id,
                data,
                end_stream,
            } => {
                new_effects.extend(
                    self.connection
                        .write_stream(stream_id, request_id, data, end_stream),
                );
            }
        }

        let mut effects = Vec::with_capacity(new_effects.len());

        for effect in new_effects {
            match effect {
                Effect::CloseH3RequestStream { stream_id } => {
                    effects.extend(H3::close_request_stream(stream_id));
                }
                Effect::CreateH3RequestStream { request_id } => {
                    effects.extend(H3::create_request_stream(request_id));
                }
                Effect::CreateH3WebTransportStream {
                    request_id,
                    session_id,
                    is_unidirectional,
                } => effects.extend(H3::create_webtransport_stream(
                    session_id,
                    request_id,
                    is_unidirectional,
                )),
                Effect::GetH3MaxDatagramSize {
                    request_id,
                    session_id,
                } => {
                    effects.extend(H3::get_max_datagram_size(session_id, request_id));
                }
                Effect::ReceiveH3Capsule { stream_id } => {
                    effects.extend(self.h3.receive_capsule(stream_id));
                }
                Effect::ResetH3RequestStream {
                    stream_id,
                    error_code,
                } => effects.extend(self.h3.reset_request_stream(stream_id, error_code)),
                Effect::SendH3Capsule {
                    stream_id,
                    capsule_type,
                    capsule_value,
                    end_stream,
                } => effects.extend(H3::send_capsule(
                    stream_id,
                    capsule_type,
                    capsule_value,
                    end_stream,
                )),
                Effect::SendH3Datagram {
                    request_id,
                    session_id,
                    data,
                } => {
                    effects.extend(H3::send_datagram(session_id, request_id, data));
                }
                Effect::SendH3Goaway => effects.extend(self.h3.send_goaway()),
                Effect::SendH3Headers {
                    stream_id,
                    headers,
                    end_stream,
                } => effects.extend(self.h3.send_headers(stream_id, &headers, end_stream)),
                Effect::StopH3RequestStream {
                    stream_id,
                    error_code,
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

    fn fail_pending_user_events(
        &mut self,
        error_code: Option<ErrorCode>,
        reason: &'static str,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        while let Some(event) = self.pending_user_events.pop_front() {
            let request_id = match event {
                ProtocolEvent::UserCreateSession { request_id, .. }
                | ProtocolEvent::UserCreateStream { request_id, .. } => Some(request_id),
                _ => None,
            };

            if let Some(request_id) = request_id {
                effects.push(Effect::FailUserRequest {
                    request_id,
                    source: ErrorSource::Connection,
                    error_code,
                    reason: reason.into(),
                });
            }
        }

        effects
    }
}

#[cfg(test)]
mod tests;

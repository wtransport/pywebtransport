//! Session state machine.

use std::borrow::Cow;
use std::cmp;
use std::collections::VecDeque;
use std::slice;

use bytes::{BufMut, Bytes, BytesMut};
use rustc_hash::{FxHashMap, FxHashSet};
use tracing::debug;

use crate::common::constants::{
    ERR_APP_NO_ERROR, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED, ERR_LIB_SESSION_STATE_ERROR,
    ERR_LIB_STREAM_STATE_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_FLOW_CONTROL_ERROR, ERR_WT_SESSION_GONE, H3_FIELD_STRING_SIZE_LIMIT,
    HTTP_STATUS_CODE_OK, QUIC_VARINT_LIMIT, WT_AVAILABLE_PROTOCOLS, WT_CLOSE_REASON_SIZE_LIMIT,
    WT_EXPORTER_LABEL, WT_PROTOCOL, WT_STREAMS_LIMIT,
};
use crate::common::types::{
    CommandId, ErrorCode, ErrorSource, Headers, SessionId, SessionState, StreamDirection, StreamId,
};
use crate::protocol::events::{CommandResult, Effect};
use crate::protocol::h3::H3Capsule;
use crate::protocol::stream::{Stream, StreamEvent, StreamParameters};
use crate::protocol::utils;

const CREDIT_REPLENISH_DIVISOR: u64 = 2;

#[derive(Clone, Debug)]
pub(crate) struct SessionDiagnostics {
    pub(crate) close_code: Option<ErrorCode>,
    pub(crate) close_reason: Option<String>,
    pub(crate) closed_at: Option<f64>,
    pub(crate) created_at: f64,
    pub(crate) data_consumed: u64,
    pub(crate) data_received: u64,
    pub(crate) data_sent: u64,
    pub(crate) flow_control_negotiated: bool,
    pub(crate) headers: Headers,
    pub(crate) is_client: bool,
    pub(crate) local_max_data: u64,
    pub(crate) local_max_streams_bidi: u64,
    pub(crate) local_max_streams_uni: u64,
    pub(crate) local_streams_bidi_opened: u64,
    pub(crate) local_streams_uni_opened: u64,
    pub(crate) path: String,
    pub(crate) peer_max_data: u64,
    pub(crate) peer_max_streams_bidi: u64,
    pub(crate) peer_max_streams_uni: u64,
    pub(crate) peer_streams_bidi_closed: u64,
    pub(crate) peer_streams_bidi_opened: u64,
    pub(crate) peer_streams_uni_closed: u64,
    pub(crate) peer_streams_uni_opened: u64,
    pub(crate) ready_at: Option<f64>,
    pub(crate) response_headers: Option<Headers>,
    pub(crate) session_id: SessionId,
    pub(crate) state: SessionState,
    pub(crate) status_code: Option<u16>,
    pub(crate) wt_available_protocols: Option<Vec<String>>,
    pub(crate) wt_protocol: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) enum SessionEvent {
    Closed {
        error_code: Option<ErrorCode>,
        reason: Option<String>,
        response_headers: Option<Headers>,
        status_code: Option<u16>,
    },
    DataBlocked,
    Draining,
    MaxDataUpdated {
        peer_max_data: u64,
    },
    MaxStreamsBidiUpdated {
        peer_max_streams_bidi: u64,
    },
    MaxStreamsUniUpdated {
        peer_max_streams_uni: u64,
    },
    Pending {
        headers: Headers,
        path: String,
        wt_available_protocols: Option<Vec<String>>,
    },
    Ready {
        response_headers: Headers,
        status_code: u16,
        wt_protocol: Option<String>,
    },
    RequestReceived {
        headers: Headers,
        path: String,
        wt_available_protocols: Option<Vec<String>>,
    },
    StreamsBlockedBidi,
    StreamsBlockedUni,
}

pub(super) struct Session {
    blocked_create_stream_command_ids_bidi: VecDeque<CommandId>,
    blocked_create_stream_command_ids_uni: VecDeque<CommandId>,
    blocked_stream_ids: FxHashSet<StreamId>,
    close_code: Option<ErrorCode>,
    close_reason: Option<String>,
    closed_at: Option<f64>,
    created_at: f64,
    data_consumed: u64,
    data_received: u64,
    data_sent: u64,
    flow_control_negotiated: bool,
    headers: Headers,
    id: SessionId,
    initial_max_streams_bidi: u64,
    initial_max_streams_uni: u64,
    is_client: bool,
    last_data_blocked_sent: Option<u64>,
    last_streams_blocked_bidi_sent: Option<u64>,
    last_streams_blocked_uni_sent: Option<u64>,
    local_max_data: u64,
    local_max_streams_bidi: u64,
    local_max_streams_uni: u64,
    local_streams_bidi_opened: u64,
    local_streams_uni_opened: u64,
    max_pending_datagrams: u64,
    max_pending_streams: u64,
    max_write_buffer_size: u64,
    path: String,
    peer_max_data: u64,
    peer_max_streams_bidi: u64,
    peer_max_streams_uni: u64,
    peer_streams_bidi_closed: u64,
    peer_streams_bidi_opened: u64,
    peer_streams_uni_closed: u64,
    peer_streams_uni_opened: u64,
    pending_datagram_ttl: Option<f64>,
    pending_datagrams: VecDeque<(f64, Bytes)>,
    pending_read_datagram_command_ids: VecDeque<CommandId>,
    pending_streams: VecDeque<(StreamId, Vec<Effect>)>,
    queued_blocked_stream_ids: VecDeque<StreamId>,
    ready_at: Option<f64>,
    receive_window: u64,
    response_headers: Option<Headers>,
    state: SessionState,
    status_code: Option<u16>,
    streams: FxHashMap<StreamId, Stream>,
    wt_available_protocols: Option<Vec<String>>,
    wt_protocol: Option<String>,
}

impl Session {
    pub(super) fn new(
        id: SessionId,
        path: String,
        headers: Headers,
        wt_available_protocols: Option<Vec<String>>,
        is_client: bool,
        parameters: SessionParameters,
        created_at: f64,
    ) -> Self {
        Self {
            blocked_create_stream_command_ids_bidi: VecDeque::new(),
            blocked_create_stream_command_ids_uni: VecDeque::new(),
            blocked_stream_ids: FxHashSet::default(),
            close_code: None,
            close_reason: None,
            closed_at: None,
            created_at,
            data_consumed: 0,
            data_received: 0,
            data_sent: 0,
            flow_control_negotiated: parameters.flow_control_negotiated,
            headers,
            id,
            initial_max_streams_bidi: parameters.initial_max_streams_bidi,
            initial_max_streams_uni: parameters.initial_max_streams_uni,
            is_client,
            last_data_blocked_sent: None,
            last_streams_blocked_bidi_sent: None,
            last_streams_blocked_uni_sent: None,
            local_max_data: parameters.initial_max_data,
            local_max_streams_bidi: parameters.initial_max_streams_bidi,
            local_max_streams_uni: parameters.initial_max_streams_uni,
            local_streams_bidi_opened: 0,
            local_streams_uni_opened: 0,
            max_pending_datagrams: parameters.max_pending_datagrams,
            max_pending_streams: parameters.max_pending_streams,
            max_write_buffer_size: parameters.max_write_buffer_size,
            path,
            peer_max_data: parameters.peer_max_data,
            peer_max_streams_bidi: parameters.peer_max_streams_bidi,
            peer_max_streams_uni: parameters.peer_max_streams_uni,
            peer_streams_bidi_closed: 0,
            peer_streams_bidi_opened: 0,
            peer_streams_uni_closed: 0,
            peer_streams_uni_opened: 0,
            pending_datagram_ttl: parameters.pending_datagram_ttl,
            pending_datagrams: VecDeque::new(),
            pending_read_datagram_command_ids: VecDeque::new(),
            pending_streams: VecDeque::new(),
            queued_blocked_stream_ids: VecDeque::new(),
            ready_at: None,
            receive_window: parameters.receive_window,
            response_headers: None,
            state: SessionState::Connecting,
            status_code: None,
            streams: FxHashMap::default(),
            wt_available_protocols,
            wt_protocol: None,
        }
    }

    pub(super) fn abort(&mut self, error_code: ErrorCode, now: f64) -> Vec<Effect> {
        if self.state == SessionState::Closed {
            return Vec::new();
        }

        debug!(
            "wt_session abort actual={:?} session_id={} err={error_code}",
            self.state, self.id
        );

        if self.state == SessionState::Closing && self.closed_at.is_some() {
            self.state = SessionState::Closed;
            return vec![
                Effect::ResetH3RequestStream {
                    error_code,
                    stream_id: self.id,
                },
                Effect::StopH3RequestStream {
                    error_code,
                    stream_id: self.id,
                },
            ];
        }

        self.closed_at = Some(now);
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        let mut effects = self.abort_streams();
        while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        effects.push(Effect::ResetH3RequestStream {
            error_code,
            stream_id: self.id,
        });
        effects.push(Effect::StopH3RequestStream {
            error_code,
            stream_id: self.id,
        });
        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: None,
                reason: None,
                response_headers: None,
                status_code: None,
            },
            session_id: self.id,
        });

        effects
    }

    pub(super) fn accept(
        &mut self,
        command_id: CommandId,
        headers: Headers,
        wt_protocol: Option<String>,
        peer_max_field_section_size: Option<u64>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.is_client {
            debug!(
                "wt_session validate failed actual={} command_id={command_id} expected=false session_id={}",
                self.is_client, self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        if self.state != SessionState::Connecting {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} expected=connecting session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        if !Self::is_valid_user_headers(&headers, false) {
            debug!(
                "h3_headers validate invalid command_id={command_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let mut response_headers: Headers = vec![(
            Bytes::from_static(b":status"),
            Bytes::from(HTTP_STATUS_CODE_OK.to_string()),
        )];
        response_headers.extend(headers);

        if let Some(ref wt_protocol) = wt_protocol {
            let encoded = match utils::encode_wt_protocol_list(slice::from_ref(wt_protocol)) {
                Err(e) => {
                    debug!(
                        "wt_protocol encode failed command_id={command_id} session_id={} err={e:?}",
                        self.id
                    );
                    effects.push(Effect::FailUserCommand {
                        command_id,
                        error_code: None,
                        reason: "wt_protocol encode failed".into(),
                        source: ErrorSource::Session,
                    });
                    return effects;
                }
                Ok(encoded) => encoded,
            };

            if !self
                .wt_available_protocols
                .as_ref()
                .is_some_and(|protocols| protocols.contains(wt_protocol))
            {
                debug!(
                    "wt_protocol validate invalid actual={wt_protocol} command_id={command_id} expected=wt_available_protocols session_id={}",
                    self.id
                );
                effects.push(Effect::FailUserCommand {
                    command_id,
                    error_code: None,
                    reason: "wt_protocol validate invalid".into(),
                    source: ErrorSource::Session,
                });
                return effects;
            }

            response_headers.push((Bytes::from_static(WT_PROTOCOL), encoded));
        }

        if response_headers.iter().any(|(key, value)| {
            key.len() > H3_FIELD_STRING_SIZE_LIMIT || value.len() > H3_FIELD_STRING_SIZE_LIMIT
        }) {
            debug!(
                "h3_headers validate exceeded command_id={command_id} expected=h3_field_string_size_limit session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let field_section_size: u64 = response_headers
            .iter()
            .map(|(key, value)| utils::field_size(key, value))
            .sum();

        if let Some(peer_max_field_section_size) = peer_max_field_section_size
            && field_section_size > peer_max_field_section_size
        {
            debug!(
                "h3_field_section validate exceeded actual={field_section_size} command_id={command_id} limit={peer_max_field_section_size} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        debug!(
            "wt_session open actual={:?} command_id={command_id} session_id={}",
            self.state, self.id
        );
        self.ready_at = Some(now);
        self.response_headers = Some(response_headers.clone());
        self.status_code = Some(HTTP_STATUS_CODE_OK);
        self.wt_protocol.clone_from(&wt_protocol);
        self.state = SessionState::Connected;

        effects.push(Effect::SendH3Headers {
            end_stream: false,
            headers: response_headers.clone(),
            stream_id: self.id,
        });
        effects.push(Effect::ReceiveH3Capsule { stream_id: self.id });
        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Ready {
                response_headers,
                status_code: HTTP_STATUS_CODE_OK,
                wt_protocol,
            },
            session_id: self.id,
        });
        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects.extend(self.replay_pending_queues(now));

        if let Some(effect) = self.send_data_blocked() {
            effects.push(effect);
        }
        if let Some(effect) = self.replenish_data_credit(false) {
            effects.push(effect);
        }
        if let Some(effect) = self.replenish_streams_credit(false, false) {
            effects.push(effect);
        }
        if let Some(effect) = self.replenish_streams_credit(true, false) {
            effects.push(effect);
        }
        if let Some(effect) = self.send_streams_blocked(false) {
            effects.push(effect);
        }
        if let Some(effect) = self.send_streams_blocked(true) {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn cancel_create_stream_command(&mut self, command_id: CommandId) -> Vec<Effect> {
        let blocked_create_stream_command_ids = if self
            .blocked_create_stream_command_ids_bidi
            .contains(&command_id)
        {
            &mut self.blocked_create_stream_command_ids_bidi
        } else if self
            .blocked_create_stream_command_ids_uni
            .contains(&command_id)
        {
            &mut self.blocked_create_stream_command_ids_uni
        } else {
            return Vec::new();
        };

        debug!(
            "wt_stream create failed command_id={command_id} session_id={}",
            self.id
        );
        blocked_create_stream_command_ids
            .retain(|blocked_command_id| *blocked_command_id != command_id);

        vec![Effect::FailUserCommand {
            command_id,
            error_code: None,
            reason: "wt_stream create failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn close(
        &mut self,
        command_id: CommandId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.state == SessionState::Closing && self.closed_at.is_none() {
            effects.extend(self.stop_connect_stream(now));
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
            return effects;
        }

        if matches!(self.state, SessionState::Closed | SessionState::Closing) {
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
            return effects;
        }

        if self.state == SessionState::Connecting && !self.is_client {
            effects.extend(self.abort(ERR_H3_REQUEST_CANCELLED, now));
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
            return effects;
        }

        let reason = reason.unwrap_or_default();
        let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(usize::MAX);
        let safe_limit = reason.floor_char_boundary(limit);
        let truncated_reason = reason.get(..safe_limit).unwrap_or_default();
        let close_code = u32::try_from(error_code).unwrap_or(u32::MAX);

        debug!(
            "wt_session close actual={:?} command_id={command_id} session_id={} err={error_code}",
            self.state, self.id
        );
        self.close_code = Some(u64::from(close_code));
        self.close_reason = Some(truncated_reason.to_owned());
        self.closed_at = Some(now);
        self.state = SessionState::Closing;
        self.pending_datagrams.clear();

        effects.extend(self.abort_streams());
        while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        let is_clean_close = error_code == ERR_APP_NO_ERROR && reason.is_empty();

        if is_clean_close {
            effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
        } else {
            effects.push(Effect::SendH3Capsule {
                capsule: H3Capsule::CloseSession {
                    error_code: close_code,
                    reason: truncated_reason.to_owned(),
                },
                end_stream: true,
                stream_id: self.id,
            });
        }

        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: self.close_code,
                reason: self.close_reason.clone(),
                response_headers: None,
                status_code: None,
            },
            session_id: self.id,
        });
        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn create_stream(
        &mut self,
        command_id: CommandId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let limit_exceeded = self.flow_control_negotiated
            && if is_unidirectional {
                self.local_streams_uni_opened >= self.peer_max_streams_uni
            } else {
                self.local_streams_bidi_opened >= self.peer_max_streams_bidi
            };

        if limit_exceeded {
            if is_unidirectional {
                debug!(
                    "wt_session validate exceeded actual={} command_id={command_id} limit={} session_id={}",
                    self.local_streams_uni_opened, self.peer_max_streams_uni, self.id
                );
                self.blocked_create_stream_command_ids_uni
                    .push_back(command_id);
            } else {
                debug!(
                    "wt_session validate exceeded actual={} command_id={command_id} limit={} session_id={}",
                    self.local_streams_bidi_opened, self.peer_max_streams_bidi, self.id
                );
                self.blocked_create_stream_command_ids_bidi
                    .push_back(command_id);
            }

            if let Some(effect) = self.send_streams_blocked(is_unidirectional) {
                effects.push(effect);
            }
            return effects;
        }

        if is_unidirectional {
            self.local_streams_uni_opened += 1;
        } else {
            self.local_streams_bidi_opened += 1;
        }

        effects.push(Effect::CreateH3WebTransportStream {
            command_id,
            is_unidirectional,
            session_id: self.id,
        });

        effects
    }

    pub(super) fn drain(&mut self, command_id: Option<CommandId>) -> Vec<Effect> {
        let mut effects = Vec::new();

        if !matches!(self.state, SessionState::Connected | SessionState::Draining) {
            if let Some(command_id) = command_id {
                debug!(
                    "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                    self.state, self.id
                );
                effects.push(Effect::FailUserCommand {
                    command_id,
                    error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                    reason: "wt_session validate failed".into(),
                    source: ErrorSource::Session,
                });
            }
            return effects;
        }

        if self.state == SessionState::Connected {
            debug!(
                "wt_session drain actual={:?} session_id={}",
                self.state, self.id
            );
            self.state = SessionState::Draining;

            effects.push(Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                end_stream: false,
                stream_id: self.id,
            });
            effects.push(Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: self.id,
            });
        }

        if let Some(command_id) = command_id {
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
        }

        effects
    }

    pub(super) fn flush_blocked_create_stream_commands(
        &mut self,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        let (opened, limit, blocked_create_stream_command_ids) = if is_unidirectional {
            (
                &mut self.local_streams_uni_opened,
                self.peer_max_streams_uni,
                &mut self.blocked_create_stream_command_ids_uni,
            )
        } else {
            (
                &mut self.local_streams_bidi_opened,
                self.peer_max_streams_bidi,
                &mut self.blocked_create_stream_command_ids_bidi,
            )
        };

        while (!self.flow_control_negotiated || *opened < limit)
            && let Some(command_id) = blocked_create_stream_command_ids.pop_front()
        {
            *opened += 1;
            effects.push(Effect::CreateH3WebTransportStream {
                command_id,
                is_unidirectional,
                session_id: self.id,
            });
        }

        if let Some(effect) = self.send_streams_blocked(is_unidirectional) {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn get_diagnostics(&self, command_id: CommandId) -> Vec<Effect> {
        let diagnostics = SessionDiagnostics {
            close_code: self.close_code,
            close_reason: self.close_reason.clone(),
            closed_at: self.closed_at,
            created_at: self.created_at,
            data_consumed: self.data_consumed,
            data_received: self.data_received,
            data_sent: self.data_sent,
            flow_control_negotiated: self.flow_control_negotiated,
            headers: self.headers.clone(),
            is_client: self.is_client,
            local_max_data: self.local_max_data,
            local_max_streams_bidi: self.local_max_streams_bidi,
            local_max_streams_uni: self.local_max_streams_uni,
            local_streams_bidi_opened: self.local_streams_bidi_opened,
            local_streams_uni_opened: self.local_streams_uni_opened,
            path: self.path.clone(),
            peer_max_data: self.peer_max_data,
            peer_max_streams_bidi: self.peer_max_streams_bidi,
            peer_max_streams_uni: self.peer_max_streams_uni,
            peer_streams_bidi_closed: self.peer_streams_bidi_closed,
            peer_streams_bidi_opened: self.peer_streams_bidi_opened,
            peer_streams_uni_closed: self.peer_streams_uni_closed,
            peer_streams_uni_opened: self.peer_streams_uni_opened,
            ready_at: self.ready_at,
            response_headers: self.response_headers.clone(),
            session_id: self.id,
            state: self.state,
            status_code: self.status_code,
            wt_available_protocols: self.wt_available_protocols.clone(),
            wt_protocol: self.wt_protocol.clone(),
        };

        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::SessionDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn get_keying_material(
        &self,
        command_id: CommandId,
        label: &str,
        context: &[u8],
        length: u32,
    ) -> Vec<Effect> {
        if !matches!(self.state, SessionState::Connected | SessionState::Draining) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            }];
        }

        if label.len() > usize::from(u8::MAX) || context.len() > usize::from(u8::MAX) {
            debug!(
                "wt_session validate invalid actual={} command_id={command_id} session_id={}",
                cmp::max(label.len(), context.len()),
                self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session validate invalid".into(),
                source: ErrorSource::Session,
            }];
        }

        vec![Effect::GetTlsKeyingMaterial {
            command_id,
            context: encode_exporter_context(self.id, label, context),
            label: WT_EXPORTER_LABEL.to_owned(),
            length,
        }]
    }

    pub(super) fn get_max_datagram_size(&self, command_id: CommandId) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            }];
        }

        vec![Effect::GetH3MaxDatagramSize {
            command_id,
            session_id: self.id,
        }]
    }

    pub(super) fn get_stream_diagnostics(
        &self,
        stream_id: StreamId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(stream) = self.streams.get(&stream_id) {
            return stream.get_diagnostics(command_id);
        }

        debug!(
            "wt_stream resolve failed command_id={command_id} session_id={} stream_id={stream_id}",
            self.id
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
            source: ErrorSource::Stream,
        }]
    }

    pub(super) fn handle_request_stream_closed(
        &mut self,
        error_code: Option<ErrorCode>,
        now: f64,
    ) -> Vec<Effect> {
        if self.state == SessionState::Closed {
            return Vec::new();
        }

        if self.state == SessionState::Closing && self.closed_at.is_some() {
            debug!(
                "wt_session close actual={:?} session_id={}",
                self.state, self.id
            );
            self.state = SessionState::Closed;
            return Vec::new();
        }

        let previous_state = self.state;
        let is_clean_close = error_code.is_none();

        if is_clean_close {
            debug!(
                "wt_session close actual={:?} session_id={}",
                self.state, self.id
            );
            self.close_code = Some(ERR_APP_NO_ERROR);
            self.close_reason = Some(String::new());
        } else {
            debug!(
                "wt_session abort actual={:?} session_id={}",
                self.state, self.id
            );
        }
        self.closed_at = Some(now);
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        let mut effects = self.abort_streams();
        while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        if is_clean_close && previous_state != SessionState::Closing {
            effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
        }

        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: self.close_code,
                reason: self.close_reason.clone(),
                response_headers: None,
                status_code: None,
            },
            session_id: self.id,
        });

        effects
    }

    pub(super) fn handle_request_stream_created(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();

        if let Some(effect) = self.replenish_data_credit(false) {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn handle_request_stream_rejected(&mut self, now: f64) -> Vec<Effect> {
        self.abort(ERR_H3_REQUEST_CANCELLED, now)
    }

    pub(super) fn handle_stream_blocked(
        &mut self,
        command_id: CommandId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            }];
        }

        if is_unidirectional {
            self.local_streams_uni_opened -= 1;
            self.blocked_create_stream_command_ids_uni
                .push_back(command_id);
        } else {
            self.local_streams_bidi_opened -= 1;
            self.blocked_create_stream_command_ids_bidi
                .push_back(command_id);
        }

        Vec::new()
    }

    pub(super) fn handle_stream_created(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        is_unidirectional: bool,
        now: f64,
    ) -> Vec<Effect> {
        let direction = if is_unidirectional {
            StreamDirection::SendOnly
        } else {
            StreamDirection::Bidirectional
        };

        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={} stream_id={stream_id}",
                self.state, self.id
            );
            let mut effects = vec![Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id,
            }];
            if direction == StreamDirection::Bidirectional {
                effects.push(Effect::StopQuicStream {
                    error_code: ERR_WT_SESSION_GONE,
                    stream_id,
                });
            }
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let stream = Stream::new(
            stream_id,
            self.id,
            direction,
            false,
            StreamParameters {
                max_write_buffer_size: self.max_write_buffer_size,
            },
            now,
        );

        self.streams.insert(stream_id, stream);

        vec![
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened {
                    direction,
                    is_peer_initiated: false,
                    session_id: self.id,
                },
                stream_id,
            },
            Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::StreamId(stream_id),
            },
        ]
    }

    pub(super) fn handle_stream_data_acknowledged(&mut self, stream_id: StreamId) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };
        let stream_effects = stream.handle_data_acknowledged();

        let mut effects = self.buffer_pending_stream_events(stream_id, stream_effects);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn handle_stream_data_sent(&mut self, stream_id: StreamId) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };

        let session_credit = if self.flow_control_negotiated {
            self.peer_max_data.saturating_sub(self.data_sent)
        } else {
            u64::MAX
        };

        let (mut effects, sent) = stream.handle_data_sent(session_credit);
        let is_blocked = stream.is_blocked();

        self.data_sent += sent;

        if is_blocked && self.blocked_stream_ids.insert(stream_id) {
            self.queued_blocked_stream_ids.push_back(stream_id);
        }

        if let Some(effect) = self.send_data_blocked() {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn has_stream(&self, stream_id: StreamId) -> bool {
        self.streams.contains_key(&stream_id)
    }

    pub(super) fn is_accepted(&self) -> bool {
        self.status_code
            .is_some_and(|status_code| (200..300).contains(&status_code))
    }

    pub(super) fn is_closed(&self) -> bool {
        self.state == SessionState::Closed
    }

    pub(super) fn is_terminated(&self) -> bool {
        matches!(self.state, SessionState::Closed | SessionState::Closing)
    }

    pub(super) fn is_valid_user_headers(headers: &Headers, is_request: bool) -> bool {
        headers.iter().all(|(key, value)| {
            let key = key.as_ref();
            let value = value.as_ref();

            utils::is_valid_header(key, value)
                && !(key.starts_with(b":")
                    || utils::is_connection_specific_header(key, value, is_request)
                    || (is_request && key == b"host")
                    || matches!(
                        key,
                        WT_AVAILABLE_PROTOCOLS | WT_PROTOCOL | b"content-length"
                    ))
        })
    }

    pub(super) fn read_datagram(&mut self, command_id: CommandId, now: f64) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            }];
        }

        if self.state != SessionState::Connecting {
            while let Some((received_at, data)) = self.pending_datagrams.pop_front() {
                if self
                    .pending_datagram_ttl
                    .is_some_and(|pending_datagram_ttl| now - received_at >= pending_datagram_ttl)
                {
                    debug!(
                        "wt_datagram validate exceeded actual={} expected=pending_datagram_ttl session_id={}",
                        now - received_at,
                        self.id
                    );
                    continue;
                }

                return vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::Datagram(data),
                }];
            }
        }

        self.pending_read_datagram_command_ids.push_back(command_id);

        Vec::new()
    }

    pub(super) fn read_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        max_size: u64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed command_id={command_id} session_id={} stream_id={stream_id}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream resolve failed".into(),
                source: ErrorSource::Stream,
            });
            return effects;
        };

        effects.extend(stream.read(command_id, max_size));
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn receive_acceptance(
        &mut self,
        response_headers: Headers,
        wt_protocol: Option<String>,
        status_code: u16,
        now: f64,
    ) -> Vec<Effect> {
        if !matches!(self.state, SessionState::Closing | SessionState::Connecting) {
            return Vec::new();
        }

        self.response_headers = Some(response_headers.clone());
        self.status_code = Some(status_code);

        if let Some(ref wt_available_protocols) = self.wt_available_protocols
            && !wt_protocol
                .as_ref()
                .is_some_and(|wt_protocol| wt_available_protocols.contains(wt_protocol))
        {
            debug!(
                "wt_protocol validate invalid actual={wt_protocol:?} expected=wt_available_protocols session_id={}",
                self.id
            );
            return self.abort(ERR_WT_ALPN_ERROR, now);
        }

        if self.state == SessionState::Closing {
            return vec![Effect::ReceiveH3Capsule { stream_id: self.id }];
        }

        debug!(
            "wt_session open actual={:?} session_id={}",
            self.state, self.id
        );
        self.ready_at = Some(now);
        self.wt_protocol.clone_from(&wt_protocol);
        self.state = SessionState::Connected;

        let mut effects = vec![
            Effect::ReceiveH3Capsule { stream_id: self.id },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    response_headers,
                    status_code,
                    wt_protocol,
                },
                session_id: self.id,
            },
        ];

        effects.extend(self.replay_pending_queues(now));

        effects
    }

    pub(super) fn receive_capsule(&mut self, capsule: H3Capsule, now: f64) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Closing | SessionState::Connected | SessionState::Draining
        ) {
            return Vec::new();
        }

        let mut effects = Vec::new();

        match capsule {
            H3Capsule::CloseSession { error_code, reason } => {
                if self.state == SessionState::Closing && self.closed_at.is_some() {
                    return self.stop_connect_stream(now);
                }

                let previous_state = self.state;

                debug!(
                    "wt_session close actual={:?} session_id={} err={error_code}",
                    self.state, self.id
                );
                self.close_code = Some(u64::from(error_code));
                self.close_reason = Some(reason);
                self.closed_at = Some(now);
                self.state = SessionState::Closed;
                self.pending_datagrams.clear();

                effects.extend(self.abort_streams());
                while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
                    effects.push(Effect::FailUserCommand {
                        command_id,
                        error_code: None,
                        reason: "wt_session abort".into(),
                        source: ErrorSource::Session,
                    });
                }

                if previous_state != SessionState::Closing {
                    effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
                }
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_WT_SESSION_GONE,
                    stream_id: self.id,
                });
                effects.push(Effect::EmitSessionEvent {
                    event: SessionEvent::Closed {
                        error_code: self.close_code,
                        reason: self.close_reason.clone(),
                        response_headers: None,
                        status_code: None,
                    },
                    session_id: self.id,
                });

                return effects;
            }
            _ if self.state == SessionState::Closing => {}
            H3Capsule::DataBlocked { .. }
            | H3Capsule::MaxData { .. }
            | H3Capsule::MaxStreams { .. }
            | H3Capsule::StreamsBlocked { .. }
                if !self.flow_control_negotiated =>
            {
                debug!(
                    "wt_session validate failed actual={} expected=true session_id={}",
                    self.flow_control_negotiated, self.id
                );
            }
            H3Capsule::DataBlocked {
                max_data: local_max_data,
            } => {
                if local_max_data != self.local_max_data {
                    debug!(
                        "wt_session validate failed actual={local_max_data} session_id={}",
                        self.id
                    );
                } else if let Some(credit_effect) = self.replenish_data_credit(true) {
                    effects.push(credit_effect);
                } else {
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::DataBlocked,
                        session_id: self.id,
                    });
                }
            }
            H3Capsule::DrainSession => {
                if self.state == SessionState::Connected {
                    debug!(
                        "wt_session drain actual={:?} session_id={}",
                        self.state, self.id
                    );
                    self.state = SessionState::Draining;
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::Draining,
                        session_id: self.id,
                    });
                }
            }
            H3Capsule::MaxData {
                max_data: peer_max_data,
            } => {
                if peer_max_data > self.peer_max_data {
                    self.peer_max_data = peer_max_data;
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::MaxDataUpdated { peer_max_data },
                        session_id: self.id,
                    });
                    effects.extend(self.flush_blocked_writes());
                } else {
                    debug!(
                        "wt_session validate failed actual={peer_max_data} session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
            }
            H3Capsule::MaxStreams {
                is_unidirectional: false,
                max_streams: peer_max_streams_bidi,
            } => {
                if peer_max_streams_bidi > WT_STREAMS_LIMIT {
                    debug!(
                        "wt_session validate exceeded actual={peer_max_streams_bidi} expected=wt_streams_limit session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
                if peer_max_streams_bidi > self.peer_max_streams_bidi {
                    self.peer_max_streams_bidi = peer_max_streams_bidi;
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::MaxStreamsBidiUpdated {
                            peer_max_streams_bidi,
                        },
                        session_id: self.id,
                    });

                    effects.extend(self.flush_blocked_create_stream_commands(false));
                } else {
                    debug!(
                        "wt_session validate failed actual={peer_max_streams_bidi} session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
            }
            H3Capsule::MaxStreams {
                is_unidirectional: true,
                max_streams: peer_max_streams_uni,
            } => {
                if peer_max_streams_uni > WT_STREAMS_LIMIT {
                    debug!(
                        "wt_session validate exceeded actual={peer_max_streams_uni} expected=wt_streams_limit session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
                if peer_max_streams_uni > self.peer_max_streams_uni {
                    self.peer_max_streams_uni = peer_max_streams_uni;
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::MaxStreamsUniUpdated {
                            peer_max_streams_uni,
                        },
                        session_id: self.id,
                    });

                    effects.extend(self.flush_blocked_create_stream_commands(true));
                } else {
                    debug!(
                        "wt_session validate failed actual={peer_max_streams_uni} session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
            }
            H3Capsule::StreamsBlocked {
                is_unidirectional: false,
                max_streams: local_max_streams_bidi,
            } => {
                if local_max_streams_bidi > WT_STREAMS_LIMIT {
                    debug!(
                        "wt_session validate exceeded actual={local_max_streams_bidi} expected=wt_streams_limit session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }

                if local_max_streams_bidi != self.local_max_streams_bidi {
                    debug!(
                        "wt_session validate failed actual={local_max_streams_bidi} session_id={}",
                        self.id
                    );
                } else if let Some(credit_effect) = self.replenish_streams_credit(false, true) {
                    effects.push(credit_effect);
                } else {
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::StreamsBlockedBidi,
                        session_id: self.id,
                    });
                }
            }
            H3Capsule::StreamsBlocked {
                is_unidirectional: true,
                max_streams: local_max_streams_uni,
            } => {
                if local_max_streams_uni > WT_STREAMS_LIMIT {
                    debug!(
                        "wt_session validate exceeded actual={local_max_streams_uni} expected=wt_streams_limit session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }

                if local_max_streams_uni != self.local_max_streams_uni {
                    debug!(
                        "wt_session validate failed actual={local_max_streams_uni} session_id={}",
                        self.id
                    );
                } else if let Some(credit_effect) = self.replenish_streams_credit(true, true) {
                    effects.push(credit_effect);
                } else {
                    effects.push(Effect::EmitSessionEvent {
                        event: SessionEvent::StreamsBlockedUni,
                        session_id: self.id,
                    });
                }
            }
        }

        effects.push(Effect::ReceiveH3Capsule { stream_id: self.id });

        effects
    }

    pub(super) fn receive_closed_streams(
        &mut self,
        streams_bidi: u64,
        streams_uni: u64,
        now: f64,
    ) -> Vec<Effect> {
        self.peer_streams_bidi_closed += streams_bidi;
        self.peer_streams_bidi_opened += streams_bidi;
        self.peer_streams_uni_closed += streams_uni;
        self.peer_streams_uni_opened += streams_uni;

        if self.flow_control_negotiated
            && self.peer_streams_bidi_opened > self.local_max_streams_bidi
        {
            debug!(
                "wt_session validate exceeded actual={} limit={} session_id={}",
                self.peer_streams_bidi_opened, self.local_max_streams_bidi, self.id
            );
            return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
        }

        if self.flow_control_negotiated && self.peer_streams_uni_opened > self.local_max_streams_uni
        {
            debug!(
                "wt_session validate exceeded actual={} limit={} session_id={}",
                self.peer_streams_uni_opened, self.local_max_streams_uni, self.id
            );
            return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
        }

        Vec::new()
    }

    pub(super) fn receive_datagram(
        &mut self,
        data: Bytes,
        now: f64,
        received_at: f64,
    ) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} session_id={}",
                self.state, self.id
            );
            return Vec::new();
        }

        if self
            .pending_datagram_ttl
            .is_some_and(|pending_datagram_ttl| now - received_at >= pending_datagram_ttl)
        {
            debug!(
                "wt_datagram validate exceeded actual={} expected=pending_datagram_ttl session_id={}",
                now - received_at,
                self.id
            );
            return Vec::new();
        }

        if self.state != SessionState::Connecting
            && let Some(command_id) = self.pending_read_datagram_command_ids.pop_front()
        {
            return vec![Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::Datagram(data),
            }];
        }

        while let Some(&(pending_received_at, _)) = self.pending_datagrams.front()
            && self
                .pending_datagram_ttl
                .is_some_and(|pending_datagram_ttl| {
                    now - pending_received_at >= pending_datagram_ttl
                })
        {
            debug!(
                "wt_datagram validate exceeded actual={} expected=pending_datagram_ttl session_id={}",
                now - pending_received_at,
                self.id
            );
            self.pending_datagrams.pop_front();
        }

        if (self.pending_datagrams.len() as u64) >= self.max_pending_datagrams {
            debug!(
                "wt_session validate exceeded actual={} expected=max_pending_datagrams session_id={}",
                self.pending_datagrams.len(),
                self.id
            );
            return Vec::new();
        }

        let index = self
            .pending_datagrams
            .partition_point(|&(pending_received_at, _)| pending_received_at <= received_at);
        self.pending_datagrams.insert(index, (received_at, data));

        Vec::new()
    }

    pub(super) fn receive_goaway(&mut self) -> Vec<Effect> {
        if self.state != SessionState::Connected {
            return Vec::new();
        }

        debug!(
            "wt_session drain actual={:?} session_id={}",
            self.state, self.id
        );
        self.state = SessionState::Draining;

        vec![Effect::EmitSessionEvent {
            event: SessionEvent::Draining,
            session_id: self.id,
        }]
    }

    pub(super) fn receive_rejection(
        &mut self,
        response_headers: Headers,
        status_code: Option<u16>,
        now: f64,
    ) -> Vec<Effect> {
        if self.state == SessionState::Closed {
            return Vec::new();
        }

        if self.state == SessionState::Closing && self.closed_at.is_some() {
            debug!(
                "wt_session close actual={:?} session_id={}",
                self.state, self.id
            );
            self.state = SessionState::Closed;
            return Vec::new();
        }

        debug!(
            "wt_session abort actual={:?} session_id={}",
            self.state, self.id
        );
        self.closed_at = Some(now);
        self.response_headers = Some(response_headers);
        self.status_code = status_code;
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        let mut effects = self.abort_streams();
        while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: None,
                reason: None,
                response_headers: self.response_headers.clone(),
                status_code: self.status_code,
            },
            session_id: self.id,
        });

        effects
    }

    pub(super) fn receive_reset_stream(
        &mut self,
        stream_id: StreamId,
        error_code: ErrorCode,
        now: f64,
    ) -> Vec<Effect> {
        if stream_id == self.id {
            if self.state == SessionState::Closing && self.closed_at.is_some() {
                debug!(
                    "wt_session close actual={:?} session_id={}",
                    self.state, self.id
                );
                self.state = SessionState::Closed;
                return Vec::new();
            }

            return self.abort(ERR_H3_REQUEST_CANCELLED, now);
        }

        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };
        let stream_effects = stream.receive_reset(error_code);

        let mut effects = self.buffer_pending_stream_events(stream_id, stream_effects);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn receive_stop_sending(
        &mut self,
        stream_id: StreamId,
        error_code: ErrorCode,
        now: f64,
    ) -> Vec<Effect> {
        if stream_id == self.id {
            if self.state == SessionState::Closed {
                return Vec::new();
            }

            if self.state == SessionState::Closing {
                debug!("h3_request_stream abort stream_id={}", self.id);
                return vec![Effect::ResetH3RequestStream {
                    error_code,
                    stream_id: self.id,
                }];
            }

            let mut effects = vec![Effect::ResetH3RequestStream {
                error_code,
                stream_id: self.id,
            }];

            if self.state == SessionState::Connecting && !self.is_client {
                effects.extend(self.abort(ERR_H3_REQUEST_CANCELLED, now));
                return effects;
            }

            debug!(
                "wt_session abort actual={:?} session_id={}",
                self.state, self.id
            );
            self.state = SessionState::Closing;
            self.pending_datagrams.clear();

            effects.extend(self.abort_streams());
            while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
                effects.push(Effect::FailUserCommand {
                    command_id,
                    error_code: None,
                    reason: "wt_session abort".into(),
                    source: ErrorSource::Session,
                });
            }

            return effects;
        }

        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };
        let stream_effects = stream.receive_stop_sending(error_code);
        self.blocked_stream_ids.remove(&stream_id);

        let mut effects = self.buffer_pending_stream_events(stream_id, stream_effects);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn receive_stream(&mut self, stream_id: StreamId, now: f64) -> Vec<Effect> {
        let direction = if utils::is_unidirectional_stream(stream_id) {
            StreamDirection::ReceiveOnly
        } else {
            StreamDirection::Bidirectional
        };
        let error_code = if self.is_accepted() {
            ERR_WT_SESSION_GONE
        } else {
            ERR_WT_BUFFERED_STREAM_REJECTED
        };

        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} session_id={} stream_id={stream_id}",
                self.state, self.id
            );
            let mut effects = Vec::new();
            if direction == StreamDirection::Bidirectional {
                effects.push(Effect::ResetQuicStream {
                    error_code,
                    stream_id,
                });
            }
            effects.push(Effect::StopQuicStream {
                error_code,
                stream_id,
            });
            return effects;
        }

        if direction == StreamDirection::Bidirectional {
            if self.flow_control_negotiated
                && self.peer_streams_bidi_opened >= self.local_max_streams_bidi
            {
                debug!(
                    "wt_session validate exceeded actual={} limit={} session_id={}",
                    self.peer_streams_bidi_opened, self.local_max_streams_bidi, self.id
                );
                let mut effects = vec![
                    Effect::ResetQuicStream {
                        error_code,
                        stream_id,
                    },
                    Effect::StopQuicStream {
                        error_code,
                        stream_id,
                    },
                ];
                effects.extend(self.abort(ERR_WT_FLOW_CONTROL_ERROR, now));

                return effects;
            }
            self.peer_streams_bidi_opened += 1;
        } else {
            if self.flow_control_negotiated
                && self.peer_streams_uni_opened >= self.local_max_streams_uni
            {
                debug!(
                    "wt_session validate exceeded actual={} limit={} session_id={}",
                    self.peer_streams_uni_opened, self.local_max_streams_uni, self.id
                );
                let mut effects = vec![Effect::StopQuicStream {
                    error_code,
                    stream_id,
                }];
                effects.extend(self.abort(ERR_WT_FLOW_CONTROL_ERROR, now));

                return effects;
            }
            self.peer_streams_uni_opened += 1;
        }

        if self.state == SessionState::Connecting {
            if (self.pending_streams.len() as u64) >= self.max_pending_streams {
                debug!(
                    "wt_session validate exceeded actual={} expected=max_pending_streams session_id={}",
                    self.pending_streams.len(),
                    self.id
                );
                let mut effects = Vec::new();
                if direction == StreamDirection::Bidirectional {
                    effects.push(Effect::ResetQuicStream {
                        error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                        stream_id,
                    });
                }
                effects.push(Effect::StopQuicStream {
                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                    stream_id,
                });

                if direction == StreamDirection::ReceiveOnly {
                    self.peer_streams_uni_closed += 1;
                    if let Some(effect) = self.replenish_streams_credit(true, false) {
                        effects.push(effect);
                    }
                } else {
                    self.peer_streams_bidi_closed += 1;
                    if let Some(effect) = self.replenish_streams_credit(false, false) {
                        effects.push(effect);
                    }
                }

                return effects;
            }

            self.pending_streams.push_back((stream_id, Vec::new()));
        }

        let stream = Stream::new(
            stream_id,
            self.id,
            direction,
            true,
            StreamParameters {
                max_write_buffer_size: self.max_write_buffer_size,
            },
            now,
        );

        self.streams.insert(stream_id, stream);

        let mut effects = self.buffer_pending_stream_events(
            stream_id,
            vec![Effect::EmitStreamEvent {
                event: StreamEvent::Opened {
                    direction,
                    is_peer_initiated: true,
                    session_id: self.id,
                },
                stream_id,
            }],
        );
        if direction == StreamDirection::Bidirectional {
            effects.push(Effect::ReceiveQuicStopSending { stream_id });
        }

        effects
    }

    pub(super) fn receive_stream_data(
        &mut self,
        stream_id: StreamId,
        data: Bytes,
        stream_ended: bool,
        now: f64,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };

        let data_length = data.len() as u64;
        self.data_received += data_length;

        if self.flow_control_negotiated && self.data_received > self.local_max_data {
            debug!(
                "wt_session validate exceeded actual={} limit={} session_id={}",
                self.data_received, self.local_max_data, self.id
            );
            return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
        }

        let mut effects = stream.receive_data(data, stream_ended);

        self.data_consumed += data_length;
        if let Some(credit_effect) = self.replenish_data_credit(false) {
            effects.push(credit_effect);
        }

        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn reject(
        &mut self,
        command_id: CommandId,
        headers: Headers,
        status_code: u16,
        peer_max_field_section_size: Option<u64>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.is_client {
            debug!(
                "wt_session validate failed actual={} command_id={command_id} expected=false session_id={}",
                self.is_client, self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        if self.state != SessionState::Connecting {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} expected=connecting session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        if !(300..=599).contains(&status_code) {
            debug!(
                "wt_session validate invalid actual={status_code} command_id={command_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session validate invalid".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        if !Self::is_valid_user_headers(&headers, false) {
            debug!(
                "h3_headers validate invalid command_id={command_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let mut response_headers: Headers = vec![(
            Bytes::from_static(b":status"),
            Bytes::from(status_code.to_string()),
        )];
        response_headers.extend(headers);

        if response_headers.iter().any(|(key, value)| {
            key.len() > H3_FIELD_STRING_SIZE_LIMIT || value.len() > H3_FIELD_STRING_SIZE_LIMIT
        }) {
            debug!(
                "h3_headers validate exceeded command_id={command_id} expected=h3_field_string_size_limit session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        let field_section_size: u64 = response_headers
            .iter()
            .map(|(key, value)| utils::field_size(key, value))
            .sum();

        if let Some(peer_max_field_section_size) = peer_max_field_section_size
            && field_section_size > peer_max_field_section_size
        {
            debug!(
                "h3_field_section validate exceeded actual={field_section_size} command_id={command_id} limit={peer_max_field_section_size} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
                source: ErrorSource::Session,
            });
            return effects;
        }

        debug!(
            "wt_session reject actual={:?} command_id={command_id} session_id={} err={status_code}",
            self.state, self.id
        );
        self.closed_at = Some(now);
        self.response_headers = Some(response_headers.clone());
        self.status_code = Some(status_code);
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        effects.extend(self.abort_streams());
        while let Some(command_id) = self.pending_read_datagram_command_ids.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        effects.push(Effect::SendH3Headers {
            end_stream: true,
            headers: response_headers,
            stream_id: self.id,
        });
        effects.push(Effect::StopH3RequestStream {
            error_code: ERR_H3_NO_ERROR,
            stream_id: self.id,
        });
        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: None,
                reason: None,
                response_headers: self.response_headers.clone(),
                status_code: self.status_code,
            },
            session_id: self.id,
        });
        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn reset_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed command_id={command_id} session_id={} stream_id={stream_id}",
                self.id
            );
            return vec![Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            }];
        };

        let mut effects = stream.reset(command_id, error_code);
        self.blocked_stream_ids.remove(&stream_id);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn send_datagram(&self, command_id: CommandId, data: Bytes) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} command_id={command_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
                source: ErrorSource::Session,
            }];
        }

        vec![Effect::SendH3Datagram {
            command_id,
            data,
            session_id: self.id,
        }]
    }

    pub(super) fn stop_connect_stream(&mut self, now: f64) -> Vec<Effect> {
        if self.state == SessionState::Closed {
            return Vec::new();
        }

        if self.closed_at.is_none() {
            return self.abort(ERR_WT_SESSION_GONE, now);
        }

        debug!(
            "wt_session close actual={:?} session_id={}",
            self.state, self.id
        );
        self.state = SessionState::Closed;

        vec![Effect::StopH3RequestStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id: self.id,
        }]
    }

    pub(super) fn stop_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed command_id={command_id} session_id={} stream_id={stream_id}",
                self.id
            );
            return vec![Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            }];
        };

        let mut effects = stream.stop(command_id, error_code);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn write_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        data: Bytes,
        end_stream: bool,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed command_id={command_id} session_id={} stream_id={stream_id}",
                self.id
            );
            if data.is_empty() && end_stream {
                return vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::None,
                }];
            }
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream resolve failed".into(),
                source: ErrorSource::Stream,
            }];
        };

        let session_credit = if self.flow_control_negotiated {
            self.peer_max_data.saturating_sub(self.data_sent)
        } else {
            u64::MAX
        };

        let (mut effects, sent) = stream.write(command_id, data, end_stream, session_credit);
        let is_blocked = stream.is_blocked();

        self.data_sent += sent;

        if is_blocked && self.blocked_stream_ids.insert(stream_id) {
            self.queued_blocked_stream_ids.push_back(stream_id);
        }

        if let Some(effect) = self.send_data_blocked() {
            effects.push(effect);
        }

        effects
    }

    fn abort_streams(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();

        let mut stream_ids: Vec<_> = self.streams.keys().copied().collect();
        stream_ids.sort_unstable();

        for stream_id in stream_ids {
            let error_code = if !self.is_accepted()
                && self
                    .pending_streams
                    .iter()
                    .any(|(pending_stream_id, _)| *pending_stream_id == stream_id)
            {
                ERR_WT_BUFFERED_STREAM_REJECTED
            } else {
                ERR_WT_SESSION_GONE
            };

            if let Some(stream) = self.streams.get_mut(&stream_id) {
                effects.extend(stream.abort(error_code));
            }
            effects.extend(self.handle_stream_closed(stream_id));
        }
        self.blocked_stream_ids.clear();
        self.queued_blocked_stream_ids.clear();
        self.pending_streams.clear();

        while let Some(command_id) = self.blocked_create_stream_command_ids_bidi.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }
        while let Some(command_id) = self.blocked_create_stream_command_ids_uni.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_session abort".into(),
                source: ErrorSource::Session,
            });
        }

        effects
    }

    fn buffer_pending_stream_events(
        &mut self,
        stream_id: StreamId,
        stream_effects: Vec<Effect>,
    ) -> Vec<Effect> {
        let Some((_, buffered_effects)) = self
            .pending_streams
            .iter_mut()
            .find(|(pending_stream_id, _)| *pending_stream_id == stream_id)
        else {
            return stream_effects;
        };

        let mut effects = Vec::new();

        for effect in stream_effects {
            if matches!(effect, Effect::EmitStreamEvent { .. }) {
                buffered_effects.push(effect);
            } else {
                effects.push(effect);
            }
        }

        effects
    }

    fn flush_blocked_writes(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();

        while self.data_sent < self.peer_max_data
            && let Some(stream_id) = self.queued_blocked_stream_ids.pop_front()
        {
            self.blocked_stream_ids.remove(&stream_id);

            let Some(stream) = self.streams.get_mut(&stream_id) else {
                continue;
            };

            let session_credit = self.peer_max_data - self.data_sent;
            let (stream_effects, sent) = stream.flush_writes(session_credit);

            effects.extend(stream_effects);
            self.data_sent += sent;
        }

        if let Some(effect) = self.send_data_blocked() {
            effects.push(effect);
        }

        effects
    }

    fn handle_stream_closed(&mut self, stream_id: StreamId) -> Vec<Effect> {
        if !self.streams.get(&stream_id).is_some_and(Stream::is_closed) {
            return Vec::new();
        }

        self.streams.remove(&stream_id);

        let mut effects = self.buffer_pending_stream_events(
            stream_id,
            vec![Effect::EmitStreamEvent {
                event: StreamEvent::Closed,
                stream_id,
            }],
        );
        if utils::is_peer_initiated_stream(stream_id, self.is_client) {
            if utils::is_unidirectional_stream(stream_id) {
                self.peer_streams_uni_closed += 1;
                if let Some(effect) = self.replenish_streams_credit(true, false) {
                    effects.push(effect);
                }
            } else {
                self.peer_streams_bidi_closed += 1;
                if let Some(effect) = self.replenish_streams_credit(false, false) {
                    effects.push(effect);
                }
            }
        }

        effects
    }

    fn replay_pending_queues(&mut self, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        while !self.pending_read_datagram_command_ids.is_empty()
            && let Some((received_at, data)) = self.pending_datagrams.pop_front()
        {
            effects.extend(self.receive_datagram(data, now, received_at));
        }

        while let Some((stream_id, buffered_effects)) = self.pending_streams.pop_front() {
            if self.streams.contains_key(&stream_id) {
                effects.extend(buffered_effects);
            }
        }

        effects
    }

    fn replenish_data_credit(&mut self, force_send: bool) -> Option<Effect> {
        if !self.flow_control_negotiated {
            return None;
        }

        if !matches!(
            (self.state, self.is_client),
            (SessionState::Connected | SessionState::Draining, _)
                | (SessionState::Connecting, true)
        ) {
            return None;
        }

        let new_limit = cmp::min(
            self.data_consumed.saturating_add(self.receive_window),
            QUIC_VARINT_LIMIT,
        );
        let threshold = if force_send || new_limit == QUIC_VARINT_LIMIT {
            0
        } else {
            self.receive_window / CREDIT_REPLENISH_DIVISOR
        };

        if new_limit <= self.local_max_data.saturating_add(threshold) {
            return None;
        }

        self.local_max_data = new_limit;

        Some(Effect::SendH3Capsule {
            capsule: H3Capsule::MaxData {
                max_data: new_limit,
            },
            end_stream: false,
            stream_id: self.id,
        })
    }

    fn replenish_streams_credit(
        &mut self,
        is_unidirectional: bool,
        force_send: bool,
    ) -> Option<Effect> {
        if !self.flow_control_negotiated {
            return None;
        }

        if !matches!(
            (self.state, self.is_client),
            (SessionState::Connected | SessionState::Draining, _)
                | (SessionState::Connecting, true)
        ) {
            return None;
        }

        let (current, closed, initial) = if is_unidirectional {
            (
                self.local_max_streams_uni,
                self.peer_streams_uni_closed,
                self.initial_max_streams_uni,
            )
        } else {
            (
                self.local_max_streams_bidi,
                self.peer_streams_bidi_closed,
                self.initial_max_streams_bidi,
            )
        };

        let new_limit = cmp::min(closed.saturating_add(initial), WT_STREAMS_LIMIT);
        let threshold = if force_send || new_limit == WT_STREAMS_LIMIT {
            0
        } else {
            initial / CREDIT_REPLENISH_DIVISOR
        };

        if new_limit <= current || new_limit < current.saturating_add(threshold) {
            return None;
        }

        if is_unidirectional {
            self.local_max_streams_uni = new_limit;
        } else {
            self.local_max_streams_bidi = new_limit;
        }

        Some(Effect::SendH3Capsule {
            capsule: H3Capsule::MaxStreams {
                is_unidirectional,
                max_streams: new_limit,
            },
            end_stream: false,
            stream_id: self.id,
        })
    }

    fn send_data_blocked(&mut self) -> Option<Effect> {
        if !self.flow_control_negotiated {
            return None;
        }

        if !matches!(
            (self.state, self.is_client),
            (SessionState::Connected | SessionState::Draining, _)
                | (SessionState::Connecting, true)
        ) {
            return None;
        }

        if self.data_sent >= self.peer_max_data
            && !self.blocked_stream_ids.is_empty()
            && self
                .last_data_blocked_sent
                .is_none_or(|last| self.peer_max_data > last)
        {
            self.last_data_blocked_sent = Some(self.peer_max_data);

            return Some(Effect::SendH3Capsule {
                capsule: H3Capsule::DataBlocked {
                    max_data: self.peer_max_data,
                },
                end_stream: false,
                stream_id: self.id,
            });
        }

        None
    }

    fn send_streams_blocked(&mut self, is_unidirectional: bool) -> Option<Effect> {
        if !self.flow_control_negotiated {
            return None;
        }

        if !matches!(
            (self.state, self.is_client),
            (SessionState::Connected | SessionState::Draining, _)
                | (SessionState::Connecting, true)
        ) {
            return None;
        }

        let (opened, limit, is_blocked, last_streams_blocked_sent) = if is_unidirectional {
            (
                self.local_streams_uni_opened,
                self.peer_max_streams_uni,
                !self.blocked_create_stream_command_ids_uni.is_empty(),
                &mut self.last_streams_blocked_uni_sent,
            )
        } else {
            (
                self.local_streams_bidi_opened,
                self.peer_max_streams_bidi,
                !self.blocked_create_stream_command_ids_bidi.is_empty(),
                &mut self.last_streams_blocked_bidi_sent,
            )
        };

        if !is_blocked
            || opened < limit
            || last_streams_blocked_sent.is_some_and(|last| limit <= last)
        {
            return None;
        }

        *last_streams_blocked_sent = Some(limit);

        Some(Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional,
                max_streams: limit,
            },
            end_stream: false,
            stream_id: self.id,
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SessionParameters {
    pub(super) flow_control_negotiated: bool,
    pub(super) initial_max_data: u64,
    pub(super) initial_max_streams_bidi: u64,
    pub(super) initial_max_streams_uni: u64,
    pub(super) max_pending_datagrams: u64,
    pub(super) max_pending_streams: u64,
    pub(super) max_write_buffer_size: u64,
    pub(super) peer_max_data: u64,
    pub(super) peer_max_streams_bidi: u64,
    pub(super) peer_max_streams_uni: u64,
    pub(super) pending_datagram_ttl: Option<f64>,
    pub(super) receive_window: u64,
}

fn encode_exporter_context(session_id: SessionId, label: &str, context: &[u8]) -> Bytes {
    let label_length = u8::try_from(label.len()).unwrap_or(u8::MAX);
    let context_length = u8::try_from(context.len()).unwrap_or(u8::MAX);

    let mut buffer = BytesMut::with_capacity(8 + 1 + label.len() + 1 + context.len());
    buffer.put_u64(session_id);
    buffer.put_u8(label_length);
    buffer.put_slice(label.as_bytes());
    buffer.put_u8(context_length);
    buffer.put_slice(context);

    buffer.freeze()
}

#[cfg(test)]
mod tests;

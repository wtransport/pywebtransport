//! Connection state machine.

use std::borrow::Cow;
use std::collections::{BTreeSet, VecDeque};

use bytes::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use tracing::debug;

use crate::common::constants::{
    ERR_H3_MESSAGE_ERROR, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED, ERR_H3_REQUEST_REJECTED,
    ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_SESSION_STATE_ERROR, ERR_LIB_STREAM_STATE_ERROR,
    ERR_WT_BUFFERED_STREAM_REJECTED, ERR_WT_REQUIREMENTS_NOT_MET, ERR_WT_SESSION_GONE,
    H3_FIELD_STRING_SIZE_LIMIT, HTTP_STATUS_CODE_MISDIRECTED_REQUEST,
    HTTP_STATUS_CODE_NOT_IMPLEMENTED, HTTP_STATUS_CODE_OK, HTTP_STATUS_CODE_TOO_MANY_REQUESTS,
    WT_AVAILABLE_PROTOCOLS, WT_PROTOCOL, WT_UPGRADE_TOKEN,
};
use crate::common::types::{
    CommandId, ConnectionHandle, ConnectionState, ErrorCode, ErrorSource, Headers, SessionId,
    StreamId,
};
use crate::protocol::events::{CommandResult, Effect, ProtocolEvent};
use crate::protocol::h3::{H3Capsule, H3Settings};
use crate::protocol::session::{Session, SessionEvent, SessionParameters};
use crate::protocol::utils;

#[derive(Clone, Debug)]
pub(crate) struct ConnectionDiagnostics {
    pub(crate) close_code: Option<ErrorCode>,
    pub(crate) close_reason: Option<String>,
    pub(crate) closed_at: Option<f64>,
    pub(crate) connected_at: Option<f64>,
    pub(crate) connection_handle: ConnectionHandle,
    pub(crate) is_client: bool,
    pub(crate) local_goaway_sent: bool,
    pub(crate) peer_enable_connect_protocol: u64,
    pub(crate) peer_goaway_received: bool,
    pub(crate) peer_h3_datagram: u64,
    pub(crate) peer_initial_max_data: u64,
    pub(crate) peer_initial_max_streams_bidi: u64,
    pub(crate) peer_initial_max_streams_uni: u64,
    pub(crate) peer_max_datagram_frame_size_received: bool,
    pub(crate) peer_max_field_section_size: Option<u64>,
    pub(crate) peer_settings_received: bool,
    pub(crate) peer_wt_enabled: u64,
    pub(crate) state: ConnectionState,
}

#[derive(Clone, Debug)]
pub(crate) enum ConnectionEvent {
    Closed {
        error_code: ErrorCode,
        reason: Cow<'static, str>,
    },
    Established,
    MaxStreamsBidiUpdated,
    MaxStreamsUniUpdated,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct EarlyEventParameters {
    pub(crate) early_event_ttl: f64,
    pub(crate) max_connection_early_events: u64,
    pub(crate) max_session_early_events: u64,
}

pub(super) struct Connection {
    accepted_session_ids: FxHashSet<SessionId>,
    authority: Option<String>,
    blocked_create_session_command_ids: VecDeque<CommandId>,
    close_code: Option<ErrorCode>,
    close_reason: Option<String>,
    close_timeout: f64,
    closed_at: Option<f64>,
    closed_session_ids: BTreeSet<SessionId>,
    connected_at: Option<f64>,
    earliest_early_event_at: Option<f64>,
    early_event_buffer: FxHashMap<SessionId, Vec<(f64, ProtocolEvent)>>,
    early_event_count: usize,
    early_event_parameters: Option<EarlyEventParameters>,
    early_streams_bidi_closed: FxHashMap<SessionId, u64>,
    early_streams_uni_closed: FxHashMap<SessionId, u64>,
    handle: ConnectionHandle,
    initial_max_data: u64,
    initial_max_streams_bidi: u64,
    initial_max_streams_uni: u64,
    is_client: bool,
    local_goaway_sent: bool,
    max_pending_datagrams: u64,
    max_pending_streams: u64,
    max_sessions: u64,
    max_streams_bidi: u64,
    max_write_buffer_size: u64,
    peer_enable_connect_protocol: u64,
    peer_goaway_received: bool,
    peer_h3_datagram: u64,
    peer_initial_max_data: u64,
    peer_initial_max_streams_bidi: u64,
    peer_initial_max_streams_uni: u64,
    peer_max_datagram_frame_size_received: bool,
    peer_max_field_section_size: Option<u64>,
    peer_settings_received: bool,
    peer_wt_enabled: u64,
    pending_datagram_ttl: Option<f64>,
    pending_headers: VecDeque<(StreamId, Headers)>,
    session_receive_window: u64,
    session_requests: FxHashMap<CommandId, SessionRequest>,
    sessions: FxHashMap<SessionId, Session>,
    state: ConnectionState,
    stream_session_ids: FxHashMap<StreamId, SessionId>,
}

impl Connection {
    pub(super) fn new(
        handle: ConnectionHandle,
        authority: Option<String>,
        parameters: ConnectionParameters,
    ) -> Self {
        let is_client = authority.is_some();

        Self {
            accepted_session_ids: FxHashSet::default(),
            authority,
            blocked_create_session_command_ids: VecDeque::new(),
            close_code: None,
            close_reason: None,
            close_timeout: parameters.close_timeout,
            closed_at: None,
            closed_session_ids: BTreeSet::new(),
            connected_at: None,
            earliest_early_event_at: None,
            early_event_buffer: FxHashMap::default(),
            early_event_count: 0,
            early_event_parameters: parameters.early_event_parameters,
            early_streams_bidi_closed: FxHashMap::default(),
            early_streams_uni_closed: FxHashMap::default(),
            handle,
            initial_max_data: parameters.initial_max_data,
            initial_max_streams_bidi: parameters.initial_max_streams_bidi,
            initial_max_streams_uni: parameters.initial_max_streams_uni,
            is_client,
            local_goaway_sent: false,
            max_pending_datagrams: parameters.max_pending_datagrams,
            max_pending_streams: parameters.max_pending_streams,
            max_sessions: parameters.max_sessions,
            max_streams_bidi: parameters.max_streams_bidi,
            max_write_buffer_size: parameters.max_write_buffer_size,
            peer_enable_connect_protocol: 0,
            peer_goaway_received: false,
            peer_h3_datagram: 0,
            peer_initial_max_data: 0,
            peer_initial_max_streams_bidi: 0,
            peer_initial_max_streams_uni: 0,
            peer_max_datagram_frame_size_received: false,
            peer_max_field_section_size: None,
            peer_settings_received: false,
            peer_wt_enabled: 0,
            pending_datagram_ttl: parameters.pending_datagram_ttl,
            pending_headers: VecDeque::new(),
            session_receive_window: parameters.session_receive_window,
            session_requests: FxHashMap::default(),
            sessions: FxHashMap::default(),
            state: ConnectionState::Handshaking,
            stream_session_ids: FxHashMap::default(),
        }
    }

    pub(super) fn accept_session(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        headers: Headers,
        wt_protocol: Option<String>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let mut effects = session.accept(
                command_id,
                headers,
                wt_protocol,
                self.peer_max_field_section_size,
                now,
            );
            if session.is_accepted() {
                if self.local_goaway_sent {
                    effects.extend(session.drain(None));
                }
                if self.peer_goaway_received {
                    effects.extend(session.receive_goaway());
                }
            }
            return effects;
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn cancel_create_session_command(
        &mut self,
        command_id: CommandId,
        now: f64,
    ) -> Vec<Effect> {
        if !self
            .blocked_create_session_command_ids
            .contains(&command_id)
        {
            return Vec::new();
        }

        debug!(
            "wt_session create failed command_id={command_id} connection_handle={}",
            self.handle
        );
        self.blocked_create_session_command_ids
            .retain(|blocked_command_id| *blocked_command_id != command_id);
        self.session_requests.remove(&command_id);

        let mut effects = vec![Effect::FailUserCommand {
            command_id,
            error_code: None,
            reason: "wt_session create failed".into(),
            source: ErrorSource::Connection,
        }];
        effects.extend(self.close_if_no_sessions(now));

        effects
    }

    pub(super) fn cancel_create_stream_command(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.cancel_create_stream_command(command_id);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        Vec::new()
    }

    pub(super) fn close(
        &mut self,
        command_id: Option<CommandId>,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if matches!(
            self.state,
            ConnectionState::Closed | ConnectionState::Closing
        ) {
            if let Some(command_id) = command_id {
                effects.push(Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::None,
                });
            }
            return effects;
        }

        debug!(
            "wt_connection close actual={:?} connection_handle={} err={error_code}",
            self.state, self.handle
        );
        self.close_code = Some(error_code);
        self.close_reason = reason.clone().map(Cow::into_owned);
        self.closed_at = Some(now);
        self.state = ConnectionState::Closing;

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id)
                && !session.is_terminated()
            {
                effects.extend(session.abort(ERR_H3_REQUEST_CANCELLED, now));
                self.destroy_session(session_id);
            }
        }

        effects.extend(self.fail_session_requests("wt_connection close"));
        effects.push(Effect::CloseQuicConnection {
            error_code,
            reason,
            timeout: (!self.sessions.is_empty()).then_some(self.close_timeout),
        });

        if let Some(command_id) = command_id {
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
        }

        effects
    }

    pub(super) fn close_session(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let mut effects = session.close(command_id, error_code, reason, now);
            effects.extend(self.handle_session_terminated(session_id, now));
            return effects;
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        }]
    }

    pub(super) fn create_session(
        &mut self,
        command_id: CommandId,
        session_request: SessionRequest,
        now: f64,
    ) -> Vec<Effect> {
        let Some(ref authority) = self.authority else {
            debug!(
                "wt_connection validate failed command_id={command_id} connection_handle={}",
                self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            }];
        };

        if self.state != ConnectionState::Connected {
            debug!(
                "wt_connection validate failed actual={:?} command_id={command_id} connection_handle={} expected=connected",
                self.state, self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            }];
        }

        if self.peer_goaway_received {
            debug!(
                "wt_connection validate failed actual={} command_id={command_id} connection_handle={} expected=false",
                self.peer_goaway_received, self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            }];
        }

        let active_limit = if self.has_flow_control() {
            self.max_sessions
        } else {
            1
        };

        let current_total = (self
            .sessions
            .values()
            .filter(|session| !session.is_terminated())
            .count()
            + self.session_requests.len()) as u64;

        if current_total >= active_limit {
            debug!(
                "wt_session validate exceeded actual={current_total} command_id={command_id} connection_handle={} limit={active_limit}",
                self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_session validate exceeded".into(),
                source: ErrorSource::Connection,
            }];
        }

        if !utils::is_valid_path(session_request.path.as_bytes())
            || !Session::is_valid_user_headers(&session_request.headers, true)
        {
            debug!(
                "h3_headers validate invalid command_id={command_id} connection_handle={}",
                self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
                source: ErrorSource::Connection,
            }];
        }

        let mut request_headers: Headers = vec![
            (
                Bytes::from_static(b":method"),
                Bytes::from_static(b"CONNECT"),
            ),
            (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
            (
                Bytes::from_static(b":authority"),
                Bytes::from(authority.clone()),
            ),
            (
                Bytes::from_static(b":path"),
                Bytes::from(session_request.path.clone()),
            ),
            (
                Bytes::from_static(b":protocol"),
                Bytes::from_static(WT_UPGRADE_TOKEN),
            ),
        ];
        request_headers.extend_from_slice(&session_request.headers);

        if let Some(ref wt_available_protocols) = session_request.wt_available_protocols {
            match utils::encode_wt_protocol_list(wt_available_protocols) {
                Err(e) => {
                    debug!(
                        "wt_available_protocols encode failed command_id={command_id} connection_handle={} err={e:?}",
                        self.handle
                    );
                    return vec![Effect::FailUserCommand {
                        command_id,
                        error_code: None,
                        reason: "wt_available_protocols encode failed".into(),
                        source: ErrorSource::Connection,
                    }];
                }
                Ok(encoded) => {
                    request_headers.push((Bytes::from_static(WT_AVAILABLE_PROTOCOLS), encoded));
                }
            }
        }

        if request_headers.iter().any(|(key, value)| {
            key.len() > H3_FIELD_STRING_SIZE_LIMIT || value.len() > H3_FIELD_STRING_SIZE_LIMIT
        }) {
            debug!(
                "h3_headers validate exceeded command_id={command_id} connection_handle={} expected=h3_field_string_size_limit",
                self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
                source: ErrorSource::Connection,
            }];
        }

        let field_section_size: u64 = request_headers
            .iter()
            .map(|(key, value)| utils::field_size(key, value))
            .sum();

        if let Some(peer_max_field_section_size) = self.peer_max_field_section_size
            && field_section_size > peer_max_field_section_size
        {
            debug!(
                "h3_field_section validate exceeded actual={field_section_size} command_id={command_id} connection_handle={} limit={peer_max_field_section_size}",
                self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
                source: ErrorSource::Connection,
            }];
        }

        let mut effects = self.prune_terminated_session(now);

        self.session_requests.insert(
            command_id,
            SessionRequest {
                headers: request_headers,
                ..session_request
            },
        );

        effects.push(Effect::CreateH3RequestStream { command_id });

        effects
    }

    pub(super) fn create_stream(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.create_stream(command_id, is_unidirectional);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn drain(&mut self, command_id: CommandId, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.state != ConnectionState::Connected {
            debug!(
                "wt_connection validate failed actual={:?} command_id={command_id} connection_handle={} expected=connected",
                self.state, self.handle
            );
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            });
            return effects;
        }

        if !self.local_goaway_sent {
            debug!(
                "wt_connection drain actual=false command_id={command_id} connection_handle={}",
                self.handle
            );
            self.local_goaway_sent = true;

            effects.push(Effect::SendH3Goaway);

            let mut buffered_session_ids: Vec<SessionId> =
                self.early_event_buffer.keys().copied().collect();
            buffered_session_ids.sort_unstable();

            for session_id in buffered_session_ids {
                effects.extend(self.replay_early_events(session_id, now));
            }
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.drain(None));
            }
        }

        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn drain_session(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.drain(Some(command_id));
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn get_diagnostics(&self, command_id: CommandId) -> Vec<Effect> {
        let diagnostics = ConnectionDiagnostics {
            close_code: self.close_code,
            close_reason: self.close_reason.clone(),
            closed_at: self.closed_at,
            connected_at: self.connected_at,
            connection_handle: self.handle,
            is_client: self.is_client,
            local_goaway_sent: self.local_goaway_sent,
            peer_enable_connect_protocol: self.peer_enable_connect_protocol,
            peer_goaway_received: self.peer_goaway_received,
            peer_h3_datagram: self.peer_h3_datagram,
            peer_initial_max_data: self.peer_initial_max_data,
            peer_initial_max_streams_bidi: self.peer_initial_max_streams_bidi,
            peer_initial_max_streams_uni: self.peer_initial_max_streams_uni,
            peer_max_datagram_frame_size_received: self.peer_max_datagram_frame_size_received,
            peer_max_field_section_size: self.peer_max_field_section_size,
            peer_settings_received: self.peer_settings_received,
            peer_wt_enabled: self.peer_wt_enabled,
            state: self.state,
        };

        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::ConnectionDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn get_keying_material(
        &self,
        session_id: SessionId,
        command_id: CommandId,
        label: &str,
        context: &[u8],
        length: u32,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_keying_material(command_id, label, context, length);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn get_max_datagram_size(
        &self,
        session_id: SessionId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_max_datagram_size(command_id);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn get_peer_certificates(&self, command_id: CommandId) -> Vec<Effect> {
        if !matches!(
            self.state,
            ConnectionState::Connected | ConnectionState::Connecting
        ) {
            debug!(
                "wt_connection validate failed actual={:?} command_id={command_id} connection_handle={}",
                self.state, self.handle
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            }];
        }

        vec![Effect::GetTlsPeerCertificates { command_id }]
    }

    pub(super) fn get_session_diagnostics(
        &self,
        session_id: SessionId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_diagnostics(command_id);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn get_stream_diagnostics(
        &self,
        stream_id: StreamId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get(&session_id)
        {
            return session.get_stream_diagnostics(stream_id, command_id);
        }
        debug!(
            "wt_stream resolve failed command_id={command_id} connection_handle={} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
            source: ErrorSource::Stream,
        }]
    }

    pub(super) fn handle_closed(
        &mut self,
        error_code: ErrorCode,
        reason: Cow<'static, str>,
        now: f64,
    ) -> Vec<Effect> {
        if self.state == ConnectionState::Closed {
            return Vec::new();
        }

        let previous_state = self.state;

        if self.state != ConnectionState::Closing {
            self.close_code = Some(error_code);
            self.close_reason = Some(reason.clone().into_owned());
            self.closed_at = Some(now);
        }
        self.state = ConnectionState::Closed;

        let mut effects = Vec::new();

        if previous_state == ConnectionState::Closing {
            debug!(
                "wt_connection close actual={:?} connection_handle={} err={error_code}",
                previous_state, self.handle
            );
        } else {
            debug!(
                "wt_connection abort actual={:?} connection_handle={} err={error_code}",
                previous_state, self.handle
            );
        }

        self.pending_headers.clear();

        let mut buffered_session_ids: Vec<SessionId> =
            self.early_event_buffer.keys().copied().collect();
        buffered_session_ids.sort_unstable();

        for session_id in buffered_session_ids {
            effects.extend(self.replay_early_events(session_id, now));
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.handle_request_stream_closed(Some(error_code), now));
                self.destroy_session(session_id);
            }
        }

        effects.push(Effect::EmitConnectionEvent {
            connection_handle: self.handle,
            event: ConnectionEvent::Closed { error_code, reason },
        });
        effects.extend(self.fail_session_requests("wt_connection abort"));

        effects
    }

    pub(super) fn handle_established(
        &mut self,
        max_datagram_frame_size_received: bool,
        now: f64,
    ) -> Vec<Effect> {
        if self.state != ConnectionState::Handshaking {
            debug!(
                "wt_connection validate failed actual={:?} connection_handle={} expected=handshaking",
                self.state, self.handle
            );
            return Vec::new();
        }

        self.peer_max_datagram_frame_size_received = max_datagram_frame_size_received;
        self.state = ConnectionState::Connecting;

        if self.peer_settings_received {
            return self.open(now);
        }

        Vec::new()
    }

    pub(super) fn handle_request_stream_blocked(
        &mut self,
        command_id: CommandId,
        now: f64,
    ) -> Vec<Effect> {
        if self.peer_goaway_received {
            debug!(
                "wt_connection validate failed actual={} command_id={command_id} connection_handle={} expected=false",
                self.peer_goaway_received, self.handle
            );
            self.session_requests.remove(&command_id);

            let mut effects = vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            }];
            effects.extend(self.close_if_no_sessions(now));

            return effects;
        }

        self.blocked_create_session_command_ids
            .push_back(command_id);

        Vec::new()
    }

    pub(super) fn handle_request_stream_closed(
        &mut self,
        stream_id: StreamId,
        error_code: Option<ErrorCode>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let mut effects = session.handle_request_stream_closed(error_code, now);
            effects.extend(self.handle_session_terminated(stream_id, now));
            return effects;
        }
        self.replay_early_events(stream_id, now)
    }

    pub(super) fn handle_request_stream_created(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
    ) -> Vec<Effect> {
        let Some(session_request) = self.session_requests.remove(&command_id) else {
            return Vec::new();
        };

        let mut effects = vec![Effect::SendH3Headers {
            end_stream: false,
            headers: session_request.headers.clone(),
            stream_id,
        }];

        let mut session = Session::new(
            stream_id,
            session_request.path.clone(),
            session_request.headers.clone(),
            session_request.wt_available_protocols.clone(),
            self.is_client,
            SessionParameters {
                flow_control_negotiated: self.has_flow_control(),
                initial_max_data: self.initial_max_data,
                initial_max_streams_bidi: self.initial_max_streams_bidi,
                initial_max_streams_uni: self.initial_max_streams_uni,
                max_pending_datagrams: self.max_pending_datagrams,
                max_pending_streams: self.max_pending_streams,
                max_write_buffer_size: self.max_write_buffer_size,
                peer_max_data: self.peer_initial_max_data,
                peer_max_streams_bidi: self.peer_initial_max_streams_bidi,
                peer_max_streams_uni: self.peer_initial_max_streams_uni,
                pending_datagram_ttl: self.pending_datagram_ttl,
                receive_window: self.session_receive_window,
            },
            session_request.created_at,
        );
        effects.extend(session.handle_request_stream_created());
        self.sessions.insert(stream_id, session);

        effects.push(Effect::EmitSessionEvent {
            event: SessionEvent::Pending {
                headers: session_request.headers,
                path: session_request.path,
                wt_available_protocols: session_request.wt_available_protocols,
            },
            session_id: stream_id,
        });
        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::SessionId(stream_id),
        });

        effects
    }

    pub(super) fn handle_request_stream_rejected(
        &mut self,
        stream_id: StreamId,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let mut effects = session.handle_request_stream_rejected(now);
            effects.extend(self.handle_session_terminated(stream_id, now));
            return effects;
        }
        Vec::new()
    }

    pub(super) fn handle_stream_blocked(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.handle_stream_blocked(command_id, is_unidirectional);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn handle_stream_created(
        &mut self,
        session_id: SessionId,
        stream_id: StreamId,
        command_id: CommandId,
        is_unidirectional: bool,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let effects =
                session.handle_stream_created(stream_id, command_id, is_unidirectional, now);
            if session.has_stream(stream_id) {
                self.stream_session_ids.insert(stream_id, session_id);
            }
            return effects;
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id} stream_id={stream_id}",
            self.handle
        );
        let mut effects = vec![Effect::ResetQuicStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id,
        }];
        if !is_unidirectional {
            effects.push(Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id,
            });
        }
        effects.push(Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        });

        effects
    }

    pub(super) fn handle_stream_data_acknowledged(&mut self, stream_id: StreamId) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.handle_stream_data_acknowledged(stream_id);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        Vec::new()
    }

    pub(super) fn handle_stream_data_sent(&mut self, stream_id: StreamId) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.handle_stream_data_sent(stream_id);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        Vec::new()
    }

    pub(super) fn has_stream(&self, stream_id: StreamId) -> bool {
        self.stream_session_ids.contains_key(&stream_id)
    }

    pub(super) fn is_client(&self) -> bool {
        self.is_client
    }

    pub(super) fn is_connected(&self) -> bool {
        self.state == ConnectionState::Connected
    }

    pub(super) fn is_pre_connected(&self) -> bool {
        matches!(
            self.state,
            ConnectionState::Connecting | ConnectionState::Handshaking
        )
    }

    pub(super) fn prune_early_events(&mut self, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        let Some(early_event_parameters) = self.early_event_parameters else {
            return effects;
        };

        if self
            .earliest_early_event_at
            .is_none_or(|timestamp| now - timestamp < early_event_parameters.early_event_ttl)
        {
            return effects;
        }

        let mut session_ids: Vec<SessionId> = self.early_event_buffer.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(events) = self.early_event_buffer.remove(&session_id) {
                let mut valid_events = Vec::new();

                for (timestamp, event) in events {
                    if now - timestamp < early_event_parameters.early_event_ttl {
                        valid_events.push((timestamp, event));
                    } else {
                        self.early_event_count -= 1;

                        if let ProtocolEvent::H3WebTransportStreamReceived { stream_id, .. } = event
                        {
                            debug!(
                                "wt_stream abort connection_handle={} stream_id={stream_id}",
                                self.handle
                            );
                            self.handle_early_stream_closed(session_id, stream_id);

                            if utils::is_unidirectional_stream(stream_id) {
                                effects.push(Effect::StopQuicStream {
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                    stream_id,
                                });
                            } else {
                                effects.push(Effect::ResetQuicStream {
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                    stream_id,
                                });
                                effects.push(Effect::StopQuicStream {
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                    stream_id,
                                });
                            }
                        }
                    }
                }

                if !valid_events.is_empty() {
                    self.early_event_buffer.insert(session_id, valid_events);
                }
            }
        }

        self.earliest_early_event_at = self
            .early_event_buffer
            .values()
            .filter_map(|session_buffer| session_buffer.first())
            .map(|(timestamp, _)| *timestamp)
            .reduce(f64::min);

        effects
    }

    pub(super) fn read_datagram(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.read_datagram(command_id, now);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn read_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        max_size: u64,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.read_stream(stream_id, command_id, max_size);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed command_id={command_id} connection_handle={} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
            source: ErrorSource::Stream,
        }]
    }

    pub(super) fn receive_capsule(
        &mut self,
        stream_id: StreamId,
        capsule: H3Capsule,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let mut effects = session.receive_capsule(capsule, now);
            effects.extend(self.handle_session_terminated(stream_id, now));
            return effects;
        }

        Vec::new()
    }

    pub(super) fn receive_datagram(
        &mut self,
        session_id: SessionId,
        data: Bytes,
        now: f64,
        received_at: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.receive_datagram(data, now, received_at);
        }

        let Some(early_event_parameters) = self
            .early_event_parameters
            .filter(|_| !self.local_goaway_sent && !self.closed_session_ids.contains(&session_id))
        else {
            debug!(
                "wt_session resolve failed connection_handle={} session_id={session_id}",
                self.handle
            );
            return Vec::new();
        };

        let event = ProtocolEvent::H3DatagramReceived { data, session_id };

        let effects = self.prune_early_events(now);

        self.buffer_early_event(session_id, event, early_event_parameters, now);

        effects
    }

    pub(super) fn receive_goaway(&mut self, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        self.peer_goaway_received = true;

        while let Some(command_id) = self.blocked_create_session_command_ids.pop_front() {
            debug!(
                "wt_connection validate failed actual={} command_id={command_id} connection_handle={} expected=false",
                self.peer_goaway_received, self.handle
            );
            self.session_requests.remove(&command_id);
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
                source: ErrorSource::Connection,
            });
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.receive_goaway());
            }
        }

        effects.extend(self.close_if_no_sessions(now));

        effects
    }

    pub(super) fn receive_headers(
        &mut self,
        stream_id: StreamId,
        headers: Headers,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.is_client {
            if let Some(session) = self.sessions.get_mut(&stream_id) {
                let status_code = headers
                    .iter()
                    .find(|(key, _)| key == b":status".as_slice())
                    .map(|(_, value)| value)
                    .and_then(|status| str::from_utf8(status).ok())
                    .and_then(|status| status.parse::<u16>().ok());

                if let Some(status_code) = status_code
                    && (200..300).contains(&status_code)
                {
                    let wt_protocol = utils::combine_header(&headers, WT_PROTOCOL)
                        .and_then(|value| utils::parse_wt_protocol_string(&value));

                    effects.extend(session.receive_acceptance(
                        headers,
                        wt_protocol,
                        status_code,
                        now,
                    ));
                } else {
                    debug!(
                        "wt_session validate failed actual={status_code:?} connection_handle={} expected=successful stream_id={stream_id}",
                        self.handle
                    );
                    effects.extend(session.receive_rejection(headers, status_code, now));
                }

                if session.is_accepted() {
                    if self.local_goaway_sent {
                        effects.extend(session.drain(None));
                    }
                    if self.peer_goaway_received {
                        effects.extend(session.receive_goaway());
                    }
                }
                effects.extend(self.handle_session_terminated(stream_id, now));
            }
        } else {
            if self.is_pre_connected() {
                self.pending_headers.push_back((stream_id, headers));
                return effects;
            }

            if let Some(peer_max_field_section_size) = self.peer_max_field_section_size
                && utils::field_size(b":status", HTTP_STATUS_CODE_OK.to_string().as_bytes())
                    > peer_max_field_section_size
            {
                debug!(
                    "h3_field_section validate exceeded connection_handle={} limit={peer_max_field_section_size} stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::ResetH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            if self.state != ConnectionState::Connected {
                debug!(
                    "wt_connection validate failed actual={:?} connection_handle={} expected=connected stream_id={stream_id}",
                    self.state, self.handle
                );
                effects.push(Effect::ResetH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let is_connect_method = headers
                .iter()
                .find(|(key, _)| key == b":method".as_slice())
                .map(|(_, value)| value)
                .is_some_and(|method| method == b"CONNECT".as_slice());
            let is_webtransport_upgrade = headers
                .iter()
                .find(|(key, _)| key == b":protocol".as_slice())
                .map(|(_, value)| value)
                .is_some_and(|protocol| protocol.eq_ignore_ascii_case(WT_UPGRADE_TOKEN));

            if !is_connect_method || !is_webtransport_upgrade {
                debug!(
                    "wt_session validate invalid connection_handle={} stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::SendH3Headers {
                    end_stream: true,
                    headers: vec![(
                        Bytes::from_static(b":status"),
                        Bytes::from(HTTP_STATUS_CODE_NOT_IMPLEMENTED.to_string()),
                    )],
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_NO_ERROR,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            if !self.is_webtransport_capable() {
                debug!(
                    "wt_session validate failed connection_handle={} stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::ResetH3RequestStream {
                    error_code: ERR_H3_MESSAGE_ERROR,
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_MESSAGE_ERROR,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let is_https_scheme = headers
                .iter()
                .find(|(key, _)| key == b":scheme".as_slice())
                .map(|(_, value)| value)
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"https"));

            if !is_https_scheme {
                debug!(
                    "wt_session validate invalid connection_handle={} expected=https stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::SendH3Headers {
                    end_stream: true,
                    headers: vec![(
                        Bytes::from_static(b":status"),
                        Bytes::from(HTTP_STATUS_CODE_MISDIRECTED_REQUEST.to_string()),
                    )],
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_NO_ERROR,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let current_total = self
                .sessions
                .values()
                .filter(|session| !session.is_terminated())
                .count() as u64;

            if !self.has_flow_control() && current_total >= 1 {
                debug!(
                    "wt_session validate exceeded actual={current_total} connection_handle={} limit=1 stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::ResetH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            if current_total >= self.max_sessions {
                debug!(
                    "wt_session validate exceeded actual={current_total} connection_handle={} limit={} stream_id={stream_id}",
                    self.handle, self.max_sessions
                );
                effects.push(Effect::SendH3Headers {
                    end_stream: true,
                    headers: vec![(
                        Bytes::from_static(b":status"),
                        Bytes::from(HTTP_STATUS_CODE_TOO_MANY_REQUESTS.to_string()),
                    )],
                    stream_id,
                });
                effects.push(Effect::StopH3RequestStream {
                    error_code: ERR_H3_NO_ERROR,
                    stream_id,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            effects.extend(self.prune_terminated_session(now));

            let path = headers
                .iter()
                .find(|(key, _)| key == b":path".as_slice())
                .map(|(_, value)| value)
                .and_then(|path| str::from_utf8(path).ok())
                .unwrap_or("/")
                .to_owned();

            let wt_available_protocols = utils::combine_header(&headers, WT_AVAILABLE_PROTOCOLS)
                .and_then(|value| utils::parse_wt_protocol_list(&value));

            let session = Session::new(
                stream_id,
                path.clone(),
                headers.clone(),
                wt_available_protocols.clone(),
                self.is_client,
                SessionParameters {
                    flow_control_negotiated: self.has_flow_control(),
                    initial_max_data: self.initial_max_data,
                    initial_max_streams_bidi: self.initial_max_streams_bidi,
                    initial_max_streams_uni: self.initial_max_streams_uni,
                    max_pending_datagrams: self.max_pending_datagrams,
                    max_pending_streams: self.max_pending_streams,
                    max_write_buffer_size: self.max_write_buffer_size,
                    peer_max_data: self.peer_initial_max_data,
                    peer_max_streams_bidi: self.peer_initial_max_streams_bidi,
                    peer_max_streams_uni: self.peer_initial_max_streams_uni,
                    pending_datagram_ttl: self.pending_datagram_ttl,
                    receive_window: self.session_receive_window,
                },
                now,
            );
            self.sessions.insert(stream_id, session);

            effects.push(Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived {
                    headers,
                    path,
                    wt_available_protocols,
                },
                session_id: stream_id,
            });

            effects.extend(self.replay_early_events(stream_id, now));
        }

        effects
    }

    pub(super) fn receive_max_streams(&mut self, is_unidirectional: bool) -> Vec<Effect> {
        if !matches!(
            self.state,
            ConnectionState::Connected | ConnectionState::Connecting
        ) {
            return Vec::new();
        }

        let event = if is_unidirectional {
            ConnectionEvent::MaxStreamsUniUpdated
        } else {
            ConnectionEvent::MaxStreamsBidiUpdated
        };

        let mut effects = vec![Effect::EmitConnectionEvent {
            connection_handle: self.handle,
            event,
        }];

        if !is_unidirectional {
            while let Some(command_id) = self.blocked_create_session_command_ids.pop_front() {
                if self.session_requests.contains_key(&command_id) {
                    effects.push(Effect::CreateH3RequestStream { command_id });
                }
            }
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.flush_blocked_create_stream_commands(is_unidirectional));
            }
        }

        effects
    }

    pub(super) fn receive_reset_stream(
        &mut self,
        stream_id: StreamId,
        error_code: ErrorCode,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.receive_reset_stream(stream_id, error_code, now);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let mut effects = session.receive_reset_stream(stream_id, error_code, now);
            effects.extend(self.handle_session_terminated(stream_id, now));
            return effects;
        }
        Vec::new()
    }

    pub(super) fn receive_settings(&mut self, settings: &H3Settings, now: f64) -> Vec<Effect> {
        self.peer_settings_received = true;

        if let Some(peer_enable_connect_protocol) = settings.enable_connect_protocol {
            self.peer_enable_connect_protocol = peer_enable_connect_protocol;
        }
        if let Some(peer_h3_datagram) = settings.h3_datagram {
            self.peer_h3_datagram = peer_h3_datagram;
        }
        if let Some(peer_initial_max_data) = settings.wt_initial_max_data {
            self.peer_initial_max_data = peer_initial_max_data;
        }
        if let Some(peer_initial_max_streams_bidi) = settings.wt_initial_max_streams_bidi {
            self.peer_initial_max_streams_bidi = peer_initial_max_streams_bidi;
        }
        if let Some(peer_initial_max_streams_uni) = settings.wt_initial_max_streams_uni {
            self.peer_initial_max_streams_uni = peer_initial_max_streams_uni;
        }
        self.peer_max_field_section_size = settings.max_field_section_size;
        if let Some(peer_wt_enabled) = settings.wt_enabled {
            self.peer_wt_enabled = peer_wt_enabled;
        }

        if self.state == ConnectionState::Connecting {
            return self.open(now);
        }

        Vec::new()
    }

    pub(super) fn receive_stop_sending(
        &mut self,
        stream_id: StreamId,
        error_code: ErrorCode,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.receive_stop_sending(stream_id, error_code, now);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let mut effects = session.receive_stop_sending(stream_id, error_code, now);
            effects.extend(self.handle_session_terminated(stream_id, now));
            return effects;
        }
        if let Some(index) = self
            .pending_headers
            .iter()
            .position(|(pending_stream_id, _)| *pending_stream_id == stream_id)
        {
            debug!(
                "h3_request_stream reject connection_handle={} stream_id={stream_id}",
                self.handle
            );
            self.pending_headers.remove(index);

            let mut effects = vec![
                Effect::ResetH3RequestStream {
                    error_code,
                    stream_id,
                },
                Effect::StopH3RequestStream {
                    error_code: ERR_H3_REQUEST_REJECTED,
                    stream_id,
                },
            ];
            effects.extend(self.replay_early_events(stream_id, now));
            return effects;
        }
        Vec::new()
    }

    pub(super) fn receive_stream(
        &mut self,
        session_id: SessionId,
        stream_id: StreamId,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let mut effects = session.receive_stream(stream_id, now);
            if session.has_stream(stream_id) {
                self.stream_session_ids.insert(stream_id, session_id);
            }
            effects.extend(self.handle_session_terminated(session_id, now));
            return effects;
        }

        let (mut effects, error_code) = if let Some(early_event_parameters) = self
            .early_event_parameters
            .filter(|_| !self.local_goaway_sent && !self.closed_session_ids.contains(&session_id))
        {
            let event = ProtocolEvent::H3WebTransportStreamReceived {
                session_id,
                stream_id,
            };

            let effects = self.prune_early_events(now);

            if self.buffer_early_event(session_id, event, early_event_parameters, now) {
                return effects;
            }

            self.handle_early_stream_closed(session_id, stream_id);

            (effects, ERR_WT_BUFFERED_STREAM_REJECTED)
        } else {
            debug!(
                "wt_session resolve failed connection_handle={} session_id={session_id} stream_id={stream_id}",
                self.handle
            );
            let error_code = if self.accepted_session_ids.contains(&session_id) {
                ERR_WT_SESSION_GONE
            } else {
                ERR_WT_BUFFERED_STREAM_REJECTED
            };
            (Vec::new(), error_code)
        };

        debug!(
            "wt_stream abort connection_handle={} stream_id={stream_id}",
            self.handle
        );
        if utils::is_unidirectional_stream(stream_id) {
            effects.push(Effect::StopQuicStream {
                error_code,
                stream_id,
            });
        } else {
            effects.push(Effect::ResetQuicStream {
                error_code,
                stream_id,
            });
            effects.push(Effect::StopQuicStream {
                error_code,
                stream_id,
            });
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
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let mut effects = session.receive_stream_data(stream_id, data, stream_ended, now);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            effects.extend(self.handle_session_terminated(session_id, now));
            return effects;
        }
        Vec::new()
    }

    pub(super) fn reject_session(
        &mut self,
        session_id: SessionId,
        command_id: CommandId,
        headers: Headers,
        status_code: u16,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let mut effects = session.reject(
                command_id,
                headers,
                status_code,
                self.peer_max_field_section_size,
                now,
            );
            effects.extend(self.handle_session_terminated(session_id, now));
            return effects;
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn reset_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.reset_stream(stream_id, command_id, error_code);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed command_id={command_id} connection_handle={} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        }]
    }

    pub(super) fn send_datagram(
        &self,
        session_id: SessionId,
        command_id: CommandId,
        data: Bytes,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.send_datagram(command_id, data);
        }
        debug!(
            "wt_session resolve failed command_id={command_id} connection_handle={} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
            source: ErrorSource::Session,
        }]
    }

    pub(super) fn stop_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.stop_stream(stream_id, command_id, error_code);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed command_id={command_id} connection_handle={} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        }]
    }

    pub(super) fn write_stream(
        &mut self,
        stream_id: StreamId,
        command_id: CommandId,
        data: Bytes,
        end_stream: bool,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.write_stream(stream_id, command_id, data, end_stream);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed command_id={command_id} connection_handle={} stream_id={stream_id}",
            self.handle
        );
        if data.is_empty() && end_stream {
            return vec![Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            }];
        }
        vec![Effect::FailUserCommand {
            command_id,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
            source: ErrorSource::Stream,
        }]
    }

    fn buffer_early_event(
        &mut self,
        session_id: SessionId,
        event: ProtocolEvent,
        early_event_parameters: EarlyEventParameters,
        now: f64,
    ) -> bool {
        if (self.early_event_count as u64) >= early_event_parameters.max_connection_early_events {
            debug!(
                "wt_connection validate exceeded actual={} connection_handle={} expected=max_connection_early_events",
                self.early_event_count, self.handle
            );
            return false;
        }

        let session_buffer = self.early_event_buffer.entry(session_id).or_default();

        if (session_buffer.len() as u64) >= early_event_parameters.max_session_early_events {
            debug!(
                "wt_session validate exceeded actual={} connection_handle={} expected=max_session_early_events session_id={session_id}",
                session_buffer.len(),
                self.handle
            );
            return false;
        }

        session_buffer.push((now, event));
        self.early_event_count += 1;
        self.earliest_early_event_at.get_or_insert(now);

        true
    }

    fn close_if_no_sessions(&mut self, now: f64) -> Vec<Effect> {
        if !self.is_client
            || !self.session_requests.is_empty()
            || self
                .sessions
                .values()
                .any(|session| !session.is_terminated())
        {
            return Vec::new();
        }

        self.close(None, ERR_H3_NO_ERROR, None, now)
    }

    fn destroy_session(&mut self, session_id: SessionId) {
        debug!(
            "wt_session destroy connection_handle={} session_id={session_id}",
            self.handle
        );
        let is_accepted = self
            .sessions
            .remove(&session_id)
            .is_some_and(|session| session.is_accepted());
        self.stream_session_ids
            .retain(|_, stream_session_id| *stream_session_id != session_id);
        self.handle_session_closed(session_id, is_accepted);
    }

    fn fail_session_requests(&mut self, reason: &'static str) -> Vec<Effect> {
        let mut effects = Vec::new();

        let mut command_ids: Vec<CommandId> = self
            .session_requests
            .drain()
            .map(|(command_id, _)| command_id)
            .collect();
        command_ids.sort_unstable();

        self.blocked_create_session_command_ids.clear();

        for command_id in command_ids {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: reason.into(),
                source: ErrorSource::Connection,
            });
        }

        effects
    }

    fn handle_early_stream_closed(&mut self, session_id: SessionId, stream_id: StreamId) {
        let early_streams_closed = if utils::is_unidirectional_stream(stream_id) {
            &mut self.early_streams_uni_closed
        } else {
            &mut self.early_streams_bidi_closed
        };

        if !early_streams_closed.contains_key(&session_id)
            && (early_streams_closed.len() as u64) >= self.max_streams_bidi
        {
            debug!(
                "wt_connection validate exceeded actual={} connection_handle={} expected=max_streams_bidi",
                early_streams_closed.len(),
                self.handle
            );
            return;
        }

        *early_streams_closed.entry(session_id).or_default() += 1;
    }

    fn handle_session_closed(&mut self, session_id: SessionId, is_accepted: bool) {
        self.closed_session_ids.insert(session_id);
        if is_accepted {
            self.accepted_session_ids.insert(session_id);
        }

        let closed_session_count = self.closed_session_ids.len() as u64;

        if closed_session_count > self.max_streams_bidi
            && let Some(evicted_session_id) = self.closed_session_ids.pop_first()
        {
            debug!(
                "wt_connection validate exceeded actual={closed_session_count} connection_handle={} expected=max_streams_bidi session_id={evicted_session_id}",
                self.handle
            );
            self.accepted_session_ids.remove(&evicted_session_id);
        }
    }

    fn handle_session_terminated(&mut self, session_id: SessionId, now: f64) -> Vec<Effect> {
        let Some(session) = self.sessions.get(&session_id) else {
            return Vec::new();
        };

        if !session.is_terminated() {
            return Vec::new();
        }

        if session.is_closed() {
            self.destroy_session(session_id);
        }

        if self.state == ConnectionState::Closing {
            if self.sessions.is_empty()
                && let Some(error_code) = self.close_code
            {
                return vec![Effect::CloseQuicConnection {
                    error_code,
                    reason: self.close_reason.clone().map(Cow::Owned),
                    timeout: None,
                }];
            }
            return Vec::new();
        }

        self.close_if_no_sessions(now)
    }

    fn has_flow_control(&self) -> bool {
        let local_intent = self.initial_max_data > 0
            || self.initial_max_streams_bidi > 0
            || self.initial_max_streams_uni > 0;
        let peer_intent = self.peer_initial_max_data > 0
            || self.peer_initial_max_streams_bidi > 0
            || self.peer_initial_max_streams_uni > 0;

        local_intent && peer_intent
    }

    fn is_webtransport_capable(&self) -> bool {
        self.peer_h3_datagram == 1
            && self.peer_max_datagram_frame_size_received
            && (!self.is_client
                || (self.peer_enable_connect_protocol == 1 && self.peer_wt_enabled == 1))
    }

    fn open(&mut self, now: f64) -> Vec<Effect> {
        if self.is_client && !self.is_webtransport_capable() {
            debug!(
                "wt_connection validate failed connection_handle={}",
                self.handle
            );
            return self.close(
                None,
                ERR_WT_REQUIREMENTS_NOT_MET,
                Some("wt_connection validate failed".into()),
                now,
            );
        }

        debug!(
            "wt_connection open actual={:?} connection_handle={}",
            self.state, self.handle
        );
        self.connected_at = Some(now);
        self.state = ConnectionState::Connected;

        let mut effects = vec![Effect::EmitConnectionEvent {
            connection_handle: self.handle,
            event: ConnectionEvent::Established,
        }];

        while let Some((stream_id, headers)) = self.pending_headers.pop_front() {
            effects.extend(self.receive_headers(stream_id, headers, now));
        }

        effects
    }

    fn prune_terminated_session(&mut self, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        let current_total = (self.sessions.len() + self.session_requests.len()) as u64;

        if current_total >= self.max_sessions
            && let Some(session_id) = self
                .sessions
                .iter()
                .filter(|(_, session)| session.is_terminated())
                .map(|(&session_id, _)| session_id)
                .min()
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            debug!(
                "wt_connection validate exceeded actual={current_total} connection_handle={} limit={} session_id={session_id}",
                self.handle, self.max_sessions
            );
            effects.extend(session.stop_connect_stream(now));
            self.destroy_session(session_id);
        }

        effects
    }

    fn replay_early_events(&mut self, session_id: SessionId, now: f64) -> Vec<Effect> {
        let mut effects = self.prune_early_events(now);

        let streams_bidi = self
            .early_streams_bidi_closed
            .remove(&session_id)
            .unwrap_or_default();
        let streams_uni = self
            .early_streams_uni_closed
            .remove(&session_id)
            .unwrap_or_default();

        if let Some(session) = self.sessions.get_mut(&session_id) {
            effects.extend(session.receive_closed_streams(streams_bidi, streams_uni, now));
            effects.extend(self.handle_session_terminated(session_id, now));
        } else {
            self.handle_session_closed(session_id, false);
        }

        let Some(events) = self.early_event_buffer.remove(&session_id) else {
            return effects;
        };
        self.early_event_count -= events.len();
        self.earliest_early_event_at = self
            .early_event_buffer
            .values()
            .filter_map(|session_buffer| session_buffer.first())
            .map(|(timestamp, _)| *timestamp)
            .reduce(f64::min);

        for (timestamp, event) in events {
            match event {
                ProtocolEvent::H3DatagramReceived { data, session_id }
                    if self.sessions.contains_key(&session_id) =>
                {
                    effects.extend(self.receive_datagram(session_id, data, now, timestamp));
                }
                ProtocolEvent::H3WebTransportStreamReceived {
                    session_id,
                    stream_id,
                } => {
                    if self.sessions.contains_key(&session_id) {
                        effects.extend(self.receive_stream(session_id, stream_id, now));
                    } else {
                        debug!(
                            "wt_stream abort connection_handle={} stream_id={stream_id}",
                            self.handle
                        );
                        if utils::is_unidirectional_stream(stream_id) {
                            effects.push(Effect::StopQuicStream {
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                stream_id,
                            });
                        } else {
                            effects.push(Effect::ResetQuicStream {
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                stream_id,
                            });
                            effects.push(Effect::StopQuicStream {
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                stream_id,
                            });
                        }
                    }
                }
                _ => {}
            }
        }

        effects
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ConnectionParameters {
    pub(super) close_timeout: f64,
    pub(super) early_event_parameters: Option<EarlyEventParameters>,
    pub(super) initial_max_data: u64,
    pub(super) initial_max_streams_bidi: u64,
    pub(super) initial_max_streams_uni: u64,
    pub(super) max_pending_datagrams: u64,
    pub(super) max_pending_streams: u64,
    pub(super) max_sessions: u64,
    pub(super) max_streams_bidi: u64,
    pub(super) max_write_buffer_size: u64,
    pub(super) pending_datagram_ttl: Option<f64>,
    pub(super) session_receive_window: u64,
}

#[derive(Clone, Debug)]
pub(super) struct SessionRequest {
    pub(super) created_at: f64,
    pub(super) headers: Headers,
    pub(super) path: String,
    pub(super) wt_available_protocols: Option<Vec<String>>,
}

#[cfg(test)]
mod tests;

//! Connection state machine.

use std::borrow::Cow;
use std::collections::VecDeque;

use bytes::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use tracing::debug;

use crate::common::constants::{
    ERR_H3_NO_ERROR, ERR_H3_REQUEST_REJECTED, ERR_LIB_CONNECTION_STATE_ERROR,
    ERR_LIB_SESSION_STATE_ERROR, ERR_LIB_STREAM_STATE_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_SESSION_GONE, H3_FIELD_STRING_SIZE_LIMIT, WT_AVAILABLE_PROTOCOLS, WT_PROTOCOL,
    WT_UPGRADE_TOKEN,
};
use crate::common::types::{
    ConnectionHandle, ConnectionState, ErrorCode, ErrorSource, EventType, Headers, RequestId,
    SessionId, StreamId,
};
use crate::protocol::events::{Effect, ProtocolEvent, RequestResult};
use crate::protocol::h3::H3Settings;
use crate::protocol::session::{Session, SessionParameters};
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
    pub(crate) peer_goaway_received: bool,
    pub(crate) peer_initial_max_data: u64,
    pub(crate) peer_initial_max_streams_bidi: u64,
    pub(crate) peer_initial_max_streams_uni: u64,
    pub(crate) peer_max_field_section_size: Option<u64>,
    pub(crate) peer_settings_received: bool,
    pub(crate) state: ConnectionState,
}

pub(super) struct Connection {
    accepted_session_ids: FxHashSet<SessionId>,
    blocked_session_request_ids: VecDeque<RequestId>,
    close_code: Option<ErrorCode>,
    close_reason: Option<String>,
    closed_at: Option<f64>,
    connected_at: Option<f64>,
    earliest_early_event_at: Option<f64>,
    early_event_buffer: FxHashMap<SessionId, Vec<(f64, ProtocolEvent)>>,
    early_event_count: usize,
    early_event_ttl: f64,
    handle: ConnectionHandle,
    initial_max_data: u64,
    initial_max_streams_bidi: u64,
    initial_max_streams_uni: u64,
    is_client: bool,
    local_goaway_sent: bool,
    max_connection_early_events: u64,
    max_pending_datagrams: u64,
    max_pending_streams: u64,
    max_session_early_events: u64,
    max_sessions: u64,
    max_write_buffer_size: u64,
    peer_goaway_received: bool,
    peer_initial_max_data: u64,
    peer_initial_max_streams_bidi: u64,
    peer_initial_max_streams_uni: u64,
    peer_max_field_section_size: Option<u64>,
    peer_settings_received: bool,
    pending_datagram_ttl: Option<f64>,
    request_id: Option<RequestId>,
    session_receive_window: u64,
    session_requests: FxHashMap<RequestId, SessionRequest>,
    sessions: FxHashMap<SessionId, Session>,
    state: ConnectionState,
    stream_session_ids: FxHashMap<StreamId, SessionId>,
}

impl Connection {
    pub(super) fn new(
        handle: ConnectionHandle,
        request_id: Option<RequestId>,
        is_client: bool,
        parameters: ConnectionParameters,
    ) -> Self {
        Self {
            accepted_session_ids: FxHashSet::default(),
            blocked_session_request_ids: VecDeque::new(),
            close_code: None,
            close_reason: None,
            closed_at: None,
            connected_at: None,
            earliest_early_event_at: None,
            early_event_buffer: FxHashMap::default(),
            early_event_count: 0,
            early_event_ttl: parameters.early_event_ttl,
            handle,
            initial_max_data: parameters.initial_max_data,
            initial_max_streams_bidi: parameters.initial_max_streams_bidi,
            initial_max_streams_uni: parameters.initial_max_streams_uni,
            is_client,
            local_goaway_sent: false,
            max_connection_early_events: parameters.max_connection_early_events,
            max_pending_datagrams: parameters.max_pending_datagrams,
            max_pending_streams: parameters.max_pending_streams,
            max_session_early_events: parameters.max_session_early_events,
            max_sessions: parameters.max_sessions,
            max_write_buffer_size: parameters.max_write_buffer_size,
            peer_goaway_received: false,
            peer_initial_max_data: 0,
            peer_initial_max_streams_bidi: 0,
            peer_initial_max_streams_uni: 0,
            peer_max_field_section_size: None,
            peer_settings_received: false,
            pending_datagram_ttl: parameters.pending_datagram_ttl,
            request_id,
            session_receive_window: parameters.session_receive_window,
            session_requests: FxHashMap::default(),
            sessions: FxHashMap::default(),
            state: ConnectionState::Idle,
            stream_session_ids: FxHashMap::default(),
        }
    }

    pub(super) fn accept_session(
        &mut self,
        session_id: SessionId,
        request_id: RequestId,
        headers: Headers,
        wt_protocol: Option<String>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let mut effects = session.accept(
                request_id,
                headers,
                wt_protocol,
                self.peer_max_field_section_size,
                now,
            );
            if session.is_accepted() {
                self.accepted_session_ids.insert(session_id);
                if self.local_goaway_sent || self.peer_goaway_received {
                    effects.extend(session.drain());
                }
            }
            return effects;
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn close(
        &mut self,
        request_id: Option<RequestId>,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if matches!(
            self.state,
            ConnectionState::Closed | ConnectionState::Closing
        ) {
            if let Some(request_id) = request_id {
                effects.push(Effect::CompleteUserRequest {
                    request_id,
                    result: RequestResult::None,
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

        effects.push(Effect::CloseQuicConnection { error_code, reason });

        if let Some(request_id) = request_id {
            effects.push(Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            });
        }

        effects
    }

    pub(super) fn close_session(
        &mut self,
        session_id: SessionId,
        request_id: RequestId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let effects = session.close(request_id, error_code, reason, now);
            self.handle_session_closed(session_id);
            return effects;
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        }]
    }

    pub(super) fn create_session(
        &mut self,
        request_id: RequestId,
        session_request: SessionRequest,
    ) -> Vec<Effect> {
        if !self.is_client {
            debug!(
                "wt_connection validate failed actual={} connection_handle={} expected=true request_id={request_id}",
                self.is_client, self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: None,
                reason: "wt_connection validate failed".into(),
            }];
        }

        if self.state != ConnectionState::Connected {
            debug!(
                "wt_connection validate failed actual={:?} connection_handle={} expected=connected request_id={request_id}",
                self.state, self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
            }];
        }

        if self.peer_goaway_received {
            debug!(
                "wt_connection validate failed actual={} connection_handle={} expected=false request_id={request_id}",
                self.peer_goaway_received, self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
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
                "wt_session validate exceeded actual={current_total} connection_handle={} limit={active_limit} request_id={request_id}",
                self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_session validate exceeded".into(),
            }];
        }

        if utils::parse_host_port(session_request.authority.as_bytes())
            .is_none_or(|(host, _)| host.is_empty())
            || !utils::is_valid_path(session_request.path.as_bytes())
            || !utils::is_valid_user_headers(&session_request.headers, true)
        {
            debug!(
                "h3_headers validate invalid connection_handle={} request_id={request_id}",
                self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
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
                Bytes::from(session_request.authority.clone()),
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
                Ok(encoded) => {
                    request_headers.push((Bytes::from_static(WT_AVAILABLE_PROTOCOLS), encoded));
                }
                Err(e) => {
                    debug!(
                        "wt_available_protocols encode failed connection_handle={} request_id={request_id} err={e:?}",
                        self.handle
                    );
                    return vec![Effect::FailUserRequest {
                        request_id,
                        source: ErrorSource::Connection,
                        error_code: None,
                        reason: "wt_available_protocols encode failed".into(),
                    }];
                }
            }
        }

        if request_headers.iter().any(|(key, value)| {
            key.len() > H3_FIELD_STRING_SIZE_LIMIT || value.len() > H3_FIELD_STRING_SIZE_LIMIT
        }) {
            debug!(
                "h3_headers validate exceeded connection_handle={} expected=h3_field_string_size_limit request_id={request_id}",
                self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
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
                "h3_field_section validate exceeded actual={field_section_size} connection_handle={} limit={peer_max_field_section_size} request_id={request_id}",
                self.handle
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
            }];
        }

        self.session_requests.insert(
            request_id,
            SessionRequest {
                headers: request_headers,
                ..session_request
            },
        );

        vec![Effect::CreateH3RequestStream { request_id }]
    }

    pub(super) fn create_stream(
        &mut self,
        session_id: SessionId,
        request_id: RequestId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.create_stream(request_id, is_unidirectional);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn drain(&mut self, request_id: RequestId, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.state != ConnectionState::Connected {
            effects.push(Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            });
            return effects;
        }

        if !self.local_goaway_sent {
            debug!(
                "wt_connection drain actual=false connection_handle={} request_id={request_id}",
                self.handle
            );
            self.local_goaway_sent = true;

            effects.push(Effect::SendH3Goaway);

            if !self.is_client {
                let mut buffered_session_ids: Vec<SessionId> =
                    self.early_event_buffer.keys().copied().collect();
                buffered_session_ids.sort_unstable();

                for session_id in buffered_session_ids {
                    effects.extend(self.replay_early_events(session_id, now));
                }
            }
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.drain());
            }
        }

        effects.push(Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        });

        effects
    }

    pub(super) fn get_diagnostics(&self, request_id: RequestId) -> Vec<Effect> {
        let diagnostics = self.diagnostics_snapshot();

        vec![Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::ConnectionDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn get_keying_material(
        &self,
        session_id: SessionId,
        request_id: RequestId,
        label: &str,
        context: &[u8],
        length: u32,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_keying_material(request_id, label, context, length);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn get_max_datagram_size(
        &self,
        session_id: SessionId,
        request_id: RequestId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_max_datagram_size(request_id);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn get_session_diagnostics(
        &self,
        session_id: SessionId,
        request_id: RequestId,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.get_diagnostics(request_id);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn get_stream_diagnostics(
        &self,
        stream_id: StreamId,
        request_id: RequestId,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get(&session_id)
        {
            return session.get_stream_diagnostics(stream_id, request_id);
        }
        debug!(
            "wt_stream resolve failed connection_handle={} request_id={request_id} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Stream,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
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

        let failure_reason = if previous_state == ConnectionState::Closing {
            debug!(
                "wt_connection close actual={:?} connection_handle={} err={error_code}",
                previous_state, self.handle
            );
            "wt_connection close"
        } else {
            debug!(
                "wt_connection abort actual={:?} connection_handle={} err={error_code}",
                previous_state, self.handle
            );
            "wt_connection abort"
        };

        let mut request_ids: Vec<RequestId> = self
            .session_requests
            .drain()
            .map(|(request_id, _)| request_id)
            .chain(self.request_id.take())
            .collect();
        request_ids.sort_unstable();

        self.blocked_session_request_ids.clear();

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
                self.handle_session_closed(session_id);
            }
        }

        effects.push(Effect::EmitConnectionEvent {
            connection_handle: self.handle,
            event_type: EventType::ConnectionClosed,
            error_code: Some(error_code),
            reason: Some(reason),
        });

        for request_id in request_ids {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: failure_reason.into(),
            });
        }

        effects
    }

    pub(super) fn handle_established(&mut self, now: f64) -> Vec<Effect> {
        if self.state == ConnectionState::Idle {
            self.state = ConnectionState::Connecting;
        }

        if self.state != ConnectionState::Connecting {
            debug!(
                "wt_connection validate failed actual={:?} connection_handle={} expected=connecting",
                self.state, self.handle
            );
            return Vec::new();
        }

        if !self.is_client || self.peer_settings_received {
            return self.open(now);
        }

        Vec::new()
    }

    pub(super) fn handle_request_stream_blocked(&mut self, request_id: RequestId) -> Vec<Effect> {
        if self.peer_goaway_received {
            debug!(
                "wt_connection validate failed actual={} connection_handle={} expected=false request_id={request_id}",
                self.peer_goaway_received, self.handle
            );
            self.session_requests.remove(&request_id);
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
            }];
        }

        self.blocked_session_request_ids.push_back(request_id);

        Vec::new()
    }

    pub(super) fn handle_request_stream_closed(
        &mut self,
        stream_id: StreamId,
        error_code: Option<ErrorCode>,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let effects = session.handle_request_stream_closed(error_code, now);
            self.handle_session_closed(stream_id);
            return effects;
        }
        Vec::new()
    }

    pub(super) fn handle_request_stream_created(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        now: f64,
    ) -> Vec<Effect> {
        let Some(session_request) = self.session_requests.remove(&request_id) else {
            return Vec::new();
        };

        let mut effects = vec![Effect::SendH3Headers {
            stream_id,
            headers: session_request.headers.clone(),
            end_stream: false,
        }];

        let session = Session::new(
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
        self.sessions.insert(stream_id, session);

        effects.push(Effect::EmitSessionEvent {
            session_id: stream_id,
            event_type: EventType::SessionPending,
            path: Some(session_request.path),
            headers: Some(session_request.headers),
            wt_available_protocols: session_request.wt_available_protocols,
            wt_protocol: None,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: None,
            response_headers: None,
            status_code: None,
            error_code: None,
            reason: None,
        });
        effects.push(Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::SessionId(stream_id),
        });

        effects.extend(self.replay_early_events(stream_id, now));

        effects
    }

    pub(super) fn handle_request_stream_rejected(
        &mut self,
        stream_id: StreamId,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let effects = session.handle_request_stream_rejected(now);
            self.handle_session_closed(stream_id);
            return effects;
        }
        Vec::new()
    }

    pub(super) fn handle_stream_blocked(
        &mut self,
        session_id: SessionId,
        request_id: RequestId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.handle_stream_blocked(request_id, is_unidirectional);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn handle_stream_created(
        &mut self,
        session_id: SessionId,
        stream_id: StreamId,
        request_id: RequestId,
        is_unidirectional: bool,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let effects =
                session.handle_stream_created(stream_id, request_id, is_unidirectional, now);
            if session.has_stream(stream_id) {
                self.stream_session_ids.insert(stream_id, session_id);
            }
            return effects;
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id} stream_id={stream_id}",
            self.handle
        );
        let mut effects = vec![Effect::ResetQuicStream {
            stream_id,
            error_code: ERR_WT_SESSION_GONE,
        }];
        if !is_unidirectional {
            effects.push(Effect::StopQuicStream {
                stream_id,
                error_code: ERR_WT_SESSION_GONE,
            });
        }
        effects.push(Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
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
            ConnectionState::Connecting | ConnectionState::Idle
        )
    }

    pub(super) fn prune_early_events(&mut self, now: f64) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self
            .earliest_early_event_at
            .is_none_or(|timestamp| now - timestamp < self.early_event_ttl)
        {
            return effects;
        }

        let mut session_ids_to_remove = Vec::new();

        let mut session_ids: Vec<SessionId> = self.early_event_buffer.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(events) = self.early_event_buffer.get_mut(&session_id) {
                let mut valid_events = Vec::new();

                for (timestamp, event) in events.drain(..) {
                    if now - timestamp < self.early_event_ttl {
                        valid_events.push((timestamp, event));
                    } else {
                        self.early_event_count -= 1;

                        if let ProtocolEvent::H3WebTransportStreamReceived { stream_id, .. } = event
                        {
                            debug!(
                                "wt_stream abort connection_handle={} stream_id={stream_id}",
                                self.handle
                            );
                            if utils::is_unidirectional_stream(stream_id) {
                                effects.push(Effect::StopQuicStream {
                                    stream_id,
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                });
                            } else {
                                effects.push(Effect::ResetQuicStream {
                                    stream_id,
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                });
                                effects.push(Effect::StopQuicStream {
                                    stream_id,
                                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                                });
                            }
                        }
                    }
                }

                if valid_events.is_empty() {
                    session_ids_to_remove.push(session_id);
                } else {
                    *events = valid_events;
                }
            }
        }

        for session_id in session_ids_to_remove {
            self.early_event_buffer.remove(&session_id);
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
        request_id: RequestId,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            return session.read_datagram(request_id, now);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn read_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        max_size: u64,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.read_stream(stream_id, request_id, max_size);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed connection_handle={} request_id={request_id} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Stream,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
        }]
    }

    pub(super) fn receive_capsule(
        &mut self,
        stream_id: StreamId,
        capsule_type: u64,
        capsule_value: &[u8],
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&stream_id) {
            let effects = session.receive_capsule(capsule_type, capsule_value, now);
            self.handle_session_closed(stream_id);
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

        if self.accepted_session_ids.contains(&session_id) {
            debug!(
                "wt_session resolve failed connection_handle={} session_id={session_id}",
                self.handle
            );
            return Vec::new();
        }

        let event = ProtocolEvent::H3DatagramReceived { session_id, data };

        let effects = self.prune_early_events(now);

        self.buffer_early_event(session_id, event, now);

        effects
    }

    pub(super) fn receive_goaway(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();

        self.peer_goaway_received = true;

        while let Some(request_id) = self.blocked_session_request_ids.pop_front() {
            debug!(
                "wt_connection validate failed actual={} connection_handle={} expected=false request_id={request_id}",
                self.peer_goaway_received, self.handle
            );
            self.session_requests.remove(&request_id);
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Connection,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
                reason: "wt_connection validate failed".into(),
            });
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.drain());
            }
        }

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
                let status_code = utils::find_header(&headers, b":status")
                    .and_then(|status| str::from_utf8(status).ok())
                    .and_then(|status| status.parse::<u16>().ok());
                let is_successful_status =
                    status_code.is_some_and(|status_code| (200..300).contains(&status_code));

                if is_successful_status {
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
                    self.accepted_session_ids.insert(stream_id);
                    if self.local_goaway_sent || self.peer_goaway_received {
                        effects.extend(session.drain());
                    }
                }
                self.handle_session_closed(stream_id);
            }
        } else {
            if let Some(peer_max_field_section_size) = self.peer_max_field_section_size
                && utils::field_size(b":status", b"200") > peer_max_field_section_size
            {
                debug!(
                    "h3_field_section validate exceeded connection_handle={} limit={peer_max_field_section_size} stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::ResetH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_REQUEST_REJECTED,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_REQUEST_REJECTED,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            if self.state != ConnectionState::Connected {
                debug!(
                    "wt_connection validate failed actual={:?} connection_handle={} expected=connected stream_id={stream_id}",
                    self.state, self.handle
                );
                effects.push(Effect::SendH3Headers {
                    stream_id,
                    headers: vec![(Bytes::from_static(b":status"), Bytes::from("429"))],
                    end_stream: true,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_NO_ERROR,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let is_connect_method = utils::find_header(&headers, b":method")
                .is_some_and(|method| method == b"CONNECT".as_slice());
            let is_webtransport_upgrade = utils::find_header(&headers, b":protocol")
                .is_some_and(|protocol| protocol.eq_ignore_ascii_case(WT_UPGRADE_TOKEN));

            if !is_connect_method || !is_webtransport_upgrade {
                debug!(
                    "wt_session validate invalid connection_handle={} stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::SendH3Headers {
                    stream_id,
                    headers: vec![(Bytes::from_static(b":status"), Bytes::from("501"))],
                    end_stream: true,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_NO_ERROR,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let is_https_scheme = utils::find_header(&headers, b":scheme")
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"https"));

            if !is_https_scheme {
                debug!(
                    "wt_session validate invalid connection_handle={} expected=https stream_id={stream_id}",
                    self.handle
                );
                effects.push(Effect::SendH3Headers {
                    stream_id,
                    headers: vec![(Bytes::from_static(b":status"), Bytes::from("421"))],
                    end_stream: true,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_NO_ERROR,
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
                    stream_id,
                    error_code: ERR_H3_REQUEST_REJECTED,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_REQUEST_REJECTED,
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
                    stream_id,
                    headers: vec![(Bytes::from_static(b":status"), Bytes::from("429"))],
                    end_stream: true,
                });
                effects.push(Effect::StopH3RequestStream {
                    stream_id,
                    error_code: ERR_H3_NO_ERROR,
                });
                effects.extend(self.replay_early_events(stream_id, now));
                return effects;
            }

            let path = utils::find_header(&headers, b":path")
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
                session_id: stream_id,
                event_type: EventType::SessionRequestReceived,
                path: Some(path),
                headers: Some(headers),
                wt_available_protocols,
                wt_protocol: None,
                data: None,
                is_unidirectional: None,
                max_data: None,
                max_streams: None,
                ready_at: None,
                response_headers: None,
                status_code: None,
                error_code: None,
                reason: None,
            });

            effects.extend(self.replay_early_events(stream_id, now));
        }

        effects
    }

    pub(super) fn receive_max_streams(&mut self, is_unidirectional: bool) -> Vec<Effect> {
        let mut effects = Vec::new();

        if !is_unidirectional {
            while let Some(request_id) = self.blocked_session_request_ids.pop_front() {
                if self.session_requests.contains_key(&request_id) {
                    effects.push(Effect::CreateH3RequestStream { request_id });
                }
            }
        }

        let mut session_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
        session_ids.sort_unstable();

        for session_id in session_ids {
            if let Some(session) = self.sessions.get_mut(&session_id) {
                effects.extend(session.flush_blocked_stream_requests(is_unidirectional));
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
            let effects = session.receive_reset_stream(stream_id, error_code, now);
            self.handle_session_closed(stream_id);
            return effects;
        }
        Vec::new()
    }

    pub(super) fn receive_settings(&mut self, settings: &H3Settings, now: f64) -> Vec<Effect> {
        self.peer_settings_received = true;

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
            let effects = session.receive_stop_sending(stream_id, error_code, now);
            self.handle_session_closed(stream_id);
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
            let effects = session.receive_stream(stream_id, now);
            if session.has_stream(stream_id) {
                self.stream_session_ids.insert(stream_id, session_id);
            }
            self.handle_session_closed(session_id);
            return effects;
        }

        let (mut effects, error_code) = if self.accepted_session_ids.contains(&session_id) {
            debug!(
                "wt_session resolve failed connection_handle={} session_id={session_id} stream_id={stream_id}",
                self.handle
            );
            (Vec::new(), ERR_WT_SESSION_GONE)
        } else {
            let event = ProtocolEvent::H3WebTransportStreamReceived {
                session_id,
                stream_id,
            };

            let effects = self.prune_early_events(now);

            if self.buffer_early_event(session_id, event, now) {
                return effects;
            }

            (effects, ERR_WT_BUFFERED_STREAM_REJECTED)
        };

        debug!(
            "wt_stream abort connection_handle={} stream_id={stream_id}",
            self.handle
        );
        if utils::is_unidirectional_stream(stream_id) {
            effects.push(Effect::StopQuicStream {
                stream_id,
                error_code,
            });
        } else {
            effects.push(Effect::ResetQuicStream {
                stream_id,
                error_code,
            });
            effects.push(Effect::StopQuicStream {
                stream_id,
                error_code,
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
            let effects = session.receive_stream_data(stream_id, data, stream_ended, now);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            self.handle_session_closed(session_id);
            return effects;
        }
        Vec::new()
    }

    pub(super) fn reject_session(
        &mut self,
        session_id: SessionId,
        request_id: RequestId,
        headers: Headers,
        status_code: u16,
        now: f64,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get_mut(&session_id) {
            let effects = session.reject(
                request_id,
                headers,
                status_code,
                self.peer_max_field_section_size,
                now,
            );
            self.handle_session_closed(session_id);
            return effects;
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn reset_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.reset_stream(stream_id, request_id, error_code);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed connection_handle={} request_id={request_id} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        }]
    }

    pub(super) fn send_datagram(
        &self,
        session_id: SessionId,
        request_id: RequestId,
        data: Bytes,
    ) -> Vec<Effect> {
        if let Some(session) = self.sessions.get(&session_id) {
            return session.send_datagram(request_id, data);
        }
        debug!(
            "wt_session resolve failed connection_handle={} request_id={request_id} session_id={session_id}",
            self.handle
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason: "wt_session resolve failed".into(),
        }]
    }

    pub(super) fn stop_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.stop_stream(stream_id, request_id, error_code);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed connection_handle={} request_id={request_id} stream_id={stream_id}",
            self.handle
        );
        vec![Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        }]
    }

    pub(super) fn write_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        data: Bytes,
        end_stream: bool,
    ) -> Vec<Effect> {
        if let Some(&session_id) = self.stream_session_ids.get(&stream_id)
            && let Some(session) = self.sessions.get_mut(&session_id)
        {
            let effects = session.write_stream(stream_id, request_id, data, end_stream);
            if !session.has_stream(stream_id) {
                self.stream_session_ids.remove(&stream_id);
            }
            return effects;
        }
        debug!(
            "wt_stream resolve failed connection_handle={} request_id={request_id} stream_id={stream_id}",
            self.handle
        );
        if data.is_empty() && end_stream {
            return vec![Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            }];
        }
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Stream,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
        }]
    }

    fn buffer_early_event(
        &mut self,
        session_id: SessionId,
        event: ProtocolEvent,
        now: f64,
    ) -> bool {
        if !self.is_client && self.local_goaway_sent {
            debug!(
                "wt_connection validate failed actual={} connection_handle={} expected=false",
                self.local_goaway_sent, self.handle
            );
            return false;
        }

        if (self.early_event_count as u64) >= self.max_connection_early_events {
            debug!(
                "wt_connection validate exceeded actual={} connection_handle={} expected=max_connection_early_events",
                self.early_event_count, self.handle
            );
            return false;
        }

        let session_buffer = self.early_event_buffer.entry(session_id).or_default();

        if (session_buffer.len() as u64) >= self.max_session_early_events {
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

    fn diagnostics_snapshot(&self) -> ConnectionDiagnostics {
        ConnectionDiagnostics {
            close_code: self.close_code,
            close_reason: self.close_reason.clone(),
            closed_at: self.closed_at,
            connected_at: self.connected_at,
            connection_handle: self.handle,
            is_client: self.is_client,
            local_goaway_sent: self.local_goaway_sent,
            peer_goaway_received: self.peer_goaway_received,
            peer_initial_max_data: self.peer_initial_max_data,
            peer_initial_max_streams_bidi: self.peer_initial_max_streams_bidi,
            peer_initial_max_streams_uni: self.peer_initial_max_streams_uni,
            peer_max_field_section_size: self.peer_max_field_section_size,
            peer_settings_received: self.peer_settings_received,
            state: self.state,
        }
    }

    fn handle_session_closed(&mut self, session_id: SessionId) {
        if !self
            .sessions
            .get(&session_id)
            .is_some_and(Session::is_closed)
        {
            return;
        }

        debug!(
            "wt_session destroy connection_handle={} session_id={session_id}",
            self.handle
        );
        self.sessions.remove(&session_id);
        self.stream_session_ids
            .retain(|_, stream_session_id| *stream_session_id != session_id);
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

    fn open(&mut self, now: f64) -> Vec<Effect> {
        debug!(
            "wt_connection open actual={:?} connection_handle={}",
            self.state, self.handle
        );
        self.connected_at = Some(now);
        self.state = ConnectionState::Connected;

        let mut effects = vec![Effect::EmitConnectionEvent {
            connection_handle: self.handle,
            event_type: EventType::ConnectionEstablished,
            error_code: None,
            reason: None,
        }];

        if let Some(request_id) = self.request_id.take() {
            effects.push(Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::ConnectionHandle(self.handle),
            });
        }

        effects
    }

    fn replay_early_events(&mut self, session_id: SessionId, now: f64) -> Vec<Effect> {
        let mut effects = self.prune_early_events(now);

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
                ProtocolEvent::H3DatagramReceived { session_id, data }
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
                                stream_id,
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                            });
                        } else {
                            effects.push(Effect::ResetQuicStream {
                                stream_id,
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                            });
                            effects.push(Effect::StopQuicStream {
                                stream_id,
                                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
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
    pub(super) early_event_ttl: f64,
    pub(super) initial_max_data: u64,
    pub(super) initial_max_streams_bidi: u64,
    pub(super) initial_max_streams_uni: u64,
    pub(super) max_connection_early_events: u64,
    pub(super) max_pending_datagrams: u64,
    pub(super) max_pending_streams: u64,
    pub(super) max_session_early_events: u64,
    pub(super) max_sessions: u64,
    pub(super) max_write_buffer_size: u64,
    pub(super) pending_datagram_ttl: Option<f64>,
    pub(super) session_receive_window: u64,
}

#[derive(Clone, Debug)]
pub(super) struct SessionRequest {
    pub(super) authority: String,
    pub(super) created_at: f64,
    pub(super) headers: Headers,
    pub(super) path: String,
    pub(super) wt_available_protocols: Option<Vec<String>>,
}

#[cfg(test)]
mod tests;

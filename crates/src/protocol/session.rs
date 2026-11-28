//! Session state machine.

use std::borrow::Cow;
use std::cmp;
use std::collections::VecDeque;
use std::io::Cursor;
use std::slice;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustc_hash::{FxHashMap, FxHashSet};
use tracing::debug;

use crate::common::constants::{
    ERR_APP_NO_ERROR, ERR_H3_FRAME_UNEXPECTED, ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_MESSAGE_ERROR,
    ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED, ERR_LIB_SESSION_STATE_ERROR,
    ERR_LIB_STREAM_STATE_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_FLOW_CONTROL_ERROR, ERR_WT_SESSION_GONE, H3_FIELD_STRING_SIZE_LIMIT,
    WT_CAPSULE_TYPE_CLOSE_SESSION, WT_CAPSULE_TYPE_DATA_BLOCKED, WT_CAPSULE_TYPE_DRAIN_SESSION,
    WT_CAPSULE_TYPE_MAX_DATA, WT_CAPSULE_TYPE_MAX_STREAM_DATA, WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
    WT_CAPSULE_TYPE_MAX_STREAMS_UNI, WT_CAPSULE_TYPE_STREAM_DATA_BLOCKED,
    WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI, WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
    WT_CLOSE_REASON_SIZE_LIMIT, WT_EXPORTER_LABEL, WT_PROTOCOL, WT_STREAMS_LIMIT,
};
use crate::common::types::{
    ErrorCode, ErrorSource, EventType, Headers, RequestId, SessionId, SessionState,
    StreamDirection, StreamId,
};
use crate::protocol::events::{Effect, RequestResult};
use crate::protocol::stream::{Stream, StreamParameters};
use crate::protocol::utils;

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

pub(super) struct Session {
    blocked_stream_ids: FxHashSet<StreamId>,
    blocked_stream_request_ids_bidi: VecDeque<RequestId>,
    blocked_stream_request_ids_uni: VecDeque<RequestId>,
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
    pending_datagram_request_ids: VecDeque<RequestId>,
    pending_datagram_ttl: Option<f64>,
    pending_datagrams: VecDeque<(f64, Bytes)>,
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
            blocked_stream_ids: FxHashSet::default(),
            blocked_stream_request_ids_bidi: VecDeque::new(),
            blocked_stream_request_ids_uni: VecDeque::new(),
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
            pending_datagram_request_ids: VecDeque::new(),
            pending_datagram_ttl: parameters.pending_datagram_ttl,
            pending_datagrams: VecDeque::new(),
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
                    stream_id: self.id,
                    error_code,
                },
                Effect::StopH3RequestStream {
                    stream_id: self.id,
                    error_code,
                },
            ];
        }

        self.closed_at = Some(now);
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        let mut effects = self.abort_streams();
        while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }

        effects.push(Effect::ResetH3RequestStream {
            stream_id: self.id,
            error_code,
        });
        effects.push(Effect::StopH3RequestStream {
            stream_id: self.id,
            error_code,
        });
        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionClosed,
            path: None,
            headers: None,
            wt_available_protocols: None,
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

        effects
    }

    pub(super) fn accept(
        &mut self,
        request_id: RequestId,
        headers: Headers,
        wt_protocol: Option<String>,
        peer_max_field_section_size: Option<u64>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.is_client {
            debug!(
                "wt_session validate failed actual={} expected=false request_id={request_id} session_id={}",
                self.is_client, self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session validate failed".into(),
            });
            return effects;
        }

        if self.state != SessionState::Connecting {
            debug!(
                "wt_session validate failed actual={:?} expected=connecting request_id={request_id} session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            });
            return effects;
        }

        if !utils::is_valid_user_headers(&headers, false) {
            debug!(
                "h3_headers validate invalid request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
            });
            return effects;
        }

        let mut response_headers: Headers =
            vec![(Bytes::from_static(b":status"), Bytes::from("200"))];
        response_headers.extend(headers);

        if let Some(ref wt_protocol) = wt_protocol {
            let encoded = match utils::encode_wt_protocol_list(slice::from_ref(wt_protocol)) {
                Ok(encoded) => encoded,
                Err(e) => {
                    debug!(
                        "wt_protocol encode failed request_id={request_id} session_id={} err={e:?}",
                        self.id
                    );
                    effects.push(Effect::FailUserRequest {
                        request_id,
                        source: ErrorSource::Session,
                        error_code: None,
                        reason: "wt_protocol encode failed".into(),
                    });
                    return effects;
                }
            };

            if !self
                .wt_available_protocols
                .as_ref()
                .is_some_and(|protocols| protocols.contains(wt_protocol))
            {
                debug!(
                    "wt_protocol validate invalid actual={wt_protocol} expected=wt_available_protocols request_id={request_id} session_id={}",
                    self.id
                );
                effects.push(Effect::FailUserRequest {
                    request_id,
                    source: ErrorSource::Session,
                    error_code: None,
                    reason: "wt_protocol validate invalid".into(),
                });
                return effects;
            }

            response_headers.push((Bytes::from_static(WT_PROTOCOL), encoded));
        }

        if response_headers.iter().any(|(key, value)| {
            key.len() > H3_FIELD_STRING_SIZE_LIMIT || value.len() > H3_FIELD_STRING_SIZE_LIMIT
        }) {
            debug!(
                "h3_headers validate exceeded expected=h3_field_string_size_limit request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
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
                "h3_field_section validate exceeded actual={field_section_size} limit={peer_max_field_section_size} request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
            });
            return effects;
        }

        debug!(
            "wt_session open actual={:?} request_id={request_id} session_id={}",
            self.state, self.id
        );
        self.ready_at = Some(now);
        self.response_headers = Some(response_headers.clone());
        self.status_code = Some(200);
        self.wt_protocol.clone_from(&wt_protocol);
        self.state = SessionState::Connected;

        effects.push(Effect::SendH3Headers {
            stream_id: self.id,
            headers: response_headers,
            end_stream: false,
        });
        effects.push(Effect::ReceiveH3Capsule { stream_id: self.id });
        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionReady,
            path: None,
            headers: None,
            wt_available_protocols: None,
            wt_protocol,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: Some(now),
            response_headers: self.response_headers.clone(),
            status_code: self.status_code,
            error_code: None,
            reason: None,
        });
        effects.push(Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        });

        effects.extend(self.replay_pending_queues(now));

        if let Some(effect) = self.emit_data_blocked() {
            effects.push(effect);
        }
        if self.data_consumed > 0
            && let Some(effect) = self.replenish_data_credit(false)
        {
            effects.push(effect);
        }
        if let Some(effect) = self.replenish_streams_credit(false, false) {
            effects.push(effect);
        }
        if let Some(effect) = self.replenish_streams_credit(true, false) {
            effects.push(effect);
        }
        if let Some(effect) = self.emit_streams_blocked(false) {
            effects.push(effect);
        }
        if let Some(effect) = self.emit_streams_blocked(true) {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn close(
        &mut self,
        request_id: RequestId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if matches!(self.state, SessionState::Closed | SessionState::Closing) {
            effects.push(Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            });
            return effects;
        }

        if self.state == SessionState::Connecting && !self.is_client {
            effects.extend(self.abort(ERR_H3_REQUEST_CANCELLED, now));
            effects.push(Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            });
            return effects;
        }

        let reason = reason.unwrap_or_default();
        let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(usize::MAX);
        let safe_limit = reason.floor_char_boundary(limit);
        let truncated_reason = reason.get(..safe_limit).unwrap_or_default();
        let close_code = u32::try_from(error_code).unwrap_or(u32::MAX);

        debug!(
            "wt_session close actual={:?} request_id={request_id} session_id={} err={error_code}",
            self.state, self.id
        );
        self.close_code = Some(u64::from(close_code));
        self.close_reason = Some(truncated_reason.to_owned());
        self.closed_at = Some(now);
        self.state = SessionState::Closing;
        self.pending_datagrams.clear();

        effects.extend(self.abort_streams());
        while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }

        let is_clean_close = error_code == ERR_APP_NO_ERROR && reason.is_empty();

        if is_clean_close {
            effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
        } else {
            let mut buffer = BytesMut::with_capacity(4 + truncated_reason.len());
            buffer.put_u32(close_code);
            buffer.put_slice(truncated_reason.as_bytes());

            effects.push(Effect::SendH3Capsule {
                stream_id: self.id,
                capsule_type: WT_CAPSULE_TYPE_CLOSE_SESSION,
                capsule_value: buffer.freeze(),
                end_stream: true,
            });
        }

        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionClosed,
            path: None,
            headers: None,
            wt_available_protocols: None,
            wt_protocol: None,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: None,
            response_headers: None,
            status_code: None,
            error_code: self.close_code,
            reason: self.close_reason.clone().map(Cow::Owned),
        });
        effects.push(Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        });

        effects
    }

    pub(super) fn create_stream(
        &mut self,
        request_id: RequestId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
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
                    "wt_session validate exceeded actual={} limit={} request_id={request_id} session_id={}",
                    self.local_streams_uni_opened, self.peer_max_streams_uni, self.id
                );
                self.blocked_stream_request_ids_uni.push_back(request_id);
            } else {
                debug!(
                    "wt_session validate exceeded actual={} limit={} request_id={request_id} session_id={}",
                    self.local_streams_bidi_opened, self.peer_max_streams_bidi, self.id
                );
                self.blocked_stream_request_ids_bidi.push_back(request_id);
            }

            if let Some(effect) = self.emit_streams_blocked(is_unidirectional) {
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
            request_id,
            session_id: self.id,
            is_unidirectional,
        });

        effects
    }

    pub(super) fn drain(&mut self) -> Vec<Effect> {
        if self.state != SessionState::Connected {
            return Vec::new();
        }

        debug!(
            "wt_session drain actual={:?} session_id={}",
            self.state, self.id
        );
        self.state = SessionState::Draining;

        vec![
            Effect::SendH3Capsule {
                stream_id: self.id,
                capsule_type: WT_CAPSULE_TYPE_DRAIN_SESSION,
                capsule_value: Bytes::new(),
                end_stream: false,
            },
            Effect::EmitSessionEvent {
                session_id: self.id,
                event_type: EventType::SessionDraining,
                path: None,
                headers: None,
                wt_available_protocols: None,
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
            },
        ]
    }

    pub(super) fn flush_blocked_stream_requests(&mut self, is_unidirectional: bool) -> Vec<Effect> {
        let mut effects = Vec::new();

        let (opened, limit, blocked_stream_request_ids) = if is_unidirectional {
            (
                &mut self.local_streams_uni_opened,
                self.peer_max_streams_uni,
                &mut self.blocked_stream_request_ids_uni,
            )
        } else {
            (
                &mut self.local_streams_bidi_opened,
                self.peer_max_streams_bidi,
                &mut self.blocked_stream_request_ids_bidi,
            )
        };

        while (!self.flow_control_negotiated || *opened < limit)
            && let Some(request_id) = blocked_stream_request_ids.pop_front()
        {
            *opened += 1;
            effects.push(Effect::CreateH3WebTransportStream {
                request_id,
                session_id: self.id,
                is_unidirectional,
            });
        }

        if let Some(effect) = self.emit_streams_blocked(is_unidirectional) {
            effects.push(effect);
        }

        effects
    }

    pub(super) fn get_diagnostics(&self, request_id: RequestId) -> Vec<Effect> {
        let diagnostics = self.diagnostics_snapshot();

        vec![Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::SessionDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn get_keying_material(
        &self,
        request_id: RequestId,
        label: &str,
        context: &[u8],
        length: u32,
    ) -> Vec<Effect> {
        if !matches!(self.state, SessionState::Connected | SessionState::Draining) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            }];
        }

        if label.len() > usize::from(u8::MAX) || context.len() > usize::from(u8::MAX) {
            debug!(
                "wt_session validate invalid actual={} request_id={request_id} session_id={}",
                cmp::max(label.len(), context.len()),
                self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session validate invalid".into(),
            }];
        }

        let label_length = u8::try_from(label.len()).unwrap_or(u8::MAX);
        let context_length = u8::try_from(context.len()).unwrap_or(u8::MAX);

        let mut exporter_context = BytesMut::with_capacity(8 + 1 + label.len() + 1 + context.len());
        exporter_context.put_u64(self.id);
        exporter_context.put_u8(label_length);
        exporter_context.put_slice(label.as_bytes());
        exporter_context.put_u8(context_length);
        exporter_context.put_slice(context);

        vec![Effect::GetTlsKeyingMaterial {
            request_id,
            label: WT_EXPORTER_LABEL.to_owned(),
            context: exporter_context.freeze(),
            length,
        }]
    }

    pub(super) fn get_max_datagram_size(&self, request_id: RequestId) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            }];
        }

        vec![Effect::GetH3MaxDatagramSize {
            request_id,
            session_id: self.id,
        }]
    }

    pub(super) fn get_stream_diagnostics(
        &self,
        stream_id: StreamId,
        request_id: RequestId,
    ) -> Vec<Effect> {
        if let Some(stream) = self.streams.get(&stream_id) {
            return stream.get_diagnostics(request_id);
        }

        debug!(
            "wt_stream resolve failed request_id={request_id} session_id={} stream_id={stream_id}",
            self.id
        );
        vec![Effect::FailUserRequest {
            request_id,
            source: ErrorSource::Stream,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            reason: "wt_stream resolve failed".into(),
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
        while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }

        if is_clean_close && previous_state != SessionState::Closing {
            effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
        }

        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionClosed,
            path: None,
            headers: None,
            wt_available_protocols: None,
            wt_protocol: None,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: None,
            response_headers: None,
            status_code: None,
            error_code: self.close_code,
            reason: self.close_reason.clone().map(Cow::Owned),
        });

        effects
    }

    pub(super) fn handle_request_stream_rejected(&mut self, now: f64) -> Vec<Effect> {
        self.abort(ERR_H3_REQUEST_CANCELLED, now)
    }

    pub(super) fn handle_stream_blocked(
        &mut self,
        request_id: RequestId,
        is_unidirectional: bool,
    ) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            }];
        }

        if is_unidirectional {
            self.local_streams_uni_opened -= 1;
            self.blocked_stream_request_ids_uni.push_back(request_id);
        } else {
            self.local_streams_bidi_opened -= 1;
            self.blocked_stream_request_ids_bidi.push_back(request_id);
        }

        Vec::new()
    }

    pub(super) fn handle_stream_created(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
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
                "wt_session validate failed actual={:?} request_id={request_id} session_id={} stream_id={stream_id}",
                self.state, self.id
            );
            let mut effects = vec![Effect::ResetQuicStream {
                stream_id,
                error_code: ERR_WT_SESSION_GONE,
            }];
            if direction == StreamDirection::Bidirectional {
                effects.push(Effect::StopQuicStream {
                    stream_id,
                    error_code: ERR_WT_SESSION_GONE,
                });
            }
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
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
                stream_id,
                event_type: EventType::StreamOpened,
                session_id: Some(self.id),
                direction: Some(direction),
                is_peer_initiated: Some(false),
                error_code: None,
            },
            Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::StreamId(stream_id),
            },
        ]
    }

    pub(super) fn handle_stream_data_acknowledged(&mut self, stream_id: StreamId) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };

        stream.handle_data_acknowledged();

        self.handle_stream_closed(stream_id)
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

        if let Some(effect) = self.emit_data_blocked() {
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

    pub(super) fn read_datagram(&mut self, request_id: RequestId, now: f64) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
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

                return vec![Effect::CompleteUserRequest {
                    request_id,
                    result: RequestResult::Datagram(data),
                }];
            }
        }

        self.pending_datagram_request_ids.push_back(request_id);

        Vec::new()
    }

    pub(super) fn read_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        max_size: u64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed request_id={request_id} session_id={} stream_id={stream_id}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Stream,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream resolve failed".into(),
            });
            return effects;
        };

        effects.extend(stream.read(request_id, max_size));
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn receive_acceptance(
        &mut self,
        response_headers: Headers,
        wt_protocol: Option<String>,
        status_code: Option<u16>,
        now: f64,
    ) -> Vec<Effect> {
        if !matches!(self.state, SessionState::Closing | SessionState::Connecting) {
            return Vec::new();
        }

        self.response_headers = Some(response_headers);
        self.status_code = status_code;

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
                session_id: self.id,
                event_type: EventType::SessionReady,
                path: None,
                headers: None,
                wt_available_protocols: None,
                wt_protocol,
                data: None,
                is_unidirectional: None,
                max_data: None,
                max_streams: None,
                ready_at: Some(now),
                response_headers: self.response_headers.clone(),
                status_code: self.status_code,
                error_code: None,
                reason: None,
            },
        ];

        effects.extend(self.replay_pending_queues(now));

        effects
    }

    pub(super) fn receive_capsule(
        &mut self,
        capsule_type: u64,
        capsule_value: &[u8],
        now: f64,
    ) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Closing | SessionState::Connected | SessionState::Draining
        ) {
            return Vec::new();
        }

        let mut effects = Vec::new();

        let mut cursor = Cursor::new(capsule_value);

        match capsule_type {
            WT_CAPSULE_TYPE_CLOSE_SESSION => {
                if capsule_value.len() < 4 {
                    debug!(
                        "wt_capsule validate invalid actual={} session_id={}",
                        capsule_value.len(),
                        self.id
                    );
                    return self.abort(ERR_H3_MESSAGE_ERROR, now);
                }

                let error_code = u64::from(cursor.get_u32());
                let reason = cursor.chunk();

                let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(usize::MAX);
                if reason.len() > limit {
                    debug!(
                        "wt_capsule validate exceeded actual={} expected=wt_close_reason_size_limit session_id={}",
                        reason.len(),
                        self.id
                    );
                    return self.abort(ERR_H3_MESSAGE_ERROR, now);
                }

                let Ok(reason) = str::from_utf8(reason) else {
                    debug!(
                        "wt_capsule validate invalid session_id={} size={}",
                        self.id,
                        reason.len()
                    );
                    return self.abort(ERR_H3_MESSAGE_ERROR, now);
                };

                if self.state == SessionState::Closing && self.closed_at.is_some() {
                    debug!(
                        "wt_session close actual={:?} session_id={}",
                        self.state, self.id
                    );
                    self.state = SessionState::Closed;
                    return vec![Effect::StopH3RequestStream {
                        stream_id: self.id,
                        error_code: ERR_WT_SESSION_GONE,
                    }];
                }

                let previous_state = self.state;

                debug!(
                    "wt_session close actual={:?} session_id={} err={error_code}",
                    self.state, self.id
                );
                self.close_code = Some(error_code);
                self.close_reason = Some(reason.to_owned());
                self.closed_at = Some(now);
                self.state = SessionState::Closed;
                self.pending_datagrams.clear();

                effects.extend(self.abort_streams());
                while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
                    effects.push(Effect::FailUserRequest {
                        request_id,
                        source: ErrorSource::Session,
                        error_code: None,
                        reason: "wt_session abort".into(),
                    });
                }

                if previous_state != SessionState::Closing {
                    effects.push(Effect::CloseH3RequestStream { stream_id: self.id });
                }
                effects.push(Effect::StopH3RequestStream {
                    stream_id: self.id,
                    error_code: ERR_WT_SESSION_GONE,
                });
                effects.push(Effect::EmitSessionEvent {
                    session_id: self.id,
                    event_type: EventType::SessionClosed,
                    path: None,
                    headers: None,
                    wt_available_protocols: None,
                    wt_protocol: None,
                    data: None,
                    is_unidirectional: None,
                    max_data: None,
                    max_streams: None,
                    ready_at: None,
                    response_headers: None,
                    status_code: None,
                    error_code: self.close_code,
                    reason: self.close_reason.clone().map(Cow::Owned),
                });

                return effects;
            }
            _ if self.state == SessionState::Closing => {}
            WT_CAPSULE_TYPE_DATA_BLOCKED
            | WT_CAPSULE_TYPE_MAX_DATA
            | WT_CAPSULE_TYPE_MAX_STREAMS_BIDI
            | WT_CAPSULE_TYPE_MAX_STREAMS_UNI
            | WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI
            | WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI
                if !self.flow_control_negotiated =>
            {
                debug!(
                    "wt_session validate failed actual={capsule_type} session_id={}",
                    self.id
                );
            }
            WT_CAPSULE_TYPE_DATA_BLOCKED => {
                if let Some(credit_effect) = self.replenish_data_credit(true) {
                    effects.push(credit_effect);
                } else {
                    effects.push(Effect::EmitSessionEvent {
                        session_id: self.id,
                        event_type: EventType::SessionDataBlocked,
                        path: None,
                        headers: None,
                        wt_available_protocols: None,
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
                }
            }
            WT_CAPSULE_TYPE_DRAIN_SESSION if self.state == SessionState::Connected => {
                debug!(
                    "wt_session drain actual={:?} session_id={}",
                    self.state, self.id
                );
                self.state = SessionState::Draining;
                effects.push(Effect::EmitSessionEvent {
                    session_id: self.id,
                    event_type: EventType::SessionDraining,
                    path: None,
                    headers: None,
                    wt_available_protocols: None,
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
            }
            WT_CAPSULE_TYPE_MAX_DATA => {
                let Some(peer_max_data) = utils::read_varint(&mut cursor) else {
                    debug!("varint decode invalid session_id={}", self.id);
                    return self.abort(ERR_H3_GENERAL_PROTOCOL_ERROR, now);
                };

                if peer_max_data > self.peer_max_data {
                    self.peer_max_data = peer_max_data;
                    effects.push(Effect::EmitSessionEvent {
                        session_id: self.id,
                        event_type: EventType::SessionMaxDataUpdated,
                        path: None,
                        headers: None,
                        wt_available_protocols: None,
                        wt_protocol: None,
                        data: None,
                        is_unidirectional: None,
                        max_data: Some(peer_max_data),
                        max_streams: None,
                        ready_at: None,
                        response_headers: None,
                        status_code: None,
                        error_code: None,
                        reason: None,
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
            WT_CAPSULE_TYPE_MAX_STREAM_DATA | WT_CAPSULE_TYPE_STREAM_DATA_BLOCKED => {
                debug!(
                    "wt_session validate failed actual={capsule_type} session_id={}",
                    self.id
                );
                return self.abort(ERR_H3_FRAME_UNEXPECTED, now);
            }
            WT_CAPSULE_TYPE_MAX_STREAMS_BIDI => {
                let Some(peer_max_streams_bidi) = utils::read_varint(&mut cursor) else {
                    debug!("varint decode invalid session_id={}", self.id);
                    return self.abort(ERR_H3_GENERAL_PROTOCOL_ERROR, now);
                };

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
                        session_id: self.id,
                        event_type: EventType::SessionMaxStreamsBidiUpdated,
                        path: None,
                        headers: None,
                        wt_available_protocols: None,
                        wt_protocol: None,
                        data: None,
                        is_unidirectional: None,
                        max_data: None,
                        max_streams: Some(peer_max_streams_bidi),
                        ready_at: None,
                        response_headers: None,
                        status_code: None,
                        error_code: None,
                        reason: None,
                    });

                    effects.extend(self.flush_blocked_stream_requests(false));
                } else {
                    debug!(
                        "wt_session validate failed actual={peer_max_streams_bidi} session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
            }
            WT_CAPSULE_TYPE_MAX_STREAMS_UNI => {
                let Some(peer_max_streams_uni) = utils::read_varint(&mut cursor) else {
                    debug!("varint decode invalid session_id={}", self.id);
                    return self.abort(ERR_H3_GENERAL_PROTOCOL_ERROR, now);
                };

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
                        session_id: self.id,
                        event_type: EventType::SessionMaxStreamsUniUpdated,
                        path: None,
                        headers: None,
                        wt_available_protocols: None,
                        wt_protocol: None,
                        data: None,
                        is_unidirectional: None,
                        max_data: None,
                        max_streams: Some(peer_max_streams_uni),
                        ready_at: None,
                        response_headers: None,
                        status_code: None,
                        error_code: None,
                        reason: None,
                    });

                    effects.extend(self.flush_blocked_stream_requests(true));
                } else {
                    debug!(
                        "wt_session validate failed actual={peer_max_streams_uni} session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }
            }
            WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI | WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI => {
                let is_unidirectional = capsule_type == WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI;

                let Some(peer_reported_limit) = utils::read_varint(&mut cursor) else {
                    debug!("varint decode invalid session_id={}", self.id);
                    return self.abort(ERR_H3_GENERAL_PROTOCOL_ERROR, now);
                };

                if peer_reported_limit > WT_STREAMS_LIMIT {
                    debug!(
                        "wt_session validate exceeded actual={peer_reported_limit} expected=wt_streams_limit session_id={}",
                        self.id
                    );
                    return self.abort(ERR_WT_FLOW_CONTROL_ERROR, now);
                }

                if let Some(credit_effect) = self.replenish_streams_credit(is_unidirectional, true)
                {
                    effects.push(credit_effect);
                } else {
                    effects.push(Effect::EmitSessionEvent {
                        session_id: self.id,
                        event_type: EventType::SessionStreamsBlocked,
                        path: None,
                        headers: None,
                        wt_available_protocols: None,
                        wt_protocol: None,
                        data: None,
                        is_unidirectional: Some(is_unidirectional),
                        max_data: None,
                        max_streams: None,
                        ready_at: None,
                        response_headers: None,
                        status_code: None,
                        error_code: None,
                        reason: None,
                    });
                }
            }
            _ => {}
        }

        effects.push(Effect::ReceiveH3Capsule { stream_id: self.id });

        effects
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
            && let Some(request_id) = self.pending_datagram_request_ids.pop_front()
        {
            return vec![Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::Datagram(data),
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
        while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }

        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionClosed,
            path: None,
            headers: None,
            wt_available_protocols: None,
            wt_protocol: None,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: None,
            response_headers: self.response_headers.clone(),
            status_code: self.status_code,
            error_code: None,
            reason: None,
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
                    stream_id: self.id,
                    error_code,
                }];
            }

            let mut effects = vec![Effect::ResetH3RequestStream {
                stream_id: self.id,
                error_code,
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
            while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
                effects.push(Effect::FailUserRequest {
                    request_id,
                    source: ErrorSource::Session,
                    error_code: None,
                    reason: "wt_session abort".into(),
                });
            }

            return effects;
        }

        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Vec::new();
        };
        let stream_effects = stream.receive_stop_sending(error_code);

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
                    stream_id,
                    error_code,
                });
            }
            effects.push(Effect::StopQuicStream {
                stream_id,
                error_code,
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
                        stream_id,
                        error_code,
                    },
                    Effect::StopQuicStream {
                        stream_id,
                        error_code,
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
                    stream_id,
                    error_code,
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
                        stream_id,
                        error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                    });
                }
                effects.push(Effect::StopQuicStream {
                    stream_id,
                    error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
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

        self.buffer_pending_stream_events(
            stream_id,
            vec![Effect::EmitStreamEvent {
                stream_id,
                event_type: EventType::StreamOpened,
                session_id: Some(self.id),
                direction: Some(direction),
                is_peer_initiated: Some(true),
                error_code: None,
            }],
        )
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
        request_id: RequestId,
        headers: Headers,
        status_code: u16,
        peer_max_field_section_size: Option<u64>,
        now: f64,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.is_client {
            debug!(
                "wt_session validate failed actual={} expected=false request_id={request_id} session_id={}",
                self.is_client, self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session validate failed".into(),
            });
            return effects;
        }

        if self.state != SessionState::Connecting {
            debug!(
                "wt_session validate failed actual={:?} expected=connecting request_id={request_id} session_id={}",
                self.state, self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            });
            return effects;
        }

        if !(300..=599).contains(&status_code) {
            debug!(
                "wt_session validate invalid actual={status_code} request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session validate invalid".into(),
            });
            return effects;
        }

        if !utils::is_valid_user_headers(&headers, false) {
            debug!(
                "h3_headers validate invalid request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_headers validate invalid".into(),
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
                "h3_headers validate exceeded expected=h3_field_string_size_limit request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_headers validate exceeded".into(),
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
                "h3_field_section validate exceeded actual={field_section_size} limit={peer_max_field_section_size} request_id={request_id} session_id={}",
                self.id
            );
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "h3_field_section validate exceeded".into(),
            });
            return effects;
        }

        debug!(
            "wt_session reject actual={:?} request_id={request_id} session_id={} err={status_code}",
            self.state, self.id
        );
        self.closed_at = Some(now);
        self.response_headers = Some(response_headers.clone());
        self.status_code = Some(status_code);
        self.state = SessionState::Closed;
        self.pending_datagrams.clear();

        effects.extend(self.abort_streams());
        while let Some(request_id) = self.pending_datagram_request_ids.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }

        effects.push(Effect::SendH3Headers {
            stream_id: self.id,
            headers: response_headers,
            end_stream: true,
        });
        effects.push(Effect::StopH3RequestStream {
            stream_id: self.id,
            error_code: ERR_H3_NO_ERROR,
        });
        effects.push(Effect::EmitSessionEvent {
            session_id: self.id,
            event_type: EventType::SessionClosed,
            path: None,
            headers: None,
            wt_available_protocols: None,
            wt_protocol: None,
            data: None,
            is_unidirectional: None,
            max_data: None,
            max_streams: None,
            ready_at: None,
            response_headers: self.response_headers.clone(),
            status_code: self.status_code,
            error_code: None,
            reason: None,
        });
        effects.push(Effect::CompleteUserRequest {
            request_id,
            result: RequestResult::None,
        });

        effects
    }

    pub(super) fn reset_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed request_id={request_id} session_id={} stream_id={stream_id}",
                self.id
            );
            return vec![Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            }];
        };

        let mut effects = stream.reset(request_id, error_code);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn send_datagram(&self, request_id: RequestId, data: Bytes) -> Vec<Effect> {
        if !matches!(
            self.state,
            SessionState::Connected | SessionState::Connecting | SessionState::Draining
        ) {
            debug!(
                "wt_session validate failed actual={:?} request_id={request_id} session_id={}",
                self.state, self.id
            );
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                reason: "wt_session validate failed".into(),
            }];
        }

        vec![Effect::SendH3Datagram {
            request_id,
            session_id: self.id,
            data,
        }]
    }

    pub(super) fn stop_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        error_code: ErrorCode,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed request_id={request_id} session_id={} stream_id={stream_id}",
                self.id
            );
            return vec![Effect::CompleteUserRequest {
                request_id,
                result: RequestResult::None,
            }];
        };

        let mut effects = stream.stop(request_id, error_code);
        effects.extend(self.handle_stream_closed(stream_id));

        effects
    }

    pub(super) fn write_stream(
        &mut self,
        stream_id: StreamId,
        request_id: RequestId,
        data: Bytes,
        end_stream: bool,
    ) -> Vec<Effect> {
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            debug!(
                "wt_stream resolve failed request_id={request_id} session_id={} stream_id={stream_id}",
                self.id
            );
            if data.is_empty() && end_stream {
                return vec![Effect::CompleteUserRequest {
                    request_id,
                    result: RequestResult::None,
                }];
            }
            return vec![Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Stream,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream resolve failed".into(),
            }];
        };

        let session_credit = if self.flow_control_negotiated {
            self.peer_max_data.saturating_sub(self.data_sent)
        } else {
            u64::MAX
        };

        let (mut effects, sent) = stream.write(request_id, data, end_stream, session_credit);
        let is_blocked = stream.is_blocked();

        self.data_sent += sent;

        if is_blocked && self.blocked_stream_ids.insert(stream_id) {
            self.queued_blocked_stream_ids.push_back(stream_id);
        }

        if let Some(effect) = self.emit_data_blocked() {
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

        while let Some(request_id) = self.blocked_stream_request_ids_bidi.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
            });
        }
        while let Some(request_id) = self.blocked_stream_request_ids_uni.pop_front() {
            effects.push(Effect::FailUserRequest {
                request_id,
                source: ErrorSource::Session,
                error_code: None,
                reason: "wt_session abort".into(),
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

    fn diagnostics_snapshot(&self) -> SessionDiagnostics {
        SessionDiagnostics {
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
        }
    }

    fn emit_data_blocked(&mut self) -> Option<Effect> {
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
            let mut buffer = BytesMut::with_capacity(8);
            if utils::write_varint(&mut buffer, self.peer_max_data).is_none() {
                debug!(
                    "varint encode failed actual={} session_id={}",
                    self.peer_max_data, self.id
                );
                return None;
            }

            return Some(Effect::SendH3Capsule {
                stream_id: self.id,
                capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
                capsule_value: buffer.freeze(),
                end_stream: false,
            });
        }

        None
    }

    fn emit_streams_blocked(&mut self, is_unidirectional: bool) -> Option<Effect> {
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

        let (opened, limit, is_blocked, last_streams_blocked_sent, capsule_type) =
            if is_unidirectional {
                (
                    self.local_streams_uni_opened,
                    self.peer_max_streams_uni,
                    !self.blocked_stream_request_ids_uni.is_empty(),
                    &mut self.last_streams_blocked_uni_sent,
                    WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
                )
            } else {
                (
                    self.local_streams_bidi_opened,
                    self.peer_max_streams_bidi,
                    !self.blocked_stream_request_ids_bidi.is_empty(),
                    &mut self.last_streams_blocked_bidi_sent,
                    WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
                )
            };

        if !is_blocked
            || opened < limit
            || last_streams_blocked_sent.is_some_and(|last| limit <= last)
        {
            return None;
        }

        let mut buffer = BytesMut::with_capacity(8);
        if utils::write_varint(&mut buffer, limit).is_none() {
            debug!("varint encode failed actual={limit} session_id={}", self.id);
            return None;
        }
        *last_streams_blocked_sent = Some(limit);

        Some(Effect::SendH3Capsule {
            stream_id: self.id,
            capsule_type,
            capsule_value: buffer.freeze(),
            end_stream: false,
        })
    }

    fn flush_blocked_writes(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.flow_control_negotiated && self.data_sent >= self.peer_max_data {
            return effects;
        }

        while let Some(stream_id) = self.queued_blocked_stream_ids.pop_front() {
            self.blocked_stream_ids.remove(&stream_id);

            let session_credit = if self.flow_control_negotiated {
                self.peer_max_data.saturating_sub(self.data_sent)
            } else {
                u64::MAX
            };

            if session_credit == 0 {
                self.queued_blocked_stream_ids.push_front(stream_id);
                self.blocked_stream_ids.insert(stream_id);
                break;
            }

            let Some(stream) = self.streams.get_mut(&stream_id) else {
                continue;
            };

            let (stream_effects, sent) = stream.flush_writes(session_credit);

            effects.extend(stream_effects);
            self.data_sent += sent;
        }

        if let Some(effect) = self.emit_data_blocked() {
            effects.push(effect);
        }

        effects
    }

    fn handle_stream_closed(&mut self, stream_id: StreamId) -> Vec<Effect> {
        if !self.streams.get(&stream_id).is_some_and(Stream::is_closed) {
            return Vec::new();
        }

        self.streams.remove(&stream_id);
        self.blocked_stream_ids.remove(&stream_id);

        let mut effects = self.buffer_pending_stream_events(
            stream_id,
            vec![Effect::EmitStreamEvent {
                stream_id,
                event_type: EventType::StreamClosed,
                session_id: None,
                direction: None,
                is_peer_initiated: None,
                error_code: None,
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

        while !self.pending_datagram_request_ids.is_empty()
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

        let new_limit = self.data_consumed.saturating_add(self.receive_window);
        let threshold = if force_send {
            0
        } else {
            self.receive_window / 2
        };

        if new_limit <= self.local_max_data.saturating_add(threshold) {
            return None;
        }

        let mut buffer = BytesMut::with_capacity(8);
        if utils::write_varint(&mut buffer, new_limit).is_none() {
            debug!(
                "varint encode failed actual={new_limit} session_id={}",
                self.id
            );
            return None;
        }

        self.local_max_data = new_limit;

        Some(Effect::SendH3Capsule {
            stream_id: self.id,
            capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
            capsule_value: buffer.freeze(),
            end_stream: false,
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

        let (current, closed, initial, capsule_type) = if is_unidirectional {
            (
                self.local_max_streams_uni,
                self.peer_streams_uni_closed,
                self.initial_max_streams_uni,
                WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
            )
        } else {
            (
                self.local_max_streams_bidi,
                self.peer_streams_bidi_closed,
                self.initial_max_streams_bidi,
                WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
            )
        };

        let new_limit = closed.saturating_add(initial);
        let threshold = if force_send { 0 } else { initial / 2 };

        if new_limit <= current || new_limit < current.saturating_add(threshold) {
            return None;
        }

        let mut buffer = BytesMut::with_capacity(8);
        if utils::write_varint(&mut buffer, new_limit).is_none() {
            debug!(
                "varint encode failed actual={new_limit} session_id={}",
                self.id
            );
            return None;
        }

        if is_unidirectional {
            self.local_max_streams_uni = new_limit;
        } else {
            self.local_max_streams_bidi = new_limit;
        }

        Some(Effect::SendH3Capsule {
            stream_id: self.id,
            capsule_type,
            capsule_value: buffer.freeze(),
            end_stream: false,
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

#[cfg(test)]
mod tests;

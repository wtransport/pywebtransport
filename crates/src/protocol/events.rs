//! Protocol event and effect definitions.

use std::borrow::Cow;

use bytes::Bytes;

use crate::common::types::{
    ConnectionHandle, ErrorCode, ErrorSource, EventType, Headers, RequestId, SessionId,
    StreamDirection, StreamId,
};
use crate::protocol::connection::ConnectionDiagnostics;
use crate::protocol::h3::H3Settings;
use crate::protocol::session::SessionDiagnostics;
use crate::protocol::stream::StreamDiagnostics;

#[derive(Clone, Debug)]
pub(crate) enum Effect {
    CloseH3RequestStream {
        stream_id: StreamId,
    },
    CloseQuicConnection {
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
    },
    CompleteUserRequest {
        request_id: RequestId,
        result: RequestResult,
    },
    CreateH3RequestStream {
        request_id: RequestId,
    },
    CreateH3WebTransportStream {
        request_id: RequestId,
        session_id: SessionId,
        is_unidirectional: bool,
    },
    CreateQuicStream {
        request_id: Option<RequestId>,
        session_id: Option<SessionId>,
        is_unidirectional: bool,
    },
    EmitConnectionEvent {
        connection_handle: ConnectionHandle,
        event_type: EventType,
        error_code: Option<ErrorCode>,
        reason: Option<Cow<'static, str>>,
    },
    EmitSessionEvent {
        session_id: SessionId,
        event_type: EventType,
        path: Option<String>,
        headers: Option<Headers>,
        wt_available_protocols: Option<Vec<String>>,
        wt_protocol: Option<String>,
        data: Option<Bytes>,
        is_unidirectional: Option<bool>,
        max_data: Option<u64>,
        max_streams: Option<u64>,
        ready_at: Option<f64>,
        response_headers: Option<Headers>,
        status_code: Option<u16>,
        error_code: Option<ErrorCode>,
        reason: Option<Cow<'static, str>>,
    },
    EmitStreamEvent {
        stream_id: StreamId,
        event_type: EventType,
        session_id: Option<SessionId>,
        direction: Option<StreamDirection>,
        is_peer_initiated: Option<bool>,
        error_code: Option<ErrorCode>,
    },
    FailUserRequest {
        request_id: RequestId,
        source: ErrorSource,
        error_code: Option<ErrorCode>,
        reason: Cow<'static, str>,
    },
    GetH3MaxDatagramSize {
        request_id: RequestId,
        session_id: SessionId,
    },
    GetQuicMaxDatagramSize {
        request_id: RequestId,
        header_length: usize,
    },
    GetTlsKeyingMaterial {
        request_id: RequestId,
        label: String,
        context: Bytes,
        length: u32,
    },
    ReceiveH3Capsule {
        stream_id: StreamId,
    },
    ReceiveQuicStreamData {
        stream_id: StreamId,
        max_size: u64,
    },
    ResetH3RequestStream {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    ResetQuicStream {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    SendH3Capsule {
        stream_id: StreamId,
        capsule_type: u64,
        capsule_value: Bytes,
        end_stream: bool,
    },
    SendH3Datagram {
        request_id: RequestId,
        session_id: SessionId,
        data: Bytes,
    },
    SendH3Goaway,
    SendH3Headers {
        stream_id: StreamId,
        headers: Headers,
        end_stream: bool,
    },
    SendQuicDatagram {
        request_id: RequestId,
        header: Bytes,
        payload: Bytes,
    },
    SendQuicStreamData {
        stream_id: StreamId,
        data: Bytes,
        end_stream: bool,
    },
    StopH3RequestStream {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    StopQuicStream {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum ProtocolEvent {
    H3CapsuleReceived {
        stream_id: StreamId,
        capsule_type: u64,
        capsule_value: Bytes,
    },
    H3DatagramReceived {
        session_id: SessionId,
        data: Bytes,
    },
    H3GoawayReceived,
    H3HeadersReceived {
        stream_id: StreamId,
        headers: Headers,
    },
    H3RequestStreamBlocked {
        request_id: RequestId,
    },
    H3RequestStreamClosed {
        stream_id: StreamId,
        error_code: Option<ErrorCode>,
    },
    H3RequestStreamCreated {
        request_id: RequestId,
        stream_id: StreamId,
    },
    H3RequestStreamRejected {
        stream_id: StreamId,
    },
    H3ResetStreamReceived {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    H3SettingsReceived {
        settings: H3Settings,
    },
    H3StopSendingReceived {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    H3WebTransportStreamBlocked {
        request_id: RequestId,
        session_id: SessionId,
        is_unidirectional: bool,
    },
    H3WebTransportStreamCreated {
        request_id: RequestId,
        stream_id: StreamId,
        session_id: SessionId,
        is_unidirectional: bool,
    },
    H3WebTransportStreamReceived {
        session_id: SessionId,
        stream_id: StreamId,
    },
    InternalCloseConnection,
    InternalPruneEarlyEvents,
    QuicConnectionClosed {
        error_code: ErrorCode,
        reason: Cow<'static, str>,
    },
    QuicConnectionEstablished,
    QuicDatagramReceived {
        data: Bytes,
    },
    QuicMaxStreamsReceived {
        is_unidirectional: bool,
    },
    QuicResetStreamReceived {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    QuicStopSendingReceived {
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    QuicStreamBlocked {
        request_id: Option<RequestId>,
        session_id: Option<SessionId>,
        is_unidirectional: bool,
    },
    QuicStreamCreated {
        request_id: Option<RequestId>,
        stream_id: StreamId,
        session_id: Option<SessionId>,
        is_unidirectional: bool,
    },
    QuicStreamDataAcknowledged {
        stream_id: StreamId,
    },
    QuicStreamDataReceived {
        stream_id: StreamId,
        data: Bytes,
        stream_ended: bool,
    },
    QuicStreamDataSent {
        stream_id: StreamId,
    },
    QuicStreamReceived {
        stream_id: StreamId,
    },
    UserAcceptSession {
        request_id: RequestId,
        session_id: SessionId,
        headers: Headers,
        wt_protocol: Option<String>,
    },
    UserCloseConnection {
        request_id: RequestId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
    },
    UserCloseSession {
        request_id: RequestId,
        session_id: SessionId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
    },
    UserCreateSession {
        request_id: RequestId,
        authority: String,
        path: String,
        headers: Headers,
        wt_available_protocols: Option<Vec<String>>,
    },
    UserCreateStream {
        request_id: RequestId,
        session_id: SessionId,
        is_unidirectional: bool,
    },
    UserDrainConnection {
        request_id: RequestId,
    },
    UserGetConnectionDiagnostics {
        request_id: RequestId,
    },
    UserGetKeyingMaterial {
        request_id: RequestId,
        session_id: SessionId,
        label: String,
        context: Bytes,
        length: u32,
    },
    UserGetMaxDatagramSize {
        request_id: RequestId,
        session_id: SessionId,
    },
    UserGetSessionDiagnostics {
        request_id: RequestId,
        session_id: SessionId,
    },
    UserGetStreamDiagnostics {
        request_id: RequestId,
        stream_id: StreamId,
    },
    UserReadDatagram {
        request_id: RequestId,
        session_id: SessionId,
    },
    UserReadStream {
        request_id: RequestId,
        stream_id: StreamId,
        max_size: u64,
    },
    UserRejectSession {
        request_id: RequestId,
        session_id: SessionId,
        headers: Headers,
        status_code: u16,
    },
    UserResetStream {
        request_id: RequestId,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    UserSendDatagram {
        request_id: RequestId,
        session_id: SessionId,
        data: Bytes,
    },
    UserStopStream {
        request_id: RequestId,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    UserWriteStream {
        request_id: RequestId,
        stream_id: StreamId,
        data: Bytes,
        end_stream: bool,
    },
}

#[allow(
    variant_size_differences,
    reason = "Optimized layout: 32B zero-copy hot-path vs 8B boxed cold-path."
)]
#[derive(Clone, Debug)]
pub(crate) enum RequestResult {
    ConnectionDiagnostics(Box<ConnectionDiagnostics>),
    ConnectionHandle(ConnectionHandle),
    Datagram(Bytes),
    KeyingMaterial(Bytes),
    MaxDatagramSize(u64),
    None,
    SessionDiagnostics(Box<SessionDiagnostics>),
    SessionId(SessionId),
    StreamData(Bytes),
    StreamDiagnostics(Box<StreamDiagnostics>),
    StreamId(StreamId),
}

#[cfg(test)]
mod tests;

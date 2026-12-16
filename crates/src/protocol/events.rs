//! Protocol event and effect definitions.

use std::borrow::Cow;

use bytes::Bytes;

use crate::common::types::{
    CommandId, ConnectionHandle, ErrorCode, ErrorSource, Headers, SessionId, StreamId,
};
use crate::protocol::connection::{ConnectionDiagnostics, ConnectionEvent};
use crate::protocol::h3::{H3Capsule, H3Settings};
use crate::protocol::session::{SessionDiagnostics, SessionEvent};
use crate::protocol::stream::{StreamDiagnostics, StreamEvent};

#[allow(
    variant_size_differences,
    reason = "Optimized layout: 32B zero-copy hot-path vs 8B boxed cold-path."
)]
#[derive(Clone, Debug)]
pub(crate) enum CommandResult {
    ConnectionDiagnostics(Box<ConnectionDiagnostics>),
    ConnectionHandle(ConnectionHandle),
    Datagram(Bytes),
    KeyingMaterial(Bytes),
    MaxDatagramSize(u64),
    None,
    PeerCertificates(Vec<Bytes>),
    SessionDiagnostics(Box<SessionDiagnostics>),
    SessionId(SessionId),
    StreamData(Bytes),
    StreamDiagnostics(Box<StreamDiagnostics>),
    StreamId(StreamId),
}

#[derive(Clone, Debug)]
pub(crate) enum Effect {
    CloseH3RequestStream {
        stream_id: StreamId,
    },
    CloseQuicConnection {
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        timeout: Option<f64>,
    },
    CompleteUserCommand {
        command_id: CommandId,
        result: CommandResult,
    },
    CreateH3RequestStream {
        command_id: CommandId,
    },
    CreateH3WebTransportStream {
        command_id: CommandId,
        is_unidirectional: bool,
        session_id: SessionId,
    },
    CreateQuicStream {
        command_id: Option<CommandId>,
        is_unidirectional: bool,
        session_id: Option<SessionId>,
    },
    EmitConnectionEvent {
        connection_handle: ConnectionHandle,
        event: ConnectionEvent,
    },
    EmitSessionEvent {
        event: SessionEvent,
        session_id: SessionId,
    },
    EmitStreamEvent {
        event: StreamEvent,
        stream_id: StreamId,
    },
    FailUserCommand {
        command_id: CommandId,
        error_code: Option<ErrorCode>,
        reason: Cow<'static, str>,
        source: ErrorSource,
    },
    GetH3MaxDatagramSize {
        command_id: CommandId,
        session_id: SessionId,
    },
    GetQuicMaxDatagramSize {
        command_id: CommandId,
        header_length: usize,
    },
    GetTlsKeyingMaterial {
        command_id: CommandId,
        context: Bytes,
        label: String,
        length: u32,
    },
    GetTlsPeerCertificates {
        command_id: CommandId,
    },
    ReceiveH3Capsule {
        stream_id: StreamId,
    },
    ReceiveQuicStopSending {
        stream_id: StreamId,
    },
    ReceiveQuicStreamData {
        max_size: u64,
        stream_id: StreamId,
    },
    ResetH3RequestStream {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    ResetQuicStream {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    SendH3Capsule {
        capsule: H3Capsule,
        end_stream: bool,
        stream_id: StreamId,
    },
    SendH3Datagram {
        command_id: CommandId,
        data: Bytes,
        session_id: SessionId,
    },
    SendH3Goaway,
    SendH3Headers {
        end_stream: bool,
        headers: Headers,
        stream_id: StreamId,
    },
    SendQuicDatagram {
        command_id: CommandId,
        header: Bytes,
        payload: Bytes,
    },
    SendQuicStreamData {
        data: Bytes,
        end_stream: bool,
        stream_id: StreamId,
    },
    StopH3RequestStream {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    StopQuicStream {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
}

#[derive(Clone, Debug)]
pub(crate) enum ProtocolEvent {
    H3CapsuleReceived {
        capsule: H3Capsule,
        stream_id: StreamId,
    },
    H3DatagramReceived {
        data: Bytes,
        session_id: SessionId,
    },
    H3GoawayReceived,
    H3HeadersReceived {
        headers: Headers,
        stream_id: StreamId,
    },
    H3RequestStreamBlocked {
        command_id: CommandId,
    },
    H3RequestStreamClosed {
        error_code: Option<ErrorCode>,
        stream_id: StreamId,
    },
    H3RequestStreamCreated {
        command_id: CommandId,
        stream_id: StreamId,
    },
    H3RequestStreamRejected {
        stream_id: StreamId,
    },
    H3ResetStreamReceived {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    H3SettingsReceived {
        settings: H3Settings,
    },
    H3StopSendingReceived {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    H3WebTransportStreamBlocked {
        command_id: CommandId,
        is_unidirectional: bool,
        session_id: SessionId,
    },
    H3WebTransportStreamCreated {
        command_id: CommandId,
        is_unidirectional: bool,
        session_id: SessionId,
        stream_id: StreamId,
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
    QuicConnectionEstablished {
        max_datagram_frame_size_received: bool,
    },
    QuicDatagramReceived {
        data: Bytes,
    },
    QuicMaxStreamsReceived {
        is_unidirectional: bool,
    },
    QuicResetStreamReceived {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    QuicStopSendingReceived {
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    QuicStreamBlocked {
        command_id: Option<CommandId>,
        is_unidirectional: bool,
        session_id: Option<SessionId>,
    },
    QuicStreamCreated {
        command_id: Option<CommandId>,
        is_unidirectional: bool,
        session_id: Option<SessionId>,
        stream_id: StreamId,
    },
    QuicStreamDataAcknowledged {
        stream_id: StreamId,
    },
    QuicStreamDataReceived {
        data: Bytes,
        stream_ended: bool,
        stream_id: StreamId,
    },
    QuicStreamDataSent {
        stream_id: StreamId,
    },
    QuicStreamReceived {
        stream_id: StreamId,
    },
    UserAcceptSession {
        command_id: CommandId,
        headers: Headers,
        session_id: SessionId,
        wt_protocol: Option<String>,
    },
    UserCancelCreateSessionCommand {
        command_id: CommandId,
    },
    UserCancelCreateStreamCommand {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserCloseConnection {
        command_id: CommandId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
    },
    UserCloseSession {
        command_id: CommandId,
        error_code: ErrorCode,
        reason: Option<Cow<'static, str>>,
        session_id: SessionId,
    },
    UserCreateSession {
        command_id: CommandId,
        headers: Headers,
        path: String,
        wt_available_protocols: Option<Vec<String>>,
    },
    UserCreateStream {
        command_id: CommandId,
        is_unidirectional: bool,
        session_id: SessionId,
    },
    UserDrainConnection {
        command_id: CommandId,
    },
    UserDrainSession {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserGetConnectionDiagnostics {
        command_id: CommandId,
    },
    UserGetKeyingMaterial {
        command_id: CommandId,
        context: Bytes,
        label: String,
        length: u32,
        session_id: SessionId,
    },
    UserGetMaxDatagramSize {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserGetPeerCertificates {
        command_id: CommandId,
    },
    UserGetSessionDiagnostics {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserGetStreamDiagnostics {
        command_id: CommandId,
        stream_id: StreamId,
    },
    UserReadDatagram {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserReadStream {
        command_id: CommandId,
        max_size: u64,
        stream_id: StreamId,
    },
    UserRejectSession {
        command_id: CommandId,
        headers: Headers,
        session_id: SessionId,
        status_code: u16,
    },
    UserResetStream {
        command_id: CommandId,
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    UserSendDatagram {
        command_id: CommandId,
        data: Bytes,
        session_id: SessionId,
    },
    UserStopStream {
        command_id: CommandId,
        error_code: ErrorCode,
        stream_id: StreamId,
    },
    UserWriteStream {
        command_id: CommandId,
        data: Bytes,
        end_stream: bool,
        stream_id: StreamId,
    },
}

#[cfg(test)]
mod tests;

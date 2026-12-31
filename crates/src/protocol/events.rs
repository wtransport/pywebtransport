//! Protocol event and effect definitions.

use std::borrow::Cow;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::Bytes;

use crate::common::types::{
    ApplicationErrorCode, CommandId, ConnectionHandle, ConnectionTermination, H3ErrorCode, Headers,
    QuicErrorCode, SessionId, StreamId,
};
use crate::protocol::connection::{ConnectionDiagnostics, ConnectionEvent};
use crate::protocol::h3::{H3Capsule, H3Settings};
use crate::protocol::session::{SessionDiagnostics, SessionEvent};
use crate::protocol::stream::{StreamDiagnostics, StreamEvent};

#[derive(Clone, Debug)]
pub(crate) enum CommandError {
    Cancelled,
    ConnectionTerminated {
        error: Option<Arc<ConnectionError>>,
    },
    Invalid,
    SessionTerminated {
        error: Option<Arc<SessionError>>,
    },
    StreamTerminated {
        error_code: Option<ApplicationErrorCode>,
    },
}

#[allow(
    variant_size_differences,
    reason = "Optimized layout: 32B zero-copy hot-path vs 8B boxed cold-path."
)]
#[derive(Clone, Debug)]
pub(crate) enum CommandResult {
    ConnectionDiagnostics(Box<ConnectionDiagnostics>),
    ConnectionHandle(ConnectionHandle),
    Datagram(Bytes),
    DatagramSent(bool),
    KeyingMaterial(Bytes),
    MaxDatagramSize(u64),
    None,
    PeerCertificates(Vec<Bytes>),
    RemoteAddress(SocketAddr),
    SessionDiagnostics(Box<SessionDiagnostics>),
    SessionId(SessionId),
    StreamData(Bytes),
    StreamDiagnostics(Box<StreamDiagnostics>),
    StreamId(StreamId),
}

#[derive(Debug)]
pub(crate) struct ConnectionError {
    pub(crate) h3_error_code: Option<H3ErrorCode>,
    pub(crate) quic_error_code: Option<QuicErrorCode>,
    pub(crate) reason: Option<Cow<'static, str>>,
    pub(crate) termination: ConnectionTermination,
}

#[derive(Clone, Debug)]
pub(crate) enum Effect {
    CloseH3RequestStream {
        stream_id: StreamId,
    },
    CloseQuicConnection {
        error_code: H3ErrorCode,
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
        error: CommandError,
        reason: Cow<'static, str>,
    },
    GetH3MaxDatagramSize {
        command_id: CommandId,
        session_id: SessionId,
    },
    GetQuicMaxDatagramSize {
        command_id: CommandId,
        header_length: usize,
    },
    GetQuicRemoteAddress {
        command_id: CommandId,
    },
    GetTlsKeyingMaterial {
        command_id: CommandId,
        context: Bytes,
        label: String,
        length: u16,
    },
    GetTlsPeerCertificates {
        command_id: CommandId,
    },
    ReceiveH3Capsule {
        stream_id: StreamId,
    },
    ReceiveQuicResetStream {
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
        error_code: H3ErrorCode,
        stream_id: StreamId,
    },
    ResetQuicStream {
        error_code: H3ErrorCode,
        stream_id: StreamId,
    },
    ReturnUserCommand {
        command_id: CommandId,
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
        command_id: Option<CommandId>,
        data: Bytes,
        end_stream: bool,
        stream_id: StreamId,
    },
    StopH3RequestStream {
        error_code: H3ErrorCode,
        stream_id: StreamId,
    },
    StopQuicStream {
        error_code: H3ErrorCode,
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
        error_code: Option<H3ErrorCode>,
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
        error_code: H3ErrorCode,
        stream_id: StreamId,
    },
    H3SettingsReceived {
        settings: H3Settings,
    },
    H3StopSendingReceived {
        error_code: H3ErrorCode,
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
        error: Arc<ConnectionError>,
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
        error_code: H3ErrorCode,
        stream_id: StreamId,
    },
    QuicStopSendingReceived {
        error_code: H3ErrorCode,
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
    QuicStreamDataBlocked {
        stream_id: StreamId,
        unsent_length: usize,
    },
    QuicStreamDataReceived {
        data: Bytes,
        stream_ended: bool,
        stream_id: StreamId,
    },
    QuicStreamDataSent {
        stream_id: StreamId,
    },
    QuicStreamDataUnblocked {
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
        error_code: H3ErrorCode,
        reason: Option<Cow<'static, str>>,
    },
    UserCloseSession {
        command_id: CommandId,
        error_code: ApplicationErrorCode,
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
        length: u16,
        session_id: SessionId,
    },
    UserGetMaxDatagramSize {
        command_id: CommandId,
        session_id: SessionId,
    },
    UserGetPeerCertificates {
        command_id: CommandId,
    },
    UserGetRemoteAddress {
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
        error_code: ApplicationErrorCode,
        stream_id: StreamId,
    },
    UserSendDatagram {
        command_id: CommandId,
        data: Bytes,
        session_id: SessionId,
    },
    UserStopStream {
        command_id: CommandId,
        error_code: ApplicationErrorCode,
        stream_id: StreamId,
    },
    UserWriteStream {
        command_id: CommandId,
        data: Bytes,
        end_stream: bool,
        stream_id: StreamId,
    },
}

#[derive(Debug)]
pub(crate) struct SessionError {
    pub(crate) error_code: Option<ApplicationErrorCode>,
    pub(crate) reason: Option<String>,
    pub(crate) response_headers: Option<Headers>,
    pub(crate) status_code: Option<u16>,
}

#[cfg(test)]
mod tests;

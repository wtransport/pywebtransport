//! Common types.

use bytes::Bytes;

pub(crate) type ApplicationErrorCode = u32;
pub(crate) type CommandId = u64;
pub(crate) type ConnectionHandle = u64;
pub(crate) type H3ErrorCode = u64;
pub(crate) type Headers = Vec<(Bytes, Bytes)>;
pub(crate) type QuicErrorCode = u64;
pub(crate) type SessionId = u64;
pub(crate) type StreamId = u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectionState {
    Closed,
    Closing,
    Connected,
    Connecting,
    Handshaking,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectionTermination {
    IdleTimeout,
    LocalClose,
    PeerClose,
    StatelessReset,
    VersionNegotiation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionState {
    Closed,
    Closing,
    Connected,
    Connecting,
    Draining,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamDirection {
    Bidirectional,
    ReceiveOnly,
    SendOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamReceiveState {
    DataRead,
    DataReceived,
    Receive,
    ResetRead,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StreamSendState {
    DataReceived,
    DataSent,
    Ready,
    ResetSent,
}

#[cfg(test)]
mod tests;

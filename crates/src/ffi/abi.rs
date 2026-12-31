//! FFI ABI definitions.

use pyo3::prelude::*;

pub(super) const ABI_VERSION: u8 = 11;
pub(super) const COMMAND_FAILED: u8 = 0x00;
pub(super) const COMPLETE_USER_COMMAND: u8 = 0x01;
pub(super) const CONNECTION_CLOSED: u8 = 0x02;
pub(super) const CONNECTION_EFFECTS: u8 = 0x03;
pub(super) const CONNECTION_ESTABLISHED: u8 = 0x04;
pub(super) const CONNECTION_MAX_STREAMS_BIDI_UPDATED: u8 = 0x05;
pub(super) const CONNECTION_MAX_STREAMS_UNI_UPDATED: u8 = 0x06;
pub(super) const CONNECTION_SPAWNED: u8 = 0x07;
pub(super) const EMIT_CONNECTION_EVENT: u8 = 0x08;
pub(super) const EMIT_SESSION_EVENT: u8 = 0x09;
pub(super) const EMIT_STREAM_EVENT: u8 = 0x0A;
pub(super) const FAIL_USER_COMMAND: u8 = 0x0B;
pub(super) const REACTOR_SHUTDOWN: u8 = 0x0C;
pub(super) const RETURN_USER_COMMAND: u8 = 0x0D;
pub(super) const SESSION_CLOSED: u8 = 0x0E;
pub(super) const SESSION_DATA_BLOCKED: u8 = 0x0F;
pub(super) const SESSION_DRAINING: u8 = 0x10;
pub(super) const SESSION_MAX_DATA_UPDATED: u8 = 0x11;
pub(super) const SESSION_MAX_STREAMS_BIDI_UPDATED: u8 = 0x12;
pub(super) const SESSION_MAX_STREAMS_UNI_UPDATED: u8 = 0x13;
pub(super) const SESSION_PENDING: u8 = 0x14;
pub(super) const SESSION_READY: u8 = 0x15;
pub(super) const SESSION_REQUEST_RECEIVED: u8 = 0x16;
pub(super) const SESSION_STREAMS_BLOCKED_BIDI: u8 = 0x17;
pub(super) const SESSION_STREAMS_BLOCKED_UNI: u8 = 0x18;
pub(super) const STREAM_ALL_DATA_COMMITTED: u8 = 0x19;
pub(super) const STREAM_CLOSED: u8 = 0x1A;
pub(super) const STREAM_OPENED: u8 = 0x1B;
pub(super) const STREAM_RESET_RECEIVED: u8 = 0x1C;
pub(super) const STREAM_STOP_SENDING_RECEIVED: u8 = 0x1D;
pub(super) const USER_ACCEPT_SESSION: u8 = 0x1E;
pub(super) const USER_CANCEL_CREATE_SESSION_COMMAND: u8 = 0x1F;
pub(super) const USER_CANCEL_CREATE_STREAM_COMMAND: u8 = 0x20;
pub(super) const USER_CLOSE_CONNECTION: u8 = 0x21;
pub(super) const USER_CLOSE_SESSION: u8 = 0x22;
pub(super) const USER_CREATE_SESSION: u8 = 0x23;
pub(super) const USER_CREATE_STREAM: u8 = 0x24;
pub(super) const USER_DRAIN_CONNECTION: u8 = 0x25;
pub(super) const USER_DRAIN_SESSION: u8 = 0x26;
pub(super) const USER_GET_CONNECTION_DIAGNOSTICS: u8 = 0x27;
pub(super) const USER_GET_KEYING_MATERIAL: u8 = 0x28;
pub(super) const USER_GET_MAX_DATAGRAM_SIZE: u8 = 0x29;
pub(super) const USER_GET_PEER_CERTIFICATES: u8 = 0x2A;
pub(super) const USER_GET_REMOTE_ADDRESS: u8 = 0x2B;
pub(super) const USER_GET_SESSION_DIAGNOSTICS: u8 = 0x2C;
pub(super) const USER_GET_STREAM_DIAGNOSTICS: u8 = 0x2D;
pub(super) const USER_READ_DATAGRAM: u8 = 0x2E;
pub(super) const USER_READ_STREAM: u8 = 0x2F;
pub(super) const USER_REJECT_SESSION: u8 = 0x30;
pub(super) const USER_RESET_STREAM: u8 = 0x31;
pub(super) const USER_SEND_DATAGRAM: u8 = 0x32;
pub(super) const USER_STOP_STREAM: u8 = 0x33;
pub(super) const USER_WRITE_STREAM: u8 = 0x34;

pub(super) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("ABI_VERSION", ABI_VERSION)?;

    Ok(())
}

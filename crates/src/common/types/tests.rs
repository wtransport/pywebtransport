//! Unit tests for the `crate::common::types` module.

use bytes::Bytes;

use super::*;

#[test]
fn test_connection_state_traits_behavior_success() {
    let state = ConnectionState::Connected;

    let state_copy = state;
    let debug_output = format!("{state:?}");

    assert_eq!(state, state_copy);
    assert_eq!(debug_output, "Connected");
}

#[test]
fn test_connection_termination_traits_behavior_success() {
    let termination = ConnectionTermination::PeerClose;

    let termination_copy = termination;
    let debug_output = format!("{termination:?}");

    assert_eq!(termination, termination_copy);
    assert_eq!(debug_output, "PeerClose");
}

#[test]
fn test_session_state_traits_behavior_success() {
    let state = SessionState::Connected;

    let state_copy = state;
    let debug_output = format!("{state:?}");

    assert_eq!(state, state_copy);
    assert_eq!(debug_output, "Connected");
}

#[test]
fn test_stream_direction_traits_behavior_success() {
    let direction = StreamDirection::Bidirectional;

    let direction_copy = direction;
    let debug_output = format!("{direction:?}");

    assert_eq!(direction, direction_copy);
    assert_eq!(debug_output, "Bidirectional");
}

#[test]
fn test_stream_receive_state_traits_behavior_success() {
    let state = StreamReceiveState::ResetRead;

    let state_copy = state;
    let debug_output = format!("{state:?}");

    assert_eq!(state, state_copy);
    assert_eq!(debug_output, "ResetRead");
}

#[test]
fn test_stream_send_state_traits_behavior_success() {
    let state = StreamSendState::ResetSent;

    let state_copy = state;
    let debug_output = format!("{state:?}");

    assert_eq!(state, state_copy);
    assert_eq!(debug_output, "ResetSent");
}

#[test]
fn test_type_aliases_instantiation_and_usage_success() {
    let connection_handle: ConnectionHandle = 42;
    let h3_error_code: H3ErrorCode = 404;
    let headers: Headers = vec![(Bytes::from("content-type"), Bytes::from("application/json"))];
    let command_id: CommandId = 1001;
    let session_id: SessionId = 500;
    let stream_id: StreamId = 8;

    assert_eq!(connection_handle, 42);
    assert_eq!(h3_error_code, 404);
    assert_eq!(headers.len(), 1);
    assert_eq!(
        headers.first().map(|(key, _)| key),
        Some(&Bytes::from("content-type"))
    );
    assert_eq!(command_id, 1001);
    assert_eq!(session_id, 500);
    assert_eq!(stream_id, 8);
}

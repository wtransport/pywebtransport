//! Unit tests for the `crate::protocol::session` module.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use rstest::{fixture, rstest};

use super::*;
use crate::common::constants::{
    ERR_H3_GREASE, ERR_H3_MESSAGE_ERROR, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED,
    ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED, ERR_WT_FLOW_CONTROL_ERROR,
    ERR_WT_SESSION_GONE, QUIC_VARINT_LIMIT, WT_CLOSE_REASON_SIZE_LIMIT, WT_PROTOCOL,
    WT_STREAMS_LIMIT,
};
use crate::common::types::{
    ConnectionTermination, H3ErrorCode, Headers, SessionState, StreamDirection, StreamId,
};
use crate::protocol::events::{CommandError, CommandResult, ConnectionError, Effect, SessionError};
use crate::protocol::h3::H3Capsule;
use crate::protocol::stream::StreamEvent;
use crate::protocol::utilities;

#[fixture]
fn fixture_client_session(
    fixture_headers: Headers,
    fixture_wt_available_protocols: Vec<String>,
) -> Session {
    Session::new(
        100,
        "/test".to_owned(),
        fixture_headers,
        Some(fixture_wt_available_protocols),
        true,
        SessionParameters {
            flow_control_negotiated: true,
            initial_max_data: 4 * 1024 * 1024,
            initial_max_streams_bidi: 10,
            initial_max_streams_uni: 10,
            max_pending_datagrams: 100,
            max_pending_streams: 10,
            peer_max_data: 4 * 1024 * 1024,
            peer_max_streams_bidi: 10,
            peer_max_streams_uni: 10,
            pending_datagram_ttl: None,
            receive_window: 4 * 1024 * 1024,
        },
        0.0,
    )
}

#[fixture]
fn fixture_connection_error() -> Arc<ConnectionError> {
    Arc::new(ConnectionError {
        h3_error_code: None,
        quic_error_code: None,
        reason: None,
        termination: ConnectionTermination::IdleTimeout,
    })
}

#[fixture]
fn fixture_headers() -> Headers {
    vec![]
}

#[fixture]
fn fixture_server_session(
    fixture_headers: Headers,
    fixture_wt_available_protocols: Vec<String>,
) -> Session {
    Session::new(
        100,
        "/test".to_owned(),
        fixture_headers,
        Some(fixture_wt_available_protocols),
        false,
        SessionParameters {
            flow_control_negotiated: true,
            initial_max_data: 4 * 1024 * 1024,
            initial_max_streams_bidi: 10,
            initial_max_streams_uni: 10,
            max_pending_datagrams: 100,
            max_pending_streams: 10,
            peer_max_data: 4 * 1024 * 1024,
            peer_max_streams_bidi: 10,
            peer_max_streams_uni: 10,
            pending_datagram_ttl: None,
            receive_window: 4 * 1024 * 1024,
        },
        0.0,
    )
}

#[fixture]
fn fixture_session_error() -> Arc<SessionError> {
    Arc::new(SessionError {
        error_code: Some(42),
        reason: Some("bye".to_owned()),
        response_headers: None,
        status_code: None,
    })
}

#[fixture]
fn fixture_wt_available_protocols() -> Vec<String> {
    vec!["h3".to_owned()]
}

#[rstest]
fn test_abort_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.abort(ERR_H3_MESSAGE_ERROR);

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    reason: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_abort_already_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.abort(0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_abort_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.abort(0);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_abort_discards_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.abort(ERR_H3_REQUEST_CANCELLED);

    assert!(!fixture_server_session.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    reason: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_abort_fails_pending_read_datagram_commands(mut fixture_server_session: Session) {
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.abort(0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.error_code.is_none() && reason == "wt_session abort"
        )
    }));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_abort_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.abort(ERR_H3_REQUEST_CANCELLED);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            }
        ]
    ));
}

#[rstest]
fn test_accept_session_after_peer_session_gone_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(0, 1.0);
    fixture_server_session.receive_stop_sending(0, ERR_WT_SESSION_GONE);

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(fixture_server_session.error.is_none());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::CompleteUserCommand {
                command_id: 500,
                result: CommandResult::None,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                stream_id: 0,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::StopSendingReceived { error_code: None },
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::CloseH3RequestStream { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_accept_session_appends_headers(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from("server"), Bytes::from("pywebtransport"))];

    let effects = fixture_server_session.accept(500, headers, None, None, 1.0);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers { .. })
    ));

    if let Some(Effect::SendH3Headers { headers, .. }) = effects.first() {
        assert_eq!(
            headers,
            &vec![
                (Bytes::from(":status"), Bytes::from("200")),
                (Bytes::from("server"), Bytes::from("pywebtransport")),
            ]
        );
    }
}

#[rstest]
fn test_accept_session_client_failure(mut fixture_client_session: Session) {
    let effects = fixture_client_session.accept(500, vec![], None, None, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate invalid");
    }
}

#[rstest]
fn test_accept_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utilities::field_size(b":status", b"200") - 1;

    let effects =
        fixture_server_session.accept(500, vec![], None, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate exceeded");
    }
}

#[rstest]
fn test_accept_session_field_section_within_peer_limit_success(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utilities::field_size(b":status", b"200");

    let effects =
        fixture_server_session.accept(500, vec![], None, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers { .. })
    ));
}

#[rstest]
fn test_accept_session_invalid_headers_failure(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from("content-length"), Bytes::from("0"))];

    let effects = fixture_server_session.accept(500, headers, None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate invalid");
    }
}

#[rstest]
fn test_accept_session_replays_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"first"), 1.0, 1.0);
    fixture_server_session.receive_datagram(Bytes::from_static(b"second"), 1.0, 1.0);
    fixture_server_session.read_datagram(600, 1.0);
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.receive_stop_sending(4, 0);

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
    assert!(fixture_server_session.pending_streams.is_empty());

    let has_datagram_result = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::CompleteUserCommand {
                command_id: 600,
                result: CommandResult::Datagram(data),
            } if data.as_ref() == b"first"
        )
    });
    let stream_events: Vec<_> = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::EmitStreamEvent {
                event,
                stream_id: 4,
            } => Some(event),
            _ => None,
        })
        .collect();

    assert!(has_datagram_result);
    assert!(matches!(
        stream_events.as_slice(),
        [
            StreamEvent::Opened { .. },
            StreamEvent::StopSendingReceived { .. }
        ]
    ));
}

#[rstest]
#[case::consumed(95, Some((4 * 1024 * 1024) + 95), 100)]
#[case::unconsumed(0, Some(4 * 1024 * 1024), 100)]
#[case::within_threshold(0, None, 2 * 1024 * 1024)]
fn test_accept_session_replenishes_data_credit(
    mut fixture_server_session: Session,
    #[case] data_length: usize,
    #[case] expected: Option<u64>,
    #[case] local_max_data: u64,
) {
    fixture_server_session.local_max_data = local_max_data;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.read_stream(1, 501, 100);

    let data = Bytes::from(vec![0u8; data_length]);
    let effects = fixture_server_session.receive_stream_data(1, data, true);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 501,
            ..
        }]
    ));

    let effects = fixture_server_session.accept(502, vec![], None, None, 1.0);

    assert_eq!(
        fixture_server_session.local_max_data,
        expected.unwrap_or(local_max_data)
    );
    assert_eq!(
        matches!(
            effects.last(),
            Some(Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            })
        ),
        expected.is_some()
    );
}

#[rstest]
#[case::bidirectional(false, 4)]
#[case::unidirectional(true, 2)]
fn test_accept_session_replenishes_streams_credit(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
    #[case] stream_id: u64,
) {
    fixture_server_session.max_pending_streams = 0;

    for index in 0..5 {
        let effects = fixture_server_session.receive_stream(stream_id + index * 4, 1.0);

        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, Effect::SendH3Capsule { .. }))
        );
    }

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::CompleteUserCommand { .. },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: emitted_is_unidirectional,
                    max_streams: 15,
                },
                ..
            }
        ] if *emitted_is_unidirectional == is_unidirectional
    ));
}

#[rstest]
fn test_accept_session_server_success(mut fixture_server_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("200"))];

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);
    assert!(fixture_server_session.ready_at.is_some());
    assert_eq!(
        fixture_server_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_server_session.status_code, Some(200));
    assert!(fixture_server_session.wt_protocol.is_none());

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    response_headers: emitted_response_headers,
                    status_code: 200,
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_accept_session_signals_data_blocked(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;

    let effects =
        fixture_server_session.write_stream(1, 501, Bytes::from_static(b"blocked"), false);

    assert!(fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(effects.is_empty());

    let effects = fixture_server_session.accept(502, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::CompleteUserCommand { .. },
            Effect::SendH3Capsule {
                capsule: H3Capsule::DataBlocked { max_data },
                ..
            }
        ] if *max_data == 4 * 1024 * 1024
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_accept_session_signals_streams_blocked(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
) {
    for command_id in 500..510 {
        fixture_server_session.create_stream(command_id, is_unidirectional);
    }

    let effects = fixture_server_session.create_stream(510, is_unidirectional);

    assert!(effects.is_empty());

    let effects = fixture_server_session.accept(511, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::CompleteUserCommand { .. },
            Effect::SendH3Capsule {
                capsule: H3Capsule::StreamsBlocked {
                    is_unidirectional: emitted_is_unidirectional,
                    max_streams: 10,
                },
                ..
            }
        ] if *emitted_is_unidirectional == is_unidirectional
    ));
}

#[rstest]
fn test_accept_session_skips_data_blocked_after_stream_reset(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"blocked"), false);
    fixture_server_session.reset_stream(1, 502, 0);

    let effects = fixture_server_session.accept(503, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ]
    ));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_accept_session_terminated_failure(
    mut fixture_client_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_client_session.error = Some(fixture_session_error);
    fixture_client_session.state = state;

    let effects = fixture_client_session.accept(500, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_accept_session_with_invalid_wt_protocol_failure(mut fixture_server_session: Session) {
    let effects =
        fixture_server_session.accept(500, vec![], Some("bad\nproto".to_owned()), None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(fixture_server_session.ready_at.is_none());

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_protocol encode invalid");
    }
}

#[rstest]
fn test_accept_session_with_unoffered_wt_protocol_failure(mut fixture_server_session: Session) {
    let effects = fixture_server_session.accept(500, vec![], Some("h2".to_owned()), None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_protocol validate invalid");
    }
}

#[rstest]
fn test_accept_session_with_wt_protocol_success(mut fixture_server_session: Session) {
    let effects = fixture_server_session.accept(500, vec![], Some("h3".to_owned()), None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);
    assert_eq!(fixture_server_session.wt_protocol, Some("h3".to_owned()));

    let has_protocol_header = effects.iter().any(|effect| {
        if let Effect::SendH3Headers { headers, .. } = effect {
            headers.iter().any(|(key, value)| {
                key.as_ref() == WT_PROTOCOL && String::from_utf8_lossy(value).contains("\"h3\"")
            })
        } else {
            false
        }
    });

    assert!(has_protocol_header);
}

#[rstest]
fn test_accept_session_without_wt_available_protocols_failure(mut fixture_server_session: Session) {
    fixture_server_session.wt_available_protocols = None;

    let effects = fixture_server_session.accept(500, vec![], Some("h3".to_owned()), None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_protocol validate invalid");
    }
}

#[rstest]
#[case::connected(SessionState::Connected)]
#[case::draining(SessionState::Draining)]
fn test_accept_session_wrong_state_failure(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_cancel_create_stream_command_fails_blocked_command(
    mut fixture_client_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;
    fixture_client_session.local_streams_uni_opened = 10;
    fixture_client_session.create_stream(500, is_unidirectional);
    fixture_client_session.create_stream(501, is_unidirectional);

    let effects = fixture_client_session.cancel_create_stream_command(500);

    let blocked_create_stream_command_ids = if is_unidirectional {
        &fixture_client_session.blocked_create_stream_command_ids_uni
    } else {
        &fixture_client_session.blocked_create_stream_command_ids_bidi
    };
    assert_eq!(blocked_create_stream_command_ids.len(), 1);
    assert_eq!(blocked_create_stream_command_ids.first(), Some(&501));
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::Cancelled,
            reason,
        }] if reason == "wt_stream create failed"
    ));
}

#[rstest]
fn test_cancel_create_stream_command_not_found(mut fixture_client_session: Session) {
    let effects = fixture_client_session.cancel_create_stream_command(500);

    assert!(effects.is_empty());
}

#[rstest]
fn test_close_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.close(500, 404, Some("not found".into()));

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: None,
            reason: None,
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    reason: None,
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand {
                command_id: 500,
                result: CommandResult::None,
            }
        ]
    ));
}

#[rstest]
fn test_close_already_closed_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.close(500, 0, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand { .. }]
    ));
}

#[rstest]
fn test_close_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.close(500, 0, None);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_close_closing_session(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);
    let effects = fixture_server_session.close(500, 0, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand { .. }]
    ));
}

#[rstest]
fn test_close_connecting_client_session_success(mut fixture_client_session: Session) {
    let effects = fixture_client_session.close(500, 0, None);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseH3RequestStream { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ]
    ));
}

#[rstest]
fn test_close_connecting_server_session_cancels_request(mut fixture_server_session: Session) {
    let effects = fixture_server_session.close(500, 404, Some("not found".into()));

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: None,
            reason: None,
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    reason: None,
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand {
                command_id: 500,
                result: CommandResult::None,
            }
        ]
    ));
}

#[rstest]
fn test_close_fails_pending_read_datagram_commands(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.close(500, 0, None);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.error_code == Some(0) && reason == "wt_session close"
        )
    }));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_close_session_aborts_pending_commands(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;
    fixture_client_session.local_streams_uni_opened = 10;

    fixture_client_session.create_stream(501, false);
    fixture_client_session.create_stream(502, true);

    let effects = fixture_client_session.close(500, 0, None);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 501,
                error: CommandError::SessionTerminated { .. },
                reason,
            } if reason == "wt_session close"
        )
    }));
    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 502,
                error: CommandError::SessionTerminated { .. },
                reason,
            } if reason == "wt_session close"
        )
    }));
}

#[rstest]
fn test_close_session_aborts_streams(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 1, false, 1.0);
    fixture_server_session.handle_stream_created(5, 2, false, 1.0);

    let effects = fixture_server_session.close(500, 0, None);

    let aborts = effects
        .iter()
        .filter(|effect| matches!(effect, Effect::ResetQuicStream { .. }))
        .count();
    assert_eq!(aborts, 2);
    assert!(fixture_server_session.streams.is_empty());
}

#[rstest]
fn test_close_session_aborts_streams_by_direction(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 1, false, 1.0);
    fixture_server_session.receive_stream(2, 1.0);

    let effects = fixture_server_session.close(500, 0, None);

    let resets = effects
        .iter()
        .filter(|effect| matches!(effect, Effect::ResetQuicStream { .. }))
        .count();
    let stops = effects
        .iter()
        .filter(|effect| matches!(effect, Effect::StopQuicStream { .. }))
        .count();

    assert_eq!(resets, 1);
    assert_eq!(stops, 2);
    assert!(fixture_server_session.streams.is_empty());
}

#[rstest]
fn test_close_session_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let error_code = 0;

    let effects = fixture_server_session.close(500, error_code, None);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(0),
            reason: Some(reason),
            ..
        }) if reason.is_empty()
    ));

    let has_clean_close = effects
        .iter()
        .any(|effect| matches!(effect, Effect::CloseH3RequestStream { .. }));
    assert!(has_clean_close);
}

#[rstest]
fn test_close_session_with_error_code_capsule(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.close(500, 404, None);

    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(404),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::CloseSession {
                    error_code: 404,
                    reason: capsule_reason,
                },
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: Some(404),
                    reason: Some(reason),
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ] if capsule_reason.is_empty() && reason.is_empty()
    ));
}

#[rstest]
fn test_close_session_with_long_reason_truncation(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let long_reason = "あ".repeat(1000);
    let effects = fixture_server_session.close(500, 404, Some(long_reason.into()));

    let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(1024);

    let has_valid_capsule = effects.iter().any(|effect| {
        if let Effect::SendH3Capsule {
            capsule: H3Capsule::CloseSession { reason, .. },
            end_stream,
            ..
        } = effect
        {
            let is_end = *end_stream;
            let is_length_valid = reason.len() <= limit;

            is_end && is_length_valid
        } else {
            false
        }
    });

    assert!(has_valid_capsule);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            reason: Some(reason),
            ..
        }) if *reason == "あ".repeat(341)
    ));
}

#[rstest]
fn test_close_session_with_reason_capsule(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.close(500, 0, Some("not found".into()));

    assert_eq!(fixture_server_session.state, SessionState::Closing);

    let has_close_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::CloseSession {
                    error_code: 0,
                    reason,
                },
                ..
            } if reason == "not found"
        )
    });
    assert!(has_close_capsule);
}

#[rstest]
fn test_create_stream_debounce_streams_blocked_bidi_capsule(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;

    let effects1 = fixture_client_session.create_stream(500, false);
    assert!(effects1.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: false,
                ..
            },
            ..
        }
    )));

    let effects2 = fixture_client_session.create_stream(501, false);
    assert!(!effects2.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: false,
                ..
            },
            ..
        }
    )));
}

#[rstest]
fn test_create_stream_debounce_streams_blocked_uni_capsule(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_uni_opened = 10;

    let effects1 = fixture_client_session.create_stream(500, true);
    assert!(effects1.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: true,
                ..
            },
            ..
        }
    )));

    let effects2 = fixture_client_session.create_stream(501, true);
    assert!(!effects2.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: true,
                ..
            },
            ..
        }
    )));
}

#[rstest]
fn test_create_stream_flow_control_disabled_bypasses_limit(mut fixture_client_session: Session) {
    fixture_client_session.flow_control_negotiated = false;
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;

    let effects = fixture_client_session.create_stream(500, false);

    assert_eq!(fixture_client_session.local_streams_bidi_opened, 11);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream {
            session_id: 100,
            ..
        }]
    ));
}

#[rstest]
fn test_create_stream_limit_reached_client_blocking(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;

    let effects = fixture_client_session.create_stream(500, false);

    assert_eq!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: false,
                ..
            },
            ..
        }]
    ));
}

#[rstest]
fn test_create_stream_limit_reached_server_blocking(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_streams_bidi_opened = 10;

    let effects = fixture_server_session.create_stream(500, false);

    assert_eq!(
        fixture_server_session
            .blocked_create_stream_command_ids_bidi
            .len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: false,
                ..
            },
            ..
        }]
    ));
}

#[rstest]
fn test_create_stream_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.create_stream(500, false);

    assert_eq!(fixture_server_session.local_streams_bidi_opened, 1);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream {
            session_id: 100,
            ..
        }]
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_create_stream_when_closing_queues_command(
    mut fixture_client_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_client_session.state = SessionState::Closing;

    let effects = fixture_client_session.create_stream(500, is_unidirectional);

    let blocked_create_stream_command_ids = if is_unidirectional {
        &fixture_client_session.blocked_create_stream_command_ids_uni
    } else {
        &fixture_client_session.blocked_create_stream_command_ids_bidi
    };
    assert!(effects.is_empty());
    assert_eq!(blocked_create_stream_command_ids.first(), Some(&500));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_create_stream_wrong_state(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = state;
    let effects = fixture_server_session.create_stream(500, false);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::SessionTerminated { error: Some(error) },
            ..
        }] if error.error_code == Some(42)
    ));
}

#[rstest]
fn test_create_unidirectional_stream_limit_reached_client_blocking(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_uni_opened = 10;

    let effects = fixture_client_session.create_stream(500, true);

    assert_eq!(
        fixture_client_session
            .blocked_create_stream_command_ids_uni
            .len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule: H3Capsule::StreamsBlocked {
                is_unidirectional: true,
                ..
            },
            ..
        }]
    ));
}

#[rstest]
fn test_create_unidirectional_stream_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.create_stream(500, true);

    assert_eq!(fixture_server_session.local_streams_uni_opened, 1);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream {
            is_unidirectional: true,
            ..
        }]
    ));
}

#[rstest]
#[case::closing(SessionState::Closing)]
#[case::connected(SessionState::Connected)]
#[case::connecting(SessionState::Connecting)]
#[case::draining(SessionState::Draining)]
fn test_diagnostics_snapshot(mut fixture_server_session: Session, #[case] state: SessionState) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.get_diagnostics(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::SessionDiagnostics(_),
            ..
        }]
    ));

    if let [
        Effect::CompleteUserCommand {
            result: CommandResult::SessionDiagnostics(diagnostics),
            ..
        },
    ] = effects.as_slice()
    {
        assert_eq!(diagnostics.session_id, 100);
        assert_eq!(diagnostics.state, state);
        assert_eq!(diagnostics.data_received, 0);
        assert_eq!(
            diagnostics.wt_available_protocols,
            Some(vec!["h3".to_owned()])
        );
        assert_eq!(diagnostics.wt_protocol, None);
        assert!(!diagnostics.is_client);
        assert!(diagnostics.flow_control_negotiated);
    }
}

#[rstest]
fn test_drain_session_already_draining(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Draining;
    let effects = fixture_server_session.drain(Some(500));

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 500,
            result: CommandResult::None,
        }]
    ));
}

#[rstest]
fn test_drain_session_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.drain(Some(500));

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            },
            Effect::CompleteUserCommand {
                command_id: 500,
                result: CommandResult::None,
            }
        ]
    ));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_drain_session_terminated(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = state;
    let effects = fixture_server_session.drain(Some(500));

    assert_eq!(fixture_server_session.state, state);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_drain_session_without_command(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.drain(None);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_drain_session_wrong_state(mut fixture_server_session: Session) {
    let effects = fixture_server_session.drain(Some(500));

    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::Invalid,
            reason,
        }] if reason == "wt_session validate failed"
    ));
}

#[rstest]
#[case::closing(SessionState::Closing)]
#[case::connecting(SessionState::Connecting)]
fn test_drain_session_wrong_state_without_command(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;
    let effects = fixture_server_session.drain(None);

    assert_eq!(fixture_server_session.state, state);
    assert!(effects.is_empty());
}

#[rstest]
fn test_flush_blocked_create_stream_commands_signals_streams_blocked(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened =
        fixture_client_session.peer_max_streams_bidi - 1;
    fixture_client_session
        .blocked_create_stream_command_ids_bidi
        .extend([500, 501]);

    let effects = fixture_client_session.flush_blocked_create_stream_commands(false);

    assert_eq!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .first(),
        Some(&501)
    );
    assert_eq!(
        fixture_client_session.last_streams_blocked_bidi_sent,
        Some(fixture_client_session.peer_max_streams_bidi)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CreateH3WebTransportStream {
                command_id: 500,
                is_unidirectional: false,
                ..
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::StreamsBlocked {
                    is_unidirectional: false,
                    max_streams: 10,
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_flush_blocked_create_stream_commands_when_closing_keeps_commands(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session
        .blocked_create_stream_command_ids_bidi
        .insert(500);

    let effects = fixture_client_session.flush_blocked_create_stream_commands(false);

    assert!(effects.is_empty());
    assert_eq!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .first(),
        Some(&500)
    );
}

#[rstest]
fn test_flush_blocked_create_stream_commands_without_flow_control(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.flow_control_negotiated = false;
    fixture_client_session.local_streams_bidi_opened = fixture_client_session.peer_max_streams_bidi;
    fixture_client_session
        .blocked_create_stream_command_ids_bidi
        .insert(500);

    let effects = fixture_client_session.flush_blocked_create_stream_commands(false);

    assert!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .is_empty()
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream {
            command_id: 500,
            is_unidirectional: false,
            ..
        }]
    ));
}

#[rstest]
fn test_flush_blocked_writes_credit_depleted_mid_loop_skips_reset_stream(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.handle_stream_created(5, 501, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 502, Bytes::from(vec![0u8; 10]), false);
    fixture_server_session.write_stream(5, 503, Bytes::from(vec![0u8; 10]), false);
    fixture_server_session.reset_stream(5, 504, 0);

    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 10;

    let effects = fixture_server_session.flush_blocked_writes();

    assert!(fixture_server_session.blocked_stream_ids.is_empty());
    assert_eq!(
        fixture_server_session.queued_blocked_stream_ids.front(),
        Some(&5)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            end_stream: false,
            stream_id: 1,
            ..
        }]
    ));
}

#[rstest]
fn test_flush_blocked_writes_credit_depleted_mid_loop_stops(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.handle_stream_created(5, 501, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 500, Bytes::from(vec![0u8; 10]), false);
    fixture_server_session.write_stream(5, 501, Bytes::from(vec![0u8; 10]), false);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(fixture_server_session.blocked_stream_ids.contains(&5));

    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 10;

    let effects = fixture_server_session.flush_blocked_writes();

    assert!(!fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(fixture_server_session.blocked_stream_ids.contains(&5));
    assert_eq!(
        fixture_server_session.queued_blocked_stream_ids.front(),
        Some(&5)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            end_stream: false,
            stream_id: 1,
            ..
        }]
    ));
}

#[rstest]
fn test_flush_blocked_writes_on_max_data_update(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 500, Bytes::from_static(b"pending"), false);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));

    let peer_max_data = (4 * 1024 * 1024) + 1000;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: peer_max_data,
    });

    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::SendQuicStreamData { .. }))
    );
    assert!(!fixture_server_session.blocked_stream_ids.contains(&1));
}

#[rstest]
fn test_flush_blocked_writes_partial_flush_awaits_completion(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 500, Bytes::from(vec![0u8; 2000]), false);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));

    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 500;

    let effects = fixture_server_session.flush_blocked_writes();

    assert_eq!(fixture_server_session.data_sent, (4 * 1024 * 1024) + 500);
    assert!(!fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(500),
            data,
            end_stream: false,
            stream_id: 1,
        }] if data.len() == 500
    ));
}

#[rstest]
fn test_flush_blocked_writes_skips_removed_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session
        .queued_blocked_stream_ids
        .push_back(4);
    fixture_server_session.peer_max_data = 4 * 1024 * 1024 + 1000;

    let effects = fixture_server_session.flush_blocked_writes();

    assert!(effects.is_empty());
    assert!(fixture_server_session.queued_blocked_stream_ids.is_empty());
}

#[rstest]
fn test_flush_blocked_writes_skips_reset_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"pending"), false);
    fixture_server_session.reset_stream(1, 502, 0);
    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 1000;

    let effects = fixture_server_session.flush_blocked_writes();

    assert!(effects.is_empty());
    assert!(fixture_server_session.has_stream(1));
    assert!(fixture_server_session.queued_blocked_stream_ids.is_empty());
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_get_diagnostics_wrong_state(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = state;

    let effects = fixture_server_session.get_diagnostics(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_get_keying_material_invalid_length(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let long_label = "a".repeat(256);
    let effects = fixture_client_session.get_keying_material(500, &long_label, b"context", 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_exporter_context validate exceeded");
    }
}

#[rstest]
#[case::connected(SessionState::Connected)]
#[case::draining(SessionState::Draining)]
fn test_get_keying_material_success(
    mut fixture_client_session: Session,
    #[case] state: SessionState,
) {
    fixture_client_session.state = state;
    let context = b"test_context";
    let label = "test_label";
    let effects = fixture_client_session.get_keying_material(500, label, context, 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetTlsKeyingMaterial {
            command_id: 500,
            length: 32,
            ..
        }]
    ));

    if let [
        Effect::GetTlsKeyingMaterial {
            context: exported_context,
            label: exported_label,
            ..
        },
    ] = effects.as_slice()
    {
        assert_eq!(exported_label, "EXPORTER-WebTransport");

        let mut expected_context = BytesMut::new();
        expected_context.put_u64(100);
        expected_context.put_u8(u8::try_from(label.len()).unwrap_or_default());
        expected_context.put_slice(label.as_bytes());
        expected_context.put_u8(u8::try_from(context.len()).unwrap_or_default());
        expected_context.put_slice(context);

        assert_eq!(exported_context, &expected_context.freeze());
    }
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_get_keying_material_terminated(
    mut fixture_client_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_client_session.error = Some(fixture_session_error);
    fixture_client_session.state = state;
    let long_label = "a".repeat(256);
    let effects = fixture_client_session.get_keying_material(500, &long_label, b"context", 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_get_keying_material_wrong_state(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connecting;
    let effects = fixture_client_session.get_keying_material(500, "label", b"context", 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));
}

#[rstest]
#[case::connected(SessionState::Connected)]
#[case::connecting(SessionState::Connecting)]
#[case::draining(SessionState::Draining)]
fn test_get_max_datagram_size_success(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.get_max_datagram_size(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetH3MaxDatagramSize {
            command_id: 500,
            session_id: 100,
        }]
    ));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_get_max_datagram_size_wrong_state(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = state;

    let effects = fixture_server_session.get_max_datagram_size(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_get_stream_diagnostics_not_found(fixture_server_session: Session) {
    let effects = fixture_server_session.get_stream_diagnostics(99, 500);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 500 }]
    ));
}

#[rstest]
fn test_get_stream_diagnostics_success(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.get_stream_diagnostics(1, 500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::StreamDiagnostics(_),
            ..
        }]
    ));
}

#[rstest]
#[case::connect_stream(100)]
#[case::data_stream(0)]
fn test_handle_closed_answers_held_commands(
    mut fixture_client_session: Session,
    #[case] stream_id: StreamId,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.handle_stream_created(0, 500, false, 1.0);
    fixture_client_session.read_stream(0, 501, 1024);
    fixture_client_session.write_stream(0, 502, Bytes::from_static(b"data"), false);
    fixture_client_session.read_datagram(503, 1.0);

    let held_effects = fixture_client_session.receive_stop_sending(stream_id, ERR_WT_SESSION_GONE);
    let closed_effects = fixture_client_session.receive_capsule(H3Capsule::CloseSession {
        error_code: 404,
        reason: "reason".to_owned(),
    });

    assert!(
        !held_effects
            .iter()
            .any(|effect| matches!(effect, Effect::FailUserCommand { .. }))
    );
    let command_ids: Vec<_> = closed_effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::FailUserCommand {
                command_id,
                error: CommandError::SessionTerminated { error: Some(error) },
                ..
            } if error.error_code == Some(404) && error.reason.as_deref() == Some("reason") => {
                Some(*command_id)
            }
            _ => None,
        })
        .collect();
    assert_eq!(command_ids, vec![502, 501, 503]);
    assert!(closed_effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitStreamEvent {
            event: StreamEvent::Closed {
                receive_error: Some(CommandError::SessionTerminated { error: Some(_) }),
                send_error: Some(CommandError::SessionTerminated { error: Some(_) }),
            },
            stream_id: 0,
        }
    )));
}

#[rstest]
fn test_handle_closed_discards_pending_stream_events(mut fixture_client_session: Session) {
    fixture_client_session.receive_stream(1, 1.0);
    fixture_client_session.receive_stop_sending(1, ERR_WT_SESSION_GONE);
    fixture_client_session.receive_stop_sending(100, ERR_WT_SESSION_GONE);

    let effects = fixture_client_session.handle_request_stream_closed(None);

    assert!(fixture_client_session.streams.is_empty());
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::EmitStreamEvent { .. }))
    );
}

#[rstest]
fn test_handle_closed_omits_response_after_ready(mut fixture_client_session: Session) {
    fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), 200, 1.0);

    let effects = fixture_client_session.handle_request_stream_closed(None);

    assert!(matches!(
        effects.last(),
        Some(Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                response_headers: None,
                status_code: None,
                ..
            },
            ..
        })
    ));
}

#[rstest]
#[case::closing(SessionState::Closing)]
#[case::connected(SessionState::Connected)]
fn test_handle_connection_closed_aborts_session(
    mut fixture_client_session: Session,
    fixture_connection_error: Arc<ConnectionError>,
    #[case] state: SessionState,
) {
    fixture_client_session.handle_stream_created(0, 500, false, 1.0);
    fixture_client_session.read_datagram(501, 1.0);
    fixture_client_session.state = state;

    let effects = fixture_client_session
        .handle_connection_closed(fixture_connection_error, "wt_connection abort");

    assert!(fixture_client_session.error.is_some());
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(fixture_client_session.streams.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: Some(CommandError::ConnectionTerminated { error: Some(_) }),
                    send_error: Some(CommandError::ConnectionTerminated { error: Some(_) }),
                },
                stream_id: 0,
            },
            Effect::FailUserCommand {
                command_id: 501,
                error: CommandError::ConnectionTerminated { error: Some(_) },
                reason: failure_reason,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: Some(connection_error),
                    error_code: None,
                    reason: None,
                    response_headers: None,
                    status_code: None,
                },
                session_id: 100,
            }
        ] if failure_reason == "wt_connection abort"
            && connection_error.termination == ConnectionTermination::IdleTimeout
    ));
}

#[rstest]
fn test_handle_connection_closed_idempotent(
    mut fixture_client_session: Session,
    fixture_connection_error: Arc<ConnectionError>,
) {
    fixture_client_session.state = SessionState::Closed;

    let effects = fixture_client_session
        .handle_connection_closed(fixture_connection_error, "wt_connection abort");

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_connection_closed_when_closing(
    mut fixture_client_session: Session,
    fixture_connection_error: Arc<ConnectionError>,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session.error = Some(fixture_session_error);

    let effects = fixture_client_session
        .handle_connection_closed(fixture_connection_error, "wt_connection abort");

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_client_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.handle_request_stream_closed(Some(ERR_H3_MESSAGE_ERROR));

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: None,
            reason: None,
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: None,
                reason: None,
                ..
            },
            ..
        }]
    ));
}

#[rstest]
fn test_handle_request_stream_closed_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.handle_request_stream_closed(None);

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                error_code: Some(0),
                reason: Some(reason),
                ..
            },
            ..
        }] if reason.is_empty()
    ));
}

#[rstest]
fn test_handle_request_stream_closed_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.handle_request_stream_closed(None);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.handle_request_stream_closed(None);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(0),
            reason: Some(reason),
            ..
        }) if reason.is_empty()
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseH3RequestStream { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: Some(0),
                    reason: Some(reason),
                    ..
                },
                ..
            }
        ] if reason.is_empty()
    ));
}

#[rstest]
fn test_handle_request_stream_closed_fails_pending_read_datagram_commands(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.handle_request_stream_closed(None);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.error_code == Some(0) && reason == "wt_session close"
        )
    }));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_handle_request_stream_closed_idempotent(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.handle_request_stream_closed(None);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.handle_request_stream_closed(None);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(effects.is_empty());
}

#[rstest]
#[case::exceeds_threshold(Some(4 * 1024 * 1024), 0)]
#[case::within_threshold(None, 2 * 1024 * 1024)]
fn test_handle_request_stream_created_replenishes_data_credit(
    mut fixture_client_session: Session,
    #[case] expected: Option<u64>,
    #[case] local_max_data: u64,
) {
    fixture_client_session.local_max_data = local_max_data;

    let effects = fixture_client_session.handle_request_stream_created();

    assert_eq!(
        fixture_client_session.local_max_data,
        expected.unwrap_or(local_max_data)
    );
    assert_eq!(
        matches!(
            effects.as_slice(),
            [Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            }]
        ),
        expected.is_some()
    );
}

#[rstest]
fn test_handle_request_stream_rejected_aborts_session(mut fixture_client_session: Session) {
    let effects = fixture_client_session.handle_request_stream_rejected();

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(fixture_client_session.error.is_some());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_stream_blocked_on_terminated_session_fails(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closed;

    let effects = fixture_client_session.handle_stream_blocked(500, false);

    assert!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .is_empty()
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { .. },
            ..
        }]
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_handle_stream_blocked_requeues_command(
    mut fixture_client_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;
    fixture_client_session.local_streams_uni_opened = 10;
    fixture_client_session.create_stream(500, is_unidirectional);
    fixture_client_session.create_stream(501, is_unidirectional);
    fixture_client_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional,
        max_streams: 11,
    });

    let effects = fixture_client_session.handle_stream_blocked(500, is_unidirectional);

    let (opened, blocked_create_stream_command_ids) = if is_unidirectional {
        (
            fixture_client_session.local_streams_uni_opened,
            &fixture_client_session.blocked_create_stream_command_ids_uni,
        )
    } else {
        (
            fixture_client_session.local_streams_bidi_opened,
            &fixture_client_session.blocked_create_stream_command_ids_bidi,
        )
    };
    assert!(effects.is_empty());
    assert_eq!(opened, 10);
    assert_eq!(blocked_create_stream_command_ids.len(), 2);
    assert_eq!(blocked_create_stream_command_ids.first(), Some(&500));
}

#[rstest]
#[case::bidirectional(false, 0)]
#[case::unidirectional(true, 2)]
fn test_handle_stream_created_on_closing_session_requeues_command(
    mut fixture_client_session: Session,
    #[case] is_unidirectional: bool,
    #[case] stream_id: StreamId,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.create_stream(500, is_unidirectional);
    fixture_client_session.state = SessionState::Closing;

    let effects =
        fixture_client_session.handle_stream_created(stream_id, 500, is_unidirectional, 1.0);

    let blocked_create_stream_command_ids = if is_unidirectional {
        &fixture_client_session.blocked_create_stream_command_ids_uni
    } else {
        &fixture_client_session.blocked_create_stream_command_ids_bidi
    };
    assert!(!fixture_client_session.has_stream(stream_id));
    assert!(matches!(
        effects.first(),
        Some(Effect::ResetQuicStream {
            error_code: ERR_WT_SESSION_GONE,
            ..
        })
    ));
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::FailUserCommand { .. }))
    );
    assert_eq!(blocked_create_stream_command_ids.first(), Some(&500));
}

#[rstest]
fn test_handle_stream_created_on_terminated_session_rejected(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    assert!(!fixture_server_session.streams.contains_key(&1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::FailUserCommand {
                command_id: 500,
                error: CommandError::SessionTerminated { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_stream_created_success(mut fixture_server_session: Session) {
    let stream_id = 1;
    let effects = fixture_server_session.handle_stream_created(stream_id, 500, false, 1.0);

    assert!(fixture_server_session.streams.contains_key(&stream_id));

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened {
                    is_peer_initiated: false,
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand { .. },
            Effect::ReceiveQuicResetStream { stream_id: 1 }
        ]
    ));
}

#[rstest]
fn test_handle_stream_created_unidirectional_on_terminated_session_rejected(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.handle_stream_created(3, 500, true, 1.0);

    assert!(!fixture_server_session.streams.contains_key(&3));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 3,
            },
            Effect::FailUserCommand {
                command_id: 500,
                error: CommandError::SessionTerminated { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_stream_created_unidirectional_success(mut fixture_server_session: Session) {
    let effects = fixture_server_session.handle_stream_created(3, 500, true, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened {
                    direction: StreamDirection::SendOnly,
                    ..
                },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_buffers_pending_stream_events(
    mut fixture_server_session: Session,
) {
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.write_stream(4, 500, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(4);

    let effects = fixture_server_session.handle_stream_data_acknowledged(4);

    assert!(effects.is_empty());
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [
                Effect::EmitStreamEvent {
                    event: StreamEvent::Opened { .. },
                    ..
                },
                Effect::EmitStreamEvent {
                    event: StreamEvent::AllDataCommitted,
                    ..
                }
            ]
        )
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_closes_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_bidi = 10;
    fixture_server_session.peer_streams_bidi_closed = 8;
    fixture_server_session.initial_max_streams_bidi = 10;
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.read_stream(4, 500, 1024);
    fixture_server_session.receive_stream_data(4, Bytes::new(), true);
    fixture_server_session.write_stream(4, 501, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(4);

    let effects = fixture_server_session.handle_stream_data_acknowledged(4);

    assert!(!fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.peer_streams_bidi_closed, 9);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::AllDataCommitted,
                stream_id: 4,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: None,
                    send_error: None,
                },
                stream_id: 4,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: false,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_keeps_open_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.write_stream(1, 500, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(1);

    let effects = fixture_server_session.handle_stream_data_acknowledged(1);

    assert!(fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitStreamEvent {
            event: StreamEvent::AllDataCommitted,
            stream_id: 1,
        }]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.handle_stream_data_acknowledged(99);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_blocked_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.handle_stream_data_blocked(99, 4);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_blocked_releases_credit_to_blocked_stream(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.handle_stream_created(5, 501, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 502, Bytes::from(vec![0u8; 1000]), false);
    fixture_server_session.write_stream(5, 503, Bytes::from(vec![0u8; 1000]), false);
    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 800;
    fixture_server_session.flush_blocked_writes();

    let effects = fixture_server_session.handle_stream_data_blocked(1, 600);

    assert_eq!(fixture_server_session.data_sent, (4 * 1024 * 1024) + 800);
    assert!(fixture_server_session.blocked_stream_ids.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData { data, stream_id: 5, .. }] if data.len() == 600
    ));
}

#[rstest]
fn test_handle_stream_data_sent_blocked_emits_data_blocked(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 500, Bytes::from(vec![0u8; 2000]), false);
    fixture_server_session.peer_max_data = (4 * 1024 * 1024) + 500;
    fixture_server_session.flush_blocked_writes();
    assert!(!fixture_server_session.blocked_stream_ids.contains(&1));

    let effects = fixture_server_session.handle_stream_data_sent(1);

    assert!(fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule: H3Capsule::DataBlocked { max_data },
            ..
        }] if *max_data == (4 * 1024 * 1024) + 500
    ));
}

#[rstest]
fn test_handle_stream_data_sent_flow_control_disabled_flushes_buffer(
    mut fixture_server_session: Session,
) {
    fixture_server_session.flow_control_negotiated = false;
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.write_stream(1, 500, Bytes::from_static(b"first"), false);
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"second"), false);

    let effects = fixture_server_session.handle_stream_data_sent(1);

    assert_eq!(fixture_server_session.data_sent, 11);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 500,
                result: CommandResult::None,
            },
            Effect::SendQuicStreamData {
                command_id: Some(501),
                data,
                end_stream: false,
                stream_id: 1,
            }
        ] if data.as_ref() == b"second"
    ));
}

#[rstest]
fn test_handle_stream_data_sent_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.handle_stream_data_sent(99);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_sent_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.write_stream(1, 500, Bytes::from_static(b"data"), false);

    let effects = fixture_server_session.handle_stream_data_sent(1);

    assert_eq!(fixture_server_session.data_sent, 4);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 500,
            result: CommandResult::None,
        }]
    ));
}

#[rstest]
fn test_handle_stream_data_unblocked_resumes_write(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"payload"), true);
    fixture_server_session.handle_stream_data_blocked(1, 5);

    let effects = fixture_server_session.handle_stream_data_unblocked(1);

    assert_eq!(fixture_server_session.data_sent, 7);
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(501),
            data,
            end_stream: true,
            stream_id: 1,
        }] if data.as_ref() == b"yload"
    ));
}

#[rstest]
fn test_handle_terminated_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.status_code = Some(200);
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(0, 1.0);
    fixture_server_session.receive_stream(2, 1.0);

    let effects = fixture_server_session.handle_terminated();

    assert!(fixture_server_session.error.is_none());
    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 2,
            },
            Effect::CloseH3RequestStream { stream_id: 100 }
        ]
    ));
}

#[rstest]
#[case::accepted(true, Some(200))]
#[case::missing(false, None)]
#[case::rejected(false, Some(403))]
fn test_is_accepted_predicate(
    mut fixture_server_session: Session,
    #[case] expected: bool,
    #[case] status_code: Option<u16>,
) {
    fixture_server_session.status_code = status_code;

    assert_eq!(fixture_server_session.is_accepted(), expected);
}

#[rstest]
fn test_is_closed_predicate(mut fixture_server_session: Session) {
    assert!(!fixture_server_session.is_closed());
    fixture_server_session.state = SessionState::Closed;
    assert!(fixture_server_session.is_closed());
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_is_terminated_predicate(mut fixture_server_session: Session, #[case] state: SessionState) {
    assert!(!fixture_server_session.is_terminated());
    fixture_server_session.state = state;
    assert!(fixture_server_session.is_terminated());
}

#[test]
fn test_is_valid_user_headers_checks_every_line() {
    let headers = vec![
        (Bytes::from("user-agent"), Bytes::from("pywebtransport")),
        (Bytes::from("content-length"), Bytes::from("0")),
    ];

    let result = Session::is_valid_user_headers(&headers, false);

    assert!(!result);
}

#[rstest]
#[case(b":authority", b"example.com", true, false)]
#[case(b"Retry-After", b"120", false, false)]
#[case(b"connection", b"close", false, false)]
#[case(b"content-length", b"0", false, false)]
#[case(b"host", b"example.com", false, true)]
#[case(b"host", b"example.com", true, false)]
#[case(b"user-agent", b"pywebtransport", true, true)]
#[case(b"wt-available-protocols", b"\"h3\"", true, false)]
#[case(b"wt-protocol", b"\"h3\"", false, false)]
fn test_is_valid_user_headers_classification(
    #[case] key: &[u8],
    #[case] value: &[u8],
    #[case] is_request: bool,
    #[case] expected: bool,
) {
    let headers = vec![(Bytes::copy_from_slice(key), Bytes::copy_from_slice(value))];

    let result = Session::is_valid_user_headers(&headers, is_request);

    assert_eq!(result, expected);
}

#[rstest]
fn test_read_datagram_connecting_state(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
    assert_eq!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .front(),
        Some(&600)
    );
}

#[rstest]
fn test_read_datagram_pending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(effects.is_empty());
    assert_eq!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .front(),
        Some(&600)
    );
}

#[rstest]
fn test_read_datagram_skips_expired(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.pending_datagram_ttl = Some(5.0);
    fixture_server_session.receive_datagram(Bytes::from_static(b"stale"), 1.0, 1.0);
    fixture_server_session.receive_datagram(Bytes::from_static(b"fresh"), 4.0, 4.0);

    let effects = fixture_server_session.read_datagram(600, 7.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 600,
            result: CommandResult::Datagram(data),
        }] if data.as_ref() == b"fresh"
    ));
    assert!(fixture_server_session.pending_datagrams.is_empty());
}

#[rstest]
fn test_read_datagram_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 600,
            result: CommandResult::Datagram(data),
        }] if data.as_ref() == b"data"
    ));
    assert!(fixture_server_session.pending_datagrams.is_empty());
}

#[rstest]
fn test_read_datagram_when_closing_queues_command(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closing;

    let effects = fixture_client_session.read_datagram(600, 1.0);

    assert!(effects.is_empty());
    assert_eq!(
        fixture_client_session
            .pending_read_datagram_command_ids
            .front(),
        Some(&600)
    );
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_read_datagram_wrong_state(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = state;

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 600,
            error: CommandError::SessionTerminated { error: Some(error) },
            ..
        }] if error.error_code == Some(42)
    ));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_read_stream_closes_and_cleans_up(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.reset_stream(1, 501, 0);
    fixture_server_session.receive_stream_data(1, Bytes::new(), true);

    let effects = fixture_server_session.read_stream(1, 502, 1024);

    assert!(!fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 502,
                result: CommandResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: None,
                    send_error: Some(CommandError::StreamTerminated {
                        error_code: Some(0),
                    }),
                },
                stream_id: 1,
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_read_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.read_stream(99, 500, 1024);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 500 }]
    ));
}

#[rstest]
fn test_read_stream_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.read_stream(1, 501, 1024);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            max_size: 1024,
            stream_id: 1,
        }]
    ));
}

#[rstest]
fn test_receive_acceptance_after_peer_session_gone_closes_session(
    mut fixture_client_session: Session,
) {
    fixture_client_session.handle_stream_created(0, 500, false, 1.0);
    fixture_client_session.receive_stop_sending(0, ERR_WT_SESSION_GONE);

    let effects =
        fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), 200, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert!(fixture_client_session.error.is_none());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::CloseH3RequestStream { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_replays_pending_queues(mut fixture_client_session: Session) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.read_datagram(600, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    let effects =
        fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), 200, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Connected);
    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(
        fixture_client_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
    assert!(fixture_client_session.pending_streams.is_empty());

    let has_datagram_result = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::CompleteUserCommand {
                command_id: 600,
                result: CommandResult::Datagram(data),
            } if data.as_ref() == b"datagram"
        )
    });
    let has_stream_opened = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                stream_id: 1,
            }
        )
    });

    assert!(has_datagram_result);
    assert!(has_stream_opened);
}

#[rstest]
fn test_receive_acceptance_success(mut fixture_client_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("200"))];

    let effects = fixture_client_session.receive_acceptance(
        response_headers.clone(),
        Some("h3".to_owned()),
        200,
        1.0,
    );

    assert_eq!(fixture_client_session.ready_at, Some(1.0));
    assert_eq!(
        fixture_client_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_client_session.status_code, Some(200));
    assert_eq!(fixture_client_session.wt_protocol, Some("h3".to_owned()));
    assert_eq!(fixture_client_session.state, SessionState::Connected);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    response_headers: emitted_response_headers,
                    status_code: 200,
                    wt_protocol: Some(wt_protocol),
                },
                ..
            }
        ] if wt_protocol == "h3" && *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_acceptance_when_closing(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closing;

    let effects =
        fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), 200, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert_eq!(fixture_client_session.response_headers, Some(vec![]));
    assert_eq!(fixture_client_session.status_code, Some(200));
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
#[case::missing(None)]
#[case::unoffered(Some("h2"))]
fn test_receive_acceptance_with_unoffered_wt_protocol_aborts_session(
    mut fixture_client_session: Session,
    #[case] wt_protocol: Option<&str>,
) {
    let effects =
        fixture_client_session.receive_acceptance(vec![], wt_protocol.map(str::to_owned), 200, 1.0);

    assert_eq!(fixture_client_session.ready_at, None);
    assert_eq!(fixture_client_session.response_headers, Some(vec![]));
    assert_eq!(fixture_client_session.status_code, Some(200));
    assert_eq!(fixture_client_session.wt_protocol, None);
    assert!(fixture_client_session.error.is_some());
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    response_headers: Some(_),
                    status_code: Some(200),
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_with_unoffered_wt_protocol_resets_pending_streams(
    mut fixture_client_session: Session,
) {
    fixture_client_session.receive_stream(1, 1.0);

    let effects = fixture_client_session.receive_acceptance(vec![], None, 200, 1.0);

    assert!(!fixture_client_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_with_unoffered_wt_protocol_when_closing(
    mut fixture_client_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session.error = Some(fixture_session_error);

    let effects = fixture_client_session.receive_acceptance(vec![], None, 200, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_client_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 100,
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_without_wt_available_protocols_success(
    mut fixture_client_session: Session,
) {
    fixture_client_session.wt_available_protocols = None;

    let effects = fixture_client_session.receive_acceptance(vec![], None, 200, 1.0);

    assert_eq!(fixture_client_session.wt_protocol, None);
    assert_eq!(fixture_client_session.state, SessionState::Connected);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    wt_protocol: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_wrong_state(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let effects = fixture_client_session.receive_acceptance(vec![], None, 200, 1.0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_capsule_close_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::CloseSession {
        error_code: 404,
        reason: "reason".to_owned(),
    });

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(404),
            reason: Some(reason),
            ..
        }) if reason == "reason"
    ));

    let has_close_event = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            }
        )
    });
    assert!(has_close_event);

    let has_end_stream = effects
        .iter()
        .any(|effect| matches!(effect, Effect::CloseH3RequestStream { stream_id: 100 }));
    assert!(has_end_stream);

    let has_stop = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            }
        )
    });
    assert!(has_stop);

    let has_receive = effects
        .iter()
        .any(|effect| matches!(effect, Effect::ReceiveH3Capsule { .. }));
    assert!(!has_receive);
}

#[rstest]
fn test_receive_capsule_close_session_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.receive_capsule(H3Capsule::CloseSession {
        error_code: 404,
        reason: "reason".to_owned(),
    });

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: Some(404),
                    reason: Some(reason),
                    ..
                },
                ..
            }
        ] if reason == "reason"
    ));
}

#[rstest]
fn test_receive_capsule_close_session_fails_pending_read_datagram_commands(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.receive_capsule(H3Capsule::CloseSession {
        error_code: 404,
        reason: "reason".to_owned(),
    });

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.error_code == Some(404) && reason == "wt_session close"
        )
    }));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_capsule_close_session_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.receive_capsule(H3Capsule::CloseSession {
        error_code: 404,
        reason: "reason".to_owned(),
    });

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopH3RequestStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id: 100,
        }]
    ));
}

#[rstest]
#[case::higher(4 * 1024 * 1024 + 1)]
#[case::lower(4 * 1024 * 1024 - 1)]
fn test_receive_capsule_data_blocked_mismatched_limit_ignored(
    mut fixture_server_session: Session,
    #[case] max_data: u64,
) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DataBlocked { max_data });

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
fn test_receive_capsule_data_blocked_no_replenish(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = 4 * 1024 * 1024;
    fixture_server_session.data_consumed = 0;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DataBlocked {
        max_data: 4 * 1024 * 1024,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::DataBlocked,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_data_blocked_replenishes_credit(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = 100;
    fixture_server_session.data_consumed = 90;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DataBlocked { max_data: 100 });

    assert!(fixture_server_session.local_max_data > 100);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_data_blocked_replenishes_credit_draining(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Draining;
    fixture_server_session.local_max_data = 100;
    fixture_server_session.data_consumed = 90;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DataBlocked { max_data: 100 });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_drain_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.receive_capsule(H3Capsule::DrainSession);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_drain_session_already_draining(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Draining;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DrainSession);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
#[case::data_blocked(H3Capsule::DataBlocked {
    max_data: 4 * 1024 * 1024,
})]
#[case::max_data(H3Capsule::MaxData {
    max_data: 5 * 1024 * 1024,
})]
#[case::max_streams(H3Capsule::MaxStreams {
    is_unidirectional: false,
    max_streams: 20,
})]
#[case::streams_blocked(H3Capsule::StreamsBlocked {
    is_unidirectional: false,
    max_streams: 10,
})]
fn test_receive_capsule_flow_control_negotiation_fallback(
    mut fixture_server_session: Session,
    #[case] capsule: H3Capsule,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.flow_control_negotiated = false;

    let effects = fixture_server_session.receive_capsule(capsule);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
fn test_receive_capsule_flow_control_negotiation_fallback_keeps_session_capsules(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.flow_control_negotiated = false;

    let effects = fixture_server_session.receive_capsule(H3Capsule::DrainSession);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_data_decreased_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_max_data = 5 * 1024 * 1024;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: 4 * 1024 * 1024,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_data_equal_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_max_data = 5 * 1024 * 1024;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: 5 * 1024 * 1024,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_data_update_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let peer_max_data = 5 * 1024 * 1024u64;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: peer_max_data,
    });

    assert_eq!(fixture_server_session.peer_max_data, peer_max_data);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::MaxDataUpdated { .. },
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_bidi_decreased_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: false,
        max_streams: 5,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_bidi_equal_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: false,
        max_streams: 10,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_bidi_limit_exceeded_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let huge_limit = WT_STREAMS_LIMIT + 1;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: false,
        max_streams: huge_limit,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_limit_exceeded_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let huge_limit = WT_STREAMS_LIMIT + 1;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: true,
        max_streams: huge_limit,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_uni_decreased_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: true,
        max_streams: 5,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_uni_equal_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: true,
        max_streams: 10,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_uni_update_unblocks_client(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_uni_opened = 10;
    fixture_client_session
        .blocked_create_stream_command_ids_uni
        .insert(500);

    let effects = fixture_client_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: true,
        max_streams: 20,
    });

    assert_eq!(fixture_client_session.peer_max_streams_uni, 20);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::MaxStreamsUniUpdated {
                    peer_max_streams_uni: 20
                },
                session_id: 100,
            },
            ..
        ]
    ));
    assert!(
        fixture_client_session
            .blocked_create_stream_command_ids_uni
            .is_empty()
    );

    let has_create = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::CreateH3WebTransportStream {
                is_unidirectional: true,
                ..
            }
        )
    });
    assert!(has_create);
}

#[rstest]
fn test_receive_capsule_max_streams_update_unblocks_client(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;
    fixture_client_session
        .blocked_create_stream_command_ids_bidi
        .insert(500);

    let effects = fixture_client_session.receive_capsule(H3Capsule::MaxStreams {
        is_unidirectional: false,
        max_streams: 20,
    });

    assert_eq!(fixture_client_session.peer_max_streams_bidi, 20);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::MaxStreamsBidiUpdated {
                    peer_max_streams_bidi: 20
                },
                session_id: 100,
            },
            ..
        ]
    ));
    assert_eq!(fixture_client_session.local_streams_bidi_opened, 11);
    assert!(
        fixture_client_session
            .blocked_create_stream_command_ids_bidi
            .is_empty()
    );

    let has_create = effects
        .iter()
        .any(|effect| matches!(effect, Effect::CreateH3WebTransportStream { .. }));
    assert!(has_create);
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_receive_capsule_streams_blocked_limit_exceeded_error(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_server_session.state = SessionState::Connected;
    let huge_limit = WT_STREAMS_LIMIT + 1;

    let effects = fixture_server_session.receive_capsule(H3Capsule::StreamsBlocked {
        is_unidirectional,
        max_streams: huge_limit,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
#[case::bidirectional_higher(false, 11)]
#[case::bidirectional_lower(false, 9)]
#[case::unidirectional_higher(true, 11)]
#[case::unidirectional_lower(true, 9)]
fn test_receive_capsule_streams_blocked_mismatched_limit_ignored(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
    #[case] max_streams: u64,
) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::StreamsBlocked {
        is_unidirectional,
        max_streams,
    });

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_receive_capsule_streams_blocked_no_replenish(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(H3Capsule::StreamsBlocked {
        is_unidirectional,
        max_streams: 10,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent { event, .. },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ] if matches!(
            (event, is_unidirectional),
            (SessionEvent::StreamsBlockedBidi, false) | (SessionEvent::StreamsBlockedUni, true)
        )
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_receive_capsule_streams_blocked_replenishes_credit(
    mut fixture_server_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_streams_bidi_closed = 8;
    fixture_server_session.peer_streams_uni_closed = 8;

    let effects = fixture_server_session.receive_capsule(H3Capsule::StreamsBlocked {
        is_unidirectional,
        max_streams: 10,
    });

    let local_max_streams = if is_unidirectional {
        fixture_server_session.local_max_streams_uni
    } else {
        fixture_server_session.local_max_streams_bidi
    };
    assert!(local_max_streams > 10);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: emitted_is_unidirectional,
                    ..
                },
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ] if *emitted_is_unidirectional == is_unidirectional
    ));
}

#[rstest]
fn test_receive_capsule_streams_blocked_replenishes_credit_draining(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Draining;
    fixture_server_session.local_max_streams_uni = 10;
    fixture_server_session.peer_streams_uni_closed = 8;
    fixture_server_session.initial_max_streams_uni = 10;

    let effects = fixture_server_session.receive_capsule(H3Capsule::StreamsBlocked {
        is_unidirectional: true,
        max_streams: 10,
    });

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: true,
                    ..
                },
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_when_closing_ignored(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: 5 * 1024 * 1024,
    });

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::connecting(SessionState::Connecting)]
fn test_receive_capsule_wrong_state(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.receive_capsule(H3Capsule::MaxData {
        max_data: 5 * 1024 * 1024,
    });

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_closed_streams_flow_control_disabled_bypasses_stream_limit(
    mut fixture_server_session: Session,
) {
    fixture_server_session.flow_control_negotiated = false;

    let effects = fixture_server_session.receive_closed_streams(11, 11);

    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 11);
    assert_eq!(fixture_server_session.peer_streams_uni_opened, 11);
    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(effects.is_empty());
}

#[rstest]
#[case::bidirectional(11, 0)]
#[case::unidirectional(0, 11)]
fn test_receive_closed_streams_limit_exceeded_aborts(
    mut fixture_server_session: Session,
    #[case] streams_bidi: u64,
    #[case] streams_uni: u64,
) {
    let effects = fixture_server_session.receive_closed_streams(streams_bidi, streams_uni);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_closed_streams_success(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_closed_streams(2, 3);

    assert_eq!(fixture_server_session.peer_streams_bidi_closed, 2);
    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 2);
    assert_eq!(fixture_server_session.peer_streams_uni_closed, 3);
    assert_eq!(fixture_server_session.peer_streams_uni_opened, 3);
    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_datagram_answers_pending_command(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 600,
            result: CommandResult::Datagram(data),
        }] if data.as_ref() == b"data"
    ));
    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_datagram_connecting_state(mut fixture_server_session: Session) {
    let effects =
        fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    assert!(effects.is_empty());
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
}

#[rstest]
fn test_receive_datagram_exceeds_pending_limit(mut fixture_server_session: Session) {
    for _ in 0..100 {
        fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    }
    assert_eq!(fixture_server_session.pending_datagrams.len(), 100);

    let effects =
        fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    assert!(effects.is_empty());
    assert_eq!(fixture_server_session.pending_datagrams.len(), 100);
}

#[rstest]
fn test_receive_datagram_expired_dropped(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.pending_datagram_ttl = Some(5.0);
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 7.0, 1.0);

    assert!(effects.is_empty());
    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert_eq!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .front(),
        Some(&600)
    );
}

#[rstest]
fn test_receive_datagram_orders_by_received_at(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"second"), 5.0, 5.0);

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"first"), 5.0, 2.0);

    let pending_datagrams: Vec<_> = fixture_server_session
        .pending_datagrams
        .iter()
        .map(|(received_at, data)| (*received_at, data.as_ref()))
        .collect();
    assert!(effects.is_empty());
    assert_eq!(
        pending_datagrams,
        [(2.0, b"first".as_slice()), (5.0, b"second".as_slice())]
    );
}

#[rstest]
fn test_receive_datagram_prunes_expired(mut fixture_server_session: Session) {
    fixture_server_session.pending_datagram_ttl = Some(5.0);
    fixture_server_session.receive_datagram(Bytes::from_static(b"stale"), 1.0, 1.0);

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"fresh"), 7.0, 7.0);

    let pending_datagrams: Vec<_> = fixture_server_session
        .pending_datagrams
        .iter()
        .map(|(received_at, data)| (*received_at, data.as_ref()))
        .collect();
    assert!(effects.is_empty());
    assert_eq!(pending_datagrams, [(7.0, b"fresh".as_slice())]);
}

#[rstest]
fn test_receive_datagram_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
}

#[rstest]
fn test_receive_datagram_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects =
        fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    assert!(effects.is_empty());
    assert!(fixture_server_session.pending_datagrams.is_empty());
}

#[rstest]
fn test_receive_goaway(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.receive_goaway();

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Draining,
            ..
        }]
    ));
}

#[rstest]
fn test_receive_goaway_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connecting;
    let effects = fixture_server_session.receive_goaway();

    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_rejection(mut fixture_client_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];

    let effects = fixture_client_session.receive_rejection(response_headers.clone(), Some(403));

    assert_eq!(
        fixture_client_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_client_session.status_code, Some(403));
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_client_session.error.as_deref(),
        Some(SessionError {
            error_code: None,
            reason: None,
            status_code: Some(403),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                connection_error: None,
                error_code: None,
                reason: None,
                response_headers: Some(emitted_response_headers),
                status_code: Some(403),
            },
            ..
        }] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_rejection_after_stop_sending(mut fixture_client_session: Session) {
    fixture_client_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];

    let effects = fixture_client_session.receive_rejection(response_headers.clone(), Some(403));

    assert!(fixture_client_session.error.is_some());
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Closed {
                response_headers: Some(emitted_response_headers),
                status_code: Some(403),
                ..
            },
            ..
        }] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_rejection_clears_pending_queues(mut fixture_client_session: Session) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    fixture_client_session.receive_rejection(vec![], Some(403));

    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(fixture_client_session.pending_streams.is_empty());
}

#[rstest]
fn test_receive_rejection_fails_pending_read_datagram_commands(
    mut fixture_client_session: Session,
) {
    fixture_client_session.read_datagram(600, 1.0);

    let effects = fixture_client_session.receive_rejection(vec![], Some(403));

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.status_code == Some(403) && reason == "wt_session reject"
        )
    }));
    assert!(
        fixture_client_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_rejection_idempotent(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closed;
    let effects = fixture_client_session.receive_rejection(vec![], Some(403));

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_rejection_when_closing(
    mut fixture_client_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session.error = Some(fixture_session_error);

    let effects = fixture_client_session.receive_rejection(vec![], Some(403));

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_client_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert_eq!(fixture_client_session.response_headers, None);
    assert_eq!(fixture_client_session.status_code, None);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.receive_reset_stream(1, 0);
    assert!(matches!(
        effects.first(),
        Some(Effect::EmitStreamEvent {
            event: StreamEvent::ResetReceived { .. },
            ..
        })
    ));
}

#[rstest]
fn test_receive_reset_stream_buffers_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.receive_reset_stream(4, 0);

    assert!(effects.is_empty());
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [
                Effect::EmitStreamEvent {
                    event: StreamEvent::Opened { .. },
                    ..
                },
                Effect::EmitStreamEvent {
                    event: StreamEvent::ResetReceived { .. },
                    ..
                }
            ]
        )
    ));
}

#[rstest]
fn test_receive_reset_stream_connect_stream_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(fixture_server_session.error.is_some());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_connect_stream_after_stop_sending(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR);

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_connect_stream_when_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream_connect_stream_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream_flow_control_disabled_no_replenish(
    mut fixture_server_session: Session,
) {
    fixture_server_session.flow_control_negotiated = false;
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.reset_stream(4, 500, 0);

    let effects = fixture_server_session.receive_reset_stream(4, 0);

    assert!(!fixture_server_session.has_stream(4));
    let has_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: false,
                    ..
                },
                ..
            }
        )
    });
    assert!(!has_capsule);
}

#[rstest]
fn test_receive_reset_stream_replenishes_peer_unidirectional_stream_credit(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_uni = 10;
    fixture_server_session.peer_streams_uni_closed = 8;
    fixture_server_session.initial_max_streams_uni = 10;
    fixture_server_session.receive_stream(2, 1.0);

    let effects = fixture_server_session.receive_reset_stream(2, 0);

    assert!(!fixture_server_session.has_stream(2));
    assert_eq!(fixture_server_session.peer_streams_uni_closed, 9);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::ResetReceived { .. },
                stream_id: 2,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: Some(CommandError::StreamTerminated { error_code: None }),
                    send_error: None,
                },
                stream_id: 2,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: true,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_session_gone_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.receive_reset_stream(1, ERR_WT_SESSION_GONE);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::ResetReceived { error_code: None },
                stream_id: 1,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::CloseH3RequestStream { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_unknown_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_reset_stream(99, 0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stop_sending_buffers_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.receive_stop_sending(4, 0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetQuicStream { stream_id: 4, .. }]
    ));
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [
                Effect::EmitStreamEvent {
                    event: StreamEvent::Opened { .. },
                    ..
                },
                Effect::EmitStreamEvent {
                    event: StreamEvent::StopSendingReceived { .. },
                    ..
                }
            ]
        )
    ));
}

#[rstest]
fn test_receive_stop_sending_clears_blocked_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"blocked"), false);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));

    fixture_server_session.receive_stop_sending(1, 0);

    assert!(fixture_server_session.has_stream(1));
    assert!(fixture_server_session.blocked_stream_ids.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(fixture_server_session.error.is_none());
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            error_code: ERR_H3_REQUEST_CANCELLED,
            stream_id: 100,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_clears_pending_queues(
    mut fixture_client_session: Session,
) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(fixture_client_session.streams.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_connecting_client_aborts_session(
    mut fixture_client_session: Session,
) {
    let effects = fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert!(fixture_client_session.error.is_none());
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            error_code: ERR_H3_NO_ERROR,
            stream_id: 100,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_connecting_server_aborts_session(
    mut fixture_server_session: Session,
) {
    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_NO_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_holds_pending_read_datagram_commands(
    mut fixture_client_session: Session,
) {
    fixture_client_session.read_datagram(600, 1.0);

    let effects = fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::FailUserCommand { .. }))
    );
    assert_eq!(
        fixture_client_session
            .pending_read_datagram_command_ids
            .front(),
        Some(&600)
    );
}

#[rstest]
fn test_receive_stop_sending_connect_stream_when_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            error_code: ERR_H3_NO_ERROR,
            stream_id: 100,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_delegates(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.receive_stop_sending(1, 0);
    assert!(matches!(
        effects.first(),
        Some(Effect::EmitStreamEvent {
            event: StreamEvent::StopSendingReceived { .. },
            ..
        })
    ));
}

#[rstest]
fn test_receive_stop_sending_session_gone_after_reset_closes_session(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.reset_stream(1, 501, 0);

    fixture_server_session.receive_stop_sending(1, ERR_WT_SESSION_GONE);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
}

#[rstest]
fn test_receive_stop_sending_session_gone_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.receive_stop_sending(1, ERR_WT_SESSION_GONE);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::StopSendingReceived { error_code: None },
                stream_id: 1,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 1,
            },
            Effect::CloseH3RequestStream { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_unknown_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_stop_sending(99, 0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stream_bidirectional_limit_exceeded_aborts(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.status_code = Some(200);
    fixture_server_session.peer_streams_bidi_opened = 10;

    let effects = fixture_server_session.receive_stream(400, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(!fixture_server_session.has_stream(400));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 400,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 400,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_connecting_state_buffers_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_stream(4, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStopSending { stream_id: 4 }]
    ));
    assert!(fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 1);
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                ..
            }]
        )
    ));
}

#[rstest]
fn test_receive_stream_data_exceeds_local_max_data(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let huge_length = usize::try_from(4 * 1024 * 1024).unwrap_or_default() + 1;
    let huge_data = Bytes::from(vec![0; huge_length]);
    let effects = fixture_server_session.receive_stream_data(1, huge_data, false);

    let has_abort = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            }
        )
    });
    assert!(has_abort);
}

#[rstest]
fn test_receive_stream_data_flow_control_disabled_bypasses_data_limit(
    mut fixture_server_session: Session,
) {
    fixture_server_session.flow_control_negotiated = false;
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let huge_length = usize::try_from(4 * 1024 * 1024).unwrap_or_default() + 1;
    let huge_data = Bytes::from(vec![0; huge_length]);
    let effects = fixture_server_session.receive_stream_data(1, huge_data, false);

    let has_abort = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                ..
            }
        )
    });
    assert!(!has_abort);
}

#[rstest]
fn test_receive_stream_data_replenishes_credit(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = 100;
    fixture_server_session.data_consumed = 0;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.read_stream(1, 501, 100);

    let data = Bytes::from(vec![0u8; 95]);
    let effects = fixture_server_session.receive_stream_data(1, data, false);

    let has_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            }
        )
    });
    assert!(has_capsule);
}

#[rstest]
fn test_receive_stream_data_stream_ended_replenishes_peer_bidirectional_stream_credit(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_bidi = 10;
    fixture_server_session.peer_streams_bidi_closed = 8;
    fixture_server_session.initial_max_streams_bidi = 10;
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.write_stream(4, 500, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(4);
    fixture_server_session.handle_stream_data_acknowledged(4);
    fixture_server_session.read_stream(4, 501, 1024);

    let effects = fixture_server_session.receive_stream_data(4, Bytes::new(), true);

    assert!(!fixture_server_session.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 501,
                result: CommandResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: None,
                    send_error: None,
                },
                stream_id: 4,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: false,
                    ..
                },
                ..
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_receive_stream_data_unknown_stream_client(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let effects = fixture_client_session.receive_stream_data(2, Bytes::new(), false);
    assert!(effects.is_empty());
    assert!(!fixture_client_session.streams.contains_key(&2));
}

#[rstest]
fn test_receive_stream_exceeds_pending_limit(mut fixture_server_session: Session) {
    fixture_server_session.local_max_streams_bidi = 100;

    for index in 1..=10 {
        fixture_server_session.receive_stream(index * 4, 1.0);
    }
    assert_eq!(fixture_server_session.pending_streams.len(), 10);

    let effects = fixture_server_session.receive_stream(44, 1.0);

    assert!(!fixture_server_session.has_stream(44));
    assert_eq!(fixture_server_session.pending_streams.len(), 10);
    assert_eq!(fixture_server_session.peer_streams_bidi_closed, 1);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 44,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 44,
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_exceeds_pending_limit_replenishes_bidirectional_credit(
    mut fixture_client_session: Session,
) {
    fixture_client_session.max_pending_streams = 0;
    fixture_client_session.peer_streams_bidi_closed = 4;

    let effects = fixture_client_session.receive_stream(1, 1.0);

    assert!(!fixture_client_session.has_stream(1));
    assert_eq!(fixture_client_session.peer_streams_bidi_closed, 5);
    assert_eq!(fixture_client_session.local_max_streams_bidi, 15);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 1,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 1,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: false,
                    max_streams: 15,
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_exceeds_pending_limit_replenishes_unidirectional_credit(
    mut fixture_client_session: Session,
) {
    fixture_client_session.max_pending_streams = 0;
    fixture_client_session.peer_streams_uni_closed = 4;

    let effects = fixture_client_session.receive_stream(3, 1.0);

    assert!(!fixture_client_session.has_stream(3));
    assert_eq!(fixture_client_session.peer_streams_uni_closed, 5);
    assert_eq!(fixture_client_session.local_max_streams_uni, 15);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 3,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: true,
                    max_streams: 15,
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_flow_control_disabled_bypasses_stream_limit(
    mut fixture_server_session: Session,
) {
    fixture_server_session.flow_control_negotiated = false;
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_streams_bidi_opened = 10;

    let effects = fixture_server_session.receive_stream(400, 1.0);

    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 11);
    assert!(fixture_server_session.has_stream(400));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                stream_id: 400,
            },
            Effect::ReceiveQuicStopSending { stream_id: 400 }
        ]
    ));
}

#[rstest]
#[case::accepted(ERR_WT_SESSION_GONE, Some(200))]
#[case::unaccepted(ERR_WT_BUFFERED_STREAM_REJECTED, None)]
fn test_receive_stream_on_terminated_session_rejected(
    mut fixture_server_session: Session,
    #[case] expected_error_code: H3ErrorCode,
    #[case] status_code: Option<u16>,
) {
    fixture_server_session.state = SessionState::Closed;
    fixture_server_session.status_code = status_code;

    let effects = fixture_server_session.receive_stream(4, 1.0);

    assert!(!fixture_server_session.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: reset_error_code,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: stop_error_code,
                stream_id: 4,
            }
        ] if *reset_error_code == expected_error_code && *stop_error_code == expected_error_code
    ));
}

#[rstest]
#[case::connected(SessionState::Connected)]
#[case::draining(SessionState::Draining)]
fn test_receive_stream_success(mut fixture_server_session: Session, #[case] state: SessionState) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.receive_stream(4, 1.0);

    assert!(fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 1);
    assert!(fixture_server_session.pending_streams.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened {
                    direction: StreamDirection::Bidirectional,
                    is_peer_initiated: true,
                    session_id: 100,
                },
                stream_id: 4,
            },
            Effect::ReceiveQuicStopSending { stream_id: 4 }
        ]
    ));
}

#[rstest]
fn test_receive_stream_unidirectional_limit_exceeded_aborts(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.status_code = Some(200);
    fixture_server_session.peer_streams_uni_opened = 10;

    let effects = fixture_server_session.receive_stream(402, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(!fixture_server_session.has_stream(402));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 402,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_unidirectional_on_terminated_session_rejected(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Closed;
    fixture_server_session.status_code = Some(200);

    let effects = fixture_server_session.receive_stream(2, 1.0);

    assert!(!fixture_server_session.has_stream(2));
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopQuicStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id: 2,
        }]
    ));
}

#[rstest]
fn test_receive_stream_unidirectional_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_stream(2, 1.0);

    assert!(fixture_server_session.has_stream(2));
    assert_eq!(fixture_server_session.peer_streams_uni_opened, 1);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitStreamEvent {
            event: StreamEvent::Opened {
                direction: StreamDirection::ReceiveOnly,
                ..
            },
            stream_id: 2,
        }]
    ));
}

#[rstest]
fn test_reject_session_appends_headers(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from("retry-after"), Bytes::from("120"))];

    let effects = fixture_server_session.reject(500, headers, 429, ERR_H3_NO_ERROR, None);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers {
            end_stream: true,
            ..
        })
    ));

    if let Some(Effect::SendH3Headers { headers, .. }) = effects.first() {
        assert_eq!(
            headers,
            &vec![
                (Bytes::from(":status"), Bytes::from("429")),
                (Bytes::from("retry-after"), Bytes::from("120")),
            ]
        );
    }
}

#[rstest]
fn test_reject_session_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.reject(500, vec![], 403, ERR_H3_NO_ERROR, None);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_reject_session_client_failure(mut fixture_client_session: Session) {
    let effects = fixture_client_session.reject(500, vec![], 403, ERR_H3_NO_ERROR, None);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate invalid");
    }
}

#[rstest]
fn test_reject_session_fails_pending_read_datagram_commands(mut fixture_server_session: Session) {
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.reject(500, vec![], 403, ERR_H3_NO_ERROR, None);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                command_id: 600,
                error: CommandError::SessionTerminated { error: Some(error) },
                reason,
            } if error.status_code == Some(403) && reason == "wt_session reject"
        )
    }));
    assert!(
        fixture_server_session
            .pending_read_datagram_command_ids
            .is_empty()
    );
}

#[rstest]
fn test_reject_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utilities::field_size(b":status", b"403") - 1;

    let effects = fixture_server_session.reject(
        500,
        vec![],
        403,
        ERR_H3_NO_ERROR,
        Some(peer_max_field_section_size),
    );

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate exceeded");
    }
}

#[rstest]
fn test_reject_session_field_section_within_peer_limit_success(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utilities::field_size(b":status", b"403");

    let effects = fixture_server_session.reject(
        500,
        vec![],
        403,
        ERR_H3_NO_ERROR,
        Some(peer_max_field_section_size),
    );

    assert_eq!(fixture_server_session.state, SessionState::Closed);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers { .. })
    ));
}

#[rstest]
fn test_reject_session_invalid_headers_failure(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from(":status"), Bytes::from("204"))];

    let effects = fixture_server_session.reject(500, headers, 403, ERR_H3_NO_ERROR, None);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate invalid");
    }
}

#[rstest]
fn test_reject_session_server_success(mut fixture_server_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];
    let status_code = 403;
    let effects = fixture_server_session.reject(500, vec![], status_code, ERR_H3_GREASE, None);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(
        fixture_server_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_server_session.status_code, Some(403));
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: None,
            reason: None,
            status_code: Some(403),
            ..
        })
    ));

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_GREASE,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: None,
                    error_code: None,
                    reason: None,
                    response_headers: Some(emitted_response_headers),
                    status_code: Some(403),
                },
                ..
            },
            Effect::CompleteUserCommand { .. }
        ] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
#[case(false, 100)]
#[case(false, 299)]
#[case(false, 600)]
#[case(true, 300)]
#[case(true, 599)]
fn test_reject_session_status_code_range(
    mut fixture_server_session: Session,
    #[case] is_valid: bool,
    #[case] status_code: u16,
) {
    let effects = fixture_server_session.reject(500, vec![], status_code, ERR_H3_NO_ERROR, None);

    if is_valid {
        assert_eq!(fixture_server_session.state, SessionState::Closed);
    } else {
        assert_eq!(fixture_server_session.state, SessionState::Connecting);
        assert!(matches!(
            effects.as_slice(),
            [Effect::FailUserCommand {
                error: CommandError::Invalid,
                reason,
                ..
            }] if reason == "http_status_code validate invalid"
        ));
    }
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_reject_session_terminated(
    mut fixture_client_session: Session,
    fixture_session_error: Arc<SessionError>,
    #[case] state: SessionState,
) {
    fixture_client_session.error = Some(fixture_session_error);
    fixture_client_session.state = state;

    let effects = fixture_client_session.reject(500, vec![], 403, ERR_H3_NO_ERROR, None);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 500,
            error: CommandError::SessionTerminated { error: Some(error) },
            reason,
        }] if error.error_code == Some(42) && reason == "wt_session validate failed"
    ));
}

#[rstest]
#[case::connected(SessionState::Connected)]
#[case::draining(SessionState::Draining)]
fn test_reject_session_wrong_state(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;
    let effects = fixture_server_session.reject(500, vec![], 403, ERR_H3_NO_ERROR, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_replay_pending_queues_skips_inactive_stream(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.receive_reset_stream(4, 0);
    fixture_server_session.reset_stream(4, 500, 0);
    assert!(!fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.pending_streams.len(), 1);

    let effects =
        fixture_server_session.receive_acceptance(vec![], Some("h3".to_owned()), 200, 1.0);

    let has_opened = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                ..
            }
        )
    });
    assert!(!has_opened);
}

#[rstest]
#[case(10, Some(110), true, 100, 100)]
#[case(20, None, true, 100, 10)]
#[case(50, None, false, 100, 100)]
#[case(60, Some(160), false, 100, 100)]
#[case(70, None, false, QUIC_VARINT_LIMIT, QUIC_VARINT_LIMIT - 50)]
#[case(70, Some(QUIC_VARINT_LIMIT), false, QUIC_VARINT_LIMIT - 30, QUIC_VARINT_LIMIT - 50)]
fn test_replenish_data_credit_threshold(
    mut fixture_server_session: Session,
    #[case] data_consumed: u64,
    #[case] expected: Option<u64>,
    #[case] force_send: bool,
    #[case] local_max_data: u64,
    #[case] receive_window: u64,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = local_max_data;
    fixture_server_session.data_consumed = data_consumed;
    fixture_server_session.receive_window = receive_window;

    let effect = fixture_server_session.replenish_data_credit(force_send);

    assert_eq!(
        effect.is_some_and(|effect| matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { .. },
                ..
            }
        )),
        expected.is_some()
    );
    assert_eq!(
        fixture_server_session.local_max_data,
        expected.unwrap_or(local_max_data)
    );
}

#[rstest]
fn test_replenish_data_credit_wrong_state_returns_none(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    fixture_server_session.local_max_data = 100;
    fixture_server_session.data_consumed = 90;

    let effect = fixture_server_session.replenish_data_credit(true);

    assert!(effect.is_none());
}

#[rstest]
fn test_replenish_streams_credit_disabled_returns_none(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.flow_control_negotiated = false;

    let effect = fixture_server_session.replenish_streams_credit(false, true);

    assert!(effect.is_none());
}

#[rstest]
#[case(None, false, 10, 10, 4)]
#[case(None, false, WT_STREAMS_LIMIT - 10, WT_STREAMS_LIMIT, 11)]
#[case(None, true, 10, 15, 5)]
#[case(Some(12), true, 10, 10, 2)]
#[case(Some(16), false, 10, 10, 6)]
#[case(Some(WT_STREAMS_LIMIT), false, WT_STREAMS_LIMIT - 10, WT_STREAMS_LIMIT - 10, 11)]
fn test_replenish_streams_credit_threshold(
    mut fixture_server_session: Session,
    #[case] expected: Option<u64>,
    #[case] force_send: bool,
    #[case] initial_max_streams_bidi: u64,
    #[case] local_max_streams_bidi: u64,
    #[case] peer_streams_bidi_closed: u64,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_bidi = local_max_streams_bidi;
    fixture_server_session.peer_streams_bidi_closed = peer_streams_bidi_closed;
    fixture_server_session.initial_max_streams_bidi = initial_max_streams_bidi;

    let effect = fixture_server_session.replenish_streams_credit(false, force_send);

    assert_eq!(
        effect.is_some_and(|effect| matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxStreams {
                    is_unidirectional: false,
                    ..
                },
                ..
            }
        )),
        expected.is_some()
    );
    assert_eq!(
        fixture_server_session.local_max_streams_bidi,
        expected.unwrap_or(local_max_streams_bidi)
    );
}

#[rstest]
fn test_replenish_streams_credit_wrong_state_returns_none(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    fixture_server_session.local_max_streams_bidi = 10;
    fixture_server_session.peer_streams_bidi_closed = 8;
    fixture_server_session.initial_max_streams_bidi = 10;

    let effect = fixture_server_session.replenish_streams_credit(false, true);

    assert!(effect.is_none());
}

#[rstest]
fn test_reset_stream_clears_blocked_stream(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.data_sent = 4 * 1024 * 1024;
    fixture_server_session.write_stream(1, 501, Bytes::from_static(b"blocked"), false);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));

    fixture_server_session.reset_stream(1, 502, 0);

    assert!(fixture_server_session.has_stream(1));
    assert!(fixture_server_session.blocked_stream_ids.is_empty());
}

#[rstest]
fn test_reset_stream_closes_and_cleans_up(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.read_stream(1, 501, 1024);
    fixture_server_session.receive_stream_data(1, Bytes::new(), true);

    let effects = fixture_server_session.reset_stream(1, 502, 0);

    assert!(!fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 502,
                ..
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: None,
                    send_error: Some(CommandError::StreamTerminated {
                        error_code: Some(0),
                    }),
                },
                stream_id: 1,
            }
        ]
    ));
}

#[rstest]
fn test_reset_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.reset_stream(99, 500, 0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 500 }]
    ));
}

#[rstest]
fn test_reset_stream_user_command(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.reset_stream(1, 501, 0);

    assert!(fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 501,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_send_datagram_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let data = Bytes::from_static(b"datagram");
    let effects = fixture_server_session.send_datagram(500, data);

    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Datagram {
            command_id: 500,
            data,
            session_id: 100
        }] if data.as_ref() == b"datagram"
    ));
}

#[rstest]
fn test_send_datagram_wrong_state(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.error = Some(fixture_session_error);
    fixture_server_session.state = SessionState::Closed;
    let data = Bytes::from_static(b"datagram");
    let effects = fixture_server_session.send_datagram(500, data);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::SessionTerminated { error: Some(error) },
            ..
        }] if error.error_code == Some(42)
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_session_initialization_success(fixture_server_session: Session) {
    let session = fixture_server_session;

    assert_eq!(session.id, 100);
    assert_eq!(session.state, SessionState::Connecting);
    assert_eq!(session.local_max_data, 4 * 1024 * 1024);
    assert!(session.streams.is_empty());
    assert_eq!(session.wt_protocol, None);
}

#[rstest]
fn test_stop_connect_stream_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED);

    let effects = fixture_server_session.stop_connect_stream();

    assert!(fixture_server_session.error.is_some());
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 100,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    reason: None,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_stop_connect_stream_when_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.stop_connect_stream();

    assert!(effects.is_empty());
}

#[rstest]
fn test_stop_connect_stream_when_closing(
    mut fixture_server_session: Session,
    fixture_session_error: Arc<SessionError>,
) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.error = Some(fixture_session_error);

    let effects = fixture_server_session.stop_connect_stream();

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        fixture_server_session.error.as_deref(),
        Some(SessionError {
            error_code: Some(42),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopH3RequestStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id: 100,
        }]
    ));
}

#[rstest]
fn test_stop_stream_closes_and_cleans_up(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.write_stream(1, 500, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(1);
    fixture_server_session.handle_stream_data_acknowledged(1);

    let effects = fixture_server_session.stop_stream(1, 501, 0);

    assert!(!fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 501,
                ..
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed {
                    receive_error: Some(CommandError::StreamTerminated {
                        error_code: Some(0),
                    }),
                    send_error: None,
                },
                stream_id: 1,
            }
        ]
    ));
}

#[rstest]
fn test_stop_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.stop_stream(99, 500, 0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 500 }]
    ));
}

#[rstest]
fn test_stop_stream_user_command(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.stop_stream(1, 501, 0);

    assert!(fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 501,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_write_stream_blocked_by_session_window(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    fixture_server_session.data_sent = 4 * 1024 * 1024;

    let data = Bytes::from_static(b"blocked");
    let effects = fixture_server_session.write_stream(1, 500, data, false);

    assert_eq!(fixture_server_session.data_sent, 4 * 1024 * 1024);
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));

    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::DataBlocked { .. },
            ..
        }
    )));
}

#[rstest]
fn test_write_stream_debounce_data_blocked_capsule(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    fixture_server_session.data_sent = 4 * 1024 * 1024;

    let data1 = Bytes::from_static(b"blocked1");
    let effects1 = fixture_server_session.write_stream(1, 501, data1, false);

    assert!(effects1.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::DataBlocked { .. },
            ..
        }
    )));

    let data2 = Bytes::from_static(b"blocked2");
    let effects2 = fixture_server_session.write_stream(1, 502, data2, false);

    let has_blocked_capsule = effects2.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::DataBlocked { .. },
                ..
            }
        )
    });
    assert!(!has_blocked_capsule);
}

#[rstest]
fn test_write_stream_end_stream_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let effects = fixture_server_session.write_stream(1, 500, Bytes::new(), true);

    assert!(fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(500),
            data,
            end_stream: true,
            stream_id: 1,
        }] if data.is_empty()
    ));
}

#[rstest]
fn test_write_stream_flow_control_disabled_bypasses_window(mut fixture_server_session: Session) {
    fixture_server_session.flow_control_negotiated = false;
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    fixture_server_session.data_sent = 4 * 1024 * 1024;

    let data = Bytes::from_static(b"bypassed");
    let effects = fixture_server_session.write_stream(1, 500, data, false);

    assert_eq!(fixture_server_session.data_sent, (4 * 1024 * 1024) + 8);
    assert!(!fixture_server_session.blocked_stream_ids.contains(&1));

    let has_blocked_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule: H3Capsule::DataBlocked { .. },
                ..
            }
        )
    });
    assert!(!has_blocked_capsule);
}

#[rstest]
fn test_write_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.write_stream(99, 500, Bytes::new(), true);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 500 }]
    ));
}

#[rstest]
fn test_write_stream_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);

    let data = Bytes::from_static(b"payload");
    let effects = fixture_server_session.write_stream(1, 500, data, false);

    assert_eq!(fixture_server_session.data_sent, 7);
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::SendQuicStreamData { .. }))
    );
}

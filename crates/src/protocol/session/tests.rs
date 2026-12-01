//! Unit tests for the `crate::protocol::session` module.

use bytes::{BufMut, Bytes, BytesMut};
use rstest::{fixture, rstest};

use super::*;
use crate::common::constants::{
    ERR_APP_NO_ERROR, ERR_H3_FRAME_UNEXPECTED, ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_MESSAGE_ERROR,
    ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED, ERR_LIB_SESSION_STATE_ERROR,
    ERR_LIB_STREAM_STATE_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_FLOW_CONTROL_ERROR, ERR_WT_SESSION_GONE, H3_FIELD_STRING_SIZE_LIMIT,
    WT_CAPSULE_TYPE_CLOSE_SESSION, WT_CAPSULE_TYPE_DATA_BLOCKED, WT_CAPSULE_TYPE_DRAIN_SESSION,
    WT_CAPSULE_TYPE_MAX_DATA, WT_CAPSULE_TYPE_MAX_STREAM_DATA, WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
    WT_CAPSULE_TYPE_MAX_STREAMS_UNI, WT_CAPSULE_TYPE_STREAM_DATA_BLOCKED,
    WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI, WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
    WT_CLOSE_REASON_SIZE_LIMIT, WT_PROTOCOL, WT_STREAMS_LIMIT,
};
use crate::common::types::{ErrorSource, EventType, Headers, SessionState, StreamDirection};
use crate::protocol::events::{Effect, RequestResult};
use crate::protocol::utils;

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
            max_write_buffer_size: 1024 * 1024,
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
            max_write_buffer_size: 1024 * 1024,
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
fn fixture_wt_available_protocols() -> Vec<String> {
    vec!["h3".to_owned()]
}

#[rstest]
fn test_abort_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);

    let effects = fixture_server_session.abort(ERR_H3_MESSAGE_ERROR, 2.0);

    assert_eq!(fixture_server_session.closed_at, Some(2.0));
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_MESSAGE_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_MESSAGE_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                reason: None,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_abort_already_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.abort(0, 1.0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_abort_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.abort(0, 1.0);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_abort_discards_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.abort(ERR_APP_NO_ERROR, 1.0);

    assert!(!fixture_server_session.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                stream_id: 4,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::StopQuicStream {
                stream_id: 4,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_APP_NO_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_APP_NO_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                reason: None,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_abort_fails_pending_datagram_requests(mut fixture_server_session: Session) {
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.abort(0, 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_abort_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);

    let effects = fixture_server_session.abort(ERR_H3_REQUEST_CANCELLED, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(0.5));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            }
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
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_accept_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utils::field_size(b":status", b"200") - 1;

    let effects =
        fixture_server_session.accept(500, vec![], None, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_field_section validate exceeded");
    }
}

#[rstest]
fn test_accept_session_field_section_within_peer_limit_success(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utils::field_size(b":status", b"200");

    let effects =
        fixture_server_session.accept(500, vec![], None, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers { .. })
    ));
}

#[rstest]
fn test_accept_session_headers_exceeding_size_limit_failure(mut fixture_server_session: Session) {
    let headers = vec![(
        Bytes::from("server"),
        Bytes::from(vec![b'a'; H3_FIELD_STRING_SIZE_LIMIT + 1]),
    )];

    let effects = fixture_server_session.accept(500, headers, None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate exceeded");
    }
}

#[rstest]
fn test_accept_session_invalid_headers_failure(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from("content-length"), Bytes::from("0"))];

    let effects = fixture_server_session.accept(500, headers, None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate invalid");
    }
}

#[rstest]
fn test_accept_session_replays_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"first"), 1.0, 1.0);
    fixture_server_session.receive_datagram(Bytes::from_static(b"second"), 1.0, 1.0);
    fixture_server_session.read_datagram(600, 1.0);
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.receive_stop_sending(4, 0, 1.0);

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connected);
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
    assert!(fixture_server_session.pending_streams.is_empty());

    let has_datagram_result = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::CompleteUserRequest {
                request_id: 600,
                result: RequestResult::Datagram(data),
            } if data.as_ref() == b"first"
        )
    });
    let stream_events: Vec<_> = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::EmitStreamEvent {
                stream_id: 4,
                event_type,
                ..
            } => Some(*event_type),
            _ => None,
        })
        .collect();

    assert!(has_datagram_result);
    assert_eq!(
        stream_events,
        [
            EventType::StreamOpened,
            EventType::StreamStopSendingReceived
        ]
    );
}

#[rstest]
#[case::consumed(95, Some((4 * 1024 * 1024) + 95))]
#[case::unconsumed(0, None)]
fn test_accept_session_replenishes_data_credit(
    mut fixture_server_session: Session,
    #[case] data_length: usize,
    #[case] expected: Option<u64>,
) {
    fixture_server_session.local_max_data = 100;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.read_stream(1, 501, 100);

    let data = Bytes::from(vec![0u8; data_length]);
    let effects = fixture_server_session.receive_stream_data(1, data, false, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 501,
            ..
        }]
    ));

    let effects = fixture_server_session.accept(502, vec![], None, None, 1.0);

    assert_eq!(
        fixture_server_session.local_max_data,
        expected.unwrap_or(100)
    );
    assert_eq!(
        matches!(
            effects.last(),
            Some(Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
                ..
            })
        ),
        expected.is_some()
    );
}

#[rstest]
#[case::bidirectional(WT_CAPSULE_TYPE_MAX_STREAMS_BIDI, 4)]
#[case::unidirectional(WT_CAPSULE_TYPE_MAX_STREAMS_UNI, 2)]
fn test_accept_session_replenishes_streams_credit(
    mut fixture_server_session: Session,
    #[case] capsule_type: u64,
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
                event_type: EventType::SessionReady,
                ..
            },
            Effect::CompleteUserRequest { .. },
            Effect::SendH3Capsule {
                capsule_type: emitted_capsule_type,
                capsule_value,
                ..
            }
        ] if *emitted_capsule_type == capsule_type && capsule_value.as_ref() == b"\x0f"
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
                event_type: EventType::SessionReady,
                response_headers: Some(emitted_response_headers),
                status_code: Some(200),
                ..
            },
            Effect::CompleteUserRequest { .. }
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

    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 4 * 1024 * 1024), Some(()));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionReady,
                ..
            },
            Effect::CompleteUserRequest { .. },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
                capsule_value,
                ..
            }
        ] if capsule_value == &buffer.freeze()
    ));
}

#[rstest]
#[case::bidirectional(WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI, false)]
#[case::unidirectional(WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI, true)]
fn test_accept_session_signals_streams_blocked(
    mut fixture_server_session: Session,
    #[case] capsule_type: u64,
    #[case] is_unidirectional: bool,
) {
    for request_id in 500..510 {
        fixture_server_session.create_stream(request_id, is_unidirectional);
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
                event_type: EventType::SessionReady,
                ..
            },
            Effect::CompleteUserRequest { .. },
            Effect::SendH3Capsule {
                capsule_type: emitted_capsule_type,
                capsule_value,
                ..
            }
        ] if *emitted_capsule_type == capsule_type && capsule_value.as_ref() == b"\x0a"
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
                event_type: EventType::SessionReady,
                ..
            },
            Effect::CompleteUserRequest { .. }
        ]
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
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_protocol encode failed");
    }
}

#[rstest]
fn test_accept_session_with_unoffered_wt_protocol_failure(mut fixture_server_session: Session) {
    let effects = fixture_server_session.accept(500, vec![], Some("h2".to_owned()), None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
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
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_protocol validate invalid");
    }
}

#[rstest]
fn test_accept_session_wrong_state_failure(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.accept(500, vec![], None, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_close_already_closed_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.close(500, 0, None, 1.0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest { .. }]
    ));
}

#[rstest]
fn test_close_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.close(500, 0, None, 1.0);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_close_closing_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    let effects = fixture_server_session.close(500, 0, None, 1.0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest { .. }]
    ));
}

#[rstest]
fn test_close_connecting_client_session_success(mut fixture_client_session: Session) {
    let effects = fixture_client_session.close(500, 0, None, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseH3RequestStream { stream_id: 100 },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                ..
            },
            Effect::CompleteUserRequest { .. }
        ]
    ));
}

#[rstest]
fn test_close_connecting_server_session_cancels_request(mut fixture_server_session: Session) {
    let effects = fixture_server_session.close(500, 404, Some("not found".into()), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.close_code, None);
    assert_eq!(fixture_server_session.close_reason, None);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                reason: None,
                ..
            },
            Effect::CompleteUserRequest {
                request_id: 500,
                result: RequestResult::None,
            }
        ]
    ));
}

#[rstest]
fn test_close_fails_pending_datagram_requests(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.close(500, 0, None, 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_close_session_aborts_pending_requests(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened = 10;
    fixture_client_session.local_streams_uni_opened = 10;

    fixture_client_session.create_stream(501, false);
    fixture_client_session.create_stream(502, true);

    let effects = fixture_client_session.close(500, 0, None, 1.0);

    let failed_bidi = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 501,
                reason,
                ..
            } if reason == "wt_session abort"
        )
    });
    let failed_uni = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 502,
                reason,
                ..
            } if reason == "wt_session abort"
        )
    });

    assert!(failed_bidi);
    assert!(failed_uni);
}

#[rstest]
fn test_close_session_aborts_streams(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 1, false, 1.0);
    fixture_server_session.handle_stream_created(5, 2, false, 1.0);

    let effects = fixture_server_session.close(500, 0, None, 1.0);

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

    let effects = fixture_server_session.close(500, 0, None, 1.0);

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

    let effects = fixture_server_session.close(500, error_code, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert_eq!(fixture_server_session.close_code, Some(0));
    assert_eq!(fixture_server_session.close_reason.as_deref(), Some(""));

    let has_clean_close = effects
        .iter()
        .any(|effect| matches!(effect, Effect::CloseH3RequestStream { .. }));
    assert!(has_clean_close);
}

#[rstest]
fn test_close_session_with_long_reason_truncation(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let long_reason = "あ".repeat(1000);
    let effects = fixture_server_session.close(500, 404, Some(long_reason.into()), 1.0);

    let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(1024);

    let has_valid_capsule = effects.iter().any(|effect| {
        if let Effect::SendH3Capsule {
            capsule_type,
            capsule_value,
            end_stream,
            ..
        } = effect
        {
            let is_close = *capsule_type == WT_CAPSULE_TYPE_CLOSE_SESSION;
            let is_end = *end_stream;
            let is_length_valid = capsule_value.len() <= 4 + limit;

            let is_utf8 = capsule_value
                .get(4..)
                .is_some_and(|payload| str::from_utf8(payload).is_ok());

            is_close && is_end && is_length_valid && is_utf8
        } else {
            false
        }
    });

    assert!(has_valid_capsule);
    assert_eq!(fixture_server_session.close_reason, Some("あ".repeat(341)));
}

#[rstest]
fn test_close_session_with_out_of_range_code_clamps(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.close(500, u64::from(u32::MAX) + 1, None, 1.0);

    assert_eq!(fixture_server_session.close_code, Some(u64::from(u32::MAX)));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_CLOSE_SESSION,
                capsule_value,
                ..
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: Some(error_code),
                reason: Some(reason),
                ..
            },
            Effect::CompleteUserRequest { .. }
        ] if capsule_value.as_ref() == u32::MAX.to_be_bytes()
            && *error_code == u64::from(u32::MAX)
            && reason.is_empty()
    ));
}

#[rstest]
fn test_close_session_with_reason_capsule(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.close(500, 404, Some("not found".into()), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closing);

    let has_close_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_CLOSE_SESSION,
                ..
            }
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
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
            ..
        }
    )));

    let effects2 = fixture_client_session.create_stream(501, false);
    assert!(!effects2.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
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
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
            ..
        }
    )));

    let effects2 = fixture_client_session.create_stream(501, true);
    assert!(!effects2.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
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
        fixture_client_session.blocked_stream_request_ids_bidi.len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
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
        fixture_server_session.blocked_stream_request_ids_bidi.len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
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
fn test_create_stream_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.create_stream(500, false);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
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
        fixture_client_session.blocked_stream_request_ids_uni.len(),
        1
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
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
fn test_diagnostics_snapshot(fixture_server_session: Session) {
    let effects = fixture_server_session.get_diagnostics(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            result: RequestResult::SessionDiagnostics(_),
            ..
        }]
    ));

    if let [
        Effect::CompleteUserRequest {
            result: RequestResult::SessionDiagnostics(diagnostics),
            ..
        },
    ] = effects.as_slice()
    {
        assert_eq!(diagnostics.session_id, 100);
        assert_eq!(diagnostics.state, SessionState::Connecting);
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
fn test_drain_session_success(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.drain();

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_DRAIN_SESSION,
                ..
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionDraining,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_drain_session_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connecting;
    let effects = fixture_server_session.drain();

    assert_eq!(fixture_server_session.state, SessionState::Connecting);
    assert!(effects.is_empty());
}

#[rstest]
fn test_emit_data_blocked_varint_encode_failure(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_max_data = u64::MAX;
    fixture_server_session.data_sent = u64::MAX;
    fixture_server_session.blocked_stream_ids.insert(4);

    let effect = fixture_server_session.emit_data_blocked();

    assert!(effect.is_none());
}

#[rstest]
fn test_emit_streams_blocked_varint_encode_failure(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.peer_max_streams_bidi = u64::MAX;
    fixture_client_session.local_streams_bidi_opened = u64::MAX;
    fixture_client_session
        .blocked_stream_request_ids_bidi
        .push_back(500);

    let effect = fixture_client_session.emit_streams_blocked(false);

    assert!(effect.is_none());
    assert!(
        fixture_client_session
            .last_streams_blocked_bidi_sent
            .is_none()
    );
}

#[rstest]
fn test_flush_blocked_stream_requests_signals_streams_blocked(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.local_streams_bidi_opened =
        fixture_client_session.peer_max_streams_bidi - 1;
    fixture_client_session
        .blocked_stream_request_ids_bidi
        .extend([500, 501]);

    let effects = fixture_client_session.flush_blocked_stream_requests(false);

    assert_eq!(
        fixture_client_session
            .blocked_stream_request_ids_bidi
            .front(),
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
                request_id: 500,
                is_unidirectional: false,
                ..
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
                capsule_value,
                ..
            }
        ] if capsule_value.as_ref() == b"\x0a"
    ));
}

#[rstest]
fn test_flush_blocked_stream_requests_without_flow_control(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.flow_control_negotiated = false;
    fixture_client_session.local_streams_bidi_opened = fixture_client_session.peer_max_streams_bidi;
    fixture_client_session
        .blocked_stream_request_ids_bidi
        .push_back(500);

    let effects = fixture_client_session.flush_blocked_stream_requests(false);

    assert!(
        fixture_client_session
            .blocked_stream_request_ids_bidi
            .is_empty()
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream {
            request_id: 500,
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
            stream_id: 1,
            end_stream: false,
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
        [
            Effect::SendQuicStreamData {
                stream_id: 1,
                end_stream: false,
                ..
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
                ..
            }
        ]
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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, peer_max_data), Some(()));

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &buffer.freeze(), 1.0);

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
            stream_id: 1,
            data,
            end_stream: false,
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
fn test_get_keying_material_invalid_length(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let long_label = "a".repeat(256);
    let effects = fixture_client_session.get_keying_material(500, &long_label, b"context", 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate invalid");
    }
}

#[rstest]
fn test_get_keying_material_success(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let context = b"test_context";
    let label = "test_label";
    let effects = fixture_client_session.get_keying_material(500, label, context, 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetTlsKeyingMaterial {
            request_id: 500,
            length: 32,
            ..
        }]
    ));

    if let [
        Effect::GetTlsKeyingMaterial {
            label: exported_label,
            context: exported_context,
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
fn test_get_keying_material_wrong_state(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connecting;
    let effects = fixture_client_session.get_keying_material(500, "label", b"context", 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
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
            request_id: 500,
            session_id: 100,
        }]
    ));
}

#[rstest]
#[case::closed(SessionState::Closed)]
#[case::closing(SessionState::Closing)]
fn test_get_max_datagram_size_wrong_state(
    mut fixture_server_session: Session,
    #[case] state: SessionState,
) {
    fixture_server_session.state = state;

    let effects = fixture_server_session.get_max_datagram_size(500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            request_id: 500,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            reason,
        }] if reason == "wt_session validate failed"
    ));
}

#[rstest]
fn test_get_stream_diagnostics_not_found(fixture_server_session: Session) {
    let effects = fixture_server_session.get_stream_diagnostics(99, 500);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Stream,
            ..
        }]
    ));
}

#[rstest]
fn test_get_stream_diagnostics_success(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.get_stream_diagnostics(1, 500);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            result: RequestResult::StreamDiagnostics(_),
            ..
        }]
    ));
}

#[rstest]
fn test_handle_request_stream_closed_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects =
        fixture_server_session.handle_request_stream_closed(Some(ERR_H3_MESSAGE_ERROR), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.close_code, None);
    assert_eq!(fixture_server_session.close_reason, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event_type: EventType::SessionClosed,
            error_code: None,
            reason: None,
            ..
        }]
    ));
}

#[rstest]
fn test_handle_request_stream_closed_after_stop_sending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);

    let effects = fixture_server_session.handle_request_stream_closed(None, 2.0);

    assert_eq!(fixture_server_session.closed_at, Some(2.0));
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event_type: EventType::SessionClosed,
            error_code: Some(ERR_APP_NO_ERROR),
            reason: Some(reason),
            ..
        }] if reason.is_empty()
    ));
}

#[rstest]
fn test_handle_request_stream_closed_clears_pending_queues(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_server_session.receive_stream(4, 1.0);

    fixture_server_session.handle_request_stream_closed(None, 1.0);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_closes_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.handle_request_stream_closed(None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.close_code, Some(ERR_APP_NO_ERROR));
    assert_eq!(fixture_server_session.close_reason.as_deref(), Some(""));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseH3RequestStream { stream_id: 100 },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: Some(ERR_APP_NO_ERROR),
                reason: Some(reason),
                ..
            }
        ] if reason.is_empty()
    ));
}

#[rstest]
fn test_handle_request_stream_closed_fails_pending_datagram_requests(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.handle_request_stream_closed(None, 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_handle_request_stream_closed_idempotent(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let effects = fixture_server_session.handle_request_stream_closed(None, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);

    let effects = fixture_server_session.handle_request_stream_closed(None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(0.5));
    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_rejected_aborts_session(mut fixture_client_session: Session) {
    let effects = fixture_client_session.handle_request_stream_rejected(1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert_eq!(fixture_client_session.closed_at, Some(1.0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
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
            .blocked_stream_request_ids_bidi
            .is_empty()
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            request_id: 500,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
    ));
}

#[rstest]
#[case::bidirectional(false)]
#[case::unidirectional(true)]
fn test_handle_stream_blocked_requeues_request(
    mut fixture_client_session: Session,
    #[case] is_unidirectional: bool,
) {
    fixture_client_session.state = SessionState::Connected;
    fixture_client_session.create_stream(500, is_unidirectional);

    let effects = fixture_client_session.handle_stream_blocked(500, is_unidirectional);

    let (opened, blocked_stream_request_ids) = if is_unidirectional {
        (
            fixture_client_session.local_streams_uni_opened,
            &fixture_client_session.blocked_stream_request_ids_uni,
        )
    } else {
        (
            fixture_client_session.local_streams_bidi_opened,
            &fixture_client_session.blocked_stream_request_ids_bidi,
        )
    };
    assert!(effects.is_empty());
    assert_eq!(opened, 0);
    assert_eq!(blocked_stream_request_ids.front(), Some(&500));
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
                stream_id: 1,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::StopQuicStream {
                stream_id: 1,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::FailUserRequest {
                request_id: 500,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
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
                event_type: EventType::StreamOpened,
                is_peer_initiated: Some(false),
                ..
            },
            Effect::CompleteUserRequest { .. }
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
                stream_id: 3,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::FailUserRequest {
                request_id: 500,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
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
                direction: Some(StreamDirection::SendOnly),
                ..
            },
            Effect::CompleteUserRequest { .. }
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
                    event_type: EventType::StreamOpened,
                    ..
                },
                Effect::EmitStreamEvent {
                    event_type: EventType::StreamAllDataCommitted,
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
    fixture_server_session.receive_stream_data(4, Bytes::new(), true, 1.0);
    fixture_server_session.write_stream(4, 501, Bytes::new(), true);
    fixture_server_session.handle_stream_data_sent(4);

    let effects = fixture_server_session.handle_stream_data_acknowledged(4);

    assert!(!fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.peer_streams_bidi_closed, 9);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                stream_id: 4,
                event_type: EventType::StreamAllDataCommitted,
                ..
            },
            Effect::EmitStreamEvent {
                stream_id: 4,
                event_type: EventType::StreamClosed,
                ..
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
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
            stream_id: 1,
            event_type: EventType::StreamAllDataCommitted,
            ..
        }]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.handle_stream_data_acknowledged(99);

    assert!(effects.is_empty());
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

    let mut buffer = BytesMut::new();
    assert_eq!(
        utils::write_varint(&mut buffer, (4 * 1024 * 1024) + 500),
        Some(())
    );
    assert!(fixture_server_session.blocked_stream_ids.contains(&1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Capsule {
            capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
            capsule_value,
            ..
        }] if capsule_value == &buffer.freeze()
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
            Effect::CompleteUserRequest {
                request_id: 500,
                result: RequestResult::None,
            },
            Effect::SendQuicStreamData {
                stream_id: 1,
                data,
                end_stream: false,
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
        [Effect::CompleteUserRequest {
            request_id: 500,
            result: RequestResult::None,
        }]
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

#[rstest]
fn test_read_datagram_connecting_state(mut fixture_server_session: Session) {
    fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_session.pending_datagrams.len(), 1);
    assert_eq!(
        fixture_server_session.pending_datagram_request_ids.front(),
        Some(&600)
    );
}

#[rstest]
fn test_read_datagram_pending(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(effects.is_empty());
    assert_eq!(
        fixture_server_session.pending_datagram_request_ids.front(),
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
        [Effect::CompleteUserRequest {
            request_id: 600,
            result: RequestResult::Datagram(data),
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
        [Effect::CompleteUserRequest {
            request_id: 600,
            result: RequestResult::Datagram(data),
        }] if data.as_ref() == b"data"
    ));
    assert!(fixture_server_session.pending_datagrams.is_empty());
}

#[rstest]
fn test_read_datagram_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.read_datagram(600, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            request_id: 600,
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
    ));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_read_stream_closes_and_cleans_up(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    fixture_server_session.reset_stream(1, 501, 0);
    fixture_server_session.receive_stream_data(1, Bytes::new(), true, 1.0);

    let effects = fixture_server_session.read_stream(1, 502, 1024);

    assert!(!fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserRequest {
                request_id: 502,
                result: RequestResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                stream_id: 1,
                event_type: EventType::StreamClosed,
                ..
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_read_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.read_stream(99, 500, 1024);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Stream,
            ..
        }]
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
            stream_id: 1,
            max_size: 1024,
        }]
    ));
}

#[rstest]
fn test_receive_acceptance_replays_pending_queues(mut fixture_client_session: Session) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.read_datagram(600, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    let effects =
        fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), Some(200), 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Connected);
    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(
        fixture_client_session
            .pending_datagram_request_ids
            .is_empty()
    );
    assert!(fixture_client_session.pending_streams.is_empty());

    let has_datagram_result = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::CompleteUserRequest {
                request_id: 600,
                result: RequestResult::Datagram(data),
            } if data.as_ref() == b"datagram"
        )
    });
    let has_stream_opened = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitStreamEvent {
                event_type: EventType::StreamOpened,
                stream_id: 1,
                ..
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
        Some(200),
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
                event_type: EventType::SessionReady,
                path: None,
                headers: None,
                wt_available_protocols: None,
                wt_protocol: Some(wt_protocol),
                response_headers: Some(emitted_response_headers),
                status_code: Some(200),
                ..
            }
        ] if wt_protocol == "h3" && *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_acceptance_when_closing(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closing;

    let effects =
        fixture_client_session.receive_acceptance(vec![], Some("h3".to_owned()), Some(200), 1.0);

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
    let effects = fixture_client_session.receive_acceptance(
        vec![],
        wt_protocol.map(str::to_owned),
        Some(200),
        1.0,
    );

    assert_eq!(fixture_client_session.ready_at, None);
    assert_eq!(fixture_client_session.response_headers, Some(vec![]));
    assert_eq!(fixture_client_session.status_code, Some(200));
    assert_eq!(fixture_client_session.wt_protocol, None);
    assert_eq!(fixture_client_session.closed_at, Some(1.0));
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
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

    let effects = fixture_client_session.receive_acceptance(vec![], None, Some(200), 1.0);

    assert!(!fixture_client_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                stream_id: 1,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::StopQuicStream {
                stream_id: 1,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_with_unoffered_wt_protocol_when_closing(
    mut fixture_client_session: Session,
) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session.closed_at = Some(0.5);

    let effects = fixture_client_session.receive_acceptance(vec![], None, Some(200), 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert_eq!(fixture_client_session.closed_at, Some(0.5));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_ALPN_ERROR,
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_without_wt_available_protocols_success(
    mut fixture_client_session: Session,
) {
    fixture_client_session.wt_available_protocols = None;

    let effects = fixture_client_session.receive_acceptance(vec![], None, Some(200), 1.0);

    assert_eq!(fixture_client_session.wt_protocol, None);
    assert_eq!(fixture_client_session.state, SessionState::Connected);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 100 },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionReady,
                wt_protocol: None,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_acceptance_wrong_state(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let effects = fixture_client_session.receive_acceptance(vec![], None, Some(200), 1.0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_capsule_close_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    buffer.put_slice(b"reason");

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        1.0,
    );

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.close_code, Some(404));
    assert_eq!(
        fixture_server_session.close_reason,
        Some("reason".to_owned())
    );

    let has_close_event = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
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
                stream_id: 100,
                error_code: ERR_WT_SESSION_GONE,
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
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    buffer.put_slice(b"reason");

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        2.0,
    );

    assert_eq!(fixture_server_session.closed_at, Some(2.0));
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: Some(404),
                reason: Some(reason),
                ..
            }
        ] if reason == "reason"
    ));
}

#[rstest]
fn test_receive_capsule_close_session_exceeds_size_limit(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    let limit = usize::try_from(WT_CLOSE_REASON_SIZE_LIMIT).unwrap_or(usize::MAX);
    buffer.put_slice(&vec![b'a'; limit + 1]);

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_close_session_fails_pending_datagram_requests(
    mut fixture_server_session: Session,
) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    buffer.put_slice(b"reason");

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        1.0,
    );

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_capsule_close_session_invalid_length(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let buffer = Bytes::from(vec![0x00, 0x01]);

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_CLOSE_SESSION, &buffer, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_close_session_invalid_utf8(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    buffer.put_slice(&[0xFF, 0xFF]);

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_close_session_invalid_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);
    let buffer = Bytes::from(vec![0x00, 0x01]);

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_CLOSE_SESSION, &buffer, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(0.5));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_MESSAGE_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_MESSAGE_ERROR,
            }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_close_session_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);
    let mut buffer = BytesMut::new();
    buffer.put_u32(404);
    buffer.put_slice(b"reason");

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        &buffer.freeze(),
        1.0,
    );

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(0.5));
    assert_eq!(fixture_server_session.close_code, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopH3RequestStream {
            stream_id: 100,
            error_code: ERR_WT_SESSION_GONE,
        }]
    ));
}

#[rstest]
fn test_receive_capsule_data_blocked_no_replenish(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = 4 * 1024 * 1024;
    fixture_server_session.data_consumed = 0;

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_DATA_BLOCKED, &Bytes::new(), 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionDataBlocked,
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

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_DATA_BLOCKED, &Bytes::new(), 1.0);

    assert!(fixture_server_session.local_max_data > 100);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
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

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_DATA_BLOCKED, &Bytes::new(), 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_drain_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_DRAIN_SESSION, &Bytes::new(), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionDraining,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_flow_control_negotiation_fallback(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.flow_control_negotiated = false;

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
        &Bytes::new(),
        1.0,
    );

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

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_DRAIN_SESSION, &Bytes::new(), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Draining);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionDraining,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_forbidden_type_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_STREAM_DATA, &Bytes::new(), 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_FRAME_UNEXPECTED,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_malformed_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let data = Bytes::from(vec![0xFF]);
    let effects = fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &data, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_GENERAL_PROTOCOL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_data_decreased_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.peer_max_data = 5 * 1024 * 1024;
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 4 * 1024 * 1024), Some(()));

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &buffer.freeze(), 1.0);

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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 5 * 1024 * 1024), Some(()));

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &buffer.freeze(), 1.0);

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
    let data = Bytes::from(vec![0x80, 0x50, 0x00, 0x00]);

    let effects = fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &data, 1.0);

    assert_eq!(fixture_server_session.peer_max_data, peer_max_data);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionMaxDataUpdated,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_max_streams_bidi_decreased_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 5), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
        &buffer.freeze(),
        1.0,
    );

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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 10), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
        &buffer.freeze(),
        1.0,
    );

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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, huge_limit), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
        &buffer.freeze(),
        1.0,
    );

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
fn test_receive_capsule_max_streams_bidi_malformed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let data = Bytes::from(vec![0xFF]);

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_STREAMS_BIDI, &data, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_GENERAL_PROTOCOL_ERROR,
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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, huge_limit), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
        &buffer.freeze(),
        1.0,
    );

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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 5), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
        &buffer.freeze(),
        1.0,
    );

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
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 10), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
        &buffer.freeze(),
        1.0,
    );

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
fn test_receive_capsule_max_streams_uni_malformed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let data = Bytes::from(vec![0xFF]);
    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_STREAMS_UNI, &data, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_GENERAL_PROTOCOL_ERROR,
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
        .blocked_stream_request_ids_uni
        .push_back(500);

    let data = Bytes::from(vec![0x14]);

    let effects =
        fixture_client_session.receive_capsule(WT_CAPSULE_TYPE_MAX_STREAMS_UNI, &data, 1.0);

    assert_eq!(fixture_client_session.peer_max_streams_uni, 20);
    assert!(
        fixture_client_session
            .blocked_stream_request_ids_uni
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
        .blocked_stream_request_ids_bidi
        .push_back(500);

    let data = Bytes::from(vec![0x14]);

    let effects =
        fixture_client_session.receive_capsule(WT_CAPSULE_TYPE_MAX_STREAMS_BIDI, &data, 1.0);

    assert_eq!(fixture_client_session.peer_max_streams_bidi, 20);
    assert_eq!(fixture_client_session.local_streams_bidi_opened, 11);
    assert!(
        fixture_client_session
            .blocked_stream_request_ids_bidi
            .is_empty()
    );

    let has_create = effects
        .iter()
        .any(|effect| matches!(effect, Effect::CreateH3WebTransportStream { .. }));
    assert!(has_create);
}

#[rstest]
fn test_receive_capsule_stream_data_blocked_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_STREAM_DATA_BLOCKED,
        &Bytes::new(),
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_FRAME_UNEXPECTED,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_streams_blocked_limit_exceeded_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let huge_limit = WT_STREAMS_LIMIT + 1;
    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, huge_limit), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
        &buffer.freeze(),
        1.0,
    );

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
fn test_receive_capsule_streams_blocked_malformed_error(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let data = Bytes::from(vec![0xFF]);

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI, &data, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_GENERAL_PROTOCOL_ERROR,
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_receive_capsule_streams_blocked_no_replenish(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_bidi = 1000;
    fixture_server_session.peer_streams_bidi_closed = 0;

    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 100), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_STREAMS_BLOCKED_BIDI,
        &buffer.freeze(),
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionStreamsBlocked,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_streams_blocked_replenishes_credit(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_uni = 10;
    fixture_server_session.peer_streams_uni_closed = 8;
    fixture_server_session.initial_max_streams_uni = 10;

    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 10), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
        &buffer.freeze(),
        1.0,
    );

    assert!(fixture_server_session.local_max_streams_uni > 10);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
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

    let mut buffer = BytesMut::new();
    assert_eq!(utils::write_varint(&mut buffer, 10), Some(()));

    let effects = fixture_server_session.receive_capsule(
        WT_CAPSULE_TYPE_STREAMS_BLOCKED_UNI,
        &buffer.freeze(),
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
                ..
            },
            Effect::ReceiveH3Capsule { stream_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_capsule_unknown_type_no_op(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_capsule(0xFFFF, &Bytes::new(), 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveH3Capsule { stream_id: 100 }]
    ));
}

#[rstest]
fn test_receive_capsule_when_closing_ignored(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &Bytes::new(), 1.0);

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

    let effects =
        fixture_server_session.receive_capsule(WT_CAPSULE_TYPE_MAX_DATA, &Bytes::new(), 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_datagram_answers_pending_request(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.receive_datagram(Bytes::from_static(b"data"), 1.0, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 600,
            result: RequestResult::Datagram(data),
        }] if data.as_ref() == b"data"
    ));
    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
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
        fixture_server_session.pending_datagram_request_ids.front(),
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
}

#[rstest]
fn test_receive_rejection(mut fixture_client_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];

    let effects =
        fixture_client_session.receive_rejection(response_headers.clone(), Some(403), 1.0);

    assert_eq!(fixture_client_session.closed_at, Some(1.0));
    assert_eq!(
        fixture_client_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_client_session.status_code, Some(403));
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert_eq!(fixture_client_session.close_code, None);
    assert_eq!(fixture_client_session.close_reason, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event_type: EventType::SessionClosed,
            response_headers: Some(emitted_response_headers),
            status_code: Some(403),
            error_code: None,
            reason: None,
            ..
        }] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_rejection_after_stop_sending(mut fixture_client_session: Session) {
    fixture_client_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];

    let effects =
        fixture_client_session.receive_rejection(response_headers.clone(), Some(403), 2.0);

    assert_eq!(fixture_client_session.closed_at, Some(2.0));
    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event_type: EventType::SessionClosed,
            response_headers: Some(emitted_response_headers),
            status_code: Some(403),
            ..
        }] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_receive_rejection_clears_pending_queues(mut fixture_client_session: Session) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    fixture_client_session.receive_rejection(vec![], Some(403), 1.0);

    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(fixture_client_session.pending_streams.is_empty());
}

#[rstest]
fn test_receive_rejection_fails_pending_datagram_requests(mut fixture_client_session: Session) {
    fixture_client_session.read_datagram(600, 1.0);

    let effects = fixture_client_session.receive_rejection(vec![], Some(403), 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_client_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_rejection_idempotent(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closed;
    let effects = fixture_client_session.receive_rejection(vec![], Some(403), 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_rejection_when_closing(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Closing;
    fixture_client_session.closed_at = Some(0.5);

    let effects = fixture_client_session.receive_rejection(vec![], Some(403), 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closed);
    assert_eq!(fixture_client_session.closed_at, Some(0.5));
    assert_eq!(fixture_client_session.response_headers, None);
    assert_eq!(fixture_client_session.status_code, None);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.receive_reset_stream(1, 0, 1.0);
    assert!(matches!(
        effects.first(),
        Some(Effect::EmitStreamEvent {
            event_type: EventType::StreamResetReceived,
            ..
        })
    ));
}

#[rstest]
fn test_receive_reset_stream_buffers_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.receive_reset_stream(4, 0, 1.0);

    assert!(effects.is_empty());
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [
                Effect::EmitStreamEvent {
                    event_type: EventType::StreamOpened,
                    ..
                },
                Effect::EmitStreamEvent {
                    event_type: EventType::StreamResetReceived,
                    ..
                }
            ]
        )
    ));
}

#[rstest]
fn test_receive_reset_stream_connect_stream_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(1.0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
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
    fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR, 2.0);

    assert_eq!(fixture_server_session.closed_at, Some(2.0));
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_connect_stream_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);

    let effects = fixture_server_session.receive_reset_stream(100, ERR_H3_MESSAGE_ERROR, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(fixture_server_session.closed_at, Some(0.5));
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

    let effects = fixture_server_session.receive_reset_stream(4, 0, 1.0);

    assert!(!fixture_server_session.has_stream(4));
    let has_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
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

    let effects = fixture_server_session.receive_reset_stream(2, 0, 1.0);

    assert!(!fixture_server_session.has_stream(2));
    assert_eq!(fixture_server_session.peer_streams_uni_closed, 9);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                stream_id: 2,
                event_type: EventType::StreamResetReceived,
                ..
            },
            Effect::EmitStreamEvent {
                stream_id: 2,
                event_type: EventType::StreamClosed,
                ..
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_unknown_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_reset_stream(99, 0, 1.0);
    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stop_sending_buffers_pending_stream_events(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);

    let effects = fixture_server_session.receive_stop_sending(4, 0, 1.0);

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
                    event_type: EventType::StreamOpened,
                    ..
                },
                Effect::EmitStreamEvent {
                    event_type: EventType::StreamStopSendingReceived,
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

    fixture_server_session.receive_stop_sending(1, 0, 1.0);

    assert!(fixture_server_session.has_stream(1));
    assert!(fixture_server_session.blocked_stream_ids.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_aborts_session(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_REQUEST_CANCELLED, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert_eq!(fixture_server_session.closed_at, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            stream_id: 100,
            error_code: ERR_H3_REQUEST_CANCELLED,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_clears_pending_queues(
    mut fixture_client_session: Session,
) {
    fixture_client_session.receive_datagram(Bytes::from_static(b"datagram"), 1.0, 1.0);
    fixture_client_session.receive_stream(1, 1.0);

    fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert!(fixture_client_session.pending_datagrams.is_empty());
    assert!(fixture_client_session.pending_streams.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_connecting_client_aborts_session(
    mut fixture_client_session: Session,
) {
    let effects = fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert_eq!(fixture_client_session.state, SessionState::Closing);
    assert_eq!(fixture_client_session.closed_at, None);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            stream_id: 100,
            error_code: ERR_H3_NO_ERROR,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_connecting_server_aborts_session(
    mut fixture_server_session: Session,
) {
    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert_eq!(fixture_server_session.closed_at, Some(1.0));
    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_NO_ERROR,
            },
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_connect_stream_fails_pending_datagram_requests(
    mut fixture_client_session: Session,
) {
    fixture_client_session.read_datagram(600, 1.0);

    let effects = fixture_client_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_client_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_receive_stop_sending_connect_stream_when_closed(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stop_sending_connect_stream_when_closing(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closing;
    fixture_server_session.closed_at = Some(0.5);

    let effects = fixture_server_session.receive_stop_sending(100, ERR_H3_NO_ERROR, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            stream_id: 100,
            error_code: ERR_H3_NO_ERROR,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_delegates(mut fixture_server_session: Session) {
    fixture_server_session.handle_stream_created(1, 500, false, 1.0);
    let effects = fixture_server_session.receive_stop_sending(1, 0, 1.0);
    assert!(matches!(
        effects.first(),
        Some(Effect::EmitStreamEvent {
            event_type: EventType::StreamStopSendingReceived,
            ..
        })
    ));
}

#[rstest]
fn test_receive_stop_sending_unknown_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_stop_sending(99, 0, 1.0);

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
                stream_id: 400,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::StopQuicStream {
                stream_id: 400,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_connecting_state_buffers_stream(mut fixture_server_session: Session) {
    let effects = fixture_server_session.receive_stream(4, 1.0);

    assert!(effects.is_empty());
    assert!(fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.peer_streams_bidi_opened, 1);
    assert!(matches!(
        fixture_server_session.pending_streams.front(),
        Some((4, buffered_effects)) if matches!(
            buffered_effects.as_slice(),
            [Effect::EmitStreamEvent {
                event_type: EventType::StreamOpened,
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
    let effects = fixture_server_session.receive_stream_data(1, huge_data, false, 1.0);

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
    let effects = fixture_server_session.receive_stream_data(1, huge_data, false, 1.0);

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
    let effects = fixture_server_session.receive_stream_data(1, data, false, 1.0);

    let has_capsule = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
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

    let effects = fixture_server_session.receive_stream_data(4, Bytes::new(), true, 1.0);

    assert!(!fixture_server_session.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserRequest {
                request_id: 501,
                result: RequestResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                stream_id: 4,
                event_type: EventType::StreamClosed,
                ..
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
                ..
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_receive_stream_data_unknown_stream_client(mut fixture_client_session: Session) {
    fixture_client_session.state = SessionState::Connected;
    let effects = fixture_client_session.receive_stream_data(2, Bytes::new(), false, 1.0);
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
                stream_id: 44,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::StopQuicStream {
                stream_id: 44,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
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
                stream_id: 1,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::StopQuicStream {
                stream_id: 1,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
                capsule_value,
                ..
            }
        ] if capsule_value.as_ref() == b"\x0f"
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
                stream_id: 3,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_UNI,
                capsule_value,
                ..
            }
        ] if capsule_value.as_ref() == b"\x0f"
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
        [Effect::EmitStreamEvent {
            stream_id: 400,
            event_type: EventType::StreamOpened,
            ..
        }]
    ));
}

#[rstest]
#[case::accepted(ERR_WT_SESSION_GONE, Some(200))]
#[case::unaccepted(ERR_WT_BUFFERED_STREAM_REJECTED, None)]
fn test_receive_stream_on_terminated_session_rejected(
    mut fixture_server_session: Session,
    #[case] expected_error_code: ErrorCode,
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
                stream_id: 4,
                error_code: reset_error_code,
            },
            Effect::StopQuicStream {
                stream_id: 4,
                error_code: stop_error_code,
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
        [Effect::EmitStreamEvent {
            stream_id: 4,
            event_type: EventType::StreamOpened,
            session_id: Some(100),
            direction: Some(StreamDirection::Bidirectional),
            is_peer_initiated: Some(true),
            error_code: None,
        }]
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
                stream_id: 402,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::ResetH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
            },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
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
            stream_id: 2,
            error_code: ERR_WT_SESSION_GONE,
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
            stream_id: 2,
            event_type: EventType::StreamOpened,
            direction: Some(StreamDirection::ReceiveOnly),
            ..
        }]
    ));
}

#[rstest]
fn test_reject_session_appends_headers(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from("retry-after"), Bytes::from("120"))];

    let effects = fixture_server_session.reject(500, headers, 429, None, 1.0);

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

    fixture_server_session.reject(500, vec![], 403, None, 1.0);

    assert!(fixture_server_session.pending_datagrams.is_empty());
    assert!(fixture_server_session.pending_streams.is_empty());
}

#[rstest]
fn test_reject_session_client_failure(mut fixture_client_session: Session) {
    let effects = fixture_client_session.reject(500, vec![], 403, None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_reject_session_fails_pending_datagram_requests(mut fixture_server_session: Session) {
    fixture_server_session.read_datagram(600, 1.0);

    let effects = fixture_server_session.reject(500, vec![], 403, None, 1.0);

    assert!(effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                request_id: 600,
                source: ErrorSource::Session,
                ..
            }
        )
    }));
    assert!(
        fixture_server_session
            .pending_datagram_request_ids
            .is_empty()
    );
}

#[rstest]
fn test_reject_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utils::field_size(b":status", b"403") - 1;

    let effects =
        fixture_server_session.reject(500, vec![], 403, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_field_section validate exceeded");
    }
}

#[rstest]
fn test_reject_session_field_section_within_peer_limit_success(
    mut fixture_server_session: Session,
) {
    let peer_max_field_section_size = utils::field_size(b":status", b"403");

    let effects =
        fixture_server_session.reject(500, vec![], 403, Some(peer_max_field_section_size), 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);

    assert!(matches!(
        effects.first(),
        Some(Effect::SendH3Headers { .. })
    ));
}

#[rstest]
fn test_reject_session_headers_exceeding_size_limit_failure(mut fixture_server_session: Session) {
    let headers = vec![(
        Bytes::from("retry-after"),
        Bytes::from(vec![b'a'; H3_FIELD_STRING_SIZE_LIMIT + 1]),
    )];

    let effects = fixture_server_session.reject(500, headers, 403, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate exceeded");
    }
}

#[rstest]
fn test_reject_session_invalid_headers_failure(mut fixture_server_session: Session) {
    let headers = vec![(Bytes::from(":status"), Bytes::from("204"))];

    let effects = fixture_server_session.reject(500, headers, 403, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Connecting);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: None,
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "h3_headers validate invalid");
    }
}

#[rstest]
fn test_reject_session_server_success(mut fixture_server_session: Session) {
    let response_headers = vec![(Bytes::from(":status"), Bytes::from("403"))];
    let status_code = 403;
    let effects = fixture_server_session.reject(500, vec![], status_code, None, 1.0);

    assert_eq!(fixture_server_session.state, SessionState::Closed);
    assert_eq!(
        fixture_server_session.response_headers,
        Some(response_headers.clone())
    );
    assert_eq!(fixture_server_session.status_code, Some(403));
    assert_eq!(fixture_server_session.close_code, None);
    assert_eq!(fixture_server_session.close_reason, None);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::StopH3RequestStream {
                stream_id: 100,
                error_code: ERR_H3_NO_ERROR,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                response_headers: Some(emitted_response_headers),
                status_code: Some(403),
                error_code: None,
                reason: None,
                ..
            },
            Effect::CompleteUserRequest { .. }
        ] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
#[case(false, 100)]
#[case(false, 299)]
#[case(true, 300)]
#[case(true, 599)]
#[case(false, 600)]
fn test_reject_session_status_code_range(
    mut fixture_server_session: Session,
    #[case] is_valid: bool,
    #[case] status_code: u16,
) {
    let effects = fixture_server_session.reject(500, vec![], status_code, None, 1.0);

    if is_valid {
        assert_eq!(fixture_server_session.state, SessionState::Closed);
    } else {
        assert_eq!(fixture_server_session.state, SessionState::Connecting);
        assert!(matches!(
            effects.as_slice(),
            [Effect::FailUserRequest { reason, .. }] if reason == "wt_session validate invalid"
        ));
    }
}

#[rstest]
fn test_reject_session_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    let effects = fixture_server_session.reject(500, vec![], 403, None, 1.0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_session validate failed");
    }
}

#[rstest]
fn test_replay_pending_queues_skips_inactive_stream(mut fixture_server_session: Session) {
    fixture_server_session.receive_stream(4, 1.0);
    fixture_server_session.receive_reset_stream(4, 0, 1.0);
    fixture_server_session.reset_stream(4, 500, 0);
    assert!(!fixture_server_session.has_stream(4));
    assert_eq!(fixture_server_session.pending_streams.len(), 1);

    let effects =
        fixture_server_session.receive_acceptance(vec![], Some("h3".to_owned()), Some(200), 1.0);

    let has_opened = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::EmitStreamEvent {
                event_type: EventType::StreamOpened,
                ..
            }
        )
    });
    assert!(!has_opened);
}

#[rstest]
#[case(10, Some(110), true, 100, 100)]
#[case(50, None, false, 100, 100)]
#[case(60, Some(160), false, 100, 100)]
#[case(20, None, true, u64::MAX - 10, 10)]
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
                capsule_type: WT_CAPSULE_TYPE_MAX_DATA,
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
fn test_replenish_data_credit_varint_encode_failure(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_data = 1u64 << 62;
    fixture_server_session.data_consumed = 1u64 << 62;

    let effect = fixture_server_session.replenish_data_credit(true);

    assert!(effect.is_none());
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
#[case(Some(12), true, 10, 10, 2)]
#[case(None, false, 10, 10, 4)]
#[case(Some(16), false, 10, 10, 6)]
#[case(None, true, 10, 20, 5)]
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
                capsule_type: WT_CAPSULE_TYPE_MAX_STREAMS_BIDI,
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
fn test_replenish_streams_credit_varint_encode_failure(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Connected;
    fixture_server_session.local_max_streams_bidi = 1u64 << 62;
    fixture_server_session.peer_streams_bidi_closed = 1u64 << 62;
    fixture_server_session.initial_max_streams_bidi = 1u64 << 62;

    let effect = fixture_server_session.replenish_streams_credit(false, true);

    assert!(effect.is_none());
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
    fixture_server_session.receive_stream_data(1, Bytes::new(), true, 1.0);

    let effects = fixture_server_session.reset_stream(1, 502, 0);

    assert!(!fixture_server_session.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 1, .. },
            Effect::CompleteUserRequest {
                request_id: 502,
                ..
            },
            Effect::EmitStreamEvent {
                stream_id: 1,
                event_type: EventType::StreamClosed,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_reset_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.reset_stream(99, 500, 0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 500,
            result: RequestResult::None,
        }]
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
            Effect::CompleteUserRequest {
                request_id: 501,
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
            request_id: 500,
            session_id: 100,
            data
        }] if data.as_ref() == b"datagram"
    ));
}

#[rstest]
fn test_send_datagram_wrong_state(mut fixture_server_session: Session) {
    fixture_server_session.state = SessionState::Closed;
    let data = Bytes::from_static(b"datagram");
    let effects = fixture_server_session.send_datagram(500, data);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Session,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
    ));

    if let [Effect::FailUserRequest { reason, .. }] = effects.as_slice() {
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
            Effect::CompleteUserRequest {
                request_id: 501,
                ..
            },
            Effect::EmitStreamEvent {
                stream_id: 1,
                event_type: EventType::StreamClosed,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_stop_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.stop_stream(99, 500, 0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 500,
            result: RequestResult::None,
        }]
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
            Effect::CompleteUserRequest {
                request_id: 501,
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
            capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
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
            capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
            ..
        }
    )));

    let data2 = Bytes::from_static(b"blocked2");
    let effects2 = fixture_server_session.write_stream(1, 502, data2, false);

    let has_blocked_capsule = effects2.iter().any(|effect| {
        matches!(
            effect,
            Effect::SendH3Capsule {
                capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
                ..
            }
        )
    });
    assert!(!has_blocked_capsule);
}

#[rstest]
fn test_write_stream_end_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.write_stream(99, 500, Bytes::new(), true);
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 500,
            result: RequestResult::None,
        }]
    ));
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
            stream_id: 1,
            data,
            end_stream: true,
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
                capsule_type: WT_CAPSULE_TYPE_DATA_BLOCKED,
                ..
            }
        )
    });
    assert!(!has_blocked_capsule);
}

#[rstest]
fn test_write_stream_not_found(mut fixture_server_session: Session) {
    let effects = fixture_server_session.write_stream(99, 500, Bytes::new(), false);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            source: ErrorSource::Stream,
            error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
            ..
        }]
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

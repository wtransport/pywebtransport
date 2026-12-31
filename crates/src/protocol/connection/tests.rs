//! Unit tests for the `crate::protocol::connection` module.

use std::sync::Arc;

use bytes::Bytes;
use rstest::{fixture, rstest};

use super::*;
use crate::common::constants::{
    ERR_H3_GREASE, ERR_H3_MESSAGE_ERROR, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED,
    ERR_H3_REQUEST_REJECTED, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_FLOW_CONTROL_ERROR, ERR_WT_REQUIREMENTS_NOT_MET, ERR_WT_SESSION_GONE,
    WT_AVAILABLE_PROTOCOLS, WT_PROTOCOL, WT_UPGRADE_TOKEN,
};
use crate::common::types::{ConnectionState, ConnectionTermination, H3ErrorCode, Headers};
use crate::protocol::events::{CommandError, CommandResult, ConnectionError, Effect};
use crate::protocol::h3::{H3Capsule, H3Settings};
use crate::protocol::session::SessionEvent;
use crate::protocol::stream::StreamEvent;
use crate::protocol::utilities;

fn create_client_connection(random_value: u64) -> Connection {
    Connection::new(
        42,
        Some("example.com".into()),
        ConnectionParameters {
            close_timeout: 5.0,
            early_event_parameters: None,
            initial_max_data: 4 * 1024 * 1024,
            initial_max_streams_bidi: 10,
            initial_max_streams_uni: 10,
            max_pending_datagrams: 100,
            max_pending_streams: 10,
            max_sessions: 10,
            max_streams_bidi: 100,
            pending_datagram_ttl: None,
            session_receive_window: 4 * 1024 * 1024,
        },
        random_value,
    )
}

fn create_session_request(
    headers: Headers,
    wt_available_protocols: Option<Vec<String>>,
) -> SessionRequest {
    SessionRequest {
        created_at: 1.0,
        headers,
        path: "/".into(),
        wt_available_protocols,
    }
}

#[fixture]
fn fixture_client_connection() -> Connection {
    create_client_connection(0)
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
    vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"webtransport-h3"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/wt")),
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"example.com"),
        ),
    ]
}

#[fixture]
fn fixture_request_headers() -> Headers {
    vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"example.com"),
        ),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/")),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(WT_UPGRADE_TOKEN),
        ),
    ]
}

#[fixture]
fn fixture_server_connection() -> Connection {
    let mut connection = Connection::new(
        42,
        None,
        ConnectionParameters {
            close_timeout: 5.0,
            early_event_parameters: Some(EarlyEventParameters {
                early_event_ttl: 5.0,
                max_connection_early_events: 1000,
                max_session_early_events: 100,
            }),
            initial_max_data: 4 * 1024 * 1024,
            initial_max_streams_bidi: 10,
            initial_max_streams_uni: 10,
            max_pending_datagrams: 100,
            max_pending_streams: 10,
            max_sessions: 10,
            max_streams_bidi: 100,
            pending_datagram_ttl: None,
            session_receive_window: 4 * 1024 * 1024,
        },
        0,
    );
    connection.peer_h3_datagram = 1;
    connection.peer_max_datagram_frame_size_received = true;

    connection
}

#[fixture]
fn fixture_server_settings() -> H3Settings {
    H3Settings {
        enable_connect_protocol: Some(1),
        h3_datagram: Some(1),
        wt_enabled: Some(1),
        ..Default::default()
    }
}

#[rstest]
fn test_accept_session_after_local_goaway_drains_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.local_goaway_sent = true;

    let effects = fixture_server_connection.accept_session(0, 100, vec![], None, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            ..,
            Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_accept_session_after_peer_goaway_drains_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.peer_goaway_received = true;

    let effects = fixture_server_connection.accept_session(0, 100, vec![], None, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            ..,
            Effect::CompleteUserCommand {
                command_id: 100,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_accept_session_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.accept_session(0, 100, vec![], None, 2.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitSessionEvent {
            event: SessionEvent::Ready { .. },
            ..
        }
    )));
}

#[rstest]
fn test_accept_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_max_field_section_size =
        Some(utilities::field_size(b":status", b"200"));
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    let headers = vec![(Bytes::from_static(b"server"), Bytes::from_static(b"test"))];

    let effects = fixture_server_connection.accept_session(0, 100, headers, None, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "h3_headers validate exceeded"
    ));
}

#[rstest]
fn test_accept_session_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.accept_session(999, 100, vec![], None, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_accept_session_with_wt_protocol(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    let mut headers = fixture_headers;
    headers.push((
        Bytes::from_static(WT_AVAILABLE_PROTOCOLS),
        Bytes::from_static(b"\"h3\""),
    ));
    fixture_server_connection.receive_headers(0, headers, 1.0);

    let effects = fixture_server_connection.accept_session(0, 100, vec![], Some("h3".into()), 2.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitSessionEvent {
            event: SessionEvent::Ready {
                wt_protocol: Some(protocol),
                ..
            },
            ..
        } if protocol == "h3"
    )));
}

#[rstest]
fn test_accessors(mut fixture_server_connection: Connection) {
    assert!(!fixture_server_connection.is_client());
    assert!(fixture_server_connection.is_pre_connected());
    assert!(!fixture_server_connection.is_connected());

    fixture_server_connection.state = ConnectionState::Connected;

    assert!(!fixture_server_connection.is_pre_connected());
    assert!(fixture_server_connection.is_connected());
}

#[rstest]
fn test_cancel_create_session_command_fails_command(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_blocked(100);

    let effects = fixture_client_connection.cancel_create_session_command(100);

    assert!(
        fixture_client_connection
            .blocked_create_session_command_ids
            .is_empty()
    );
    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert_eq!(fixture_client_connection.state, ConnectionState::Closing);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::FailUserCommand {
                command_id: 100,
                error: CommandError::Cancelled,
                reason,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ] if reason == "wt_session create failed"
    ));
}

#[rstest]
fn test_cancel_create_session_command_not_blocked(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));

    let effects = fixture_client_connection.cancel_create_session_command(100);

    assert!(
        fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(effects.is_empty());
}

#[rstest]
fn test_cancel_create_stream_command_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.create_stream(0, 200, true);
    fixture_server_connection.handle_stream_blocked(0, 200, true);

    let effects = fixture_server_connection.cancel_create_stream_command(0, 200);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 200,
            error: CommandError::Cancelled,
            reason,
        }] if reason == "wt_stream create failed"
    ));
}

#[rstest]
fn test_cancel_create_stream_command_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.cancel_create_stream_command(999, 100);

    assert!(effects.is_empty());
}

#[rstest]
fn test_client_create_session_limit_excludes_terminated_session(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_data = 100;
    fixture_client_connection.max_sessions = 2;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.create_session(101, create_session_request(vec![], None));
    fixture_client_connection.close_session(0, 102, 0, None);

    let effects =
        fixture_client_connection.create_session(103, create_session_request(vec![], None));

    assert!(!fixture_client_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::CreateH3RequestStream { command_id: 103 }
        ]
    ));
}

#[rstest]
fn test_client_create_session_limit_reached(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_data = 100;
    fixture_client_connection.max_sessions = 1;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));

    let effects =
        fixture_client_connection.create_session(101, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::SessionTerminated { error: None },
            ..
        }]
    ));
}

#[rstest]
fn test_client_create_session_no_flow_control_limit_reached(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_data = 0;
    fixture_client_connection.peer_initial_max_streams_bidi = 0;
    fixture_client_connection.peer_initial_max_streams_uni = 0;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));

    let effects =
        fixture_client_connection.create_session(101, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::SessionTerminated { error: None },
            ..
        }]
    ));
}

#[rstest]
fn test_client_create_session_peer_goaway_rejects(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_goaway_received = true;

    let effects =
        fixture_client_connection.create_session(100, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::ConnectionTerminated { error: None },
            ..
        }]
    ));
}

#[rstest]
fn test_client_create_session_success(
    mut fixture_client_connection: Connection,
    fixture_request_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let headers = vec![(
        Bytes::from_static(b"user-agent"),
        Bytes::from_static(b"test"),
    )];
    let mut expected_headers = fixture_request_headers;
    expected_headers.extend_from_slice(&headers);

    let effects =
        fixture_client_connection.create_session(100, create_session_request(headers, None));

    assert_eq!(
        fixture_client_connection
            .session_requests
            .get(&100)
            .map(|session_request| &session_request.headers),
        Some(&expected_headers)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3RequestStream { command_id: 100 }]
    ));
}

#[rstest]
fn test_client_create_session_with_empty_wt_available_protocols(
    mut fixture_client_connection: Connection,
    fixture_request_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;

    let effects =
        fixture_client_connection.create_session(100, create_session_request(vec![], Some(vec![])));

    assert!(matches!(
        fixture_client_connection.session_requests.get(&100),
        Some(SessionRequest {
            headers,
            wt_available_protocols: None,
            ..
        }) if *headers == fixture_request_headers
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3RequestStream { command_id: 100 }]
    ));
}

#[rstest]
fn test_client_create_session_with_field_section_exceeding_peer_limit_failure(
    mut fixture_client_connection: Connection,
    fixture_request_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let field_section_size: u64 = fixture_request_headers
        .iter()
        .map(|(key, value)| utilities::field_size(key, value))
        .sum();
    fixture_client_connection.peer_max_field_section_size = Some(field_section_size - 1);

    let effects =
        fixture_client_connection.create_session(100, create_session_request(vec![], None));

    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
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
fn test_client_create_session_with_field_section_within_peer_limit_success(
    mut fixture_client_connection: Connection,
    fixture_request_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let field_section_size: u64 = fixture_request_headers
        .iter()
        .map(|(key, value)| utilities::field_size(key, value))
        .sum();
    fixture_client_connection.peer_max_field_section_size = Some(field_section_size);

    let effects =
        fixture_client_connection.create_session(100, create_session_request(vec![], None));

    assert!(
        fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3RequestStream { command_id: 100 }]
    ));
}

#[rstest]
fn test_client_create_session_with_invalid_headers_failure(
    mut fixture_client_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;

    let effects = fixture_client_connection
        .create_session(100, create_session_request(fixture_headers, None));

    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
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
fn test_client_create_session_with_invalid_path_failure(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    let session_request = SessionRequest {
        path: "/a b".into(),
        ..create_session_request(vec![], None)
    };

    let effects = fixture_client_connection.create_session(100, session_request);

    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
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
fn test_client_create_session_with_invalid_wt_available_protocols(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let wt_available_protocols = Some(vec!["bad\nproto".into()]);

    let effects = fixture_client_connection
        .create_session(100, create_session_request(vec![], wt_available_protocols));

    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));

    if let [Effect::FailUserCommand { reason, .. }] = effects.as_slice() {
        assert_eq!(reason, "wt_available_protocols encode invalid");
    }
}

#[rstest]
fn test_client_create_session_with_wt_available_protocols(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let wt_available_protocols = Some(vec!["h3".into()]);

    let effects = fixture_client_connection
        .create_session(100, create_session_request(vec![], wt_available_protocols));

    assert!(
        fixture_client_connection
            .session_requests
            .get(&100)
            .and_then(|session_request| session_request.headers.last())
            .is_some_and(|(key, _)| key.as_ref() == WT_AVAILABLE_PROTOCOLS)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3RequestStream { command_id: 100 }]
    ));
}

#[rstest]
#[case(ConnectionState::Connecting)]
#[case(ConnectionState::Handshaking)]
fn test_client_create_session_wrong_state(
    mut fixture_client_connection: Connection,
    #[case] state: ConnectionState,
) {
    fixture_client_connection.state = state;

    let effects =
        fixture_client_connection.create_session(100, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            error: CommandError::Invalid,
            ..
        }]
    ));
}

#[rstest]
fn test_client_receive_datagram_on_unknown_session_dropped(
    mut fixture_client_connection: Connection,
) {
    let effects =
        fixture_client_connection.receive_datagram(0, Bytes::from_static(b"data"), 1.0, 1.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_client_connection.early_event_count, 0);
}

#[rstest]
#[case(200)]
#[case(204)]
fn test_client_receive_headers_accepts_session(
    mut fixture_client_connection: Connection,
    #[case] status_code: u16,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    let response_headers = vec![(
        Bytes::from_static(b":status"),
        Bytes::from(status_code.to_string()),
    )];

    let effects = fixture_client_connection.receive_headers(0, response_headers.clone(), 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 0 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    response_headers: emitted_response_headers,
                    status_code: emitted_status_code,
                    ..
                },
                session_id: 0,
            }
        ] if *emitted_response_headers == response_headers && *emitted_status_code == status_code
    ));
}

#[rstest]
fn test_client_receive_headers_after_local_goaway_drains_session(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.local_goaway_sent = true;
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];

    let effects = fixture_client_connection.receive_headers(0, response_headers, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 0 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                session_id: 0,
            },
            Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_client_receive_headers_after_peer_goaway_drains_session(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.peer_goaway_received = true;
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];

    let effects = fixture_client_connection.receive_headers(0, response_headers, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 0 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                session_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_client_receive_headers_duplicate_wt_protocol_aborts_session(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection
        .create_session(100, create_session_request(vec![], Some(vec!["h3".into()])));
    fixture_client_connection.handle_request_stream_created(0, 100);

    let response_headers = vec![
        (Bytes::from_static(b":status"), Bytes::from_static(b"200")),
        (
            Bytes::from_static(WT_PROTOCOL),
            Bytes::from_static(b"\"h3\""),
        ),
        (
            Bytes::from_static(WT_PROTOCOL),
            Bytes::from_static(b"\"h3\""),
        ),
    ];
    let effects = fixture_client_connection.receive_headers(0, response_headers, 2.0);

    assert!(!fixture_client_connection.sessions.contains_key(&0));
    assert!(fixture_client_connection.accepted_session_ids.contains(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                session_id: 0,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ]
    ));
}

#[rstest]
fn test_client_receive_headers_missing_status_closes_session(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);

    let effects = fixture_client_connection.receive_headers(0, vec![], 2.0);

    assert!(!fixture_client_connection.sessions.contains_key(&0));
    assert!(fixture_client_connection.accepted_session_ids.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: None,
                    error_code: None,
                    reason: None,
                    response_headers: Some(emitted_response_headers),
                    status_code: None,
                },
                session_id: 0,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ] if emitted_response_headers.is_empty()
    ));
}

#[rstest]
fn test_client_receive_headers_non_2xx_closes_session(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);

    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"404"))];
    let effects = fixture_client_connection.receive_headers(0, response_headers.clone(), 2.0);

    assert!(!fixture_client_connection.sessions.contains_key(&0));
    assert!(fixture_client_connection.accepted_session_ids.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: None,
                    error_code: None,
                    reason: None,
                    response_headers: Some(emitted_response_headers),
                    status_code: Some(404),
                },
                session_id: 0,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ] if *emitted_response_headers == response_headers
    ));
}

#[rstest]
fn test_client_receive_headers_not_found(mut fixture_client_connection: Connection) {
    let effects = fixture_client_connection.receive_headers(0, vec![], 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_client_receive_headers_with_negotiated_protocol_success(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection
        .create_session(100, create_session_request(vec![], Some(vec!["h3".into()])));
    fixture_client_connection.handle_request_stream_created(0, 100);

    let response_headers = vec![
        (Bytes::from_static(b":status"), Bytes::from_static(b"200")),
        (
            Bytes::from_static(WT_PROTOCOL),
            Bytes::from_static(b"\"h3\""),
        ),
    ];
    let effects = fixture_client_connection.receive_headers(0, response_headers, 2.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveH3Capsule { stream_id: 0 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready {
                    wt_protocol: Some(protocol),
                    ..
                },
                session_id: 0,
            }
        ] if protocol == "h3"
    ));
}

#[rstest]
fn test_client_receive_stream_on_unknown_session_rejected(
    mut fixture_client_connection: Connection,
) {
    let effects = fixture_client_connection.receive_stream(0, 1, 1.0);

    assert_eq!(fixture_client_connection.early_event_count, 0);
    assert!(
        fixture_client_connection
            .early_streams_bidi_closed
            .is_empty()
    );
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
            }
        ]
    ));
}

#[rstest]
#[case::abort(ERR_H3_MESSAGE_ERROR, "wt_connection abort")]
#[case::close(42, "wt_connection close")]
fn test_close_aborts_active_sessions_and_fails_session_requests(
    mut fixture_client_connection: Connection,
    #[case] error_code: H3ErrorCode,
    #[case] expected_reason: &str,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_data = 100;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.create_session(101, create_session_request(vec![], None));

    let effects = fixture_client_connection.close(Some(102), error_code, Some("bye".into()));

    assert_eq!(fixture_client_connection.state, ConnectionState::Closing);
    assert!(fixture_client_connection.sessions.is_empty());
    assert!(fixture_client_connection.session_requests.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: Some(_),
                    ..
                },
                session_id: 0,
            },
            Effect::FailUserCommand {
                command_id: 101,
                error: CommandError::ConnectionTerminated { error: Some(_) },
                reason: failure_reason,
            },
            Effect::CloseQuicConnection {
                error_code: close_error_code,
                reason: Some(close_reason),
                timeout: None,
            },
            Effect::CompleteUserCommand {
                command_id: 102,
                result: CommandResult::None,
            }
        ] if failure_reason == expected_reason
            && *close_error_code == error_code
            && close_reason == "bye"
    ));
}

#[rstest]
fn test_close_connection_lifecycle(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.close(Some(100), 42, Some("bye".into()));

    assert_eq!(fixture_server_connection.state, ConnectionState::Closing);
    assert!(matches!(
        fixture_server_connection.error.as_deref(),
        Some(ConnectionError {
            h3_error_code: Some(42),
            quic_error_code: None,
            reason: Some(reason),
            termination: ConnectionTermination::LocalClose,
        }) if reason == "bye"
    ));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseQuicConnection { .. },
            Effect::CompleteUserCommand { .. }
        ]
    ));
}

#[rstest]
fn test_close_idempotent_when_closing_or_closed(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Closing;

    let effects1 = fixture_server_connection.close(Some(100), 0, None);

    assert!(matches!(
        effects1.as_slice(),
        [Effect::CompleteUserCommand { .. }]
    ));

    fixture_server_connection.state = ConnectionState::Closed;

    let effects2 = fixture_server_connection.close(Some(100), 0, None);

    assert!(matches!(
        effects2.as_slice(),
        [Effect::CompleteUserCommand { .. }]
    ));

    let effects3 = fixture_server_connection.close(None, 0, None);

    assert!(effects3.is_empty());
}

#[rstest]
fn test_close_session_closes_connection_after_last_session(
    mut fixture_client_connection: Connection,
) {
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_data = 100;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.receive_headers(0, response_headers.clone(), 1.0);
    fixture_client_connection.create_session(101, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(4, 101);
    fixture_client_connection.receive_headers(4, response_headers, 1.0);

    let effects1 = fixture_client_connection.close_session(0, 102, 0, None);
    let effects2 = fixture_client_connection.close_session(4, 103, 0, None);
    let effects3 = fixture_client_connection.handle_request_stream_closed(0, None, 3.0);
    let effects4 = fixture_client_connection.handle_request_stream_closed(4, None, 3.0);

    assert!(
        !effects1
            .iter()
            .any(|effect| matches!(effect, Effect::CloseQuicConnection { .. }))
    );
    let Some(Effect::CloseQuicConnection {
        error_code,
        reason,
        timeout,
    }) = effects2.last()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    assert_eq!(*error_code, ERR_H3_GREASE);
    assert!(reason.is_none());
    assert_eq!(*timeout, Some(5.0));
    assert!(effects3.is_empty());
    assert!(fixture_client_connection.sessions.is_empty());
    assert!(matches!(
        effects4.as_slice(),
        [Effect::CloseQuicConnection {
            error_code: ERR_H3_GREASE,
            reason: Some(reason),
            timeout: None,
        }] if reason.is_empty()
    ));
}

#[rstest]
fn test_close_session_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.close_session(0, 100, 0, None);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(!effects.is_empty());
}

#[rstest]
fn test_close_session_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.close_session(999, 100, 0, None);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
#[case(1, ERR_H3_NO_ERROR)]
#[case(2, ERR_H3_GREASE)]
fn test_close_without_error_uses_selected_error_code(
    #[case] random_value: u64,
    #[case] expected_error_code: H3ErrorCode,
) {
    let mut connection = create_client_connection(random_value);

    let effects = connection.close(None, ERR_H3_NO_ERROR, None);

    assert!(matches!(
        connection.error.as_deref(),
        Some(ConnectionError {
            h3_error_code: Some(error_code),
            ..
        }) if *error_code == expected_error_code
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CloseQuicConnection { error_code, .. }] if *error_code == expected_error_code
    ));
}

#[rstest]
fn test_connection_initialization(fixture_server_connection: Connection) {
    let connection = fixture_server_connection;

    assert_eq!(connection.handle, 42);
    assert!(!connection.is_client());
    assert_eq!(connection.state, ConnectionState::Handshaking);
    assert!(connection.sessions.is_empty());
}

#[rstest]
fn test_create_session_server_failure(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;

    let effects =
        fixture_server_connection.create_session(100, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "wt_connection validate invalid"
    ));
}

#[rstest]
fn test_create_session_server_wrong_state(mut fixture_server_connection: Connection) {
    let effects =
        fixture_server_connection.create_session(100, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "wt_connection validate failed"
    ));
}

#[rstest]
#[case(ConnectionState::Closed)]
#[case(ConnectionState::Closing)]
fn test_create_session_terminated(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    #[case] state: ConnectionState,
) {
    fixture_server_connection.error = Some(fixture_connection_error);
    fixture_server_connection.state = state;

    let effects =
        fixture_server_connection.create_session(100, create_session_request(vec![], None));

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(error) },
            reason,
        }] if error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_create_stream_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_streams_bidi = 100;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.create_stream(0, 101, false);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateH3WebTransportStream { .. }]
    ));
}

#[rstest]
fn test_create_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.create_stream(999, 100, false);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_drain(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;

    let effects = fixture_server_connection.drain(100, 1.0);

    assert!(fixture_server_connection.local_goaway_sent);
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Goaway, Effect::CompleteUserCommand { .. }]
    ));
}

#[rstest]
fn test_drain_drains_sessions(mut fixture_server_connection: Connection, fixture_headers: Headers) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.drain(101, 2.0);

    assert!(matches!(effects.first(), Some(Effect::SendH3Goaway)));
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::SendH3Capsule {
            capsule: H3Capsule::DrainSession,
            stream_id: 0,
            ..
        }
    )));
    assert!(matches!(
        effects.last(),
        Some(Effect::CompleteUserCommand {
            command_id: 101,
            ..
        })
    ));
}

#[rstest]
fn test_drain_goaway_already_sent(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.local_goaway_sent = true;

    let effects = fixture_server_connection.drain(100, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 100,
            ..
        }]
    ));
}

#[rstest]
fn test_drain_rejects_early_events(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_datagram(4, Bytes::from_static(b"early"), 0.5, 0.5);
    fixture_server_connection.receive_stream(4, 12, 0.5);
    fixture_server_connection.receive_stream(8, 10, 0.5);

    let effects = fixture_server_connection.drain(100, 1.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(fixture_server_connection.early_event_buffer.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Goaway,
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 12,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 12,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 10,
            },
            Effect::CompleteUserCommand {
                command_id: 100,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_drain_session_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.drain_session(0, 101);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Capsule {
                capsule: H3Capsule::DrainSession,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                session_id: 0,
            },
            Effect::CompleteUserCommand {
                command_id: 101,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_drain_session_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.drain_session(999, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
#[case(ConnectionState::Closed)]
#[case(ConnectionState::Closing)]
fn test_drain_terminated(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    #[case] state: ConnectionState,
) {
    fixture_server_connection.error = Some(fixture_connection_error);
    fixture_server_connection.state = state;

    let effects = fixture_server_connection.drain(100, 1.0);

    assert!(!fixture_server_connection.local_goaway_sent);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(error) },
            reason,
        }] if error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection validate failed"
    ));
}

#[rstest]
#[case(ConnectionState::Connecting)]
#[case(ConnectionState::Handshaking)]
fn test_drain_when_not_connected(
    mut fixture_server_connection: Connection,
    #[case] state: ConnectionState,
) {
    fixture_server_connection.state = state;

    let effects = fixture_server_connection.drain(100, 1.0);

    assert!(!fixture_server_connection.local_goaway_sent);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_early_buffer_global_limit(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    for stream_id in 0..10 {
        for _ in 0..100 {
            fixture_server_connection.receive_datagram(
                stream_id,
                Bytes::from_static(b"d"),
                1.0,
                1.0,
            );
        }
    }
    assert_eq!(fixture_server_connection.early_event_count, 1000);

    let effects = fixture_server_connection.receive_stream(100, 4, 2.0);

    assert_eq!(fixture_server_connection.early_event_count, 1000);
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
            }
        ]
    ));
}

#[rstest]
#[case(ConnectionState::Closing)]
#[case(ConnectionState::Connected)]
#[case(ConnectionState::Connecting)]
#[case(ConnectionState::Handshaking)]
fn test_get_diagnostics(mut fixture_server_connection: Connection, #[case] state: ConnectionState) {
    fixture_server_connection.state = state;

    let effects = fixture_server_connection.get_diagnostics(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::ConnectionDiagnostics(diagnostics),
            ..
        }] if diagnostics.peer_enable_connect_protocol == 0
            && diagnostics.peer_h3_datagram == 1
            && diagnostics.peer_max_datagram_frame_size_received
            && diagnostics.peer_wt_enabled == 0
            && diagnostics.state == state
    ));
}

#[rstest]
fn test_get_diagnostics_reports_error(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
) {
    fixture_server_connection.error = Some(fixture_connection_error);
    fixture_server_connection.state = ConnectionState::Closing;

    let effects = fixture_server_connection.get_diagnostics(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::ConnectionDiagnostics(diagnostics),
            ..
        }] if diagnostics
            .error
            .as_ref()
            .is_some_and(|error| error.termination == ConnectionTermination::IdleTimeout)
    ));
}

#[rstest]
fn test_get_diagnostics_wrong_state(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
) {
    fixture_server_connection.error = Some(fixture_connection_error);
    fixture_server_connection.state = ConnectionState::Closed;

    let effects = fixture_server_connection.get_diagnostics(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(error) },
            reason,
        }] if error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_get_keying_material_delegates(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];
    fixture_client_connection.receive_headers(0, response_headers, 2.0);

    let effects = fixture_client_connection.get_keying_material(0, 101, "label", &[1, 2, 3], 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetTlsKeyingMaterial { .. }]
    ));
}

#[rstest]
fn test_get_keying_material_not_found(fixture_server_connection: Connection) {
    let effects = fixture_server_connection.get_keying_material(999, 100, "label", &[1, 2, 3], 32);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_get_max_datagram_size_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.get_max_datagram_size(0, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetH3MaxDatagramSize {
            command_id: 100,
            session_id: 0,
        }]
    ));
}

#[rstest]
fn test_get_max_datagram_size_not_found(fixture_server_connection: Connection) {
    let effects = fixture_server_connection.get_max_datagram_size(999, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
#[case(ConnectionState::Connected)]
#[case(ConnectionState::Connecting)]
fn test_get_peer_certificates(
    mut fixture_client_connection: Connection,
    #[case] state: ConnectionState,
) {
    fixture_client_connection.state = state;

    let effects = fixture_client_connection.get_peer_certificates(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetTlsPeerCertificates { command_id: 100 }]
    ));
}

#[rstest]
#[case(ConnectionState::Closed)]
#[case(ConnectionState::Closing)]
fn test_get_peer_certificates_terminated(
    mut fixture_client_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    #[case] state: ConnectionState,
) {
    fixture_client_connection.error = Some(fixture_connection_error);
    fixture_client_connection.state = state;

    let effects = fixture_client_connection.get_peer_certificates(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(error) },
            reason,
        }] if error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_get_peer_certificates_wrong_state(fixture_client_connection: Connection) {
    let effects = fixture_client_connection.get_peer_certificates(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "wt_connection validate failed"
    ));
}

#[rstest]
#[case(ConnectionState::Connected)]
#[case(ConnectionState::Connecting)]
#[case(ConnectionState::Handshaking)]
fn test_get_remote_address(
    mut fixture_client_connection: Connection,
    #[case] state: ConnectionState,
) {
    fixture_client_connection.state = state;

    let effects = fixture_client_connection.get_remote_address(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetQuicRemoteAddress { command_id: 100 }]
    ));
}

#[rstest]
#[case(ConnectionState::Closed)]
#[case(ConnectionState::Closing)]
fn test_get_remote_address_terminated(
    mut fixture_client_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    #[case] state: ConnectionState,
) {
    fixture_client_connection.error = Some(fixture_connection_error);
    fixture_client_connection.state = state;

    let effects = fixture_client_connection.get_remote_address(100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(error) },
            reason,
        }] if error.termination == ConnectionTermination::IdleTimeout
            && reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_get_session_diagnostics(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.get_session_diagnostics(0, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::SessionDiagnostics(_),
            ..
        }]
    ));
}

#[rstest]
fn test_get_session_diagnostics_not_found(fixture_server_connection: Connection) {
    let effects = fixture_server_connection.get_session_diagnostics(999, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_get_stream_diagnostics(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.0);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects = fixture_server_connection.get_stream_diagnostics(1, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::StreamDiagnostics(_),
            ..
        }]
    ));
}

#[rstest]
fn test_get_stream_diagnostics_not_found(fixture_server_connection: Connection) {
    let effects = fixture_server_connection.get_stream_diagnostics(4, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_handle_closed_cleans_up(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.handle_closed(&fixture_connection_error, 2.0);

    assert_eq!(fixture_server_connection.state, ConnectionState::Closed);
    assert!(fixture_server_connection.sessions.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    connection_error: Some(_),
                    error_code: None,
                    reason: None,
                    ..
                },
                session_id: 0,
            },
            Effect::EmitConnectionEvent {
                event: ConnectionEvent::Closed {
                    termination: ConnectionTermination::IdleTimeout,
                    ..
                },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_closed_discards_pending_headers(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connecting;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.handle_closed(&fixture_connection_error, 2.0);

    assert!(fixture_server_connection.pending_headers.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitConnectionEvent {
            event: ConnectionEvent::Closed { .. },
            ..
        }]
    ));
}

#[rstest]
#[case::h3_error(Some(ERR_H3_MESSAGE_ERROR), "wt_connection abort")]
#[case::no_error(Some(ERR_H3_NO_ERROR), "wt_connection close")]
#[case::quic_error(None, "wt_connection abort")]
fn test_handle_closed_fails_create_session_commands(
    mut fixture_client_connection: Connection,
    #[case] h3_error_code: Option<H3ErrorCode>,
    #[case] expected_reason: &str,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    let error = Arc::new(ConnectionError {
        h3_error_code,
        quic_error_code: None,
        reason: None,
        termination: ConnectionTermination::PeerClose,
    });

    let effects = fixture_client_connection.handle_closed(&error, 2.0);

    assert!(fixture_client_connection.session_requests.is_empty());
    assert!(matches!(
        effects.last(),
        Some(Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::ConnectionTerminated { error: Some(_) },
            reason,
        }) if reason == expected_reason
    ));
}

#[rstest]
fn test_handle_closed_idempotent(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
) {
    fixture_server_connection.state = ConnectionState::Closed;

    let effects = fixture_server_connection.handle_closed(&fixture_connection_error, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_closed_rejects_early_events(
    mut fixture_server_connection: Connection,
    fixture_connection_error: Arc<ConnectionError>,
) {
    fixture_server_connection.receive_datagram(4, Bytes::from_static(b"early"), 0.5, 0.5);
    fixture_server_connection.receive_stream(4, 12, 0.5);
    fixture_server_connection.receive_stream(8, 10, 0.5);

    let effects = fixture_server_connection.handle_closed(&fixture_connection_error, 1.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(fixture_server_connection.early_event_buffer.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 12,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 12,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 10,
            },
            Effect::EmitConnectionEvent {
                event: ConnectionEvent::Closed { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_closed_when_closing_records_termination(mut fixture_server_connection: Connection) {
    fixture_server_connection.close(None, 999, Some("app close".into()));
    let error = Arc::new(ConnectionError {
        h3_error_code: Some(0),
        quic_error_code: None,
        reason: Some("closed by peer".into()),
        termination: ConnectionTermination::PeerClose,
    });

    let effects = fixture_server_connection.handle_closed(&error, 2.0);

    assert_eq!(fixture_server_connection.state, ConnectionState::Closed);
    assert!(matches!(
        fixture_server_connection.error.as_deref(),
        Some(ConnectionError {
            termination: ConnectionTermination::PeerClose,
            ..
        })
    ));
    assert!(matches!(
        effects.last(),
        Some(Effect::EmitConnectionEvent {
            event: ConnectionEvent::Closed {
                h3_error_code: Some(0),
                quic_error_code: None,
                reason: Some(reason),
                termination: ConnectionTermination::PeerClose,
            },
            ..
        }) if reason == "closed by peer"
    ));
}

#[rstest]
fn test_handle_early_stream_closed_limit_reached(mut fixture_server_connection: Connection) {
    fixture_server_connection.max_streams_bidi = 1;

    fixture_server_connection.handle_early_stream_closed(0, 4);
    fixture_server_connection.handle_early_stream_closed(4, 8);
    fixture_server_connection.handle_early_stream_closed(0, 12);

    assert_eq!(
        fixture_server_connection.early_streams_bidi_closed.get(&0),
        Some(&2)
    );
    assert!(
        !fixture_server_connection
            .early_streams_bidi_closed
            .contains_key(&4)
    );
}

#[rstest]
fn test_handle_established_client_from_handshaking(
    mut fixture_client_connection: Connection,
    fixture_server_settings: H3Settings,
) {
    assert_eq!(
        fixture_client_connection.state,
        ConnectionState::Handshaking
    );
    fixture_client_connection.receive_settings(&fixture_server_settings, 0.5);

    let effects = fixture_client_connection.handle_established(true, 1.0);

    assert_eq!(fixture_client_connection.state, ConnectionState::Connected);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitConnectionEvent {
            event: ConnectionEvent::Established,
            ..
        }]
    ));
}

#[rstest]
fn test_handle_established_client_requirements_not_met_closes(
    mut fixture_client_connection: Connection,
    fixture_server_settings: H3Settings,
) {
    fixture_client_connection.receive_settings(&fixture_server_settings, 0.5);

    let effects = fixture_client_connection.handle_established(false, 1.0);

    assert_eq!(fixture_client_connection.state, ConnectionState::Closing);
    assert!(matches!(
        fixture_client_connection.error.as_deref(),
        Some(ConnectionError {
            h3_error_code: Some(ERR_WT_REQUIREMENTS_NOT_MET),
            ..
        })
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CloseQuicConnection {
            error_code: ERR_WT_REQUIREMENTS_NOT_MET,
            reason: Some(reason),
            timeout: None,
        }] if reason == "wt_connection validate invalid"
    ));
}

#[rstest]
fn test_handle_established_client_waits_for_settings(mut fixture_client_connection: Connection) {
    assert_eq!(
        fixture_client_connection.state,
        ConnectionState::Handshaking
    );

    let effects = fixture_client_connection.handle_established(true, 1.0);

    assert!(fixture_client_connection.peer_max_datagram_frame_size_received);
    assert_eq!(fixture_client_connection.state, ConnectionState::Connecting);
    assert!(!fixture_client_connection.is_connected());
    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_established_wrong_state(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Closed;

    let effects = fixture_server_connection.handle_established(true, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_blocked_after_goaway_fails(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.peer_goaway_received = true;

    let effects = fixture_client_connection.handle_request_stream_blocked(100);

    assert!(
        fixture_client_connection
            .blocked_create_session_command_ids
            .is_empty()
    );
    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::FailUserCommand {
                command_id: 100,
                error: CommandError::ConnectionTerminated { error: None },
                reason,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ] if reason == "wt_connection validate failed"
    ));
}

#[rstest]
fn test_handle_request_stream_closed(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.handle_request_stream_closed(0, None, 2.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseH3RequestStream { stream_id: 0 },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: Some(0),
                    ..
                },
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_handle_request_stream_closed_discards_closed_early_streams(
    mut fixture_server_connection: Connection,
) {
    fixture_server_connection.receive_stream(0, 4, 1.0);
    fixture_server_connection.receive_stream(0, 2, 1.0);
    fixture_server_connection.prune_early_events(10.0);

    let effects = fixture_server_connection.handle_request_stream_closed(
        0,
        Some(ERR_H3_REQUEST_REJECTED),
        11.0,
    );

    assert!(
        fixture_server_connection
            .early_streams_bidi_closed
            .is_empty()
    );
    assert!(
        fixture_server_connection
            .early_streams_uni_closed
            .is_empty()
    );
    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_request_stream_closed(999, None, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_request_stream_closed_rejects_early_events(
    mut fixture_server_connection: Connection,
) {
    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"early"), 0.5, 0.5);
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.handle_request_stream_closed(
        0,
        Some(ERR_H3_REQUEST_REJECTED),
        1.0,
    );
    let stream_effects = fixture_server_connection.receive_stream(0, 8, 1.5);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(fixture_server_connection.early_event_buffer.is_empty());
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
            }
        ]
    ));
    assert!(matches!(
        stream_effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            }
        ]
    ));
}

#[rstest]
fn test_handle_request_stream_closed_removes_session_streams(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_settings(
        &H3Settings {
            wt_initial_max_data: Some(4 * 1024 * 1024),
            wt_initial_max_streams_bidi: Some(10),
            wt_initial_max_streams_uni: Some(10),
            ..Default::default()
        },
        0.5,
    );
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.receive_headers(8, fixture_headers, 2.5);
    fixture_server_connection.accept_session(8, 101, vec![], None, 3.0);
    fixture_server_connection.receive_stream(8, 12, 3.5);
    fixture_server_connection.close_session(0, 102, 0, None);

    fixture_server_connection.handle_request_stream_closed(0, None, 4.5);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(fixture_server_connection.sessions.contains_key(&8));
    assert!(!fixture_server_connection.has_stream(4));
    assert_eq!(
        fixture_server_connection.stream_session_ids.get(&12),
        Some(&8)
    );
}

#[rstest]
fn test_handle_request_stream_created(
    mut fixture_client_connection: Connection,
    fixture_request_headers: Headers,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    let headers = vec![(
        Bytes::from_static(b"user-agent"),
        Bytes::from_static(b"test"),
    )];
    let wt_available_protocols = Some(vec!["h3".into()]);
    let mut expected_headers = fixture_request_headers;
    expected_headers.extend_from_slice(&headers);
    expected_headers.push((
        Bytes::from_static(WT_AVAILABLE_PROTOCOLS),
        Bytes::from_static(b"\"h3\""),
    ));
    fixture_client_connection.create_session(
        100,
        create_session_request(headers, wt_available_protocols.clone()),
    );

    let effects = fixture_client_connection.handle_request_stream_created(0, 100);

    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(fixture_client_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers {
                end_stream: false,
                headers: sent_headers,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Pending {
                    headers: emitted_headers,
                    path,
                    wt_available_protocols: emitted_wt_available_protocols,
                },
                session_id: 0,
            },
            Effect::CompleteUserCommand {
                command_id: 100,
                result: CommandResult::SessionId(0),
            }
        ] if *sent_headers == expected_headers
            && path == "/"
            && *emitted_headers == expected_headers
            && *emitted_wt_available_protocols == wt_available_protocols
    ));
}

#[rstest]
fn test_handle_request_stream_created_not_found(mut fixture_client_connection: Connection) {
    let effects = fixture_client_connection.handle_request_stream_created(0, 100);

    assert!(effects.is_empty());
    assert!(fixture_client_connection.sessions.is_empty());
}

#[rstest]
fn test_handle_request_stream_created_replenishes_data_credit(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.initial_max_data = 0;
    fixture_client_connection.peer_initial_max_data = 100;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));

    let effects = fixture_client_connection.handle_request_stream_created(0, 100);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { stream_id: 0, .. },
            Effect::SendH3Capsule {
                capsule: H3Capsule::MaxData { max_data },
                end_stream: false,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Pending { .. },
                session_id: 0,
            },
            Effect::CompleteUserCommand {
                command_id: 100,
                result: CommandResult::SessionId(0),
            }
        ] if *max_data == 4 * 1024 * 1024
    ));
}

#[rstest]
fn test_handle_request_stream_rejected_aborts_session(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);

    let effects = fixture_client_connection.handle_request_stream_rejected(0);

    assert!(!fixture_client_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                session_id: 0,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ]
    ));
}

#[rstest]
fn test_handle_request_stream_rejected_not_found(mut fixture_client_connection: Connection) {
    let effects = fixture_client_connection.handle_request_stream_rejected(0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_session_closed_limit_reached(mut fixture_server_connection: Connection) {
    fixture_server_connection.max_streams_bidi = 1;

    fixture_server_connection.handle_session_closed(0, true);
    fixture_server_connection.handle_session_closed(4, false);

    assert!(!fixture_server_connection.closed_session_ids.contains(&0));
    assert!(fixture_server_connection.closed_session_ids.contains(&4));
    assert!(fixture_server_connection.accepted_session_ids.is_empty());
}

#[rstest]
fn test_handle_session_terminated_not_found(mut fixture_client_connection: Connection) {
    fixture_client_connection.state = ConnectionState::Connected;

    let effects = fixture_client_connection.handle_session_terminated(0);

    assert_eq!(fixture_client_connection.state, ConnectionState::Connected);
    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_blocked_session_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_blocked(0, 200, false);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 200 }]
    ));
}

#[rstest]
fn test_handle_stream_created_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_created(999, 1, 100, false, 1.0);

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
            Effect::ReturnUserCommand { command_id: 100 }
        ]
    ));
}

#[rstest]
fn test_handle_stream_created_on_closed_session_not_mapped(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.reject_session(0, 100, vec![], 403);

    let effects = fixture_server_connection.handle_stream_created(0, 3, 101, true, 2.0);

    assert!(!fixture_server_connection.has_stream(3));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 3,
            },
            Effect::ReturnUserCommand { command_id: 101 }
        ]
    ));
}

#[rstest]
fn test_handle_stream_created_on_closing_session_not_mapped(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stop_sending(0, ERR_WT_SESSION_GONE, 2.0);

    let effects = fixture_server_connection.handle_stream_created(0, 3, 101, true, 2.5);

    assert!(!fixture_server_connection.has_stream(3));
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetQuicStream {
            error_code: ERR_WT_SESSION_GONE,
            stream_id: 3,
        }]
    ));
}

#[rstest]
fn test_handle_stream_created_updates_map(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    assert_eq!(
        fixture_server_connection.stream_session_ids.get(&1),
        Some(&0)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent { .. },
            Effect::CompleteUserCommand { .. },
            Effect::ReceiveQuicResetStream { stream_id: 1 }
        ]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_keeps_open_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);
    fixture_server_connection.write_stream(1, 102, Bytes::new(), true);
    fixture_server_connection.handle_stream_data_sent(1);

    let effects = fixture_server_connection.handle_stream_data_acknowledged(1);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitStreamEvent {
            event: StreamEvent::AllDataCommitted,
            stream_id: 1,
        }]
    ));
}

#[rstest]
fn test_handle_stream_data_acknowledged_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_data_acknowledged(3);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_acknowledged_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 3, 101, true, 2.0);
    fixture_server_connection.write_stream(3, 102, Bytes::new(), true);
    fixture_server_connection.handle_stream_data_sent(3);

    let effects = fixture_server_connection.handle_stream_data_acknowledged(3);

    assert!(!fixture_server_connection.has_stream(3));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::AllDataCommitted,
                stream_id: 3,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 3,
            }
        ]
    ));
}

#[rstest]
fn test_handle_stream_data_blocked_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.peer_initial_max_data = 4;
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.receive_stream(0, 8, 2.0);
    fixture_server_connection.write_stream(4, 101, Bytes::from_static(b"data"), false);
    fixture_server_connection.write_stream(8, 102, Bytes::from_static(b"data"), false);

    let effects = fixture_server_connection.handle_stream_data_blocked(4, 3);

    assert!(fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(102),
            data,
            end_stream: false,
            stream_id: 8,
        }] if data.as_ref() == b"dat"
    ));
}

#[rstest]
fn test_handle_stream_data_blocked_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_data_blocked(4, 4);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_blocked_removes_stale_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.close_session(0, 101, 0, None);
    assert!(fixture_server_connection.has_stream(4));

    let effects = fixture_server_connection.handle_stream_data_blocked(4, 4);

    assert!(effects.is_empty());
    assert!(!fixture_server_connection.has_stream(4));
}

#[rstest]
fn test_handle_stream_data_sent_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.write_stream(4, 101, Bytes::from_static(b"data"), false);

    let effects = fixture_server_connection.handle_stream_data_sent(4);

    assert!(fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 101,
            result: CommandResult::None,
        }]
    ));
}

#[rstest]
fn test_handle_stream_data_sent_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_data_sent(4);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_sent_removes_stale_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.close_session(0, 101, 0, None);
    assert!(fixture_server_connection.has_stream(4));

    let effects = fixture_server_connection.handle_stream_data_sent(4);

    assert!(effects.is_empty());
    assert!(!fixture_server_connection.has_stream(4));
}

#[rstest]
fn test_handle_stream_data_unblocked_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.write_stream(4, 101, Bytes::from_static(b"data"), false);
    fixture_server_connection.handle_stream_data_blocked(4, 4);

    let effects = fixture_server_connection.handle_stream_data_unblocked(4);

    assert!(fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(101),
            data,
            end_stream: false,
            stream_id: 4,
        }] if data.as_ref() == b"data"
    ));
}

#[rstest]
fn test_handle_stream_data_unblocked_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.handle_stream_data_unblocked(4);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_stream_data_unblocked_removes_stale_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.close_session(0, 101, 0, None);
    assert!(fixture_server_connection.has_stream(4));

    let effects = fixture_server_connection.handle_stream_data_unblocked(4);

    assert!(effects.is_empty());
    assert!(!fixture_server_connection.has_stream(4));
}

#[rstest]
fn test_has_flow_control_with_bidirectional_streams() {
    let mut connection = fixture_server_connection();
    connection.initial_max_streams_bidi = 100;
    connection.peer_initial_max_streams_bidi = 100;

    assert!(connection.has_flow_control());
}

#[rstest]
fn test_has_flow_control_with_data() {
    let mut connection = fixture_server_connection();
    connection.initial_max_data = 100;
    connection.peer_initial_max_data = 100;

    assert!(connection.has_flow_control());
}

#[rstest]
fn test_has_flow_control_with_unidirectional_streams() {
    let mut connection = fixture_server_connection();
    connection.initial_max_streams_uni = 100;
    connection.peer_initial_max_streams_uni = 100;

    assert!(connection.has_flow_control());
}

#[rstest]
#[case(0, 1, true, 1)]
#[case(1, 0, true, 1)]
#[case(1, 1, false, 1)]
#[case(1, 1, true, 0)]
fn test_is_webtransport_capable_client_requirement_missing(
    mut fixture_client_connection: Connection,
    #[case] peer_enable_connect_protocol: u64,
    #[case] peer_h3_datagram: u64,
    #[case] peer_max_datagram_frame_size_received: bool,
    #[case] peer_wt_enabled: u64,
) {
    fixture_client_connection.peer_enable_connect_protocol = peer_enable_connect_protocol;
    fixture_client_connection.peer_h3_datagram = peer_h3_datagram;
    fixture_client_connection.peer_max_datagram_frame_size_received =
        peer_max_datagram_frame_size_received;
    fixture_client_connection.peer_wt_enabled = peer_wt_enabled;

    assert!(!fixture_client_connection.is_webtransport_capable());
}

#[rstest]
fn test_is_webtransport_capable_client_requirements_met(mut fixture_client_connection: Connection) {
    fixture_client_connection.peer_enable_connect_protocol = 1;
    fixture_client_connection.peer_h3_datagram = 1;
    fixture_client_connection.peer_max_datagram_frame_size_received = true;
    fixture_client_connection.peer_wt_enabled = 1;

    assert!(fixture_client_connection.is_webtransport_capable());
}

#[rstest]
#[case(0, true)]
#[case(1, false)]
fn test_is_webtransport_capable_server_requirement_missing(
    mut fixture_server_connection: Connection,
    #[case] peer_h3_datagram: u64,
    #[case] peer_max_datagram_frame_size_received: bool,
) {
    fixture_server_connection.peer_h3_datagram = peer_h3_datagram;
    fixture_server_connection.peer_max_datagram_frame_size_received =
        peer_max_datagram_frame_size_received;

    assert!(!fixture_server_connection.is_webtransport_capable());
}

#[rstest]
fn test_is_webtransport_capable_server_requirements_met(fixture_server_connection: Connection) {
    assert!(fixture_server_connection.is_webtransport_capable());
}

#[rstest]
fn test_prune_early_events_retains_unexpired(mut fixture_server_connection: Connection) {
    fixture_server_connection.receive_stream(0, 4, 1.0);
    fixture_server_connection.receive_stream(0, 8, 5.0);

    let effects = fixture_server_connection.prune_early_events(9.0);

    assert_eq!(fixture_server_connection.early_event_count, 1);
    assert!(
        fixture_server_connection
            .early_event_buffer
            .contains_key(&0)
    );
    assert_eq!(fixture_server_connection.earliest_early_event_at, Some(5.0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 4, .. },
            Effect::StopQuicStream { stream_id: 4, .. }
        ]
    ));
}

#[rstest]
fn test_prune_early_events_timeout(mut fixture_server_connection: Connection) {
    fixture_server_connection.receive_stream(0, 4, 1.0);
    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"data"), 1.0, 1.0);

    let effects = fixture_server_connection.prune_early_events(10.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(fixture_server_connection.early_event_buffer.is_empty());
    assert_eq!(
        fixture_server_connection.early_streams_bidi_closed.get(&0),
        Some(&1)
    );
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
            }
        ]
    ));
}

#[rstest]
fn test_prune_early_events_timeout_unidirectional(mut fixture_server_connection: Connection) {
    fixture_server_connection.receive_stream(0, 2, 1.0);

    let effects = fixture_server_connection.prune_early_events(10.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(fixture_server_connection.early_event_buffer.is_empty());
    assert_eq!(
        fixture_server_connection.early_streams_uni_closed.get(&0),
        Some(&1)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopQuicStream {
            error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            stream_id: 2,
        }]
    ));
}

#[rstest]
fn test_read_datagram_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let read_effects = fixture_server_connection.read_datagram(0, 101, 1.5);
    let datagram_effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"datagram"), 2.0, 2.0);

    assert!(read_effects.is_empty());
    assert!(matches!(
        datagram_effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 101,
            result: CommandResult::Datagram(data),
        }] if data.as_ref() == b"datagram"
    ));
}

#[rstest]
fn test_read_datagram_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.read_datagram(999, 100, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_read_stream_delegates(mut fixture_server_connection: Connection, fixture_headers: Headers) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);

    let effects = fixture_server_connection.read_stream(4, 101, 1024);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            max_size: 1024,
            stream_id: 4,
        }]
    ));
}

#[rstest]
fn test_read_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.read_stream(4, 100, 1024);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_read_stream_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.reset_stream(4, 101, 0);
    fixture_server_connection.receive_stream_data(4, Bytes::new(), true);

    let effects = fixture_server_connection.read_stream(4, 102, 1024);

    assert!(!fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 102,
                result: CommandResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 4,
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_receive_capsule_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.receive_capsule(0, H3Capsule::DrainSession);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_capsule_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.receive_capsule(999, H3Capsule::DrainSession);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_datagram_after_local_goaway_dropped(mut fixture_server_connection: Connection) {
    fixture_server_connection.local_goaway_sent = true;

    let effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"late"), 1.0, 1.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
}

#[rstest]
fn test_receive_datagram_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"data"), 2.0, 2.0);

    assert!(
        !fixture_server_connection
            .early_event_buffer
            .contains_key(&0)
    );
}

#[rstest]
fn test_receive_datagram_early_buffer_full(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    for _ in 0..100 {
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"d"), 1.0, 1.0);
    }

    let effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"drop"), 2.0, 2.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 100);
}

#[rstest]
fn test_receive_datagram_on_gone_session_dropped(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.close_session(0, 101, 0, None);
    fixture_server_connection.handle_request_stream_closed(0, None, 2.5);

    let effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"late"), 3.0, 3.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
}

#[rstest]
fn test_receive_datagram_on_rejected_session_dropped(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.reject_session(0, 100, vec![], 403);

    let effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"late"), 2.0, 2.0);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
}

#[rstest]
fn test_receive_datagram_prunes_expired_early_events(mut fixture_server_connection: Connection) {
    fixture_server_connection.receive_stream(0, 4, 1.0);
    for _ in 1..100 {
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"d"), 1.0, 1.0);
    }

    let effects =
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"late"), 6.0, 6.0);

    assert_eq!(fixture_server_connection.early_event_count, 1);
    assert_eq!(fixture_server_connection.earliest_early_event_at, Some(6.0));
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
            }
        ]
    ));
}

#[rstest]
fn test_receive_goaway_drains_sessions(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.receive_goaway();

    assert!(fixture_server_connection.peer_goaway_received);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::Draining,
            session_id: 0,
        }]
    ));
}

#[rstest]
fn test_receive_goaway_fails_blocked_create_session_commands(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_blocked(100);

    let effects = fixture_client_connection.receive_goaway();

    assert!(fixture_client_connection.peer_goaway_received);
    assert!(
        !fixture_client_connection
            .session_requests
            .contains_key(&100)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::FailUserCommand {
                command_id: 100,
                error: CommandError::ConnectionTerminated { error: None },
                reason,
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            }
        ] if reason == "wt_connection drain"
    ));
}

#[rstest]
fn test_receive_max_streams_releases_blocked_commands_in_command_order(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.peer_initial_max_streams_bidi = 10;
    for (command_id, stream_id) in [(100, 0), (101, 4)] {
        fixture_client_connection.create_session(command_id, create_session_request(vec![], None));
        fixture_client_connection.handle_request_stream_created(stream_id, command_id);
    }
    fixture_client_connection.create_stream(4, 102, false);
    fixture_client_connection.handle_stream_blocked(4, 102, false);
    fixture_client_connection.create_session(103, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_blocked(103);
    fixture_client_connection.create_stream(0, 104, false);
    fixture_client_connection.handle_stream_blocked(0, 104, false);

    let effects = fixture_client_connection.receive_max_streams(false);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitConnectionEvent {
                connection_handle: 42,
                event: ConnectionEvent::MaxStreamsBidiUpdated,
            },
            Effect::CreateH3WebTransportStream {
                command_id: 102,
                is_unidirectional: false,
                session_id: 4,
            },
            Effect::CreateH3RequestStream { command_id: 103 },
            Effect::CreateH3WebTransportStream {
                command_id: 104,
                is_unidirectional: false,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_receive_max_streams_releases_blocked_create_session_commands(
    mut fixture_client_connection: Connection,
) {
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    let blocked_effects = fixture_client_connection.handle_request_stream_blocked(100);

    let effects = fixture_client_connection.receive_max_streams(false);

    assert!(blocked_effects.is_empty());
    assert!(
        fixture_client_connection
            .blocked_create_session_command_ids
            .is_empty()
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitConnectionEvent {
                connection_handle: 42,
                event: ConnectionEvent::MaxStreamsBidiUpdated,
            },
            Effect::CreateH3RequestStream { command_id: 100 }
        ]
    ));
}

#[rstest]
fn test_receive_max_streams_releases_blocked_create_stream_commands(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.create_stream(0, 200, true);
    let blocked_effects = fixture_server_connection.handle_stream_blocked(0, 200, true);

    let effects = fixture_server_connection.receive_max_streams(true);

    assert!(blocked_effects.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitConnectionEvent {
                connection_handle: 42,
                event: ConnectionEvent::MaxStreamsUniUpdated,
            },
            Effect::CreateH3WebTransportStream {
                command_id: 200,
                is_unidirectional: true,
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_receive_max_streams_wrong_state(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Closed;

    let effects = fixture_server_connection.receive_max_streams(false);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream_aborts_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.receive_reset_stream(0, ERR_H3_REQUEST_REJECTED, 2.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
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
fn test_receive_reset_stream_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects = fixture_server_connection.receive_reset_stream(1, 0, 3.0);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitStreamEvent {
            event: StreamEvent::ResetReceived { .. },
            stream_id: 1,
        }]
    ));
}

#[rstest]
fn test_receive_reset_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.receive_reset_stream(4, 0, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_reset_stream_rejects_pending_headers(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connecting;
    fixture_server_connection.receive_stream(0, 4, 0.5);
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.receive_reset_stream(0, ERR_H3_REQUEST_CANCELLED, 2.0);

    assert!(fixture_server_connection.pending_headers.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 2, 2.0);

    let effects = fixture_server_connection.receive_reset_stream(2, 0, 3.0);

    assert!(!fixture_server_connection.has_stream(2));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::ResetReceived { .. },
                stream_id: 2,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 2,
            }
        ]
    ));
}

#[rstest]
fn test_receive_reset_stream_session_gone_closes_client_connection(
    mut fixture_client_connection: Connection,
) {
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.receive_headers(0, response_headers, 1.0);
    fixture_client_connection.handle_stream_created(0, 4, 101, false, 2.0);

    let effects = fixture_client_connection.receive_reset_stream(4, ERR_WT_SESSION_GONE, 3.0);

    assert!(fixture_client_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            ..,
            Effect::CloseH3RequestStream { stream_id: 0 },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                timeout: Some(_),
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_settings_parses_values(mut fixture_client_connection: Connection) {
    let settings = H3Settings {
        enable_connect_protocol: Some(1),
        h3_datagram: Some(1),
        max_field_section_size: Some(65536),
        wt_enabled: Some(1),
        wt_initial_max_data: Some(1024),
        wt_initial_max_streams_bidi: Some(10),
        wt_initial_max_streams_uni: Some(5),
        ..Default::default()
    };

    fixture_client_connection.receive_settings(&settings, 1.0);

    assert_eq!(fixture_client_connection.peer_enable_connect_protocol, 1);
    assert_eq!(fixture_client_connection.peer_h3_datagram, 1);
    assert_eq!(fixture_client_connection.peer_initial_max_data, 1024);
    assert_eq!(fixture_client_connection.peer_initial_max_streams_bidi, 10);
    assert_eq!(fixture_client_connection.peer_initial_max_streams_uni, 5);
    assert_eq!(
        fixture_client_connection.peer_max_field_section_size,
        Some(65536)
    );
    assert_eq!(fixture_client_connection.peer_wt_enabled, 1);
}

#[rstest]
fn test_receive_settings_replays_pending_headers(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connecting;
    let pending_effects = fixture_server_connection.receive_headers(0, fixture_headers, 0.5);
    let settings = H3Settings {
        wt_initial_max_data: Some(1024),
        ..Default::default()
    };

    let effects = fixture_server_connection.receive_settings(&settings, 1.0);

    assert!(pending_effects.is_empty());
    assert!(fixture_server_connection.pending_headers.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitConnectionEvent {
                event: ConnectionEvent::Established,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                session_id: 0,
            }
        ]
    ));

    let diagnostics_effects = fixture_server_connection.get_session_diagnostics(0, 100);

    assert!(matches!(
        diagnostics_effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::SessionDiagnostics(diagnostics),
            ..
        }] if diagnostics.flow_control_negotiated && diagnostics.peer_max_data == 1024
    ));
}

#[rstest]
fn test_receive_settings_triggers_ready(
    mut fixture_client_connection: Connection,
    fixture_server_settings: H3Settings,
) {
    fixture_client_connection.handle_established(true, 0.5);

    let effects = fixture_client_connection.receive_settings(&fixture_server_settings, 1.0);

    assert_eq!(fixture_client_connection.state, ConnectionState::Connected);
    assert!(fixture_client_connection.peer_settings_received);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitConnectionEvent {
            event: ConnectionEvent::Established,
            ..
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_aborts_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.receive_stop_sending(0, ERR_H3_REQUEST_REJECTED, 2.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetH3RequestStream {
            error_code: ERR_H3_REQUEST_REJECTED,
            stream_id: 0,
        }]
    ));
}

#[rstest]
fn test_receive_stop_sending_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.0);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects = fixture_server_connection.receive_stop_sending(1, 0, 3.0);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::StopSendingReceived { .. },
                ..
            },
            Effect::ResetQuicStream { stream_id: 1, .. }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.receive_stop_sending(4, 0, 1.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_receive_stop_sending_rejects_pending_headers(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connecting;
    fixture_server_connection.receive_stream(0, 4, 0.5);
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.receive_stop_sending(0, ERR_H3_REQUEST_CANCELLED, 2.0);

    assert!(fixture_server_connection.pending_headers.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 3, 101, true, 2.0);

    let effects = fixture_server_connection.receive_stop_sending(3, 0, 3.0);

    assert!(!fixture_server_connection.has_stream(3));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::StopSendingReceived { .. },
                ..
            },
            Effect::ResetQuicStream { stream_id: 3, .. },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 3,
            }
        ]
    ));
}

#[rstest]
fn test_receive_stop_sending_session_gone_closes_client_connection(
    mut fixture_client_connection: Connection,
) {
    let response_headers = vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))];
    fixture_client_connection.state = ConnectionState::Connected;
    fixture_client_connection.create_session(100, create_session_request(vec![], None));
    fixture_client_connection.handle_request_stream_created(0, 100);
    fixture_client_connection.receive_headers(0, response_headers, 1.0);
    fixture_client_connection.handle_stream_created(0, 4, 101, false, 2.0);

    let effects = fixture_client_connection.receive_stop_sending(4, ERR_WT_SESSION_GONE, 3.0);

    assert!(fixture_client_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            ..,
            Effect::CloseH3RequestStream { stream_id: 0 },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                timeout: Some(_),
                ..
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_after_local_goaway_rejected(mut fixture_server_connection: Connection) {
    fixture_server_connection.local_goaway_sent = true;

    let effects = fixture_server_connection.receive_stream(0, 4, 1.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(
        fixture_server_connection
            .early_streams_bidi_closed
            .is_empty()
    );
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
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_buffers_early_event(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.receive_stream(0, 4, 1.0);

    assert!(effects.is_empty());
    assert!(!fixture_server_connection.has_stream(4));
    assert_eq!(fixture_server_connection.early_event_count, 1);
    assert!(
        fixture_server_connection
            .early_event_buffer
            .contains_key(&0)
    );
}

#[rstest]
fn test_receive_stream_data_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.read_stream(4, 101, 1024);

    let effects =
        fixture_server_connection.receive_stream_data(4, Bytes::from_static(b"data"), false);

    assert!(fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 101,
                result: CommandResult::StreamData(data),
            },
            Effect::ReceiveQuicResetStream { stream_id: 4 }
        ] if data.as_ref() == b"data"
    ));
}

#[rstest]
fn test_receive_stream_data_not_found(mut fixture_server_connection: Connection) {
    let effects =
        fixture_server_connection.receive_stream_data(4, Bytes::from_static(b"data"), false);

    assert!(effects.is_empty());
    assert_eq!(fixture_server_connection.early_event_count, 0);
}

#[rstest]
fn test_receive_stream_data_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.reset_stream(4, 101, 0);
    fixture_server_connection.read_stream(4, 102, 1024);

    let effects = fixture_server_connection.receive_stream_data(4, Bytes::new(), true);

    assert!(!fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 102,
                result: CommandResult::StreamData(data),
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 4,
            }
        ] if data.is_empty()
    ));
}

#[rstest]
fn test_receive_stream_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    let effects = fixture_server_connection.receive_stream(0, 4, 2.0);

    assert_eq!(
        fixture_server_connection.stream_session_ids.get(&4),
        Some(&0)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                stream_id: 4,
            },
            Effect::ReceiveQuicStopSending { stream_id: 4 }
        ]
    ));
}

#[rstest]
fn test_receive_stream_early_buffer_full_bidirectional(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    for _ in 0..100 {
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"d"), 1.0, 1.0);
    }

    let effects = fixture_server_connection.receive_stream(0, 4, 2.0);

    assert_eq!(fixture_server_connection.early_event_count, 100);
    assert_eq!(
        fixture_server_connection.early_streams_bidi_closed.get(&0),
        Some(&1)
    );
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
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_early_buffer_full_unidirectional(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    for _ in 0..100 {
        fixture_server_connection.receive_datagram(0, Bytes::from_static(b"d"), 1.0, 1.0);
    }

    let effects = fixture_server_connection.receive_stream(0, 2, 2.0);

    assert_eq!(fixture_server_connection.early_event_count, 100);
    assert_eq!(
        fixture_server_connection.early_streams_uni_closed.get(&0),
        Some(&1)
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::StopQuicStream {
            error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            stream_id: 2,
        }]
    ));
}

#[rstest]
fn test_receive_stream_on_gone_session_rejected(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.close_session(0, 101, 0, None);
    fixture_server_connection.handle_request_stream_closed(0, None, 2.5);

    let effects = fixture_server_connection.receive_stream(0, 4, 3.0);

    assert!(!fixture_server_connection.has_stream(4));
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_receive_stream_on_rejected_session_rejected(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.reject_session(0, 100, vec![], 403);

    let effects = fixture_server_connection.receive_stream(0, 4, 2.0);

    assert!(!fixture_server_connection.has_stream(4));
    assert_eq!(fixture_server_connection.early_event_count, 0);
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
            }
        ]
    ));
}

#[rstest]
fn test_reject_session_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    let effects = fixture_server_connection.reject_session(0, 100, vec![], 403);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_GREASE,
                stream_id: 0,
            },
            ..
        ]
    ));
}

#[rstest]
fn test_reject_session_field_section_exceeding_peer_limit_failure(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_max_field_section_size =
        Some(utilities::field_size(b":status", b"403"));
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    let headers = vec![(Bytes::from_static(b"server"), Bytes::from_static(b"test"))];

    let effects = fixture_server_connection.reject_session(0, 100, headers, 403);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Invalid,
            reason,
        }] if reason == "h3_headers validate exceeded"
    ));
}

#[rstest]
fn test_reject_session_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.reject_session(999, 100, vec![], 403);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_reset_stream_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.0);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects = fixture_server_connection.reset_stream(1, 102, 0);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 102,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_reset_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.reset_stream(4, 100, 0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_reset_stream_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 3, 101, true, 2.0);

    let effects = fixture_server_connection.reset_stream(3, 102, 0);

    assert!(!fixture_server_connection.has_stream(3));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream { stream_id: 3, .. },
            Effect::CompleteUserCommand {
                command_id: 102,
                ..
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 3,
            }
        ]
    ));
}

#[rstest]
fn test_send_datagram_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    let data = Bytes::from_static(b"datagram");

    let effects = fixture_server_connection.send_datagram(0, 101, data);

    assert!(matches!(
        effects.as_slice(),
        [Effect::SendH3Datagram {
            command_id: 101,
            session_id: 0,
            ..
        }]
    ));
}

#[rstest]
fn test_send_datagram_not_found(fixture_server_connection: Connection) {
    let effects = fixture_server_connection.send_datagram(999, 100, Bytes::from_static(b"d"));

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_server_receive_headers_accepts_uppercase_scheme_and_protocol(
    mut fixture_server_connection: Connection,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    let headers = vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"WebTransport-H3"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"HTTPS")),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/wt")),
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"example.com"),
        ),
    ];

    let effects = fixture_server_connection.receive_headers(0, headers, 1.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::RequestReceived { .. },
            ..
        }]
    ));
}

#[rstest]
fn test_server_receive_headers_closed_early_streams_exceeding_limit_aborts_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_settings(
        &H3Settings {
            wt_initial_max_data: Some(4 * 1024 * 1024),
            wt_initial_max_streams_bidi: Some(10),
            wt_initial_max_streams_uni: Some(10),
            ..Default::default()
        },
        0.5,
    );
    for index in 1..=11 {
        fixture_server_connection.receive_stream(0, index * 4, 1.0);
    }
    fixture_server_connection.prune_early_events(10.0);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 11.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                session_id: 0,
            },
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_FLOW_CONTROL_ERROR,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                session_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_combines_wt_available_protocols(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    let mut headers = fixture_headers;
    headers.push((
        Bytes::from_static(WT_AVAILABLE_PROTOCOLS),
        Bytes::from_static(b"\"h3\""),
    ));
    headers.push((
        Bytes::from_static(WT_AVAILABLE_PROTOCOLS),
        Bytes::from_static(b"\"p1\";q=1"),
    ));

    let effects = fixture_server_connection.receive_headers(0, headers, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived {
                    wt_available_protocols: Some(protocols),
                    ..
                },
                ..
            },
            ..
        ] if *protocols == ["h3", "p1"]
    ));
}

#[rstest]
fn test_server_receive_headers_counts_closed_early_streams(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_stream(0, 4, 1.0);
    fixture_server_connection.receive_stream(0, 2, 1.0);
    fixture_server_connection.prune_early_events(10.0);

    fixture_server_connection.receive_headers(0, fixture_headers, 11.0);

    assert!(
        fixture_server_connection
            .early_streams_bidi_closed
            .is_empty()
    );
    assert!(
        fixture_server_connection
            .early_streams_uni_closed
            .is_empty()
    );

    let effects = fixture_server_connection.get_session_diagnostics(0, 100);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            result: CommandResult::SessionDiagnostics(diagnostics),
            ..
        }] if diagnostics.peer_streams_bidi_closed == 1
            && diagnostics.peer_streams_bidi_opened == 1
            && diagnostics.peer_streams_uni_closed == 1
            && diagnostics.peer_streams_uni_opened == 1
    ));
}

#[rstest]
fn test_server_receive_headers_creates_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                ..
            },
            ..
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_defaults_path(mut fixture_server_connection: Connection) {
    fixture_server_connection.state = ConnectionState::Connected;
    let headers = vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"webtransport-h3"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
    ];

    let effects = fixture_server_connection.receive_headers(0, headers, 1.0);

    assert!(fixture_server_connection.sessions.contains_key(&0));
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::RequestReceived { path, .. },
            ..
        }] if path == "/"
    ));
}

#[rstest]
fn test_server_receive_headers_drops_expired_early_datagram(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.pending_datagram_ttl = Some(2.0);
    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"early"), 1.0, 1.0);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 4.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::RequestReceived { .. },
            ..
        }]
    ));

    fixture_server_connection.accept_session(0, 100, vec![], None, 4.0);

    let read_effects = fixture_server_connection.read_datagram(0, 101, 4.0);

    assert!(read_effects.is_empty());
}

#[rstest]
fn test_server_receive_headers_max_sessions_excludes_terminated_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_data = 100;
    fixture_server_connection.max_sessions = 1;
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.close_session(0, 101, 0, None);

    let effects = fixture_server_connection.receive_headers(4, fixture_headers, 2.5);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(fixture_server_connection.sessions.contains_key(&4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                session_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_max_sessions_prunes_lowest_terminated_session(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_data = 100;
    fixture_server_connection.max_sessions = 2;
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.close_session(0, 101, 0, None);
    fixture_server_connection.receive_headers(4, fixture_headers.clone(), 2.5);
    fixture_server_connection.accept_session(4, 102, vec![], None, 3.0);
    fixture_server_connection.close_session(4, 103, 0, None);

    let effects = fixture_server_connection.receive_headers(8, fixture_headers, 4.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(fixture_server_connection.sessions.contains_key(&4));
    assert!(fixture_server_connection.sessions.contains_key(&8));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                session_id: 8,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_max_sessions_prunes_session_after_stop_sending(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_data = 100;
    fixture_server_connection.max_sessions = 1;
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stop_sending(0, ERR_H3_REQUEST_CANCELLED, 2.0);

    let effects = fixture_server_connection.receive_headers(4, fixture_headers, 2.5);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert!(fixture_server_connection.sessions.contains_key(&4));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                session_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                session_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_no_flow_control_limit_reached(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.initial_max_data = 0;
    fixture_server_connection.initial_max_streams_bidi = 0;
    fixture_server_connection.initial_max_streams_uni = 0;
    fixture_server_connection.peer_initial_max_data = 0;
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);

    let effects = fixture_server_connection.receive_headers(4, fixture_headers, 1.0);

    assert_eq!(fixture_server_connection.sessions.len(), 1);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 4,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_non_utf8_path_defaults_path(
    mut fixture_server_connection: Connection,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    let headers = vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"webtransport-h3"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/\xff")),
    ];

    let effects = fixture_server_connection.receive_headers(0, headers, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitSessionEvent {
            event: SessionEvent::RequestReceived { path, .. },
            ..
        }] if path == "/"
    ));
}

#[rstest]
fn test_server_receive_headers_rejects_expired_early_events(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"early"), 1.0, 1.0);
    fixture_server_connection.receive_stream(0, 4, 1.0);
    fixture_server_connection.receive_stream(0, 8, 5.0);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 8.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert_eq!(fixture_server_connection.earliest_early_event_at, None);
    assert_eq!(
        fixture_server_connection.stream_session_ids.get(&8),
        Some(&0)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                ..
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::ReceiveQuicStopSending { stream_id: 8 }
        ]
    ));

    fixture_server_connection.accept_session(0, 100, vec![], None, 8.5);

    let read_effects = fixture_server_connection.read_datagram(0, 101, 8.5);

    assert!(read_effects.is_empty());
}

#[rstest]
fn test_server_receive_headers_rejects_insufficient_peer_field_section_limit(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_max_field_section_size =
        Some(utilities::field_size(b":status", b"200") - 1);
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_rejects_max_sessions(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_data = 100;
    fixture_server_connection.max_sessions = 1;
    fixture_server_connection.receive_headers(0, fixture_headers.clone(), 1.0);
    fixture_server_connection.receive_stream(4, 8, 0.5);

    let effects = fixture_server_connection.receive_headers(4, fixture_headers, 1.0);

    assert_eq!(fixture_server_connection.sessions.len(), 1);
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers { .. },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_GREASE,
                stream_id: 4,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_rejects_missing_requirements(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_h3_datagram = 0;
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_rejects_non_https_scheme_before_session_limit(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    let headers = vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"webtransport-h3"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"http")),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/wt")),
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"example.com"),
        ),
    ];
    fixture_server_connection.receive_stream(4, 8, 0.5);

    let effects = fixture_server_connection.receive_headers(4, headers, 1.0);

    assert_eq!(fixture_server_connection.sessions.len(), 1);
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers {
                end_stream: true,
                headers,
                stream_id: 4,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_GREASE,
                stream_id: 4,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 8,
            }
        ] if headers.as_slice() == [(Bytes::from_static(b":status"), Bytes::from_static(b"421"))]
    ));
}

#[rstest]
#[case(vec![
    (
        Bytes::from_static(b":method"),
        Bytes::from_static(b"CONNECT"),
    ),
    (
        Bytes::from_static(b":authority"),
        Bytes::from_static(b"example.com"),
    ),
])]
#[case(vec![
    (
        Bytes::from_static(b":method"),
        Bytes::from_static(b"CONNECT"),
    ),
    (
        Bytes::from_static(b":protocol"),
        Bytes::from_static(b"websocket"),
    ),
    (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
    (Bytes::from_static(b":path"), Bytes::from_static(b"/wt")),
    (
        Bytes::from_static(b":authority"),
        Bytes::from_static(b"example.com"),
    ),
])]
#[case(vec![
    (Bytes::from_static(b":method"), Bytes::from_static(b"GET")),
    (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
    (Bytes::from_static(b":path"), Bytes::from_static(b"/wt")),
    (
        Bytes::from_static(b":authority"),
        Bytes::from_static(b"example.com"),
    ),
])]
fn test_server_receive_headers_rejects_unsupported_request(
    mut fixture_server_connection: Connection,
    #[case] headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.receive_headers(0, headers, 1.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendH3Headers {
                end_stream: true,
                headers,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_GREASE,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ] if headers.as_slice() == [(Bytes::from_static(b":status"), Bytes::from_static(b"501"))]
    ));
}

#[rstest]
fn test_server_receive_headers_replay_aborted_session_rejects_early_events(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_settings(
        &H3Settings {
            wt_initial_max_data: Some(4 * 1024 * 1024),
            wt_initial_max_streams_bidi: Some(10),
            wt_initial_max_streams_uni: Some(10),
            ..Default::default()
        },
        0.5,
    );
    for index in 1..=12 {
        fixture_server_connection.receive_stream(0, index * 4, 0.5);
    }

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert!(!fixture_server_connection.sessions.contains_key(&0));
    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(!fixture_server_connection.has_stream(48));
    assert!(matches!(
        effects.as_slice(),
        [
            ..,
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 48,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 48,
            }
        ]
    ));
}

#[rstest]
fn test_server_receive_headers_replays_early_events(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_datagram(0, Bytes::from_static(b"early"), 0.5, 0.5);
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert_eq!(
        fixture_server_connection.stream_session_ids.get(&4),
        Some(&0)
    );
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::RequestReceived { .. },
                ..
            },
            Effect::ReceiveQuicStopSending { stream_id: 4 }
        ]
    ));

    let accept_effects = fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);

    assert!(accept_effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitStreamEvent {
            event: StreamEvent::Opened { .. },
            stream_id: 4,
        }
    )));
}

#[rstest]
fn test_server_receive_headers_wrong_state_rejects(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Closed;
    fixture_server_connection.receive_stream(0, 4, 0.5);

    let effects = fixture_server_connection.receive_headers(0, fixture_headers, 1.0);

    assert_eq!(fixture_server_connection.early_event_count, 0);
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::StopH3RequestStream {
                error_code: ERR_H3_REQUEST_REJECTED,
                stream_id: 0,
            },
            Effect::ResetQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
                stream_id: 4,
            }
        ]
    ));
}

#[rstest]
fn test_stop_stream_delegates(mut fixture_server_connection: Connection, fixture_headers: Headers) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.0);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects = fixture_server_connection.stop_stream(1, 102, 0);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream { stream_id: 1, .. },
            Effect::CompleteUserCommand {
                command_id: 102,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_stop_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.stop_stream(4, 100, 0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_stop_stream_removes_closed_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 2, 2.0);

    let effects = fixture_server_connection.stop_stream(2, 101, 0);

    assert!(!fixture_server_connection.has_stream(2));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::StopQuicStream { stream_id: 2, .. },
            Effect::CompleteUserCommand {
                command_id: 101,
                ..
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 2,
            }
        ]
    ));
}

#[rstest]
fn test_write_stream_delegates(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.peer_initial_max_data = 1000;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.handle_stream_created(0, 1, 101, false, 2.0);

    let effects =
        fixture_server_connection.write_stream(1, 102, Bytes::from_static(b"data"), false);

    assert!(fixture_server_connection.has_stream(1));
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(102),
            data,
            end_stream: false,
            stream_id: 1,
        }] if data.as_ref() == b"data"
    ));
}

#[rstest]
fn test_write_stream_not_found(mut fixture_server_connection: Connection) {
    let effects = fixture_server_connection.write_stream(4, 100, Bytes::new(), true);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_write_stream_removes_stale_stream(
    mut fixture_server_connection: Connection,
    fixture_headers: Headers,
) {
    fixture_server_connection.state = ConnectionState::Connected;
    fixture_server_connection.receive_headers(0, fixture_headers, 1.0);
    fixture_server_connection.accept_session(0, 100, vec![], None, 1.5);
    fixture_server_connection.receive_stream(0, 4, 2.0);
    fixture_server_connection.close_session(0, 101, 0, None);
    assert!(fixture_server_connection.has_stream(4));

    let effects =
        fixture_server_connection.write_stream(4, 102, Bytes::from_static(b"data"), false);

    assert!(!fixture_server_connection.has_stream(4));
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 102 }]
    ));
}

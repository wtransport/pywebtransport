//! Unit tests for the `crate::protocol::engine` module.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use rstest::{fixture, rstest};

use super::*;
use crate::common::constants::{
    ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_GREASE, ERR_H3_MESSAGE_ERROR, ERR_H3_REQUEST_CANCELLED,
    ERR_H3_REQUEST_REJECTED, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_REQUIREMENTS_NOT_MET, ERR_WT_SESSION_GONE, H3_FRAME_TYPE_SETTINGS,
    H3_STREAM_TYPE_CONTROL, SETTINGS_ENABLE_CONNECT_PROTOCOL, SETTINGS_H3_DATAGRAM,
    SETTINGS_WT_ENABLED,
};
use crate::common::types::ConnectionTermination;
use crate::protocol::connection::{ConnectionEvent, EarlyEventParameters};
use crate::protocol::events::{
    CommandError, CommandResult, ConnectionError, Effect, ProtocolEvent,
};
use crate::protocol::h3::{H3, H3Capsule, H3Settings};
use crate::protocol::session::SessionEvent;
use crate::protocol::stream::StreamEvent;
use crate::protocol::utilities;

fn accept_session(engine: &mut WebTransportEngine) {
    let headers = vec![
        (
            Bytes::from_static(b":method"),
            Bytes::from_static(b"CONNECT"),
        ),
        (Bytes::from_static(b":scheme"), Bytes::from_static(b"https")),
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"localhost"),
        ),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/")),
        (
            Bytes::from_static(b":protocol"),
            Bytes::from_static(b"webtransport-h3"),
        ),
    ];
    let request_effects = H3::send_headers(0, &headers, false);
    let mut request = BytesMut::new();
    for effect in request_effects {
        if let Effect::SendQuicStreamData { data, .. } = effect {
            request.extend_from_slice(&data);
        }
    }
    let request = request.freeze();

    engine.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    engine.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_client_settings(),
        },
        0.0,
    );
    engine.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 0 }, 0.0);
    for data in [request.slice(..1), request.slice(1..)] {
        engine.handle_event(
            ProtocolEvent::QuicStreamDataReceived {
                data,
                stream_ended: false,
                stream_id: 0,
            },
            0.0,
        );
    }
    let effects = engine.handle_event(
        ProtocolEvent::UserAcceptSession {
            command_id: 1,
            headers: vec![],
            session_id: 0,
            wt_protocol: None,
        },
        0.0,
    );

    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitSessionEvent {
            event: SessionEvent::Ready { .. },
            ..
        }
    )));
}

fn create_client_settings() -> H3Settings {
    H3Settings {
        h3_datagram: Some(1),
        ..Default::default()
    }
}

fn create_local_streams(engine: &mut WebTransportEngine) -> Vec<Effect> {
    let control_stream_id = if engine.connection.is_client() { 2 } else { 3 };
    let effects: Vec<Effect> = [
        control_stream_id,
        control_stream_id + 4,
        control_stream_id + 8,
    ]
    .into_iter()
    .flat_map(|stream_id| {
        engine.handle_event(
            ProtocolEvent::QuicStreamCreated {
                command_id: None,
                is_unidirectional: true,
                session_id: None,
                stream_id,
            },
            0.0,
        )
    })
    .collect();

    assert_eq!(effects.len(), 3);

    effects
}

fn create_server_settings() -> H3Settings {
    H3Settings {
        enable_connect_protocol: Some(1),
        h3_datagram: Some(1),
        wt_enabled: Some(1),
        ..Default::default()
    }
}

fn create_test_engine(authority: Option<String>) -> WebTransportEngine {
    let parameters = EngineParameters {
        close_timeout: 5.0,
        early_event_parameters: authority.is_none().then_some(EarlyEventParameters {
            early_event_ttl: 5.0,
            max_connection_early_events: 1000,
            max_session_early_events: 100,
        }),
        initial_max_data: 4 * 1024 * 1024,
        initial_max_streams_bidi: 10,
        initial_max_streams_uni: 10,
        max_capsule_size: 65536,
        max_field_section_size: 65536,
        max_pending_datagrams: 100,
        max_pending_streams: 10,
        max_sessions: 10,
        max_streams_bidi: 100,
        pending_datagram_ttl: None,
        session_receive_window: 4 * 1024 * 1024,
    };

    WebTransportEngine::new(42, authority, parameters, 0)
}

#[fixture]
fn fixture_engine_client() -> WebTransportEngine {
    create_test_engine(Some("localhost".into()))
}

#[fixture]
fn fixture_engine_server() -> WebTransportEngine {
    create_test_engine(None)
}

#[rstest]
fn test_buffer_create_stream_when_connecting(mut fixture_engine_client: WebTransportEngine) {
    let event = ProtocolEvent::UserCreateStream {
        command_id: 100,
        is_unidirectional: true,
        session_id: 0,
    };

    let effects = fixture_engine_client.handle_event(event, 0.0);

    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::CreateQuicStream { .. }))
    );
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);
}

#[rstest]
fn test_buffer_user_events_when_connecting(mut fixture_engine_client: WebTransportEngine) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    let event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };

    let effects = fixture_engine_client.handle_event(event, 0.0);

    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::CreateQuicStream { .. }))
    );

    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);
}

#[rstest]
fn test_buffer_user_events_when_idle(mut fixture_engine_client: WebTransportEngine) {
    let event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };

    let effects = fixture_engine_client.handle_event(event, 0.0);

    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::CreateQuicStream { .. }))
    );
}

#[rstest]
fn test_client_immediate_actions_when_connected(mut fixture_engine_client: WebTransportEngine) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );

    let session_event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };
    let effects = fixture_engine_client.handle_event(session_event, 0.0);
    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::CreateQuicStream { .. }))
    );

    let stream_event = ProtocolEvent::UserCreateStream {
        command_id: 101,
        is_unidirectional: true,
        session_id: 0,
    };
    let effects_stream = fixture_engine_client.handle_event(stream_event, 0.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(!effects_stream.is_empty());
}

#[rstest]
fn test_client_receives_settings_via_raw_data(mut fixture_engine_client: WebTransportEngine) {
    create_local_streams(&mut fixture_engine_client);

    let mut payload = BytesMut::new();
    for identifier in [
        SETTINGS_ENABLE_CONNECT_PROTOCOL,
        SETTINGS_H3_DATAGRAM,
        SETTINGS_WT_ENABLED,
    ] {
        utilities::write_varint(&mut payload, identifier);
        utilities::write_varint(&mut payload, 1);
    }
    let mut frame = BytesMut::new();
    utilities::write_varint(&mut frame, H3_FRAME_TYPE_SETTINGS);
    utilities::write_varint(&mut frame, payload.len() as u64);
    frame.extend_from_slice(&payload);

    let mut stream_type = BytesMut::new();
    utilities::write_varint(&mut stream_type, H3_STREAM_TYPE_CONTROL);
    fixture_engine_client.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 3 }, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: stream_type.freeze(),
            stream_ended: false,
            stream_id: 3,
        },
        0.0,
    );
    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: frame.freeze(),
            stream_ended: false,
            stream_id: 3,
        },
        0.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            max_size: u64::MAX,
            stream_id: 3,
        }]
    ));

    let established_effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        1.0,
    );

    assert!(fixture_engine_client.connection.is_connected());
    assert!(established_effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitConnectionEvent {
            event: ConnectionEvent::Established,
            ..
        }
    )));
}

#[rstest]
fn test_client_requirements_not_met_closes_connection(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: false,
        },
        1.0,
    );

    assert!(!fixture_engine_client.connection.is_connected());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CreateQuicStream { .. },
            Effect::CreateQuicStream { .. },
            Effect::CreateQuicStream { .. },
            Effect::CloseQuicConnection {
                error_code: ERR_WT_REQUIREMENTS_NOT_MET,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_client_settings_before_connection_established_replays_pending_user_events(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_stream_event = ProtocolEvent::UserCreateStream {
        command_id: 1,
        is_unidirectional: true,
        session_id: 0,
    };
    fixture_engine_client.handle_event(create_stream_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        1.0,
    );

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(!effects.is_empty());
}

#[rstest]
fn test_connection_close_event_replays_pending_user_events(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_stream_event = ProtocolEvent::UserCreateStream {
        command_id: 1,
        is_unidirectional: true,
        session_id: 0,
    };
    fixture_engine_client.handle_event(create_stream_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let create_session_event = ProtocolEvent::UserCreateSession {
        command_id: 2,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_session_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 2);

    let close_event = ProtocolEvent::UserCloseConnection {
        command_id: 4,
        error_code: 0,
        reason: None,
    };

    let effects = fixture_engine_client.handle_event(close_event, 1.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseQuicConnection { .. },
            Effect::CompleteUserCommand { command_id: 4, .. },
            Effect::ReturnUserCommand { command_id: 1 },
            Effect::FailUserCommand {
                command_id: 2,
                error: CommandError::ConnectionTerminated { error: Some(_) },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_connection_closed_event_replays_pending_user_events(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_event, 0.0);

    let closed_event = ProtocolEvent::QuicConnectionClosed {
        error: Arc::new(ConnectionError {
            h3_error_code: Some(0),
            quic_error_code: None,
            reason: Some("Stop".into()),
            termination: ConnectionTermination::PeerClose,
        }),
    };
    let effects = fixture_engine_client.handle_event(closed_event, 1.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());

    let has_fail = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserCommand {
                error: CommandError::ConnectionTerminated { error: Some(_) },
                ..
            }
        )
    });
    assert!(has_fail);
}

#[rstest]
fn test_handle_connection_established_unexpected_state(
    mut fixture_engine_server: WebTransportEngine,
) {
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicConnectionClosed {
            error: Arc::new(ConnectionError {
                h3_error_code: Some(0),
                quic_error_code: None,
                reason: Some("".into()),
                termination: ConnectionTermination::PeerClose,
            }),
        },
        0.0,
    );

    let event = ProtocolEvent::QuicConnectionEstablished {
        max_datagram_frame_size_received: true,
    };
    let effects = fixture_engine_server.handle_event(event, 1.0);

    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::EmitConnectionEvent { .. }))
    );
    assert!(!fixture_engine_server.connection.is_connected());
}

#[rstest]
fn test_handle_event_server_connection_established(mut fixture_engine_server: WebTransportEngine) {
    let established_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        1.0,
    );
    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        1.0,
    );

    assert!(
        !established_effects
            .iter()
            .any(|effect| matches!(effect, Effect::EmitConnectionEvent { .. }))
    );
    assert!(fixture_engine_server.connection.is_connected());
    assert!(matches!(
        effects.as_slice(),
        [Effect::EmitConnectionEvent {
            event: ConnectionEvent::Established,
            ..
        }]
    ));
}

#[rstest]
#[case::capsule_received(ProtocolEvent::H3CapsuleReceived {
    capsule: H3Capsule::DrainSession,
    stream_id: 0,
})]
#[case::datagram_received(ProtocolEvent::H3DatagramReceived {
    data: Bytes::from_static(b"datagram"),
    session_id: 0,
})]
#[case::goaway_received(ProtocolEvent::H3GoawayReceived)]
#[case::request_stream_closed(ProtocolEvent::H3RequestStreamClosed {
    error_code: None,
    stream_id: 0,
})]
#[case::reset_stream_received(ProtocolEvent::QuicResetStreamReceived {
    error_code: 0,
    stream_id: 0,
})]
#[case::stop_sending_received(ProtocolEvent::QuicStopSendingReceived {
    error_code: 0,
    stream_id: 0,
})]
#[case::stream_data_acknowledged(ProtocolEvent::QuicStreamDataAcknowledged { stream_id: 4 })]
#[case::webtransport_stream_received(ProtocolEvent::H3WebTransportStreamReceived {
    session_id: 0,
    stream_id: 4,
})]
fn test_handle_events_without_sessions(
    mut fixture_engine_server: WebTransportEngine,
    #[case] event: ProtocolEvent,
) {
    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_h3_headers_aborted_session_not_resumed(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: Some(vec!["h3".into()]),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
            stream_id: 0,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::H3HeadersReceived {
            headers: vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))],
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_ALPN_ERROR,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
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
fn test_handle_h3_headers_accepted_session_resumed(mut fixture_engine_client: WebTransportEngine) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
            stream_id: 0,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::H3HeadersReceived {
            headers: vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))],
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveQuicStreamData {
                max_size: 1,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Ready { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_capsule_close_session_stops_request_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    let capsule_effects = H3::send_capsule(
        0,
        &H3Capsule::CloseSession {
            error_code: 0,
            reason: String::new(),
        },
        false,
    );
    let mut data = BytesMut::new();
    for effect in capsule_effects {
        if let Effect::SendQuicStreamData { data: chunk, .. } = effect {
            data.extend_from_slice(&chunk);
        }
    }

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: data.freeze(),
            stream_ended: false,
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                end_stream: true,
                stream_id: 0,
                ..
            },
            Effect::StopQuicStream {
                error_code: ERR_WT_SESSION_GONE,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed { .. },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_request_stream_ended_closes_session(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
            stream_id: 0,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: Bytes::new(),
            stream_ended: true,
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
            },
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                reason: None,
                timeout: None,
            },
            Effect::ResetQuicStream {
                error_code: ERR_H3_MESSAGE_ERROR,
                stream_id: 0,
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_session_stream_reset_aborts_session(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicResetStreamReceived {
            error_code: ERR_H3_REQUEST_REJECTED,
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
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
fn test_handle_quic_session_stream_stop_sending_aborts_session(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            error_code: ERR_H3_REQUEST_REJECTED,
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetQuicStream {
            error_code: ERR_H3_REQUEST_REJECTED,
            stream_id: 0,
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_abort_delegates_to_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(2),
            is_unidirectional: false,
            session_id: Some(0),
            stream_id: 1,
        },
        1.0,
    );

    let stop_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            error_code: 0,
            stream_id: 1,
        },
        1.0,
    );
    let reset_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicResetStreamReceived {
            error_code: 0,
            stream_id: 1,
        },
        1.0,
    );

    assert!(matches!(
        stop_effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::StopSendingReceived { .. },
                stream_id: 1,
            },
            Effect::ResetQuicStream { stream_id: 1, .. }
        ]
    ));
    assert!(matches!(
        reset_effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::ResetReceived { .. },
                stream_id: 1,
            },
            Effect::EmitStreamEvent {
                event: StreamEvent::Closed { .. },
                stream_id: 1,
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_stream_blocked_local_stream_fails(
    mut fixture_engine_client: WebTransportEngine,
) {
    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            command_id: None,
            is_unidirectional: true,
            session_id: None,
        },
        0.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::CloseQuicConnection {
            error_code: ERR_H3_GENERAL_PROTOCOL_ERROR,
            ..
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_blocked_request_stream_released_on_max_streams(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );

    let blocked_effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
        },
        0.0,
    );
    let released_effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicMaxStreamsReceived {
            is_unidirectional: false,
        },
        0.0,
    );

    assert!(blocked_effects.is_empty());
    assert!(matches!(
        released_effects.as_slice(),
        [
            Effect::EmitConnectionEvent {
                event: ConnectionEvent::MaxStreamsBidiUpdated,
                ..
            },
            Effect::CreateQuicStream {
                command_id: Some(100),
                is_unidirectional: false,
                session_id: None,
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_stream_blocked_webtransport_stream_session_not_found(
    mut fixture_engine_server: WebTransportEngine,
) {
    let event = ProtocolEvent::QuicStreamBlocked {
        command_id: Some(100),
        is_unidirectional: false,
        session_id: Some(0),
    };

    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 100 }]
    ));
}

#[rstest]
fn test_handle_quic_stream_created_local_streams(mut fixture_engine_client: WebTransportEngine) {
    let effects = create_local_streams(&mut fixture_engine_client);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData { stream_id: 2, .. },
            Effect::SendQuicStreamData { stream_id: 6, .. },
            Effect::SendQuicStreamData { stream_id: 10, .. },
        ]
    ));
}

#[rstest]
fn test_handle_quic_stream_created_request_stream(mut fixture_engine_client: WebTransportEngine) {
    let event = ProtocolEvent::QuicStreamCreated {
        command_id: Some(100),
        is_unidirectional: false,
        session_id: None,
        stream_id: 0,
    };

    let effects = fixture_engine_client.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            max_size: 1,
            stream_id: 0,
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_created_request_stream_rejected_after_goaway(
    mut fixture_engine_client: WebTransportEngine,
) {
    let mut server_engine = create_test_engine(None);
    let Some(Effect::SendQuicStreamData {
        data: control_data, ..
    }) = create_local_streams(&mut server_engine).into_iter().next()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    let Some(Effect::SendQuicStreamData {
        data: goaway_frame, ..
    }) = server_engine.h3.send_goaway().into_iter().next()
    else {
        assert_eq!("some", "none");
        unreachable!()
    };
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 3 }, 0.0);
    for data in [control_data.slice(..1), control_data.slice(1..)] {
        fixture_engine_client.handle_event(
            ProtocolEvent::QuicStreamDataReceived {
                data,
                stream_ended: false,
                stream_id: 3,
            },
            0.0,
        );
    }
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: goaway_frame,
            stream_ended: false,
            stream_id: 3,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
            stream_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                end_stream: false,
                stream_id: 0,
                ..
            },
            Effect::SendQuicStreamData {
                end_stream: false,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Pending { .. },
                ..
            },
            Effect::CompleteUserCommand {
                command_id: 100,
                result: CommandResult::SessionId(0),
            },
            Effect::ResetQuicStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::StopQuicStream {
                error_code: ERR_H3_REQUEST_CANCELLED,
                stream_id: 0,
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Closed {
                    error_code: None,
                    ..
                },
                ..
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
fn test_handle_quic_stream_created_webtransport_stream_session_not_found(
    mut fixture_engine_server: WebTransportEngine,
) {
    let event = ProtocolEvent::QuicStreamCreated {
        command_id: Some(100),
        is_unidirectional: false,
        session_id: Some(0),
        stream_id: 4,
    };

    let effects = fixture_engine_server.handle_event(event, 0.0);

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
            },
            Effect::ReturnUserCommand { command_id: 100 },
            Effect::SendQuicStreamData {
                command_id: None,
                data,
                end_stream: false,
                stream_id: 4,
            }
        ] if data.as_ref() == [0x40, 0x41, 0x00]
    ));
}

#[rstest]
fn test_handle_quic_stream_data_acknowledged_closes_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(2),
            is_unidirectional: true,
            session_id: Some(0),
            stream_id: 3,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::UserWriteStream {
            command_id: 3,
            data: Bytes::new(),
            end_stream: true,
            stream_id: 3,
        },
        1.0,
    );
    fixture_engine_server.handle_event(ProtocolEvent::QuicStreamDataSent { stream_id: 3 }, 1.0);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataAcknowledged { stream_id: 3 },
        1.0,
    );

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
fn test_handle_quic_stream_data_acknowledged_marks_request_stream_send_terminal(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::UserCloseSession {
            command_id: 2,
            error_code: 0,
            reason: None,
            session_id: 0,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataAcknowledged { stream_id: 0 },
        1.0,
    );

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            error_code: ERR_H3_REQUEST_REJECTED,
            stream_id: 0,
        },
        1.0,
    );

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_quic_stream_data_blocked_resumes_on_unblocked(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(2),
            is_unidirectional: false,
            session_id: Some(0),
            stream_id: 1,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::UserWriteStream {
            command_id: 3,
            data: Bytes::from_static(b"data"),
            end_stream: false,
            stream_id: 1,
        },
        1.0,
    );

    let blocked_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataBlocked {
            stream_id: 1,
            unsent_length: 3,
        },
        1.0,
    );
    let effects = fixture_engine_server
        .handle_event(ProtocolEvent::QuicStreamDataUnblocked { stream_id: 1 }, 1.0);

    assert!(blocked_effects.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(3),
            data,
            end_stream: false,
            stream_id: 1,
        }] if data.as_ref() == b"ata"
    ));
}

#[rstest]
fn test_handle_quic_stream_data_sent_finishes_write(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamCreated {
            command_id: Some(2),
            is_unidirectional: false,
            session_id: Some(0),
            stream_id: 1,
        },
        1.0,
    );
    let write_effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserWriteStream {
            command_id: 3,
            data: Bytes::from_static(b"data"),
            end_stream: false,
            stream_id: 1,
        },
        1.0,
    );

    let effects =
        fixture_engine_server.handle_event(ProtocolEvent::QuicStreamDataSent { stream_id: 1 }, 1.0);

    assert!(matches!(
        write_effects.as_slice(),
        [Effect::SendQuicStreamData {
            command_id: Some(3),
            data,
            end_stream: false,
            stream_id: 1,
        }] if data.as_ref() == b"data"
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserCommand {
            command_id: 3,
            result: CommandResult::None,
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_received_delivers_data(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 4 }, 1.0);
    for byte in [0x40, 0x41] {
        fixture_engine_server.handle_event(
            ProtocolEvent::QuicStreamDataReceived {
                data: Bytes::from(vec![byte]),
                stream_ended: false,
                stream_id: 4,
            },
            1.0,
        );
    }

    let opened_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: Bytes::from(vec![0x00]),
            stream_ended: false,
            stream_id: 4,
        },
        1.0,
    );
    let read_effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserReadStream {
            command_id: 2,
            max_size: 1024,
            stream_id: 4,
        },
        1.0,
    );
    let data_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            data: Bytes::from_static(b"hello"),
            stream_ended: false,
            stream_id: 4,
        },
        1.0,
    );

    assert!(matches!(
        opened_effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                event: StreamEvent::Opened { .. },
                stream_id: 4,
            },
            Effect::ReceiveQuicStopSending { stream_id: 4 }
        ]
    ));
    assert!(matches!(
        read_effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            max_size: 1024,
            stream_id: 4,
        }]
    ));
    assert!(matches!(
        data_effects.as_slice(),
        [
            Effect::CompleteUserCommand {
                command_id: 2,
                result: CommandResult::StreamData(data),
            },
            Effect::ReceiveQuicResetStream { stream_id: 4 }
        ] if data.as_ref() == b"hello"
    ));
}

#[rstest]
fn test_handle_user_cancel_create_session_command_fails_blocked_command(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: create_server_settings(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: None,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::UserCancelCreateSessionCommand { command_id: 100 },
        1.0,
    );
    let released_effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicMaxStreamsReceived {
            is_unidirectional: false,
        },
        1.0,
    );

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
    assert!(released_effects.is_empty());
}

#[rstest]
fn test_handle_user_cancel_create_session_command_fails_pending_user_event(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::UserCancelCreateSessionCommand { command_id: 100 },
        1.0,
    );

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 100,
            error: CommandError::Cancelled,
            reason,
        }] if reason == "wt_session create failed"
    ));
}

#[rstest]
fn test_handle_user_cancel_create_stream_command_fails_blocked_command(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::UserCreateStream {
            command_id: 2,
            is_unidirectional: true,
            session_id: 0,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            command_id: Some(2),
            is_unidirectional: true,
            session_id: Some(0),
        },
        1.0,
    );

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserCancelCreateStreamCommand {
            command_id: 2,
            session_id: 0,
        },
        2.0,
    );
    let released_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicMaxStreamsReceived {
            is_unidirectional: true,
        },
        2.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 2,
            error: CommandError::Cancelled,
            reason,
        }] if reason == "wt_stream create failed"
    ));
    assert!(matches!(
        released_effects.as_slice(),
        [Effect::EmitConnectionEvent {
            event: ConnectionEvent::MaxStreamsUniUpdated,
            ..
        }]
    ));
}

#[rstest]
fn test_handle_user_cancel_create_stream_command_fails_pending_user_event(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateStream {
            command_id: 101,
            is_unidirectional: true,
            session_id: 0,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::UserCancelCreateStreamCommand {
            command_id: 101,
            session_id: 0,
        },
        1.0,
    );

    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);
    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserCommand {
            command_id: 101,
            error: CommandError::Cancelled,
            reason,
        }] if reason == "wt_stream create failed"
    ));
}

#[rstest]
fn test_handle_user_create_stream_requests_quic_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserCreateStream {
            command_id: 2,
            is_unidirectional: true,
            session_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateQuicStream {
            command_id: Some(2),
            is_unidirectional: true,
            session_id: Some(0),
        }]
    ));
}

#[rstest]
fn test_handle_user_drain_connection_encodes_h3_frames(
    mut fixture_engine_server: WebTransportEngine,
) {
    create_local_streams(&mut fixture_engine_server);
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server
        .handle_event(ProtocolEvent::UserDrainConnection { command_id: 2 }, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                command_id: None,
                data: goaway_frame,
                end_stream: false,
                stream_id: 3,
            },
            Effect::SendQuicStreamData { stream_id: 0, .. },
            Effect::SendQuicStreamData {
                data: frame_payload,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            },
            Effect::CompleteUserCommand { command_id: 2, .. }
        ] if goaway_frame.as_ref() == [0x07, 0x01, 0x04]
            && frame_payload.as_ref() == [0x80, 0x00, 0x78, 0xAE, 0x00]
    ));
}

#[rstest]
fn test_handle_user_drain_session_encodes_capsule(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserDrainSession {
            command_id: 2,
            session_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData { stream_id: 0, .. },
            Effect::SendQuicStreamData {
                data: frame_payload,
                stream_id: 0,
                ..
            },
            Effect::EmitSessionEvent {
                event: SessionEvent::Draining,
                ..
            },
            Effect::CompleteUserCommand { command_id: 2, .. }
        ] if frame_payload.as_ref() == [0x80, 0x00, 0x78, 0xAE, 0x00]
    ));
}

#[rstest]
fn test_handle_user_get_max_datagram_size_resolves_header_length(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserGetMaxDatagramSize {
            command_id: 2,
            session_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetQuicMaxDatagramSize {
            command_id: 2,
            header_length: 1,
        }]
    ));
}

#[rstest]
fn test_handle_user_get_peer_certificates_requests_tls_peer_certificates(
    mut fixture_engine_server: WebTransportEngine,
) {
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserGetPeerCertificates { command_id: 1 },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetTlsPeerCertificates { command_id: 1 }]
    ));
}

#[rstest]
fn test_handle_user_get_remote_address_requests_quic_remote_address(
    mut fixture_engine_server: WebTransportEngine,
) {
    let effects = fixture_engine_server
        .handle_event(ProtocolEvent::UserGetRemoteAddress { command_id: 1 }, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetQuicRemoteAddress { command_id: 1 }]
    ));
}

#[rstest]
fn test_handle_user_passthrough_events(mut fixture_engine_server: WebTransportEngine) {
    let events = vec![
        ProtocolEvent::UserAcceptSession {
            command_id: 1,
            headers: vec![],
            session_id: 0,
            wt_protocol: None,
        },
        ProtocolEvent::UserCloseConnection {
            command_id: 16,
            error_code: 0,
            reason: None,
        },
        ProtocolEvent::UserDrainConnection { command_id: 3 },
        ProtocolEvent::UserCloseSession {
            command_id: 2,
            error_code: 0,
            reason: None,
            session_id: 0,
        },
        ProtocolEvent::UserGetKeyingMaterial {
            command_id: 15,
            context: Bytes::from_static(b"context"),
            label: "test".into(),
            length: 32,
            session_id: 0,
        },
        ProtocolEvent::UserGetConnectionDiagnostics { command_id: 4 },
        ProtocolEvent::UserGetSessionDiagnostics {
            command_id: 5,
            session_id: 0,
        },
        ProtocolEvent::UserGetStreamDiagnostics {
            command_id: 6,
            stream_id: 4,
        },
        ProtocolEvent::UserReadDatagram {
            command_id: 17,
            session_id: 0,
        },
        ProtocolEvent::UserReadStream {
            command_id: 14,
            max_size: 100,
            stream_id: 4,
        },
        ProtocolEvent::UserRejectSession {
            command_id: 9,
            headers: vec![],
            session_id: 0,
            status_code: 403,
        },
        ProtocolEvent::UserResetStream {
            command_id: 10,
            error_code: 0,
            stream_id: 4,
        },
        ProtocolEvent::UserSendDatagram {
            command_id: 11,
            data: Bytes::from_static(b"d"),
            session_id: 0,
        },
        ProtocolEvent::UserWriteStream {
            command_id: 12,
            data: Bytes::from_static(b"s"),
            end_stream: false,
            stream_id: 4,
        },
        ProtocolEvent::UserStopStream {
            command_id: 13,
            error_code: 0,
            stream_id: 4,
        },
    ];

    for event in events {
        let effects = fixture_engine_server.handle_event(event, 0.0);
        assert!(!effects.is_empty());
    }

    let diagnose_event = ProtocolEvent::UserGetStreamDiagnostics {
        command_id: 99,
        stream_id: 999,
    };
    let effects = fixture_engine_server.handle_event(diagnose_event, 0.0);
    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 99 }]
    ));
}

#[rstest]
fn test_handle_user_send_datagram_encodes_datagram(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserSendDatagram {
            command_id: 2,
            data: Bytes::from_static(b"datagram"),
            session_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicDatagram {
            command_id: 2,
            header,
            payload
        }] if header.as_ref() == [0x00] && payload.as_ref() == b"datagram"
    ));
}

#[rstest]
fn test_initialization(fixture_engine_client: WebTransportEngine) {
    assert!(fixture_engine_client.connection.is_client());
    assert!(fixture_engine_client.pending_user_events.is_empty());
}

#[rstest]
fn test_internal_close_connection(mut fixture_engine_client: WebTransportEngine) {
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            command_id: 100,
            headers: vec![],
            path: "/".into(),
            wt_available_protocols: None,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(ProtocolEvent::InternalCloseConnection, 0.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::CloseQuicConnection {
                error_code: ERR_H3_GREASE,
                ..
            },
            Effect::FailUserCommand {
                command_id: 100,
                error: CommandError::ConnectionTerminated { error: Some(_) },
                ..
            }
        ]
    ));
}

#[rstest]
fn test_internal_prune_early_events(mut fixture_engine_server: WebTransportEngine) {
    let event = ProtocolEvent::H3WebTransportStreamReceived {
        session_id: 0,
        stream_id: 4,
    };
    fixture_engine_server.handle_event(event, 0.0);

    let prune_event = ProtocolEvent::InternalPruneEarlyEvents;
    let effects = fixture_engine_server.handle_event(prune_event, 15.0);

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
fn test_replay_user_events_on_connection_established(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let established_event = ProtocolEvent::QuicConnectionEstablished {
        max_datagram_frame_size_received: true,
    };
    fixture_engine_client.handle_event(established_event, 0.1);
    assert!(fixture_engine_client.connection.is_pre_connected());

    let settings_event = ProtocolEvent::H3SettingsReceived {
        settings: create_server_settings(),
    };
    let effects = fixture_engine_client.handle_event(settings_event, 0.2);

    assert!(fixture_engine_client.connection.is_connected());
    assert!(fixture_engine_client.pending_user_events.is_empty());

    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::CreateQuicStream { .. }))
    );
}

#[rstest]
fn test_server_immediate_actions(mut fixture_engine_server: WebTransportEngine) {
    let event = ProtocolEvent::UserCreateSession {
        command_id: 100,
        headers: vec![],
        path: "/".into(),
        wt_available_protocols: None,
    };

    fixture_engine_server.handle_event(event, 0.0);

    assert!(fixture_engine_server.pending_user_events.is_empty());
}

#[rstest]
#[case::read(ProtocolEvent::UserReadStream { command_id: 1, max_size: 10, stream_id: 999 })]
#[case::reset(ProtocolEvent::UserResetStream { command_id: 1, error_code: 0, stream_id: 999 })]
#[case::stop(ProtocolEvent::UserStopStream { command_id: 1, error_code: 0, stream_id: 999 })]
#[case::write(ProtocolEvent::UserWriteStream { command_id: 1, data: Bytes::new(), end_stream: false, stream_id: 999 })]
fn test_user_stream_actions_not_found(
    mut fixture_engine_server: WebTransportEngine,
    #[case] event: ProtocolEvent,
) {
    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReturnUserCommand { command_id: 1 }]
    ));
}

#[rstest]
fn test_user_stream_operations_success(mut fixture_engine_server: WebTransportEngine) {
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicConnectionEstablished {
            max_datagram_frame_size_received: true,
        },
        0.0,
    );

    let settings_event = ProtocolEvent::H3SettingsReceived {
        settings: H3Settings {
            wt_initial_max_data: Some(4 * 1024 * 1024),
            ..create_client_settings()
        },
    };
    fixture_engine_server.handle_event(settings_event, 0.0);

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
        (
            Bytes::from_static(b":authority"),
            Bytes::from_static(b"localhost"),
        ),
        (Bytes::from_static(b":path"), Bytes::from_static(b"/")),
    ];

    let header_event = ProtocolEvent::H3HeadersReceived {
        headers,
        stream_id: 0,
    };
    fixture_engine_server.handle_event(header_event, 0.0);

    let stream_ids = vec![4, 5, 6, 7];
    for stream_id in &stream_ids {
        let created_event = ProtocolEvent::QuicStreamCreated {
            command_id: Some(100),
            is_unidirectional: false,
            session_id: Some(0),
            stream_id: *stream_id,
        };
        fixture_engine_server.handle_event(created_event, 0.0);
    }

    let operations = vec![
        ProtocolEvent::UserReadStream {
            command_id: 3,
            max_size: 1024,
            stream_id: 6,
        },
        ProtocolEvent::UserResetStream {
            command_id: 1,
            error_code: 100,
            stream_id: 4,
        },
        ProtocolEvent::UserWriteStream {
            command_id: 4,
            data: Bytes::from_static(b"ok"),
            end_stream: false,
            stream_id: 7,
        },
        ProtocolEvent::UserStopStream {
            command_id: 2,
            error_code: 200,
            stream_id: 5,
        },
    ];

    for event in operations {
        let effects = fixture_engine_server.handle_event(event, 0.0);

        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::FailUserCommand { .. } | Effect::ReturnUserCommand { .. }
        )));
        assert!(!effects.is_empty());
    }
}

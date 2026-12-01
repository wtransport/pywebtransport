//! Unit tests for the `crate::protocol::engine` module.

use bytes::{BufMut, Bytes, BytesMut};
use rstest::{fixture, rstest};

use super::*;
use crate::common::constants::{
    ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_MESSAGE_ERROR, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED,
    ERR_H3_REQUEST_REJECTED, ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_SESSION_STATE_ERROR,
    ERR_LIB_STREAM_STATE_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_BUFFERED_STREAM_REJECTED,
    ERR_WT_SESSION_GONE, H3_FRAME_TYPE_SETTINGS, H3_STREAM_TYPE_CONTROL, SETTINGS_WT_ENABLED,
    WT_CAPSULE_TYPE_CLOSE_SESSION,
};
use crate::common::types::{ErrorSource, EventType};
use crate::protocol::events::{Effect, ProtocolEvent, RequestResult};
use crate::protocol::h3::{H3, H3Settings};
use crate::protocol::utils;

fn accept_session(engine: &mut WebTransportEngine) {
    let mut client_engine = create_test_engine(true);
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
    let request_effects = client_engine.h3.send_headers(0, &headers, false);
    let mut request = BytesMut::new();
    for effect in request_effects {
        if let Effect::SendQuicStreamData { data, .. } = effect {
            request.extend_from_slice(&data);
        }
    }
    let request = request.freeze();

    engine.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    engine.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 0 }, 0.0);
    for data in [request.slice(..1), request.slice(1..)] {
        engine.handle_event(
            ProtocolEvent::QuicStreamDataReceived {
                stream_id: 0,
                data,
                stream_ended: false,
            },
            0.0,
        );
    }
    let effects = engine.handle_event(
        ProtocolEvent::UserAcceptSession {
            request_id: 1,
            session_id: 0,
            headers: vec![],
            wt_protocol: None,
        },
        0.0,
    );

    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitSessionEvent {
            event_type: EventType::SessionReady,
            ..
        }
    )));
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
                request_id: None,
                stream_id,
                session_id: None,
                is_unidirectional: true,
            },
            0.0,
        )
    })
    .collect();

    assert_eq!(effects.len(), 3);

    effects
}

fn create_test_engine(is_client: bool) -> WebTransportEngine {
    let parameters = EngineParameters {
        early_event_ttl: 5.0,
        initial_max_data: 4 * 1024 * 1024,
        initial_max_streams_bidi: 10,
        initial_max_streams_uni: 10,
        max_capsule_size: 65536,
        max_connection_early_events: 1000,
        max_field_section_size: 65536,
        max_pending_datagrams: 100,
        max_pending_streams: 10,
        max_session_early_events: 100,
        max_sessions: 10,
        max_write_buffer_size: 1024 * 1024,
        pending_datagram_ttl: None,
        session_receive_window: 4 * 1024 * 1024,
    };

    WebTransportEngine::new(42, None, is_client, parameters)
}

#[fixture]
fn fixture_engine_client() -> WebTransportEngine {
    create_test_engine(true)
}

#[fixture]
fn fixture_engine_server() -> WebTransportEngine {
    create_test_engine(false)
}

#[rstest]
fn test_buffer_create_stream_when_connecting(mut fixture_engine_client: WebTransportEngine) {
    let event = ProtocolEvent::UserCreateStream {
        request_id: 100,
        session_id: 0,
        is_unidirectional: true,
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
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    let event = ProtocolEvent::UserCreateSession {
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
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
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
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
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );

    let session_event = ProtocolEvent::UserCreateSession {
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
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
        request_id: 101,
        session_id: 0,
        is_unidirectional: true,
    };
    let effects_stream = fixture_engine_client.handle_event(stream_event, 0.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(!effects_stream.is_empty());
}

#[rstest]
fn test_client_receives_settings_via_raw_data(mut fixture_engine_client: WebTransportEngine) {
    create_local_streams(&mut fixture_engine_client);

    let mut payload = BytesMut::new();
    assert_eq!(
        utils::write_varint(&mut payload, SETTINGS_WT_ENABLED),
        Some(())
    );
    assert_eq!(utils::write_varint(&mut payload, 1), Some(()));
    let mut frame = BytesMut::new();
    assert_eq!(
        utils::write_varint(&mut frame, H3_FRAME_TYPE_SETTINGS),
        Some(())
    );
    assert_eq!(
        utils::write_varint(&mut frame, payload.len() as u64),
        Some(())
    );
    frame.extend_from_slice(&payload);

    let mut stream_type = BytesMut::new();
    assert_eq!(
        utils::write_varint(&mut stream_type, H3_STREAM_TYPE_CONTROL),
        Some(())
    );
    fixture_engine_client.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 3 }, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 3,
            data: stream_type.freeze(),
            stream_ended: false,
        },
        0.0,
    );
    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 3,
            data: frame.freeze(),
            stream_ended: false,
        },
        0.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            stream_id: 3,
            max_size: u64::MAX,
        }]
    ));

    let established_effects =
        fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 1.0);

    assert!(fixture_engine_client.connection.is_connected());
    assert!(established_effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitConnectionEvent {
            event_type: EventType::ConnectionEstablished,
            ..
        }
    )));
}

#[rstest]
fn test_client_settings_before_connection_established_replays_pending_user_events(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_stream_event = ProtocolEvent::UserCreateStream {
        request_id: 1,
        session_id: 0,
        is_unidirectional: true,
    };
    fixture_engine_client.handle_event(create_stream_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let effects = fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 1.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());
    assert!(!effects.is_empty());
}

#[rstest]
fn test_connection_close_event_fails_pending_user_events(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_stream_event = ProtocolEvent::UserCreateStream {
        request_id: 1,
        session_id: 0,
        is_unidirectional: true,
    };
    fixture_engine_client.handle_event(create_stream_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let create_session_event = ProtocolEvent::UserCreateSession {
        request_id: 2,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_session_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 2);

    let close_event = ProtocolEvent::UserCloseConnection {
        request_id: 4,
        error_code: 0,
        reason: None,
    };

    let effects = fixture_engine_client.handle_event(close_event, 1.0);

    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::CloseQuicConnection { .. }))
    );

    let failures = effects
        .iter()
        .filter(|effect| {
            matches!(
                effect,
                Effect::FailUserRequest {
                    source: ErrorSource::Connection,
                    ..
                }
            )
        })
        .count();
    assert_eq!(failures, 2);
    assert!(fixture_engine_client.pending_user_events.is_empty());
}

#[rstest]
fn test_fail_pending_user_events_on_connection_closed(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_event = ProtocolEvent::UserCreateSession {
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_event, 0.0);

    let closed_event = ProtocolEvent::QuicConnectionClosed {
        error_code: 0,
        reason: "Stop".into(),
    };
    let effects = fixture_engine_client.handle_event(closed_event, 1.0);

    assert!(fixture_engine_client.pending_user_events.is_empty());

    let has_fail = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                source: ErrorSource::Connection,
                error_code: Some(error_code),
                ..
            } if *error_code == ERR_LIB_CONNECTION_STATE_ERROR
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
            error_code: 0,
            reason: "".into(),
        },
        0.0,
    );

    let event = ProtocolEvent::QuicConnectionEstablished;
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
    let event = ProtocolEvent::QuicConnectionEstablished;
    let effects = fixture_engine_server.handle_event(event, 1.0);

    assert!(fixture_engine_server.connection.is_connected());
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::EmitConnectionEvent {
            event_type: EventType::ConnectionEstablished,
            ..
        }
    )));
}

#[rstest]
#[case::capsule_received(ProtocolEvent::H3CapsuleReceived {
    stream_id: 0,
    capsule_type: 0,
    capsule_value: Bytes::new(),
})]
#[case::datagram_received(ProtocolEvent::H3DatagramReceived {
    session_id: 0,
    data: Bytes::from_static(b"datagram"),
})]
#[case::goaway_received(ProtocolEvent::H3GoawayReceived)]
#[case::request_stream_closed(ProtocolEvent::H3RequestStreamClosed {
    stream_id: 0,
    error_code: None,
})]
#[case::reset_stream_received(ProtocolEvent::QuicResetStreamReceived {
    stream_id: 0,
    error_code: 0,
})]
#[case::stop_sending_received(ProtocolEvent::QuicStopSendingReceived {
    stream_id: 0,
    error_code: 0,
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
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
            wt_available_protocols: Some(vec!["h3".into()]),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            request_id: Some(100),
            stream_id: 0,
            session_id: None,
            is_unidirectional: false,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::H3HeadersReceived {
            stream_id: 0,
            headers: vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))],
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                stream_id: 0,
                error_code: ERR_WT_ALPN_ERROR,
            },
            Effect::StopQuicStream {
                stream_id: 0,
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
fn test_handle_h3_headers_accepted_session_resumed(mut fixture_engine_client: WebTransportEngine) {
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            request_id: Some(100),
            stream_id: 0,
            session_id: None,
            is_unidirectional: false,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::H3HeadersReceived {
            stream_id: 0,
            headers: vec![(Bytes::from_static(b":status"), Bytes::from_static(b"200"))],
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ReceiveQuicStreamData {
                stream_id: 0,
                max_size: 1,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionReady,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_h3_headers_rejected_when_not_connected(
    mut fixture_engine_server: WebTransportEngine,
) {
    fixture_engine_server.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 0 }, 0.0);
    let event = ProtocolEvent::H3HeadersReceived {
        stream_id: 0,
        headers: vec![],
    };

    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                stream_id: 0,
                end_stream: false,
                ..
            },
            Effect::SendQuicStreamData {
                stream_id: 0,
                end_stream: true,
                ..
            },
            Effect::StopQuicStream {
                stream_id: 0,
                error_code: ERR_H3_NO_ERROR,
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_capsule_close_session_stops_request_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);
    let mut capsule_value = BytesMut::new();
    capsule_value.put_u32(0);
    let capsule_effects = H3::send_capsule(
        0,
        WT_CAPSULE_TYPE_CLOSE_SESSION,
        capsule_value.freeze(),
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
            stream_id: 0,
            data: data.freeze(),
            stream_ended: false,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                stream_id: 0,
                end_stream: true,
                ..
            },
            Effect::StopQuicStream {
                stream_id: 0,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                ..
            }
        ]
    ));
}

#[rstest]
fn test_handle_quic_request_stream_ended_closes_session(
    mut fixture_engine_client: WebTransportEngine,
) {
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            request_id: Some(100),
            stream_id: 0,
            session_id: None,
            is_unidirectional: false,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 0,
            data: Bytes::new(),
            stream_ended: true,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::EmitSessionEvent {
                event_type: EventType::SessionClosed,
                error_code: None,
                ..
            },
            Effect::ResetQuicStream {
                stream_id: 0,
                error_code: ERR_H3_MESSAGE_ERROR,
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
            stream_id: 0,
            error_code: ERR_H3_REQUEST_REJECTED,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                stream_id: 0,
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
fn test_handle_quic_session_stream_stop_sending_aborts_session(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            stream_id: 0,
            error_code: ERR_H3_REQUEST_REJECTED,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::ResetQuicStream {
            stream_id: 0,
            error_code: ERR_H3_REQUEST_REJECTED,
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
            request_id: Some(2),
            stream_id: 1,
            session_id: Some(0),
            is_unidirectional: false,
        },
        1.0,
    );

    let stop_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            stream_id: 1,
            error_code: 0,
        },
        1.0,
    );
    let reset_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicResetStreamReceived {
            stream_id: 1,
            error_code: 0,
        },
        1.0,
    );

    assert!(matches!(
        stop_effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                stream_id: 1,
                event_type: EventType::StreamStopSendingReceived,
                ..
            },
            Effect::ResetQuicStream { stream_id: 1, .. }
        ]
    ));
    assert!(matches!(
        reset_effects.as_slice(),
        [
            Effect::EmitStreamEvent {
                stream_id: 1,
                event_type: EventType::StreamResetReceived,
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
fn test_handle_quic_stream_blocked_local_stream_fails(
    mut fixture_engine_client: WebTransportEngine,
) {
    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            request_id: None,
            session_id: None,
            is_unidirectional: true,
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
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(
        ProtocolEvent::H3SettingsReceived {
            settings: Default::default(),
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
            wt_available_protocols: None,
        },
        0.0,
    );

    let blocked_effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamBlocked {
            request_id: Some(100),
            session_id: None,
            is_unidirectional: false,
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
        [Effect::CreateQuicStream {
            request_id: Some(100),
            session_id: None,
            is_unidirectional: false,
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_blocked_webtransport_stream_session_not_found(
    mut fixture_engine_server: WebTransportEngine,
) {
    let event = ProtocolEvent::QuicStreamBlocked {
        request_id: Some(100),
        session_id: Some(0),
        is_unidirectional: false,
    };

    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::FailUserRequest {
            request_id: 100,
            error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
            ..
        }]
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
        request_id: Some(100),
        stream_id: 0,
        session_id: None,
        is_unidirectional: false,
    };

    let effects = fixture_engine_client.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            stream_id: 0,
            max_size: 1,
        }]
    ));
}

#[rstest]
fn test_handle_quic_stream_created_request_stream_rejected_after_goaway(
    mut fixture_engine_client: WebTransportEngine,
) {
    let mut server_engine = create_test_engine(false);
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
    fixture_engine_client.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);
    fixture_engine_client.handle_event(ProtocolEvent::QuicStreamReceived { stream_id: 3 }, 0.0);
    for data in [control_data.slice(..1), control_data.slice(1..)] {
        fixture_engine_client.handle_event(
            ProtocolEvent::QuicStreamDataReceived {
                stream_id: 3,
                data,
                stream_ended: false,
            },
            0.0,
        );
    }
    fixture_engine_client.handle_event(
        ProtocolEvent::UserCreateSession {
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
            wt_available_protocols: None,
        },
        0.0,
    );
    fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 3,
            data: goaway_frame,
            stream_ended: false,
        },
        0.0,
    );

    let effects = fixture_engine_client.handle_event(
        ProtocolEvent::QuicStreamCreated {
            request_id: Some(100),
            stream_id: 0,
            session_id: None,
            is_unidirectional: false,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                stream_id: 0,
                end_stream: false,
                ..
            },
            Effect::SendQuicStreamData {
                stream_id: 0,
                end_stream: false,
                ..
            },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionPending,
                ..
            },
            Effect::CompleteUserRequest {
                request_id: 100,
                result: RequestResult::SessionId(0),
            },
            Effect::ResetQuicStream {
                stream_id: 0,
                error_code: ERR_H3_REQUEST_CANCELLED,
            },
            Effect::StopQuicStream {
                stream_id: 0,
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
fn test_handle_quic_stream_created_webtransport_stream_session_not_found(
    mut fixture_engine_server: WebTransportEngine,
) {
    let event = ProtocolEvent::QuicStreamCreated {
        request_id: Some(100),
        stream_id: 4,
        session_id: Some(0),
        is_unidirectional: false,
    };

    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::ResetQuicStream {
                stream_id: 4,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::StopQuicStream {
                stream_id: 4,
                error_code: ERR_WT_SESSION_GONE,
            },
            Effect::FailUserRequest {
                request_id: 100,
                error_code: Some(ERR_LIB_SESSION_STATE_ERROR),
                ..
            },
            Effect::SendQuicStreamData {
                stream_id: 4,
                data,
                end_stream: false,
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
            request_id: Some(2),
            stream_id: 3,
            session_id: Some(0),
            is_unidirectional: true,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::UserWriteStream {
            request_id: 3,
            stream_id: 3,
            data: Bytes::new(),
            end_stream: true,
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
                stream_id: 3,
                event_type: EventType::StreamAllDataCommitted,
                ..
            },
            Effect::EmitStreamEvent {
                stream_id: 3,
                event_type: EventType::StreamClosed,
                ..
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
            request_id: 2,
            session_id: 0,
            error_code: 0,
            reason: None,
        },
        1.0,
    );
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataAcknowledged { stream_id: 0 },
        1.0,
    );

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStopSendingReceived {
            stream_id: 0,
            error_code: ERR_H3_REQUEST_REJECTED,
        },
        1.0,
    );

    assert!(effects.is_empty());
}

#[rstest]
fn test_handle_quic_stream_data_sent_finishes_write(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);
    fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamCreated {
            request_id: Some(2),
            stream_id: 1,
            session_id: Some(0),
            is_unidirectional: false,
        },
        1.0,
    );
    let write_effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserWriteStream {
            request_id: 3,
            stream_id: 1,
            data: Bytes::from_static(b"data"),
            end_stream: false,
        },
        1.0,
    );

    let effects =
        fixture_engine_server.handle_event(ProtocolEvent::QuicStreamDataSent { stream_id: 1 }, 1.0);

    assert!(matches!(
        write_effects.as_slice(),
        [Effect::SendQuicStreamData {
            stream_id: 1,
            data,
            end_stream: false,
        }] if data.as_ref() == b"data"
    ));
    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 3,
            result: RequestResult::None,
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
                stream_id: 4,
                data: Bytes::from(vec![byte]),
                stream_ended: false,
            },
            1.0,
        );
    }

    let opened_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 4,
            data: Bytes::from(vec![0x00]),
            stream_ended: false,
        },
        1.0,
    );
    let read_effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserReadStream {
            request_id: 2,
            stream_id: 4,
            max_size: 1024,
        },
        1.0,
    );
    let data_effects = fixture_engine_server.handle_event(
        ProtocolEvent::QuicStreamDataReceived {
            stream_id: 4,
            data: Bytes::from_static(b"hello"),
            stream_ended: false,
        },
        1.0,
    );

    assert!(matches!(
        opened_effects.as_slice(),
        [Effect::EmitStreamEvent {
            stream_id: 4,
            event_type: EventType::StreamOpened,
            ..
        }]
    ));
    assert!(matches!(
        read_effects.as_slice(),
        [Effect::ReceiveQuicStreamData {
            stream_id: 4,
            max_size: 1024,
        }]
    ));
    assert!(matches!(
        data_effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 2,
            result: RequestResult::StreamData(data),
        }] if data.as_ref() == b"hello"
    ));
}

#[rstest]
fn test_handle_user_create_stream_requests_quic_stream(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserCreateStream {
            request_id: 2,
            session_id: 0,
            is_unidirectional: true,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::CreateQuicStream {
            request_id: Some(2),
            session_id: Some(0),
            is_unidirectional: true,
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
        .handle_event(ProtocolEvent::UserDrainConnection { request_id: 2 }, 1.0);

    assert!(matches!(
        effects.as_slice(),
        [
            Effect::SendQuicStreamData {
                stream_id: 3,
                data: goaway_frame,
                end_stream: false,
            },
            Effect::SendQuicStreamData { stream_id: 0, .. },
            Effect::SendQuicStreamData {
                stream_id: 0,
                data: capsule_header,
                ..
            },
            Effect::SendQuicStreamData { stream_id: 0, .. },
            Effect::EmitSessionEvent {
                event_type: EventType::SessionDraining,
                ..
            },
            Effect::CompleteUserRequest { request_id: 2, .. }
        ] if goaway_frame.as_ref() == [0x07, 0x01, 0x04]
            && capsule_header.as_ref() == [0x80, 0x00, 0x78, 0xAE, 0x00]
    ));
}

#[rstest]
fn test_handle_user_get_max_datagram_size_resolves_header_length(
    mut fixture_engine_server: WebTransportEngine,
) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserGetMaxDatagramSize {
            request_id: 2,
            session_id: 0,
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::GetQuicMaxDatagramSize {
            request_id: 2,
            header_length: 1,
        }]
    ));
}

#[rstest]
fn test_handle_user_passthrough_events(mut fixture_engine_server: WebTransportEngine) {
    let events = vec![
        ProtocolEvent::UserAcceptSession {
            request_id: 1,
            session_id: 0,
            headers: vec![],
            wt_protocol: None,
        },
        ProtocolEvent::UserCloseConnection {
            request_id: 16,
            error_code: 0,
            reason: None,
        },
        ProtocolEvent::UserDrainConnection { request_id: 3 },
        ProtocolEvent::UserCloseSession {
            request_id: 2,
            session_id: 0,
            error_code: 0,
            reason: None,
        },
        ProtocolEvent::UserGetKeyingMaterial {
            request_id: 15,
            session_id: 0,
            label: "test".into(),
            context: Bytes::from_static(b"context"),
            length: 32,
        },
        ProtocolEvent::UserGetConnectionDiagnostics { request_id: 4 },
        ProtocolEvent::UserGetSessionDiagnostics {
            request_id: 5,
            session_id: 0,
        },
        ProtocolEvent::UserGetStreamDiagnostics {
            request_id: 6,
            stream_id: 4,
        },
        ProtocolEvent::UserReadDatagram {
            request_id: 17,
            session_id: 0,
        },
        ProtocolEvent::UserReadStream {
            request_id: 14,
            stream_id: 4,
            max_size: 100,
        },
        ProtocolEvent::UserRejectSession {
            request_id: 9,
            session_id: 0,
            headers: vec![],
            status_code: 403,
        },
        ProtocolEvent::UserResetStream {
            request_id: 10,
            stream_id: 4,
            error_code: 0,
        },
        ProtocolEvent::UserSendDatagram {
            request_id: 11,
            session_id: 0,
            data: Bytes::from_static(b"d"),
        },
        ProtocolEvent::UserWriteStream {
            request_id: 12,
            stream_id: 4,
            data: Bytes::from_static(b"s"),
            end_stream: false,
        },
        ProtocolEvent::UserStopStream {
            request_id: 13,
            stream_id: 4,
            error_code: 0,
        },
    ];

    for event in events {
        let effects = fixture_engine_server.handle_event(event, 0.0);
        assert!(!effects.is_empty());
    }

    let diagnose_failure_event = ProtocolEvent::UserGetStreamDiagnostics {
        request_id: 99,
        stream_id: 999,
    };
    let effects = fixture_engine_server.handle_event(diagnose_failure_event, 0.0);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::FailUserRequest {
            source: ErrorSource::Stream,
            ..
        }
    )));
}

#[rstest]
fn test_handle_user_send_datagram_encodes_datagram(mut fixture_engine_server: WebTransportEngine) {
    accept_session(&mut fixture_engine_server);

    let effects = fixture_engine_server.handle_event(
        ProtocolEvent::UserSendDatagram {
            request_id: 2,
            session_id: 0,
            data: Bytes::from_static(b"datagram"),
        },
        1.0,
    );

    assert!(matches!(
        effects.as_slice(),
        [Effect::SendQuicDatagram {
            request_id: 2,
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
            request_id: 100,
            authority: "localhost".into(),
            path: "/".into(),
            headers: vec![],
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
                error_code: ERR_H3_NO_ERROR,
                ..
            },
            Effect::FailUserRequest {
                request_id: 100,
                error_code: Some(ERR_LIB_CONNECTION_STATE_ERROR),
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
                stream_id: 4,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            },
            Effect::StopQuicStream {
                stream_id: 4,
                error_code: ERR_WT_BUFFERED_STREAM_REJECTED,
            }
        ]
    ));
}

#[rstest]
fn test_replay_user_events_on_connection_established(
    mut fixture_engine_client: WebTransportEngine,
) {
    let create_event = ProtocolEvent::UserCreateSession {
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
        wt_available_protocols: None,
    };
    fixture_engine_client.handle_event(create_event, 0.0);
    assert_eq!(fixture_engine_client.pending_user_events.len(), 1);

    let established_event = ProtocolEvent::QuicConnectionEstablished;
    fixture_engine_client.handle_event(established_event, 0.1);
    assert!(fixture_engine_client.connection.is_pre_connected());

    let settings_event = ProtocolEvent::H3SettingsReceived {
        settings: Default::default(),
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
        request_id: 100,
        authority: "localhost".into(),
        path: "/".into(),
        headers: vec![],
        wt_available_protocols: None,
    };

    fixture_engine_server.handle_event(event, 0.0);

    assert!(fixture_engine_server.pending_user_events.is_empty());
}

#[rstest]
#[case::read(ProtocolEvent::UserReadStream { request_id: 1, stream_id: 999, max_size: 10 })]
#[case::write(ProtocolEvent::UserWriteStream { request_id: 1, stream_id: 999, data: Bytes::new(), end_stream: false })]
fn test_user_stream_actions_not_found(
    mut fixture_engine_server: WebTransportEngine,
    #[case] event: ProtocolEvent,
) {
    let effects = fixture_engine_server.handle_event(event, 0.0);

    let has_fail = effects.iter().any(|effect| {
        matches!(
            effect,
            Effect::FailUserRequest {
                source: ErrorSource::Stream,
                error_code: Some(error_code),
                ..
            } if *error_code == ERR_LIB_STREAM_STATE_ERROR
        )
    });
    assert!(has_fail);
}

#[rstest]
fn test_user_stream_operations_success(mut fixture_engine_server: WebTransportEngine) {
    fixture_engine_server.handle_event(ProtocolEvent::QuicConnectionEstablished, 0.0);

    let settings_event = ProtocolEvent::H3SettingsReceived {
        settings: H3Settings {
            wt_initial_max_data: Some(4 * 1024 * 1024),
            ..Default::default()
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
        stream_id: 0,
        headers,
    };
    fixture_engine_server.handle_event(header_event, 0.0);

    let stream_ids = vec![4, 5, 6, 7];
    for stream_id in &stream_ids {
        let created_event = ProtocolEvent::QuicStreamCreated {
            request_id: Some(100),
            stream_id: *stream_id,
            session_id: Some(0),
            is_unidirectional: false,
        };
        fixture_engine_server.handle_event(created_event, 0.0);
    }

    let operations = vec![
        ProtocolEvent::UserReadStream {
            request_id: 3,
            stream_id: 6,
            max_size: 1024,
        },
        ProtocolEvent::UserResetStream {
            request_id: 1,
            stream_id: 4,
            error_code: 100,
        },
        ProtocolEvent::UserWriteStream {
            request_id: 4,
            stream_id: 7,
            data: Bytes::from_static(b"ok"),
            end_stream: false,
        },
        ProtocolEvent::UserStopStream {
            request_id: 2,
            stream_id: 5,
            error_code: 200,
        },
    ];

    for event in operations {
        let effects = fixture_engine_server.handle_event(event, 0.0);

        let stream_error = effects.iter().any(|effect| {
            matches!(
                effect,
                Effect::FailUserRequest {
                    source: ErrorSource::Stream,
                    error_code: Some(error_code),
                    ..
                } if *error_code == ERR_LIB_STREAM_STATE_ERROR
            )
        });

        assert!(!stream_error);
        assert!(!effects.is_empty());
    }
}

#[rstest]
#[case::end_stream(ProtocolEvent::UserWriteStream { request_id: 1, stream_id: 999, data: Bytes::new(), end_stream: true })]
#[case::reset(ProtocolEvent::UserResetStream { request_id: 1, stream_id: 999, error_code: 0 })]
#[case::stop(ProtocolEvent::UserStopStream { request_id: 1, stream_id: 999, error_code: 0 })]
fn test_user_stream_terminations_not_found(
    mut fixture_engine_server: WebTransportEngine,
    #[case] event: ProtocolEvent,
) {
    let effects = fixture_engine_server.handle_event(event, 0.0);

    assert!(matches!(
        effects.as_slice(),
        [Effect::CompleteUserRequest {
            request_id: 1,
            result: RequestResult::None,
        }]
    ));
}

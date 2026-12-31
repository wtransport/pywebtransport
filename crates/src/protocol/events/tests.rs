//! Unit tests for the `crate::protocol::events` module.

use std::borrow::Cow;
use std::sync::Arc;

use bytes::Bytes;
use rstest::{fixture, rstest};

use super::*;
use crate::common::types::{
    ApplicationErrorCode, CommandId, ConnectionState, ConnectionTermination, H3ErrorCode, Headers,
    SessionId, SessionState, StreamDirection, StreamId, StreamReceiveState, StreamSendState,
};
use crate::protocol::connection::ConnectionDiagnostics;
use crate::protocol::h3::H3Settings;
use crate::protocol::session::{SessionDiagnostics, SessionEvent};
use crate::protocol::stream::{StreamDiagnostics, StreamEvent};

#[fixture]
fn fixture_application_error_code() -> ApplicationErrorCode {
    404
}

#[fixture]
fn fixture_command_id() -> CommandId {
    100
}

#[fixture]
fn fixture_data() -> Bytes {
    Bytes::from_static(b"payload_data")
}

#[fixture]
fn fixture_error_code() -> H3ErrorCode {
    404
}

#[fixture]
fn fixture_header() -> Bytes {
    Bytes::from_static(b"header_data")
}

#[fixture]
fn fixture_headers() -> Headers {
    vec![
        (Bytes::from("content-type"), Bytes::from("application/json")),
        (Bytes::from("user-agent"), Bytes::from("rust-client")),
    ]
}

#[fixture]
fn fixture_session_id() -> SessionId {
    2
}

#[fixture]
fn fixture_stream_id() -> StreamId {
    4
}

#[rstest]
fn test_command_result_stream_data_content_success(fixture_data: Bytes) {
    let result = CommandResult::StreamData(fixture_data.clone());

    assert!(matches!(result, CommandResult::StreamData(_)));

    if let CommandResult::StreamData(data) = result {
        assert_eq!(data, fixture_data);
    }
}

#[rstest]
#[case::connection_diagnostics(CommandResult::ConnectionDiagnostics(Box::new(ConnectionDiagnostics {
    connected_at: None,
    connection_handle: 42,
    error: None,
    is_client: true,
    local_goaway_sent: false,
    peer_enable_connect_protocol: 1,
    peer_goaway_received: false,
    peer_h3_datagram: 1,
    peer_initial_max_data: 0,
    peer_initial_max_streams_bidi: 0,
    peer_initial_max_streams_uni: 0,
    peer_max_datagram_frame_size_received: true,
    peer_max_field_section_size: None,
    peer_settings_received: true,
    peer_wt_enabled: 1,
    state: ConnectionState::Connected,
})))]
#[case::connection_handle(CommandResult::ConnectionHandle(42))]
#[case::datagram(CommandResult::Datagram(Bytes::from_static(b"datagram")))]
#[case::keying_material(CommandResult::KeyingMaterial(Bytes::from_static(b"key")))]
#[case::none(CommandResult::None)]
#[case::session_diagnostics(CommandResult::SessionDiagnostics(Box::new(SessionDiagnostics {
    created_at: 0.0,
    data_consumed: 0,
    data_received: 0,
    data_sent: 0,
    flow_control_negotiated: true,
    headers: vec![],
    is_client: false,
    local_max_data: 0,
    local_max_streams_bidi: 0,
    local_max_streams_uni: 0,
    local_streams_bidi_opened: 0,
    local_streams_uni_opened: 0,
    path: "/".to_owned(),
    peer_max_data: 0,
    peer_max_streams_bidi: 0,
    peer_max_streams_uni: 0,
    peer_streams_bidi_closed: 0,
    peer_streams_bidi_opened: 0,
    peer_streams_uni_closed: 0,
    peer_streams_uni_opened: 0,
    ready_at: None,
    response_headers: None,
    session_id: 1,
    state: SessionState::Connected,
    status_code: None,
    wt_available_protocols: None,
    wt_protocol: None,
})))]
#[case::session_id(CommandResult::SessionId(1))]
#[case::stream_data(CommandResult::StreamData(Bytes::from_static(b"data")))]
#[case::stream_diagnostics(CommandResult::StreamDiagnostics(Box::new(StreamDiagnostics {
    created_at: 0.0,
    direction: StreamDirection::Bidirectional,
    is_peer_initiated: false,
    receive_error: None,
    receive_state: Some(StreamReceiveState::Receive),
    send_error: None,
    send_state: Some(StreamSendState::Ready),
    session_id: 1,
    stream_id: 1,
})))]
#[case::stream_id(CommandResult::StreamId(2))]
fn test_command_result_variants_instantiation_success(#[case] result: CommandResult) {
    let debug_output = format!("{result:?}");

    assert!(!debug_output.is_empty());
}

#[rstest]
fn test_effect_create_h3_request_stream_success(fixture_command_id: CommandId) {
    let effect = Effect::CreateH3RequestStream {
        command_id: fixture_command_id,
    };

    let debug_output = format!("{effect:?}");
    assert!(debug_output.contains("CreateH3RequestStream"));
    assert!(debug_output.contains(&fixture_command_id.to_string()));
}

#[rstest]
fn test_effect_emit_session_event_optional_fields_none_success(fixture_session_id: SessionId) {
    let effect = Effect::EmitSessionEvent {
        event: SessionEvent::Closed {
            connection_error: None,
            error_code: None,
            reason: None,
            response_headers: None,
            status_code: None,
        },
        session_id: fixture_session_id,
    };

    assert!(matches!(effect, Effect::EmitSessionEvent { .. }));

    if let Effect::EmitSessionEvent {
        event:
            SessionEvent::Closed {
                connection_error,
                error_code,
                reason,
                response_headers,
                status_code,
            },
        ..
    } = effect
    {
        assert!(connection_error.is_none());
        assert!(error_code.is_none());
        assert!(reason.is_none());
        assert!(response_headers.is_none());
        assert!(status_code.is_none());
    }
}

#[rstest]
fn test_effect_emit_session_event_optional_fields_some_success(
    fixture_session_id: SessionId,
    fixture_headers: Headers,
    fixture_application_error_code: ApplicationErrorCode,
) {
    let effect = Effect::EmitSessionEvent {
        event: SessionEvent::Closed {
            connection_error: Some(Arc::new(ConnectionError {
                h3_error_code: None,
                quic_error_code: None,
                reason: None,
                termination: ConnectionTermination::IdleTimeout,
            })),
            error_code: Some(fixture_application_error_code),
            reason: Some("OK".to_owned()),
            response_headers: Some(fixture_headers.clone()),
            status_code: Some(403),
        },
        session_id: fixture_session_id,
    };

    assert!(matches!(effect, Effect::EmitSessionEvent { .. }));

    if let Effect::EmitSessionEvent {
        event:
            SessionEvent::Closed {
                connection_error,
                error_code,
                reason,
                response_headers,
                status_code,
            },
        ..
    } = effect
    {
        assert!(connection_error.is_some());
        assert_eq!(error_code, Some(fixture_application_error_code));
        assert_eq!(reason, Some("OK".to_owned()));
        assert_eq!(response_headers, Some(fixture_headers));
        assert_eq!(status_code, Some(403));
    }
}

#[rstest]
fn test_effect_emit_stream_event_full_fields_success(
    fixture_stream_id: StreamId,
    fixture_session_id: SessionId,
) {
    let effect = Effect::EmitStreamEvent {
        event: StreamEvent::Opened {
            direction: StreamDirection::Bidirectional,
            is_peer_initiated: true,
            session_id: fixture_session_id,
        },
        stream_id: fixture_stream_id,
    };

    assert!(matches!(effect, Effect::EmitStreamEvent { .. }));

    if let Effect::EmitStreamEvent {
        event:
            StreamEvent::Opened {
                direction,
                is_peer_initiated,
                session_id,
            },
        ..
    } = effect
    {
        assert_eq!(direction, StreamDirection::Bidirectional);
        assert!(is_peer_initiated);
        assert_eq!(session_id, fixture_session_id);
    }
}

#[rstest]
fn test_effect_fail_user_command_structure_success(
    fixture_command_id: CommandId,
    fixture_application_error_code: ApplicationErrorCode,
) {
    let effect = Effect::FailUserCommand {
        command_id: fixture_command_id,
        error: CommandError::StreamTerminated {
            error_code: Some(fixture_application_error_code),
        },
        reason: Cow::Borrowed("failed"),
    };

    assert!(matches!(effect, Effect::FailUserCommand { .. }));

    if let Effect::FailUserCommand {
        error: CommandError::StreamTerminated { error_code },
        ..
    } = effect
    {
        assert_eq!(error_code, Some(fixture_application_error_code));
    }
}

#[rstest]
fn test_effect_get_tls_keying_material_success(fixture_command_id: CommandId, fixture_data: Bytes) {
    let effect = Effect::GetTlsKeyingMaterial {
        command_id: fixture_command_id,
        context: fixture_data,
        label: "EXPORTER-test".to_owned(),
        length: 32,
    };

    let debug_output = format!("{effect:?}");
    assert!(debug_output.contains("GetTlsKeyingMaterial"));
    assert!(debug_output.contains("EXPORTER-test"));
}

#[rstest]
fn test_effect_send_h3_headers_lifecycle_success(
    fixture_stream_id: StreamId,
    fixture_headers: Headers,
) {
    let effect = Effect::SendH3Headers {
        end_stream: true,
        headers: fixture_headers.clone(),
        stream_id: fixture_stream_id,
    };

    let cloned = effect.clone();

    assert!(matches!(
        (&effect, &cloned),
        (Effect::SendH3Headers { .. }, Effect::SendH3Headers { .. })
    ));

    if let (
        Effect::SendH3Headers {
            end_stream: original_end_stream,
            headers: original_headers,
            stream_id: original_stream_id,
        },
        Effect::SendH3Headers {
            end_stream: cloned_end_stream,
            headers: cloned_headers,
            stream_id: cloned_stream_id,
        },
    ) = (effect, cloned)
    {
        assert_eq!(original_stream_id, cloned_stream_id);
        assert_eq!(original_headers, cloned_headers);
        assert_eq!(original_end_stream, cloned_end_stream);
    }
}

#[rstest]
fn test_effect_send_quic_datagram_structure_success(
    fixture_command_id: CommandId,
    fixture_header: Bytes,
    fixture_data: Bytes,
) {
    let effect = Effect::SendQuicDatagram {
        command_id: fixture_command_id,
        header: fixture_header.clone(),
        payload: fixture_data.clone(),
    };

    assert!(matches!(effect, Effect::SendQuicDatagram { .. }));

    if let Effect::SendQuicDatagram {
        command_id,
        header,
        payload,
    } = effect
    {
        assert_eq!(command_id, fixture_command_id);
        assert_eq!(header, fixture_header);
        assert_eq!(payload, fixture_data);
    }
}

#[rstest]
fn test_protocol_event_clone_integrity_success(fixture_session_id: SessionId, fixture_data: Bytes) {
    let original = ProtocolEvent::H3DatagramReceived {
        data: fixture_data.clone(),
        session_id: fixture_session_id,
    };

    let cloned = original.clone();

    assert!(matches!(
        (&original, &cloned),
        (
            ProtocolEvent::H3DatagramReceived { .. },
            ProtocolEvent::H3DatagramReceived { .. }
        )
    ));

    if let (
        ProtocolEvent::H3DatagramReceived {
            data: original_data,
            session_id: original_session_id,
        },
        ProtocolEvent::H3DatagramReceived {
            data: cloned_data,
            session_id: cloned_session_id,
        },
    ) = (original, cloned)
    {
        assert_eq!(original_session_id, cloned_session_id);
        assert_eq!(original_data, cloned_data);
    }
}

#[rstest]
fn test_protocol_event_h3_settings_received_instantiation_success() {
    let event = ProtocolEvent::H3SettingsReceived {
        settings: H3Settings::default(),
    };

    assert!(matches!(event, ProtocolEvent::H3SettingsReceived { .. }));
}

#[rstest]
fn test_protocol_event_h3_webtransport_stream_created_debug_formatting_success(
    fixture_command_id: CommandId,
    fixture_stream_id: StreamId,
    fixture_session_id: SessionId,
) {
    let event = ProtocolEvent::H3WebTransportStreamCreated {
        command_id: fixture_command_id,
        is_unidirectional: true,
        session_id: fixture_session_id,
        stream_id: fixture_stream_id,
    };

    let debug_output = format!("{event:?}");

    assert!(debug_output.contains("H3WebTransportStreamCreated"));
    assert!(debug_output.contains("is_unidirectional: true"));
}

#[rstest]
fn test_protocol_event_quic_connection_closed_properties_success(fixture_error_code: H3ErrorCode) {
    let reason: Cow<'static, str> = Cow::Owned("closed by peer".to_owned());
    let event = ProtocolEvent::QuicConnectionClosed {
        error: Arc::new(ConnectionError {
            h3_error_code: Some(fixture_error_code),
            quic_error_code: None,
            reason: Some(reason.clone()),
            termination: ConnectionTermination::PeerClose,
        }),
    };

    assert!(matches!(event, ProtocolEvent::QuicConnectionClosed { .. }));

    if let ProtocolEvent::QuicConnectionClosed { error } = event {
        assert_eq!(error.h3_error_code, Some(fixture_error_code));
        assert_eq!(error.reason, Some(reason));
    }
}

#[rstest]
fn test_protocol_event_quic_stop_sending_received_success(
    fixture_stream_id: StreamId,
    fixture_error_code: H3ErrorCode,
) {
    let event = ProtocolEvent::QuicStopSendingReceived {
        error_code: fixture_error_code,
        stream_id: fixture_stream_id,
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("QuicStopSendingReceived"));
    assert!(debug_output.contains(&fixture_stream_id.to_string()));
}

#[rstest]
fn test_protocol_event_user_accept_session_success(
    fixture_command_id: CommandId,
    fixture_session_id: SessionId,
    fixture_headers: Headers,
) {
    let event = ProtocolEvent::UserAcceptSession {
        command_id: fixture_command_id,
        headers: fixture_headers,
        session_id: fixture_session_id,
        wt_protocol: Some("webtransport".to_owned()),
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("UserAcceptSession"));
    assert!(debug_output.contains("user-agent"));
    assert!(debug_output.contains("webtransport"));
}

#[rstest]
fn test_protocol_event_user_create_session_success(
    fixture_command_id: CommandId,
    fixture_headers: Headers,
) {
    let event = ProtocolEvent::UserCreateSession {
        command_id: fixture_command_id,
        headers: fixture_headers,
        path: "/path".to_owned(),
        wt_available_protocols: Some(vec!["p1".to_owned()]),
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("UserCreateSession"));
    assert!(debug_output.contains("/path"));
    assert!(debug_output.contains("p1"));
}

#[rstest]
fn test_protocol_event_user_get_keying_material_success(
    fixture_command_id: CommandId,
    fixture_session_id: SessionId,
    fixture_data: Bytes,
) {
    let event = ProtocolEvent::UserGetKeyingMaterial {
        command_id: fixture_command_id,
        context: fixture_data,
        label: "EXPORTER-test".to_owned(),
        length: 32,
        session_id: fixture_session_id,
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("UserGetKeyingMaterial"));
    assert!(debug_output.contains("EXPORTER-test"));
}

#[rstest]
fn test_protocol_event_user_reject_session_success(
    fixture_command_id: CommandId,
    fixture_session_id: SessionId,
    fixture_headers: Headers,
) {
    let event = ProtocolEvent::UserRejectSession {
        command_id: fixture_command_id,
        headers: fixture_headers,
        session_id: fixture_session_id,
        status_code: 403,
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("UserRejectSession"));
    assert!(debug_output.contains("user-agent"));
    assert!(debug_output.contains("403"));
}

#[rstest]
fn test_protocol_event_user_stop_stream_success(
    fixture_command_id: CommandId,
    fixture_stream_id: StreamId,
    fixture_application_error_code: ApplicationErrorCode,
) {
    let event = ProtocolEvent::UserStopStream {
        command_id: fixture_command_id,
        error_code: fixture_application_error_code,
        stream_id: fixture_stream_id,
    };

    let debug_output = format!("{event:?}");
    assert!(debug_output.contains("UserStopStream"));
    assert!(debug_output.contains(&fixture_command_id.to_string()));
}

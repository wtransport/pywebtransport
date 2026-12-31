//! Unit tests for the `crate::runtime::channel` module.

use std::net::{Ipv4Addr, SocketAddr};

use super::*;
use crate::common::types::{CommandId, ConnectionHandle};
use crate::protocol::events::{CommandError, ProtocolEvent};
use crate::transport::endpoint::TransportEvent;

fn create_dummy_socket_address() -> SocketAddr {
    SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 443)
}

#[test]
fn test_runtime_channels_creation_and_messaging() {
    let mut channels = RuntimeChannels::new();
    let command = RuntimeCommand::ShutdownReactor;
    let event = RuntimeEvent::ReactorShutdown {
        is_panicking: false,
    };

    let Ok(()) = channels.command_tx.send(command) else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    let Ok(received_command) = channels.command_rx.try_recv() else {
        assert_eq!("ok", "err");
        unreachable!()
    };
    channels.event_tx.push(event);
    let Some(received_event) = channels.event_rx.pop() else {
        assert_eq!("some", "none");
        unreachable!()
    };

    assert!(matches!(received_command, RuntimeCommand::ShutdownReactor));
    assert!(matches!(
        received_event,
        RuntimeEvent::ReactorShutdown {
            is_panicking: false
        }
    ));
}

#[test]
fn test_runtime_command_variants_debug() {
    let remote_address = create_dummy_socket_address();
    let command_cancel = RuntimeCommand::CancelCreateConnectionCommand {
        command_id: CommandId::from(1u64),
    };
    let command_create = RuntimeCommand::CreateConnection {
        authority: "localhost".into(),
        command_id: CommandId::from(1u64),
        remote_addresses: vec![remote_address],
        server_name: "localhost".into(),
    };
    let command_protocol = RuntimeCommand::ProtocolEvent {
        command_id: Some(CommandId::from(2u64)),
        event: ProtocolEvent::InternalPruneEarlyEvents,
        handle: ConnectionHandle::from(0u64),
    };
    let command_shutdown = RuntimeCommand::ShutdownReactor;

    assert!(!format!("{command_cancel:?}").is_empty());
    assert!(!format!("{command_create:?}").is_empty());
    assert!(!format!("{command_protocol:?}").is_empty());
    assert!(!format!("{command_shutdown:?}").is_empty());
}

#[test]
fn test_runtime_event_variants_debug() {
    let event_failed = RuntimeEvent::TransportEvent(TransportEvent::CommandFailed {
        command_id: CommandId::from(2u64),
        error: CommandError::ConnectionTerminated { error: None },
        reason: "error".into(),
    });
    let event_effects = RuntimeEvent::TransportEvent(TransportEvent::ConnectionEffects {
        effects: vec![],
        handle: ConnectionHandle::from(0u64),
    });
    let event_spawned = RuntimeEvent::TransportEvent(TransportEvent::ConnectionSpawned {
        handle: ConnectionHandle::from(1u64),
    });
    let event_shutdown = RuntimeEvent::ReactorShutdown {
        is_panicking: false,
    };

    assert!(!format!("{event_failed:?}").is_empty());
    assert!(!format!("{event_effects:?}").is_empty());
    assert!(!format!("{event_spawned:?}").is_empty());
    assert!(!format!("{event_shutdown:?}").is_empty());
}

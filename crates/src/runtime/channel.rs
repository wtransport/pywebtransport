//! Runtime channels.

use std::net::SocketAddr;
use std::sync::Arc;

use crossbeam_queue::SegQueue;
use quinn_proto::ConnectionHandle as QuicConnectionHandle;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use crate::common::types::CommandId;
use crate::protocol::events::ProtocolEvent;
use crate::transport::endpoint::TransportEvent;

pub(crate) type RuntimeCommandRx = UnboundedReceiver<RuntimeCommand>;
pub(crate) type RuntimeCommandTx = UnboundedSender<RuntimeCommand>;
pub(crate) type RuntimeEventRx = Arc<SegQueue<RuntimeEvent>>;
pub(crate) type RuntimeEventTx = Arc<SegQueue<RuntimeEvent>>;

pub(crate) struct RuntimeChannels {
    pub(crate) command_rx: RuntimeCommandRx,
    pub(crate) command_tx: RuntimeCommandTx,
    pub(crate) event_rx: RuntimeEventRx,
    pub(crate) event_tx: RuntimeEventTx,
}

impl RuntimeChannels {
    pub(crate) fn new() -> Self {
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let event_queue = Arc::new(SegQueue::new());

        Self {
            command_rx,
            command_tx,
            event_rx: Arc::clone(&event_queue),
            event_tx: event_queue,
        }
    }
}

#[derive(Debug)]
pub(crate) enum RuntimeCommand {
    CancelCreateConnectionCommand {
        command_id: CommandId,
    },
    CreateConnection {
        authority: String,
        command_id: CommandId,
        remote_addresses: Vec<SocketAddr>,
        server_name: String,
    },
    ProtocolEvent {
        command_id: CommandId,
        event: ProtocolEvent,
        handle: QuicConnectionHandle,
    },
    ShutdownReactor,
}

#[derive(Debug)]
pub(crate) enum RuntimeEvent {
    ReactorShutdown,
    TransportEvent(TransportEvent),
}

#[cfg(test)]
mod tests;

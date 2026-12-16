//! Stream state machine.

use std::collections::VecDeque;

use bytes::Bytes;
use tracing::debug;

use crate::common::constants::{ERR_LIB_STREAM_STATE_ERROR, ERR_WT_APPLICATION_ERROR_FIRST};
use crate::common::types::{
    CommandId, ErrorCode, ErrorSource, SessionId, StreamDirection, StreamId, StreamReceiveState,
    StreamSendState,
};
use crate::protocol::events::{CommandResult, Effect};
use crate::protocol::utils;

#[derive(Clone, Debug)]
pub(crate) struct StreamDiagnostics {
    pub(crate) created_at: f64,
    pub(crate) direction: StreamDirection,
    pub(crate) is_peer_initiated: bool,
    pub(crate) receive_error_code: Option<ErrorCode>,
    pub(crate) receive_state: Option<StreamReceiveState>,
    pub(crate) send_error_code: Option<ErrorCode>,
    pub(crate) send_state: Option<StreamSendState>,
    pub(crate) session_id: SessionId,
    pub(crate) stream_id: StreamId,
}

#[derive(Clone, Debug)]
pub(crate) enum StreamEvent {
    AllDataCommitted,
    Closed,
    Opened {
        direction: StreamDirection,
        is_peer_initiated: bool,
        session_id: SessionId,
    },
    ResetReceived {
        error_code: Option<ErrorCode>,
    },
    StopSendingReceived {
        error_code: Option<ErrorCode>,
    },
}

#[derive(Debug)]
pub(super) struct Stream {
    created_at: f64,
    direction: StreamDirection,
    id: StreamId,
    is_peer_initiated: bool,
    max_write_buffer_size: u64,
    pending_read_commands: VecDeque<(CommandId, u64)>,
    pending_write_command_id: Option<CommandId>,
    receive_error_code: Option<ErrorCode>,
    receive_state: Option<StreamReceiveState>,
    send_error_code: Option<ErrorCode>,
    send_state: Option<StreamSendState>,
    session_id: SessionId,
    write_buffer: VecDeque<(Bytes, CommandId, bool)>,
    write_buffer_size: u64,
}

impl Stream {
    pub(super) fn new(
        id: StreamId,
        session_id: SessionId,
        direction: StreamDirection,
        is_peer_initiated: bool,
        parameters: StreamParameters,
        created_at: f64,
    ) -> Self {
        Self {
            created_at,
            direction,
            id,
            is_peer_initiated,
            max_write_buffer_size: parameters.max_write_buffer_size,
            pending_read_commands: VecDeque::new(),
            pending_write_command_id: None,
            receive_error_code: None,
            receive_state: (direction != StreamDirection::SendOnly)
                .then_some(StreamReceiveState::Receive),
            send_error_code: None,
            send_state: (direction != StreamDirection::ReceiveOnly)
                .then_some(StreamSendState::Ready),
            session_id,
            write_buffer: VecDeque::new(),
            write_buffer_size: 0,
        }
    }

    pub(super) fn abort(&mut self, error_code: ErrorCode) -> Vec<Effect> {
        debug!("wt_stream abort stream_id={} err={error_code}", self.id);
        let mut effects = self.send_reset(error_code);
        effects.extend(self.send_stop(error_code));

        effects
    }

    pub(super) fn flush_writes(&mut self, available_credit: u64) -> (Vec<Effect>, u64) {
        if self.pending_write_command_id.is_some()
            || self.send_state != Some(StreamSendState::Ready)
        {
            return (Vec::new(), 0);
        }

        let Some((mut data, command_id, write_end_stream)) = self.write_buffer.pop_front() else {
            return (Vec::new(), 0);
        };

        let data_length = data.len() as u64;

        if data_length > 0 && available_credit == 0 {
            self.write_buffer
                .push_front((data, command_id, write_end_stream));
            return (Vec::new(), 0);
        }

        let is_command_complete = data_length <= available_credit;

        if !is_command_complete {
            let available_credit = usize::try_from(available_credit).unwrap_or(usize::MAX);
            let remaining_data = data.split_off(available_credit);
            self.write_buffer
                .push_front((remaining_data, command_id, write_end_stream));
        }

        let sent = data.len() as u64;
        let end_stream = is_command_complete && write_end_stream;

        self.write_buffer_size -= sent;
        self.pending_write_command_id = Some(command_id);

        if end_stream {
            self.send_state = Some(StreamSendState::DataSent);
        }

        (
            vec![Effect::SendQuicStreamData {
                data,
                end_stream,
                stream_id: self.id,
            }],
            sent,
        )
    }

    pub(super) fn get_diagnostics(&self, command_id: CommandId) -> Vec<Effect> {
        let diagnostics = self.diagnostics_snapshot();

        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::StreamDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn handle_data_acknowledged(&mut self) -> Vec<Effect> {
        if self.send_state != Some(StreamSendState::DataSent) {
            return Vec::new();
        }

        self.send_state = Some(StreamSendState::DataReceived);

        vec![Effect::EmitStreamEvent {
            event: StreamEvent::AllDataCommitted,
            stream_id: self.id,
        }]
    }

    pub(super) fn handle_data_sent(&mut self, available_credit: u64) -> (Vec<Effect>, u64) {
        let Some(command_id) = self.pending_write_command_id.take() else {
            return (Vec::new(), 0);
        };

        let mut effects = Vec::new();

        let is_command_complete = self
            .write_buffer
            .front()
            .is_none_or(|&(_, write_command_id, _)| write_command_id != command_id);

        if is_command_complete {
            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::None,
            });
        }

        let (flush_effects, sent) = self.flush_writes(available_credit);
        effects.extend(flush_effects);

        (effects, sent)
    }

    pub(super) fn is_blocked(&self) -> bool {
        self.pending_write_command_id.is_none() && !self.write_buffer.is_empty()
    }

    pub(super) fn is_closed(&self) -> bool {
        let is_receive_terminal = self.receive_state.is_none_or(|receive_state| {
            matches!(
                receive_state,
                StreamReceiveState::DataRead | StreamReceiveState::ResetRead
            )
        });
        let is_send_terminal = self.send_state.is_none_or(|send_state| {
            matches!(
                send_state,
                StreamSendState::DataReceived | StreamSendState::ResetSent
            )
        });

        is_receive_terminal && is_send_terminal
    }

    pub(super) fn read(&mut self, command_id: CommandId, max_size: u64) -> Vec<Effect> {
        let Some(receive_state) = self.receive_state else {
            debug!(
                "wt_stream validate invalid actual={:?} stream_id={}",
                self.direction, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream validate invalid".into(),
                source: ErrorSource::Stream,
            }];
        };

        match receive_state {
            StreamReceiveState::Receive if max_size > 0 => {
                self.pending_read_commands.push_back((command_id, max_size));

                if self.pending_read_commands.len() == 1 {
                    return vec![Effect::ReceiveQuicStreamData {
                        max_size,
                        stream_id: self.id,
                    }];
                }

                Vec::new()
            }
            StreamReceiveState::DataRead
            | StreamReceiveState::DataReceived
            | StreamReceiveState::Receive => {
                if receive_state == StreamReceiveState::DataReceived && max_size > 0 {
                    self.receive_state = Some(StreamReceiveState::DataRead);
                }

                vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::StreamData(Bytes::new()),
                }]
            }
            StreamReceiveState::ResetRead => {
                debug!(
                    "wt_stream validate failed actual={receive_state:?} stream_id={}",
                    self.id
                );
                vec![Effect::FailUserCommand {
                    command_id,
                    error_code: self.receive_error_code,
                    reason: "wt_stream validate failed".into(),
                    source: ErrorSource::Stream,
                }]
            }
        }
    }

    pub(super) fn receive_data(&mut self, data: Bytes, stream_ended: bool) -> Vec<Effect> {
        if self.receive_state != Some(StreamReceiveState::Receive) {
            return Vec::new();
        }

        let mut effects = Vec::new();

        if let Some((command_id, _)) = self.pending_read_commands.pop_front() {
            let is_data_delivered = !data.is_empty();

            effects.push(Effect::CompleteUserCommand {
                command_id,
                result: CommandResult::StreamData(data),
            });

            if stream_ended && !is_data_delivered {
                self.receive_state = Some(StreamReceiveState::DataRead);
            }
        }

        if stream_ended {
            if self.receive_state == Some(StreamReceiveState::Receive) {
                self.receive_state = Some(StreamReceiveState::DataReceived);
            }

            while let Some((command_id, _)) = self.pending_read_commands.pop_front() {
                self.receive_state = Some(StreamReceiveState::DataRead);
                effects.push(Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::StreamData(Bytes::new()),
                });
            }
        } else if let Some(&(_, max_size)) = self.pending_read_commands.front() {
            effects.push(Effect::ReceiveQuicStreamData {
                max_size,
                stream_id: self.id,
            });
        }

        effects
    }

    pub(super) fn receive_reset(&mut self, error_code: ErrorCode) -> Vec<Effect> {
        if matches!(
            self.receive_state,
            None | Some(StreamReceiveState::DataRead | StreamReceiveState::ResetRead)
        ) {
            return Vec::new();
        }

        debug!("wt_stream abort stream_id={} err={error_code}", self.id);
        let application_error_code = utils::application_error_code(error_code).map(u64::from);
        self.receive_error_code = application_error_code;
        self.receive_state = Some(StreamReceiveState::ResetRead);

        let mut effects = vec![Effect::EmitStreamEvent {
            event: StreamEvent::ResetReceived {
                error_code: application_error_code,
            },
            stream_id: self.id,
        }];

        while let Some((command_id, _)) = self.pending_read_commands.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: application_error_code,
                reason: "wt_stream abort".into(),
                source: ErrorSource::Stream,
            });
        }

        effects
    }

    pub(super) fn receive_stop_sending(&mut self, error_code: ErrorCode) -> Vec<Effect> {
        if matches!(
            self.send_state,
            None | Some(StreamSendState::DataReceived | StreamSendState::ResetSent)
        ) {
            return Vec::new();
        }

        debug!("wt_stream abort stream_id={} err={error_code}", self.id);
        let application_error_code = utils::application_error_code(error_code).map(u64::from);

        let mut effects = vec![Effect::EmitStreamEvent {
            event: StreamEvent::StopSendingReceived {
                error_code: application_error_code,
            },
            stream_id: self.id,
        }];
        effects.extend(self.send_reset(error_code));

        effects
    }

    pub(super) fn reset(&mut self, command_id: CommandId, error_code: ErrorCode) -> Vec<Effect> {
        let Some(send_state) = self.send_state else {
            debug!(
                "wt_stream validate invalid actual={:?} stream_id={}",
                self.direction, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream validate invalid".into(),
                source: ErrorSource::Stream,
            }];
        };

        let mut effects = Vec::new();

        if !matches!(
            send_state,
            StreamSendState::DataReceived | StreamSendState::ResetSent
        ) {
            debug!(
                "wt_stream abort command_id={command_id} stream_id={} err={error_code}",
                self.id
            );
            let h3_error_code = u32::try_from(error_code)
                .map(utils::h3_error_code)
                .unwrap_or(ERR_WT_APPLICATION_ERROR_FIRST);

            effects.extend(self.send_reset(h3_error_code));
        }

        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn stop(&mut self, command_id: CommandId, error_code: ErrorCode) -> Vec<Effect> {
        let Some(receive_state) = self.receive_state else {
            debug!(
                "wt_stream validate invalid actual={:?} stream_id={}",
                self.direction, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                reason: "wt_stream validate invalid".into(),
                source: ErrorSource::Stream,
            }];
        };

        let mut effects = Vec::new();

        if !matches!(
            receive_state,
            StreamReceiveState::DataRead | StreamReceiveState::ResetRead
        ) {
            debug!(
                "wt_stream abort command_id={command_id} stream_id={} err={error_code}",
                self.id
            );
            let h3_error_code = u32::try_from(error_code)
                .map(utils::h3_error_code)
                .unwrap_or(ERR_WT_APPLICATION_ERROR_FIRST);

            effects.extend(self.send_stop(h3_error_code));
        }

        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn write(
        &mut self,
        command_id: CommandId,
        data: Bytes,
        end_stream: bool,
        available_credit: u64,
    ) -> (Vec<Effect>, u64) {
        let Some(send_state) = self.send_state else {
            debug!(
                "wt_stream validate invalid actual={:?} stream_id={}",
                self.direction, self.id
            );
            return (
                vec![Effect::FailUserCommand {
                    command_id,
                    error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                    reason: "wt_stream validate invalid".into(),
                    source: ErrorSource::Stream,
                }],
                0,
            );
        };

        let is_end_stream_pending = self
            .write_buffer
            .back()
            .is_some_and(|&(_, _, write_end_stream)| write_end_stream);

        if send_state != StreamSendState::Ready || is_end_stream_pending {
            if data.is_empty() && end_stream {
                return (
                    vec![Effect::CompleteUserCommand {
                        command_id,
                        result: CommandResult::None,
                    }],
                    0,
                );
            }

            debug!(
                "wt_stream validate failed actual={send_state:?} stream_id={}",
                self.id
            );
            return (
                vec![Effect::FailUserCommand {
                    command_id,
                    error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                    reason: "wt_stream validate failed".into(),
                    source: ErrorSource::Stream,
                }],
                0,
            );
        }

        let data_length = data.len() as u64;

        if self.write_buffer_size + data_length > self.max_write_buffer_size {
            debug!(
                "wt_stream validate exceeded actual={} limit={} stream_id={}",
                self.write_buffer_size + data_length,
                self.max_write_buffer_size,
                self.id
            );
            return (
                vec![Effect::FailUserCommand {
                    command_id,
                    error_code: Some(ERR_LIB_STREAM_STATE_ERROR),
                    reason: "wt_stream validate exceeded".into(),
                    source: ErrorSource::Stream,
                }],
                0,
            );
        }

        self.write_buffer.push_back((data, command_id, end_stream));
        self.write_buffer_size += data_length;

        self.flush_writes(available_credit)
    }

    fn diagnostics_snapshot(&self) -> StreamDiagnostics {
        StreamDiagnostics {
            created_at: self.created_at,
            direction: self.direction,
            is_peer_initiated: self.is_peer_initiated,
            receive_error_code: self.receive_error_code,
            receive_state: self.receive_state,
            send_error_code: self.send_error_code,
            send_state: self.send_state,
            session_id: self.session_id,
            stream_id: self.id,
        }
    }

    fn send_reset(&mut self, error_code: ErrorCode) -> Vec<Effect> {
        if matches!(
            self.send_state,
            None | Some(StreamSendState::DataReceived | StreamSendState::ResetSent)
        ) {
            return Vec::new();
        }

        let application_error_code = utils::application_error_code(error_code).map(u64::from);

        self.send_error_code = application_error_code;
        self.send_state = Some(StreamSendState::ResetSent);
        self.write_buffer_size = 0;

        let mut effects = vec![Effect::ResetQuicStream {
            error_code,
            stream_id: self.id,
        }];

        if let Some(command_id) = self.pending_write_command_id.take()
            && self
                .write_buffer
                .front()
                .is_none_or(|&(_, write_command_id, _)| write_command_id != command_id)
        {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: application_error_code,
                reason: "wt_stream abort".into(),
                source: ErrorSource::Stream,
            });
        }

        while let Some((_, command_id, _)) = self.write_buffer.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: application_error_code,
                reason: "wt_stream abort".into(),
                source: ErrorSource::Stream,
            });
        }

        effects
    }

    fn send_stop(&mut self, error_code: ErrorCode) -> Vec<Effect> {
        let mut effects = Vec::new();

        match self.receive_state {
            Some(StreamReceiveState::DataReceived) => {}
            Some(StreamReceiveState::Receive) => {
                effects.push(Effect::StopQuicStream {
                    error_code,
                    stream_id: self.id,
                });
            }
            _ => return effects,
        }

        let application_error_code = utils::application_error_code(error_code).map(u64::from);

        self.receive_error_code = application_error_code;
        self.receive_state = Some(StreamReceiveState::ResetRead);

        while let Some((command_id, _)) = self.pending_read_commands.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error_code: application_error_code,
                reason: "wt_stream abort".into(),
                source: ErrorSource::Stream,
            });
        }

        effects
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct StreamParameters {
    pub(super) max_write_buffer_size: u64,
}

#[cfg(test)]
mod tests;

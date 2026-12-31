//! Stream state machine.

use std::cmp;
use std::collections::VecDeque;

use bytes::{Buf, Bytes};
use tracing::debug;

use crate::common::constants::ERR_WT_SESSION_GONE;
use crate::common::types::{
    ApplicationErrorCode, CommandId, H3ErrorCode, SessionId, StreamDirection, StreamId,
    StreamReceiveState, StreamSendState,
};
use crate::protocol::events::{CommandError, CommandResult, Effect};
use crate::protocol::utilities;

#[derive(Clone, Debug)]
pub(crate) struct StreamDiagnostics {
    pub(crate) created_at: f64,
    pub(crate) direction: StreamDirection,
    pub(crate) is_peer_initiated: bool,
    pub(crate) receive_error: Option<CommandError>,
    pub(crate) receive_state: Option<StreamReceiveState>,
    pub(crate) send_error: Option<CommandError>,
    pub(crate) send_state: Option<StreamSendState>,
    pub(crate) session_id: SessionId,
    pub(crate) stream_id: StreamId,
}

#[derive(Clone, Debug)]
pub(crate) enum StreamEvent {
    AllDataCommitted,
    Closed {
        receive_error: Option<CommandError>,
        send_error: Option<CommandError>,
    },
    Opened {
        direction: StreamDirection,
        is_peer_initiated: bool,
        session_id: SessionId,
    },
    ResetReceived {
        error_code: Option<ApplicationErrorCode>,
    },
    StopSendingReceived {
        error_code: Option<ApplicationErrorCode>,
    },
}

#[derive(Debug)]
pub(super) struct Stream {
    created_at: f64,
    direction: StreamDirection,
    id: StreamId,
    is_peer_initiated: bool,
    pending_read_commands: VecDeque<(CommandId, u64)>,
    pending_write_length: Option<usize>,
    receive_error: Option<CommandError>,
    receive_state: Option<StreamReceiveState>,
    send_error: Option<CommandError>,
    send_state: Option<StreamSendState>,
    session_id: SessionId,
    write_buffer: VecDeque<(Bytes, CommandId, bool)>,
}

impl Stream {
    pub(super) fn new(
        id: StreamId,
        session_id: SessionId,
        direction: StreamDirection,
        is_peer_initiated: bool,
        created_at: f64,
    ) -> Self {
        debug!("wt_stream create session_id={session_id} stream_id={id}");
        Self {
            created_at,
            direction,
            id,
            is_peer_initiated,
            pending_read_commands: VecDeque::new(),
            pending_write_length: None,
            receive_error: None,
            receive_state: (direction != StreamDirection::SendOnly)
                .then_some(StreamReceiveState::Receive),
            send_error: None,
            send_state: (direction != StreamDirection::ReceiveOnly)
                .then_some(StreamSendState::Ready),
            session_id,
            write_buffer: VecDeque::new(),
        }
    }

    pub(super) fn abort(&mut self, error_code: H3ErrorCode) -> Vec<Effect> {
        if matches!(
            self.receive_state,
            None | Some(StreamReceiveState::DataRead | StreamReceiveState::ResetRead)
        ) && matches!(
            self.send_state,
            None | Some(StreamSendState::DataReceived | StreamSendState::ResetSent)
        ) {
            return Vec::new();
        }

        let mut effects = self.send_reset(error_code);
        effects.extend(self.send_stop(error_code));

        effects
    }

    pub(super) fn flush_writes(&mut self, available_credit: u64) -> (Vec<Effect>, u64) {
        if self.pending_write_length.is_some() || self.send_state != Some(StreamSendState::Ready) {
            return (Vec::new(), 0);
        }

        let Some((data, command_id, end_stream)) = self.write_buffer.front() else {
            return (Vec::new(), 0);
        };

        if !data.is_empty() && available_credit == 0 {
            return (Vec::new(), 0);
        }

        let pending_write_length = cmp::min(
            data.len(),
            usize::try_from(available_credit).unwrap_or(usize::MAX),
        );

        self.pending_write_length = Some(pending_write_length);

        (
            vec![Effect::SendQuicStreamData {
                command_id: Some(*command_id),
                data: data.slice(..pending_write_length),
                end_stream: *end_stream && pending_write_length == data.len(),
                stream_id: self.id,
            }],
            pending_write_length as u64,
        )
    }

    pub(super) fn get_diagnostics(&self, command_id: CommandId) -> Vec<Effect> {
        let diagnostics = StreamDiagnostics {
            created_at: self.created_at,
            direction: self.direction,
            is_peer_initiated: self.is_peer_initiated,
            receive_error: self.receive_error.clone(),
            receive_state: self.receive_state,
            send_error: self.send_error.clone(),
            send_state: self.send_state,
            session_id: self.session_id,
            stream_id: self.id,
        };

        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::StreamDiagnostics(Box::new(diagnostics)),
        }]
    }

    pub(super) fn handle_closed(&self) -> Vec<Effect> {
        vec![Effect::EmitStreamEvent {
            event: StreamEvent::Closed {
                receive_error: self.receive_error.clone(),
                send_error: self.send_error.clone(),
            },
            stream_id: self.id,
        }]
    }

    pub(super) fn handle_data_acknowledged(&mut self) -> Vec<Effect> {
        if self.send_state != Some(StreamSendState::DataSent) {
            return Vec::new();
        }

        debug!(
            "wt_send_stream close session_id={} stream_id={}",
            self.session_id, self.id
        );
        self.send_state = Some(StreamSendState::DataReceived);

        vec![Effect::EmitStreamEvent {
            event: StreamEvent::AllDataCommitted,
            stream_id: self.id,
        }]
    }

    pub(super) fn handle_data_blocked(&mut self, unsent_length: usize) {
        if let Some(pending_write_length) = self.pending_write_length.take()
            && let Some((data, _, _)) = self.write_buffer.front_mut()
        {
            data.advance(pending_write_length - unsent_length);
        }
    }

    pub(super) fn handle_data_sent(&mut self) -> Vec<Effect> {
        let Some(pending_write_length) = self.pending_write_length.take() else {
            return Vec::new();
        };

        let Some((_, command_id, end_stream)) = self.write_buffer.pop_front_if(|(data, _, _)| {
            data.advance(pending_write_length);
            data.is_empty()
        }) else {
            return Vec::new();
        };

        if end_stream {
            self.send_state = Some(StreamSendState::DataSent);
        }

        vec![Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        }]
    }

    pub(super) fn handle_session_closed(
        &mut self,
        error: &CommandError,
        reason: &'static str,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();

        if self.send_state == Some(StreamSendState::ResetSent) && self.send_error.is_none() {
            effects.extend(self.fail_write_commands(error.clone(), reason));
        }
        if self.receive_state == Some(StreamReceiveState::ResetRead) && self.receive_error.is_none()
        {
            effects.extend(self.fail_read_commands(error.clone(), reason));
        }

        effects
    }

    pub(super) fn is_blocked(&self) -> bool {
        self.send_state == Some(StreamSendState::Ready)
            && self.pending_write_length.is_none()
            && !self.write_buffer.is_empty()
    }

    pub(super) fn is_closed(&self) -> bool {
        let is_receive_terminal = match self.receive_state {
            None | Some(StreamReceiveState::DataRead) => true,
            Some(StreamReceiveState::DataReceived | StreamReceiveState::Receive) => false,
            Some(StreamReceiveState::ResetRead) => self.receive_error.is_some(),
        };
        let is_send_terminal = match self.send_state {
            None | Some(StreamSendState::DataReceived) => true,
            Some(StreamSendState::DataSent | StreamSendState::Ready) => false,
            Some(StreamSendState::ResetSent) => self.send_error.is_some(),
        };

        is_receive_terminal && is_send_terminal
    }

    pub(super) fn read(&mut self, command_id: CommandId, max_size: u64) -> Vec<Effect> {
        let Some(receive_state) = self.receive_state else {
            debug!(
                "wt_stream validate invalid actual={:?} command_id={command_id} expected=Bidirectional|ReceiveOnly session_id={} stream_id={}",
                self.direction, self.session_id, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error: CommandError::Invalid,
                reason: "wt_stream validate invalid".into(),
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
                let Some(error) = self.receive_error.clone() else {
                    self.pending_read_commands.push_back((command_id, max_size));
                    return Vec::new();
                };

                debug!(
                    "wt_receive_stream validate failed actual={receive_state:?} command_id={command_id} expected=DataRead|DataReceived|Receive session_id={} stream_id={}",
                    self.session_id, self.id
                );
                vec![Effect::FailUserCommand {
                    command_id,
                    error,
                    reason: "wt_receive_stream validate failed".into(),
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
            debug!(
                "wt_receive_stream close session_id={} stream_id={}",
                self.session_id, self.id
            );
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
        } else {
            effects.push(Effect::ReceiveQuicResetStream { stream_id: self.id });
        }

        effects
    }

    pub(super) fn receive_reset(&mut self, error_code: H3ErrorCode) -> Vec<Effect> {
        if matches!(
            self.receive_state,
            None | Some(StreamReceiveState::DataRead | StreamReceiveState::ResetRead)
        ) {
            return Vec::new();
        }

        debug!(
            "wt_receive_stream abort actual={error_code:#x} session_id={} stream_id={}",
            self.session_id, self.id
        );
        let application_error_code = utilities::application_error_code(error_code);
        self.receive_state = Some(StreamReceiveState::ResetRead);

        let mut effects = vec![Effect::EmitStreamEvent {
            event: StreamEvent::ResetReceived {
                error_code: application_error_code,
            },
            stream_id: self.id,
        }];

        if error_code != ERR_WT_SESSION_GONE {
            effects.extend(self.fail_read_commands(
                CommandError::StreamTerminated {
                    error_code: application_error_code,
                },
                "wt_receive_stream abort",
            ));
        }

        effects
    }

    pub(super) fn receive_stop_sending(&mut self, error_code: H3ErrorCode) -> Vec<Effect> {
        if matches!(
            self.send_state,
            None | Some(StreamSendState::DataReceived | StreamSendState::ResetSent)
        ) {
            return Vec::new();
        }

        let application_error_code = utilities::application_error_code(error_code);

        let mut effects = vec![Effect::EmitStreamEvent {
            event: StreamEvent::StopSendingReceived {
                error_code: application_error_code,
            },
            stream_id: self.id,
        }];
        effects.extend(self.send_reset(error_code));

        effects
    }

    pub(super) fn reset(
        &mut self,
        command_id: CommandId,
        error_code: ApplicationErrorCode,
    ) -> Vec<Effect> {
        let Some(send_state) = self.send_state else {
            debug!(
                "wt_stream validate invalid actual={:?} command_id={command_id} expected=Bidirectional|SendOnly session_id={} stream_id={}",
                self.direction, self.session_id, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error: CommandError::Invalid,
                reason: "wt_stream validate invalid".into(),
            }];
        };

        let mut effects = Vec::new();

        if !matches!(
            send_state,
            StreamSendState::DataReceived | StreamSendState::ResetSent
        ) {
            effects.extend(self.send_reset(utilities::h3_error_code(error_code)));
        }

        effects.push(Effect::CompleteUserCommand {
            command_id,
            result: CommandResult::None,
        });

        effects
    }

    pub(super) fn stop(
        &mut self,
        command_id: CommandId,
        error_code: ApplicationErrorCode,
    ) -> Vec<Effect> {
        let Some(receive_state) = self.receive_state else {
            debug!(
                "wt_stream validate invalid actual={:?} command_id={command_id} expected=Bidirectional|ReceiveOnly session_id={} stream_id={}",
                self.direction, self.session_id, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error: CommandError::Invalid,
                reason: "wt_stream validate invalid".into(),
            }];
        };

        let mut effects = Vec::new();

        if !matches!(
            receive_state,
            StreamReceiveState::DataRead | StreamReceiveState::ResetRead
        ) {
            effects.extend(self.send_stop(utilities::h3_error_code(error_code)));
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
    ) -> Vec<Effect> {
        let Some(send_state) = self.send_state else {
            debug!(
                "wt_stream validate invalid actual={:?} command_id={command_id} expected=Bidirectional|SendOnly session_id={} stream_id={}",
                self.direction, self.session_id, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error: CommandError::Invalid,
                reason: "wt_stream validate invalid".into(),
            }];
        };

        let is_end_stream_pending = self
            .write_buffer
            .back()
            .is_some_and(|&(_, _, write_end_stream)| write_end_stream);

        if send_state != StreamSendState::Ready || is_end_stream_pending {
            if data.is_empty() && end_stream {
                return vec![Effect::CompleteUserCommand {
                    command_id,
                    result: CommandResult::None,
                }];
            }

            if send_state == StreamSendState::ResetSent && self.send_error.is_none() {
                self.write_buffer
                    .push_back((Bytes::new(), command_id, end_stream));
                return Vec::new();
            }

            debug!(
                "wt_send_stream validate failed actual={send_state:?} command_id={command_id} session_id={} stream_id={}",
                self.session_id, self.id
            );
            return vec![Effect::FailUserCommand {
                command_id,
                error: self
                    .send_error
                    .clone()
                    .unwrap_or(CommandError::StreamTerminated { error_code: None }),
                reason: "wt_send_stream validate failed".into(),
            }];
        }

        self.write_buffer.push_back((data, command_id, end_stream));

        Vec::new()
    }

    fn fail_read_commands(&mut self, error: CommandError, reason: &'static str) -> Vec<Effect> {
        let mut effects = Vec::new();

        while let Some((command_id, _)) = self.pending_read_commands.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error: error.clone(),
                reason: reason.into(),
            });
        }
        self.receive_error = Some(error);

        effects
    }

    fn fail_write_commands(&mut self, error: CommandError, reason: &'static str) -> Vec<Effect> {
        let mut effects = Vec::new();

        while let Some((_, command_id, _)) = self.write_buffer.pop_front() {
            effects.push(Effect::FailUserCommand {
                command_id,
                error: error.clone(),
                reason: reason.into(),
            });
        }
        self.send_error = Some(error);

        effects
    }

    fn send_reset(&mut self, error_code: H3ErrorCode) -> Vec<Effect> {
        if matches!(
            self.send_state,
            None | Some(StreamSendState::DataReceived | StreamSendState::ResetSent)
        ) {
            return Vec::new();
        }

        debug!(
            "wt_send_stream abort actual={error_code:#x} session_id={} stream_id={}",
            self.session_id, self.id
        );
        self.pending_write_length = None;
        self.send_state = Some(StreamSendState::ResetSent);

        let mut effects = vec![Effect::ResetQuicStream {
            error_code,
            stream_id: self.id,
        }];

        if error_code != ERR_WT_SESSION_GONE {
            effects.extend(self.fail_write_commands(
                CommandError::StreamTerminated {
                    error_code: utilities::application_error_code(error_code),
                },
                "wt_send_stream abort",
            ));
        }

        effects
    }

    fn send_stop(&mut self, error_code: H3ErrorCode) -> Vec<Effect> {
        let mut effects = Vec::new();

        match self.receive_state {
            Some(StreamReceiveState::DataReceived) => {}
            Some(StreamReceiveState::Receive) => {
                debug!(
                    "wt_receive_stream abort actual={error_code:#x} session_id={} stream_id={}",
                    self.session_id, self.id
                );
                effects.push(Effect::StopQuicStream {
                    error_code,
                    stream_id: self.id,
                });
            }
            _ => return effects,
        }

        self.receive_state = Some(StreamReceiveState::ResetRead);

        if error_code != ERR_WT_SESSION_GONE {
            effects.extend(self.fail_read_commands(
                CommandError::StreamTerminated {
                    error_code: utilities::application_error_code(error_code),
                },
                "wt_receive_stream abort",
            ));
        }

        effects
    }
}

#[cfg(test)]
mod tests;

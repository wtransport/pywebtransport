//! QUIC connection coordinator.

use std::borrow::Cow;
use std::cmp;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use quinn_proto::{
    Connection as QuicConnection, ConnectionError as QuicConnectionError,
    ConnectionEvent as QuicConnectionEvent, Dir as QuicDir, EndpointEvent as QuicEndpointEvent,
    Event as QuicEvent, ReadError as QuicReadError, SendDatagramError as QuicSendDatagramError,
    StreamEvent as QuicStreamEvent, StreamId as QuicStreamId, Transmit as QuicTransmit,
    VarInt as QuicVarInt, WriteError as QuicWriteError,
};
use rustc_hash::FxHashMap;
use tracing::debug;

use crate::common::constants::{
    ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_INTERNAL_ERROR, UDP_IPV4_PAYLOAD_SIZE_LIMIT,
};
use crate::common::types::{ErrorCode, ErrorSource};
use crate::protocol::engine::WebTransportEngine;
use crate::protocol::events::{Effect, ProtocolEvent, RequestResult};

pub(super) struct TransportConnection {
    connection: QuicConnection,
    early_event_ttl: Duration,
    engine: WebTransportEngine,
    next_early_event_prune_time: Instant,
    pending_effects: VecDeque<Effect>,
    pending_receives: FxHashMap<QuicStreamId, u64>,
    send_buffers: FxHashMap<QuicStreamId, SendBuffer>,
}

impl TransportConnection {
    pub(super) fn new(
        connection: QuicConnection,
        engine: WebTransportEngine,
        early_event_ttl: Duration,
        now_instant: Instant,
    ) -> Self {
        Self {
            connection,
            early_event_ttl,
            engine,
            next_early_event_prune_time: now_instant + early_event_ttl,
            pending_effects: VecDeque::new(),
            pending_receives: FxHashMap::default(),
            send_buffers: FxHashMap::default(),
        }
    }

    pub(super) fn handle_protocol_event(
        &mut self,
        event: ProtocolEvent,
        now: f64,
        now_instant: Instant,
    ) {
        self.dispatch_protocol_event(event, now, now_instant);

        self.process_quic_events(now, now_instant);
    }

    pub(super) fn handle_quic_connection_event(
        &mut self,
        event: QuicConnectionEvent,
        now: f64,
        now_instant: Instant,
    ) {
        self.connection.handle_event(event);

        self.process_quic_events(now, now_instant);
    }

    pub(super) fn handle_timeout(&mut self, now: f64, now_instant: Instant) {
        if now_instant >= self.next_early_event_prune_time {
            self.dispatch_protocol_event(ProtocolEvent::InternalPruneEarlyEvents, now, now_instant);

            self.next_early_event_prune_time = now_instant + self.early_event_ttl;
        }

        self.connection.handle_timeout(now_instant);

        self.process_quic_events(now, now_instant);
    }

    pub(super) fn poll_effect(&mut self) -> Option<Effect> {
        self.pending_effects.pop_front()
    }

    pub(super) fn poll_endpoint_events(&mut self) -> Option<QuicEndpointEvent> {
        self.connection.poll_endpoint_events()
    }

    pub(super) fn poll_timeout(&mut self) -> Instant {
        self.connection
            .poll_timeout()
            .map_or(self.next_early_event_prune_time, |timeout| {
                timeout.min(self.next_early_event_prune_time)
            })
    }

    pub(super) fn poll_transmit(
        &mut self,
        workspace: &mut Vec<u8>,
        max_datagrams: usize,
        now_instant: Instant,
    ) -> Option<QuicTransmit> {
        let limit = usize::try_from(UDP_IPV4_PAYLOAD_SIZE_LIMIT).unwrap_or(usize::MAX);
        let max_datagrams = cmp::min(
            max_datagrams,
            limit / usize::from(self.connection.current_mtu()),
        );

        self.connection
            .poll_transmit(now_instant, max_datagrams, workspace)
    }

    fn dispatch_effects(&mut self, initial_effects: Vec<Effect>, now: f64, now_instant: Instant) {
        let mut event_queue = VecDeque::new();
        self.process_effects(initial_effects, &mut event_queue, now_instant);

        while let Some(event) = event_queue.pop_front() {
            let effects = self.engine.handle_event(event, now);
            self.process_effects(effects, &mut event_queue, now_instant);
        }
    }

    fn dispatch_protocol_event(&mut self, event: ProtocolEvent, now: f64, now_instant: Instant) {
        let effects = self.engine.handle_event(event, now);

        self.dispatch_effects(effects, now, now_instant);
    }

    fn flush_stream(&mut self, stream_id: QuicStreamId) -> Option<ProtocolEvent> {
        let buffer = self.send_buffers.get_mut(&stream_id)?;
        let mut stream = self.connection.send_stream(stream_id);

        while let Some(chunk) = buffer.chunks.front_mut() {
            match stream.write(chunk) {
                Ok(written) if written == chunk.len() => {
                    buffer.chunks.pop_front();
                }
                Ok(written) => {
                    chunk.advance(written);
                }
                Err(QuicWriteError::Blocked) => {
                    return None;
                }
                Err(QuicWriteError::Stopped(_) | QuicWriteError::ClosedStream) => {
                    self.send_buffers.remove(&stream_id);
                    return None;
                }
            }
        }

        if buffer.end_stream {
            stream.finish().ok();
        }
        self.send_buffers.remove(&stream_id);

        Some(ProtocolEvent::QuicStreamDataSent {
            stream_id: u64::from(stream_id),
        })
    }

    fn process_effects(
        &mut self,
        effects: Vec<Effect>,
        event_queue: &mut VecDeque<ProtocolEvent>,
        now_instant: Instant,
    ) {
        for effect in effects {
            match effect {
                Effect::CloseQuicConnection { error_code, reason } => {
                    if self.connection.is_closed() {
                        continue;
                    }

                    self.connection.close(
                        now_instant,
                        QuicVarInt::try_from(error_code).unwrap_or(QuicVarInt::from(0u32)),
                        match &reason {
                            Some(Cow::Borrowed(reason)) => Bytes::from_static(reason.as_bytes()),
                            Some(Cow::Owned(reason)) => Bytes::from(reason.clone()),
                            None => Bytes::new(),
                        },
                    );

                    event_queue.push_back(ProtocolEvent::QuicConnectionClosed {
                        error_code,
                        reason: reason.unwrap_or_default(),
                    });
                }
                Effect::CreateQuicStream {
                    request_id,
                    session_id,
                    is_unidirectional,
                } => {
                    let direction = if is_unidirectional {
                        QuicDir::Uni
                    } else {
                        QuicDir::Bi
                    };

                    if let Some(stream_id) = self.connection.streams().open(direction) {
                        event_queue.push_back(ProtocolEvent::QuicStreamCreated {
                            request_id,
                            stream_id: u64::from(stream_id),
                            session_id,
                            is_unidirectional,
                        });
                    } else {
                        event_queue.push_back(ProtocolEvent::QuicStreamBlocked {
                            request_id,
                            session_id,
                            is_unidirectional,
                        });
                    }
                }
                Effect::GetQuicMaxDatagramSize {
                    request_id,
                    header_length,
                } => {
                    let Some(max_size) = self.connection.datagrams().max_size() else {
                        debug!("quic_datagram resolve failed request_id={request_id}");
                        self.pending_effects.push_back(Effect::FailUserRequest {
                            request_id,
                            source: ErrorSource::Datagram,
                            error_code: None,
                            reason: "quic_datagram resolve failed".into(),
                        });
                        continue;
                    };

                    let Some(max_datagram_size) = max_size.checked_sub(header_length) else {
                        debug!(
                            "quic_datagram resolve exceeded actual={header_length} limit={max_size} request_id={request_id}"
                        );
                        self.pending_effects.push_back(Effect::FailUserRequest {
                            request_id,
                            source: ErrorSource::Datagram,
                            error_code: None,
                            reason: "quic_datagram resolve exceeded".into(),
                        });
                        continue;
                    };

                    self.pending_effects.push_back(Effect::CompleteUserRequest {
                        request_id,
                        result: RequestResult::MaxDatagramSize(max_datagram_size as u64),
                    });
                }
                Effect::GetTlsKeyingMaterial {
                    request_id,
                    label,
                    context,
                    length,
                } => {
                    let mut buffer = vec![0u8; length as usize];
                    match self.connection.crypto_session().export_keying_material(
                        &mut buffer,
                        label.as_bytes(),
                        &context,
                    ) {
                        Ok(()) => {
                            self.pending_effects.push_back(Effect::CompleteUserRequest {
                                request_id,
                                result: RequestResult::KeyingMaterial(Bytes::from(buffer)),
                            });
                        }
                        Err(e) => {
                            debug!("tls_keying_material resolve failed err={e:?}");
                            self.pending_effects.push_back(Effect::FailUserRequest {
                                request_id,
                                source: ErrorSource::Session,
                                error_code: Some(ERR_LIB_INTERNAL_ERROR),
                                reason: "tls_keying_material resolve failed".into(),
                            });
                        }
                    }
                }
                Effect::ReceiveQuicStreamData {
                    stream_id,
                    max_size,
                } => {
                    let Ok(stream_id) = QuicVarInt::try_from(stream_id) else {
                        continue;
                    };

                    let stream_id = QuicStreamId::from(stream_id);
                    self.pending_receives.insert(stream_id, max_size);

                    if let Some(event) = self.receive_stream_data(stream_id) {
                        event_queue.push_back(event);
                    }
                }
                Effect::ResetQuicStream {
                    stream_id,
                    error_code,
                } => {
                    let Ok(stream_id) = QuicVarInt::try_from(stream_id) else {
                        continue;
                    };

                    let stream_id = QuicStreamId::from(stream_id);
                    let error_code =
                        QuicVarInt::try_from(error_code).unwrap_or(QuicVarInt::from(0u32));
                    let mut stream = self.connection.send_stream(stream_id);

                    stream.reset(error_code).ok();

                    self.send_buffers.remove(&stream_id);
                }
                Effect::SendQuicStreamData {
                    stream_id,
                    data,
                    end_stream,
                } => {
                    let Ok(stream_id) = QuicVarInt::try_from(stream_id) else {
                        continue;
                    };

                    let stream_id = QuicStreamId::from(stream_id);
                    let buffer = self.send_buffers.entry(stream_id).or_default();

                    if !data.is_empty() {
                        buffer.chunks.push_back(data);
                    }

                    if end_stream {
                        buffer.end_stream = true;
                    }

                    if let Some(event) = self.flush_stream(stream_id) {
                        event_queue.push_back(event);
                    }
                }
                Effect::SendQuicDatagram {
                    request_id,
                    header,
                    payload,
                } => {
                    let mut buffer = BytesMut::with_capacity(header.len() + payload.len());
                    buffer.put(header);
                    buffer.put(payload);
                    match self.connection.datagrams().send(buffer.freeze(), false) {
                        Ok(()) => {
                            self.pending_effects.push_back(Effect::CompleteUserRequest {
                                request_id,
                                result: RequestResult::None,
                            });
                        }
                        Err(e) => {
                            let reason = match e {
                                QuicSendDatagramError::Blocked(_) => {
                                    debug!(
                                        "quic_datagram send exhausted request_id={request_id} err={e:?}"
                                    );
                                    "quic_datagram send exhausted"
                                }
                                QuicSendDatagramError::Disabled
                                | QuicSendDatagramError::UnsupportedByPeer => {
                                    debug!(
                                        "quic_datagram send failed request_id={request_id} err={e:?}"
                                    );
                                    "quic_datagram send failed"
                                }
                                QuicSendDatagramError::TooLarge => {
                                    debug!(
                                        "quic_datagram send exceeded request_id={request_id} err={e:?}"
                                    );
                                    "quic_datagram send exceeded"
                                }
                            };

                            self.pending_effects.push_back(Effect::FailUserRequest {
                                request_id,
                                source: ErrorSource::Datagram,
                                error_code: None,
                                reason: reason.into(),
                            });
                        }
                    }
                }
                Effect::StopQuicStream {
                    stream_id,
                    error_code,
                } => {
                    let Ok(stream_id) = QuicVarInt::try_from(stream_id) else {
                        continue;
                    };

                    let stream_id = QuicStreamId::from(stream_id);
                    let error_code =
                        QuicVarInt::try_from(error_code).unwrap_or(QuicVarInt::from(0u32));
                    self.pending_receives.remove(&stream_id);
                    self.connection.recv_stream(stream_id).stop(error_code).ok();
                }
                effect => {
                    self.pending_effects.push_back(effect);
                }
            }
        }
    }

    fn process_quic_events(&mut self, now: f64, now_instant: Instant) {
        while let Some(event) = self.connection.poll() {
            match event {
                QuicEvent::Connected => {
                    self.dispatch_protocol_event(
                        ProtocolEvent::QuicConnectionEstablished,
                        now,
                        now_instant,
                    );
                }
                QuicEvent::ConnectionLost { reason } => {
                    let error_code: ErrorCode = match &reason {
                        QuicConnectionError::ApplicationClosed(e) => u64::from(e.error_code),
                        QuicConnectionError::CidsExhausted
                        | QuicConnectionError::LocallyClosed
                        | QuicConnectionError::Reset
                        | QuicConnectionError::TimedOut
                        | QuicConnectionError::VersionMismatch => ERR_LIB_CONNECTION_STATE_ERROR,
                        QuicConnectionError::ConnectionClosed(e) => u64::from(e.error_code),
                        QuicConnectionError::TransportError(e) => u64::from(e.code),
                    };

                    self.dispatch_protocol_event(
                        ProtocolEvent::QuicConnectionClosed {
                            error_code,
                            reason: reason.to_string().into(),
                        },
                        now,
                        now_instant,
                    );
                }
                QuicEvent::DatagramReceived => {
                    self.receive_datagrams(now, now_instant);
                }
                QuicEvent::Stream(QuicStreamEvent::Available { dir: direction }) => {
                    self.dispatch_protocol_event(
                        ProtocolEvent::QuicMaxStreamsReceived {
                            is_unidirectional: direction == QuicDir::Uni,
                        },
                        now,
                        now_instant,
                    );
                }
                QuicEvent::Stream(QuicStreamEvent::Finished { id: stream_id }) => {
                    self.dispatch_protocol_event(
                        ProtocolEvent::QuicStreamDataAcknowledged {
                            stream_id: u64::from(stream_id),
                        },
                        now,
                        now_instant,
                    );
                }
                QuicEvent::Stream(QuicStreamEvent::Opened { dir: direction }) => {
                    while let Some(stream_id) = self.connection.streams().accept(direction) {
                        self.dispatch_protocol_event(
                            ProtocolEvent::QuicStreamReceived {
                                stream_id: u64::from(stream_id),
                            },
                            now,
                            now_instant,
                        );
                    }
                }
                QuicEvent::Stream(QuicStreamEvent::Readable { id: stream_id }) => {
                    if let Some(event) = self.receive_stream_data(stream_id) {
                        self.dispatch_protocol_event(event, now, now_instant);
                    }
                }
                QuicEvent::Stream(QuicStreamEvent::Stopped {
                    id: stream_id,
                    error_code,
                }) => {
                    self.send_buffers.remove(&stream_id);
                    self.dispatch_protocol_event(
                        ProtocolEvent::QuicStopSendingReceived {
                            stream_id: u64::from(stream_id),
                            error_code: error_code.into_inner(),
                        },
                        now,
                        now_instant,
                    );
                }
                QuicEvent::Stream(QuicStreamEvent::Writable { id: stream_id }) => {
                    if let Some(event) = self.flush_stream(stream_id) {
                        self.dispatch_protocol_event(event, now, now_instant);
                    }
                }
                _ => {}
            }
        }
    }

    fn receive_datagrams(&mut self, now: f64, now_instant: Instant) {
        let mut datagrams = Vec::new();

        while let Some(datagram) = self.connection.datagrams().recv() {
            datagrams.push(datagram);
        }

        for data in datagrams {
            self.dispatch_protocol_event(
                ProtocolEvent::QuicDatagramReceived { data },
                now,
                now_instant,
            );
        }
    }

    fn receive_stream_data(&mut self, stream_id: QuicStreamId) -> Option<ProtocolEvent> {
        let max_size =
            usize::try_from(*self.pending_receives.get(&stream_id)?).unwrap_or(usize::MAX);

        let mut chunks = Vec::new();
        let mut data_length = 0;
        let mut stream_ended = false;
        let mut reset_error_code = None;

        let mut stream = self.connection.recv_stream(stream_id);
        let Ok(mut chunks_reader) = stream.read(true) else {
            self.pending_receives.remove(&stream_id);
            return None;
        };

        while data_length < max_size {
            match chunks_reader.next(max_size - data_length) {
                Ok(Some(chunk)) => {
                    data_length += chunk.bytes.len();
                    chunks.push(chunk.bytes);
                }
                Ok(None) => {
                    stream_ended = true;
                    break;
                }
                Err(QuicReadError::Reset(error_code)) => {
                    reset_error_code = Some(error_code.into_inner());
                    break;
                }
                Err(QuicReadError::Blocked) => {
                    break;
                }
            }
        }

        let _transmit = chunks_reader.finalize();

        if let Some(error_code) = reset_error_code {
            self.pending_receives.remove(&stream_id);

            return Some(ProtocolEvent::QuicResetStreamReceived {
                stream_id: u64::from(stream_id),
                error_code,
            });
        }

        if data_length == 0 && !stream_ended {
            return None;
        }

        self.pending_receives.remove(&stream_id);

        let data = if chunks.len() == 1 {
            chunks.pop().unwrap_or_default()
        } else {
            let mut buffer = BytesMut::with_capacity(data_length);
            for chunk in chunks {
                buffer.put(chunk);
            }
            buffer.freeze()
        };

        Some(ProtocolEvent::QuicStreamDataReceived {
            stream_id: u64::from(stream_id),
            data,
            stream_ended,
        })
    }
}

#[derive(Default)]
struct SendBuffer {
    chunks: VecDeque<Bytes>,
    end_stream: bool,
}

#[cfg(test)]
mod tests;

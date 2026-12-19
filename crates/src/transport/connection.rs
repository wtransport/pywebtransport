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
    Side as QuicSide, StreamEvent as QuicStreamEvent, StreamId as QuicStreamId,
    Transmit as QuicTransmit, VarInt as QuicVarInt, WriteError as QuicWriteError,
};
use rustc_hash::FxHashMap;
use rustls::pki_types::CertificateDer;
use tracing::debug;

use crate::common::constants::{
    ERR_LIB_CONNECTION_STATE_ERROR, ERR_LIB_INTERNAL_ERROR, QUIC_STREAM_DIRECTION_MASK,
    QUIC_STREAM_INITIATOR_MASK, QUIC_STREAM_TYPE_COUNT, UDP_IPV4_PAYLOAD_SIZE_LIMIT,
};
use crate::common::types::{ErrorCode, ErrorSource, StreamId};
use crate::protocol::engine::WebTransportEngine;
use crate::protocol::events::{CommandResult, Effect, ProtocolEvent};

pub(super) struct TransportConnection {
    connection: QuicConnection,
    early_event_prune: Option<(Instant, Duration)>,
    engine: WebTransportEngine,
    pending_close: Option<(Instant, Effect)>,
    pending_effects: VecDeque<Effect>,
    pending_receives: FxHashMap<QuicStreamId, u64>,
    send_buffers: FxHashMap<QuicStreamId, SendBuffer>,
}

impl TransportConnection {
    pub(super) fn new(
        connection: QuicConnection,
        engine: WebTransportEngine,
        early_event_ttl: Option<Duration>,
        now_instant: Instant,
    ) -> Self {
        Self {
            connection,
            early_event_prune: early_event_ttl
                .map(|early_event_ttl| (now_instant + early_event_ttl, early_event_ttl)),
            engine,
            pending_close: None,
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
        let effects = self.engine.handle_event(event, now);
        self.dispatch_effects(effects, now, now_instant);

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
        if let Some((prune_time, early_event_ttl)) = self.early_event_prune
            && now_instant >= prune_time
        {
            let effects = self
                .engine
                .handle_event(ProtocolEvent::InternalPruneEarlyEvents, now);
            self.dispatch_effects(effects, now, now_instant);

            self.early_event_prune = Some((now_instant + early_event_ttl, early_event_ttl));
        }

        if let Some((_, effect)) = self
            .pending_close
            .take_if(|(close_time, _)| now_instant >= *close_time)
        {
            self.dispatch_effects(vec![effect], now, now_instant);
        }

        self.connection.handle_timeout(now_instant);

        self.process_quic_events(now, now_instant);
    }

    pub(super) fn is_closed(&self) -> bool {
        self.connection.is_closed()
    }

    pub(super) fn is_handshaking(&self) -> bool {
        self.connection.is_handshaking()
    }

    pub(super) fn poll_effect(&mut self) -> Option<Effect> {
        self.pending_effects.pop_front()
    }

    pub(super) fn poll_endpoint_events(&mut self) -> Option<QuicEndpointEvent> {
        self.connection.poll_endpoint_events()
    }

    pub(super) fn poll_timeout(&mut self) -> Option<Instant> {
        let close_time = self
            .pending_close
            .as_ref()
            .map(|(close_time, _)| *close_time);
        let prune_time = self.early_event_prune.map(|(prune_time, _)| prune_time);

        self.connection
            .poll_timeout()
            .into_iter()
            .chain(close_time)
            .chain(prune_time)
            .min()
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

    fn flush_stream(&mut self, stream_id: QuicStreamId) -> Option<ProtocolEvent> {
        let buffer = self.send_buffers.get_mut(&stream_id)?;
        let mut stream = self.connection.send_stream(stream_id);

        while let Some(chunk) = buffer.chunks.front_mut() {
            match stream.write(chunk) {
                Err(QuicWriteError::Blocked) => {
                    return None;
                }
                Err(QuicWriteError::ClosedStream | QuicWriteError::Stopped(_)) => {
                    self.send_buffers.remove(&stream_id);
                    return None;
                }
                Ok(written) if written == chunk.len() => {
                    buffer.chunks.pop_front();
                }
                Ok(written) => {
                    chunk.advance(written);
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
                Effect::CloseQuicConnection {
                    error_code,
                    reason,
                    timeout,
                } => {
                    if self.connection.is_closed() {
                        continue;
                    }

                    if let Some(timeout) = timeout {
                        self.pending_close = Some((
                            now_instant + Duration::from_secs_f64(timeout),
                            Effect::CloseQuicConnection {
                                error_code,
                                reason,
                                timeout: None,
                            },
                        ));
                        continue;
                    }

                    self.pending_close = None;
                    self.connection.close(
                        now_instant,
                        QuicVarInt::try_from(error_code).unwrap_or(QuicVarInt::from(0u32)),
                        match &reason {
                            None => Bytes::new(),
                            Some(Cow::Borrowed(reason)) => Bytes::from_static(reason.as_bytes()),
                            Some(Cow::Owned(reason)) => Bytes::from(reason.clone()),
                        },
                    );

                    event_queue.push_back(ProtocolEvent::QuicConnectionClosed {
                        error_code,
                        reason: reason.unwrap_or_default(),
                    });
                }
                Effect::CreateQuicStream {
                    command_id,
                    is_unidirectional,
                    session_id,
                } => {
                    let direction = if is_unidirectional {
                        QuicDir::Uni
                    } else {
                        QuicDir::Bi
                    };

                    if let Some(stream_id) = self.connection.streams().open(direction) {
                        event_queue.push_back(ProtocolEvent::QuicStreamCreated {
                            command_id,
                            is_unidirectional,
                            session_id,
                            stream_id: u64::from(stream_id),
                        });
                    } else {
                        event_queue.push_back(ProtocolEvent::QuicStreamBlocked {
                            command_id,
                            is_unidirectional,
                            session_id,
                        });
                    }
                }
                Effect::GetQuicMaxDatagramSize {
                    command_id,
                    header_length,
                } => {
                    let Some(max_size) = self.connection.datagrams().max_size() else {
                        debug!("quic_datagram resolve failed command_id={command_id}");
                        self.pending_effects.push_back(Effect::FailUserCommand {
                            command_id,
                            error_code: None,
                            reason: "quic_datagram resolve failed".into(),
                            source: ErrorSource::Datagram,
                        });
                        continue;
                    };

                    let Some(max_datagram_size) = max_size.checked_sub(header_length) else {
                        debug!(
                            "quic_datagram resolve exceeded actual={header_length} command_id={command_id} limit={max_size}"
                        );
                        self.pending_effects.push_back(Effect::FailUserCommand {
                            command_id,
                            error_code: None,
                            reason: "quic_datagram resolve exceeded".into(),
                            source: ErrorSource::Datagram,
                        });
                        continue;
                    };

                    self.pending_effects.push_back(Effect::CompleteUserCommand {
                        command_id,
                        result: CommandResult::MaxDatagramSize(max_datagram_size as u64),
                    });
                }
                Effect::GetTlsKeyingMaterial {
                    command_id,
                    context,
                    label,
                    length,
                } => {
                    let mut buffer = vec![0u8; length as usize];
                    match self.connection.crypto_session().export_keying_material(
                        &mut buffer,
                        label.as_bytes(),
                        &context,
                    ) {
                        Err(e) => {
                            debug!("tls_keying_material resolve failed err={e:?}");
                            self.pending_effects.push_back(Effect::FailUserCommand {
                                command_id,
                                error_code: Some(ERR_LIB_INTERNAL_ERROR),
                                reason: "tls_keying_material resolve failed".into(),
                                source: ErrorSource::Session,
                            });
                        }
                        Ok(()) => {
                            self.pending_effects.push_back(Effect::CompleteUserCommand {
                                command_id,
                                result: CommandResult::KeyingMaterial(Bytes::from(buffer)),
                            });
                        }
                    }
                }
                Effect::GetTlsPeerCertificates { command_id } => {
                    let peer_certificates = self
                        .connection
                        .crypto_session()
                        .peer_identity()
                        .and_then(|peer_identity| {
                            peer_identity
                                .downcast::<Vec<CertificateDer<'static>>>()
                                .ok()
                        })
                        .map(|peer_certificates| {
                            peer_certificates
                                .iter()
                                .map(|certificate| Bytes::copy_from_slice(certificate))
                                .collect()
                        })
                        .unwrap_or_default();

                    self.pending_effects.push_back(Effect::CompleteUserCommand {
                        command_id,
                        result: CommandResult::PeerCertificates(peer_certificates),
                    });
                }
                Effect::ReceiveQuicStopSending { stream_id } => {
                    if let Ok(Some(error_code)) = self
                        .connection
                        .send_stream(quic_stream_id(stream_id))
                        .stopped()
                    {
                        event_queue.push_back(ProtocolEvent::QuicStopSendingReceived {
                            error_code: error_code.into_inner(),
                            stream_id,
                        });
                    }
                }
                Effect::ReceiveQuicStreamData {
                    max_size,
                    stream_id,
                } => {
                    let stream_id = quic_stream_id(stream_id);
                    self.pending_receives.insert(stream_id, max_size);

                    if let Some(event) = self.receive_stream_data(stream_id) {
                        event_queue.push_back(event);
                    }
                }
                Effect::ResetQuicStream {
                    error_code,
                    stream_id,
                } => {
                    let stream_id = quic_stream_id(stream_id);
                    let error_code =
                        QuicVarInt::try_from(error_code).unwrap_or(QuicVarInt::from(0u32));
                    let mut stream = self.connection.send_stream(stream_id);

                    stream.reset(error_code).ok();

                    self.send_buffers.remove(&stream_id);
                }
                Effect::SendQuicDatagram {
                    command_id,
                    header,
                    payload,
                } => {
                    let mut buffer = BytesMut::with_capacity(header.len() + payload.len());
                    buffer.put(header);
                    buffer.put(payload);
                    match self.connection.datagrams().send(buffer.freeze(), false) {
                        Err(e) => {
                            let reason = match e {
                                QuicSendDatagramError::Blocked(_) => {
                                    debug!(
                                        "quic_datagram send exhausted command_id={command_id} err={e:?}"
                                    );
                                    "quic_datagram send exhausted"
                                }
                                QuicSendDatagramError::Disabled
                                | QuicSendDatagramError::UnsupportedByPeer => {
                                    debug!(
                                        "quic_datagram send failed command_id={command_id} err={e:?}"
                                    );
                                    "quic_datagram send failed"
                                }
                                QuicSendDatagramError::TooLarge => {
                                    debug!(
                                        "quic_datagram send exceeded command_id={command_id} err={e:?}"
                                    );
                                    "quic_datagram send exceeded"
                                }
                            };

                            self.pending_effects.push_back(Effect::FailUserCommand {
                                command_id,
                                error_code: None,
                                reason: reason.into(),
                                source: ErrorSource::Datagram,
                            });
                        }
                        Ok(()) => {
                            self.pending_effects.push_back(Effect::CompleteUserCommand {
                                command_id,
                                result: CommandResult::None,
                            });
                        }
                    }
                }
                Effect::SendQuicStreamData {
                    data,
                    end_stream,
                    stream_id,
                } => {
                    let stream_id = quic_stream_id(stream_id);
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
                Effect::StopQuicStream {
                    error_code,
                    stream_id,
                } => {
                    let stream_id = quic_stream_id(stream_id);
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
                    let max_datagram_frame_size_received =
                        self.connection.datagrams().max_size().is_some();

                    let effects = self.engine.handle_event(
                        ProtocolEvent::QuicConnectionEstablished {
                            max_datagram_frame_size_received,
                        },
                        now,
                    );
                    self.dispatch_effects(effects, now, now_instant);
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

                    self.pending_close = None;
                    let effects = self.engine.handle_event(
                        ProtocolEvent::QuicConnectionClosed {
                            error_code,
                            reason: reason.to_string().into(),
                        },
                        now,
                    );
                    self.dispatch_effects(effects, now, now_instant);
                }
                QuicEvent::DatagramReceived => {
                    let mut datagrams = Vec::new();

                    while let Some(datagram) = self.connection.datagrams().recv() {
                        datagrams.push(datagram);
                    }

                    for data in datagrams {
                        let effects = self
                            .engine
                            .handle_event(ProtocolEvent::QuicDatagramReceived { data }, now);
                        self.dispatch_effects(effects, now, now_instant);
                    }
                }
                QuicEvent::Stream(QuicStreamEvent::Available { dir: direction }) => {
                    let effects = self.engine.handle_event(
                        ProtocolEvent::QuicMaxStreamsReceived {
                            is_unidirectional: direction == QuicDir::Uni,
                        },
                        now,
                    );
                    self.dispatch_effects(effects, now, now_instant);
                }
                QuicEvent::Stream(QuicStreamEvent::Finished { id: stream_id }) => {
                    let effects = self.engine.handle_event(
                        ProtocolEvent::QuicStreamDataAcknowledged {
                            stream_id: u64::from(stream_id),
                        },
                        now,
                    );
                    self.dispatch_effects(effects, now, now_instant);
                }
                QuicEvent::Stream(QuicStreamEvent::Opened { dir: direction }) => {
                    while let Some(stream_id) = self.connection.streams().accept(direction) {
                        let effects = self.engine.handle_event(
                            ProtocolEvent::QuicStreamReceived {
                                stream_id: u64::from(stream_id),
                            },
                            now,
                        );
                        self.dispatch_effects(effects, now, now_instant);
                    }
                }
                QuicEvent::Stream(QuicStreamEvent::Readable { id: stream_id }) => {
                    if let Some(event) = self.receive_stream_data(stream_id) {
                        let effects = self.engine.handle_event(event, now);
                        self.dispatch_effects(effects, now, now_instant);
                    }
                }
                QuicEvent::Stream(QuicStreamEvent::Stopped {
                    id: stream_id,
                    error_code,
                }) => {
                    self.send_buffers.remove(&stream_id);
                    let effects = self.engine.handle_event(
                        ProtocolEvent::QuicStopSendingReceived {
                            error_code: error_code.into_inner(),
                            stream_id: u64::from(stream_id),
                        },
                        now,
                    );
                    self.dispatch_effects(effects, now, now_instant);
                }
                QuicEvent::Stream(QuicStreamEvent::Writable { id: stream_id }) => {
                    if let Some(event) = self.flush_stream(stream_id) {
                        let effects = self.engine.handle_event(event, now);
                        self.dispatch_effects(effects, now, now_instant);
                    }
                }
                _ => {}
            }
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
                Err(QuicReadError::Blocked) => {
                    break;
                }
                Err(QuicReadError::Reset(error_code)) => {
                    reset_error_code = Some(error_code.into_inner());
                    break;
                }
                Ok(None) => {
                    stream_ended = true;
                    break;
                }
                Ok(Some(chunk)) => {
                    data_length += chunk.bytes.len();
                    chunks.push(chunk.bytes);
                }
            }
        }

        let _transmit = chunks_reader.finalize();

        if let Some(error_code) = reset_error_code {
            self.pending_receives.remove(&stream_id);

            return Some(ProtocolEvent::QuicResetStreamReceived {
                error_code,
                stream_id: u64::from(stream_id),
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
            data,
            stream_ended,
            stream_id: u64::from(stream_id),
        })
    }
}

#[derive(Default)]
struct SendBuffer {
    chunks: VecDeque<Bytes>,
    end_stream: bool,
}

fn quic_stream_id(stream_id: StreamId) -> QuicStreamId {
    let initiator = if (stream_id & QUIC_STREAM_INITIATOR_MASK) == 0 {
        QuicSide::Client
    } else {
        QuicSide::Server
    };
    let direction = if (stream_id & QUIC_STREAM_DIRECTION_MASK) == 0 {
        QuicDir::Bi
    } else {
        QuicDir::Uni
    };

    QuicStreamId::new(initiator, direction, stream_id / QUIC_STREAM_TYPE_COUNT)
}

#[cfg(test)]
mod tests;

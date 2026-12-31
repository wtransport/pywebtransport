# Known Issues

## Active

### [KI-014] Functional Gap due to Lack of Current qlog Schema Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-12-28

#### Summary

The library does not produce qlog traces. This limitation originates from the underlying `quinn-proto` library, which does not support the current qlog schema and does not accept events of other layers in its trace.

#### Symptoms

This issue does not produce direct error logs or crashes. The symptom is a functional gap where applications cannot obtain a qlog trace of a connection, and where the `QLOGDIR` environment variable has no effect.

#### Root Cause Analysis

The qlog specification defines event schemas for QUIC and for HTTP/3 whose events can be recorded in one trace. The underlying QUIC implementation provides qlog output only as of version 0.11.13. That output follows version 0.3 of the schema, covers four event types, and is not open to other layers, so HTTP/3 events that follow the current schema cannot be recorded in the same trace. QUIC events cannot be produced at the application layer, and a trace that contains only HTTP/3 events lacks the packets, losses, and congestion state needed to diagnose a connection.

#### Impact Assessment

- **Functionality**: Connections function correctly, and their state is available through the `diagnose()` methods. Scenarios requiring a standard record of transport events for diagnosis are affected.
- **Compliance**: None. Protocol behavior is unaffected.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for the current qlog schema and for recording events of other layers. Debug output of the library and of the QUIC implementation is available through `initialize_tracing()`.

---

### [KI-013] Protocol Compliance Gap due to Lack of Session-Level Scheduling Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-12-28

#### Summary

The library does not schedule the streams and datagrams of a connection by session or by priority. This limitation originates from the underlying `quinn-proto` library, which schedules streams individually by a single priority value and provides no priority for datagrams.

#### Symptoms

This issue does not produce direct error logs or crashes. The symptom is a functional gap where applications cannot provide scheduling hints, and where the `Priority` header field and `PRIORITY_UPDATE` frames do not affect sending. Bandwidth is divided by stream rather than by session, and datagrams are sent ahead of stream data, so a session that sends on many streams or sends datagrams continuously reduces the bandwidth available to other sessions on the connection.

#### Root Cause Analysis

The WebTransport specification permits applications to provide scheduling hints for streams and datagrams, recommends applying the scheduling guidance of HTTP priorities to all data sent in a session, and recommends giving each session that shares a connection a reasonable share of its resources. The underlying QUIC implementation decides the order in which data is sent. It cannot group streams by session, does not reorder a queued stream when its priority changes, and assigns no priority to datagrams. This behavior cannot be emulated at the application layer.

#### Impact Assessment

- **Functionality**: Streams and datagrams are transmitted correctly. Connections shared by several sessions, and applications that send urgent data alongside bulk data, are affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for scheduling streams by group and for prioritizing datagrams. Establishing sessions on separate connections avoids contention within a connection.

---

### [KI-012] Delayed Stream Credit due to Deferred `MAX_STREAMS` Updates

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: >= 0.11.4
- **Date Discovered**: 2026-12-28

#### Summary

The library does not return stream credit to a peer that has reached its stream limit until a batch of streams has closed. This limitation originates from the underlying `quinn-proto` library, which defers `MAX_STREAMS` updates until the number of freed streams exceeds one eighth of the limit.

#### Symptoms

This issue does not produce direct error logs or crashes. With the default limit of 100 streams, a peer that has opened all of them can open another one only after 13 streams have closed. Until then, its requests to create streams or sessions remain blocked.

#### Root Cause Analysis

RFC 9000 leaves the timing of `MAX_STREAMS` updates to implementations. The underlying QUIC implementation batches them to reduce traffic and sends none when the peer reports that it is blocked, so a peer that keeps the remaining streams open waits indefinitely. No interface is provided to request an update. This behavior cannot be changed at the application layer.

#### Impact Assessment

- **Functionality**: Peers that keep no more than 88 of the default 100 streams open at the same time are unaffected. Peers that keep more streams open, such as those with many long-lived streams, are affected.
- **Compliance**: None. Protocol behavior is unaffected.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for announcing freed streams without delay. Configuring `max_streams_bidi` and `max_streams_uni` so that peers keep no more than seven eighths of the limit open avoids the condition.

---

### [KI-011] Connection Termination due to Stream Reassembly Limit

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: >= 0.11.15
- **Date Discovered**: 2026-12-28

#### Summary

The library closes a connection when the data received on a single stream has too many gaps. This limitation originates from the underlying `quinn-proto` library, which bounds the number of non-contiguous segments buffered for a stream with a fixed constant.

#### Symptoms

The receiving endpoint closes the connection with the QUIC error `INTERNAL_ERROR` and the reason `too many gaps in stream buffer`. The condition requires a `stream_receive_window` far above the default together with heavy packet loss at a high sending rate.

#### Root Cause Analysis

The underlying QUIC implementation rejects a stream frame when more than 1024 non-contiguous segments remain buffered for the stream after merging adjacent ones, and treats the rejection as a connection error. The bound is a constant, and no interface is provided to change it or to discard the frame instead. A stream receive window large enough to hold that many segments allows a burst of packet loss to reach the bound.

#### Impact Assessment

- **Functionality**: A `stream_receive_window` of up to 2 MiB, including the default of 1 MiB, cannot hold that many segments of full-size packets. Larger windows are affected under heavy packet loss at high sending rates.
- **Compliance**: RFC 9000 requires data received out of order to be buffered up to the advertised flow control limit. WebTransport protocol behavior is unaffected.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for a configurable bound or for discarding the frame. Keeping `stream_receive_window` at 2 MiB or below avoids the condition.

---

### [KI-010] Protocol Compliance Gap due to Lack of Stream Reset Query Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-12-27

#### Summary

The library reports the reset of a stream opened by the peer only once the application reads from that stream. This limitation originates from the underlying `quinn-proto` library, which does not provide a way to query a reset without releasing the stream.

#### Symptoms

This issue does not produce direct error logs or crashes. When the peer resets a stream that it opened and the application has never read from, `StreamResetReceived` is emitted on the first read instead of on the arrival of the reset. If the session ends before that read, the error code of the reset is not delivered.

#### Root Cause Analysis

The WebTransport specification requires an event indicating that the peer has aborted the send side of a stream, and presents incoming streams as a size-bounded queue. The underlying QUIC implementation reports a reset only by releasing the stream, which returns its stream credit to the peer. Releasing streams that the application has not yet taken would allow the peer to grow the queue without bound, so the library requests the reset only after the application has read from the stream. Whether an unread stream has been reset cannot be determined at the application layer.

#### Impact Assessment

- **Functionality**: Streams opened by the local endpoint and streams opened by the peer that the application has read from report a reset on its arrival. Only streams opened by the peer that the application has never read from are affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for querying a reset without releasing the stream. Reading from the stream reports its reset.

---

### [KI-009] Protocol Compliance Gap due to Lack of Peer Transport Parameter Value Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-12-04

#### Summary

The library does not detect a peer that advertises the `max_datagram_frame_size` transport parameter with a value of zero. This limitation originates from the underlying `quinn-proto` library, which does not expose the values of the transport parameters of the peer.

#### Symptoms

This issue does not produce direct error logs or crashes. A session is established with a peer that advertises the parameter with a value of zero, and every datagram sent on that session fails with `ValueError`.

#### Root Cause Analysis

The WebTransport specification requires both endpoints to send the `max_datagram_frame_size` transport parameter with a value greater than zero, and forbids establishing sessions with a peer that does not. The underlying QUIC implementation keeps the transport parameters of the peer in internal state without an accessor. It reports only the maximum datagram size that can currently be sent, which is absent when the parameter was not advertised and is zero for every advertised value that does not exceed the frame overhead. A value of zero cannot be distinguished at the application layer.

#### Impact Assessment

- **Functionality**: A peer that does not advertise the parameter is detected: a client closes the connection with `WT_REQUIREMENTS_NOT_MET`, and a server rejects session requests with `H3_MESSAGE_ERROR`. Only a peer that advertises a value of zero is affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for exposing the transport parameters of the peer. No application-layer workaround is available.

---

### [KI-008] Protocol Compliance Gap due to Lack of Stream Limit Query Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-12-04

#### Summary

The library does not expose the QUIC connection-level stream limit. This limitation originates from the underlying `quinn-proto` library, which does not provide the cumulative number of streams the local endpoint is permitted to open.

#### Symptoms

This issue does not produce direct error logs or crashes. The symptom is a functional gap where applications cannot determine in advance whether creating a stream would succeed. A stream creation request that exceeds the limit waits until the peer raises it or `stream_create_timeout` elapses.

#### Root Cause Analysis

The WebTransport specification requires an implementation to expose the stream creation flow control state so that an application can determine whether creating a stream would succeed. The underlying QUIC implementation keeps the limit in internal state without an accessor, reports a limit increase without its value, and does not expose the transport parameters of the peer. This state cannot be derived at the application layer.

#### Impact Assessment

- **Functionality**: Stream creation functions correctly, and a limit increase is reported through the `ConnectionMaxStreamsBidiUpdated` and `ConnectionMaxStreamsUniUpdated` events. Scenarios requiring knowledge of the remaining stream credit before creating a stream are affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for querying the stream limit. No application-layer workaround is available.

---

### [KI-007] Session Flow Control Credit Loss due to Lack of Stream Final Size Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-10-19

#### Summary

Session flow control credit is permanently lost when a stream is terminated with unread data. This limitation originates from the underlying `quinn-proto` library, which does not expose the final size of a stream.

#### Symptoms

This issue does not produce direct error logs or crashes. On a session with negotiated flow control, the amount of data the peer is permitted to send decreases each time a stream is reset by the peer or stopped locally while data sent by the peer remains unread. Repeated occurrences can stall the session.

#### Root Cause Analysis

For streams that were reset, the WebTransport specification requires the QUIC stack to provide the final size of the stream, so that both endpoints agree on the session flow control credit it consumed. The underlying QUIC implementation reports a stream reset with its error code only and reports nothing for a stream that has been stopped. The bytes that were never read cannot be counted at the application layer.

#### Impact Assessment

- **Functionality**: Streams that are read to completion are unaffected. Sessions that frequently reset streams or stop receiving with unread data are affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for exposing the final size of a stream. No application-layer workaround is available.

---

### [KI-006] Functional Gap due to Lack of Outgoing Datagram Expiration Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-11-14

#### Summary

The library does not support dropping outgoing datagrams by age. This limitation originates from the underlying `quinn-proto` library, which bounds its datagram send buffer by size only.

#### Symptoms

This issue does not produce direct error logs or crashes. A datagram accepted for sending is transmitted regardless of how long it has been queued, so stale datagrams are still sent under congestion.

#### Root Cause Analysis

The WebTransport specification permits a sender to drop datagrams that have been queued for longer than a limit. Outgoing datagrams are queued inside the underlying QUIC implementation, which does not record when a datagram was queued and provides no interface to expire it. This queue is not visible to the application layer.

#### Impact Assessment

- **Functionality**: Datagram transmission functions correctly, and incoming datagrams can be expired through the `pending_datagram_ttl` configuration. Scenarios requiring time-bounded delivery of outgoing datagrams are affected.
- **Compliance**: The capability is optional. Interoperability is unaffected.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for expiring queued datagrams. No application-layer workaround is available.

---

### [KI-005] Missing `errno` on Operating System Errors due to PyO3 Error Conversion

- **Status**: Confirmed
- **Component**: PyO3
- **Version**: All
- **Date Discovered**: 2026-11-28

#### Summary

Operating system errors raised from the native layer do not carry an error number. This limitation originates from the underlying PyO3 library, which converts a Rust I/O error into a Python exception from its display text only.

#### Symptoms

An `OSError` raised from the native layer has its `errno` attribute set to `None`. The error number is present only within the message text.

#### Root Cause Analysis

The conversion provided by PyO3 selects the Python exception class from the kind of the I/O error and constructs the exception with a single argument, the display text. The raw operating system error code is not passed.

#### Impact Assessment

- **Functionality**: The exception class and message are correct. Error handling that inspects `errno` is affected.
- **Compliance**: None. Protocol behavior is unaffected.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream support for propagating the raw operating system error code. Error handling can match on the exception class.

---

### [KI-004] Protocol Compliance Gap due to Lack of `RESET_STREAM_AT` Support

- **Status**: Confirmed
- **Component**: quinn-proto
- **Version**: All
- **Date Discovered**: 2026-02-24

#### Summary

The library does not support the `RESET_STREAM_AT` frame. This limitation originates from the underlying `quinn-proto` library, which currently lacks support for the `draft-ietf-quic-reliable-stream-reset` extension.

#### Symptoms

This issue does not produce direct error logs or crashes. The symptom is a functional gap in protocol compliance where applications cannot utilize reliable reset semantics to ensure delivery of specific bytes before stream termination. On a session with negotiated flow control, the number of streams the peer is permitted to open decreases each time the peer resets a stream intended for that session before its WebTransport stream header is read. Repeated occurrences can prevent the peer from opening further streams in the session.

#### Root Cause Analysis

The WebTransport specification mandates support for `RESET_STREAM_AT` to ensure predictable data delivery prior to stream reset, and requires both endpoints to indicate that support by sending the `reset_stream_at` transport parameter. The underlying QUIC implementation adheres strictly to RFC 9000 and lacks support for this draft extension at the transport layer. The library therefore neither sends the transport parameter nor verifies that the peer sent it. This behavior cannot be emulated at the application layer. Because the library does not send the transport parameter, a peer can reset a stream only with `RESET_STREAM`, which can discard the WebTransport stream header that associates the stream with its session, so such a stream cannot be counted toward the stream limit of that session.

#### Impact Assessment

- **Functionality**: Standard stream termination (`RESET_STREAM`) functions correctly. Scenarios requiring at-least-once delivery semantics during abrupt stream termination, and sessions with negotiated flow control whose peer resets streams before their WebTransport stream header is read, are affected.
- **Compliance**: Prevents complete alignment with the latest IETF WebTransport drafts. A peer that enforces the `reset_stream_at` transport parameter requirement does not establish sessions with the library.

#### Current Status & Resolution

- **Tracking**: Internal
- **Strategy**: Monitoring upstream ecosystem adoption of the reliable stream reset specification. No application-layer workaround is available.

---

### [KI-003] Interoperability Failure with Web Browsers due to Protocol Draft Divergence

- **Status**: Blocked
- **Component**: Apple Safari, Google Chrome, Microsoft Edge, Mozilla Firefox
- **Version**: All
- **Date Discovered**: 2025-12-15

#### Summary

WebTransport sessions cannot be established with current stable versions of web browsers. The connection is terminated immediately following the handshake. This phenomenon results from a Protocol Version Mismatch where the library tracks the latest IETF consensus while browsers typically implement older draft versions.

#### Symptoms

Browser clients report generic protocol errors such as `net::ERR_QUIC_PROTOCOL_ERROR`. Server-side logs indicate a peer-initiated close citing protocol violations, specifically `HTTP/2 frame received in a HTTP/3 connection` or unexpected transport parameters.

#### Root Cause Analysis

The fundamental cause is a divergence in the targeted protocol draft versions between the client and server. As the WebTransport specification evolves, breaking changes are introduced such as the removal of `SETTINGS_WT_MAX_SESSIONS` in favor of explicit flow control. When a strictly compliant server interacts with a client utilizing an outdated draft dialect, the handshake fails due to incompatible transport parameters or frame expectations.

#### Impact Assessment

- **Functionality**: Interoperability with browser-based clients is unavailable.
- **Compliance**: The library remains compliant with the targeted IETF draft.

#### Current Status & Resolution

- **Tracking**: [wtransport/pywebtransport#2](https://github.com/wtransport/pywebtransport/issues/2)
- **Strategy**: Classified as Blocked pending ecosystem updates. Resolution is contingent upon browser vendors updating their network stacks to align with the evolving IETF WebTransport standard.

## Resolved

### [KI-002] Protocol Compliance Gap due to Lack of `RESET_STREAM_AT` Support

- **Status**: Obsolete
- **Component**: aioquic
- **Version**: All
- **Date Discovered**: 2025-09-12
- **Date Resolved**: 2026-02-24

#### Summary

The current version of `pywebtransport` does not support the `RESET_STREAM_AT` frame. This limitation originates from the underlying `aioquic` library, which lacks support for the `draft-ietf-quic-reliable-stream-reset` extension. While standard `RESET_STREAM` functionality is unaffected, this prevents full compliance with newer WebTransport specifications.

#### Symptoms

This issue does not produce direct error logs or crashes. The symptom is a functional gap in protocol compliance where applications cannot utilize reliable reset semantics to ensure delivery of specific bytes before stream termination.

#### Root Cause Analysis

The WebTransport specification mandates support for `RESET_STREAM_AT` to ensure predictable data delivery prior to reset. This requires implementation at the QUIC transport layer and cannot be emulated at the application layer.

#### Impact Assessment

- **Functionality**: Standard stream termination works as expected. Scenarios requiring at-least-once semantics during abrupt stream termination are affected.
- **Compliance**: Prevents 100% compliance with the latest IETF drafts.

#### Current Status & Resolution

- **Tracking**: [aiortc/aioquic#596](https://github.com/aiortc/aioquic/issues/596)
- **Strategy**: The underlying transport dependency was replaced, rendering this specific dependency tracking obsolete. Refer to [KI-004] for the current tracking of this protocol limitation.

---

### [KI-001] Race Condition in aioquic Core on Connection Shutdown

- **Status**: Resolved
- **Component**: aioquic
- **Version**: < 1.3.0
- **Date Discovered**: 2025-09-17
- **Date Resolved**: 2025-10-23

#### Summary

On the server side, a benign `AssertionError` could be triggered in the `aioquic` dependency when a client connection closed rapidly. This stemmed from a non-idempotent event handler in `aioquic` versions prior to 1.3.0.

#### Symptoms

The server logs periodically show an `ERROR` level traceback involving `_Selector_datagram_transport._read_ready()` which terminates with `AssertionError: cannot call reset() more than once`.

#### Root Cause Analysis

A race condition existed between Application Layer Cleanup (`reset_stream`), Peer Stream Closure (`STOP_SENDING`), and Peer Connection Closure (`CONNECTION_CLOSE`). In older versions, the internal stream reset function was not idempotent, causing an assertion failure if multiple cleanup events arrived simultaneously.

#### Impact Assessment

- **Functionality**: None. Data transfer and lifecycle management were correct.
- **Operations**: Significant log noise could trigger false positives in monitoring systems.

#### Current Status & Resolution

- **Tracking**: [aiortc/aioquic#597](https://github.com/aiortc/aioquic/issues/597)
- **Strategy**: Fixed in upstream `aioquic` v1.3.0. Mandatory dependency updated to `aioquic >= 1.3.0` within `pywebtransport`.

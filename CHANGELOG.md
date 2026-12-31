# Changelog

All notable changes to PyWebTransport will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Planned for future release

No planned changes for the next release yet.

## [0.25.0] - 2026-12-31

This release raises built-in exceptions for invalid calls, reports why connections, sessions, and streams terminate, separates the error code spaces, and spells out abbreviated public names. It additionally replaces ls-qpack with a built-in QPACK codec, lets writes wait for flow control, and keeps delivering events when the application cancels its tasks.

### Added

- **Package Exports**: Exported every public name from the top-level package.

### Changed

- **Exception Naming**: Renamed `ConnectionError`, `SessionError`, and `StreamError` to `WebTransportConnectionError`, `WebTransportSessionError`, and `WebTransportStreamError`, no longer shadowing the built-in `ConnectionError`.
- **Exception Types**: Invalid arguments, configuration values, URLs, and calls raise `TypeError`, `OverflowError`, or `ValueError`, expired timeouts the built-in `TimeoutError`, and library faults `RuntimeError`. Operating system errors are no longer wrapped, and reaching the session limit raises `WebTransportSessionError`.
- **Operations After Termination**: Operations on a terminated connection, session, or stream raise the exception of the entity whose termination caused the failure, while `close()`, `reset()`, `stop_receiving()`, and an empty final `write()` complete, whether or not the handle has processed the termination.
- **Termination Details**: `ConnectionClosed` and `WebTransportConnectionError` carry the new `ConnectionTermination` as `termination`, `h3_error_code` and `quic_error_code` in place of `error_code`, and `reason`, now limited to the reason phrase. `WebTransportSessionError` carries `reason`, `SessionClosed` carries `connection_error`, and `StreamClosed` carries `receive_error` and `send_error`.
- **Error Codes**: Replaced `ErrorCodes` with `H3ErrorCode` and `QuicErrorCode`, the latter without the `QUIC_` prefix, and `ErrorCode` with `ApplicationErrorCode`, dropping the library-defined `APP_*` and `LIB_*` codes. `error_code` on session and stream exceptions and events holds a code exchanged with the peer or `None`.
- **Argument Validation**: Error codes beyond 32 bits on sessions and streams or 62 bits on connections raise `OverflowError` instead of being replaced. `str` is no longer accepted as datagram data or exporter context.
- **Context Exit**: Leaving a context with an exception no longer sends the `error_code` of that exception. Connections close with `H3_NO_ERROR`, and sessions and streams end with application error code 0.
- **Configuration and Utility Naming**: Renamed the modules `config` and `utils` to `configuration` and `utilities`, `ClientConfig` and `ServerConfig` to `ClientConfiguration` and `ServerConfiguration`, the `config` parameters and properties to `configuration`, and `init_tracing()` to `initialize_tracing()`.
- **Configuration Values**: `verify_mode` must be an `ssl.VerifyMode` member and `stream_receive_window` at least 1024 (RFC 9114, Sec. 6.2). `bind_port` accepts 0, binding all address families to one port assigned by the system.
- **Datagram Sends**: `send_datagram()` returns whether the datagram was sent, instead of raising an exception when the send buffer is full. `get_max_datagram_size()` accounts for `datagram_send_buffer_size` and returns 0 when no payload fits (Overview-14, Sec. 4.2).
- **Stream Writes**: `write()` accepts data of any length, sends it without other writes in between, and waits for flow control instead of failing when too much data is buffered.
- **Remote Address**: Replaced the `WebTransportConnection.remote_address` property with the coroutine `get_remote_address()`, which reflects connection migration.
- **Diagnostics**: Replaced `close_code`, `close_reason`, and `closed_at` on `ConnectionDiagnostics` with `error`, removed them from `SessionDiagnostics`, and replaced the error codes on `StreamDiagnostics` with `receive_error` and `send_error`.
- **QPACK Codec**: Replaced the vendored ls-qpack with a built-in codec. Source builds no longer require libclang.
- **Logging**: Unified the wording of log records, exception messages, and close reason phrases, attributed native records to their endpoint and connection, and limited Python records to failures that no caller receives.
- **FFI Contract**: Incremented `ABI_VERSION` to 11 to accommodate the added opcodes and the changed event payloads.

### Removed

- **Exceptions**: Removed `ClientError`, `ConfigurationError`, `DatagramError`, `ServerError`, `TimeoutError`, `WebTransportError.from_cause()`, and the exception attributes `message`, `connection_handle`, `session_id`, and `stream_id`. `str()` no longer includes the error code.
- **Stream Methods**: Removed `readline()`, `readuntil()`, and `write_all()`, the last superseded by `write()`.
- **Configuration Fields**: Removed `max_write_buffer_size` and `read_timeout`, so `readexactly()` no longer times out after 60 seconds by default.
- **Constants and Types**: Removed the `DEFAULT_*` constants and protocol limits from `pywebtransport.constants`, and `CommandId` from `pywebtransport.types`.

### Fixed

- **Event Delivery**: A reactor panic closes all connections and fails pending operations with `RuntimeError` instead of leaving them waiting, and cancelling all tasks of the application no longer stops event delivery.
- **Cancelled Startup and Close**: Released the runtime when its startup is cancelled, and kept a cancelled `close()` of a client or server from cancelling concurrent ones.
- **Connection Handles**: Stopped reusing connection handles, so a late operation cannot reach a newer connection.
- **Connection Attempts**: Failed `connect()` as soon as the connection ends while sending, instead of after the timeout.
- **Spare Connection IDs**: Supplied peers with spare connection IDs and their stateless reset tokens (RFC 9000, Sec. 5.1.1 & 10.3).
- **Reserved Error Codes**: Sent a reserved error code in place of `H3_NO_ERROR` on randomly chosen connections (RFC 9114, Sec. 8.1).
- **Session Requests**: Applied the default `User-Agent`, the configured `headers` and `wt_available_protocols`, and `stream_create_timeout` to `create_session()` (RFC 9110, Sec. 10.1.5), and omitted `WT-Available-Protocols` for an empty list, which previously failed the session.
- **Cancelled Requests**: Closed a server session when the client resets its request before an answer, opened none for a request reset before the client's `SETTINGS` (Draft-17, Sec. 6), and stopped yielding ended connections and sessions from `incoming_connections()` and `incoming_sessions()`.
- **Session Termination**: Treated `WT_SESSION_GONE` on a data stream as the end of the session, holding pending reads, writes, and stream requests until the close code and reason are known (Draft-17, Sec. 6), and exposed `response_headers` and `status_code` when the `WT-Protocol` of the response is invalid.
- **Session Data Credit**: Counted only data accepted by QUIC toward the session data limit, so repeated stream resets no longer exhaust it (Draft-17, Sec. 5.4 & 5.6.4).
- **Blocked Operations**: Resumed writes and session and stream requests blocked by a QUIC limit in the order they were blocked, instead of starving some of them.
- **Stream Resets**: Emitted `StreamResetReceived` on arrival of the reset instead of with the next read, for streams created locally or already read from (Overview-14, Sec. 4.3).
- **Stream and Datagram Reads**: Kept data received by an interrupted `read_all()` or `readexactly()` for the next read, served concurrent reads in call order, and discarded unread data once receiving is stopped.
- **Field Sections**: Limited field names and values only by `max_field_section_size` and the limit of the peer instead of 65535 bytes, failed only the request for an empty field section, an empty field name, or an integer too large to decode, and rejected a field section prefix with the Sign bit set (RFC 9204, Sec. 4.5.1.2 & 7.4).

## [0.24.1] - 2026-12-19

This release attaches exception information to the failure logs of the Python layer and removes the `/stats` endpoint of the interoperability server. It additionally applies uniform rules to constants, private functions, and identifier spelling, and unifies the markup of the project documents.

### Changed

- **Code Style**: Referenced protocol code points and library-chosen sizes by name, kept private functions only where their logic does not follow from their name and parameters, and spelled out abbreviated private identifiers.
- **Documentation**: Unified the markup of the repository documents and the documentation index, and dropped the closing period from the package description.

### Removed

- **Interoperability Endpoint**: Removed the `/stats` endpoint of the interoperability server, which returned library state instead of exercising the protocol.

### Fixed

- **Failure Logs**: Attached the exception type, traceback, and cause chain to the logs of a failed connection or session close and of socket failures in the endpoint controller.

## [0.24.0] - 2026-12-16

This release replaces the event type and data dictionary with typed event classes dispatched in emission order, adds session and connection draining and access to peer certificates, and closes client connections with their last session. It additionally switches the crypto backend to `aws-lc-rs` with post-quantum hybrid key exchange, moves connection racing into the Rust endpoint, and bounds the session state a connection retains.

### Added

- **Session and Connection Draining**: Introduced `WebTransportSession.drain()`, sending `WT_DRAIN_SESSION` for a single session, and `WebTransportConnection.drain()`, sending `GOAWAY` and draining every session (Draft-17, Sec. 4.7).
- **Peer Certificates**: Introduced `WebTransportConnection.get_peer_certificates()`, returning the DER certificate chain presented by the peer, leaf first.
- **Optional Client Certificates**: `ServerConfig` accepts `ssl.CERT_OPTIONAL`, verifying a client certificate without requiring one. `cafile` is required whenever client certificates are verified.
- **Connection Stream Limit Events**: Introduced `ConnectionMaxStreamsBidiUpdated` and `ConnectionMaxStreamsUniUpdated`, emitted on the connection when the peer raises the QUIC stream limit of that direction (Overview-14, Sec. 4.3).
- **Post-Quantum Key Exchange**: TLS handshakes offer the `X25519MLKEM768` hybrid key exchange.
- **Connection Diagnostics**: Added `peer_enable_connect_protocol`, `peer_h3_datagram`, `peer_max_datagram_frame_size_received`, and `peer_wt_enabled` to `ConnectionDiagnostics`.

### Changed

- **Typed Events**: Replaced `EventType` and the `type` and `data` fields of `Event` with frozen event classes derived from `Event`, each carrying only its own fields and exported from the top-level package. `EventEmitter` registers and awaits handlers by event class, `wait_for()` accepts a tuple of classes, the session streams blocked event is split into `SessionStreamsBlockedBidi` and `SessionStreamsBlockedUni`, and `SessionPending` is emitted on the connection only.
- **Event Dispatch**: Event handlers are synchronous callables invoked from event loop callbacks in emission order, and awaitable results are no longer awaited. Handlers of earlier events were previously cancelled after the final event, and the order in which handlers observed events depended on task scheduling.
- **Bidirectional Streams**: `WebTransportBidirectionalStream` derives from `WebTransportSendStream` and `WebTransportReceiveStream` as a single handle with one event emitter, in place of two inner handles whose emitters never received events.
- **Connection Closure**: Client connections close with `H3_NO_ERROR` once they have no session and no pending session request, instead of staying open until the client is closed. Closing a connection aborts its active sessions with `H3_REQUEST_CANCELLED` and, while sessions that are already closing remain, waits for the peer to close their CONNECT streams or for `close_timeout`, now applied by the Rust core and bounded to the QUIC duration range.
- **Session Authority**: The authority of a client connection is fixed when the connection is created and used for every session request on it, and the `authority` parameter of `WebTransportConnection.create_session()` is removed. A connection could previously carry sessions for an origin other than the one verified during its handshake (RFC 9114, Sec. 3.3).
- **Connection Racing**: Moved client connection racing into the Rust endpoint, which interleaves the address families, starts each further attempt after a fixed `connection_attempt_delay`, and closes the attempts that lose or are cancelled. `connection_attempt_delay` is restricted to 0.1 through 2.0 seconds (RFC 8305, Sec. 4 & 5).
- **Configuration Scope**: Moved `early_event_ttl`, `max_connection_early_events`, and `max_session_early_events` to `ServerConfig` and `keep_alive_interval` to `ClientConfig`. Clients no longer buffer early events, and servers no longer send keep-alive packets.
- **Certificate Naming**: Renamed `ca_certs` to `cafile` on `ClientConfig` and `ServerConfig`, and `ClientConfig.server_cert_hashes` to `server_certificate_hashes`.
- **Certificate Generation**: Replaced `generate_server_cert()` with `generate_certificate()`, which renames `ca_certs` to `cafile`, adds `is_client` to issue a certificate for client or server authentication, signs it with an ECDSA P-384 certificate authority key in place of P-256, and no longer asserts `keyEncipherment`.
- **Connection State**: Renamed `ConnectionState.IDLE` to `ConnectionState.HANDSHAKING`, reported as `handshaking`.
- **Type and Constant Naming**: Renamed `RequestId` to `CommandId` and `H3_MIN_UNI_STREAM_COUNT` to `H3_MIN_UNIDIRECTIONAL_STREAM_COUNT`.
- **Session Values**: Session headers, response headers, and available protocols are stored and returned as tuples.
- **Crypto Backend**: Switched the crypto backend from `ring` to `aws-lc-rs`, raising the glibc requirement of Linux wheels from 2.34 to 2.38.
- **FFI Contract**: Incremented `ABI_VERSION` to 10 to accommodate the added and renamed opcodes, the nested event payloads, and the single opcode table numbered in dictionary order.
- **Documentation**: Migrated the documentation site from MkDocs to Sphinx and documented the public constants and type aliases.

### Removed

- **Graceful Close**: Removed `WebTransportConnection.close_gracefully()`, superseded by `drain()`.
- **Event Emitter Methods**: Removed `EventEmitter.emit()`, `emit_nowait()`, and `close()`.

### Fixed

- **NAT64 Reachability**: Reached IPv4 servers from IPv6-only networks by replacing each resolved IPv4 address that has no route with the IPv6 addresses synthesized from the discovered NAT64 prefixes. `connect()` previously failed on timeout (RFC 8305, Sec. 7; RFC 7050, Sec. 3).
- **Abandoned Commands**: Cancelled the connection attempts, session request, or stream request of a cancelled `connect()`, `create_session()`, or `create_*_stream()`, including a `connect_timeout` or `stream_create_timeout` expiry, and released a result the caller never received. The request could previously complete into a connection, session, or stream that nothing held.
- **Endpoint Startup**: Held the endpoint controller before starting it, so closing or cancelling during startup no longer leaves a running endpoint that nothing can close. `connect()` and `listen()` are rejected once `close()` has been called, and `WebTransportClient.is_closed` is reported only after closing completes.
- **Endpoint Shutdown**: Kept the reactor running after shutdown until all connections have drained, refusing new connections meanwhile, and released the GIL while the reactor thread is joined.
- **Peer Requirements**: Validated the settings and transport parameter each role requires of its peer. Servers alone send `SETTINGS_ENABLE_CONNECT_PROTOCOL` and `SETTINGS_WT_ENABLED`, clients close the connection with `WT_REQUIREMENTS_NOT_MET` when the server lacks a requirement, and servers reset WebTransport requests with `H3_MESSAGE_ERROR` when the client does (Draft-17, Sec. 3.1).
- **Server Settings Gating**: Deferred requests received before the client's `SETTINGS` until they arrive, instead of creating sessions without negotiated flow control (Draft-17, Sec. 3.1).
- **Reserved Setting**: Included a reserved setting identifier in the `SETTINGS` frame (RFC 9114, Sec. 7.2.4.1).
- **Request Rejection**: Rejected requests received while the server connection is not connected with `H3_REQUEST_REJECTED` instead of status 429, and rejected every request whose headers are not yet processed when sending `GOAWAY`, including those whose receive part has ended.
- **Request Stream Termination**: Treated a request stream that ends before its headers as `H3_REQUEST_INCOMPLETE`, an empty server-initiated bidirectional stream as `H3_STREAM_CREATION_ERROR`, and a bidirectional stream that ends inside its first frame type or WebTransport stream header as `H3_FRAME_ERROR`. A peer bidirectional stream reset or stopped before it is identified is answered instead of left without an owner.
- **Early Event Disposal**: Rejected early streams and dropped early datagrams once their session will not be established, including when its request stream terminates before its headers, instead of holding them until `early_event_ttl` expires.
- **Early Stream Accounting**: Counted streams rejected before their session was created toward the stream limits of that session, which previously stayed below what the peer was owed (Draft-17, Sec. 5.6.2).
- **Capsule Processing**: Reset the CONNECT stream with `H3_MESSAGE_ERROR` for every malformed capsule, including a `WT_DRAIN_SESSION` with a value and a flow control capsule with trailing bytes, in place of `H3_GENERAL_PROTOCOL_ERROR` and `H3_FRAME_UNEXPECTED`. DATAGRAM capsules are delivered as datagrams, and DATAGRAM and unknown capsules larger than `max_capsule_size` are skipped instead of failing the stream.
- **Initial Data Credit**: Sent `WT_MAX_DATA` as soon as a session can send capsules, so a peer of a session with a zero `initial_max_data` no longer has to send `WT_DATA_BLOCKED` first (Draft-17, Sec. 5.6).
- **Credit Limits**: Clamped the limits sent in `WT_MAX_DATA` to 2^62-1 and in `WT_MAX_STREAMS` to 2^60, instead of exceeding the stream limit or ceasing to send `WT_MAX_DATA` near the data limit.
- **Blocked Capsules**: Ignored `WT_DATA_BLOCKED` and `WT_STREAMS_BLOCKED` that do not report the current limit, instead of replenishing credit regardless of the threshold or reporting the peer as blocked (Draft-17, Sec. 5.6.3 & 5.6.5).
- **Session Close After STOP_SENDING**: Delivered `SessionClosed` when the application closes a session whose CONNECT stream received `STOP_SENDING`.
- **Terminated Session Retention**: Bounded the sessions waiting for the peer to end their CONNECT stream by `max_sessions`, stopping and removing the terminated session with the lowest ID once the limit is reached. A peer that never ended the stream could make a connection retain sessions up to the QUIC bidirectional stream limit.
- **Closed Session Records**: Bounded the session IDs recorded after sessions close by `max_streams_bidi`. They were previously kept for the lifetime of the connection.
- **Handshake Signatures**: Verified handshake signatures when server certificate verification is disabled, instead of accepting any signature.

## [0.23.1] - 2026-12-01

This release adds the stream event reporting that all data sent on a stream has been acknowledged, drains sessions established after `GOAWAY`, and limits `WT_DATA_BLOCKED` to sessions with a stream waiting for credit. It additionally raises the Rust version required to build from source to 1.100.1.

### Added

- **All Data Committed Event**: Introduced `EventType.STREAM_ALL_DATA_COMMITTED`, emitted on the stream once the peer has acknowledged all data and the FIN sent on its send side (Overview-14, Sec. 4.3).

### Changed

- **Rust Toolchain**: Raised the minimum Rust version for source builds (`rust-version`) to 1.100.1, matching the pinned toolchain.

### Fixed

- **Session Draining**: Drained server sessions accepted, and client sessions receiving a 2xx response, after `GOAWAY` has been sent or received, which previously never entered draining or reported `SESSION_DRAINING` (Draft-17, Sec. 4.7).
- **WT_DATA_BLOCKED Signaling**: Sent `WT_DATA_BLOCKED` only while a stream is waiting for session credit, no longer for streams reset by the application or by a received `STOP_SENDING`, or already closed (Draft-17, Sec. 5.6.5).

## [0.23.0] - 2026-11-28

This release unifies session establishment on a single path answered at CONNECT stream creation, exposes the CONNECT response to the application, and completes CONNECT stream termination, capsule processing, and request target validation. It additionally moves UDP I/O to `quinn-udp` with path MTU discovery, adds server certificate hash verification, and replaces `generate_self_signed_cert()` with `generate_server_cert()`.

### Added

- **Server Certificate Hashes**: Introduced `ClientConfig.server_cert_hashes`, authenticating the server by the SHA-256 hash of its end-entity certificate instead of a certificate chain. The field is mutually exclusive with `ca_certs` (Overview-14, Sec. 6).
- **CONNECT Response**: Exposed the final CONNECT response as `response_headers` and `status_code` on `WebTransportSession`, `SessionDiagnostics`, `SessionError`, and the `SESSION_READY` and `SESSION_CLOSED` event data.
- **Maximum Datagram Size**: Introduced `WebTransportSession.get_max_datagram_size()`, returning the largest datagram payload the session can currently send (Overview-14, Sec. 4.2).
- **Pending Datagram Expiry**: Introduced the `pending_datagram_ttl` configuration field, disabled by default, dropping received datagrams that wait for a reader longer than the limit (Overview-14, Sec. 4.2).
- **Transport Configuration**: Introduced the `initial_rtt` and `max_send_udp_payload_size` configuration fields with their `DEFAULT_*` constants, setting the RTT assumed before the first sample and the upper bound of path MTU discovery, and exported `UDP_IPV4_PAYLOAD_SIZE_LIMIT`.

### Changed

- **Session Establishment**: `connect()` and `create_session()` return once the CONNECT stream is open, with the session in the `Connecting` state, and `ensure_ready()` is renamed to `wait_ready()`. A rejected or failed session request is reported through `SESSION_CLOSED` and a `SessionError` from `wait_ready()`, which carries the response in place of the `H3_REQUEST_REJECTED` error code.
- **Session Headers**: Client `WebTransportSession.headers`, `SessionDiagnostics.headers`, and the `SESSION_PENDING` event data carry the complete request field section, pseudo-header fields included, as on the server.
- **Datagram Buffer Configuration**: Replaced `max_datagram_size`, which sized the datagram buffers without limiting a single datagram, with `datagram_send_buffer_size`, the byte capacity of the datagram send buffer, along with their `DEFAULT_*` constants.
- **Socket Addresses**: `local_addresses` and `remote_address` report IPv6 addresses as `(host, port, flowinfo, scope_id)`, preserving the flow information and scope ID, and `Address` is widened accordingly. IPv4 addresses remain `(host, port)`.
- **Certificate Generation**: Replaced `generate_self_signed_cert()` with `generate_server_cert()`, which renames `hostname` to `host`, takes the required `ca_certs`, `certfile`, and `keyfile` output paths, no longer creates directories or returns paths, and raises `OSError` subclasses on failure. Output file names derived from the host failed on Windows for IPv6 literals, wildcard names, and reserved device names.
- **UDP I/O**: Moved socket configuration and datagram I/O to `quinn-udp`, sending each transmit in one call with its segment size, ECN codepoint, and source IP, and read the sockets directly in the reactor in place of per-socket receive tasks.
- **Path MTU Discovery**: Enabled path MTU discovery on endpoints whose sockets prohibit IP fragmentation. Packets were previously fixed at 1200 bytes.
- **Endpoint Startup Errors**: Address resolution, socket binding, thread creation, and runtime creation failures are raised by the extension as `OSError` in place of `RuntimeError`, reporting the last bind error when no socket can be bound. A socket that cannot be registered with the runtime fails the startup instead of being skipped.
- **FFI Contract**: Incremented `ABI_VERSION` to 9 to accommodate the renamed, merged, and added opcodes and the extended session event payload.

### Removed

- **Optimistic Methods**: Removed `WebTransportClient.connect_optimistic()` and `WebTransportConnection.create_session_optimistic()`, superseded by `connect()` and `create_session()`.
- **Configuration Fields**: Removed `max_pending_capsules` and `resource_cleanup_interval` with their `DEFAULT_*` constants.
- **Diagnostics Fields**: Removed `handshake_completed` and `peer_max_datagram_frame_size` from `ConnectionDiagnostics`.

### Fixed

- **Request Target Validation**: Treated requests whose method or target is outside URI syntax as malformed. `:path` must be an absolute path with an optional query, the authority of `http` and `https` requests a non-empty host with an optional port taken from `:authority` or a single `Host` line, and the `:authority` of a plain CONNECT must include a port (RFC 9114, Sec. 4.3).
- **Client URL Handling**: Derived the host, authority, and path from the RFC 3986 form of the URL before name resolution, TLS, and the request, percent-decoding and lowercasing the host, omitting the default port, and removing dot-segments. URLs with non-ASCII characters, IPv6 zone identifiers, IPvFuture literals, or ports above 65535 raise `ClientError`, and `create_session()` fails for an authority or path outside URI syntax (RFC 9110, Sec. 4.2.3).
- **Session Request Rejection**: Reset session requests beyond the single-session limit without flow control, and requests not processed before a local `GOAWAY`, with `H3_REQUEST_REJECTED` instead of answering them with status 429 (Draft-17, Sec. 5.1; RFC 9114, Sec. 5.2).
- **GOAWAY Identifier**: Derived the sent `GOAWAY` identifier from the requests processed instead of the open sessions, so requests answered without a session are covered (RFC 9114, Sec. 5.2).
- **Capsule Processing**: Stopped reading the CONNECT stream between the request and the 2xx response, so bytes received before acceptance are no longer processed as capsules, and read capsules one at a time, making the handling of data after `WT_CLOSE_SESSION` independent of read batching (Draft-17, Sec. 3.2 & 6).
- **Unanswered Session Close**: Cancelled the request with `H3_REQUEST_CANCELLED` when a server session is closed before it is accepted or rejected, instead of ending the CONNECT stream without a response.
- **CONNECT Stream Termination**: Stopped receiving on the CONNECT stream with the abort code when a session is aborted and with `H3_NO_ERROR` instead of `H3_REQUEST_REJECTED` after a rejection response, closed the local side when the peer ends the stream cleanly, and completed a local close when the peer answers it with `WT_CLOSE_SESSION` or a reset (Draft-17, Sec. 6).
- **CONNECT Stream STOP_SENDING**: Answered `STOP_SENDING` on the CONNECT stream with `RESET_STREAM` carrying the peer's error code and moved the session to `Closing` instead of terminating it, so a `WT_CLOSE_SESSION` that follows still delivers its code and reason. Request streams whose receive part has ended are answered likewise (Draft-17, Sec. 6; RFC 9000, Sec. 3.5).
- **Terminated Session Streams**: Reset streams arriving for a terminated session with `WT_SESSION_GONE` and dropped its datagrams when the session had been accepted, rejected the streams of sessions never accepted with `WT_BUFFERED_STREAM_REJECTED`, and removed sessions as they close. The disposition previously depended on whether the periodic cleanup had run (Draft-17, Sec. 4.6 & 6).
- **Application Error Codes**: Restricted the session close code and reason to the content of `WT_CLOSE_SESSION` or a clean CONNECT stream end, instead of reporting HTTP/3 error codes in the same field. Sessions aborted or ended by connection termination report neither, a local close records the clamped code and truncated reason actually sent, and stream error codes outside the application range are left unset (Draft-17, Sec. 4.4 & 6).
- **Early Event Disposal**: Rejected buffered streams and dropped buffered datagrams as soon as their session request is refused, the connection terminates, or the server sends `GOAWAY`, instead of holding them until `early_event_ttl` expires.
- **Datagram Sends**: Answered `send_datagram()` with the result of the QUIC send, raising `DatagramError` when the datagram is too large, the send buffer is full, or datagrams are unsupported, instead of reporting success before the send against a size captured at handshake.
- **Datagram Settings**: Closed the connection with `H3_SETTINGS_ERROR` when `SETTINGS_H3_DATAGRAM` is neither 0 nor 1, and no longer when the datagram size captured at handshake is zero (RFC 9297, Sec. 2.1.1).
- **IP Fragmentation**: Set the Don't Fragment option on UDP sockets (RFC 9000, Sec. 14).

## [0.22.1] - 2026-11-11

This release completes the client handling of CONNECT responses and CONNECT stream termination, enforces field section limits in both directions, and applies received GOAWAY identifiers. It additionally retains events parsed before an HTTP/3 error and removes `WebTransportServer.serve_forever()` and `ProtocolError`.

### Added

- **Connection Diagnostics**: Added `peer_max_field_section_size` to `ConnectionDiagnostics`, reporting the `SETTINGS_MAX_FIELD_SECTION_SIZE` advertised by the peer.

### Changed

- **Configuration Errors**: QUIC configuration failures, including PEM file loading, raise `OSError` subclasses that preserve the I/O error kind in place of `ConfigurationError`.

### Removed

- **Server Blocking Loop**: Removed `WebTransportServer.serve_forever()`, superseded by `incoming_connections()`.
- **Protocol Exception**: Removed `ProtocolError`, which was never raised.

### Fixed

- **Parse Error Events**: Delivered the events parsed before an HTTP/3 error in the same read instead of discarding them.
- **Request Stream Reads**: Bounded request stream reads to the current frame until the final header section is received, so content and trailers no longer reset non-CONNECT requests, and treated a `HEADERS` frame after it as `H3_FRAME_UNEXPECTED` (RFC 9114, Sec. 4.1).
- **Client PUSH_PROMISE**: Validated `PUSH_PROMISE` received by a client before the final response by its push ID, closing the connection with `H3_ID_ERROR`, as no push is permitted, or with `H3_FRAME_ERROR` when the payload cannot hold a push ID, instead of rejecting the frame type (RFC 9114, Sec. 7.1 & 7.2.5).
- **Field Section Size**: Enforced `SETTINGS_MAX_FIELD_SECTION_SIZE` on the decoded field section size instead of the encoded `HEADERS` frame length, resetting the stream with `H3_MESSAGE_ERROR` when exceeded. Outgoing field sections are checked against the peer's limit: `create_session()`, `accept()`, and `reject()` fail before any state change, and requests whose response cannot fit are rejected with `H3_REQUEST_REJECTED` (RFC 9114, Sec. 4.2.2).
- **Field String Size**: Failed `create_session()`, `accept()`, and `reject()` before any state change when a field name or value exceeds the 65535-byte QPACK limit, instead of failing at encoding after the request was answered.
- **Encoding Failures**: Closed the connection with `H3_INTERNAL_ERROR` when encoding outgoing HTTP/3 data fails, instead of dropping it.
- **CONNECT Responses**: Established sessions on any 2xx status, skipped 1xx interim responses, rejected a `:status` that is not three digits with `H3_MESSAGE_ERROR`, and cancelled the CONNECT stream with `H3_REQUEST_CANCELLED` upon a final non-2xx response instead of terminating it with `H3_REQUEST_REJECTED` (RFC 9114, Sec. 4.1).
- **GOAWAY Handling**: Validated received `GOAWAY` frames, closing the connection with `H3_FRAME_ERROR` on a malformed payload and with `H3_ID_ERROR` when a client receives an identifier that is not a client-initiated bidirectional stream ID or an identifier exceeds the previous one. Session requests at or above the identifier are rejected with `H3_REQUEST_REJECTED` and their CONNECT streams cancelled with `H3_REQUEST_CANCELLED`, and requests deferred by the stream limit fail, instead of being left unanswered or reissued (RFC 9114, Sec. 5.2).
- **CONNECT Stream Termination**: Failed the session request or closed the session when its CONNECT stream is reset by the peer or aborted with an HTTP/3 stream error, instead of waiting for connection termination, and treated a CONNECT stream ending before the final response or with a truncated capsule as `H3_MESSAGE_ERROR` (RFC 9114, Sec. 4.1.2).
- **Request Admission**: Responded with status 501 instead of 400 to requests other than WebTransport extended CONNECT, rejected targets whose `:scheme` is not `https` with status 421, and matched the scheme and the upgrade token case-insensitively.
- **Session Limit**: Counted only sessions that are not closing or closed toward the session limit, and applied it only to admissible WebTransport requests.
- **Early Event Expiry**: Expired early events past `early_event_ttl` before replaying them and before admitting new early streams and datagrams against the buffering limits, instead of at the next periodic cleanup.
- **Flow Control on Accept**: Withheld `WT_DATA_BLOCKED` and `WT_STREAMS_BLOCKED` until the server responds, and evaluated them along with `WT_MAX_DATA` and `WT_MAX_STREAMS` on accept.

## [0.22.0] - 2026-11-07

This release aligns the implementation with the `draft-ietf-webtrans-http3-17` specification, validates HTTP/3 frames by type and stream state before their payloads are buffered, and makes the runtime relays lossless. It additionally merges request headers by field name and restricts configuration values to those the runtime can consume.

### Changed

- **Draft-17 Alignment**: Adopted the `draft-ietf-webtrans-http3-17` codepoint `0x20b8933b` for `SETTINGS_WT_ENABLED`. Connections with peers advertising only an earlier draft codepoint are closed with `WT_REQUIREMENTS_NOT_MET` (Draft-17, Sec. 9.2).
- **Configuration Naming**: Renamed `pending_event_ttl`, `max_connection_pending_events`, and `max_session_pending_events` to `early_event_ttl`, `max_connection_early_events`, and `max_session_early_events`, along with their `DEFAULT_*` constants, separating the early event mechanism from the session pending queues.
- **Configuration Values**: `ClientConfig` stores `headers` as a tuple of field pairs and `wt_available_protocols` as a tuple, accepting tuples for both. `ServerConfig` rejects `ssl.CERT_OPTIONAL`.

### Removed

- **Client Header Defaults**: Removed `WebTransportClient.set_default_headers()` and `ClientConfig.user_agent`. Request headers are supplied through `ClientConfig.headers` and the per-call `headers`, above the library default `User-Agent`.

### Fixed

- **Frame Admission**: Decided whether a frame is permitted on the control or request stream once its type is read, before its payload is buffered. Replaced the shared control frame size limit with per-type bounds, rejecting `CANCEL_PUSH`, `GOAWAY`, and `MAX_PUSH_ID` payloads longer than one varint with `H3_FRAME_ERROR` and `SETTINGS` exceeding the entry bound with `H3_EXCESSIVE_LOAD`, and discarded frames of unknown types as they arrive instead of buffering them against a size limit (RFC 9114, Sec. 7.1 & 9).
- **WT_STREAM Placement**: Rejected `WT_STREAM` anywhere other than the start of a bidirectional stream with `H3_FRAME_UNEXPECTED` without reading a frame length (Draft-17, Sec. 4.3).
- **Missing Settings**: Treated any first frame on the control stream other than `SETTINGS`, including `DATA`, as `H3_MISSING_SETTINGS` (RFC 9114, Sec. 6.2.1).
- **Request Frame Parsing**: Closed the connection with `H3_FRAME_ERROR` when a request stream ends inside a frame, ending the endless loop on a truncated `DATA` frame followed by FIN, and with `H3_FRAME_UNEXPECTED` on `DATA` before `HEADERS`. Frames following a zero-length frame in the same read are now processed (RFC 9114, Sec. 4.1 & 7.1).
- **QPACK Error Codes**: Reset the stream with `QPACK_DECOMPRESSION_FAILED` instead of closing the connection when a decoded field line exceeds the decoder length limit (RFC 9204, Sec. 7.4), and reported local encode failures as `ErrorCodes.LIB_INTERNAL_ERROR` instead of `QPACK_ENCODER_STREAM_ERROR`.
- **Pending Stream Events**: Delivered the events of peer-initiated streams buffered before session confirmation in order upon confirmation, instead of replaying only `StreamOpened` and discarding the rest, and continued replaying pending datagrams and streams when a replayed capsule drains the session (Draft-17, Sec. 4.6).
- **Runtime Relays**: Made the runtime command channel and event queue unbounded. The bounded event queue dropped request outcomes when full, and new requests were rejected based on its occupancy.
- **Configuration Validation**: Rejected NaN for `close_timeout`, `connect_timeout`, `connection_attempt_delay`, `read_timeout`, and `stream_create_timeout`, and bounded `keep_alive_interval`, `max_idle_timeout`, `early_event_ttl`, and `resource_cleanup_interval` to the QUIC millisecond varint range and `connection_receive_window`, `session_receive_window`, and `stream_receive_window` to `QUIC_VARINT_LIMIT`, so invalid values raise `ConfigurationError` at construction.
- **Request Header Merging**: Merged the library default, `ClientConfig.headers`, and the per-call headers by case-insensitive field name, each layer replacing all same-named fields of the layer below, instead of sending a field given at more than one layer as multiple field lines.
- **Final Event Delivery**: Held references to the tasks dispatching the final connection, session, and stream events until they complete, preventing their garbage collection before completion.
- **Event Emission**: Prevented `EventEmitter.emit_nowait()` from creating an unawaited dispatch coroutine when called without a running event loop.

## [0.21.1] - 2026-10-26

This release completes the HTTP/3 receive rules for server push and reserved frame types, tightens request and WebTransport field parsing, and exposes the owning connection of a session.

### Added

- **Session Connection**: Introduced `WebTransportSession.connection`, resolving the owning connection as `WebTransportStream.session` resolves its session.

### Changed

- **Session Resolution Errors**: `WebTransportStream.session` raises `SessionError` in place of `ConnectionError` when the session cannot be resolved.

### Removed

- **Session Remote Address**: Removed `WebTransportSession.remote_address`, superseded by `session.connection.remote_address`.

### Fixed

- **Server Push Frames**: Treated `MAX_PUSH_ID` received by a client as `H3_FRAME_UNEXPECTED` and a `MAX_PUSH_ID` that reduces the maximum push ID as `H3_ID_ERROR`, rejected `CANCEL_PUSH` and `MAX_PUSH_ID` payloads not containing exactly one push ID with `H3_FRAME_ERROR`, and rejected client-initiated push streams with `H3_STREAM_CREATION_ERROR` instead of `H3_ID_ERROR` (RFC 9114, Sec. 6.2.2, 7.1 & 7.2.7).
- **Reserved Frame Types**: Rejected the reserved HTTP/2 frame types on control and request streams with `H3_FRAME_UNEXPECTED` (RFC 9114, Sec. 7.2.8).
- **Protocol Negotiation Fields**: Combined repeated `WT-Protocol` and `WT-Available-Protocols` field lines before parsing, and parsed both as structured fields, ignoring parameters and requiring `WT-Protocol` to be a single String item (Draft-16, Sec. 3.3).
- **Request Validation**: Rejected `:path` values containing non-visible-ASCII bytes, and required `http` and `https` paths to start with `/` or be `*` with `OPTIONS` (RFC 9114, Sec. 4.3.1).
- **Datagram Quarter Stream ID**: Closed the connection with `H3_DATAGRAM_ERROR` when a received Quarter Stream ID exceeds 2^60-1 (RFC 9297, Sec. 2.1).

## [0.21.0] - 2026-10-23

This release establishes precise semantics, abstractions, and boundaries across the protocol stack. Protocol decisions are made solely by the Rust core, the connection, session, and stream objects act as thin handles of the facts the core delivers, the stream lifecycle follows the RFC 9000 state model, and components outside the protocol library's boundary are removed.

### Added

- **Incoming Connections and Sessions**: Introduced `WebTransportServer.incoming_connections()` and `WebTransportConnection.incoming_sessions()`, delivering each peer-initiated connection and session to exactly one consumer, and exported `WebTransportConnection` from the top-level package.
- **Datagram Reads**: Introduced `WebTransportSession.read_datagram()`, delivering received datagrams from the session's pending queue, bounded by `max_pending_datagrams`, in place of the `DATAGRAM_RECEIVED` event.
- **UDP Payload Size Configuration**: Introduced the `max_udp_payload_size` configuration field, bounded by `QUIC_MIN_UDP_PAYLOAD_SIZE_LIMIT` and `QUIC_UDP_PAYLOAD_SIZE_LIMIT` and serving as the upper bound of `max_datagram_size`.
- **Endpoint Properties**: Added `WebTransportServer.is_closed` and `WebTransportClient.local_addresses`.
- **Error Codes**: Added `ErrorCodes.QUIC_CRYPTO_ERROR_FIRST` and `ErrorCodes.QUIC_CRYPTO_ERROR_LAST`, bounding the TLS alert error range.
- **Runtime Support**: Declared Python 3.15 support in the package classifiers following its stable release.

### Changed

- **Stream Lifecycle**: Replaced `StreamState` with `StreamReceiveState` and `StreamSendState`, following the receive and send state machines of RFC 9000. Streams are released once both parts reach a terminal state, and stop, reset, and FIN-only write requests on released streams complete successfully (RFC 9000, Sec. 3).
- **On-Demand Stream Reads**: Removed the per-stream read buffer. Stream data is read from QUIC only for pending read requests, and session flow control consumption is counted on delivery to the application.
- **Thin Handle Model**: Reduced `WebTransportConnection`, `WebTransportSession`, and `WebTransportStream` to proxies of the facts delivered by the Rust core, removing `state`, `is_connected`, `can_read`, and `can_write`. Operations are forwarded to the core without local state checks, and request failures in the stream `read()`, `reset()`, `stop_receiving()`, and `close()` methods are raised instead of absorbed.
- **Protocol Core Ownership**: Moved `max_connections` enforcement into the Rust endpoint, failing outbound connects with `ErrorCodes.LIB_CONNECTION_LIMIT_EXCEEDED` and refusing inbound connections at the QUIC layer. Stream limit deferral and the creation of the local HTTP/3 control and QPACK streams are likewise decided by the protocol core.
- **Session Admission**: Extended `accept()` and `reject()` with response header fields, and replaced the `wt_protocol` property setter with an `accept()` argument. `reject()` is restricted to final non-2xx status codes and raises when the core fails the request, and both methods pass `SessionError` through unwrapped.
- **Header Field Validation**: Validated application-supplied header fields at the request entry points, rejecting invalid syntax, pseudo-headers, connection-specific fields, and fields generated by the core, instead of silently stripping pseudo-headers.
- **Stream API**: Renamed the bidirectional stream class to `WebTransportBidirectionalStream` and exposed `WebTransportStream` as the public base class. Renamed `is_remote` to `is_peer_initiated`, unified the read parameters `max_bytes`, `n`, and `limit` as `max_size` and `size`, and removed the `chunk_size` parameter from `write_all()`.
- **Connection API**: Renamed `graceful_shutdown()` to `close_gracefully()`, replaced `get_all_sessions()` with the `sessions` property, and changed the default `reason` of `close()` to `None`.
- **Diagnostics**: Renamed `diagnostics()` to `diagnose()` and restricted connection, session, and stream diagnostics to snapshots of protocol and lifecycle state, removing statistics, internal bookkeeping, and `active_streams`. Renamed `handshake_complete` to `handshake_completed` and the `local_data_*` fields to `data_*`, and exposed stream receive and send states with their error codes.
- **Configuration Model**: Made `ClientConfig` and `ServerConfig` frozen dataclasses validated at construction, with type checks on every field, in place of the separately invoked `validate()`. `BaseConfig` is now private.
- **Configuration Naming**: Renamed `quic_receive_window`, `quic_send_window`, `quic_stream_receive_window`, and `flow_control_window` to `connection_receive_window`, `connection_send_window`, `stream_receive_window`, and `session_receive_window`; `quic_max_concurrent_bidi_streams` and `quic_max_concurrent_uni_streams` to `max_streams_bidi` and `max_streams_uni`; `connection_idle_timeout` to `max_idle_timeout`; `max_stream_write_buffer_size` to `max_write_buffer_size`; `stream_creation_timeout` to `stream_create_timeout`; and `max_total_pending_events` to `max_connection_pending_events`, along with their `DEFAULT_*` constants.
- **URL Parsing Errors**: `WebTransportClient` raises `ClientError` for malformed URLs in place of `ValueError`.
- **Constant Naming**: Replaced `UDP_MAX_DATAGRAM_SIZE` (65535) with `QUIC_UDP_PAYLOAD_SIZE_LIMIT` (65527), and renamed `WT_SESSION_CONTROL_BIDI_STREAM_COUNT` and `DEFAULT_DEV_PORT` to `WT_SESSION_CONNECT_STREAM_COUNT` and `DEFAULT_BIND_PORT`.
- **Event Types**: Renamed `STOP_SENDING_RECEIVED` and `SESSION_REQUEST` to `STREAM_STOP_SENDING_RECEIVED` and `SESSION_REQUEST_RECEIVED`.
- **Event Emitter**: Narrowed `EventEmitter` to a dispatcher for the closed `EventType` set, with a parameterless constructor and `remove_all_listeners()` folded into `off()`.
- **Endpoint Startup**: Moved the thread-spawning endpoint construction off the event loop, with cancellation-safe startup and rollback of partially acquired resources.
- **FFI Contract**: Incremented `ABI_VERSION` to 8 to accommodate the renamed and removed opcodes and the consequent contiguous renumbering.
- **Dependency Maintenance**: Upgraded `webpki-roots` to 1.0.10, which removes the `emSign ECC Root CA - G3` root following the eMudhra intermediate CA key compromise.
- **Benchmark Suite**: Replaced the `uvloop` test dependency with the standard library event loop, and updated `BENCHMARK.md` with v0.21.0 results on the OSU Open Source Lab platform.
- **Documentation**: Added the OSU Open Source Lab to the README sponsors.

### Removed

- **Application Framework**: Removed the `framework` package (`ServerApp`, routing, and middleware) and the `SessionProtocol` type.
- **Resource Managers**: Removed the `manager` subpackage (`ConnectionManager`, `SessionManager`) and the `connection_manager` and `session_manager` properties.
- **Endpoint Statistics**: Removed `ServerStats`, `ServerDiagnostics`, `ClientStats`, `ClientDiagnostics`, the server and client `diagnostics()` methods, the health-threshold constants, and the `/status` endpoint of the interoperability server.
- **Endpoint Events and Representations**: Removed the `EventEmitter` base of `WebTransportServer` and `WebTransportClient`, and `__str__` and `__repr__` from the endpoint and handle classes.
- **Connection Surface**: Removed `WebTransportConnection.local_addresses`, `is_closing`, the `accept()` factory, and the public `execute_request()`.
- **Stream Acceptance Methods**: Removed `accept_bidirectional_stream()`, `accept_unidirectional_stream()`, and `SessionClosedError`; `incoming_bidirectional_streams()` and `incoming_unidirectional_streams()` end on session closure.
- **Event Surface**: Removed `Event.source`, `Event.timestamp`, and `Event.to_dict()`; `set_max_listeners()`, `get_event_history()`, `clear_history()`, `listener_count()`, `get_stats()`, `pause()`, `resume()`, `on_any()`, `off_any()`, `listeners()`, the `source` parameter of `emit()` and `emit_nowait()`, and the `condition` parameter of `wait_for()` from `EventEmitter`; and the `event_history_capacity`, `event_queue_capacity`, and `max_event_listeners` configuration fields with their `DEFAULT_*` constants.
- **Exception Surface**: Removed `AuthenticationError`, `CertificateError`, `FlowControlError`, and `HandshakeError`; `category`, `is_fatal`, `is_retriable`, `to_dict()`, and `details` from `WebTransportError`; and the unpopulated attributes `ConnectionError.remote_address`, `ServerError.bind_address`, `ClientError.url`, `DatagramError.datagram_size`, `DatagramError.max_size`, `ProtocolError.frame_type`, and `TimeoutError.operation`.
- **Configuration Surface**: Removed `alpn_protocols`, `log_level`, `max_stream_read_buffer_size`, `write_timeout`, `copy()`, `from_dict()`, `to_dict()`, `update()`, and `validate()`, along with `DEFAULT_ALPN_PROTOCOLS`, `DEFAULT_LOG_LEVEL`, `DEFAULT_MAX_STREAM_READ_BUFFER_SIZE`, `DEFAULT_WRITE_TIMEOUT`, and `ErrorCodes.WT_STREAM_BUFFER_EXCEEDED`.
- **Type Surface**: Removed `WebTransportProtocol` and the `AsyncContextManager`, `AsyncGenerator`, and `AsyncIterator` re-exports.

### Fixed

- **Cancellation Suppression**: Resolved a caller cancellation leak where `WebTransportConnection.close`/`.close_gracefully` and `WebTransportSession.close`/`.reject` caught `asyncio.CancelledError` and returned normally instead of re-raising it.
- **Read Cancellation**: Retained in-flight stream and datagram reads across caller cancellation, preventing the loss of data delivered to a cancelled read.
- **Stream Data Ordering**: Resolved out-of-sequence delivery of retransmitted QUIC stream chunks, which could corrupt stream payloads.
- **Critical Stream Closure**: Closed the connection with `H3_CLOSED_CRITICAL_STREAM` upon `RESET_STREAM` on a peer critical stream or `STOP_SENDING` on a local critical stream (RFC 9114, Sec. 6.2.1).
- **CONNECT Stream Termination**: Terminated the session upon `RESET_STREAM` or `STOP_SENDING` on its CONNECT stream, and stopped and reset the CONNECT stream of a rejected session request, rejecting its buffered streams (Draft-16, Sec. 6).
- **STOP_SENDING Response**: Reset the sending part with the peer's error code upon `STOP_SENDING` (RFC 9000, Sec. 3.5).
- **Stream Credit Accounting**: Returned stream credit for streams rejected from the pending queue, stopped credit replenishment for server sessions not yet accepted, re-signaled `WT_STREAMS_BLOCKED` after a partial release, and prevented binding streams to terminated sessions.
- **Protocol Negotiation**: Rejected an `accept()` whose `wt_protocol` is not one of the values in the request's `WT-Available-Protocols` (Draft-16, Sec. 3.3).
- **Request Validation**: Treated inbound connection-specific fields as malformed, accepted obs-text in field values, and validated request pseudo-headers by method, distinguishing plain and extended CONNECT and checking `Host` against `:authority` (RFC 9114, Sec. 4.2 & 4.3).
- **Settings Parsing**: Ignored setting identifier `0x0` instead of rejecting it alongside the reserved HTTP/2 identifiers (RFC 9114, Sec. 7.2.4.1).
- **Local Control Streams**: Closed the connection with `H3_GENERAL_PROTOCOL_ERROR` when the peer's stream limits do not allow the local HTTP/3 control and QPACK streams.
- **Connection Termination**: Extracted the close code from QUIC connection loss instead of reporting `0`, reported local closure to the protocol core, propagated the close code and reason to sessions, failed unanswered connect and session requests after closure, and defaulted connection close codes to HTTP/3 error codes.
- **GOAWAY Handling**: Sent `GOAWAY` with an RFC 9114 identifier, drained sessions in `close_gracefully()` only while connected, and failed unsent session requests upon a peer `GOAWAY` (RFC 9114, Sec. 5.2).
- **Endpoint Shutdown**: Closed connections through the protocol core on endpoint shutdown and joined the reactor thread so final close events reach Python. `WebTransportServer.close()` no longer skips teardown when `listen()` was never called or failed, and server and client teardown completes when a step raises.
- **Connection Racing**: Closed abandoned connection attempts that complete late instead of cancelling them, which could orphan a connection already established by the Rust engine.
- **Bind Address Reporting**: Applied the `listen()` host and port overrides to the server configuration.
- **Handle Resolution**: Resolved session and stream handles when their requests complete, so later close events can no longer invalidate the result. `ensure_ready()` resolves from the recorded establishment outcome, and standard client sessions record `ready_at`.
- **Session Rejection Status**: Reported the HTTP rejection status in a dedicated field instead of the session error code.
- **Context Manager Error Codes**: Mapped the propagating exception to the error code in `__aexit__` of `WebTransportConnection`, `WebTransportSession`, and `WebTransportReceiveStream`, instead of always closing with the default code.
- **Terminal Event Delivery**: Dispatched terminal close events before their `EventEmitter` closes, and made `EventEmitter.close()` await its cancelled background tasks.
- **Delimited Reads**: Enforced `max_size` in `readuntil()` when the separator is found, treating zero as no bytes allowed, consistent with `read()`.
- **QPACK Error Handling**: Skipped encoder cleanup after a failed initialization, and closed the connection with `QPACK_DECODER_STREAM_ERROR` when decoder stream input fails.

## [0.20.1] - 2026-07-22

This release resolves a peer stream credit leak in the flow control state machine and synchronizes the Rust toolchain to avoid a known upstream miscompilation.

### Changed

- **Toolchain Synchronization**: Upgraded the global Rust compiler toolchain to 1.97.1 across CI workflows, Read the Docs configuration, and local development environments to avoid a known LLVM miscompilation present in 1.97.0.
- **CI Test Matrix**: Extended Python version testing to include the 3.15 pre-release ahead of its general availability.
- **CI/CD Infrastructure**: Migrated inter-step version propagation in the image publishing workflow from environment variables to scoped step outputs.
- **Code Style**: Refactored early-return guards in the transport and protocol layers to use `let-else`, and removed a redundant debug-only assertion in stream direction resolution.
- **Test Suite**: Standardized assertion failure messaging, test-data string casing, and log message formatting across the Rust and Python test suites.
- **Documentation**: Standardized the project tagline across the codebase to omit the "for Python" qualifier.

### Fixed

- **Stream Credit Leak**: Resolved a peer stream credit leak where `flush_blocked_writes` failed to detect streams closed during a flush and `prune_closed_streams` bypassed the centralized closed-stream handler, both skipping the replenishment notification owed to the peer.

## [0.20.0] - 2026-07-14

This release marks the definitive alignment of the implementation with the `draft-ietf-webtrans-http3-16` specification, introducing optimistic session establishment with bounded pending-queue buffering and migrating flow control, settings, and termination semantics to the updated normative requirements. It additionally hardens the software supply chain across build and CI environments.

### Added

- **Optimistic Session Establishment**: Introduced an optimistic client establishment path, exposing `connect_optimistic()`, `create_session_optimistic()`, and `ensure_ready()`. Sessions are instantiated in the `Connecting` state upon CONNECT stream binding, surfaced via a new `SESSION_PENDING` event, and resolved to user handles before the CONNECT response arrives, permitting stream creation and data transmission while awaiting confirmation (Draft-16, Sec. 3.2 & 4.6).
- **Pending Queue Buffering**: Implemented per-session buffering of capsules, datagrams, and streams received prior to session confirmation, bounded by the new `max_pending_capsules`, `max_pending_datagrams`, and `max_pending_streams` configuration limits. Overflow enforcement rejects streams with `WT_BUFFERED_STREAM_REJECTED`, drops datagrams, and terminates sessions with `H3_EXCESSIVE_LOAD`. Deferred `StreamOpened` emission and confirmation-time replay guarantee that no stream event precedes its opening notification (Draft-16, Sec. 4.6).
- **Supply Chain Auditing**: Integrated `cargo-deny` and `pip-audit` into continuous integration pipelines to enforce license compliance, block wildcard dependencies, and prevent known CVEs.

### Changed

- **Flow Control Capsule Semantics**: Migrated to the strictly monotonic limit progression model. `WT_MAX_DATA` and `WT_MAX_STREAMS` capsules that do not increase the previously received limit now terminate the session with `WT_FLOW_CONTROL_ERROR`, superseding the former tolerance of equal values. Remapped the error code for Maximum Streams values exceeding 2^60 from `H3_DATAGRAM_ERROR` to `WT_FLOW_CONTROL_ERROR` and extended payload validation to `WT_STREAMS_BLOCKED` capsules (Draft-16, Sec. 5.6.2-5.6.4).
- **Session Termination Semantics**: Adopted the newly specified receiver dispositions for `WT_CLOSE_SESSION` capsules. Reason strings exceeding 1024 bytes or containing invalid UTF-8 now terminate the session with `H3_MESSAGE_ERROR` instead of undergoing lossy truncation, and receipt is now acknowledged with a `STOP_SENDING` carrying `WT_SESSION_GONE` (Draft-16, Sec. 6).
- **Graceful Shutdown Semantics**: Permitted datagram transmission during the `Draining` state in accordance with the explicit allowance introduced for draining sessions (Draft-16, Sec. 4.7).
- **Settings Validation**: Enforced client-side rejection of `SETTINGS_WT_ENABLED` values greater than 1 as an `H3_SETTINGS_ERROR` connection error (Draft-16, Sec. 3.1).
- **Session Rejection Status**: Aligned the application framework's unrouted session rejection status with the updated specification, responding with status 405 instead of 404 (Draft-16, Sec. 3.2).
- **Session Lifecycle Guards**: Synchronized session state validation with the introduced `Connecting` lifecycle, adding a uniform guard to the stream send path, enforcing idempotent terminal-state handling in session aborts, and cascading stream teardown upon rejection to cover streams buffered prior to the accept decision.
- **FFI Contract**: Incremented `ABI_VERSION` to 7 to accommodate the `USER_CREATE_SESSION_OPTIMISTIC` opcode insertion and the consequent renumbering of subsequent user opcodes.
- **TLS Material Loading**: Modernized certificate and private key file loading in the Rust engine by adopting the `PemObject` trait, eliminating deprecated stream APIs and the `rustls-pemfile` dependency.
- **Toolchain Synchronization**: Upgraded the global Rust compiler toolchain across CI workflows, Read the Docs configuration, and local development environments.
- **Dependency Maintenance**: Upgraded the QUIC protocol state machine (`quinn-proto`), indirect cryptographic dependencies, and the vendored `ls-qpack` C library for HTTP/3 header compression to current secure versions.
- **Contribution Governance**: Revised contribution guidelines and security policies to mandate local auditing and document the CI supply chain enforcement.

### Fixed

- **Session Termination Compliance**: Enforced the pre-existing mandate to close or reset the CONNECT stream upon receiving a `WT_CLOSE_SESSION` capsule, responding with a FIN, and reset the stream with `H3_MESSAGE_ERROR` when capsules arrive after closure.

## [0.19.1] - 2026-06-27

This release focuses on optimizing the I/O reactor hot path for high-throughput transmission, redefining testing boundaries for deterministic execution, and decoupling the CI/CD architecture.

### Added

- **Cross-Platform Artifacts**: Expanded the pre-compiled binary distribution matrix (wheels) to include native support for Linux (aarch64), macOS (Universal2), and Windows (x86_64, aarch64).

### Changed

- **Reactor Optimization**: Optimized the Tokio reactor by pre-evaluating and caching the IP address family (`BoundSocket`). This eliminates `local_addr()` system call overhead within the `send_transmit` hot path, improving UDP datagram throughput.
- **CI/CD Architecture**: Decoupled continuous integration and delivery responsibilities. Migrated artifact compilation and PyPI deployment to GitHub Actions (upgrading to OIDC-secured trusted publishing). Optimized the internal GitLab CI pipeline utilizing DAG scheduling for rapid baseline validation.
- **Test Discovery Isolation**: Refined `pytest` discovery heuristics in `pyproject.toml` to explicitly exclude `tests/e2e` and `tests/integration`. This structurally isolates pure deterministic state machine unit tests from environment-sensitive I/O suites during default execution.
- **Toolchain Upgrades**: Upgraded core build and testing dependencies to ensure ABI compatibility and pipeline stability, including `maturin` (>=1.14.1), `pytest` (>=9.1.1), and `pytest-asyncio` (>=1.4.0).

### Fixed

- **GHCR Image Provenance**: Explicitly disabled SLSA provenance attestation (`provenance: false`) in the Docker buildx configuration to resolve multi-architecture manifest parsing failures and unknown layer generation in the GitHub Container Registry.

## [0.19.0] - 2026-06-17

This release focuses on automating session flow control semantics, decoupling underlying QUIC transport configurations from application-layer quotas, and stabilizing graceful shutdown lifecycles across the IPC boundary. It additionally establishes rigorous performance benchmarking baselines and streamlines the internal memory model and API type boundaries.

### Changed

- **Flow Control Automation**: Enforced unconditional automatic credit allocation when session flow control is enabled. Removed manual `grant_data_credit` and `grant_streams_credit` APIs, associated configuration flags, and protocol events. Incremented the FFI `ABI_VERSION` to 6 to reflect the compacted instruction layout.
- **Transport Configuration**: Introduced fine-grained QUIC flow control window parameters (`quic_receive_window`, `quic_send_window`, `quic_stream_receive_window`) to directly expose and manage underlying transport sizing without session-level interference.
- **Memory & State Optimization**: Optimized the `TransportEndpoint` by pre-allocating a `handles_workspace` to eliminate repeated heap allocations during connection polling. Calibrated default I/O buffers, concurrent stream limits, and QPACK table capacities to align with standard protocol profiles.
- **Protocol Constants & Types**: Renamed `QUIC_MAX_STREAM_ID` to `QUIC_VARINT_LIMIT` to accurately reflect RFC 9000 encoding constraints. Replaced redundant type aliases with native Python types across the API boundary and refactored URL parsing to utilize a strongly-typed `_ConnectionTarget` dataclass.
- **Telemetry Alignment**: Updated transmission error logging to emit the `sys_socket` event domain instead of `udp_datagram`, strictly adhering to the structured telemetry DSL for precise L4 origin tracking.
- **Benchmark Methodology**: Refactored the performance test suite to isolate protocol state machine overhead from event loop contention. Scaled steady-state load profiles (e.g., 100MB stream payloads, 30,000 datagram bursts) and utilized a deterministic UDP socket readiness probe for objective metric extraction.

### Fixed

- **Cross-Layer Flow Control**: Resolved a stream allocation stall in specific edge cases by strictly decoupling L4 physical concurrency constraints from L7 session quotas, mapping QUIC stream limits directly.
- **Shutdown Determinism**: Prevented premature resource deallocation during endpoint shutdown by migrating `EndpointController.close` to an asynchronous coroutine bounded by `_IPC_CLOSE_TIMEOUT`. Enforced terminal `flush_transmits()` execution in the Tokio reactor prior to cross-thread waker notification.
- **Session Protocol Compliance**: Enforced state machine boundaries to prohibit the generation and emission of flow control capsules when session-level flow control is disabled.

## [0.18.1] - 2026-05-31

This release focuses on optimizing transport I/O throughput, refining internal state data structures, and enforcing explicit HTTP/3 authority semantics across the API boundary.

### Changed

- **Transport I/O Optimization**: Implemented UDP transmit batching with a user-space segmentation fallback, and introduced a bounded receive-side polling loop to process datagrams per reactor iteration.
- **State Machine Optimization**: Migrated internal protocol routing tables to non-cryptographic hash maps to reduce CPU cycles required for integer-key lookups across the core state machines.
- **Concurrency Control**: Introduced a queuing mechanism for stream and session requests to manage QUIC resource limits and backpressure, replacing the previous immediate failure path.
- **HTTP/3 Semantics**: Restructured the client URL parser and FFI contract to explicitly extract and propagate the `:authority` pseudo-header, decoupling it from dynamic header parsing.

### Fixed

- **Memory Management**: Cleared internal send buffers upon stream termination to prevent memory accumulation.
- **Data Integrity**: Enforced strictly ordered byte reads (`recv.read(false)`) at the QUIC transport layer to maintain data sequence integrity.

## [0.18.0] - 2026-05-26

This release focuses on optimizing the datagram transmission pipeline, hardening protocol state machines, and enforcing strict compliance with WebTransport binary encoding specifications.

### Changed

- **CI/CD Infrastructure**: Upgraded continuous integration runners to Ubuntu 26.04 and migrated test container base images to Debian 13 (Trixie). Established CPython 3.14 as the default testing runtime and explicitly pinned the existing Rust 1.93.1 compiler requirement via `rust-toolchain.toml` to enforce build determinism.
- **Datagram Pipeline Optimization**: Restructured the datagram encoding lifecycle to eliminate intermediate heap allocations within the protocol engine. Segmented headers and payloads are now concatenated strictly at the transport adapter boundary to satisfy contiguous memory constraints of the underlying QUIC layer.
- **State Machine Hardening**: Transitioned stream I/O validations to an explicit whitelist strategy, securely rejecting operations incongruent with topological directionality. Introduced a unified `abort` pipeline for fail-fast termination and safe buffer sanitization during cascading closures.
- **Header Processing Efficiency**: Replaced redundant header cloning with in-place mutations (`extend_from_slice`) and enforced strict HTTP/3 pseudo-header (`:`) filtering during session creation to guarantee QPACK encoding compliance.
- **Execution Flow Flattening**: Refactored connection closure routines utilizing strict guard clauses to prevent implicit execution fallthroughs and dangling side-effects in terminal states.

### Fixed

- **Protocol Encoding Compliance**: Corrected `CLOSE_SESSION` capsule serialization to utilize a fixed 32-bit big-endian integer for application error codes, eliminating the non-compliant variable-length integer (`varint`) implementation.
- **Type Boundary Enforcement**: Constrained WebTransport application error codes strictly to `u32` at the protocol utility boundary, natively enforcing architectural limits at the type level and neutralizing redundant runtime capacity validations.
- **TLS Exporter Standardization**: Overhauled the keying material export context to strictly comply with protocol specifications, injecting the mandatory `EXPORTER-WebTransport` label and enforcing `u8` bounds on length parameters.
- **Memory Leak Eradication**: Resolved resource leakage vectors within the `early_event_buffer` during unaccepted session teardowns, and restricted `stream_map` routing table allocations strictly to valid parent session scopes.
- **MTU Overflow Prevention**: Integrated dynamic `varint_size` deductions for Quarter Stream ID headers to accurately restrict maximum application payloads, preventing downstream packet size overflows and silent drop errors.
- **Control Frame Throttling**: Implemented strict debouncing heuristics within the session flow control evaluator to mitigate redundant control-frame storms during capacity threshold saturation.

## [0.17.1] - 2026-05-09

This release resolves initialization race conditions, asynchronous task memory leaks, and Windows NT kernel compatibility issues to stabilize the core runtime environment.

### Fixed

- **Windows Compatibility**: Resolved MSVC compilation failures and IOCP runtime regressions on Windows NT kernels. Enforced strict Rust-native enumeration layouts via `rustified_enum` in the FFI generation pipeline to resolve `i32`/`u32` ABI mismatches within the QPACK layer. Migrated the internal IPC waker to a bidirectional `socketpair` mechanism, replacing the unsupported `add_reader` pipe dependency to establish compatibility with the `ProactorEventLoop`.
- **Reactor Initialization Sync**: Resolved initialization race conditions by implementing a synchronous handshake (`mpsc::sync_channel` and `py.detach`) during `PyEndpoint` instantiation, ensuring the background Tokio reactor is fully operational before releasing the Python thread.
- **Asynchronous Task Leaks**: Resolved memory leaks during task cancellations. Unified the request dispatching architecture via an `execute_request` abstraction and an `event_factory` closure pattern. This structural refactoring guarantees `Future` teardown upon `CancelledError` or `TimeoutError` and prevents event loop pollution from isolated background exceptions.
- **Protocol Observability**: Addressed silent failures in the HTTP/3 transport layer by explicitly closing QUIC connections with defined error codes upon control stream creation failures. Standardized exception handling across the API layer to suppress expected channel closure warnings while preserving tracebacks for unrecoverable failures.

## [0.17.0] - 2026-04-29

This release advances the core protocol engine by extending zero-copy constraints to exception payload transmission across the FFI boundary and HTTP/3 frame ingestion. It further fortifies memory safety boundaries and deterministic observability, eliminating residual application-layer abstractions to establish a strictly functional, side-effect-free observation layer.

### Added

- **Runtime Support**: Extended continuous integration infrastructure and test matrices to support the Python 3.14 execution environment.

### Changed

- **Zero-Copy Expansion**: Extended the existing zero-copy architecture to encompass exception payload transmission across the FFI boundary and the HTTP/3 data plane (`Cow<'static, str>`, `BytesMut`). Minimized avoidable dynamic heap allocations across the protocol state machine to reduce exposure to allocation-based DoS amplification vectors.
- **Architectural Encapsulation**: Relocated core client and server implementations to the root namespace. Deepened data hiding by privatizing internal fields within Rust protocol entities (`Stream`, `Session`, `Connection`) and consolidating initialization via `SessionParams` and `ConnectionParams`.
- **State Machine Refinement**: Pruned obsolete connection states (`Failed`, `Draining`) and transitioned to an orthogonal `peer_goaway_received` evaluation matrix. Upgraded H3 settings parsing to utilize a strongly typed `H3Settings` struct. Synchronized FFI event opcodes utilizing a strict "Verb + Noun" semantic taxonomy.
- **Telemetry & Observability**: Advanced system-wide telemetry by enforcing a structured Domain-Specific Language (DSL) for all system events. Realigned the Rust observation layer to a purely side-effect-free model, strictly deferring error evaluations and string formatting to the FFI boundary to ensure constant-cardinality observability.
- **Identifier Semantics**: Migrated runtime resource identifiers from dynamic strings (`connection_id`) to scalar integers (`connection_handle` as `u64`), enforcing structural decoupling from network-layer concepts and inherently eliminating associated instantiation overhead.
- **Protocol Nomenclature**: Transitioned stack-wide terminology from the generic `subprotocol` field to `wt_protocol` and `wt_available_protocols` to explicitly differentiate application-layer negotiation from underlying TLS ALPN mechanisms.
- **Namespace Alignment**: Renamed the internal Rust crate to `pywebtransport-engine` and the FFI extension to `_pywebtransport` to strictly conform with PEP 8 C-extension encapsulation standards.
- **Repository Infrastructure**: Updated continuous integration pipelines, repository configurations, and documentation templates to maintain structural consistency.

### Removed

- **Application-Layer Abstractions**: Purged legacy `messaging/` and `serializer/` sub-packages, orchestration modules (`cluster`, `fleet`, `reconnecting`), and associated optional dependencies (`msgpack`, `protobuf`) to enforce a minimalist, transport-focused scope.
- **Legacy Wrappers & Configurations**: Removed internal dependencies on `pywebtransport.utils`. Stripped transient state snapshots, redundant middleware configurations (`create_logging_middleware`), and retry-specific attributes from the `ClientConfig` contract.

### Fixed

- **QPACK Memory Safety**: Mitigated Use-After-Free (UAF) and Out-Of-Bounds (OOB) memory access conditions during FFI buffer reallocation. Integrated `abandon_header_block` synchronization to prevent memory leaks and state corruption during anomalous stream resets.
- **Memory Exhaustion Defenses**: Enforced `SETTINGS_MAX_FIELD_SECTION_SIZE` (0x06) and `CONTROL_FRAME_SIZE_LIMIT` to synchronously abort oversized payloads, preventing Parser Amplification and Allocation DoS vectors within the HTTP/3 setting parsing logic.
- **Protocol Injection Protection**: Enforced strict printable ASCII validation across the subprotocol encoding phase, explicitly rejecting non-compliant payloads to prevent protocol injection and state desynchronization.

## [0.16.1] - 2026-03-16

This release streamlines the FFI configuration boundary, resolves mTLS trust chain configuration issues, and delegates connection lifecycle management to the Python asynchronous runtime. It requires explicit configuration instantiation, corrects HTTP header prioritization, and removes runtime I/O from diagnostic paths.

### Changed

- **Lifecycle Delegation**: Decoupled application-layer semantics (HTTP headers, ALPN subprotocols, timeout parameters, and retry backoff multipliers) from the internal Rust `TransportConfig`. Lifecycle orchestration is now managed by the Python `asyncio` layer, reducing cross-boundary state synchronization.
- **Configuration Strictness**: Removed implicit zero-configuration defaults for server initialization. `ServerConfig`, `WebTransportServer`, and `ServerApp` now require explicit cryptographic parameter injection (`certfile`, `keyfile`) at instantiation to ensure validation prior to binding.
- **Header Priority Chain**: Refactored `WebTransportClient` connection initialization to enforce a three-tier hierarchical merge strategy for HTTP headers (Global Config -> Instance Defaults -> Per-Request Parameters), resolving global configuration shadowing.
- **Diagnostic Observability**: Removed blocking disk I/O operations (certificate file existence verifications) from the `ServerDiagnostics` polling path. Diagnostic data generation is now strictly memory-bound, reducing context-switching overhead during observability polling.

### Fixed

- **mTLS Verification Lifecycle**: Resolved a defect in server-side mutual TLS (mTLS) where client certificates were rejected due to an unpopulated `RootCertStore`. The configuration layer now correctly maps `ca_certs` to the underlying `WebPkiClientVerifier` to establish the strict trust chain.
- **Client Certificate Fallback**: Implemented a deterministic fallback hierarchy for client-side X.509 certificate validation. The engine evaluates user-provided CA bundles, falling back to the host OS native certificate store (`rustls-native-certs`), and finally to `webpki-roots` to support minimal containerized environments.

## [0.16.0] - 2026-03-13

This release marks a definitive alignment with the `draft-ietf-webtrans-http3-15` specification, introducing foundational protocol features including Application Protocol Negotiation (ALPN) and TLS Keying Material Exporters. It comprehensively hardens the internal state machine against resource exhaustion and protocol semantic violations by establishing strict flow control boundaries and isolating stream-level errors, alongside zero-cost memory optimizations across the FFI layer.

### Added

- **Application Protocol Negotiation**: Implemented WebTransport ALPN capabilities utilizing zero-allocation HTTP Structured Fields (RFC 9651) for the `WT-Available-Protocols` and `WT-Protocol` headers. The client strictly aborts the session with `WT_ALPN_ERROR` (0x0817B3DD) if protocol negotiation criteria are unsatisfied (Draft-15, Sec. 3.3).
- **TLS Keying Material Exporters**: Integrated support for TLS exporters (RFC 8446) scoped to individual WebTransport sessions. Cryptographic context derivation correctly prefixes the application-supplied context with the mandatory 64-bit big-endian Session ID (Draft-15, Sec. 4.8).
- **Protocol Constants Alignment**: Standardized the upgrade token to `webtransport-h3` and registered core capability constants including `SETTINGS_WT_ENABLED` (0x2c7cf000), `WT_REQUIREMENTS_NOT_MET` (0x212c0d48), and `WT_ALPN_ERROR` (Draft-15, Sec. 9).

### Changed

- **Session Lifecycle Abstraction**: Elevated session admission control directly to `WebTransportSession.accept()` and `WebTransportSession.reject()`, encapsulating HTTP/3 frame orchestration. The `ServerApp` routing layer now utilizes `reject()` natively to emit HTTP status codes (e.g., 404, 403) and dynamically inject negotiated subprotocols (Draft-15, Sec. 3.2).
- **Protocol Error Isolation**: Architected `WebTransportError::Stream` to decouple localized semantic violations from fatal connection drops. Parsing failures for HTTP headers or HTTP capsules now strictly map to stream-level `H3_MESSAGE_ERROR` closures rather than collapsing the entire connection multiplexer (RFC 9114, Sec. 4.1.2 & 8; RFC 9297, Sec. 3.3).
- **Resource Exhaustion Limits**: Implemented strict, immediate abort mechanisms (`WT_FLOW_CONTROL_ERROR`) against peers attempting to bypass advertised `local_max_data` bounds, exceed concurrency limits (`local_max_streams_uni` / `local_max_streams_bidi`), or illegally reduce previously granted flow control limits (Draft-15, Sec. 5.4 & 5.6).
- **Flow Control Negotiation Fallback**: Enforced a strict fallback concurrency limit (maximum 1 session) when peers fail to negotiate bidirectional flow control intent via `SETTINGS`. Flow-control-specific capsules received in this state are explicitly dropped to prevent state corruption (Draft-15, Sec. 5.1).
- **Zero-Cost Hot Path Parsing**: Refactored high-frequency internal HTTP/3 parsers to consume raw `&[u8]` slices instead of reference-counted `&Bytes`, neutralizing Atomic Reference Counting (ARC) overhead. Additionally optimized datagram encoding to consume payload `Bytes` by value, eliminating redundant reference cloning.

### Fixed

- **Application Error Masking**: Eliminated internal transport error leakage during `RESET_STREAM` and `STOP_SENDING` events. The engine now enforces strict bounds checks on incoming HTTP/3 error codes, safely masking out-of-bounds variants to preserve cleanly isolated application semantics (Draft-15, Sec. 4.4).
- **Zombie Stream Mitigation**: Enforced rigorous frame gating on closed or draining `CONNECT` streams. Any arbitrary `DATA` frames injected into these inactive control channels are summarily rejected via `H3_MESSAGE_ERROR` resets (Draft-15, Sec. 6).
- **Capsule Boundary Enforcement**: Fixed boundary validation by explicitly mapping `Maximum Streams` capsule values exceeding the protocol-defined upper bound of 2^60 to an `H3_DATAGRAM_ERROR` connection closure (Draft-15, Sec. 5.6.2).

## [0.15.1] - 2026-03-09

This release focuses on protocol engine robustness, configuration determinism, and CI strictness. It resolves memory exhaustion vulnerabilities by bounding early event buffers, rectifies hardcoded timeout regressions by externalizing lifecycle configurations across the transport stack, prunes obsolete protocol constants to improve maintainability, and enforces strict zero-regression testing baselines.

### Changed

- **Timeout Externalization**: Replaced hardcoded timing constants across the transport layer with configuration-driven properties, enabling dynamic lifecycle management for early event time-to-live and connection closure operations.
- **Protocol Token Isolation**: Extracted the literal `b"webtransport"` byte slice into a dedicated `UPGRADE_TOKEN_WEBTRANSPORT` constant to safely isolate future IETF protocol draft variations.
- **Coverage Enforcement**: Locked Codecov project and patch targets to an absolute 100% baseline with 0% tolerance to permanently secure continuous integration standards against regressions.

### Removed

- **Constant Pruning**: Eliminated unused application-layer HTTP constants from the core transport module to minimize the internal API surface.

### Fixed

- **Buffer Capacity Enforcement**: Implemented `max_pending_events_per_session` and `max_total_pending_events` limits within the connection state machine. Overflowing datagrams are safely discarded, and excess streams are explicitly rejected with `ERR_WT_BUFFERED_STREAM_REJECTED` to mitigate memory exhaustion vulnerabilities.

## [0.15.0] - 2026-03-07

This release executes an architectural transition by migrating L4 socket multiplexing and L7 I/O operations from the Python `asyncio` event loop into an autonomous threaded reactor within the Rust core. It establishes a lock-free Inter-Process Communication (IPC) boundary, significantly mitigating Global Interpreter Lock (GIL) contention by offloading cryptography and protocol state machine execution to the background thread. The high-level Python API is concurrently updated to utilize asynchronous generators for stream ingestion.

### Added

- **Threaded Reactor Integration**: Implemented `EndpointController` to establish a lock-free asynchronous command-event pipeline between Python and the Rust core. This includes edge-triggered cross-thread notifications via `os.pipe()` and a strict Two-Phase Teardown mechanism to guarantee safe file descriptor deallocation upon terminal `REACTOR_SHUTDOWN` events.
- **Asynchronous Stream Ingestion**: Introduced `incoming_bidirectional_streams()` and `incoming_unidirectional_streams()` to `WebTransportSession`, utilizing `asyncio.Queue` and async generators for backpressure-aware stream consumption.
- **Deterministic Iterator Termination**: Introduced `SessionClosedError` to safely implement the Poison Pill pattern, ensuring deterministic termination of asynchronous stream generation loops upon session closure.
- **Lock-Free FFI Boundaries**: Replaced GIL-bound state management in the Rust FFI with lock-free concurrency primitives (`ArrayQueue`, `mpsc`), enabling fully autonomous execution of the protocol state machine in the background thread.

### Changed

- **Application Entry Points**: Re-architected `WebTransportClient` and `WebTransportServer` to delegate all L4 socket multiplexing and server-side address resolution to the Rust core, replacing the Python-bound `EndpointDriver` with the IPC-driven `EndpointController`.
- **ABI Contract Upgrade**: Updated the FFI application binary interface to version 2, replacing legacy synchronous L4 I/O instructions with decoupled asynchronous command-event opcodes.
- **Zero-Copy Memory Constraints**: Restricted `UserSendDatagram` payload validation in `conversion.rs` and `events.py` to strictly accept a singular contiguous `Buffer`, preventing implicit memory reallocation overhead at the FFI boundary.
- **Proxy State Decoupling**: Refactored connection and stream proxy objects to eliminate localized shadow state machines; runtime lifecycles are now strictly derived from the unidirectional stream of protocol events.
- **Domain Utility Scope**: Relocated `resolve_host` to client-specific utility modules, reflecting the architectural delegation of server-side bind resolution to the Rust environment.
- **Topology Exposure**: Replaced the scalar `local_address` property across all endpoints with the `local_addresses` sequence to accurately reflect dual-stack (IPv4/IPv6) concurrent bindings managed by the backend reactor.

### Removed

- **Python Socket Dependencies**: Removed all L4 physical socket dependencies (`asyncio.DatagramTransport`) and legacy asynchronous adapter factories (`create_client`, `create_server`) from the Python API layer.
- **Legacy Driver Subpackage**: Deleted the entire `_driver` subpackage as its I/O loop responsibilities are now completely absorbed by the Rust threaded reactor.

## [0.14.1] - 2026-03-01

This release implements asynchronous DNS resolution to support hostname-based connections, establishing Happy Eyeballs connection racing for clients and sequential bind fallbacks for servers, alongside stricter cryptographic boundaries within the Rust core.

### Added

- **Asynchronous DNS Resolution**: Implemented the `resolve_host` utility to provide non-blocking, dual-stack hostname resolution within the `asyncio` event loop.
- **Happy Eyeballs Concurrency**: Implemented a staggered connection racing mechanism within `WebTransportClient` to concurrently evaluate multiple resolved IP addresses.
- **Racing Configuration**: Exposed the `connection_attempt_delay` parameter in `ClientConfig` via the FFI boundary to provide deterministic control over the connection stagger interval.

### Changed

- **Server Bind Fallback**: Refactored `WebTransportServer.listen` to sequentially attempt socket binding across all resolved IP addresses, establishing resilience in dual-stack configurations.
- **Cryptographic Isolation**: Extracted X.509 certificate loading and verification logic from the QUIC transport configuration into a dedicated `tls/certificate.rs` module to enforce structural separation of concerns.

## [0.14.0] - 2026-02-27

This release executes a fundamental architectural transition by migrating the core QUIC and network multiplexing layers from the Python-based `aioquic` library to a pure Rust Sans-I/O implementation utilizing `quinn-proto`. This design deeply integrates the Rust protocol state machine with Python's `asyncio` single-threaded reactor model, eliminating cross-language serialization overhead and establishing a lock-free I/O pipeline for maximized concurrency.

### Added

- **Rust Transport Multiplexer**: Implemented `TransportEndpoint` and `TransportConnection` in Rust to natively manage L4 UDP routing, cryptographic handshakes, and per-connection state machines, decoupling protocol logic from Python task lifecycles.
- **FFI Application Binary Interface (ABI)**: Introduced a lightweight, `u8` opcode-based tagged-tuple ABI (`abi.rs`, `abi.py`) augmented with strict initialization version guards (`ABI_VERSION`) to facilitate safe, zero-serialization cross-language communication.
- **Python Datagram Driver**: Implemented `_driver.EndpointDriver` extending `asyncio.DatagramProtocol` to serve as a unified, lock-free I/O and monotonic timeout scheduling bridge.
- **Zero-Copy Memory Management**: Utilized pre-allocated transmission workspaces for UDP datagram dispatching and implemented zero-copy receive buffering via chunk borrowing to minimize memory allocation overhead across the FFI boundary.
- **Cross-Language Time Synchronization**: Implemented `TimeMapper` in the FFI layer to strictly synchronize Python's monotonic event loop time (`f64`) with Rust's `Instant`, preventing clock drift in protocol timers.

### Changed

- **Client and Server Multiplexing**: Refactored `WebTransportClient` and `WebTransportServer` into singletons that multiplex multiple logical connections over a single underlying UDP socket (`DatagramTransport`) and driver instance, significantly reducing OS file descriptor consumption.
- **Diagnostic FFI Mapping**: Eliminated `serde_json` serialization across the FFI boundary by dynamically mapping Rust diagnostic structs directly to Python dictionaries via PyO3.
- **Stream State Enforcement**: Hardened QUIC stream state machines by strictly validating directionality before emitting `RESET_STREAM` or `STOP_SENDING` frames, and implemented precise partial-write flow control via `SendBuffer` queues.
- **Build Toolchain**: Upgraded the `maturin` build backend to the latest version in `pyproject.toml` to enforce modern PyO3 integration standards and optimize cross-compilation stability.

### Removed

- **Aioquic Dependency**: Completely removed `aioquic` from the project's core dependencies and eradicated all associated Python-side protocol task lifecycles.
- **Legacy Transport Adapters**: Deleted the entire `_adapter` package, replacing it with the newly architected native driver layer.
- **Unread Data Mechanism**: Deprecated and removed the legacy `unread` data buffering mechanism across the protocol stack in favor of native Rust flow control queues and zero-copy chunking.

### Fixed

- **Windows Build Compatibility**: Resolved MSVC compilation failures by conditionally injecting a scoped POSIX compatibility layer (`sys/queue.h`) for the vendored `ls-qpack` dependency.

## [0.13.1] - 2026-02-16

This is a critical interoperability and stabilization release designed to fortify the protocol engine against wide-area network (WAN) volatility and strict browser security perimeters. It modernizes the underlying TLS PKI infrastructure, decouples the HTTP/3 frame parsing mechanism to tolerate severe packet reordering, optimizes the internal memory footprint, and guarantees thread-safety at the FFI boundary.

### Added

- **Standardized PKI Trust Chain**: Replaced standalone self-signed certificates with a standard Root CA and derived leaf certificate architecture to satisfy strict modern QUIC client and browser security verifications.
- **Thread-Safe Engine Boundaries**: Enabled `Send` + `Sync` semantics for the core protocol engine, safely permitting cross-thread execution within asynchronous environments (e.g., `asyncio` executors).

### Changed

- **Decoupled H3 Frame Parsing**: Eliminated the synchronous dependency on `SETTINGS` frame reception prior to processing `HEADERS`. Out-of-order frame resolution is now delegated entirely to the QPACK suspension mechanism, eliminating spurious connection drops and preserving QUIC's stream multiplexing concurrency.
- **QPACK Capacity Alignment**: Elevated `QPACK_DECODER_MAX_TABLE_CAPACITY` and encoder physical limits from 4KB to 64KB, strictly aligning the internal protocol optimization with HTTP/3 production standards.
- **Memory Model Optimization**: Enforced `__slots__` across all core Python components (Client, Server, Protocol, Messaging, Serializers) to significantly minimize memory footprint and attribute access overhead.
- **Configuration Immutability**: Transitioned core configuration and statistics objects to `frozen` dataclasses to enforce strict immutability at the API boundary.
- **Idempotent Certificate Provisioning**: Upgraded the interoperability server with idempotent certificate generation, preventing trust state corruption across server reboots and maintaining consistent client evaluation.
- **WAN Resilience in Interoperability Suite**: Fortified the `DeviousBatonTest` compliance client with deterministic retry-backoff heuristics and relaxed asynchronous timeout thresholds to mitigate false-positive test flakiness caused by UDP transit jitter and cross-border routing.

### Fixed

- **TLS SAN IP Validation**: Implemented strict `IpAddr` parsing for Subject Alternative Name (SAN) extensions to correctly support IP-based identity generation during certificate creation.
- **TLS Clock Skew Mitigation**: Backdated the certificate validity start time during dynamic generation to preemptively mitigate connection failures caused by client-server clock desynchronization.
- **Type Resolution Resiliency**: Fixed an issue in data deserialization to correctly and robustly resolve PEP 563 string annotations and forward references.

## [0.13.0] - 2026-02-09

This release establishes Full Peer Symmetry, enabling both clients and servers to initiate arbitrary streams, and introduces a Modernized Error Architecture that strictly decouples error origins for precise exception handling. It also rectifies critical QUIC flow control semantics regarding stream termination and hardens the HTTP/3 state machine against initialization race conditions.

### Added

- **Server-Initiated Streams**: Removed role-based constraints in the protocol engine, enabling servers to actively initiate both bidirectional and unidirectional streams.
- **Error Source Architecture**: Introduced the `ErrorSource` enumeration to categorize errors by their architectural origin (Connection, Session, Stream), ensuring precise mapping to Python exceptions across the FFI boundary.
- **Stream Metadata**: Injected `is_peer_initiated` metadata into stream state entities to explicitly track ownership and directionality.
- **Interop Endpoint**: Added the `/webtransport/devious-baton` endpoint to the interoperability server to validate complex flow control interactions and state retention.
- **Compliance Client**: Added a dedicated compliance client targeting the "Devious Baton" endpoint to verify server-initiated stream lifecycles and complex flow control scenarios.

### Changed

- **Stream Reset API**: Renamed `WebTransportSendStream.stop_sending()` to `reset()` to strictly align with the QUIC `RESET_STREAM` frame semantics. Breaking Change: Applications relying on the previous method name must be updated.
- **H3 State Validation**: Implemented strict uniqueness validation for local infrastructure stream IDs within the H3 engine to prevent state corruption.
- **Atomic Stream Allocation**: Enforced atomic stream ID allocation in the adapter layer to eliminate initialization race conditions during the handshake phase.
- **Error Propagation**: Updated the FFI conversion layer to dynamically map Rust `ErrorSource` variants to specific Python exceptions, resolving ambiguity in error reporting.

### Fixed

- **Stream Termination & Error Locking**: Implemented a runtime patch for the underlying transport dependency. This fixes a protocol violation where terminating a finished stream could trigger an illegal `RESET_STREAM`, and simultaneously unlocks the error code handling, allowing applications to respond to `STOP_SENDING` with custom error codes instead of being locked to `NO_ERROR`.
- **Capsule Encoding**: Corrected the error code encoding for the session termination capsule to use `VarInt` representation, complying with HTTP/3 specifications.
- **Stream Read Errors**: Fixed error code erasure in the stream read path by correctly propagating application-specific close codes instead of generic state errors.
- **Session Termination**: Optimized clean session termination logic to utilize `FIN` frames where applicable, reducing protocol overhead.

## [0.12.1] - 2026-02-07

This is a maintenance release focused on stabilizing the CI/CD infrastructure and ensuring reproducible builds across all supported platforms. It standardizes the build environment configuration for mixed Python/Rust workflows and resolves upstream deprecation warnings in the deployment pipeline.

### Changed

- **CI/CD Infrastructure**: Standardized the build environment and caching strategy across GitHub Actions and GitLab CI to enforce reproducible builds and optimize dependency resolution for the hybrid Python/Rust architecture.
- **Build Configuration**: Explicitly defined the `CARGO_HOME` environment variable within CI pipelines to ensure consistent Rust toolchain behavior in containerized runners.
- **Deployment Pipeline**: Migrated the PyPI publication workflow from `maturin upload` to `twine` to align with upstream best practices and mitigate future deprecation risks.
- **Documentation Build**: Updated Read the Docs configuration to explicitly provision the Rust toolchain and essential system dependencies (`clang`, `pkg-config`), ensuring successful compilation of native extensions during documentation generation.

## [0.12.0] - 2026-02-01

This release marks a significant architectural milestone with the introduction of a Rust Hybrid Architecture. The core WebTransport protocol logic has been re-implemented in Rust using an ownership-driven state machine design. This transition enforces strict memory safety and allows for direct integration of underlying C libraries, while maintaining the established Sans-I/O design pattern. Additionally, the build system has been modernized to support the mixed Python/Rust codebase, significantly reducing runtime dependencies.

### Added

- **Rust Protocol Engine**: Re-implemented the internal protocol state machine (H3 framing, session management, and stream logic) in Rust using a stricter memory model and type safety. This internal engine (`wtransport-engine`) replaces the previous Python implementation.

### Changed

- **Build System**: Migrated the build backend from `hatchling` to maturin to support the compilation and packaging of the internal Rust extension module.
- **QPACK Integration**: Switched the QPACK backend from the external `pylsqpack` binding to a bundled compilation of ls-qpack within the Rust extension, reducing Python-C boundary overhead.
- **Adapter Layer**: Updated `WebTransportCommonProtocol` to drive the deterministic Rust engine by injecting the event loop time (`loop.time()`), aligning with the Sans-I/O architecture.
- **Utility API**: Standardized header access utilities by renaming `get_header` and `get_header_as_str` to `find_header` and `find_header_str`.
- **Certificate Generation**: The `generate_self_signed_cert` utility is now backed by Rust's `rcgen`, removing the need for Python-side cryptography logic. Breaking Change: The parameter `days_valid` has been renamed to `validity_days`.

### Removed

- **Dependencies**: Removed `cryptography` as a mandatory runtime dependency.
- **Legacy Protocol**: Removed the legacy pure Python implementation of the HTTP/3 and WebTransport state machines.

### Fixed

- **Client Connection**: Fixed a potential resource leak in the client handshake process by ensuring the protocol instance is explicitly closed if the underlying QUIC transport creation fails.

## [0.11.1] - 2026-01-04

This release refactors the flow control architecture to enforce a consumption-based backpressure model, synchronizing credit updates with application-layer data consumption to mitigate resource exhaustion vectors. Additionally, this release hardens the protocol engine against OOM attacks via mandatory capsule limits, optimizes client-side validation logic, and standardizes the performance benchmarking methodology.

### Added

- **Adaptive Flow Control**: Introduced deterministic sliding window algorithms in `_protocol/utils` to calculate flow control credits for data transfer and stream concurrency.
- **Backpressure Observability**: Added `local_data_consumed` and stream closure counters to `SessionStateData` and `SessionDiagnostics` for granular visibility into backpressure state.
- **Configuration**: Added `max_capsule_size` parameter to `ClientConfig` and `ServerConfig`.

### Changed

- **Flow Control Logic**: Transformed the window update mechanism in `SessionProcessor` and `StreamProcessor` to grant credits only upon application consumption (via `read()`) rather than network reception, coupling window size to actual processing capacity.
- **Stream Read Performance**: Optimized `StreamProcessor` buffer handling by implementing a fast-path slicing strategy, avoiding expensive memory concatenation when the head chunk satisfies the read request.
- **Client Optimization**: Streamlined `WebTransportClient` connection flow by adopting a "Parse, Don't Validate" pattern, delegating URL validation strictly to `parse_webtransport_url`.
- **Benchmark Suite**: Re-engineered the performance testing framework to adopt "Goodput" for data transfer and "RPC Throughput" (RPS) for multiplexing metrics, strictly decoupling stream scheduling efficiency from connection establishment capacity.
- **Code Style**: Standardized exception handling in `WebTransportStream` context managers to use explicit `isinstance` checks, replacing structural pattern matching.

### Removed

- **Obsolete Configuration**: Removed `stream_flow_control_increment` parameters from configuration classes and constants in favor of the new adaptive window algorithm.

### Security

- **Capsule Resource Limits**: Enforced strict size validation for HTTP/3 capsules via the new `max_capsule_size` configuration (default: 64KB) to mitigate Memory-Exhaustion DoS vectors.

## [0.11.0] - 2025-12-30

Version 0.11.0 marks the completion of the transition to a deterministic Sans-I/O architecture and serves as the final pure-Python release of the library. This release purifies the protocol engine by eliminating all runtime-couplings, implementing a strict Request ID pattern for asynchronous lifecycle management, and standardizing structured concurrency. These structural changes establish a strictly typed codebase with enforced concurrency safety mechanisms and optimized memory layout through integer-based identifiers. Additionally, this release formalizes the project's transition to the WTransport organization, unifying governance, asset ownership, and contribution policies.

### Added

- **Interoperability Artifact**: Introduced a standardized OCI container image for the interoperability server. This artifact provides a deterministic reference execution environment specifically designed for protocol compliance verification and cross-implementation integration testing, ensuring consistent behavior across disparate infrastructure.
- **Binary Header Support**: Implemented transparent QPACK byte passthrough for HTTP/3 headers, expanding the `Headers` type definition to `dict[str | bytes, str | bytes]` to support raw binary data without forced encoding/decoding.
- **Connection Factory**: Introduced `WebTransportConnection.connect()` as the canonical static factory method, centralizing initialization logic and decoupling high-level clients from low-level adapter instantiation.
- **IPv6 Normalization**: Integrated `urllib.parse` for robust URL parsing, ensuring syntactically correct handling of IPv6 literal addresses in connection strings.
- **Diagnostic Metrics**: Extended `SessionDiagnostics` with `active_streams` and `blocked_streams` fields to provide granular observability into flow control states.
- **Type Introspection**: Implemented automatic `Enum` target inference within `Union` type hints during configuration deserialization.

### Changed

- **Sans-I/O Purification**: Completed the refactoring of the `_protocol` package into a pure synchronous state machine by removing all traces of `asyncio.Future`, `Task`, and `sleep`.
- **Request ID Pattern**: Replaced direct `Future` passing within the protocol layer with a deterministic Request ID mechanism managed via `PendingRequestManager`, decoupling the runtime from protocol logic.
- **Structured Concurrency**: Migrated `ServerApp`, `ClientFleet`, `Middleware`, and `ReconnectingClient` to utilize `asyncio.TaskGroup`, ensuring deterministic resource cleanup and exception propagation.
- **Stream Composition**: Refactored `WebTransportStream` to employ a composition pattern (encapsulating reader/writer instances) rather than multiple inheritance, resolving MRO ambiguities.
- **Configuration Architecture**: Transformed `ClientConfig` and `ServerConfig` into pure data classes, delegating side-effect initialization (e.g., User-Agent injection) to the client entry point.
- **API Strictness**: Enforced mandatory keyword-only arguments (`*`) across internal and public interfaces to prevent positional argument ambiguity.
- **Middleware Decoupling**: Updated `Middleware` and `RateLimiter` to rely on `SessionProtocol` interfaces rather than concrete `WebTransportSession` implementations, eliminating reflection-based property access.
- **Test Coverage**: Expanded the validation scope across all testing suites, increasing overall code coverage to 99%.

### Removed

- **UUID Dependency**: Removed the `event_id` field and UUID generation logic from the `Event` class to improve serialization performance.
- **Legacy Factory Functions**: Removed standalone `create_connection` functions in the adapter layer in favor of the strict `create_quic_endpoint` tuple return pattern.
- **Implicit Boolean Evaluation**: Removed reliance on implicit object truthiness (e.g., `if conn:`) in favor of explicit identity checks (`if conn is not None:`) to enforce strict type safety.

### Fixed

- **H3 Capsule Framing**: Rectified binary framing logic for HTTP/3 Capsules to ensure strict byte-level compliance with RFC 9297, specifically regarding control stream signaling.
- **Datagram Alignment**: Fixed header alignment validation in datagram serialization to adhere to remote peer limits rather than local constraints.
- **Type Regression**: Resolved `TypeError` in `ConnectionProcessor` and `SessionProcessor` related to tuple unpacking during termination sequences.

### Performance

- **Identifier Unification**: Standardized `SessionId` and `StreamId` as integer types directly mapping to QUIC identifiers. Removed UUID generation and hashing to eliminate instantiation overhead in high-frequency events.
- **Write Atomicity**: Optimized `StructuredStream` to coalesce header and payload serialization into a single atomic write operation, reducing system call overhead and improving packetization.
- **Task Optimization**: Implemented idempotent state checks in `ConnectionManager` (`if connection.is_closed: return`) to prevent redundant task scheduling during mass disconnections.
- **Flow Control Algorithm**: Refactored flow control auto-tuning to use a pressure-sensitive algorithm based on immediate buffer availability.

### Security

- **Concurrency Throttling**: Added `max_concurrent_handshakes` parameter to `ClientFleet`, utilizing `asyncio.Semaphore` to mitigate thundering herd effects during mass client initialization.
- **Handshake Rigor**: Hardened the connection state machine to strictly require both `TransportHandshakeCompleted` and `SettingsReceived` events before transitioning to `CONNECTED`, preventing premature data transmission.
- **Backpressure Enforcement**: Pushed read buffer limits down to the `StreamProcessor` level with `max_stream_read_buffer` defenses to prevent memory exhaustion attacks.
- **Resource Safety**: Implemented `try...finally` blocks and idempotent checks in `ServerApp` shutdown routines to guarantee socket resource release under all exception states.

### Meta

- **Governance Transition**: Transferred project ownership, repository namespace, and PyPI distribution from `lemonsterfy` to the WTransport organization.
- **Identity Unification**: Standardized the release automation identity to WTransport Bot (replacing `PyWebTransport Bot`) and enforced GPG signing with a dedicated infrastructure key.
- **CI/CD Infrastructure**: Migrated CI pipelines to Group Runners and Group Access Tokens to enforce strict isolation and "Infrastructure as Code" security standards.
- **Attribution**: Updated LICENSE and NOTICE files to reflect "The WTransport Authors" as the copyright holder and added an `AUTHORS` file.
- **Contribution Policy**: Enforced Developer Certificate of Origin (DCO) sign-off requirements for all contributions to ensure legal compliance.
- **Infrastructure Migration**: Relocated documentation to `python.wtransport.org` and the interoperability test server to `interop.wtransport.org`.
- **Package Metadata**: Updated distribution metadata to reference `admin@wtransport.org` and the new organizational resources.
- **Security Reporting**: Enabled GitHub Private Vulnerability Reporting and established `security@wtransport.org` as the canonical contact point.
- **Funding**: Added `FUNDING.yml` configuration integrating OpenCollective support channel (`wtransport`).

## [0.10.1] - 2025-12-14

This is a maintenance release that hardens the network transport layer, strengthens supply chain security, and synchronizes the documentation infrastructure. It resolves a socket compatibility issue for client-side connections and enforces strict GPG signing for all release artifacts.

### Added

- **Documentation**: Added an `Interoperability` section to `README.md` and `docs/index.md` specifying the public test endpoint contracts.

### Changed

- **Documentation**: Standardized the technical terminology in the `Features` list to align with strict architectural definitions.

### Fixed

- **Socket Transmission Mode**: Corrected the `WebTransportCommonProtocol.transmit` logic to strictly differentiate between connected (client) and unconnected (server) socket states. The client now invokes `transport.sendto` without an address argument, aligning with the behavior of connected UDP sockets.
- **Release Security**: Configured the CI/CD pipeline to enforce GPG signing for all git tags and standardized the deployment committer identity to `PyWebTransport Bot`.

## [0.10.0] - 2025-12-11

This release implements a definitive architectural purification and core refactoring. It flattens the package structure, enforces strict API boundaries via state caching, and achieves zero-copy data transmission in the hot path. Non-core features have been pruned to reduce the library footprint and improve maintainability.

### Added

- **Messaging Subsystem**: Introduced `pywebtransport.messaging` subpackage to unify structured data handling. Moved and renamed structured stream and datagram transports to `messaging/stream.py` and `messaging/datagram.py`.
- **Zero-Copy Architecture**: Implemented `Buffer` type (supporting `memoryview`) across the entire data path (Engine -> Processor -> Stream -> Serializer) to minimize memory copying.
- **Event Multi-Waiting**: Updated `EventEmitter.wait_for` to support waiting for multiple event types simultaneously, resolving potential deadlocks during connection establishment.
- **Middleware Control**: Introduced `MiddlewareRejected` exception in `server/middleware.py`, allowing middleware to reject requests with specific HTTP status codes and headers.
- **Blocking Support**: Added `serve_forever` method to `ServerCluster` to support blocking execution patterns.
- **Recursion Protection**: Added `_MAX_RECURSION_DEPTH` limit to `BaseDataclassSerializer` to prevent recursion exhaustion attacks.
- **Type Support**: Added native support for `Union`, `Enum`, `bytes` (Base64), and `UUID` in JSON and MsgPack serializers.

### Changed

- **Package Flattening**: Moved core API entities `WebTransportConnection`, `WebTransportSession`, and `WebTransportStream` from subdirectories to the package root (`pywebtransport.connection`, `pywebtransport.session`, `pywebtransport.stream`).
- **State Isolation**: Refactored API objects to use a "State Caching" pattern, completely removing direct access to private `_engine._state` attributes.
- **Engine Architecture**: Implemented "Event Loopback" pattern in `WebTransportEngine`. Side effects (I/O) no longer mutate state directly; state updates are now strictly event-driven via internal events like `InternalBindH3Session`.
- **Adapter Refactoring**: Consolidated client/server adapter logic into `_adapter.base.WebTransportCommonProtocol` to enforce DRY principles.
- **Type System**: Updated type syntax to Python 3.12 standards (PEP 695). Redefined `Headers` to `dict[str, str] | list[tuple[str, str]]` to support multi-value headers.
- **Serializer Design**: Refactored `ProtobufSerializer` to be configuration-stateless (removed `message_class` from `__init__`, enabling a single serializer instance to handle multiple message types).
- **Configuration**:
  - Extracted `BaseConfig` to eliminate field duplication between Client and Server configs.
  - Removed factory methods (`create_for_development`, `create_for_production`) from Config classes to enforce dependency inversion.
  - Removed middleware configuration from `ServerConfig`; middleware must now be registered via `ServerApp`.
- **API Signatures**:
  - Changed `RequestRouter.route_request` return type to `tuple[handler, params]` to support path parameters.
  - Updated `MiddlewareProtocol` to return `None` and raise exceptions for rejection instead of returning `bool`.
  - Removed `close_connection` parameter from `WebTransportSession.close`.

### Removed

- **Subpackages**: Removed `monitor`, `pool`, `pubsub`, `rpc`, and `datagram` subpackages to adhere to the single-responsibility principle.
- **Modules**: Removed `browser.py` (application logic) and `load_balancer.py` (redundant functionality).
- **Config Fields**: Removed `debug`, `access_log`, `auto_reconnect`, `rpc_concurrency_limit`, `pubsub_subscription_queue_size`, and `max_datagram_retries`.
- **Types**: Removed global `AuthHandlerProtocol` (moved to server scope).

### Fixed

- **Concurrency & Race Conditions**:
  - Fixed "lost wake-up" race in `Client.connect` by validating state before awaiting events.
  - Fixed indefinite suspension in `ReconnectingClient.get_session`.
  - Fixed shutdown deadlocks in `WebTransportEngine` by explicitly failing pending futures.
  - Fixed startup race conditions and cascading cancellations in `ServerCluster` and `ClientFleet`.
  - Fixed `ServerApp` dispatch timing to enforce `UserAcceptSession` completion before handler execution.
- **Resource Leaks**:
  - Fixed `ConnectionManager` failing to close the underlying transport during passive close.
  - Fixed zombie resources in `BaseResourceManager` using double-checked locking and proper ID validation.
  - Fixed closure listener leaks in `SessionManager` upon manual removal.
  - Fixed memory leak in `StructuredDatagramTransport` using weak references.
- **Data Integrity**:
  - Fixed data loss on `Stream.read` cancellation by implementing `InternalReturnStreamData` to restore unconsumed data.
  - Fixed `error_code` evaluation logic to distinguish `None` from `0` in exception handling.
- **Protocol Compliance**:
  - Prevented illegal `STOP_SENDING` frames on local unidirectional streams during session reset.
  - Filtered HTTP/3 trailers in `ConnectionProcessor` to prevent invalid session creation.
  - Removed URL fragment handling in client utilities to comply with HTTP/3 `:path` rules.
- **Infrastructure**:
  - Fixed shallow copy bug in default config generation.
  - Fixed `get_default_client_config` global state pollution.

### Performance

- **Zero-Copy I/O**: Enabled Scatter/Gather I/O for datagrams using `list[Buffer]` and refactored Stream read path to use `deque[memoryview]`.
- **Algorithm Optimization**: Optimized resource cleanup in Processors from $O(M \times N)$ to $O(1)$ via reverse indexing (`active_streams`).
- **Memory Footprint**: Enabled `slots=True` and `frozen=True` for all core state dataclasses and events.
- **Overhead Reduction**: Cached `dataclasses.fields` in serializers to reduce reflection overhead.

### Security

- **Input Validation**:
  - Fixed Regex anchoring vulnerability in `RequestRouter` by enforcing `fullmatch`.
  - Enforced strict ASCII validation for H3 header names (RFC 9110).
- **DoS Protection**:
  - Enforced `maxsize` on `WebTransportEngine` event queues.
  - Implemented memory protection (`max_tracked_ips`) in `RateLimiter`.
- **System Security**: Tightened file permissions (`0o600`) for generated private keys.

## [0.9.1] - 2025-11-30

This is a critical administrative and compliance release that transitions the project's licensing model from MIT to the Apache License, Version 2.0. This change provides explicit patent grants and greater legal certainty for enterprise adoption. Additionally, this release unifies the project's visual identity assets across all documentation platforms. No functional code changes are included.

### Added

- **Legal Compliance**: Added a `NOTICE` file to the distribution artifacts as strictly required by section 4(d) of the Apache License 2.0.
- **Documentation Assets**: Added a dedicated `docs/assets/` directory containing vector graphics (`logo.svg`, `favicon.svg`) to ensure high-resolution rendering on all platforms.

### Changed

- **License Migration**: Re-licensed the entire codebase under the Apache License, Version 2.0 to align with the patent and legal requirements of production-grade network infrastructure standards (replacing the MIT License).
- **Visual Identity Refresh**: Updated the project's branding and logo assets across `README.md`, `mkdocs.yml`, and the documentation site.
- **Project Metadata**: Updated `pyproject.toml` classifiers and license configuration to formally reflect the adoption of the Apache 2.0 license.

## [0.9.0] - 2025-11-28

This is a transformative architectural release that rebuilds the library's core upon a Sans-I/O Unified State Machine & Event-Driven Architecture. It fundamentally solves concurrency race conditions by enforcing a deterministic, single source of truth for all protocol state. This release also establishes a strict boundary between synchronous logic and asynchronous I/O, resulting in a significantly more robust, testable, and performant foundation. While the public API surface remains largely compatible, the internal execution model and resource management strategies have been completely rewritten.

### BREAKING CHANGE

- **Runtime Requirement Update**: Support for Python 3.11 has been dropped. The library now requires Python 3.12+ to leverage critical `asyncio` event loop optimizations required for the new high-concurrency engine.
- **Protocol Package Privatization**: The `pywebtransport.protocol` subpackage has been renamed to `pywebtransport._protocol` and is now strictly private. Direct access to `WebTransportProtocolHandler` or internal trackers is no longer supported.
- **Transport Layer Removal**: The `WebTransportDatagramTransport` class and its associated `_DatagramQueue` have been removed. Datagram operations are now handled directly by `WebTransportSession`. Users of `DatagramReliabilityLayer` and `StructuredDatagramTransport` must now pass the session object directly to their constructors.
- **Proxy Support Temporarily Removed**: The HTTP/3 CONNECT proxy logic (`client._proxy`) and `ProxyConfig` have been removed to streamline the v0.9.0 architecture. Proxy support will be reintroduced in a future release.
- **Resource Management API Changes**:
  - `StreamManager` has been removed; stream lifecycles are now managed natively by the engine.
  - `ConnectionPool` has been removed in favor of `ClientFleet` or specific adapter factories.
  - `ConnectionManager` and `SessionManager` constructors no longer accept cleanup interval parameters as they now use event-driven cleanup.
- **API Signature Changes**:
  - `RpcManager.call()` now accepts variadic positional arguments (`*params`) instead of a list.
  - `StructuredStream` now requires an explicit `max_message_size` argument during initialization.
  - `WebTransportConnection.create_client` and `.create_server` factory methods are removed; use `client.WebTransportClient` and `server.WebTransportServer` respectively.

### Added

- **Sans-I/O Unified State Machine**: Introduced `WebTransportEngine` as the central orchestrator that strictly separates synchronous state transitions (handled by stateless `Processors`) from asynchronous side-effects (`Effects`).
- **Single Source of Truth**: Implemented `ProtocolState` to aggregate all connection, session, and stream states into a unified, queryable data structure, eliminating state desynchronization bugs.
- **IO Adapter Layer**: Added `client._adapter` and `server._adapter` to bridge `aioquic` events with the new Sans-I/O engine, decoupling the protocol logic from the transport layer.
- **Event-Driven Resource Cleanup**: Refactored `_BaseResourceManager` to use `EventType.RESOURCE_CLOSED` subscriptions for immediate O(1) resource cleanup, replacing inefficient polling loops.
- **Enhanced Monitoring**: Introduced `ConnectionMonitor` and `SessionMonitor` to provide granular health tracking based on the new, unified `diagnostics()` interface.
- **Benchmark Suite**: Added a comprehensive performance benchmarking suite (`tests/benchmark/`) covering throughput, latency, multiplexing, and resource usage, managed by a new `run_benchmarks.sh` script.
- **Protocol Compliance**: Updated the target specification to draft-ietf-webtrans-http3-14.

### Changed

- **API Proxy Pattern**: Refactored `WebTransportConnection`, `WebTransportSession`, and `WebTransportStream` to function as "Thin Handle Object Proxies". They no longer maintain internal state but dispatch `UserEvent` objects to the engine and await results.
- **H3 Engine Refactoring**: Transformed `WebTransportH3Engine` into a pure, side-effect-free parser/encoder that returns `Effect` objects instead of performing I/O directly.
- **Concurrency Model Upgrade**: Systematically adopted `asyncio.TaskGroup` across `RpcManager`, `ClientFleet`, `ServerApp`, and all IO adapters to ensure robust structured concurrency and proper error propagation.
- **Stream Logic Simplification**: Removed complex internal buffering logic (`_StreamBuffer`) from streams, delegating flow control and buffering directly to the `StreamProcessor` within the engine.
- **Diagnostics Standardization**: Updated `ClientMonitor` and `ServerMonitor` to consume the new standardized diagnostic snapshots generated by the engine.

### Removed

- **Legacy Components**: Deleted `WebTransportProtocolHandler`, `_session_tracker.py`, `_stream_tracker.py`, `session_info.py`, and `_pending_event_manager.py` as their responsibilities have been migrated to the new architecture.
- **Obsolete Monitors**: Removed `DatagramMonitor` following the removal of the dedicated datagram transport layer.
- **Redundant Types**: Removed `SessionStats` and `ConnectionInfo` data classes in favor of the dynamic `Diagnostics` models.

## [0.8.1] - 2025-11-04

This is a maintenance and consistency release focused on harmonizing the project's external presentation and ensuring metadata accuracy following the large v0.8.0 refactor. It includes critical updates to documentation links, descriptive language, and infrastructure information.

### Added

- **Acknowledgments**: Added a new section to the `README.md` acknowledging Fastly's critical infrastructure and services support.

### Changed

- **Project Description Harmonization**: Systematically refined the project's descriptive language across all core files (`__init__.py`, `pyproject.toml`, documentation, and `PHILOSOPHY.md`) to ensure a unified, rigorous, and technical tone.
- **Documentation Infrastructure Migration**: Updated all configuration files and external links (e.g., in `pyproject.toml`, `mkdocs.yml`, `README.md`) to reflect the migration to the official custom documentation domain: `https://docs.pywebtransport.org`.
- **Metadata Synchronization**: Updated the minimum required version for the `aioquic` dependency in `README.md` to `1.3.0` for consistency with the version locked in the v0.8.0 release.

### Fixed

- **Fixed Documentation URL Inconsistencies**: Ensured all project metadata and user-facing documents point to the correct, newly configured documentation URL.

## [0.8.0] - 2025-10-25

This is a major internal refactoring release focused entirely on improving code health, maintainability, and testability across the entire library in preparation for future API stabilization. It addresses significant architectural issues identified in a comprehensive code audit, primarily focusing on eliminating widespread code duplication and resolving complex dependency issues through systematic refactoring and the application of Dependency Injection (DI). While introducing numerous internal improvements and robustness fixes, this release also streamlines the public API surface by removing redundant or unsafe interfaces.

### BREAKING CHANGE

- **API Surface Reduction & Relocation**: Several previously exported components and utility functions have been removed from subpackage `__init__.py` files or the top-level `pywebtransport` namespace as part of the internal refactoring and API cleanup. Key changes include:
  - Managers (`ConnectionManager`, `SessionManager`, `StreamManager`) are now exclusively available via `from pywebtransport.manager import ...`.
  - Pools (`ConnectionPool`, `SessionPool`, `StreamPool`) are now exclusively available via `from pywebtransport.pool import ...`.
  - Monitors (`ClientMonitor`, `ServerMonitor`, `DatagramMonitor`) are now exclusively available via `from pywebtransport.monitor import ...`.
  - The `client` subpackage's `ClientPool` has been renamed to `ClientFleet`.
  - The buggy `client.PooledClient` has been removed and replaced by the robust `pool.SessionPool`.
  - Internal helper classes (like `StreamBuffer`) and application-level utilities (like `server.utils.create_development_server`, `stream.utils.echo_stream`) are no longer exposed.
  - Low-level types (like `EventType`, `ConnectionState`, etc.) and specific exceptions are no longer exported from the top-level `pywebtransport` namespace and must be imported from their respective modules (e.g., `pywebtransport.types`, `pywebtransport.exceptions`).
- **Configuration API Simplification**: The redundant `ConfigBuilder` class and `merge()` methods on `ClientConfig` and `ServerConfig` have been removed. Use standard `dataclass` initialization, `from_dict()`, or `update()` instead. The generic `.create()` factory methods on config classes have also been removed; use direct initialization or specific `create_for_*()` methods.
- **Diagnostic API Unification**: Multiple disparate methods for fetching statistics and debugging state (e.g., `get_summary()`, `debug_state()`, `diagnose_issues()`, `get_server_stats()`, `monitor_health()`) across core components (`WebTransportConnection`, `WebTransportSession`, `WebTransportStream`, `WebTransportDatagramTransport`, `WebTransportClient`, `WebTransportServer`) have been removed. Use the new unified `.diagnostics` property or `diagnostics()` async method, which return structured `dataclass` objects (`ConnectionDiagnostics`, `SessionDiagnostics`, etc.).
- **Factory Method Removal**: Redundant `.create()` class factory methods have been removed from many utility and higher-level components (`DatagramBroadcaster`, `ServerCluster`, `ConnectionLoadBalancer`, `ReconnectingClient`, `WebTransportBrowser`, etc.). Use direct class instantiation instead.
- **Heartbeat API Change**: `WebTransportDatagramTransport.start_heartbeat()` has been replaced by `enable_heartbeat()` and `disable_heartbeat()` for better lifecycle management.

### Added

- **New Base Classes for Code Reuse**: Introduced internal base classes (`_BaseResourceManager`, `_AsyncObjectPool`, `_BaseMonitor`, `_BaseDataclassSerializer`) to encapsulate common logic for managers, pools, monitors, and serializers respectively, significantly reducing code duplication.
- **New Internal Modules**: Added several new internal modules resulting from architectural refactoring (e.g., `client._proxy`, `protocol._pending_event_manager`, `protocol._session_tracker`, `protocol._stream_tracker`).
- **Unified Diagnostic Data Classes**: Introduced new `dataclasses` (e.g., `ConnectionDiagnostics`, `SessionDiagnostics`, `DatagramTransportDiagnostics`, `ServerDiagnostics`, `ClientDiagnostics`) returned by the unified `.diagnostics` APIs.
- **Robustness Features**:
  - Added mandatory message size limits (`max_message_size`) to `StructuredStream` to prevent DoS attacks.
  - Added validation for unique types in the `registry` for `StructuredStream` and `StructuredDatagramTransport` to prevent configuration errors.

### Changed

- **Major Architectural Refactoring (DRY & DI)**:
  - **Managers**: Refactored `ConnectionManager`, `SessionManager`, `StreamManager` to inherit from `_BaseResourceManager`, eliminating redundant code. Applied Dependency Injection (DI) to `StreamManager` (using a `stream_factory` callback) to break its circular dependency on `WebTransportSession` and improve testability.
  - **Pools**: Refactored `ConnectionPool` and `StreamPool` to inherit from the new, robust `_AsyncObjectPool` base class, fixing critical concurrency bugs and performance issues. Replaced `client.PooledClient` with a new `pool.SessionPool` based on `_AsyncObjectPool`. Applied DI to `StreamPool` (using `stream_manager`).
  - **Monitors**: Refactored `ClientMonitor`, `ServerMonitor`, `DatagramMonitor` to inherit from `_BaseMonitor`, eliminating redundant code.
  - **Protocol Handler**: Split the monolithic `WebTransportProtocolHandler` ("God Class") into a lean orchestrator and three specialized helper classes (`_ProtocolSessionTracker`, `_ProtocolStreamTracker`, `_PendingEventManager`), dramatically improving modularity, testability, and maintainability.
  - **Serializers**: Refactored `JSONSerializer` and `MsgPackSerializer` to inherit from `_BaseDatagramSerializer`, eliminating redundant dataclass conversion logic.
  - **Utilities**: Restructured utility functions, moving domain-specific helpers into their respective subpackages (e.g., URL parsing to `client.utils`) and removing application-level helpers from core library code (`server.utils`, `stream.utils`, `connection.utils`). The main `utils.py` was significantly streamlined.
  - **Core Components (DI & Testability)**: Applied Dependency Injection extensively to improve testability and reduce coupling in `WebTransportClient` (via `connection/session_factory`), `ReconnectingClient` (inject `WebTransportClient`), `WebTransportBrowser` (inject `WebTransportClient`), `ConnectionLoadBalancer` (via `connection_factory`/`health_checker`), `WebTransportSession` (removing service locator role), `RpcManager` (inject `WebTransportStream`), `PubSubManager` (inject `WebTransportStream`), and `WebTransportDatagramTransport` (via `datagram_sender` callback).
  - **Client Proxy Logic**: Extracted proxy handshake logic from `WebTransportConnection` into a dedicated internal module `client._proxy`.
- **API Unification & Cleanup**:
  - Standardized diagnostic reporting across core components using a unified `.diagnostics` API returning structured data classes.
  - Removed numerous redundant `.create()` class factory methods across the library.
  - Removed redundant or overlapping APIs like `ConfigBuilder`, `merge()`, unsafe `get_*_count()` methods, and unused components like `EventBus`.
  - Streamlined `__init__.py` files for the main package and subpackages to expose a cleaner, more focused public API.
- **Performance Improvements**:
  - Optimized stream data handling in `WebTransportH3Engine` using `collections.deque`.
  - Optimized `WebTransportReceiveStream.readuntil/readline` by avoiding byte-by-byte reading.
- **Robustness Enhancements**:
  - Improved the shutdown logic in `WebTransportSession` and `WebTransportServer` using `TaskGroup` and refined error handling.
  - Made `WebTransportSendStream._teardown` correctly `await` the cancelled writer task.
  - Made the `CONNECTION_LOST` event handling in `WebTransportConnection` more robust and decoupled (delegating close decision to listeners).
  - Improved readability, encapsulation, and resource handling within `ServerApp._handle_session_request`.
  - Improved `ServerApp` session rejection logic to correctly signal HTTP status codes (403/404) via the protocol handler.
  - Enhanced type safety in `ProtobufSerializer` checks and `server.router` path parameter handling.
- **Security Improvement**: Changed the default `ServerConfig.verify_mode` from `ssl.CERT_NONE` to the safer `ssl.CERT_OPTIONAL`.

### Removed

- **Removed Redundant Components**: Deleted `client/pooled.py` (replaced by `pool/SessionPool`), `server/utils.py`, `stream/utils.py`, `connection/utils.py`. Moved logic from `connection/manager.py`, `session/manager.py`, `stream/manager.py` to the new `manager/` package. Moved logic from `connection/pool.py`, `stream/pool.py` to the new `pool/` package. Moved logic from `client/monitor.py`, `server/monitor.py`, `datagram/monitor.py` to the new `monitor/` package.
- **Removed Redundant APIs**: Deleted `ConfigBuilder`, `merge()`, generic `.create()` factories, multiple old diagnostic methods, unsafe `get_*_count()` methods, `EventBus`, `event_handler`, `create_event_emitter`, `connection._transmit`, `datagram._receive/send_framed_data`, and various other internal or unused functions/methods identified during the audit.
- **Removed Dead Code**: Deleted numerous unused constants from `constants.py`.

### Fixed

- **Fixed Critical Concurrency Bugs**: Eliminated race conditions in all pooling mechanisms (`ConnectionPool`, `StreamPool`, replaced `PooledClient` with `SessionPool`) by migrating to the robust `_AsyncObjectPool` base class.
- **Fixed Critical Architectural Flaw**: Corrected `DatagramReliabilityLayer`'s violation of encapsulation by removing its dependency on private methods of `WebTransportDatagramTransport` and internalizing the framing logic.
- **Fixed Debuggability Issue**: Implemented correct `__repr__` methods for all custom exception classes.
- **Fixed Type Annotations**: Corrected inaccurate type hints (e.g., `EventHandler`).
- **Fixed Silent Failures**: Added validation to prevent silent failures in structured messaging registry configuration and unknown event type strings.
- **Fixed potential task leaks in `ServerApp`**: Ensured session handler tasks are explicitly tracked and cancelled during application shutdown.
- **Fixed potential `AssertionError` during connection closure**: Updated the required `aioquic` dependency to >= 1.3.0, incorporating an upstream fix for a race condition (`aioquic` issue #597) that could cause noisy errors (`cannot call reset() more than once`) in server logs.

## [0.7.1] - 2025-09-27

This is a hardening release focused on improving the stability and robustness of the RPC framework. It introduces a critical concurrency limiting feature and fixes a major bug in the request handling loop to enhance observability and prevent server overload.

### Added

- Added a configurable concurrency limit to the RPC framework. The new `rpc_concurrency_limit` option in `ClientConfig` and `ServerConfig` allows applications to control the maximum number of simultaneous incoming RPC requests, enhancing server stability and providing essential back-pressure against high request loads.

### Fixed

- Fixed a critical bug in the RPC ingress loop where all exceptions were silently swallowed. This ensures that unexpected errors are now correctly propagated and logged, significantly improving the framework's observability and robustness.

## [0.7.0] - 2025-09-26

This is a major feature release that introduces a high-level application protocol layer with built-in RPC and Publish/Subscribe frameworks. It also unifies the client-side proxy configuration to create a more consistent and powerful API. This version includes significant, repository-wide improvements to code style, type hint consistency, and test suite reliability.

### Added

- Implemented a built-in RPC Framework for high-performance, request-response communication. It features a JSON-RPC 2.0-like protocol over a dedicated bidirectional stream and a simple `session.rpc.call()` API.
- Implemented a built-in Publish/Subscribe Framework for efficient, channel-based messaging. It uses a simple text-based protocol over a dedicated stream and offers a Pythonic API with `async with` for subscriptions and `async for` for message consumption.
- Added End-to-End Tests and API Documentation for the new RPC and Pub/Sub frameworks.
- Introduced a `.codecov.yml` configuration to enforce code coverage thresholds.

### Changed

- Unified the Client-Side Proxy Configuration. The proxy settings are now integrated directly into `ClientConfig`, providing a single, consistent API. The old, separate `WebTransportProxy` component has been removed.
- Enhanced Reliability of All Core Managers. Refactored `ConnectionManager`, `SessionManager`, `StreamManager` with a "supervisor" pattern to ensure they shut down safely if a background task fails unexpectedly, preventing resource leaks and improving the stability of long-running applications.
- **Modernized Codebase with Python Best Practices**:
  - Standardized all module docstrings to the single-line format (PEP 257).
  - Enforced `-> None` return type annotation on all `__init__` methods (PEP 484).
  - Replaced legacy `typing.Type` with the modern built-in `type` generic (PEP 585).
  - Standardized the instantiation of all custom exception classes to use keyword arguments.
- Improved Test Suite Rigor. Enabled `strict` mode for `pytest-asyncio` to enforce explicit `@pytest.mark.asyncio` markers for all asynchronous tests and fixtures, eliminating ambiguity.

## [0.6.1] - 2025-09-20

This is a quality and hardening release focused on improving the core protocol handler's stability, refining the developer experience through documentation alignment, and ensuring the reliability of the CI/CD pipeline.

### Changed

- **Refined API Documentation and Examples**: Aligned all documentation (`README.md`, `quickstart.md`) and code examples to use the simplified top-level import path for `ConnectionError` and `SessionError`, improving usability and consistency.
- **Improved CI/CD Reliability**: Added necessary dependencies (`git`, `curl`, `gpg`) to the continuous integration workflow to harden the Codecov coverage reporting step and prevent intermittent failures.

### Fixed

- **Fixed Critical Resource Leak in Protocol Handler**: Resolved a major stability issue where a `StreamReset` on a data stream would not be properly cleaned up, preventing state and memory leaks in long-running applications.
- **Hardened Protocol Parsing**: The protocol handler now safely decodes `CLOSE_SESSION` reason strings containing invalid UTF-8 and uses a side-effect-free pattern for internal state checks, improving overall robustness.
- **Improved API Consistency**: Enhanced the `WebTransportDatagramTransport` by adding fail-fast initialization checks and wrapping unexpected internal errors in the documented `DatagramError` exception, creating a more predictable API.

## [0.6.0] - 2025-09-18

This is a critical protocol conformance release that aligns the library strictly with the `draft-ietf-webtrans-http3-13` standard. It resolves core interoperability issues with major WebTransport implementations and introduces essential mechanisms for production-grade reliability, such as session-level flow control and robust termination logic.

### BREAKING CHANGE

- The entire datagrams API has been refactored for conceptual clarity. The primary class `WebTransportDatagramDuplexStream` is renamed to `WebTransportDatagramTransport`. All related components (`DatagramBroadcaster`, `DatagramMonitor`, `DatagramReliabilityLayer`, `StructuredDatagramTransport`) and methods have been updated to use the "Transport" terminology, improving API consistency.

### Added

- Implemented a complete, spec-compliant session-level flow control system. This includes not only enforcing data and stream limits but also a reactive credit management mechanism that automatically issues `MAX_DATA` and `MAX_STREAMS` updates to prevent deadlocks, ensuring robust communication even with conservative initial settings.
- Added a resource-limited buffering mechanism for out-of-order datagrams and streams that arrive before their session is fully established, significantly improving connection reliability on complex networks.
- Implemented the protocol-mandated mapping of 32-bit application error codes to the reserved HTTP/3 error code space, enabling more granular and interoperable error signaling.

### Changed

- **Protocol Negotiation Mechanism**: Updated the HTTP/3 `SETTINGS` frame exchange to use the standardized `SETTINGS_WT_MAX_SESSIONS` parameter, replacing the obsolete `SETTINGS_ENABLE_WEBTRANSPORT`. This is the cornerstone for interoperability with modern clients and servers.
- **Session Termination**: `WebTransportSession.close()` now sends a `CLOSE_WEBTRANSPORT_SESSION` capsule for graceful shutdown, as required by the protocol, instead of relying on a simple stream reset.

### Fixed

- **Stream Reset Logic**: Ensured that upon session closure, all associated data streams are correctly reset with the `WT_SESSION_GONE` error code, fulfilling a key protocol requirement for clean resource teardown.
- **Test Suite Configuration**: Updated all relevant test clients (unit, integration, E2E, and performance) with the necessary flow control configurations. This corrects a fundamental flaw where tests would be improperly throttled, ensuring that all test results are now valid and accurate.

## [0.5.1] - 2025-09-11

This is a maintenance and quality-focused release that enhances the library's internal robustness and aligns the codebase with modern Python 3.11+ best practices. The primary enhancement is a comprehensive refactoring of `asyncio` event loop handling to use the more reliable `get_running_loop()` API, improving stability for production use cases.

### Changed

- **Modernized Asyncio Usage**: Systematically replaced all internal calls to the legacy `asyncio.get_event_loop()` with the modern `asyncio.get_running_loop()`. This change spans core components (`connection`, `utils`) and the test suite, hardening the library against potential concurrency issues and providing fail-fast behavior.
- **Improved Tooling and CI Configuration**:
  - Refined the `pytest` configuration in `pyproject.toml` to correctly execute the main E2E test suite while excluding individual, numbered test case files.
  - Removed the `isort` exclusion for `__init__.py` files to enforce a uniform import sorting style across the entire project.
  - Updated the Python 3.13 patch version in `.python-version` to align the CI environment with the latest security and bug fixes.

## [0.5.0] - 2025-09-10

This is a major feature release that significantly enhances the library's usability, performance, and resilience. It introduces three major new capabilities: a pluggable structured message layer for transmitting typed Python objects, a configurable client-side auto-reconnect strategy with exponential backoff, and selectable congestion control algorithms for performance tuning. This release also includes a comprehensive API standardization to enforce keyword-only arguments across the entire library, improving robustness and developer experience.

### BREAKING CHANGE

- The entire public API of the library has been refactored to enforce keyword-only arguments. Positional arguments in constructors and method calls are no longer supported and will raise a `TypeError`. All user code must be updated to use keyword arguments.
- The `MiddlewareProtocol` has been changed from a session processor that returns a session to a boolean validator. Existing middleware implementations must be updated to conform to this new, simpler interface.
- The `WebTransportConstants` class in the `constants.py` module has been removed. All constants are now defined at the module level and must be imported directly (e.g., `from pywebtransport.constants import SOME_CONSTANT`).

### Added

- Implemented a Structured Message Layer for transmitting typed Python objects, which includes:
  - A pluggable `Serializer` abstraction with out-of-the-box support for JSON, MsgPack, and Protobuf.
  - `StructuredStream` and `StructuredDatagramStream` wrappers that add object-level `send()` and `receive()` capabilities.
  - New `WebTransportSession.create_structured_stream()` and `create_structured_datagram_stream()` factory methods for easy access.
- Implemented a configurable client-side auto-reconnect strategy. The client can now automatically recover from transient network failures using an exponential backoff policy, controlled via new `ClientConfig` parameters.
- Implemented a congestion control algorithm selection. Users can now choose the desired algorithm (e.g., 'cubic', 'reno') in `ClientConfig` and `ServerConfig` for performance tuning.

### Changed

- Standardized the entire public API to enforce keyword-only arguments, improving clarity and preventing common errors from incorrect argument order.
- Refactored `WebTransportClient.create` into a factory method that transparently returns a specialized `ReconnectingClient` when auto-reconnect is enabled, simplifying the user experience.
- Refactored the `ReconnectingClient` to be fully driven by `ClientConfig`, improving its lifecycle management and robustness.
- Simplified the server-side `MiddlewareProtocol` to be a boolean validator, making middleware implementation more straightforward.
- Refactored the `constants` module to use a flattened, module-level namespace for simpler and more direct imports.

## [0.4.1] - 2025-09-01

This is a critical stability and quality release focused on hardening the library for production use. It addresses deep-seated concurrency flaws in all pooling mechanisms, improves the robustness of the core protocol engine, enhances error handling and diagnostics, and continues the systematic modernization of the codebase.

### Added

- **Enhanced Error Diagnostics**: Added several specific H3 and QPACK error codes to the `ErrorCodes` enum, allowing for more granular and precise protocol-level error reporting.
- **Improved Test Coverage**: Significantly increased overall test coverage from 91% to 96%, enhancing the reliability and correctness of the entire library.

### Changed

- **Modernized Codebase Style**: Systematically modernized type hint imports across the entire codebase (including `app`, `events`, `middleware`, `session`, `stream`, `types`, and `utils` modules) by migrating from the `typing` module to `collections.abc` in accordance with Python 3.11+ best practices.

### Fixed

- **Fixed Critical Concurrency Flaws in All Pooling Mechanisms**:
  - Re-architected `client.PooledClient`, `connection.ConnectionPool`, and `stream.StreamPool` to use a robust `asyncio.Condition`-based pattern. This resolves fundamental correctness issues, properly enforces resource limits (`pool_size`/`max_size`), and eliminates performance bottlenecks caused by "thundering herd" problems in previous implementations.
- **Improved Robustness of the Core Protocol Engine**:
  - Fixed multiple correctness and robustness issues in the `WebTransportH3Engine`, including correctly handling the non-fatal `pylsqpack.StreamBlocked` signal, improving the logical flow of unidirectional stream parsing, and propagating more specific error codes.
- **Improved Error Handling Consistency and Usability**:
  - Fixed an issue in `ServerCluster` where exceptions during `stop_all` and `get_cluster_stats` were silently ignored; they are now correctly propagated as an `ExceptionGroup`.
  - Changed the string representation of all `WebTransportError` exceptions to display error codes in hexadecimal format for better readability and alignment with protocol specifications.
- **Fixed Silent Failure in `DatagramQueue`**:
  - The `clear()` method on an uninitialized `DatagramQueue` no longer fails silently and now correctly raises a `DatagramError`, ensuring consistent fail-fast behavior across the component's API.

## [0.4.0] - 2025-08-26

This is a major architectural release that marks a significant milestone in the library's maturity. The core of this update is the complete re-architecture of the protocol layer, replacing the generic, `aioquic`-derived H3 component with a specialized, in-house `WebTransportH3Engine`. This change dramatically improves maintainability, reduces complexity, and perfectly aligns the protocol implementation with the specific needs of WebTransport, solidifying the library's foundation as a truly independent and production-grade solution.

**Note on Versioning**: While originally slated as a patch release (`v0.3.2`), the complete re-architecture of the core protocol engine represents a major architectural milestone for the library. To accurately reflect the significance and value of this change, it has been designated as `v0.4.0`.

### Added

- **Exposed `StreamId` and `SessionId` in the Public API**:
  - The `StreamId` and `SessionId` type aliases are now available for direct import from the top-level `pywebtransport` package. This improves the developer experience for users employing type hinting in their applications.
- **Added Comprehensive Unit Tests for the New Protocol Engine**:
  - Implemented a robust and highly-structured test suite for the new `WebTransportH3Engine` and its associated events. The tests utilize extensive mocking and parametrization to ensure correctness, protocol compliance, and resilience against errors.

### Changed

- **Re-architected the Core Protocol Engine**:
  - Replaced the general-purpose `H3Connection` with `WebTransportH3Engine`, a new, purpose-built protocol engine exclusively designed for WebTransport-over-H3. This change removes all unnecessary HTTP/3 features (like Server Push), resulting in a simpler, more efficient, and highly maintainable codebase.
  - Decoupled the protocol layer from underlying `aioquic` types by introducing a dedicated internal event system (`pywebtransport.protocol.events`). The engine now emits library-native, structured events, creating a clean and stable abstraction boundary.
  - Improved internal API ergonomics by transitioning header representation from `list[tuple[bytes, bytes]]` to the more Pythonic `dict[str, str]`, simplifying the logic in the `WebTransportProtocolHandler`.

### Fixed

- **Improved Code Consistency in the Test Suite**:
  - Updated the test suites for `WebTransportProtocolHandler`, `WebTransportStream`, and `StreamManager` to align with the new protocol engine APIs and the newly exposed public types, ensuring the entire codebase follows a consistent and modern approach.

## [0.3.1] - 2025-08-25

This is a landmark release focused on solidifying the library's architecture for production use. It addresses deep-seated concurrency flaws, enhances performance across the entire stack, and systematically modernizes the codebase to align with the latest asynchronous best practices.

### Added

- Enhanced Testing Capability by adding the `pytest-repeat` dependency, a powerful tool for identifying and fixing non-deterministic, flaky tests in complex asynchronous code.

### Changed

- **Refined CI/CD and Quality Assurance Infrastructure**:
  - Migrated the test coverage reporting and Codecov upload functionality from GitLab CI to GitHub Actions to consolidate quality checks for community contributions.
- **Modernized Concurrency Model across the Entire Library**:
  - Systematically refactored all concurrent operations (lifecycle management, cleanup, batch processing) in all high-level components to use the more robust `asyncio.TaskGroup` (Python 3.11+).
  - Re-architected the `WebTransportSendStream` to use a robust producer-consumer pattern with proper locking and events for writing data and handling backpressure.
- **Vastly Improved Concurrency Performance**:
  - Re-architected `ConnectionPool` and `PooledClient` from a single global lock to a highly concurrent per-key locking mechanism, eliminating a major performance bottleneck when handling multiple endpoints.
  - Drastically improved the performance of all manager classes (`ConnectionManager`, `SessionManager`, `StreamManager`) by making their periodic cleanup operations atomic and efficient with a single-lock strategy.
  - Optimized the `ConnectionLoadBalancer`'s health checks and the `StreamPool`'s filling mechanism by making them fully concurrent.
  - Made the `DatagramReliabilityLayer`'s retry mechanism concurrent for faster recovery from packet loss.
- **Modernized Codebase Style**:
  - Upgraded all `Enum` classes to `StrEnum` and simplified all dependent code by removing redundant `.value` calls, improving ergonomics.
  - Modernized conditional logic throughout the codebase to use `match-case` syntax for improved clarity and readability.
- **Updated Test Suites and Documentation**:
  - Comprehensively updated the entire test suite (unit, integration, E2E) and API documentation to align with the extensive architectural refactoring and ensure full coverage of the new concurrency models and fixed behaviors.

### Fixed

- **Fixed Critical Race Conditions in Core Protocol Handling**:
  - Eliminated a major stability issue in the low-level QUIC event processing loop (for both client and server) by implementing a robust, ordered `asyncio.Queue`-based pipeline, which replaced a fragile "fire-and-forget" task creation model. This change ensures strict event ordering, which, after performance evaluation, was proven to be more stable and performant than a parallelized model for this specific workload.
  - Fixed a race condition in the protocol handler's `StreamReset` processing by ensuring it is handled synchronously before other events.
  - Resolved a race condition where data on a new stream could be discarded. The protocol handler now reliably associates new streams by correctly using the parent session context already provided in H3 protocol events.
- **Fixed Critical Concurrency Bugs in High-Level Components**:
  - Resolved a severe "thundering herd" problem in `ConnectionLoadBalancer`, `ConnectionPool`, and `PooledClient` that caused redundant, wasteful resource creation under concurrent demand.
  - Fixed a critical concurrency flaw in the `DatagramReliabilityLayer` by adding proper `asyncio.Lock` protection for all shared state.
- **Fixed Major Resource and Stability Issues**:
  - Fixed a critical stability issue in `StreamBuffer` by replacing a fragile recursive implementation with a robust iterative one, preventing potential `RecursionError` crashes.
  - Fixed major bugs in the bidirectional `WebTransportStream` implementation that caused resource leaks and incomplete initialization.
  - Fixed a potential resource leak in `ServerCluster` by ensuring server instances are cleaned up correctly if startup fails.

## [0.3.0] - 2025-08-18

This is a major release focused on production-readiness, significantly enhancing the library's robustness, resource management, performance, and configurability.

**Note on Versioning**:
While building the performance test suite for v0.2.2, we discovered a series of deep-seated resource management and robustness defects. As ensuring the library's stability in production environments is paramount, we decided to prioritize addressing these issues over the originally planned functional refactoring and release the fixes as version v0.3.0.

### BREAKING CHANGE

- The `StreamManager` now fails immediately if the stream limit is reached. Previously, an attempt to create a stream beyond the configured limit would block indefinitely. It now raises a `StreamError`, making resource exhaustion explicit and allowing applications to handle it gracefully.
- `WebTransportSession.close()` now closes the underlying `WebTransportConnection` by default. This provides a more intuitive default behavior. To close only the session without terminating the connection, use `session.close(close_connection=False)`.

### Added

- Implemented a server-side idle connection timeout. The server can now be configured to automatically close connections that have been inactive for a specified duration, a critical feature for production environments.
- Introduced a performance-oriented "fire-and-forget" write mode. The `WebTransportSendStream.write()` method now accepts a `wait_flush=False` parameter to allow high-throughput applications to buffer data without waiting for network I/O on every call.
- Added a new `CONNECTION_CLOSED` event to distinguish graceful connection closures from unexpected losses (`CONNECTION_LOST`), enabling more precise lifecycle management.
- Added a comprehensive integration test suite to validate the end-to-end behavior of the client, server, and application framework.
- Added a new performance test suite to measure and benchmark key metrics like connection latency, stream throughput, and resource usage.

### Changed

- Overhauled the resource management architecture to be event-driven. Managers (`ConnectionManager`, `SessionManager`) now use event listeners and `weakref` to clean up closed resources almost instantaneously, replacing the less efficient polling mechanism and improving responsiveness.
- Enhanced the entire configuration system. The `ClientConfig` and `ServerConfig` objects now include a wide range of new, fully validated parameters. This configuration is now correctly propagated from the top-level client/server down to every new session and stream.
- Refactored background task management. Responsibility for periodic cleanup and idle checks has been delegated from the main `WebTransportServer` to the specialized `ConnectionManager` and `SessionManager` components, improving architectural separation of concerns.
- Updated API documentation for 13 core components to reflect the new features, lifecycle behaviors, and configuration options.

### Fixed

- Fixed a critical memory leak in the protocol handler caused by a circular reference between the `WebTransportConnection` and `WebTransportProtocolHandler` objects.
- Fixed a severe resource leak in the `StreamManager` where the `asyncio.Semaphore` controlling the stream limit was not released upon shutdown, which could lead to deadlocks.
- Eliminated "zombie sessions" by correctly linking the `WebTransportSession` lifecycle to its parent `WebTransportConnection`. Sessions are now automatically cleaned up when the underlying connection is lost or closed.
- Fixed a bug in the CI/CD pipeline that caused inaccurate code coverage reporting for parallel test jobs.
- Fixed bugs in the client and server application layers where configuration values from `ClientConfig` and `ServerConfig` were not being correctly applied to new connections and sessions.

## [0.2.1] - 2025-08-07

This is a patch release focused on improving the reliability of the protocol handler and the CI/CD pipeline.

### Changed

- Hardened the CI/CD pipeline by fixing parallel coverage reporting, resolving Codecov repository detection issues, and ensuring the GitHub sync step is more robust.
- Refined development dependencies by removing `pre-commit` from the core dev setup and updated the `dev-requirements.txt` lock file.
- Improved package metadata in `pyproject.toml` for better discoverability on PyPI.

### Fixed

- Eliminated race condition warnings during session shutdown. A race condition that occurred during rapid connection teardown would cause false positive warnings for late-arriving packets (both datagrams and streams). The handler now correctly and silently drops these packets, aligning with best practices and improving log clarity.

## [0.2.0] - 2025-08-06

This is a major release focused on enhancing runtime safety and modernizing the library for Python 3.11 and newer. It introduces significant, backward-incompatible changes to the asynchronous object lifecycle.

### BREAKING CHANGE

- Core components (e.g., Streams, Managers, Pools) now require activation via an `async with` block or a dedicated factory. Direct instantiation and use without proper initialization will raise a runtime error. This change is fundamental to ensuring runtime safety and event loop independence.

### Added

- Integrated `pip-tools` to manage and lock development dependencies, ensuring fully reproducible environments.

### Changed

- Upgraded the minimum required Python version from 3.8 to 3.11.
- Modernized the entire codebase to use modern type hint syntax (`X | Y`, built-in generics, `typing.Self`) available in Python 3.11+.
- Refactored all core components to defer the initialization of `asyncio` primitives until runtime, decoupling object instantiation from a running event loop.
- Introduced an `initialize()` pattern for resource-like objects (Streams, Sessions) to restore a convenient "get-and-use" API while maintaining runtime safety.
- Updated project documentation, including user guides, the API reference (`docs/`), and the contributor guide (`CONTRIBUTING.md`), to reflect the new asynchronous object lifecycle and initialization patterns.
- Overhauled the unit test suite to use asynchronous fixtures, aligning with the new component lifecycle contracts.
- Refactored CI/CD pipelines to use the locked `dev-requirements.txt` for improved reliability and efficiency.
- Consolidated development tool configurations (e.g., from `tox.ini`) into `pyproject.toml`.

### Fixed

- Eliminated a critical race condition by atomically delivering the first data payload with the stream opening event, preventing data loss.
- Resolved a lifecycle violation in the server application framework where sessions were not being properly initialized.
- Replaced the deprecated `datetime.utcnow()` with the timezone-aware `datetime.now(timezone.utc)`.
- Corrected improper `await` usage for asynchronous properties throughout the test suite.

## [0.1.2] - 2025-07-30

### Added

- Introduced a `DeprecationWarning` for Python versions below 3.11, signaling the planned removal of support in v0.2.0.
- Integrated `tox` and `pyenv` configurations to streamline the development and testing workflow for contributors.

### Changed

- Refactored internal module imports to use absolute paths, improving code structure and maintainability.
- Enhanced code quality by resolving all MyPy warnings within the test suite.

### Fixed

- Corrected an issue in the CI pipeline that prevented code coverage reports from being displayed correctly.

## [0.1.1] - 2025-07-28

### Added

- A robust, end-to-end CI/CD pipeline for automated testing, coverage reporting, and deployment.
- A public-facing CI workflow on GitHub Actions for pull request validation and build status badges.

### Changed

- Refactored unit tests to be independent of hardcoded version strings, improving maintainability.

## [0.1.0] - 2025-07-27

### Added

- Implemented the core WebTransport protocol over HTTP/3 and QUIC.
- Added a high-level `ServerApp` with path-based routing and middleware capabilities.
- Added a high-level asynchronous `WebTransportClient` for establishing and managing connections.
- Implemented a robust `WebTransportSession` class to encapsulate stream and datagram operations.
- Added support for bidirectional (`WebTransportStream`) and unidirectional (`WebTransportSendStream`, `WebTransportReceiveStream`) streams.
- Added support for sending and receiving unreliable datagrams for low-latency communication.
- Implemented connection pooling utilities, available via `pywebtransport.client.ClientPool`.
- Implemented a connection load balancer, available via `pywebtransport.connection.ConnectionLoadBalancer`.
- Introduced a flexible configuration system with `ClientConfig` and `ServerConfig`.
- Added built-in utilities for SSL/TLS certificate handling and generation of self-signed certificates.
- Implemented performance statistics collection for client and server monitoring.
- Provided a comprehensive logging infrastructure for debugging purposes.
- Ensured full `async/await` API support with complete type annotations.
- Established cross-platform compatibility for Python 3.8 and newer.

### Dependencies

- aioquic (>=1.2.0,<2.0.0) for QUIC protocol support
- cryptography (>=45.0.4,<46.0.0) for SSL/TLS operations
- typing-extensions (>=4.14.0,<5.0.0) for Python <3.10 support

[Unreleased]: https://github.com/wtransport/pywebtransport/compare/v0.25.0...HEAD
[0.25.0]: https://github.com/wtransport/pywebtransport/compare/v0.24.1...v0.25.0
[0.24.1]: https://github.com/wtransport/pywebtransport/compare/v0.24.0...v0.24.1
[0.24.0]: https://github.com/wtransport/pywebtransport/compare/v0.23.1...v0.24.0
[0.23.1]: https://github.com/wtransport/pywebtransport/compare/v0.23.0...v0.23.1
[0.23.0]: https://github.com/wtransport/pywebtransport/compare/v0.22.1...v0.23.0
[0.22.1]: https://github.com/wtransport/pywebtransport/compare/v0.22.0...v0.22.1
[0.22.0]: https://github.com/wtransport/pywebtransport/compare/v0.21.1...v0.22.0
[0.21.1]: https://github.com/wtransport/pywebtransport/compare/v0.21.0...v0.21.1
[0.21.0]: https://github.com/wtransport/pywebtransport/compare/v0.20.1...v0.21.0
[0.20.1]: https://github.com/wtransport/pywebtransport/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/wtransport/pywebtransport/compare/v0.19.1...v0.20.0
[0.19.1]: https://github.com/wtransport/pywebtransport/compare/v0.19.0...v0.19.1
[0.19.0]: https://github.com/wtransport/pywebtransport/compare/v0.18.1...v0.19.0
[0.18.1]: https://github.com/wtransport/pywebtransport/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/wtransport/pywebtransport/compare/v0.17.1...v0.18.0
[0.17.1]: https://github.com/wtransport/pywebtransport/compare/v0.17.0...v0.17.1
[0.17.0]: https://github.com/wtransport/pywebtransport/compare/v0.16.1...v0.17.0
[0.16.1]: https://github.com/wtransport/pywebtransport/compare/v0.16.0...v0.16.1
[0.16.0]: https://github.com/wtransport/pywebtransport/compare/v0.15.1...v0.16.0
[0.15.1]: https://github.com/wtransport/pywebtransport/compare/v0.15.0...v0.15.1
[0.15.0]: https://github.com/wtransport/pywebtransport/compare/v0.14.1...v0.15.0
[0.14.1]: https://github.com/wtransport/pywebtransport/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/wtransport/pywebtransport/compare/v0.13.1...v0.14.0
[0.13.1]: https://github.com/wtransport/pywebtransport/compare/v0.13.0...v0.13.1
[0.13.0]: https://github.com/wtransport/pywebtransport/compare/v0.12.1...v0.13.0
[0.12.1]: https://github.com/wtransport/pywebtransport/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/wtransport/pywebtransport/compare/v0.11.0...v0.12.0
[0.11.1]: https://github.com/wtransport/pywebtransport/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/wtransport/pywebtransport/compare/v0.10.1...v0.11.0
[0.10.1]: https://github.com/wtransport/pywebtransport/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/wtransport/pywebtransport/compare/v0.9.1...v0.10.0
[0.9.1]: https://github.com/wtransport/pywebtransport/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/wtransport/pywebtransport/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/wtransport/pywebtransport/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/wtransport/pywebtransport/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/wtransport/pywebtransport/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/wtransport/pywebtransport/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/wtransport/pywebtransport/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/wtransport/pywebtransport/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/wtransport/pywebtransport/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/wtransport/pywebtransport/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/wtransport/pywebtransport/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/wtransport/pywebtransport/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/wtransport/pywebtransport/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/wtransport/pywebtransport/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/wtransport/pywebtransport/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/wtransport/pywebtransport/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/wtransport/pywebtransport/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/wtransport/pywebtransport/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/wtransport/pywebtransport/releases/tag/v0.1.0

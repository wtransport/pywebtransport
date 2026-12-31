//! Runtime reactor.

use std::future;
use std::io::{self, Error, ErrorKind, IoSliceMut};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::slice;
use std::sync::{Arc, mpsc};
use std::task::Poll;
use std::thread::{self, Builder, JoinHandle};
use std::time::Instant;

use bytes::BytesMut;
use quinn_proto::{EcnCodepoint as QuicEcnCodepoint, Transmit as QuicTransmit};
use quinn_udp::{
    EcnCodepoint as UdpEcnCodepoint, RecvMeta, Transmit as UdpTransmit, UdpSocketState,
};
use tokio::io::Interest;
use tokio::net::UdpSocket as TokioUdpSocket;
use tokio::runtime::Builder as TokioBuilder;
use tokio::select;
use tokio::time::{self, Instant as TokioInstant};
use tracing::debug;

use crate::common::configuration::{RustClientConfiguration, RustServerConfiguration};
use crate::runtime::channel::{RuntimeCommand, RuntimeCommandRx, RuntimeEvent, RuntimeEventTx};
use crate::transport::endpoint::TransportEndpoint;

pub(crate) type WakerCallback = Arc<dyn Fn() + Send + Sync>;

const UDP_DATAGRAM_WORKSPACE_SIZE: usize = 65536;
const UDP_POLL_DATAGRAMS: usize = 64;

pub(crate) struct Reactor {
    command_rx: RuntimeCommandRx,
    datagram_workspace: Box<[u8]>,
    endpoint: TransportEndpoint,
    event_tx: RuntimeEventTx,
    sockets: Vec<BoundSocket>,
    start_instant: Instant,
    waker: WakerCallback,
}

impl Reactor {
    fn new(
        command_rx: RuntimeCommandRx,
        endpoint: TransportEndpoint,
        event_tx: RuntimeEventTx,
        sockets: Vec<(UdpSocket, UdpSocketState)>,
        waker: WakerCallback,
    ) -> io::Result<Self> {
        let mut bound_sockets = Vec::new();

        for (socket, state) in sockets {
            let socket = TokioUdpSocket::from_std(socket)?;
            let is_ipv4 = socket.local_addr().is_ok_and(|address| address.is_ipv4());

            bound_sockets.push(BoundSocket {
                is_ipv4,
                socket,
                state,
            });
        }

        debug!(
            "runtime_reactor create actual={:?}",
            endpoint.local_addresses()
        );

        Ok(Self {
            command_rx,
            datagram_workspace: vec![0u8; UDP_DATAGRAM_WORKSPACE_SIZE].into_boxed_slice(),
            endpoint,
            event_tx,
            sockets: bound_sockets,
            start_instant: Instant::now(),
            waker,
        })
    }

    pub(crate) fn start_client(
        command_rx: RuntimeCommandRx,
        configuration: RustClientConfiguration,
        event_tx: RuntimeEventTx,
        waker: WakerCallback,
    ) -> io::Result<(JoinHandle<()>, Vec<SocketAddr>)> {
        let addresses = [
            SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
            SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        ];
        let sockets = Self::bind_sockets(&addresses, false)?;
        let local_addresses = sockets
            .iter()
            .map(|(socket, _)| socket.local_addr())
            .collect::<io::Result<Vec<_>>>()?;
        let may_fragment = sockets.iter().any(|(_, state)| state.may_fragment());
        let endpoint =
            TransportEndpoint::new_client(configuration, local_addresses.clone(), may_fragment)?;
        let reactor_thread = Self::start(command_rx, endpoint, event_tx, sockets, waker)?;

        Ok((reactor_thread, local_addresses))
    }

    pub(crate) fn start_server(
        command_rx: RuntimeCommandRx,
        configuration: RustServerConfiguration,
        event_tx: RuntimeEventTx,
        waker: WakerCallback,
    ) -> io::Result<(JoinHandle<()>, Vec<SocketAddr>)> {
        let bind_address = (configuration.bind_host.as_str(), configuration.bind_port);
        let addresses: Vec<SocketAddr> = bind_address.to_socket_addrs()?.collect();
        let sockets = Self::bind_sockets(&addresses, true)?;
        let local_addresses = sockets
            .iter()
            .map(|(socket, _)| socket.local_addr())
            .collect::<io::Result<Vec<_>>>()?;
        let may_fragment = sockets.iter().any(|(_, state)| state.may_fragment());
        let endpoint =
            TransportEndpoint::new_server(configuration, local_addresses.clone(), may_fragment)?;
        let reactor_thread = Self::start(command_rx, endpoint, event_tx, sockets, waker)?;

        Ok((reactor_thread, local_addresses))
    }

    fn bind_sockets(
        addresses: &[SocketAddr],
        is_port_shared: bool,
    ) -> io::Result<Vec<(UdpSocket, UdpSocketState)>> {
        let mut sockets = Vec::new();
        let mut ipv4_bound = false;
        let mut ipv6_bound = false;
        let mut last_error = None;
        let mut shared_port = None;

        for mut address in addresses.iter().copied() {
            if address.is_ipv4() && ipv4_bound {
                continue;
            }
            if address.is_ipv6() && ipv6_bound {
                continue;
            }

            if let Some(port) = shared_port {
                address.set_port(port);
            }

            match UdpSocket::bind(address) {
                Err(e) => {
                    debug!("runtime_socket create failed actual={address:?} error={e:?}");
                    last_error = Some(e);
                }
                Ok(socket) => {
                    socket.set_nonblocking(true)?;
                    let state = UdpSocketState::new((&socket).into())?;
                    if is_port_shared && shared_port.is_none() {
                        shared_port = Some(socket.local_addr()?.port());
                    }
                    sockets.push((socket, state));
                    if address.is_ipv4() {
                        ipv4_bound = true;
                    }
                    if address.is_ipv6() {
                        ipv6_bound = true;
                    }
                }
            }
        }

        if sockets.is_empty() {
            return Err(last_error.unwrap_or_else(|| Error::from(ErrorKind::InvalidInput)));
        }

        Ok(sockets)
    }

    async fn flush_transmits(&mut self) {
        let now_instant = Instant::now();
        let now = now_instant.duration_since(self.start_instant).as_secs_f64();

        loop {
            let max_datagrams = self
                .sockets
                .iter()
                .map(|bound_socket| bound_socket.state.max_gso_segments())
                .min()
                .unwrap_or(1);

            let Some(transmit) = self.endpoint.poll_transmit(max_datagrams, now, now_instant)
            else {
                break;
            };

            self.send_transmit(&transmit).await;
        }
    }

    fn flush_transport_events(&mut self) {
        let mut has_events = false;

        while let Some(event) = self.endpoint.poll_transport_event() {
            self.event_tx.push(RuntimeEvent::TransportEvent(event));
            has_events = true;
        }

        if has_events {
            (self.waker)();
        }
    }

    fn handle_command(&mut self, command: RuntimeCommand) {
        let now_instant = Instant::now();
        let now = now_instant.duration_since(self.start_instant).as_secs_f64();

        match command {
            RuntimeCommand::CancelCreateConnectionCommand { command_id } => {
                self.endpoint
                    .cancel_create_connection_command(command_id, now, now_instant);
            }
            RuntimeCommand::CreateConnection {
                authority,
                command_id,
                remote_addresses,
                server_name,
            } => {
                self.endpoint.create_connection(
                    command_id,
                    authority,
                    remote_addresses,
                    server_name,
                    now_instant,
                );
            }
            RuntimeCommand::ProtocolEvent {
                command_id,
                event,
                handle,
            } => {
                self.endpoint
                    .handle_protocol_event(handle, command_id, event, now, now_instant);
            }
            RuntimeCommand::ShutdownReactor => {
                self.endpoint.shutdown(now, now_instant);
            }
        }
    }

    async fn receive_datagrams(&mut self) {
        let mut datagrams = Vec::new();

        for bound_socket in &self.sockets {
            let mut count = 0;

            while count < UDP_POLL_DATAGRAMS {
                let mut metadata = RecvMeta::default();

                let result = bound_socket.socket.try_io(Interest::READABLE, || {
                    bound_socket.state.recv(
                        (&bound_socket.socket).into(),
                        &mut [IoSliceMut::new(&mut self.datagram_workspace)],
                        slice::from_mut(&mut metadata),
                    )
                });

                if result.is_err() {
                    break;
                }

                let received = self
                    .datagram_workspace
                    .get(..metadata.len)
                    .unwrap_or_default();

                let mut data = BytesMut::from(received);
                let ecn = metadata
                    .ecn
                    .and_then(|ecn| QuicEcnCodepoint::from_bits(ecn as u8));

                loop {
                    let datagram = data.split_to(metadata.stride.min(data.len()));

                    datagrams.push((metadata.addr, metadata.dst_ip, ecn, datagram));
                    count += 1;

                    if data.is_empty() {
                        break;
                    }
                }
            }
        }

        for (remote_address, local_ip, ecn, data) in datagrams {
            let now_instant = Instant::now();
            let now = now_instant.duration_since(self.start_instant).as_secs_f64();

            let transmit = self.endpoint.handle_datagram(
                remote_address,
                local_ip,
                ecn,
                data,
                now,
                now_instant,
            );

            if let Some(transmit) = transmit {
                self.send_transmit(&transmit).await;
            }
        }
    }

    async fn run(mut self) {
        while !self.endpoint.is_shutdown() || self.endpoint.has_connections() {
            let timeout = self.endpoint.poll_timeout();
            let sleep_future = async {
                if let Some(timeout) = timeout {
                    time::sleep_until(TokioInstant::from_std(timeout)).await;
                } else {
                    future::pending::<()>().await;
                }
            };
            let readable_future = future::poll_fn(|context| {
                let mut readable = Poll::Pending;

                for bound_socket in &self.sockets {
                    if bound_socket.socket.poll_recv_ready(context).is_ready() {
                        readable = Poll::Ready(());
                    }
                }

                readable
            });

            select! {
                command = self.command_rx.recv() => {
                    let Some(command) = command else { break; };

                    self.handle_command(command);
                }
                () = readable_future => {
                    self.receive_datagrams().await;
                }
                () = sleep_future => {
                    let now_instant = Instant::now();
                    let now = now_instant.duration_since(self.start_instant).as_secs_f64();

                    self.endpoint.handle_timeout(now, now_instant);
                }
            }

            self.flush_transmits().await;
            self.flush_transport_events();
        }
    }

    async fn send_transmit(&self, transmit: &QuicTransmit) {
        let address = transmit.destination;
        let workspace = self.endpoint.transmit_workspace();

        if let Some(contents) = workspace.get(..transmit.size) {
            let is_ipv4 = address.is_ipv4();
            let target_socket = self
                .sockets
                .iter()
                .find(|bound_socket| bound_socket.is_ipv4 == is_ipv4);

            if let Some(bound_socket) = target_socket {
                let udp_transmit = UdpTransmit {
                    destination: address,
                    ecn: transmit
                        .ecn
                        .and_then(|ecn| UdpEcnCodepoint::from_bits(ecn as u8)),
                    contents,
                    segment_size: transmit.segment_size,
                    src_ip: transmit.src_ip,
                };

                let result = bound_socket
                    .socket
                    .async_io(Interest::WRITABLE, || {
                        bound_socket
                            .state
                            .try_send((&bound_socket.socket).into(), &udp_transmit)
                    })
                    .await;

                if let Err(e) = result {
                    debug!("runtime_socket send failed actual={address:?} error={e:?}");
                }
            }
        }
    }

    fn start(
        command_rx: RuntimeCommandRx,
        endpoint: TransportEndpoint,
        event_tx: RuntimeEventTx,
        sockets: Vec<(UdpSocket, UdpSocketState)>,
        waker: WakerCallback,
    ) -> io::Result<JoinHandle<()>> {
        let (tx, rx) = mpsc::sync_channel::<io::Result<()>>(0);

        let reactor_thread =
            Builder::new()
                .name("pywebtransport-reactor".into())
                .spawn(move || {
                    let runtime = match TokioBuilder::new_current_thread().enable_all().build() {
                        Err(e) => {
                            debug!("runtime_reactor create failed error={e:?}");
                            tx.send(Err(e)).ok();
                            return;
                        }
                        Ok(runtime) => runtime,
                    };

                    runtime.block_on(async move {
                        let reactor =
                            match Self::new(command_rx, endpoint, event_tx, sockets, waker) {
                                Err(e) => {
                                    debug!("runtime_reactor create failed error={e:?}");
                                    tx.send(Err(e)).ok();
                                    return;
                                }
                                Ok(reactor) => reactor,
                            };

                        tx.send(Ok(())).ok();

                        reactor.run().await;
                    });
                })?;

        rx.recv().map_err(Error::other)??;

        Ok(reactor_thread)
    }
}

impl Drop for Reactor {
    fn drop(&mut self) {
        debug!("runtime_reactor destroy");
        self.event_tx.push(RuntimeEvent::ReactorShutdown {
            is_panicking: thread::panicking(),
        });

        (self.waker)();
    }
}

struct BoundSocket {
    is_ipv4: bool,
    socket: TokioUdpSocket,
    state: UdpSocketState,
}

#[cfg(test)]
mod tests;

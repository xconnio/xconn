//! Large UDP buffers reduce packet loss under load on QUIC connections.
use crate::router::{ConnectionSlot, Router};
use quinn::{AsyncUdpSocket, UdpPoller, udp};
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::watch;

pub(crate) const BUFFER: usize = 4 << 20;
const MIN_BUFFER: usize = 256 << 10;

/// Flow-control windows for relaying: quinn's 1.25 MB stream window caps a stream at 60 MB/s over a 20 ms round trip.
pub fn transport_config() -> quinn::TransportConfig {
    let mut config = quinn::TransportConfig::default();
    config
        .stream_receive_window(quinn::VarInt::from_u32(8 << 20))
        .receive_window(quinn::VarInt::from_u32(32 << 20))
        .send_window(16 << 20);
    config
}

/// Clients ping an idle connection, so it outlasts the 30-second idle timeout.
pub(crate) fn client_transport_config() -> quinn::TransportConfig {
    let mut config = transport_config();
    config.keep_alive_interval(Some(std::time::Duration::from_secs(15)));
    config
}

#[cfg(feature = "webtransport")]
pub(crate) fn socket(addr: SocketAddr) -> io::Result<std::net::UdpSocket> {
    bind(addr, true)
}

/// Only clients go dual-stack: listeners on `0.0.0.0` and `[::]` must be able to share a port.
fn bind(addr: SocketAddr, dual_stack: bool) -> io::Result<std::net::UdpSocket> {
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(addr),
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    if dual_stack && addr.is_ipv6() {
        let _ = socket.set_only_v6(false);
    }
    // BSDs reject a size above their limit instead of capping it.
    let mut size = BUFFER;
    while socket.set_recv_buffer_size(size).is_err() && size > MIN_BUFFER {
        size /= 2;
    }
    let mut size = BUFFER;
    while socket.set_send_buffer_size(size).is_err() && size > MIN_BUFFER {
        size /= 2;
    }
    socket.bind(&addr.into())?;
    Ok(socket.into())
}

fn open(addr: SocketAddr, server: bool) -> io::Result<(std::net::UdpSocket, Arc<dyn quinn::Runtime>)> {
    let socket = bind(addr, !server)?;
    if server {
        for (name, size, limit) in capped(&socket) {
            tracing::warn!(
                "UDP {name} buffer is {size} bytes, less than the {BUFFER} requested; raise {limit} to avoid packet loss under load"
            );
        }
    }
    let runtime = quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime found"))?;
    Ok((socket, runtime))
}

#[cfg(feature = "quic")]
pub(crate) fn client(addr: SocketAddr) -> io::Result<quinn::Endpoint> {
    let (socket, runtime) = open(addr, false)?;
    quinn::Endpoint::new(quinn::EndpointConfig::default(), None, socket, runtime)
}

/// Random connection IDs of 64 bits. Quinn's default ones have 24 random bits, and it does not check
/// that the one in a Retry is unused, so a new client could be taken for an open connection.
struct ConnectionIds;

impl quinn::ConnectionIdGenerator for ConnectionIds {
    fn generate_cid(&mut self) -> quinn::ConnectionId {
        let mut id = [0; 8];
        getrandom::fill(&mut id).expect("the system has no random numbers");
        quinn::ConnectionId::new(&id)
    }

    fn cid_len(&self) -> usize {
        8
    }

    fn cid_lifetime(&self) -> Option<Duration> {
        None
    }
}

/// An endpoint whose port the caller can free while closed connections still drain.
pub(crate) fn listener(addr: SocketAddr, server: quinn::ServerConfig) -> io::Result<(quinn::Endpoint, Port)> {
    let (socket, runtime) = open(addr, true)?;
    let (socket, port) = lend(runtime.wrap_udp_socket(socket)?);
    let mut config = quinn::EndpointConfig::default();
    config.cid_generator(|| Box::new(ConnectionIds));
    let endpoint = quinn::Endpoint::new_with_abstract_socket(config, Some(server), socket, runtime)?;
    Ok((endpoint, port))
}

/// The next connection within the router's connection limits. While there are any, clients first
/// prove that they own their address, so a forged one cannot use up the allowance of another client.
pub(crate) async fn accept(endpoint: &quinn::Endpoint, router: &Router) -> Option<(quinn::Incoming, ConnectionSlot)> {
    loop {
        let incoming = endpoint.accept().await?;
        if router.limits_connections() && !incoming.remote_address_validated() {
            // The client connects again with proof, and is charged then.
            let _ = incoming.retry();
        } else if let Some(slot) = router.admit_connection(Some(incoming.remote_address().ip())) {
            return Some((incoming, slot));
        } else {
            incoming.refuse();
        }
    }
}

fn lend(socket: Arc<dyn AsyncUdpSocket>) -> (Arc<BorrowedSocket>, Port) {
    let (in_use, freed) = watch::channel(());
    let socket = Arc::new(OwnedSocket {
        socket,
        in_use,
        pollers: Mutex::default(),
    });
    (
        Arc::new(BorrowedSocket(Arc::downgrade(&socket))),
        Port { socket, freed },
    )
}

/// How long a closed listener may take to tell its clients. A client that misses the notice after
/// that notices only at its idle timeout.
const CLOSE_GRACE: Duration = Duration::from_millis(20);

/// Keeps a listener's port in use. Quinn holds its socket until every closed connection has drained,
/// which takes several round trips, and until every task that uses a stream has ended, which may
/// wait for the application. So quinn only borrows the socket. Listeners sharing a port each hold
/// a clone, and the port is free once all of them have freed it.
#[derive(Clone)]
pub(crate) struct Port {
    socket: Arc<OwnedSocket>,
    freed: watch::Receiver<()>,
}

impl Port {
    /// Free the port of a closed endpoint.
    pub(crate) async fn free(self, endpoint: &quinn::Endpoint) {
        let _ = tokio::time::timeout(CLOSE_GRACE, endpoint.wait_idle()).await;
        drop(self.socket);
        // Another thread may be sending on the socket.
        crate::server::ended(self.freed).await;
    }
}

#[derive(Debug)]
struct OwnedSocket {
    socket: Arc<dyn AsyncUdpSocket>,
    /// Dropped after the socket, here and in each poller, to report that the port is free.
    in_use: watch::Sender<()>,
    pollers: Mutex<Vec<Weak<LentPoller>>>,
}

impl Drop for OwnedSocket {
    fn drop(&mut self) {
        // A connection keeps its poller, which holds the socket, even while it cannot send.
        for poller in self.pollers.get_mut().unwrap().iter().filter_map(Weak::upgrade) {
            poller.lock().unwrap().take();
        }
    }
}

type Poller = Pin<Box<dyn UdpPoller>>;
type LentPoller = Mutex<Option<(Poller, watch::Sender<()>)>>;

/// Discards packets once its socket is gone.
#[derive(Debug)]
struct BorrowedSocket(Weak<OwnedSocket>);

impl AsyncUdpSocket for BorrowedSocket {
    fn create_io_poller(self: Arc<Self>) -> Poller {
        let lent = Arc::<LentPoller>::default();
        if let Some(owned) = self.0.upgrade() {
            *lent.lock().unwrap() = Some((owned.socket.clone().create_io_poller(), owned.in_use.clone()));
            let mut pollers = owned.pollers.lock().unwrap();
            if pollers.len() == pollers.capacity() {
                pollers.retain(|poller| poller.strong_count() > 0);
            }
            pollers.push(Arc::downgrade(&lent));
        }
        Box::pin(BorrowedPoller(lent))
    }

    fn try_send(&self, transmit: &udp::Transmit<'_>) -> io::Result<()> {
        self.0.upgrade().map_or(Ok(()), |owned| owned.socket.try_send(transmit))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        buffers: &mut [io::IoSliceMut<'_>],
        meta: &mut [udp::RecvMeta],
    ) -> Poll<io::Result<usize>> {
        self.0
            .upgrade()
            .map_or(Poll::Pending, |owned| owned.socket.poll_recv(cx, buffers, meta))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        let owned = self.0.upgrade().ok_or(io::ErrorKind::NotConnected)?;
        owned.socket.local_addr()
    }

    fn max_transmit_segments(&self) -> usize {
        self.0.upgrade().map_or(1, |owned| owned.socket.max_transmit_segments())
    }

    fn max_receive_segments(&self) -> usize {
        self.0.upgrade().map_or(1, |owned| owned.socket.max_receive_segments())
    }

    fn may_fragment(&self) -> bool {
        self.0.upgrade().is_none_or(|owned| owned.socket.may_fragment())
    }
}

/// Quinn reuses it for every packet of a connection, so polling must not allocate.
#[derive(Debug)]
struct BorrowedPoller(Arc<LentPoller>);

impl UdpPoller for BorrowedPoller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.0.lock().unwrap().as_mut() {
            Some((poller, _)) => poller.as_mut().poll_writable(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

fn capped(socket: &std::net::UdpSocket) -> Vec<(&'static str, usize, &'static str)> {
    let socket = socket2::SockRef::from(socket);
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let (receive, send, reported) = ("net.core.rmem_max", "net.core.wmem_max", 2);
    #[cfg(target_os = "macos")]
    let (receive, send, reported) = ("kern.ipc.maxsockbuf", "kern.ipc.maxsockbuf", 1);
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    let (receive, send, reported) = ("the OS socket buffer limit", "the OS socket buffer limit", 1);
    [
        ("receive", socket.recv_buffer_size(), receive),
        ("send", socket.send_buffer_size(), send),
    ]
    .into_iter()
    // Linux reports double the size it granted.
    .filter_map(|(name, size, limit)| Some((name, size.ok()? / reported, limit)))
    .filter(|&(_, size, _)| size < BUFFER)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    fn ipv6_client_sockets_also_reach_ipv4() {
        let Ok(socket) = super::bind("[::]:0".parse().unwrap(), true) else {
            return;
        };
        assert!(!socket2::SockRef::from(&socket).only_v6().unwrap());
    }

    #[test]
    fn small_buffers_are_reported() {
        let socket = super::bind("127.0.0.1:0".parse().unwrap(), false).unwrap();
        let reference = socket2::SockRef::from(&socket);
        reference.set_recv_buffer_size(4096).unwrap();
        reference.set_send_buffer_size(4096).unwrap();
        let capped: Vec<_> = super::capped(&socket).into_iter().map(|(name, _, _)| name).collect();
        assert_eq!(capped, ["receive", "send"]);
    }

    #[test]
    fn connection_ids_do_not_repeat() {
        use quinn::ConnectionIdGenerator;
        let ids: std::collections::HashSet<_> = (0..100_000).map(|_| ConnectionIds.generate_cid()).collect();
        assert_eq!(ids.len(), 100_000);
    }

    /// A socket that stops being writable on request and counts the pollers made for it.
    #[derive(Debug)]
    struct StallingSocket {
        socket: Arc<dyn AsyncUdpSocket>,
        stalled: AtomicBool,
        pollers: AtomicUsize,
    }

    #[derive(Debug)]
    struct StallingPoller(Arc<StallingSocket>);

    impl UdpPoller for StallingPoller {
        fn poll_writable(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.0.stalled.load(SeqCst) {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }
    }

    impl AsyncUdpSocket for StallingSocket {
        fn create_io_poller(self: Arc<Self>) -> Poller {
            self.pollers.fetch_add(1, SeqCst);
            Box::pin(StallingPoller(self))
        }

        fn try_send(&self, transmit: &udp::Transmit<'_>) -> io::Result<()> {
            self.socket.try_send(transmit)
        }

        fn poll_recv(
            &self,
            cx: &mut Context<'_>,
            buffers: &mut [io::IoSliceMut<'_>],
            meta: &mut [udp::RecvMeta],
        ) -> Poll<io::Result<usize>> {
            self.socket.poll_recv(cx, buffers, meta)
        }

        fn local_addr(&self) -> io::Result<SocketAddr> {
            self.socket.local_addr()
        }
    }

    #[tokio::test]
    async fn a_stalled_writer_does_not_keep_the_port() {
        let (socket, runtime) = open("127.0.0.1:0".parse().unwrap(), true).unwrap();
        let socket = Arc::new(StallingSocket {
            socket: runtime.wrap_udp_socket(socket).unwrap(),
            stalled: AtomicBool::new(false),
            pollers: AtomicUsize::new(0),
        });
        let address = socket.local_addr().unwrap();
        let stalling = Arc::downgrade(&socket);
        let (borrowed, port) = lend(socket);
        let mut poller = borrowed.clone().create_io_poller();
        let mut cx = Context::from_waker(std::task::Waker::noop());

        for _ in 0..100 {
            assert!(poller.as_mut().poll_writable(&mut cx).is_ready());
        }
        let socket = stalling.upgrade().unwrap();
        assert_eq!(socket.pollers.load(SeqCst), 1, "sending must reuse the poller");
        socket.stalled.store(true, SeqCst);
        drop(socket);
        assert!(poller.as_mut().poll_writable(&mut cx).is_pending());

        let endpoint =
            quinn::Endpoint::new_with_abstract_socket(quinn::EndpointConfig::default(), None, borrowed, runtime)
                .unwrap();
        endpoint.close(0u32.into(), b"");
        tokio::time::timeout(Duration::from_secs(5), port.free(&endpoint))
            .await
            .unwrap();
        std::net::UdpSocket::bind(address).unwrap();
    }
}

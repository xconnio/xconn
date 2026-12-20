//! Links between the routers of one cluster. Each pair of nodes keeps one TCP link, authenticated
//! with the `xconn-cluster` handshake, kept alive with pings and dialed again when it drops.
//! Use [`crate::Router::clustered`] to route calls and events across nodes. The link-level
//! [`Cluster::start`], `Handler`, `Link` and `Frame` items are hidden: they follow the link
//! protocol, which can change in any release.
//!
//! Each configured peer address has one dial task; a node that dialed us needs no address, so a
//! pair links when either side knows the other. When both sides dial, both keep the link dialed by
//! the lower node ID. A link from a newer incarnation of a node replaces the open one, because the
//! node restarted; one from an older incarnation is refused.
mod link;
pub(crate) mod state;
pub use state::{ClusterRegistration, ClusterSession, Interest, NodeState};

#[doc(hidden)]
pub use link::{Link, SendError};
#[doc(hidden)]
pub use xconn_cluster::{handshake::Peer, wire::Frame};

use crate::{Error, router::DEFAULT_MAX_QUEUED_BYTES, server::bind_tcp};
use bytes::{Buf, Bytes, BytesMut};
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, OwnedSemaphorePermit, Semaphore, watch},
    task::{JoinHandle, JoinSet},
};
use xconn_cluster::{
    handshake::{self, Handshake, Local},
    liveness::{self, Liveness},
    wire::{self, NONCE_LEN},
};

pub const DEFAULT_RECONNECT_MIN: Duration = Duration::from_millis(100);
pub const DEFAULT_RECONNECT_MAX: Duration = Duration::from_secs(30);
/// Handshakes the cluster listener runs at once.
const MAX_PENDING_HANDSHAKES: usize = 64;
/// How long [`Cluster::shutdown`] waits for links to send `Goodbye` and close.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// How long a node waits before dialing a known lower node ID, which dials first when it has
/// this node's address. Without the wait, both links would open and one would be replaced.
const LOWER_DIALS_FIRST: Duration = Duration::from_secs(1);
/// Initial read buffer size.
const READ_BUFFER: usize = 64 * 1024;

/// An address to dial, with the node ID expected there when it is known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterPeer {
    pub address: String,
    /// The handshake fails when another node answers.
    pub node: Option<u16>,
}

impl ClusterPeer {
    /// An address whose node ID is learned from the handshake.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            node: None,
        }
    }

    pub fn with_node(address: impl Into<String>, node: u16) -> Self {
        Self {
            address: address.into(),
            node: Some(node),
        }
    }
}

pub struct ClusterConfig {
    /// 1 to 1023, unique in the cluster.
    pub node: u16,
    /// Nodes only link with nodes of the same cluster name.
    pub name: String,
    /// Shared by all nodes, at least 32 random bytes.
    pub secret: Vec<u8>,
    /// The address cluster links are accepted on, separate from client listeners.
    pub listen: SocketAddr,
    pub peers: Vec<ClusterPeer>,
    /// The largest frame this node accepts.
    pub max_frame: u64,
    /// Bytes a link may queue for its writer. At this limit [`Link::offer`] refuses new work;
    /// [`Link::send`] closes the link only past four times the limit.
    pub max_queued_bytes: usize,
    /// An idle link sends a ping after this long.
    pub ping_interval: Duration,
    /// A link that received nothing for this long is closed.
    pub dead_after: Duration,
    /// Dials of a peer that keeps failing wait from `reconnect_min`, doubling up to `reconnect_max`.
    pub reconnect_min: Duration,
    pub reconnect_max: Duration,
}

/// The secret is wiped when the configuration is dropped, whether or not it was used.
impl Drop for ClusterConfig {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.secret);
    }
}

fn validate_peers(node: u16, peers: &[ClusterPeer]) -> Result<(), Error> {
    if peers.iter().any(|peer| peer.node == Some(node)) {
        return Err(Error::new("a cluster peer has this node's ID"));
    }
    if peers
        .iter()
        .any(|peer| peer.node.is_some_and(|id| !(1..=wire::MAX_NODE).contains(&id)))
    {
        return Err(Error::new("invalid cluster peer node ID"));
    }
    Ok(())
}

impl ClusterConfig {
    /// Check a configuration without opening any sockets.
    pub fn validate(&self) -> Result<(), Error> {
        self.check()?;
        self.local(1, self.name.clone(), self.secret.clone()).map(|_| ())
    }

    fn prepare(&mut self, incarnation: u64) -> Result<(Local, usize), Error> {
        let max_frame = self.check()?;
        let cluster = std::mem::take(&mut self.name);
        let secret = std::mem::take(&mut self.secret);
        Ok((self.local(incarnation, cluster, secret)?, max_frame))
    }

    fn local(&self, incarnation: u64, cluster: String, secret: Vec<u8>) -> Result<Local, Error> {
        Local::new(self.node, incarnation, cluster, secret, 0, self.max_frame)
            .map_err(|err| Error::new(format!("cluster: {err}")))
    }

    fn check(&self) -> Result<usize, Error> {
        if Liveness::with_timing(Instant::now(), self.ping_interval, self.dead_after).is_none() {
            return Err(Error::new("cluster ping interval must be shorter than the dead time"));
        }
        if self.reconnect_min.is_zero() || self.reconnect_min > self.reconnect_max {
            return Err(Error::new("invalid cluster reconnect delays"));
        }
        if self.max_queued_bytes == 0 {
            return Err(Error::new("cluster queue limit must be above zero"));
        }
        validate_peers(self.node, &self.peers)?;
        usize::try_from(self.max_frame).map_err(|_| Error::new("cluster frame limit is too large"))
    }

    pub fn new(node: u16, name: impl Into<String>, secret: Vec<u8>, listen: SocketAddr) -> Self {
        Self {
            node,
            name: name.into(),
            secret,
            listen,
            peers: Vec::new(),
            max_frame: wire::DEFAULT_MAX_FRAME as u64,
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            ping_interval: liveness::PING_INTERVAL,
            dead_after: liveness::DEAD_AFTER,
            reconnect_min: DEFAULT_RECONNECT_MIN,
            reconnect_max: DEFAULT_RECONNECT_MAX,
        }
    }
}

/// Receives what the links carry. Methods run on the link tasks and must not block. For one
/// node, `up` and `down` alternate, and `frame` is called only between them. `up` and `down` run
/// while the cluster's link table is locked, so they must not call [`Cluster::link`].
#[doc(hidden)]
pub trait Handler: Send + Sync + 'static {
    /// A link to `link.peer()` is open. Keep the handle to send on it.
    fn up(&self, link: &Link);
    /// A frame other than the link's own `Ping`, `Pong` and `Goodbye`. Payload data lies in
    /// `source`, so it can be passed on to [`Link::send`] without a copy.
    fn frame(&self, link: &Link, frame: Frame<'_>, source: &Bytes);
    /// The link to this node closed.
    fn down(&self, peer: Peer);
}

struct Shared {
    node: u16,
    local: Local,
    max_frame: usize,
    max_queued_bytes: usize,
    ping_interval: Duration,
    dead_after: Duration,
    reconnect: (Duration, Duration),
    handler: Arc<dyn Handler>,
    links: Mutex<HashMap<u16, Link>>,
    /// Notified when a link closes.
    unlinked: Notify,
    stop: watch::Receiver<bool>,
}

impl Shared {
    async fn register(&self, link: &Link) -> bool {
        let peer = link.peer();
        loop {
            let unlinked = self.unlinked.notified();
            {
                let mut links = self.links.lock().unwrap();
                if *self.stop.borrow() {
                    return false;
                }
                let Some(old) = links.get(&peer.node) else {
                    links.insert(peer.node, link.clone());
                    self.handler.up(link);
                    return true;
                };
                let old_incarnation = old.peer().incarnation;
                if peer.incarnation < old_incarnation {
                    return false;
                }
                // Both sides dialed: both keep the link the lower node ID dialed.
                if peer.incarnation == old_incarnation && !old.is_closed() && link.dialer() >= old.dialer() {
                    return false;
                }
                // Let the old reader finish its last callback before reporting the new link.
                old.close();
            }
            unlinked.await;
        }
    }

    fn link(&self, node: u16) -> Option<Link> {
        self.links.lock().unwrap().get(&node).cloned()
    }
}

/// The links of this node. Dropping it closes every link at once; [`Cluster::shutdown`] says
/// goodbye first.
#[must_use = "dropping the cluster closes its links"]
pub struct Cluster {
    pub local_addr: SocketAddr,
    incarnation: u64,
    shared: Arc<Shared>,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    peers: watch::Sender<Vec<ClusterPeer>>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        self.task.abort();
    }
}

impl Cluster {
    /// Listen for links and dial the configured peers.
    #[doc(hidden)]
    pub async fn start(config: ClusterConfig, handler: Arc<dyn Handler>) -> Result<Self, Error> {
        Self::start_with_incarnation(config, handler, new_incarnation()?).await
    }

    pub(crate) async fn start_with_incarnation(
        mut config: ClusterConfig,
        handler: Arc<dyn Handler>,
        incarnation: u64,
    ) -> Result<Self, Error> {
        let (local, max_frame) = config.prepare(incarnation)?;
        let listener = bind_tcp(config.listen).await.map_err(|e| Error::new(e.to_string()))?;
        let local_addr = listener.local_addr().map_err(|e| Error::new(e.to_string()))?;
        let (stop, stopped) = watch::channel(false);
        let shared = Arc::new(Shared {
            node: config.node,
            local,
            max_frame,
            max_queued_bytes: config.max_queued_bytes,
            ping_interval: config.ping_interval,
            dead_after: config.dead_after,
            reconnect: (config.reconnect_min, config.reconnect_max),
            handler,
            links: Mutex::new(HashMap::new()),
            unlinked: Notify::new(),
            stop: stopped,
        });
        let (peers, desired) = watch::channel(std::mem::take(&mut config.peers));
        let task = tokio::spawn(run(shared.clone(), listener, desired));
        Ok(Self {
            local_addr,
            incarnation,
            shared,
            stop,
            task,
            peers,
        })
    }

    /// Picked at start, so peers can tell a restart from a reconnect.
    pub fn incarnation(&self) -> u64 {
        self.incarnation
    }

    /// Replace outbound dial targets. Removing a target cancels its dialer and any link
    /// it owns. Independently authenticated inbound links remain allowed.
    pub fn update_peers(&self, peers: Vec<ClusterPeer>) -> Result<(), Error> {
        validate_peers(self.shared.node, &peers)?;
        self.peers.send_replace(peers);
        Ok(())
    }

    /// Node IDs of configured peers with an open link.
    pub fn connected_peers(&self) -> Vec<u16> {
        self.peers
            .borrow()
            .iter()
            .filter_map(|peer| peer.node)
            .filter(|node| self.link(*node).is_some_and(|link| !link.is_closed()))
            .collect()
    }

    /// The open link to `node`.
    #[doc(hidden)]
    pub fn link(&self, node: u16) -> Option<Link> {
        self.shared.link(node)
    }

    /// Send `Goodbye` on every link after the frames already queued, then close the links and
    /// stop listening and dialing. Links still open after a short grace period are closed at once.
    pub async fn shutdown(mut self) {
        self.stop.send_replace(true);
        let _ = (&mut self.task).await;
    }
}

async fn run(shared: Arc<Shared>, listener: TcpListener, mut peers: watch::Receiver<Vec<ClusterPeer>>) {
    let mut tasks = JoinSet::new();
    let mut dialers: Vec<(ClusterPeer, tokio::task::AbortHandle)> = Vec::new();
    peers.mark_changed();
    let handshakes = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
    let mut stop = shared.stop.clone();
    loop {
        tokio::select! {
            _ = stopped(&mut stop) => break,
            result = peers.changed() => {
                if result.is_err() {
                    break;
                }
                let targets = peers.borrow_and_update();
                dialers.retain(|(target, task)| {
                    let keep = targets.contains(target);
                    if !keep {
                        task.abort();
                    }
                    keep
                });
                for target in targets.iter() {
                    if !dialers.iter().any(|(peer, _)| peer == target) {
                        let task = tasks.spawn(dial_loop(shared.clone(), target.clone()));
                        dialers.push((target.clone(), task));
                    }
                }
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            (permit, incoming) = async {
                let permit = handshakes.clone().acquire_owned().await.unwrap();
                (permit, listener.accept().await)
            } => match incoming {
                Ok((stream, _)) => {
                    tasks.spawn(accept(shared.clone(), stream, permit));
                }
                Err(err) => {
                    // Out of file descriptors, for example: try again soon instead of spinning.
                    tracing::warn!("cluster listener: {err}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
        }
    }
    drop(listener);
    let _ = tokio::time::timeout(SHUTDOWN_GRACE, async { while tasks.join_next().await.is_some() {} }).await;
}

async fn accept(shared: Arc<Shared>, mut stream: TcpStream, permit: OwnedSemaphorePermit) {
    let result = tokio::time::timeout(handshake::TIMEOUT, async {
        stream.set_nodelay(true)?;
        let handshake = Handshake::accept(&shared.local, nonce()?);
        run_handshake(&mut stream, handshake, Vec::new()).await
    })
    .await;
    drop(permit);
    match result {
        Ok(Ok((peer, buf))) => serve(&shared, stream, peer, buf, peer.node).await,
        Ok(Err(err)) => tracing::debug!("cluster handshake refused: {err}"),
        Err(_) => tracing::debug!("cluster handshake timed out"),
    }
}

/// Keep a link to the node at `peer.address` while this node runs.
async fn dial_loop(shared: Arc<Shared>, peer: ClusterPeer) {
    let mut stop = shared.stop.clone();
    // The node at this address, once known: while it is linked, there is nothing to dial.
    let mut known = peer.node;
    let mut attempt = 0;
    loop {
        if let Some(node) = known {
            loop {
                let unlinked = shared.unlinked.notified();
                tokio::pin!(unlinked);
                unlinked.as_mut().enable();
                if shared.link(node).is_none() {
                    break;
                }
                tokio::select! {
                    _ = unlinked => {}
                    _ = stopped(&mut stop) => return,
                }
            }
        }
        if let Some(node) = known.filter(|&node| node < shared.node) {
            tokio::select! {
                _ = tokio::time::sleep(LOWER_DIALS_FIRST) => {}
                _ = stopped(&mut stop) => return,
            }
            if shared.link(node).is_some() {
                continue;
            }
        }
        if *stop.borrow() {
            return;
        }
        match dial(&shared, &peer).await {
            Ok((stream, found, buf)) => {
                known = Some(found.node);
                let opened = Instant::now();
                serve(&shared, stream, found, buf, shared.node).await;
                // A link that closes at once, for example because the peer still holds an old
                // one, backs off like a failed dial.
                if opened.elapsed() >= shared.dead_after {
                    attempt = 0;
                }
            }
            Err(err) => tracing::debug!("cluster dial to {}: {err}", peer.address),
        }
        let delay = backoff(attempt, shared.reconnect);
        attempt = attempt.saturating_add(1);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = stopped(&mut stop) => return,
        }
    }
}

async fn dial(shared: &Shared, peer: &ClusterPeer) -> io::Result<(TcpStream, Peer, BytesMut)> {
    tokio::time::timeout(handshake::TIMEOUT, async {
        let mut stream = TcpStream::connect(&peer.address).await?;
        stream.set_nodelay(true)?;
        let mut out = Vec::new();
        let handshake = Handshake::dial(&shared.local, peer.node, nonce()?, &mut out);
        let (found, buf) = run_handshake(&mut stream, handshake, out).await?;
        Ok((stream, found, buf))
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "handshake timed out"))?
}

/// Exchange handshake frames until the peer is authenticated. The returned buffer holds the bytes
/// that arrived after the handshake.
async fn run_handshake(
    stream: &mut TcpStream,
    mut handshake: Handshake<'_>,
    mut out: Vec<u8>,
) -> io::Result<(Peer, BytesMut)> {
    let mut buf = BytesMut::with_capacity(READ_BUFFER);
    loop {
        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }
        if let Some(peer) = handshake.peer() {
            return Ok((peer, buf));
        }
        if stream.read_buf(&mut buf).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let progress = handshake
            .receive(&buf, &mut out)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        buf.advance(progress.used);
    }
}

/// Run an authenticated link until it closes, unless an open link to the same node is kept instead.
/// `dialer` is the node that dialed it.
async fn serve(shared: &Shared, stream: TcpStream, peer: Peer, buf: BytesMut, dialer: u16) {
    let link = Link::new(peer, shared.max_queued_bytes, dialer);
    if !shared.register(&link).await {
        tracing::debug!("cluster: kept the open link to node {}", peer.node);
        return;
    }
    let _registration = Registration(shared, &link);
    link::run(shared, &link, stream, buf).await;
}

// Also retire handles when shutdown cancels the link task.
struct Registration<'a>(&'a Shared, &'a Link);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let Self(shared, link) = self;
        link.close();
        let mut links = shared.links.lock().unwrap();
        links.remove(&link.peer().node);
        shared.handler.down(link.peer());
        drop(links);
        shared.unlinked.notify_waiters();
    }
}

/// `min` doubled `attempt` times, at most `max`, less up to half at random so peers that failed
/// together do not dial again together.
fn backoff(attempt: u32, (min, max): (Duration, Duration)) -> Duration {
    let delay = min.saturating_mul(1 << attempt.min(20)).min(max);
    let mut random = [0; 4];
    let fraction = match getrandom::fill(&mut random) {
        Ok(()) => f64::from(u32::from_le_bytes(random)) / f64::from(u32::MAX),
        Err(_) => 1.0,
    };
    delay.mul_f64(0.5 + fraction / 2.0)
}

/// Wait until the cluster stops.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

fn nonce() -> io::Result<[u8; NONCE_LEN]> {
    let mut nonce = [0; NONCE_LEN];
    getrandom::fill(&mut nonce).map_err(io::Error::other)?;
    Ok(nonce)
}

/// Microseconds since the epoch with 12 random bits below, so it changes on every start.
pub(crate) fn new_incarnation() -> Result<u64, Error> {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::new(e.to_string()))?
        .as_micros() as u64;
    let mut random = [0; 2];
    getrandom::fill(&mut random).map_err(|e| Error::new(e.to_string()))?;
    Ok(micros << 12 | u64::from(u16::from_le_bytes(random) & 0xfff))
}

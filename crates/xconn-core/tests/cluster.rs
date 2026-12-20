#![cfg(feature = "cluster")]

use bytes::Bytes;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use xconn_cluster::{
    handshake::{Handshake, Local},
    wire::{self, Codec, DEFAULT_MAX_FRAME, GoodbyeReason, NONCE_LEN, Payload},
};
use xconn_core::cluster::{Cluster, ClusterConfig, ClusterPeer, Frame, Handler, Link, Peer};

const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";
const WAIT: Duration = Duration::from_secs(5);
/// How long a test waits to be sure that something does not happen.
const QUIET: Duration = Duration::from_millis(500);

#[derive(Debug)]
enum Event {
    Up(Peer),
    Frame(u16, Vec<u8>),
    Down(Peer),
}

/// Reports every callback, and keeps the latest link to each node.
struct Recorder {
    events: mpsc::UnboundedSender<Event>,
    links: std::sync::Mutex<Vec<Link>>,
}

impl Handler for Recorder {
    fn up(&self, link: &Link) {
        self.links.lock().unwrap().push(link.clone());
        let _ = self.events.send(Event::Up(link.peer()));
    }

    fn frame(&self, link: &Link, frame: Frame<'_>, _source: &Bytes) {
        let mut bytes = Vec::new();
        wire::encode(&frame, &mut bytes).unwrap();
        let _ = self.events.send(Event::Frame(link.peer().node, bytes));
    }

    fn down(&self, peer: Peer) {
        let _ = self.events.send(Event::Down(peer));
    }
}

struct Node {
    cluster: Cluster,
    events: mpsc::UnboundedReceiver<Event>,
    recorder: Arc<Recorder>,
}

impl Node {
    async fn start(config: ClusterConfig) -> Self {
        let (events, receiver) = mpsc::unbounded_channel();
        let recorder = Arc::new(Recorder {
            events,
            links: Default::default(),
        });
        let cluster = Cluster::start(config, recorder.clone()).await.unwrap();
        Self {
            cluster,
            events: receiver,
            recorder,
        }
    }

    async fn next(&mut self) -> Event {
        tokio::time::timeout(WAIT, self.events.recv())
            .await
            .expect("no cluster event")
            .unwrap()
    }

    async fn up(&mut self) -> Peer {
        match self.next().await {
            Event::Up(peer) => peer,
            event => panic!("expected a link, got {event:?}"),
        }
    }

    async fn down(&mut self) -> Peer {
        match self.next().await {
            Event::Down(peer) => peer,
            event => panic!("expected a closed link, got {event:?}"),
        }
    }

    async fn quiet(&mut self) {
        if let Ok(event) = tokio::time::timeout(QUIET, self.events.recv()).await {
            panic!("unexpected cluster event {event:?}");
        }
    }

    fn link(&self) -> Link {
        self.recorder.links.lock().unwrap().last().unwrap().clone()
    }

    fn addr(&self) -> String {
        self.cluster.local_addr.to_string()
    }
}

fn config(node: u16, peers: Vec<ClusterPeer>) -> ClusterConfig {
    let mut config = ClusterConfig::new(node, "test", SECRET.to_vec(), "127.0.0.1:0".parse().unwrap());
    config.peers = peers;
    config.reconnect_min = Duration::from_millis(10);
    config.reconnect_max = Duration::from_millis(100);
    config
}

/// Two nodes where node 1 dials node 2.
async fn pair() -> (Node, Node) {
    let two = Node::start(config(2, vec![])).await;
    let one = Node::start(config(1, vec![ClusterPeer::with_node(two.addr(), 2)])).await;
    (one, two)
}

fn encoded(frame: &Frame<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    wire::encode(frame, &mut bytes).unwrap();
    bytes
}

#[tokio::test]
async fn two_nodes_link_and_exchange_frames() {
    let (mut one, mut two) = pair().await;
    let peer = one.up().await;
    assert_eq!((peer.node, peer.incarnation), (2, two.cluster.incarnation()));
    let peer = two.up().await;
    assert_eq!((peer.node, peer.incarnation), (1, one.cluster.incarnation()));
    assert!(one.cluster.link(2).is_some());

    // A large payload is sent from its buffer without a copy, a small frame is copied.
    let source = Bytes::from(vec![7u8; 64 * 1024]);
    let large = Frame::Result {
        request: 9,
        progress: false,
        payload: Payload::Encoded {
            codec: Codec::MsgPack,
            kwargs: false,
            data: &source,
        },
    };
    let small = Frame::SessionLeave { session: 5 };
    one.link().send(&small, &Bytes::new()).unwrap();
    one.link().send(&large, &source).unwrap();
    two.link().send(&small, &Bytes::new()).unwrap();

    for (node, frame) in [(1, &small), (1, &large)] {
        match two.next().await {
            Event::Frame(from, bytes) => assert_eq!((from, bytes), (node, encoded(frame))),
            event => panic!("expected a frame, got {event:?}"),
        }
    }
    match one.next().await {
        Event::Frame(from, bytes) => assert_eq!((from, bytes), (2, encoded(&small))),
        event => panic!("expected a frame, got {event:?}"),
    }
}

#[tokio::test]
async fn a_wrong_secret_is_refused() {
    let mut config_two = config(2, vec![]);
    config_two.secret = b"another secret of at least 32 bytes".to_vec();
    let mut two = Node::start(config_two).await;
    let mut one = Node::start(config(1, vec![ClusterPeer::new(two.addr())])).await;
    one.quiet().await;
    two.quiet().await;
}

#[tokio::test]
async fn the_dialer_refuses_an_unexpected_node() {
    let mut two = Node::start(config(2, vec![])).await;
    let mut one = Node::start(config(1, vec![ClusterPeer::with_node(two.addr(), 3)])).await;
    one.quiet().await;
    two.quiet().await;
}

/// Dial `addr` as `node` and finish the handshake by hand.
async fn dial_by_hand(addr: SocketAddr, node: u16, incarnation: u64) -> TcpStream {
    let local = Local::new(
        node,
        incarnation,
        "test".into(),
        SECRET.to_vec(),
        0,
        DEFAULT_MAX_FRAME as u64,
    )
    .unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut out = Vec::new();
    let mut handshake = Handshake::dial(&local, None, [incarnation as u8; NONCE_LEN], &mut out);
    stream.write_all(&out).await.unwrap();
    out.clear();
    let mut buf = Vec::new();
    while handshake.peer().is_none() {
        let mut chunk = [0; 512];
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "the node closed the handshake");
        buf.extend_from_slice(&chunk[..n]);
        let progress = handshake.receive(&buf, &mut out).unwrap();
        buf.drain(..progress.used);
    }
    stream.write_all(&out).await.unwrap();
    stream
}

/// Read frames from `stream` until it closes, returning them encoded.
async fn read_frames(stream: &mut TcpStream) -> Vec<Vec<u8>> {
    let mut buf = Vec::new();
    tokio::time::timeout(WAIT, stream.read_to_end(&mut buf))
        .await
        .expect("the node did not close the link")
        .unwrap();
    let mut frames = Vec::new();
    let mut at = 0;
    while let Some((frame, len)) = wire::decode(&buf[at..], DEFAULT_MAX_FRAME).unwrap() {
        frames.push(encoded(&frame));
        at += len;
    }
    assert_eq!(at, buf.len());
    frames
}

#[tokio::test]
async fn a_silent_peer_is_pinged_then_closed() {
    let mut config_two = config(2, vec![]);
    config_two.ping_interval = Duration::from_millis(50);
    config_two.dead_after = Duration::from_millis(300);
    let mut two = Node::start(config_two).await;
    let mut stream = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    assert_eq!(two.up().await.node, 1);
    let started = std::time::Instant::now();
    assert_eq!(two.down().await.node, 1);
    assert!(started.elapsed() >= Duration::from_millis(250), "closed too early");
    let frames = read_frames(&mut stream).await;
    assert!(!frames.is_empty());
    assert!(frames.contains(&encoded(&Frame::Ping { token: 1 })), "{frames:?}");
}

#[tokio::test]
async fn pings_are_answered() {
    let mut config_two = config(2, vec![]);
    config_two.ping_interval = Duration::from_millis(50);
    config_two.dead_after = Duration::from_millis(300);
    let mut two = Node::start(config_two).await;
    let mut stream = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    assert_eq!(two.up().await.node, 1);
    stream.write_all(&encoded(&Frame::Ping { token: 42 })).await.unwrap();
    let pong = encoded(&Frame::Pong { token: 42 });
    let mut buf = Vec::new();
    tokio::time::timeout(WAIT, async {
        while !buf.windows(pong.len()).any(|window| window == pong) {
            let mut chunk = [0; 512];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "closed before answering the ping");
            buf.extend_from_slice(&chunk[..n]);
        }
    })
    .await
    .expect("no pong");
}

#[tokio::test]
async fn a_dropped_link_reconnects() {
    let (mut one, mut two) = pair().await;
    one.up().await;
    two.up().await;
    two.link().close();
    assert_eq!(two.down().await.node, 1);
    assert_eq!(one.down().await.node, 2);
    assert_eq!(one.up().await.node, 2);
    assert_eq!(two.up().await.node, 1);
    let small = Frame::SessionLeave { session: 5 };
    one.link().send(&small, &Bytes::new()).unwrap();
    match two.next().await {
        Event::Frame(from, bytes) => assert_eq!((from, bytes), (1, encoded(&small))),
        event => panic!("expected a frame, got {event:?}"),
    }
}

#[tokio::test]
async fn duplicate_links_resolve_to_one() {
    let mut two = Node::start(config(2, vec![])).await;
    // Two dial tasks reach the same node at once without knowing its ID.
    let peers = vec![ClusterPeer::new(two.addr()), ClusterPeer::new(two.addr())];
    let mut one = Node::start(config(1, peers)).await;
    assert_eq!(one.up().await.node, 2);
    assert_eq!(two.up().await.node, 1);
    one.quiet().await;
    two.quiet().await;
    // The kept link works.
    let small = Frame::SessionLeave { session: 5 };
    one.cluster.link(2).unwrap().send(&small, &Bytes::new()).unwrap();
    match two.next().await {
        Event::Frame(from, bytes) => assert_eq!((from, bytes), (1, encoded(&small))),
        event => panic!("expected a frame, got {event:?}"),
    }
}

#[tokio::test]
async fn a_restarted_node_replaces_its_old_link() {
    let mut two = Node::start(config(2, vec![])).await;
    let _first = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    let old = two.up().await;
    // The same node ID with a new incarnation.
    let _second = dial_by_hand(two.cluster.local_addr, 1, 2).await;
    assert_eq!(two.down().await, old);
    assert_eq!(two.up().await.incarnation, 2);
    two.quiet().await;
}

#[tokio::test]
async fn an_older_incarnation_does_not_replace_the_open_link() {
    let mut two = Node::start(config(2, vec![])).await;
    let _new = dial_by_hand(two.cluster.local_addr, 1, 2).await;
    assert_eq!(two.up().await.incarnation, 2);
    let _old = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    two.quiet().await;
    assert_eq!(two.cluster.link(1).unwrap().peer().incarnation, 2);
}

#[tokio::test]
async fn a_node_links_with_a_lower_node_that_does_not_list_it() {
    let mut one = Node::start(config(1, vec![])).await;
    let mut five = Node::start(config(5, vec![ClusterPeer::new(one.addr())])).await;
    assert_eq!(five.up().await.node, 1);
    assert_eq!(one.up().await.node, 5);
    one.quiet().await;
    five.quiet().await;
}

/// A local address that is free right now.
fn free_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

#[tokio::test]
async fn nodes_that_dial_each_other_keep_the_same_link() {
    let (addr_one, addr_two) = (free_addr(), free_addr());
    let mut config_one = config(1, vec![ClusterPeer::with_node(addr_two.to_string(), 2)]);
    config_one.listen = addr_one;
    let mut config_two = config(2, vec![ClusterPeer::with_node(addr_one.to_string(), 1)]);
    config_two.listen = addr_two;
    let (mut one, mut two) = tokio::join!(Node::start(config_one), Node::start(config_two));
    assert_eq!(one.up().await.node, 2);
    assert_eq!(two.up().await.node, 1);
    // A link kept by one side only would close and bring a down event.
    one.quiet().await;
    two.quiet().await;
    let small = Frame::SessionLeave { session: 5 };
    two.cluster.link(1).unwrap().send(&small, &Bytes::new()).unwrap();
    match one.next().await {
        Event::Frame(from, bytes) => assert_eq!((from, bytes), (2, encoded(&small))),
        event => panic!("expected a frame, got {event:?}"),
    }
}

#[tokio::test]
async fn nodes_that_dial_each_other_without_ids_settle_on_one_link() {
    let (addr_one, addr_two) = (free_addr(), free_addr());
    let mut config_one = config(1, vec![ClusterPeer::new(addr_two.to_string())]);
    config_one.listen = addr_one;
    let mut config_two = config(2, vec![ClusterPeer::new(addr_one.to_string())]);
    config_two.listen = addr_two;
    let (mut one, mut two) = tokio::join!(Node::start(config_one), Node::start(config_two));
    // Both may dial at once; wait until the links stop changing.
    for node in [&mut one, &mut two] {
        node.up().await;
        while let Ok(Some(_)) = tokio::time::timeout(QUIET, node.events.recv()).await {}
    }
    let small = Frame::SessionLeave { session: 5 };
    one.cluster.link(2).unwrap().send(&small, &Bytes::new()).unwrap();
    two.cluster.link(1).unwrap().send(&small, &Bytes::new()).unwrap();
    for (node, from) in [(&mut two, 1), (&mut one, 2)] {
        match node.next().await {
            Event::Frame(id, bytes) => assert_eq!((id, bytes), (from, encoded(&small))),
            event => panic!("expected a frame, got {event:?}"),
        }
    }
}

#[tokio::test]
async fn shutdown_says_goodbye() {
    let two = Node::start(config(2, vec![])).await;
    let mut stream = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    let Node {
        cluster, mut events, ..
    } = two;
    assert!(matches!(events.recv().await, Some(Event::Up(_))));
    cluster.shutdown().await;
    let frames = read_frames(&mut stream).await;
    assert_eq!(
        frames.last(),
        Some(&encoded(&Frame::Goodbye {
            reason: GoodbyeReason::Shutdown
        }))
    );
    assert!(matches!(events.recv().await, Some(Event::Down(_))));
}

#[tokio::test]
async fn a_peer_that_says_goodbye_is_dialed_again() {
    let (mut one, two) = pair().await;
    one.up().await;
    let addr = two.cluster.local_addr;
    two.cluster.shutdown().await;
    assert_eq!(one.down().await.node, 2);
    // A new node 2 on the same address.
    let mut config_two = config(2, vec![]);
    config_two.listen = addr;
    let mut two = Node::start(config_two).await;
    assert_eq!(one.up().await.node, 2);
    assert_eq!(two.up().await.node, 1);
}

#[tokio::test]
async fn invalid_configs_are_refused() {
    let handler = || {
        Arc::new(Recorder {
            events: mpsc::unbounded_channel().0,
            links: Default::default(),
        })
    };
    let mut short_secret = config(1, vec![]);
    short_secret.secret = b"short".to_vec();
    let mut timing = config(1, vec![]);
    timing.ping_interval = timing.dead_after;
    let own_id = config(1, vec![ClusterPeer::with_node("127.0.0.1:1", 1)]);
    let invalid_peer = config(1, vec![ClusterPeer::with_node("127.0.0.1:1", 0)]);
    for config in [short_secret, timing, own_id, invalid_peer] {
        assert!(Cluster::start(config, handler()).await.is_err());
    }
}

#[tokio::test]
async fn offers_are_refused_at_the_limit_and_sends_close_past_four_times_it() {
    use xconn_core::cluster::SendError;
    let mut cfg = config(2, vec![]);
    cfg.max_queued_bytes = 16;
    let mut two = Node::start(cfg).await;
    // The peer never reads, so the queue only grows.
    let _stream = dial_by_hand(two.cluster.local_addr, 1, 1).await;
    two.up().await;
    let link = two.link();
    let frame = Frame::SessionLeave { session: 1 << 40 };
    let len = encoded(&frame).len();
    // An empty queue takes one frame even when it is larger than the limit.
    assert_eq!(link.offer(&frame, &Bytes::new()), Ok(()));
    while link.offer(&frame, &Bytes::new()).is_ok() {}
    assert_eq!(link.offer(&frame, &Bytes::new()), Err(SendError::Busy));
    assert!(!link.is_closed());
    // Frames that must arrive are queued past the limit, up to four times it.
    let mut sent = 0;
    let result = loop {
        match link.send(&frame, &Bytes::new()) {
            Ok(()) => sent += 1,
            Err(err) => break err,
        }
    };
    assert_eq!(result, SendError::Full);
    assert!(sent * len >= 16 * 2, "closed too early after {sent} frames");
    assert!(link.is_closed());
    two.down().await;
}

#[tokio::test]
async fn dropping_the_cluster_retires_open_handles() {
    let (mut one, _two) = pair().await;
    one.up().await;
    let link = one.link();
    drop(one.cluster);
    assert!(matches!(
        tokio::time::timeout(WAIT, one.events.recv()).await.unwrap(),
        Some(Event::Down(_))
    ));
    assert!(link.is_closed());
}

#[tokio::test]
async fn replace_dial_targets_without_restarting_the_listener() {
    let mut one = Node::start(config(1, vec![])).await;
    let mut two = Node::start(config(2, vec![])).await;
    let target = ClusterPeer::with_node(two.addr(), 2);
    one.cluster.update_peers(vec![target.clone()]).unwrap();
    one.up().await;
    two.up().await;
    let link = one.link();
    assert!(
        one.cluster
            .update_peers(vec![ClusterPeer::with_node(two.addr(), 1)])
            .is_err()
    );
    one.cluster.update_peers(vec![target.clone()]).unwrap();
    one.quiet().await;
    assert!(!link.is_closed());
    one.cluster.update_peers(vec![]).unwrap();
    one.down().await;
    two.down().await;
    one.cluster.update_peers(vec![target]).unwrap();
    one.up().await;
    two.up().await;
}

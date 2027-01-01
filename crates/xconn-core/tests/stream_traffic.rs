//! Compares the traffic a router counts with the payload of the byte streams it relays.
#![cfg(all(feature = "rpc-streams", feature = "quic", feature = "yamux"))]

use std::{collections::HashMap, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::mpsc,
    time::timeout,
};
use xconn_core::{
    Codec, Result as RpcResult,
    client::Client,
    quic::Listener,
    rawsocket::BoxStream,
    router::{RealmConfig, Router, Traffic, TrafficBytes, TrafficSnapshot},
    server::Server,
    session::Session,
};

const UPLOAD: usize = 3_000_001;
const DOWNLOAD: usize = 1_000_003;

/// A router that counts traffic, with a listener for each way to relay a stream.
struct Served {
    router: Router,
    quic: Listener,
    yamux: Server,
}

impl Served {
    async fn new() -> Self {
        let router = Router::new().with_traffic_accounting();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let addr = "127.0.0.1:0".parse().unwrap();
        Self {
            quic: Listener::bind(router.clone(), addr).await.unwrap(),
            yamux: Server::yamux(router.clone(), addr).await.unwrap(),
            router,
        }
    }

    async fn join(&self, transport: &str) -> Session {
        let url = match transport {
            "quic" => format!("quic://{}", self.quic.local_addr),
            "yamux" => format!("yamux://{}", self.yamux.local_addr),
            _ => {
                let session = self
                    .router
                    .connect_internal("realm", "app", "anonymous", Box::new(Codec::Json));
                return session.await.unwrap();
            }
        };
        Client::default().connect(&url, "realm").await.unwrap()
    }

    /// Waits until the traffic since `before` is `expected`, as charged and backend.
    async fn expect(&self, before: &Traffic, expected: [TrafficBytes; 2], label: &str) {
        let reached = timeout(Duration::from_secs(10), async {
            while added(before, &self.traffic().total) != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        if reached.await.is_err() {
            panic!(
                "{label}: {:?} instead of {expected:?}",
                added(before, &self.traffic().total)
            );
        }
    }

    fn traffic(&self) -> TrafficSnapshot {
        self.router.traffic().unwrap()
    }
}

fn bytes(received: usize, sent: usize) -> TrafficBytes {
    TrafficBytes {
        received: received as u64,
        sent: sent as u64,
    }
}

fn added(before: &Traffic, after: &Traffic) -> [TrafficBytes; 2] {
    let since = |before: TrafficBytes, after: TrafficBytes| TrafficBytes {
        received: after.received - before.received,
        sent: after.sent - before.sent,
    };
    [
        since(before.charged, after.charged),
        since(before.backend, after.backend),
    ]
}

/// Registers a procedure that hands over the callee's end of each stream. The stream is an
/// argument, or a result for an empty call.
async fn streams(callee: &Session, procedure: &str) -> mpsc::UnboundedReceiver<BoxStream> {
    let (sender, receiver) = mpsc::unbounded_channel();
    let session = callee.clone();
    let registered = callee.register_context(procedure, HashMap::new(), move |inv| {
        let (sender, session) = (sender.clone(), session.clone());
        async move {
            if inv.invocation.args.is_empty() {
                let (reference, stream) = session.offer_stream().await.unwrap();
                sender.send(stream).unwrap();
                return RpcResult::arg(reference);
            }
            let mut stream = inv.arg_stream(0).await.unwrap();
            // Replying before the router relays the stream could cancel it.
            assert_eq!(stream.read_u8().await.unwrap(), b'a');
            sender.send(stream).unwrap();
            RpcResult::default()
        }
    });
    assert!(registered.await.unwrap().error.is_none());
    receiver
}

/// Opens a stream as an argument or a result of a call. Returns both ends once one byte has
/// passed in each direction, when nothing else of the call remains to be counted.
async fn open(
    caller: &Session,
    procedure: &str,
    callee: &mut mpsc::UnboundedReceiver<BoxStream>,
    argument: bool,
) -> [BoxStream; 2] {
    let (mut near, mut far);
    if argument {
        let (reference, stream) = caller.offer_stream().await.unwrap();
        near = stream;
        near.write_all(b"a").await.unwrap();
        let result = caller.call(procedure).arg(reference).send().await.unwrap();
        assert!(result.error.is_none(), "{:?}", result.error);
        far = callee.recv().await.unwrap();
    } else {
        let result = caller.call(procedure).send().await.unwrap();
        far = callee.recv().await.unwrap();
        near = caller.open_stream_argument(&result.args.unwrap()[0]).await.unwrap();
        near.write_all(b"a").await.unwrap();
        assert_eq!(far.read_u8().await.unwrap(), b'a');
    }
    far.write_all(b"b").await.unwrap();
    assert_eq!(near.read_u8().await.unwrap(), b'b');
    [near, far]
}

/// Sends `size` bytes and the end of the stream, while reading until the other end does the same.
async fn exchange(stream: BoxStream, size: usize) -> usize {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let write = async {
        writer.write_all(&vec![7; size]).await.unwrap();
        writer.shutdown().await.unwrap();
    };
    let mut received = Vec::new();
    let (_, read) = tokio::join!(write, reader.read_to_end(&mut received));
    read.unwrap()
}

#[tokio::test]
async fn a_stream_is_charged_to_the_caller_in_both_directions() {
    let served = Served::new().await;
    // QUIC on both sides relays whole chunks, and every other pair copies.
    for (from, to) in [
        ("quic", "quic"),
        ("quic", "yamux"),
        ("yamux", "quic"),
        ("yamux", "yamux"),
        ("yamux", "internal"),
    ] {
        let (caller, callee) = (served.join(from).await, served.join(to).await);
        let mut offered = streams(&callee, "stream").await;
        for argument in [true, false] {
            let label = format!("{from} to {to}, argument: {argument}");
            let [near, far] = open(&caller, "stream", &mut offered, argument).await;
            // The bytes are read before they are counted as sent.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let before = served.traffic().total;
            let (down, up) = tokio::join!(exchange(near, UPLOAD), exchange(far, DOWNLOAD));
            assert_eq!((up, down), (UPLOAD, DOWNLOAD));
            let backend = match to {
                "internal" => bytes(0, 0),
                _ => bytes(DOWNLOAD, UPLOAD),
            };
            served.expect(&before, [bytes(UPLOAD, DOWNLOAD), backend], &label).await;
        }
        caller.close().await.unwrap();
        callee.close().await.unwrap();
    }
}

#[tokio::test]
async fn interrupted_streams_keep_what_was_relayed() {
    for transport in ["quic", "yamux"] {
        let served = Served::new().await;
        let (caller, callee) = (served.join(transport).await, served.join(transport).await);
        let mut offered = streams(&callee, "stream").await;
        let [mut near, mut far] = open(&caller, "stream", &mut offered, true).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let before = served.traffic().total;
        // The callee reads part of an endless upload and leaves.
        let upload = tokio::spawn(async move { while near.write_all(&[7; 4096]).await.is_ok() {} });
        far.read_exact(&mut vec![0; UPLOAD]).await.unwrap();
        callee.close().await.unwrap();
        drop(far);
        timeout(Duration::from_secs(10), upload).await.unwrap().unwrap();
        caller.close().await.unwrap();

        let settled = timeout(Duration::from_secs(10), async {
            loop {
                let first = served.traffic();
                tokio::time::sleep(Duration::from_millis(100)).await;
                if first.total == served.traffic().total {
                    return first;
                }
            }
        });
        let traffic = settled.await.unwrap();
        let [charged, backend] = added(&before, &traffic.total);
        assert!(backend.sent >= UPLOAD as u64, "{transport}: {backend:?}");
        assert!(charged.received >= backend.sent, "{transport}: {charged:?} {backend:?}");
        assert_eq!(traffic.realms["realm"], traffic.total);
    }
}

#[tokio::test]
async fn a_stream_of_a_signaling_call_is_charged() {
    let served = Served::new().await;
    let (caller, callee) = (served.join("quic").await, served.join("quic").await);
    let mut offered = streams(&callee, "io.xconn.peer.fake.offer").await;
    let [near, far] = open(&caller, "io.xconn.peer.fake.offer", &mut offered, true).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let before = served.traffic().total;
    tokio::join!(exchange(near, UPLOAD), exchange(far, DOWNLOAD));
    let expected = [bytes(UPLOAD, DOWNLOAD), bytes(DOWNLOAD, UPLOAD)];
    served.expect(&before, expected, "signaling").await;
    assert_eq!(served.traffic().total.signaling, before.signaling);
}

#[tokio::test]
async fn a_session_that_calls_itself_is_charged_once() {
    let served = Served::new().await;
    let session = served.join("quic").await;
    let mut offered = streams(&session, "stream").await;
    for argument in [true, false] {
        let [near, far] = open(&session, "stream", &mut offered, argument).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let before = served.traffic().total;
        tokio::join!(exchange(near, UPLOAD), exchange(far, DOWNLOAD));
        let expected = [bytes(UPLOAD, DOWNLOAD), bytes(DOWNLOAD, UPLOAD)];
        served.expect(&before, expected, "own procedure").await;
    }
}

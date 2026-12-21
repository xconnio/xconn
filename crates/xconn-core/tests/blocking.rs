#![cfg(feature = "sync")]
use xconn_core::Result as RpcResult;
use xconn_core::{
    sync::{
        client::Client,
        router::{RealmConfig, Router},
    },
    *,
};

#[test]
fn blocking_api_uses_shared_runtime() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = router.rawsocket("127.0.0.1:0".parse().unwrap()).unwrap();
    let auth = || {
        Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
            as Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>
    };
    let a = Client::new(Box::new(Codec::Json), auth())
        .connect(&format!("rs://{}", server.local_addr()), "realm")
        .unwrap();
    let b = router.connect("realm", Box::new(Codec::Json), auth()).unwrap();
    let registration = a
        .register("echo", |inv| RpcResult::new(inv.args, inv.kwargs))
        .send()
        .unwrap();
    assert!(registration.error.is_none());
    assert_eq!(
        b.call("echo").arg(42).send().unwrap().args.unwrap(),
        vec![Value::Int(42)]
    );
    assert!(a.unregister(registration.registration_id).unwrap().is_none());
    a.leave().unwrap();
    b.leave().unwrap();
    router.close();
}

#[test]
fn oversized_history_can_be_retried_on_the_same_connection() {
    use xconn_core::sync::router::{EventHistory, HistoryRule};
    let router = Router::new();
    router
        .add_realm(
            "test",
            RealmConfig {
                event_history: EventHistory::new().rule(HistoryRule::exact("a").max_samples(2)),
                ..Default::default()
            },
        )
        .unwrap();
    let server = router.rawsocket("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Client::new(
        Box::new(Codec::Json),
        Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
    )
    .connect(&format!("rs://{}", server.local_addr()), "test")
    .unwrap();
    for _ in 0..2 {
        client
            .publish("a")
            .arg("a".repeat(540000))
            .option("acknowledge", true)
            .send()
            .unwrap();
    }
    let err = client.history("a").send().unwrap_err();
    assert_eq!(err.application.unwrap().uri, "io.xconn.error.history_too_large");
    assert_eq!(client.history("a").limit(1).send().unwrap().len(), 1);
    router.close();
}

#[test]
fn blocking_history_reads_compact_payloads_across_codecs() {
    use xconn_core::sync::router::{EventHistory, HistoryRule};

    let router = Router::new();
    let config = RealmConfig {
        event_history: EventHistory::new().rule(HistoryRule::exact("device.status")),
        ..Default::default()
    };
    router.add_realm("realm", config).unwrap();
    let connect = |codec| {
        router
            .connect(
                "realm",
                Box::new(codec),
                Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
            )
            .unwrap()
    };
    let reader = connect(Codec::Json);
    for codec in [Codec::Json, Codec::Cbor, Codec::MsgPack] {
        let publisher = connect(codec);
        let text = format!("{codec:?} {}", "x".repeat(1024));
        publisher
            .publish("device.status")
            .arg(text.clone())
            .kwarg("unit", "test")
            .option("acknowledge", true)
            .send()
            .unwrap();
        publisher.leave().unwrap();
        let events = reader.history("device.status").send().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].args, [Value::Str(text)]);
        assert_eq!(events[0].kwargs["unit"], Value::Str("test".into()));
    }
    reader.leave().unwrap();
    router.close();
}

#[test]
fn blocking_progressive_results() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let auth = || {
        Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
            as Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>
    };
    let a = router.connect("realm", Box::new(Codec::Json), auth()).unwrap();
    let b = router.connect("realm", Box::new(Codec::Json), auth()).unwrap();
    a.register_context("progress", std::collections::HashMap::new(), |context| {
        context
            .send_progress(vec![Value::Int(1)], std::collections::HashMap::new())
            .unwrap();
        RpcResult::arg(2)
    })
    .unwrap();
    let call = b.call("progress").stream().unwrap();
    assert_eq!(call.receive().unwrap().unwrap().args.unwrap(), vec![Value::Int(1)]);
    assert_eq!(call.receive().unwrap().unwrap().args.unwrap(), vec![Value::Int(2)]);
    assert!(call.receive().unwrap().is_none());
    a.leave().unwrap();
    b.leave().unwrap();
    router.close();
}

#[cfg(feature = "quic")]
#[test]
fn blocking_quic_session() {
    use xconn_core::sync::quic::{Connection, Listener};
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let listener = Listener::bind(&router, "127.0.0.1:0".parse().unwrap()).unwrap();
    let connection =
        Connection::connect(listener.local_addr(), "localhost", listener.client_config().unwrap()).unwrap();
    let session = connection
        .open_session(
            "realm",
            Box::new(Codec::Json),
            Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
        )
        .unwrap();
    assert!(session.connected());
    session.leave().unwrap();
    connection.close();
    listener.close();
    router.close();
}

#[cfg(all(feature = "quic", feature = "yamux"))]
#[test]
fn blocking_client_connects_to_an_xconn_url() {
    use xconn_core::sync::quic::Listener;
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let listener = Listener::bind(&router, "127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("xconn://127.0.0.1:{}", listener.local_addr().port());
    let session = Client::default().connect(&url, "realm").unwrap();
    session
        .register("echo", |inv| RpcResult::new(inv.args, inv.kwargs))
        .send()
        .unwrap();
    let result = session.call("echo").arg(3).send().unwrap();
    assert_eq!(result.args.unwrap(), vec![Value::Int(3)]);
    session.leave().unwrap();
    listener.close();
    router.close();
}

#[cfg(feature = "webtransport")]
#[test]
fn blocking_webtransport_session() {
    use xconn_core::sync::webtransport::{Connection, Listener};
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let listener = Listener::bind(&router, "127.0.0.1:0".parse().unwrap()).unwrap();
    let connection = Connection::connect(
        &format!("https://{}", listener.local_addr()),
        listener.client_config().unwrap(),
    )
    .unwrap();
    let session = connection
        .open_session(
            "realm",
            Box::new(Codec::Json),
            Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
        )
        .unwrap();
    assert!(session.connected());
    session.leave().unwrap();
    connection.close();
    listener.close();
    router.close();
}

#[test]
fn blocking_owned_stream_and_iterator_cleanup() {
    use std::{collections::HashMap, sync::mpsc, time::Duration};
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let auth = || {
        Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
            as Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync>
    };
    let callee = router.connect("realm", Box::new(Codec::Json), auth()).unwrap();
    let caller = router.connect("realm", Box::new(Codec::Json), auth()).unwrap();
    let (cancelled, seen) = mpsc::channel();
    callee
        .register_context("stream.wait", HashMap::new(), move |context| {
            context.send_progress(vec![Value::Int(1)], HashMap::new()).unwrap();
            context.cancelled();
            cancelled.send(()).unwrap();
            RpcResult::no_result()
        })
        .unwrap();
    let call = caller.call("stream.wait").stream().unwrap();
    let mut results = call.results();
    assert!(results.next().unwrap().unwrap().is_progress());
    drop(results);
    seen.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(call.is_finished());
    callee.leave().unwrap();
    caller.leave().unwrap();
    router.close();
}

#[test]
fn legacy_websocket_close_wakes_readers_and_closes_the_socket() {
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
        sync::{Arc, mpsc},
        time::Duration,
    };
    use xconn_core::sync::{peer::Peer, websocket::WebSocketPeer};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut remote, _) = listener.accept().unwrap();
    remote.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let peer: Arc<dyn Peer> = Arc::from(WebSocketPeer::try_new(stream, false).unwrap());
    let (finished, observed) = mpsc::channel();
    let reader = peer.clone();
    let worker = std::thread::spawn(move || finished.send(reader.read()).unwrap());
    peer.close().unwrap();
    peer.close().unwrap();
    assert!(observed.recv_timeout(Duration::from_secs(2)).unwrap().is_err());
    assert!(peer.write(vec![1]).is_err());
    assert_eq!(remote.read(&mut [0; 1]).unwrap(), 0);
    worker.join().unwrap();
}

#[test]
fn legacy_session_close_forwards_to_its_transport() {
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
        time::Duration,
    };
    use xconn_core::sync::{session::Session, websocket::WebSocketPeer};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut remote, _) = listener.accept().unwrap();
    remote.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let session = Session::new(
        SessionDetails::new(1, "realm".into(), String::new(), String::new()),
        WebSocketPeer::try_new(stream, false).unwrap(),
        Box::new(wampproto::serializers::codec::Codec::Json),
    );
    session.close().unwrap();
    assert_eq!(remote.read(&mut [0; 1]).unwrap(), 0);
}

#[test]
fn legacy_websocket_workers_exchange_frames_and_observe_remote_close() {
    use std::{
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::Duration,
    };
    use tungstenite::{Message, WebSocket, protocol::Role};
    use xconn_core::sync::websocket::WebSocketPeer;

    for binary in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (remote, _) = listener.accept().unwrap();
        remote.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let peer = WebSocketPeer::try_new(stream, binary).unwrap();
        let (finished, received) = mpsc::channel();
        let server = std::thread::spawn(move || {
            let mut socket = WebSocket::from_raw_socket(remote, Role::Server, None);
            let message = socket.read().unwrap();
            assert_eq!(message.is_binary(), binary);
            assert_eq!(message.into_data().as_ref(), b"request");
            socket.send(Message::Text("reply".into())).unwrap();
            // A TCP EOF must also terminate the workers, without a close frame.
        });
        let client = std::thread::spawn(move || {
            peer.write(b"request".to_vec()).unwrap();
            let reply = peer.read().unwrap();
            assert!(peer.read().is_err());
            finished.send(reply).unwrap();
        });
        assert_eq!(received.recv_timeout(Duration::from_secs(3)).unwrap(), b"reply");
        client.join().unwrap();
        server.join().unwrap();
    }
}

#[test]
fn blocking_join_returns_the_first_read_error() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use xconn_core::sync::{joiner, peer::Peer};

    #[derive(Debug, Default)]
    struct DisconnectedPeer {
        read_attempted: AtomicBool,
    }

    impl Peer for DisconnectedPeer {
        fn write(&self, _: Vec<u8>) -> std::result::Result<(), Error> {
            Ok(())
        }

        fn read(&self) -> std::result::Result<Vec<u8>, Error> {
            assert!(
                !self.read_attempted.swap(true, Ordering::Relaxed),
                "retried a failed read"
            );
            Err(Error::application(WampError {
                uri: "example.closed".into(),
                args: Some(vec![Value::Int(42)]),
                ..Default::default()
            }))
        }
    }

    let error = joiner::join(
        Box::new(DisconnectedPeer::default()),
        "realm",
        Box::new(Codec::Json),
        Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
    )
    .unwrap_err();
    assert_eq!(error.message, "failed to read: example.closed");
    let application = error.application.unwrap();
    assert_eq!(application.uri, "example.closed");
    assert_eq!(application.args, Some(vec![Value::Int(42)]));
}

#[test]
fn probe_reads_waits_and_watches() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let connect = || {
        let auth = Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default());
        router.connect("realm", Box::new(Codec::Json), auth).unwrap()
    };
    let (a, b) = (connect(), connect());
    let (sender, updates) = std::sync::mpsc::channel();
    let watcher = a
        .probe("echo")
        .callees()
        .watch(move |available| sender.send(available).unwrap())
        .unwrap();
    let next = || updates.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
    assert!(!next());
    b.register("echo", |inv| RpcResult::new(inv.args, inv.kwargs))
        .send()
        .unwrap();
    assert!(next());
    assert!(a.probe("echo").callees().send().unwrap());
    let wait = std::time::Duration::from_secs(5);
    a.probe("echo").callees().wait(wait).unwrap();
    drop(watcher);
    router.close();
}

#[test]
fn guards_decide_subscriptions() {
    use xconn_core::router::{Action, Permission};

    let router = Router::new();
    let permissions = vec![Permission::all(), Permission::prefix("orders.").allow([Action::Guard])];
    let config = RealmConfig {
        roles: std::collections::HashMap::from([("anonymous".into(), permissions)]),
        ..Default::default()
    };
    router.add_realm("realm", config).unwrap();
    let connect = || {
        let auth = Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default());
        router.connect("realm", Box::new(Codec::Json), auth).unwrap()
    };
    let (backend, customer) = (connect(), connect());
    let owned = String::from("orders.1");
    let guard = backend
        .guard_subscription("orders.", move |request| request.topic == owned)
        .prefix()
        .send()
        .unwrap();
    let allowed = |topic| customer.subscribe(topic, |_| {}).send().unwrap().error.is_none();
    assert!(allowed("orders.1"));
    assert!(!allowed("orders.2"));
    guard.remove().unwrap();
    assert!(!allowed("orders.1"));
    router.close();
}

#![cfg(all(feature = "quic", feature = "yamux"))]
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use xconn_core::{
    Client, Codec, Result as RpcResult, TransportPool, quic,
    router::{RealmConfig, Router},
    wampproto::{
        authenticators::{
            cryptosign::CryptoSignAuthenticator,
            server::{AuthRequest, AuthResponse, ServerAuthenticator},
        },
        messages::types::Error,
    },
    yamux,
};

struct Policy;

impl ServerAuthenticator for Policy {
    fn methods(&self) -> Vec<String> {
        vec!["anonymous".into(), "cryptosign".into()]
    }
    fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, Error> {
        if request.authid == "blocked" {
            return Err(Error::new("login rejected"));
        }
        Ok(AuthResponse::new(&request.authid, "trusted"))
    }
}

#[cfg(feature = "rpc-streams")]
async fn exchange(session: &xconn_core::Session, byte: u8) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (reference, mut remote) = session.offer_stream().await.unwrap();
    session
        .register("bytes", move |_| {
            let reference = reference.clone();
            async move { RpcResult::arg(reference) }
        })
        .send()
        .await
        .unwrap();
    let result = session.call("bytes").send().await.unwrap();
    let mut local = session.open_stream_argument(&result.args.unwrap()[0]).await.unwrap();
    local.write_u8(byte).await.unwrap();
    assert_eq!(remote.read_u8().await.unwrap(), byte);
}

async fn exercise(url: String, count: Arc<AtomicUsize>) {
    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    let signed = |id: &str, key: &str, codec: Codec| {
        let auth = CryptoSignAuthenticator::try_new(id, &key.repeat(32), Default::default()).unwrap();
        Client::new(Box::new(codec), Box::new(auth)).with_transport_pool(&pool)
    };
    let (a, b) = tokio::join!(
        signed("alice", "11", Codec::MsgPack).connect(&url, "account"),
        signed("bob", "22", Codec::Cbor).connect(&url, "desktop")
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.details().authid(), "alice");
    assert_eq!(b.details().authid(), "bob");
    assert!(
        signed("blocked", "33", Codec::MsgPack)
            .connect(&url, "desktop")
            .await
            .is_err()
    );
    assert!(client().connect(&url, "missing").await.is_err());
    for (s, v) in [(&a, 1), (&b, 2)] {
        s.register("who", move |_| async move { RpcResult::arg(v) })
            .send()
            .await
            .unwrap();
    }
    assert_eq!(
        a.call("who").send().await.unwrap().args.unwrap(),
        vec![xconn_core::Value::Int(1)]
    );
    #[cfg(feature = "rpc-streams")]
    tokio::join!(exchange(&a, 1), exchange(&b, 2));
    a.close().await.unwrap();
    assert_eq!(
        b.call("who").send().await.unwrap().args.unwrap(),
        vec![xconn_core::Value::Int(2)]
    );
    client().connect(&url, "account").await.unwrap().close().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    Client::default()
        .connect(&url, "desktop")
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
    drop(pool);
    assert_eq!(
        b.call("who").send().await.unwrap().args.unwrap(),
        vec![xconn_core::Value::Int(2)]
    );
    b.close().await.unwrap();
}

fn router() -> Router {
    let router = Router::new();
    for realm in ["account", "desktop"] {
        router
            .add_realm(
                realm,
                RealmConfig {
                    authentication: Arc::new(|| Box::new(Policy)),
                    ..Default::default()
                },
            )
            .unwrap();
    }
    router
}

fn acceptor() -> tokio_rustls::TlsAcceptor {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![generated.cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
        )
        .unwrap();
    tokio_rustls::TlsAcceptor::from(Arc::new(tls))
}

struct Paused(tokio::sync::Notify);

#[async_trait::async_trait]
impl xconn_core::router::AsyncAuthenticator for Paused {
    fn methods(&self, _: &str, _: &str) -> Vec<String> {
        vec!["anonymous".into()]
    }
    async fn authenticate(&self, _: &AuthRequest) -> Result<AuthResponse, Error> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn fallback_allows_another_join_during_authentication() {
    let router = router();
    let paused = Arc::new(Paused(Default::default()));
    router.set_async_authenticator("account", paused.clone()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("xconn://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let stream = acceptor().accept(socket).await.unwrap();
        yamux::serve(router, Box::new(stream)).await.unwrap();
    });
    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    let first = client().connect(&url, "account");
    tokio::pin!(first);
    tokio::select! {
        _ = paused.0.notified() => {}
        result = &mut first => panic!("unexpected join: {result:?}"),
    }
    let second = client()
        .connect_with_timeout(&url, "desktop", Some(Duration::from_secs(2)))
        .await
        .unwrap();
    second.close().await.unwrap();
}

#[tokio::test]
async fn tls_yamux_reuse() {
    let acceptor = acceptor();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("yamuxs://{addr}");
    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    // A queued waiter takes over a cancelled dial. Reject its TLS handshake too.
    {
        let first = client().connect(&url, "account");
        let mut first = Box::pin(first);
        let (stream, _) = tokio::select! {
            result = &mut first => panic!("unexpected join: {result:?}"),
            accepted = listener.accept() => accepted.unwrap(),
        };
        let waiter = client().connect(&url, "desktop");
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());
        drop(first);
        drop(stream);
        tokio::select! {
            result = &mut waiter => panic!("unexpected join: {result:?}"),
            accepted = listener.accept() => drop(accepted.unwrap()),
        }
        assert!(waiter.await.is_err());
    }
    let (stop, _) = tokio::sync::broadcast::channel::<()>(1);
    let shutdown = stop.clone();
    let count = Arc::new(AtomicUsize::new(0));
    let accepted = count.clone();
    let router = router();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            let router = router.clone();
            let acceptor = acceptor.clone();
            let mut closed = shutdown.subscribe();
            tokio::spawn(async move {
                if let Ok(stream) = acceptor.accept(stream).await {
                    tokio::select! {
                        _ = yamux::serve(router, Box::new(stream)) => {}
                        _ = closed.recv() => {}
                    }
                }
            });
        }
    });
    let first = client().connect(&url, "account").await.unwrap();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), first.wait_disconnect())
        .await
        .unwrap();
    let desktop = client().connect(&url, "desktop").await.unwrap();
    #[cfg(feature = "rpc-streams")]
    {
        let sibling = client().connect(&url, "account").await.unwrap();
        let mut offers = Vec::new();
        for _ in 2..xconn_framing::yamux::MAX_STREAMS {
            offers.push(desktop.offer_stream().await.unwrap());
        }
        let error = client().connect(&url, "account").await.unwrap_err();
        assert!(error.to_string().contains("maximum number of streams reached"));
        sibling.leave().await.unwrap();
        drop(sibling);
        // A round trip allows the driver to release the closed session's slot.
        desktop
            .register("alive", |_| async { RpcResult::arg(1) })
            .send()
            .await
            .unwrap();
        client().connect(&url, "account").await.unwrap().close().await.unwrap();
    }
    desktop.close().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let auto = format!("xconn://{addr}");
    client().connect(&auto, "account").await.unwrap().close().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 3);
    let pinned = Client::default()
        .with_certificate_fingerprint([0; 32])
        .unwrap()
        .into_transport_pool()
        .unwrap();
    assert!(
        Client::default()
            .with_transport_pool(&pinned)
            .connect(&url, "desktop")
            .await
            .is_err()
    );
    assert!(
        client()
            .with_certificate_fingerprint([0; 32])
            .unwrap()
            .connect(&url, "account")
            .await
            .is_err()
    );
    for scheme in ["yamuxs", "xconn"] {
        count.store(0, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_secs(10),
            exercise(format!("{scheme}://{addr}"), count.clone()),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn quic_reuse() {
    use tokio::net::UdpSocket;
    let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    // Each QUIC dial binds a new UDP socket. Count distinct client addresses
    // and forward each through its own socket so replies reach the right client.
    let (redirect, target) = tokio::sync::watch::channel(server.local_addr);
    let relay = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let addr = relay.local_addr().unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let accepted = count.clone();
    tokio::spawn(async move {
        let mut peers = std::collections::HashMap::new();
        let mut buf = vec![0; 65536];
        while let Ok((n, peer)) = relay.recv_from(&mut buf).await {
            if let std::collections::hash_map::Entry::Vacant(entry) = peers.entry(peer) {
                accepted.fetch_add(1, Ordering::SeqCst);
                let upstream = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
                let address = *target.borrow();
                upstream.connect(address).await.unwrap();
                entry.insert(upstream.clone());
                let relay = relay.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0; 65536];
                    while let Ok(n) = upstream.recv(&mut buf).await {
                        relay.send_to(&buf[..n], peer).await.unwrap();
                    }
                });
            }
            peers[&peer].send(&buf[..n]).await.unwrap();
        }
    });
    for scheme in ["quic", "xconn"] {
        count.store(0, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_secs(10),
            exercise(format!("{scheme}://{addr}"), count.clone()),
        )
        .await
        .unwrap();
    }

    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    let url = format!("quic://{addr}");
    let session = client().connect(&url, "account").await.unwrap();
    let other = format!("quic://{}", server.local_addr);
    client()
        .connect(&other, "desktop")
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    server.close();
    tokio::time::timeout(Duration::from_secs(3), session.wait_disconnect())
        .await
        .unwrap();
    let replacement = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    redirect.send(replacement.local_addr).unwrap();
    client().connect(&url, "desktop").await.unwrap().close().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn a_peer_resetting_streams_is_replaced_even_if_tls_stays_open() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("yamuxs://{}", listener.local_addr().unwrap());
    let tls = acceptor();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let stream = tls.accept(socket).await.unwrap();
        // A disabled serializer resets just that stream without a WAMP reply.
        tokio::spawn(yamux::serve_with_serializers(
            router(),
            Box::new(stream),
            &[Codec::MsgPack],
        ));
        let (socket, _) = listener.accept().await.unwrap();
        yamux::serve(router(), Box::new(tls.accept(socket).await.unwrap()))
            .await
            .unwrap();
    });
    let pool = TransportPool::default();
    let cbor = || {
        Client::new(
            Box::new(Codec::Cbor),
            Box::new(xconn_core::wampproto::authenticators::anonymous::AnonymousAuthenticator::default()),
        )
        .with_transport_pool(&pool)
    };
    tokio::time::timeout(Duration::from_secs(4), async {
        let first = Client::default()
            .with_transport_pool(&pool)
            .connect(&url, "account")
            .await
            .unwrap();
        assert!(cbor().connect(&url, "desktop").await.is_err());
        let second = cbor().connect(&url, "desktop").await.unwrap();
        first
            .register("alive", |_| async { RpcResult::arg(1) })
            .send()
            .await
            .unwrap();
        assert_eq!(
            first.call("alive").send().await.unwrap().args.unwrap(),
            vec![xconn_core::Value::Int(1)]
        );
        first.close().await.unwrap();
        second.close().await.unwrap();
    })
    .await
    .unwrap();
}

/// Forwards UDP to `target`, one upstream socket per client address. `cut` silently
/// drops the packets of every client seen so far; later clients still get through.
struct Relay {
    addr: std::net::SocketAddr,
    clients: Arc<AtomicUsize>,
    cut: Arc<AtomicUsize>,
}

impl Relay {
    async fn start(target: std::net::SocketAddr) -> Self {
        use tokio::net::UdpSocket;
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr = socket.local_addr().unwrap();
        let (clients, cut) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (seen, dropped) = (clients.clone(), cut.clone());
        tokio::spawn(async move {
            let mut peers = std::collections::HashMap::new();
            let mut buf = vec![0; 65536];
            while let Ok((n, peer)) = socket.recv_from(&mut buf).await {
                if let std::collections::hash_map::Entry::Vacant(entry) = peers.entry(peer) {
                    let index = seen.fetch_add(1, Ordering::SeqCst);
                    let upstream = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
                    upstream.connect(target).await.unwrap();
                    entry.insert((index, upstream.clone()));
                    let (socket, dropped) = (socket.clone(), dropped.clone());
                    tokio::spawn(async move {
                        let mut buf = vec![0; 65536];
                        while let Ok(n) = upstream.recv(&mut buf).await {
                            if index >= dropped.load(Ordering::SeqCst) {
                                let _ = socket.send_to(&buf[..n], peer).await;
                            }
                        }
                    });
                }
                let (index, upstream) = &peers[&peer];
                if *index >= dropped.load(Ordering::SeqCst) {
                    let _ = upstream.send(&buf[..n]).await;
                }
            }
        });
        Self { addr, clients, cut }
    }

    fn cut(&self) {
        self.cut.store(self.clients.load(Ordering::SeqCst), Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_silently_dead_connection_is_replaced() {
    let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let relay = Relay::start(server.local_addr).await;
    let url = format!("quic://{}", relay.addr);
    let pool = TransportPool::default();
    let connect = |timeout| {
        Client::default()
            .with_transport_pool(&pool)
            .connect_with_timeout(&url, "account", Some(timeout))
    };

    // A connect that times out.
    let _first = connect(Duration::from_secs(5)).await.unwrap();
    relay.cut();
    assert!(connect(Duration::from_millis(300)).await.is_err());
    let second = connect(Duration::from_secs(5)).await.unwrap();
    assert_eq!(relay.clients.load(Ordering::SeqCst), 2);

    // A session ping that times out.
    relay.cut();
    assert!(second.ping(Duration::from_millis(300)).await.is_err());
    connect(Duration::from_secs(5)).await.unwrap();
    assert_eq!(relay.clients.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn closing_the_last_quic_session_delivers_sent_messages() {
    const EVENTS: usize = 50;
    let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let url = format!("quic://{}", server.local_addr);
    let subscriber = Client::default().connect(&url, "account").await.unwrap();
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    subscriber
        .subscribe("topic", move |_| {
            let _ = sender.send(());
            async {}
        })
        .send()
        .await
        .unwrap();
    for _ in 0..20 {
        let pool = TransportPool::default();
        let session = Client::default()
            .with_transport_pool(&pool)
            .connect(&url, "account")
            .await
            .unwrap();
        drop(pool);
        for _ in 0..EVENTS {
            session.publish("topic").arg("x".repeat(2048)).send().await.unwrap();
        }
        session.close().await.unwrap();
        for received in 0..EVENTS {
            tokio::time::timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap_or_else(|_| panic!("received {received} of {EVENTS} events"))
                .unwrap();
        }
    }
}

#[tokio::test]
async fn closing_a_yamux_session_delivers_sent_messages() {
    const EVENTS: usize = 50;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("yamux://{}", listener.local_addr().unwrap());
    let router = router();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(yamux::serve(router.clone(), Box::new(socket)));
        }
    });
    let subscriber = Client::default().connect(&url, "account").await.unwrap();
    let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
    subscriber
        .subscribe("topic", move |_| {
            let _ = sender.send(());
            async {}
        })
        .send()
        .await
        .unwrap();
    for _ in 0..20 {
        let session = Client::default().connect(&url, "account").await.unwrap();
        for _ in 0..EVENTS {
            session.publish("topic").arg("x".repeat(2048)).send().await.unwrap();
        }
        session.close().await.unwrap();
        for received in 0..EVENTS {
            tokio::time::timeout(Duration::from_secs(3), events.recv())
                .await
                .unwrap_or_else(|_| panic!("received {received} of {EVENTS} events"))
                .unwrap();
        }
    }
}

#[tokio::test]
async fn the_quic_stream_limit_is_reported_and_keeps_the_connection() {
    let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let relay = Relay::start(server.local_addr).await;
    let url = format!("quic://{}", relay.addr);
    let pool = TransportPool::default();
    let connect = || {
        Client::default()
            .with_transport_pool(&pool)
            .connect_with_timeout(&url, "account", Some(Duration::from_secs(5)))
    };
    let mut sessions = Vec::new();
    for _ in 0..100 {
        sessions.push(connect().await.unwrap());
    }
    let error = connect().await.unwrap_err();
    assert!(error.to_string().contains("stream limit"), "{error}");
    // The server raises the limit in batches as streams end.
    for session in sessions.drain(..50) {
        session.leave().await.unwrap();
    }
    connect().await.unwrap();
    assert_eq!(relay.clients.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn closed_session_handles_free_their_yamux_streams() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("yamuxs://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        // Only one connection is accepted.
        let (socket, _) = listener.accept().await.unwrap();
        let stream = acceptor().accept(socket).await.unwrap();
        let _ = yamux::serve(router(), Box::new(stream)).await;
    });
    let pool = TransportPool::default();
    let mut closed = Vec::new();
    for _ in 0..xconn_framing::yamux::MAX_STREAMS + 5 {
        let session = Client::default()
            .with_transport_pool(&pool)
            .connect_with_timeout(&url, "account", Some(Duration::from_secs(5)))
            .await
            .unwrap();
        session.close().await.unwrap();
        closed.push(session);
    }
    assert!(closed.iter().all(|session| !session.connected()));
}

#[tokio::test]
async fn a_shared_connection_to_a_non_wamp_server_falls_back_to_quic() {
    use tokio::io::AsyncReadExt;
    let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let relay = Relay::start(server.local_addr).await;
    // QUIC gets no answer until TCP has connected.
    relay.cut.store(usize::MAX, Ordering::SeqCst);
    let listener = tokio::net::TcpListener::bind(relay.addr).await.unwrap();
    let tls = acceptor();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let tls = tls.clone();
            tokio::spawn(async move {
                let mut stream = tls.accept(socket).await.unwrap();
                let _ = stream.read_u8().await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            });
        }
    });
    let pool = TransportPool::default();
    let url = format!("xconn://{}", relay.addr);
    let connect = |realm| {
        Client::default()
            .with_transport_pool(&pool)
            .connect_with_timeout(&url, realm, Some(Duration::from_secs(10)))
    };
    let (first, second, ()) = tokio::join!(connect("account"), connect("desktop"), async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        relay.cut.store(0, Ordering::SeqCst);
    });
    assert_eq!(first.unwrap().transport(), Some("quic"));
    assert_eq!(second.unwrap().transport(), Some("quic"));
}

#[tokio::test]
async fn a_waiter_replaces_a_stalled_dial_and_shares_its_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("yamuxs://{}", listener.local_addr().unwrap());
    let (stalled, dialing) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        // The first connection never completes TLS.
        let _silent = listener.accept().await.unwrap();
        stalled.send(()).unwrap();
        let (socket, _) = listener.accept().await.unwrap();
        let stream = acceptor().accept(socket).await.unwrap();
        let _ = yamux::serve(router(), Box::new(stream)).await;
    });
    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    let first = client().connect(&url, "account");
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("unexpected join: {result:?}"),
        result = dialing => result.unwrap(),
    }
    tokio::select! {
        result = &mut first => panic!("unexpected join: {result:?}"),
        _ = async {
            let second = client()
                .connect_with_timeout(&url, "desktop", Some(Duration::from_secs(3)))
                .await
                .unwrap();
            let third = client()
                .connect_with_timeout(&url, "account", Some(Duration::from_secs(1)))
                .await
                .unwrap();
            second.close().await.unwrap();
            third.close().await.unwrap();
        } => {}
    }
}

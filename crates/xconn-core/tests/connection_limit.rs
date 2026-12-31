//! Verifies the limits on open connections, and that every way a connection can end makes room for another.
#![cfg(all(feature = "quic", feature = "webtransport", feature = "yamux"))]

use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use xconn_core::{
    Codec, Error,
    client::{Client, TransportPool},
    quic, quic_webtransport,
    rawsocket::client_handshake,
    router::{AsyncAuthenticator, RealmConfig, Router},
    server::Server,
    session::Session,
    wampproto::{
        authenticators::server::{AuthRequest, AuthResponse},
        messages::types::Error as AuthError,
    },
    webtransport,
};

const LIMIT: usize = 3;

/// A router that allows `LIMIT` open connections.
fn limited() -> Router {
    let router = Router::new().with_max_connections(LIMIT).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    router
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Asks for a ticket and rejects it.
struct Rejecting;

#[async_trait::async_trait]
impl AsyncAuthenticator for Rejecting {
    fn methods(&self, _: &str, _: &str) -> Vec<String> {
        vec!["ticket".into()]
    }

    async fn authenticate(&self, _: &AuthRequest) -> Result<AuthResponse, AuthError> {
        Err(AuthError::new("denied"))
    }
}

/// How many connections are open, found by filling the remaining slots for a moment.
fn open(router: &Router) -> usize {
    let free: Vec<_> = std::iter::from_fn(|| router.admit_connection(None)).collect();
    LIMIT - free.len()
}

/// Waits until `count` connections are open.
async fn assert_open(router: &Router, count: usize, after: &str) {
    let reached = timeout(Duration::from_secs(15), async {
        while open(router) != count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    assert!(
        reached.await.is_ok(),
        "{} open after {after}, not {count}",
        open(router)
    );
}

/// A certificate for the local address, and a client that trusts it.
fn identity() -> (quic_webtransport::Identity, rustls::ClientConfig) {
    let generated = rcgen::generate_simple_self_signed(vec![local().ip().to_string()]).unwrap();
    let certificate = generated.cert.der().clone();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificate.clone()).unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let identity = quic_webtransport::Identity {
        certificates: vec![certificate],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
    };
    (identity, tls)
}

async fn join(client: Client, url: &str) -> Result<Session, Error> {
    timeout(Duration::from_secs(5), client.connect(url, "realm"))
        .await
        .expect("the connection was neither accepted nor refused")
}

async fn works(session: &Session) {
    let published = session.publish("topic").option("acknowledge", true).send().await;
    assert!(published.unwrap().unwrap().error.is_none());
}

/// Fills the router over one listener, then makes room by closing a connection.
async fn assert_limited(router: &Router, url: &str, client: impl Fn() -> Client) {
    let mut sessions = Vec::new();
    for _ in 0..LIMIT {
        sessions.push(join(client(), url).await.unwrap());
    }
    assert!(join(client(), url).await.is_err(), "the connection was not refused");
    for session in &sessions {
        works(session).await;
    }
    sessions.pop().unwrap().close().await.unwrap();
    assert_open(router, LIMIT - 1, "one closed").await;
    sessions.push(join(client(), url).await.unwrap());
    for session in sessions {
        session.close().await.unwrap();
    }
    assert_open(router, 0, "all closed").await;
}

#[test]
fn limits_must_be_positive() {
    assert!(Router::new().with_max_connections(0).is_err());
    assert!(Router::new().with_max_connections_per_ip(0).is_err());
}

#[tokio::test]
async fn every_transport_is_limited() {
    let router = limited();
    let server = Server::rawsocket(router.clone(), local()).await.unwrap();
    assert_limited(&router, &format!("rs://{}", server.local_addr), Client::default).await;
    let server = Server::websocket(router.clone(), local()).await.unwrap();
    assert_limited(&router, &format!("ws://{}/ws", server.local_addr), Client::default).await;
    let server = Server::yamux(router.clone(), local()).await.unwrap();
    assert_limited(&router, &format!("yamux://{}", server.local_addr), Client::default).await;

    let (id, tls) = identity();
    let client = || Client::default().with_tls(tls.clone());
    let key = id.key.secret_der().to_vec();
    let server = quic::Listener::with_certificate(router.clone(), local(), vec![id.certificates[0].to_vec()], key)
        .await
        .unwrap();
    assert_limited(&router, &format!("quic://{}", server.local_addr), client).await;
    let server = webtransport::Listener::with_certificate(router.clone(), local(), id.certificates, id.key, None)
        .await
        .unwrap();
    assert_limited(&router, &format!("https://{}", server.local_addr), client).await;

    let ((quic, quic_tls), (web, web_tls)) = (identity(), identity());
    let server = quic_webtransport::Listener::bind(router.clone(), local(), (quic, vec![]), (web, vec![]), None)
        .await
        .unwrap();
    let addr = server.local_addr();
    let client = || Client::default().with_tls(quic_tls.clone());
    assert_limited(&router, &format!("quic://{addr}"), client).await;
    let client = || Client::default().with_tls(web_tls.clone());
    assert_limited(&router, &format!("https://{addr}"), client).await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_sockets_count_towards_the_total_only() {
    let router = limited().with_max_connections_per_ip(1).unwrap();
    let path = std::env::temp_dir().join(format!("xconn-connection-limit-{}.sock", std::process::id()));
    let path = path.to_str().unwrap();
    let _server = xconn_core::server::UnixServer::listen(router.clone(), path, false)
        .await
        .unwrap();
    assert_limited(&router, &format!("unix+rs://{path}"), Client::default).await;
}

#[tokio::test]
async fn listeners_share_the_limit_of_an_address() {
    let router = Router::new().with_max_connections_per_ip(2).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let raw = Server::rawsocket(router.clone(), local()).await.unwrap();
    let web = Server::websocket(router.clone(), local()).await.unwrap();
    let (raw, web) = (
        format!("rs://{}", raw.local_addr),
        format!("ws://{}/ws", web.local_addr),
    );
    let _sessions = [
        join(Client::default(), &raw).await.unwrap(),
        join(Client::default(), &web).await.unwrap(),
    ];
    assert!(join(Client::default(), &raw).await.is_err());
    assert!(join(Client::default(), &web).await.is_err());
    assert!(router.admit_connection(Some("192.0.2.1".parse().unwrap())).is_some());
    // In-process sessions are not connections.
    router
        .connect_internal("realm", "app", "anonymous", Box::new(Codec::Json))
        .await
        .unwrap();
}

#[tokio::test]
async fn sessions_on_one_connection_use_one_slot() {
    let router = limited();
    router.add_realm("other", RealmConfig::default()).unwrap();
    let (id, tls) = identity();
    let key = id.key.secret_der().to_vec();
    let server = quic::Listener::with_certificate(router.clone(), local(), vec![id.certificates[0].to_vec()], key)
        .await
        .unwrap();
    let url = format!("quic://{}", server.local_addr);
    let pool = Client::default().with_tls(tls).into_transport_pool().unwrap();
    let mut sessions = Vec::new();
    for realm in ["realm", "realm", "other", "other"] {
        let client = Client::default().with_transport_pool(&pool);
        sessions.push(client.connect(&url, realm).await.unwrap());
    }
    assert_eq!(open(&router), 1);
    let last = sessions.pop().unwrap();
    for session in sessions {
        session.close().await.unwrap();
    }
    works(&last).await;
    assert_eq!(open(&router), 1);
    last.close().await.unwrap();
    drop((last, pool));
    assert_open(&router, 0, "the connection closed").await;
}

#[tokio::test]
async fn failed_and_lost_connections_make_room() {
    let router = limited();
    let server = Server::rawsocket(router.clone(), local()).await.unwrap();
    let connect = async || TcpStream::connect(server.local_addr).await.unwrap();

    let mut stream = connect().await;
    stream.write_all(b"none").await.unwrap();
    let _ = stream.read(&mut [0; 1]).await;
    assert_open(&router, 0, "a failed handshake").await;

    let client = Client::default();
    let url = format!("rs://{}", server.local_addr);
    assert!(client.connect(&url, "missing").await.is_err());
    assert_open(&router, 0, "a missing realm").await;

    router
        .add_realm_with_async_authenticator("account", RealmConfig::default(), Arc::new(Rejecting))
        .unwrap();
    let peer = client_handshake(Box::new(connect().await), Codec::Json).await.unwrap();
    let hello = br#"[1,"account",{"roles":{"caller":{}},"authid":"alice","authmethods":["ticket"]}]"#;
    peer.write(hello.to_vec()).await.unwrap();
    assert!(peer.read().await.unwrap().starts_with(b"[4,"));
    assert_eq!(open(&router), 1);
    peer.write(br#"[5,"wrong",{}]"#.to_vec()).await.unwrap();
    assert!(peer.read().await.unwrap().starts_with(b"[3,"));
    assert_open(&router, 0, "a rejected login").await;

    let peer = client_handshake(Box::new(connect().await), Codec::Json).await.unwrap();
    peer.write(br#"[1,"realm",{"roles":{"caller":{}}}]"#.to_vec())
        .await
        .unwrap();
    assert!(peer.read().await.unwrap().starts_with(b"[2,"));
    assert_eq!(open(&router), 1);
    drop(peer);
    assert_open(&router, 0, "a lost connection").await;

    let _session = join(Client::default(), &url).await.unwrap();
    router.remove_realm("realm").unwrap();
    assert_open(&router, 0, "the realm was removed").await;

    // One client sends nothing, and another no HELLO.
    let _silent = connect().await;
    let _joining = client_handshake(Box::new(connect().await), Codec::Json).await.unwrap();
    assert_open(&router, 2, "two clients connected").await;
    assert_open(&router, 0, "their handshakes timed out").await;

    let _pending = connect().await;
    assert_open(&router, 1, "a client connected").await;
    server.close();
    assert_open(&router, 0, "the listener closed").await;
}

/// Waits on a paused clock until no connection is open. Returns how long that took.
async fn closes(router: &Router) -> Duration {
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let closed = timeout(Duration::from_secs(120), async {
        while open(router) != 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    assert!(closed.await.is_ok(), "the connection is still open");
    tokio::time::resume();
    start.elapsed()
}

#[tokio::test]
async fn a_yamux_connection_that_opens_no_stream_makes_room() {
    let router = limited();
    let server = Server::yamux(router.clone(), local()).await.unwrap();
    let _silent = TcpStream::connect(server.local_addr).await.unwrap();
    assert_open(&router, 1, "a client connected").await;
    assert!(closes(&router).await >= Duration::from_secs(30));
}

#[tokio::test]
async fn a_frozen_yamux_client_makes_room() {
    let ping = Duration::from_secs(1);
    let router = limited().with_keepalive(ping, ping).unwrap();
    let server = Server::yamux(router.clone(), local()).await.unwrap();
    let proxy = tokio::net::TcpListener::bind(local()).await.unwrap();
    let url = format!("yamux://{}", proxy.local_addr().unwrap());
    let freeze = Arc::new(tokio::sync::Notify::new());
    let frozen = freeze.clone();
    tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut router = TcpStream::connect(server.local_addr).await.unwrap();
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut client, &mut router) => {}
            _ = frozen.notified() => {}
        }
        // Forward nothing more, but keep both connections open.
        std::future::pending::<()>().await;
    });
    let session = join(Client::default(), &url).await.unwrap();
    works(&session).await;
    assert_eq!(open(&router), 1);
    freeze.notify_one();
    closes(&router).await;
}

#[tokio::test]
async fn an_idle_yamux_connection_closes_only_without_sessions() {
    let router = limited();
    let id = identity().0;
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(id.certificates, id.key)
        .unwrap();
    let server = Server::yamux_tls(router.clone(), local(), Arc::new(tls)).await.unwrap();
    let url = format!("yamuxs://{}", server.local_addr);
    let pool = TransportPool::default();
    let client = || Client::default().with_transport_pool(&pool);
    let session = join(client(), &url).await.unwrap();

    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(60)).await;
    tokio::time::resume();
    works(&session).await;

    session.close().await.unwrap();
    // The pool keeps the connection until the router closes it, then opens another.
    assert!(closes(&router).await >= Duration::from_secs(29));
    works(&join(client(), &url).await.unwrap()).await;
}

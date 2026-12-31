//! Verifies that an address that connects too often is refused, whichever listener it uses.
#![cfg(all(feature = "quic", feature = "webtransport", feature = "yamux"))]

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use xconn_core::{
    Codec,
    client::Client,
    quic, quic_webtransport,
    router::{RealmConfig, Router},
    server::Server,
    session::Session,
    wampproto::authenticators::anonymous::AnonymousAuthenticator,
    webtransport,
};

const BURST: u32 = 10;

/// A router that allows `BURST` connections at once and one more every second.
fn limited() -> Router {
    let router = Router::new().with_connection_rate_limit(1, BURST).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    router
}

/// Uses up the allowance of the local address, and returns how much was left.
fn exhaust(router: &Router) -> u32 {
    let ip = local().ip();
    std::iter::repeat_with(|| router.admit_connection(Some(ip)).is_some())
        .take_while(|allowed| *allowed)
        .count() as u32
}

/// Checks that exactly `count` connections were charged since `start`, and uses up the allowance.
fn assert_charged(router: &Router, count: u32, start: Instant) {
    let left = exhaust(router);
    let refilled = start.elapsed().as_secs() as u32;
    let expected = BURST - count..=BURST - count + refilled;
    assert!(expected.contains(&left), "{left} left, expected {expected:?}");
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// A certificate for the local address. A name such as localhost may also resolve to an IPv6
/// address, where nothing answers and so nothing refuses the connection.
fn identity() -> quic_webtransport::Identity {
    let generated = rcgen::generate_simple_self_signed(vec![local().ip().to_string()]).unwrap();
    quic_webtransport::Identity {
        certificates: vec![generated.cert.der().clone()],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
    }
}

async fn quic_listener(router: Router) -> quic::Listener {
    let identity = identity();
    let certificate = identity.certificates[0].to_vec();
    quic::Listener::with_certificate(router, local(), vec![certificate], identity.key.secret_der().to_vec())
        .await
        .unwrap()
}

fn roots(certificate: &[u8]) -> rustls::ClientConfig {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(certificate.to_vec()))
        .unwrap();
    rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

/// Joins through a new client, which opens a connection of its own.
async fn join(url: &str, certificate: &[u8]) -> Result<Session, xconn_core::Error> {
    let client = Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()));
    let client = match certificate {
        [] => client,
        certificate => client.with_tls(roots(certificate)),
    };
    timeout(Duration::from_secs(5), client.connect(url, "realm"))
        .await
        .expect("the connection was neither accepted nor refused")
}

async fn assert_refused(router: &Router, url: &str, certificate: &[u8]) {
    exhaust(router);
    assert!(join(url, certificate).await.is_err(), "the connection was not refused");
}

async fn works(session: &Session) {
    let published = session.publish("topic").option("acknowledge", true).send().await;
    assert!(published.unwrap().unwrap().error.is_none());
}

#[test]
fn limits_must_be_positive() {
    assert!(Router::new().with_connection_rate_limit(0, 1).is_err());
    assert!(Router::new().with_connection_rate_limit(1, 0).is_err());
}

#[tokio::test]
async fn listeners_share_the_allowance_and_established_sessions_stay() {
    let router = limited();
    let rawsocket = Server::rawsocket(router.clone(), local()).await.unwrap();
    let websocket = Server::websocket(router.clone(), local()).await.unwrap();
    let quic = quic_listener(router.clone()).await;
    let urls = [
        (format!("rs://{}", rawsocket.local_addr), &[][..]),
        (format!("ws://{}", websocket.local_addr), &[][..]),
        (format!("quic://{}", quic.local_addr), &quic.certificate[..]),
    ];

    let start = Instant::now();
    let mut sessions = Vec::new();
    for (url, certificate) in &urls {
        sessions.push(join(url, certificate).await.unwrap());
    }
    assert_charged(&router, 3, start);
    for (url, certificate) in &urls {
        assert_refused(&router, url, certificate).await;
    }
    for session in &sessions {
        works(session).await;
    }
    router.close();
}

#[tokio::test]
async fn webtransport_and_shared_ports_are_limited() {
    let router = limited();
    let start = Instant::now();
    let web = identity();
    let web = webtransport::Listener::with_certificate(router.clone(), local(), web.certificates, web.key, None)
        .await
        .unwrap();
    let url = format!("https://{}", web.local_addr);
    let _session = join(&url, &web.certificate).await.unwrap();
    assert_charged(&router, 1, start);
    assert_refused(&router, &url, &web.certificate).await;

    let codecs = Vec::new;
    let router = limited();
    let start = Instant::now();
    let shared = quic_webtransport::Listener::bind(
        router.clone(),
        local(),
        (identity(), codecs()),
        (identity(), codecs()),
        None,
    )
    .await
    .unwrap();
    let addr = shared.local_addr();
    let quic = (format!("quic://{addr}"), &shared.quic.certificate);
    let web = (format!("https://{addr}"), &shared.webtransport.certificate);
    let _sessions = [join(&quic.0, quic.1).await.unwrap(), join(&web.0, web.1).await.unwrap()];
    assert_charged(&router, 2, start);
    assert_refused(&router, &quic.0, quic.1).await;
    assert_refused(&router, &web.0, web.1).await;
}

#[tokio::test]
async fn failed_handshakes_count_but_hold_no_handshake_slot() {
    let router = limited().with_max_pending_handshakes(1).unwrap();
    let start = Instant::now();
    let server = Server::rawsocket(router.clone(), local()).await.unwrap();
    // The router closes these connections, unless one of them kept the only slot.
    let closed = async || {
        let mut stream = TcpStream::connect(server.local_addr).await.unwrap();
        let _ = stream.write_all(b"none").await;
        let read = timeout(Duration::from_secs(5), stream.read(&mut [0; 1])).await;
        assert!(matches!(read.expect("not closed"), Ok(0) | Err(_)));
    };
    for _ in 0..3 {
        closed().await;
    }
    assert_charged(&router, 3, start);
    for _ in 0..3 {
        closed().await;
    }
}

#[tokio::test]
async fn sessions_and_path_changes_on_one_connection_are_free() {
    let router = limited();
    let start = Instant::now();
    let server = quic_listener(router.clone()).await;
    let mut tls = roots(&server.certificate);
    tls.alpn_protocols = vec![quic::ALPN.to_vec()];
    let mut endpoint = quinn::Endpoint::client(local()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    )));
    let connect = || endpoint.connect(server.local_addr, "127.0.0.1").unwrap();
    let connection = connect().await.unwrap();

    // A stream carries a session: its type, the serializer, then length-prefixed messages.
    let session = async || {
        let hello = br#"[1,"realm",{"roles":{"publisher":{}}}]"#;
        let (mut send, mut recv) = connection.open_bi().await.unwrap();
        send.write_all(&[0, Codec::Json.id()]).await.unwrap();
        send.write_all(&(hello.len() as u32).to_be_bytes()).await.unwrap();
        send.write_all(hello).await.unwrap();
        let mut reply = [0; 7];
        timeout(Duration::from_secs(5), recv.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert!(reply.ends_with(b"[2,"), "not welcomed: {reply:?}");
        (send, recv)
    };
    let _first = session().await;
    let _second = session().await;
    endpoint.rebind(std::net::UdpSocket::bind(local()).unwrap()).unwrap();
    let _moved = session().await;
    assert_charged(&router, 1, start);
    assert!(connect().await.is_err(), "a second connection was not refused");
}

#[tokio::test]
async fn connections_are_unlimited_by_default() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router, local()).await.unwrap();
    for _ in 0..200 {
        join(&format!("rs://{}", server.local_addr), &[]).await.unwrap();
    }
}

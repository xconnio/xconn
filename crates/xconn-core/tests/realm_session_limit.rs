//! Verifies the limit on sessions per realm, and that every way a session can end makes room for another.
#![cfg(feature = "quic")]

use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use xconn_core::{
    Codec,
    client::Client,
    peer::TransportPeer,
    quic,
    rawsocket::client_handshake,
    router::{RealmConfig, Router},
    server::Server,
    session::Session,
};

const LIMIT: usize = 3;
const REFUSED: &str = "io.xconn.error.realm_session_limit_exceeded";

async fn serve() -> (Router, Server) {
    let router = Router::new().with_max_sessions_per_realm(LIMIT).unwrap();
    for realm in ["realm", "other"] {
        router.add_realm(realm, RealmConfig::default()).unwrap();
    }
    let server = Server::rawsocket(router.clone(), local()).await.unwrap();
    (router, server)
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Asks to join `realm`. Returns the connection and the reply.
async fn hello(addr: SocketAddr, realm: &str) -> (Box<dyn TransportPeer>, String) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let peer = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    let hello = format!(r#"[1,"{realm}",{{"roles":{{"caller":{{}}}}}}]"#);
    peer.write(hello.into_bytes()).await.unwrap();
    let reply = peer.read().await.unwrap();
    (peer, String::from_utf8(reply).unwrap())
}

/// Joins until the realm is full.
async fn fill(addr: SocketAddr, realm: &str) -> Vec<Box<dyn TransportPeer>> {
    let mut joined = Vec::new();
    loop {
        let (peer, reply) = hello(addr, realm).await;
        if !reply.starts_with("[2,") {
            assert!(reply.starts_with("[3,") && reply.contains(REFUSED), "{reply}");
            return joined;
        }
        joined.push(peer);
    }
}

/// Waits until `count` more sessions fit in the realm.
async fn assert_room(addr: SocketAddr, count: usize, after: &str) {
    let reached = timeout(Duration::from_secs(5), async {
        while fill(addr, "realm").await.len() != count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    assert!(reached.await.is_ok(), "no room for {count} after {after}");
}

async fn works(session: &Session) {
    let published = session.publish("topic").option("acknowledge", true).send().await;
    assert!(published.unwrap().unwrap().error.is_none());
}

#[test]
fn the_limit_must_be_positive() {
    assert!(Router::new().with_max_sessions_per_realm(0).is_err());
}

#[tokio::test]
async fn every_way_to_leave_makes_room() {
    let (router, server) = serve().await;
    let addr = server.local_addr;

    let mut joined = fill(addr, "realm").await;
    assert_eq!(joined.len(), LIMIT);
    drop(joined.pop());
    assert_room(addr, 1, "a lost connection").await;

    let leaving = joined.pop().unwrap();
    leaving.write(br#"[6,{},"wamp.close.normal"]"#.to_vec()).await.unwrap();
    assert!(leaving.read().await.unwrap().starts_with(b"[6,"));
    assert_room(addr, 2, "a clean close").await;

    let (_killed, welcome) = hello(addr, "realm").await;
    let id = welcome.split(',').nth(1).unwrap().parse().unwrap();
    router.kill_session("realm", id, "test").unwrap();
    // The session detaches again when its connection ends, which must not make room twice.
    assert_room(addr, 2, "a killed session").await;
    drop(joined);
    assert_room(addr, LIMIT, "the last session left").await;

    // Sessions of a removed realm do not count for a new one with its name.
    let _removed = fill(addr, "realm").await;
    router.remove_realm("realm").unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    assert_room(addr, LIMIT, "the realm was replaced").await;
}

#[tokio::test]
async fn realms_and_in_process_sessions_are_counted_separately() {
    let (router, server) = serve().await;
    let addr = server.local_addr;
    let mut internal = Vec::new();
    for _ in 0..LIMIT + 1 {
        let session = router.connect_internal("realm", "app", "anonymous", Box::new(Codec::Json));
        internal.push(session.await.unwrap());
    }
    let joined = fill(addr, "realm").await;
    assert_eq!(joined.len(), LIMIT);
    assert_eq!(fill(addr, "other").await.len(), LIMIT);

    // A full realm still accepts them, and they make no room by leaving.
    let session = router.connect_internal("realm", "app", "anonymous", Box::new(Codec::Json));
    internal.push(session.await.unwrap());
    for session in internal {
        session.close().await.unwrap();
    }
    assert!(fill(addr, "realm").await.is_empty());
}

#[tokio::test]
async fn a_full_realm_leaves_the_shared_connection_open() {
    let (router, _server) = serve().await;
    let generated = rcgen::generate_simple_self_signed(vec![local().ip().to_string()]).unwrap();
    let certificate = generated.cert.der().clone();
    let key = generated.signing_key.serialize_der();
    let listener = quic::Listener::with_certificate(router.clone(), local(), vec![certificate.to_vec()], key)
        .await
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificate).unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let pool = Client::default().with_tls(tls).into_transport_pool().unwrap();
    let url = format!("quic://{}", listener.local_addr);
    let join = async |realm: &str| Client::default().with_transport_pool(&pool).connect(&url, realm).await;

    let mut sessions = Vec::new();
    for _ in 0..LIMIT {
        sessions.push(join("realm").await.unwrap());
    }
    assert!(join("realm").await.is_err());
    sessions.push(join("other").await.unwrap());
    for session in &sessions {
        works(session).await;
    }
    sessions.remove(0).close().await.unwrap();
    works(&join("realm").await.unwrap()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_sessions_never_exceed_the_limit() {
    let (_router, server) = serve().await;
    let addr = server.local_addr;
    for _ in 0..20 {
        let mut clients = tokio::task::JoinSet::new();
        for _ in 0..12 {
            clients.spawn(async move { hello(addr, "realm").await });
        }
        // Every client keeps its connection until all have a reply.
        let replies = clients.join_all().await;
        let joined = replies.iter().filter(|(_, reply)| reply.starts_with("[2,")).count();
        assert_eq!(joined, LIMIT);
        drop(replies);
        assert_room(addr, LIMIT, "all clients left").await;
    }
}

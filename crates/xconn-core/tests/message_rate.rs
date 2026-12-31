//! Verifies that a network session that sends too many messages is disconnected on its own.

use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use xconn_core::{
    Codec,
    peer::TransportPeer,
    rawsocket::client_handshake,
    router::{RealmConfig, Router},
    server::Server,
};

const BURST: u32 = 5;

/// Refills too slowly to matter during a test.
fn limited() -> Router {
    Router::new().with_message_rate_limit(1, BURST).unwrap()
}

async fn serve(router: Router) -> (Router, Server) {
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    (router, server)
}

async fn join(server: &Server) -> Box<dyn TransportPeer> {
    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let peer = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    let hello = r#"[1,"realm",{"roles":{"publisher":{}}}]"#;
    peer.write(hello.into()).await.unwrap();
    assert!(peer.read().await.unwrap().starts_with(b"[2,"), "not welcomed");
    peer
}

async fn read(peer: &dyn TransportPeer) -> String {
    let data = timeout(Duration::from_secs(5), peer.read()).await.unwrap().unwrap();
    String::from_utf8(data).unwrap()
}

/// Publishes and waits for the acknowledgement, so the router has nothing left to read.
async fn publish(peer: &dyn TransportPeer, id: u32) -> String {
    let publish = format!(r#"[16,{id},{{"acknowledge":true}},"topic"]"#);
    peer.write(publish.into_bytes()).await.unwrap();
    read(peer).await
}

#[test]
fn limits_must_be_positive() {
    assert!(Router::new().with_message_rate_limit(0, 1).is_err());
    assert!(Router::new().with_message_rate_limit(1, 0).is_err());
}

#[tokio::test]
async fn only_the_session_that_exceeds_the_burst_is_disconnected() {
    let (router, server) = serve(limited()).await;
    let other = join(&server).await;
    let peer = join(&server).await;
    for id in 1..=BURST {
        assert!(publish(peer.as_ref(), id).await.starts_with("[17,"));
    }

    // The message is refused before it is parsed, so this is not a protocol violation.
    peer.write(b"not json".to_vec()).await.unwrap();
    let goodbye = read(peer.as_ref()).await;
    assert!(goodbye.starts_with("[6,"), "{goodbye}");
    assert!(goodbye.contains("xconn.close.rate_limit_exceeded"), "{goodbye}");
    let closed = timeout(Duration::from_secs(5), peer.read()).await.unwrap();
    assert!(closed.is_err());

    for id in 1..=BURST {
        assert!(publish(other.as_ref(), id).await.starts_with("[17,"));
    }
    router.close();
}

#[tokio::test]
async fn in_process_sessions_are_exempt() {
    let (router, _server) = serve(limited()).await;
    let session = router
        .connect_internal("realm", "service", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    for _ in 0..BURST * 10 {
        session
            .publish("topic")
            .option("acknowledge", true)
            .send()
            .await
            .unwrap();
    }
    router.close();
}

#[tokio::test]
async fn sessions_are_unlimited_by_default() {
    let (router, server) = serve(Router::new()).await;
    let peer = join(&server).await;
    for id in 1..=2000 {
        assert!(publish(peer.as_ref(), id).await.starts_with("[17,"));
    }
    router.close();
}

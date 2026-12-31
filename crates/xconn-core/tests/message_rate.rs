//! Verifies that a network session that sends too many messages is disconnected on its own.

use std::{sync::Arc, time::Duration};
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
    hello(client_handshake(Box::new(stream), Codec::Json).await.unwrap()).await
}

async fn hello(peer: Box<dyn TransportPeer>) -> Box<dyn TransportPeer> {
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

#[cfg(feature = "quic")]
#[tokio::test]
async fn sessions_on_one_connection_have_their_own_allowance() {
    use xconn_core::{quic, rawsocket::RawSocketPeer, wampproto::transports::rawsocket::MAX_MESSAGE_LENGTH};

    let router = limited();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = quic::Listener::bind(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(server.certificate.clone().into()).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![quic::ALPN.to_vec()];
    let config = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
    let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    let connection = endpoint
        .connect_with(
            quinn::ClientConfig::new(Arc::new(config)),
            server.local_addr,
            "localhost",
        )
        .unwrap()
        .await
        .unwrap();
    // Each stream carries one session. It starts with the stream type and the serializer.
    let join = async || {
        let (mut send, recv) = connection.open_bi().await.unwrap();
        send.write_all(&[0, Codec::Json.id()]).await.unwrap();
        let stream = Box::new(tokio::io::join(recv, send));
        hello(RawSocketPeer::from_stream(
            stream,
            MAX_MESSAGE_LENGTH,
            MAX_MESSAGE_LENGTH,
        ))
        .await
    };
    let other = join().await;
    let peer = join().await;

    for id in 1..=BURST {
        assert!(publish(peer.as_ref(), id).await.starts_with("[17,"));
    }
    let goodbye = publish(peer.as_ref(), BURST + 1).await;
    assert!(goodbye.contains("xconn.close.rate_limit_exceeded"), "{goodbye}");
    let closed = timeout(Duration::from_secs(5), peer.read()).await.unwrap();
    assert!(closed.is_err());

    for id in 1..=BURST {
        assert!(publish(other.as_ref(), id).await.starts_with("[17,"));
    }
    assert!(connection.close_reason().is_none());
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

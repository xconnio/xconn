#![cfg(feature = "async")]
//! Verifies that messages a client sends at once are all handled, in order.

use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use xconn::{
    Codec,
    peer::Peer,
    rawsocket::client_handshake,
    router::{RealmConfig, Router},
    server::Server,
};

async fn publisher() -> (Router, Server, Box<dyn Peer>) {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let client = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    client
        .write(r#"[1,"realm",{"roles":{"publisher":{}}}]"#.into())
        .await
        .unwrap();
    assert!(client.read().await.unwrap().starts_with(b"[2,"), "not welcomed");
    (router, server, client)
}

fn publications(count: i64) -> Vec<Vec<u8>> {
    (1..=count)
        .map(|i| format!(r#"[16,{i},{{"acknowledge":true}},"topic"]"#).into_bytes())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_sent_at_once_are_handled_in_order() {
    let (router, _server, client) = publisher().await;
    client.write_batch(publications(100)).await.unwrap();

    for i in 1..=100 {
        let published = timeout(Duration::from_secs(5), client.read()).await.unwrap().unwrap();
        let expected = format!("[17,{i},");
        assert!(
            published.starts_with(expected.as_bytes()),
            "expected {expected}, got {}",
            String::from_utf8_lossy(&published)
        );
    }
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_before_a_malformed_one_are_still_handled() {
    let (router, _server, client) = publisher().await;
    let mut messages = publications(3);
    messages.push(b"not json".to_vec());
    client.write_batch(messages).await.unwrap();

    for i in 1..=3 {
        let published = timeout(Duration::from_secs(5), client.read()).await.unwrap();
        let published = published.expect("the connection closed before every message was handled");
        assert!(published.starts_with(format!("[17,{i},").as_bytes()));
    }
    let closed = timeout(Duration::from_secs(5), async { while client.read().await.is_ok() {} }).await;
    assert!(closed.is_ok(), "the malformed message didn't end the session");
    router.close();
}

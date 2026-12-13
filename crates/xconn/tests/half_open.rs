#![cfg(feature = "async")]
//! Verifies that keepalive closes connections whose clients vanished, and spares in-process
//! sessions.

use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec,
    client::Client,
    rawsocket::client_handshake,
    router::{RealmConfig, Router},
    server::Server,
};

const PING: Duration = Duration::from_millis(200);

async fn router() -> (Router, Server) {
    let router = Router::new().with_keepalive(PING, PING).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    (router, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_stops_answering_pings_is_disconnected() {
    let (router, server) = router().await;

    // The client registers a procedure, then neither reads nor answers pings, as if it vanished.
    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let silent = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    silent
        .write(r#"[1,"realm",{"roles":{"callee":{}}}]"#.into())
        .await
        .unwrap();
    assert!(silent.read().await.unwrap().starts_with(b"[2,"), "not welcomed");
    silent.write(r#"[64,1,{},"silent.echo"]"#.into()).await.unwrap();
    assert!(silent.read().await.unwrap().starts_with(b"[65,"), "not registered");

    tokio::time::sleep(PING * 5).await;

    // Reading now answers pings, so a connection still open would not end within the timeout.
    let closed = timeout(Duration::from_secs(2), async { while silent.read().await.is_ok() {} })
        .await
        .is_ok();
    assert!(closed, "the router kept the silent client's connection open");

    let caller = Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()))
        .connect(&format!("rs://{}", server.local_addr), "realm")
        .await
        .unwrap();
    let result = caller.call("silent.echo").send().await.unwrap();
    assert_eq!(
        result.error.unwrap().uri,
        "wamp.error.no_such_procedure",
        "the silent client's session was not removed"
    );
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_keeps_sending_is_not_pinged() {
    let (router, server) = router().await;

    // The client never reads, so it cannot answer pings, but its messages show it is alive.
    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let client = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    client
        .write(r#"[1,"realm",{"roles":{"publisher":{}}}]"#.into())
        .await
        .unwrap();
    assert!(client.read().await.unwrap().starts_with(b"[2,"), "not welcomed");
    for i in 1..=40 {
        client
            .write(format!(r#"[16,{i},{{}},"topic"]"#).into_bytes())
            .await
            .unwrap();
        tokio::time::sleep(PING / 4).await;
    }

    client
        .write(r#"[16,99,{"acknowledge":true},"topic"]"#.into())
        .await
        .unwrap();
    let published = timeout(Duration::from_secs(2), client.read()).await;
    assert!(
        matches!(published, Ok(Ok(ref msg)) if msg.starts_with(b"[17,99,")),
        "the router closed a client that kept sending"
    );
    router.close();
}

#[tokio::test]
async fn in_process_sessions_are_not_pinged() {
    let (router, _server) = router().await;
    let session = router
        .connect_internal("realm", "service", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    session
        .register(
            "service.echo",
            |inv| async move { xconn::Result::new(inv.args, inv.kwargs) },
        )
        .send()
        .await
        .unwrap();

    tokio::time::sleep(PING * 5).await;

    let result = session.call("service.echo").arg(1).send().await.unwrap();
    assert!(result.error.is_none(), "the in-process session was closed");

    // `Router::connect` joins over an in-process peer with a full handshake.
    let joined = router
        .connect(
            "realm",
            Box::new(Codec::Json),
            Box::new(AnonymousAuthenticator::default()),
        )
        .await
        .unwrap();
    tokio::time::sleep(PING * 5).await;
    let result = joined.call("service.echo").arg(1).send().await.unwrap();
    assert!(result.error.is_none(), "the session from Router::connect was closed");
    router.close();
}

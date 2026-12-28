#![cfg(any(feature = "quic", feature = "webtransport"))]
use crate::Result as RpcResult;
use crate::{
    router::{RealmConfig, Router},
    *,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn auth() -> Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync> {
    Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
}

#[cfg(feature = "quic")]
#[tokio::test]
async fn quic_sessions_reject_reserved_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use crate::quic::*;
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Listener::bind(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let connection = Connection::connect(server.local_addr, "localhost", server.client_config().unwrap())
            .await
            .unwrap();
        let first = connection
            .open_session("realm", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        // Pause a secondary handshake while another session joins.
        let pending = connection.open_session("realm", Box::new(Codec::Json), auth());
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        let second = connection
            .open_session("realm", Box::new(Codec::Cbor), auth())
            .await
            .unwrap();
        pending.await.unwrap().leave().await.unwrap();
        second
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        assert_eq!(
            first.call("echo").arg(7).send().await.unwrap().args.unwrap(),
            vec![Value::Int(7)]
        );
        let mut raw = connection.open_raw().await.unwrap();
        raw.write_all(&[2]).await.unwrap();
        assert!(raw.read_u8().await.is_err());
        assert!(second.connected());
        first.leave().await.unwrap();
        assert!(second.connected());
        second.leave().await.unwrap();
        connection.close();
        server.close();
        router.close();
    })
    .await
    .unwrap();
}

#[cfg(feature = "webtransport")]
#[tokio::test]
async fn webtransport_sessions_reject_reserved_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use crate::webtransport::*;
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Listener::bind(router.clone(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let connection = Connection::connect(
            &format!("https://{}", server.local_addr),
            server.client_config().unwrap(),
        )
        .await
        .unwrap();
        let first = connection
            .open_session("realm", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        // Pause a secondary handshake while another session joins.
        let pending = connection.open_session("realm", Box::new(Codec::Json), auth());
        tokio::pin!(pending);
        assert!(futures_util::poll!(&mut pending).is_pending());
        let second = connection
            .open_session("realm", Box::new(Codec::Cbor), auth())
            .await
            .unwrap();
        pending.await.unwrap().leave().await.unwrap();
        second
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        assert_eq!(
            first.call("echo").arg(9).send().await.unwrap().args.unwrap(),
            vec![Value::Int(9)]
        );
        let mut raw = connection.open_raw().await.unwrap();
        raw.write_all(&[2]).await.unwrap();
        assert!(raw.read_u8().await.is_err());
        assert!(second.connected());
        first.leave().await.unwrap();
        assert!(second.connected());
        second.leave().await.unwrap();
        connection.close();
        server.close();
        router.close();
    })
    .await
    .unwrap();
}

/// Passes `caller` a stream in a result and sends bytes on it.
#[cfg(feature = "rpc-streams")]
async fn exchange_stream(callee: &Session, caller: &Session, uri: &str) {
    let (reference, mut remote) = callee.offer_stream().await.unwrap();
    callee
        .register(uri, move |_| {
            let reference = reference.clone();
            async move { RpcResult::arg(reference) }
        })
        .send()
        .await
        .unwrap();
    let args = caller.call(uri).send().await.unwrap().args.unwrap();
    let mut local = caller.open_stream_argument(&args[0]).await.unwrap();
    local.write_all(b"ping").await.unwrap();
    let mut data = [0; 4];
    remote.read_exact(&mut data).await.unwrap();
    assert_eq!(&data, b"ping");
}

/// `first` and `second` share a connection but not a realm.
#[cfg(feature = "rpc-streams")]
async fn exercise_shared_connection(machine: Session, first: Session, second: Session, third: Session) {
    exchange_stream(&machine, &second, "one").await;
    exchange_stream(&machine, &second, "two").await;
    exchange_stream(&second, &third, "three").await;
    exchange_stream(&first, &first, "four").await;
    first.leave().await.unwrap();
    exchange_stream(&machine, &second, "five").await;
}

#[cfg(feature = "rpc-streams")]
fn shared_router() -> Router {
    let router = Router::new();
    router.add_realm("account", RealmConfig::default()).unwrap();
    router.add_realm("machine", RealmConfig::default()).unwrap();
    router
}

#[cfg(all(feature = "quic", feature = "rpc-streams"))]
#[tokio::test]
async fn every_quic_session_carries_rpc_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use crate::quic::*;
        let server = Listener::bind(shared_router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let connect = || Connection::connect(server.local_addr, "localhost", server.client_config().unwrap());
        let (other, shared) = (connect().await.unwrap(), connect().await.unwrap());
        let join = |connection: &Connection, realm: &'static str| {
            let connection = connection.clone();
            async move {
                connection
                    .open_session(realm, Box::new(Codec::Json), auth())
                    .await
                    .unwrap()
            }
        };
        let machine = join(&other, "machine").await;
        let first = join(&shared, "account").await;
        let second = join(&shared, "machine").await;
        let third = join(&shared, "machine").await;
        exercise_shared_connection(machine, first, second, third).await;
    })
    .await
    .unwrap();
}

#[cfg(all(feature = "webtransport", feature = "rpc-streams"))]
#[tokio::test]
async fn every_webtransport_session_carries_rpc_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use crate::webtransport::*;
        let server = Listener::bind(shared_router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("https://127.0.0.1:{}", server.local_addr.port());
        let connect = || Connection::connect(&url, server.client_config().unwrap());
        let (other, shared) = (connect().await.unwrap(), connect().await.unwrap());
        let join = |connection: &Connection, realm: &'static str| {
            let connection = connection.clone();
            async move {
                connection
                    .open_session(realm, Box::new(Codec::Json), auth())
                    .await
                    .unwrap()
            }
        };
        let machine = join(&other, "machine").await;
        let first = join(&shared, "account").await;
        let second = join(&shared, "machine").await;
        let third = join(&shared, "machine").await;
        exercise_shared_connection(machine, first, second, third).await;
    })
    .await
    .unwrap();
}

#[cfg(feature = "quic")]
#[tokio::test]
async fn closed_sessions_do_not_retain_retired_quic_connections() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = quic::Listener::bind(router, "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let pool = TransportPool::default();
    let url = format!("quic://{}", server.local_addr);
    let session = Client::default()
        .with_transport_pool(&pool)
        .connect(&url, "realm")
        .await
        .unwrap();
    session.close().await.unwrap();
    session.wait_disconnect().await;
    assert_eq!(server.open_connections(), 1);
    drop(pool);
    tokio::time::timeout(Duration::from_secs(3), async {
        while server.open_connections() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!session.connected());
}

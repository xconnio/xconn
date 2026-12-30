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

/// Quinn alone keeps the port for as long as closed connections drain.
#[cfg(all(feature = "quic", feature = "webtransport"))]
#[tokio::test]
async fn closed_listeners_free_their_ports_and_disconnect_clients() {
    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let local = "127.0.0.1:0".parse().unwrap();
    let quic = quic::Listener::bind(router.clone(), local).await.unwrap();
    let webtransport = webtransport::Listener::bind(router, local).await.unwrap();
    let quic_url = format!("quic://{}", quic.local_addr);
    let webtransport_url = format!("https://{}", webtransport.local_addr);
    let quic_session = Client::default().connect(&quic_url, "realm").await.unwrap();
    let webtransport_session = Client::default().connect(&webtransport_url, "realm").await.unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        let (address, stopped) = (quic.local_addr, quic.stopped());
        drop(quic);
        stopped.await;
        std::net::UdpSocket::bind(address).unwrap();
        quic_session.wait_disconnect().await;

        let (address, stopped) = (webtransport.local_addr, webtransport.stopped());
        drop(webtransport);
        stopped.await;
        std::net::UdpSocket::bind(address).unwrap();
        webtransport_session.wait_disconnect().await;
    })
    .await
    .unwrap();
}

#[cfg(all(feature = "quic", feature = "webtransport"))]
#[tokio::test]
async fn closing_either_shared_listener_frees_the_port() {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let identity = || quic_webtransport::Identity {
        certificates: vec![generated.cert.der().clone()],
        key: rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
    };
    for close_quic in [true, false] {
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let local = "127.0.0.1:0".parse().unwrap();
        let listener =
            quic_webtransport::Listener::bind(router, local, (identity(), vec![]), (identity(), vec![]), None)
                .await
                .unwrap();
        let address = listener.local_addr();
        let url = format!("quic://{address}");
        let session = Client::default().connect(&url, "realm").await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            if close_quic {
                listener.quic.close();
                listener.webtransport.stopped().await;
            } else {
                listener.webtransport.close();
                listener.quic.stopped().await;
            }
            std::net::UdpSocket::bind(address).unwrap();
            session.wait_disconnect().await;
        })
        .await
        .unwrap();
    }
}

/// Holds every login until its channel closes.
#[cfg(all(feature = "quic", feature = "webtransport"))]
struct HeldLogin(std::sync::Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>);

#[cfg(all(feature = "quic", feature = "webtransport"))]
impl wampproto::authenticators::server::ServerAuthenticator for HeldLogin {
    fn methods(&self) -> Vec<String> {
        vec!["anonymous".into()]
    }

    fn authenticate(
        &self,
        _: &wampproto::authenticators::server::AuthRequest,
    ) -> std::result::Result<wampproto::authenticators::server::AuthResponse, wampproto::messages::types::Error> {
        let _ = tokio::task::block_in_place(|| self.0.lock().unwrap().recv());
        Err(wampproto::messages::types::Error::new("login refused"))
    }
}

#[cfg(all(feature = "quic", feature = "webtransport"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_logins_do_not_keep_the_ports_of_closed_listeners() {
    let (release, held) = std::sync::mpsc::channel();
    let (entered, mut logins) = tokio::sync::mpsc::unbounded_channel();
    let held = std::sync::Arc::new(std::sync::Mutex::new(held));
    let router = Router::new();
    let config = RealmConfig {
        authentication: std::sync::Arc::new(move || {
            entered.send(()).unwrap();
            Box::new(HeldLogin(held.clone()))
        }),
        ..Default::default()
    };
    router.add_realm("realm", config).unwrap();
    let local = "127.0.0.1:0".parse().unwrap();
    let quic = quic::Listener::bind(router.clone(), local).await.unwrap();
    let webtransport = webtransport::Listener::bind(router, local).await.unwrap();

    tokio::time::timeout(Duration::from_secs(10), async {
        for url in [
            format!("quic://{}", quic.local_addr),
            format!("https://{}", webtransport.local_addr),
        ] {
            let client = tokio::spawn(async move { Client::default().connect(&url, "realm").await.map(drop) });
            logins.recv().await.unwrap();
            client.abort();
            assert!(client.await.unwrap_err().is_cancelled());
        }
        // Let the server drop the connections, whose state the logins still hold.
        tokio::time::sleep(Duration::from_millis(500)).await;

        quic.close();
        quic.stopped().await;
        std::net::UdpSocket::bind(quic.local_addr).unwrap();
        webtransport.close();
        webtransport.stopped().await;
        std::net::UdpSocket::bind(webtransport.local_addr).unwrap();
    })
    .await
    .expect("a pending login kept a port");
    drop(release);
}

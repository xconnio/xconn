#![cfg(any(feature = "quic", feature = "webtransport"))]
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use xconn::Result as RpcResult;
use xconn::{
    router::{RealmConfig, Router},
    *,
};

fn auth() -> Box<dyn wampproto::authenticators::authenticator::ClientAuthenticator + Send + Sync> {
    Box::new(wampproto::authenticators::anonymous::AnonymousAuthenticator::default())
}

#[cfg(feature = "quic")]
#[tokio::test]
async fn quic_sessions_and_authenticated_raw_stream() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use xconn::quic::*;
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
        raw.write_all(b"raw").await.unwrap();
        let mut received = server.accept_raw().await.unwrap();
        assert_eq!(received.session.id, first.details().id());
        let mut data = [0; 3];
        received.stream.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"raw");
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
async fn webtransport_sessions_and_authenticated_raw_stream() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use xconn::webtransport::*;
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
        raw.write_all(b"raw").await.unwrap();
        let mut received = server.accept_raw().await.unwrap();
        assert_eq!(received.session.id, first.details().id());
        let mut data = [0; 3];
        received.stream.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"raw");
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

#[cfg(feature = "quic")]
#[tokio::test]
async fn quic_full_notification_queue_keeps_accepting_streams() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use xconn::quic::*;
        let router = Router::new();
        router.add_realm("first", RealmConfig::default()).unwrap();
        router.add_realm("second", RealmConfig::default()).unwrap();
        let server = Listener::bind(router, "127.0.0.1:0".parse().unwrap()).await.unwrap();
        server.enable_connection_notifications();

        let mut clients = Vec::new();
        // The listener buffers 64 notifications. Keep the connections alive and
        // leave all notifications queued while opening a second WAMP session.
        for _ in 0..65 {
            let client = Connection::connect(server.local_addr, "localhost", server.client_config().unwrap())
                .await
                .unwrap();
            let session = client
                .open_session("first", Box::new(Codec::Json), auth())
                .await
                .unwrap();
            clients.push((client, session));
        }
        let (client, first) = clients.last().unwrap();
        let second = client
            .open_session("second", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        assert_ne!(first.details().id(), second.details().id());

        let mut saw_last = false;
        for _ in &clients {
            let event = server.accept_connection().await.unwrap();
            saw_last |= event.session.id == first.details().id();
        }
        assert!(saw_last, "the pending notification must still be delivered");
    })
    .await
    .unwrap();
}

#[cfg(all(feature = "quic", feature = "webtransport"))]
#[tokio::test]
async fn quic_and_webtransport_share_a_port_with_their_own_certificates() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use xconn::{
            quic,
            quic_webtransport::{Identity, Listener},
            webtransport,
        };
        let identity = || {
            let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            Identity {
                certificates: vec![generated.cert.der().clone()],
                key: rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
            }
        };
        let router = Router::new();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        let server = Listener::bind(
            router.clone(),
            "127.0.0.1:0".parse().unwrap(),
            (identity(), Vec::new()),
            (identity(), Vec::new()),
            Some("/xconn".into()),
        )
        .await
        .unwrap();
        assert_eq!(server.quic.local_addr, server.webtransport.local_addr);
        assert_ne!(server.quic.certificate, server.webtransport.certificate);

        let native = quic::Connection::connect(server.local_addr(), "localhost", server.quic.client_config().unwrap())
            .await
            .unwrap();
        let callee = native
            .open_session("realm", Box::new(Codec::Cbor), auth())
            .await
            .unwrap();
        callee
            .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
            .send()
            .await
            .unwrap();
        let browser = webtransport::Connection::connect(
            &format!("https://{}/xconn", server.local_addr()),
            server.webtransport.client_config().unwrap(),
        )
        .await
        .unwrap();
        let caller = browser
            .open_session("realm", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        assert_eq!(
            caller.call("echo").arg(7).send().await.unwrap().args.unwrap(),
            vec![Value::Int(7)]
        );

        // A QUIC client is shown the QUIC certificate, so trusting only the WebTransport one fails.
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(
                server.webtransport.certificate.clone(),
            ))
            .unwrap();
        let mut tls =
            rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        tls.alpn_protocols = vec![quic::ALPN.to_vec()];
        let mismatched = quinn::ClientConfig::new(std::sync::Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
        ));
        assert!(
            quic::Connection::connect(server.local_addr(), "localhost", mismatched)
                .await
                .is_err()
        );

        caller.leave().await.unwrap();
        callee.leave().await.unwrap();
        browser.close();
        native.close();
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
        use xconn::quic::*;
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
        use xconn::webtransport::*;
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

#[cfg(all(feature = "quic", feature = "rpc-streams"))]
#[tokio::test]
async fn a_stream_cannot_name_a_session_of_another_connection() {
    tokio::time::timeout(Duration::from_secs(15), async {
        use xconn::quic::*;
        let server = Listener::bind(shared_router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let connect = || Connection::connect(server.local_addr, "localhost", server.client_config().unwrap());
        let (victim, attacker) = (connect().await.unwrap(), connect().await.unwrap());
        let victim = victim
            .open_session("machine", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let _joined = attacker
            .open_session("machine", Box::new(Codec::Json), auth())
            .await
            .unwrap();
        let (reference, mut offered) = victim.offer_stream().await.unwrap();
        let result = reference.clone();
        victim
            .register("stream", move |_| {
                let result = result.clone();
                async move { RpcResult::arg(result) }
            })
            .send()
            .await
            .unwrap();
        victim.call("stream").send().await.unwrap();

        // Even knowing the victim's session ID and the stream's reference.
        let Value::Dict(fields) = &reference else {
            unreachable!()
        };
        let Some(Value::Str(token)) = fields.values().next() else {
            unreachable!()
        };
        let mut forged = vec![0x7f, 0, 0, 1];
        forged.extend(victim.details().id().to_be_bytes());
        forged.extend([0x7f, 0, 0, 0]);
        forged.extend(
            (0..64)
                .step_by(2)
                .map(|i| u8::from_str_radix(&token[i..i + 2], 16).unwrap()),
        );
        let mut stream = attacker.open_raw().await.unwrap();
        stream.write_all(&forged).await.unwrap();
        let _ = stream.read_to_end(&mut Vec::new()).await; // Until the router drops it.

        let mut own = victim.open_stream_argument(&reference).await.unwrap();
        own.write_all(b"own").await.unwrap();
        let mut data = [0; 3];
        offered.read_exact(&mut data).await.unwrap();
        assert_eq!(&data, b"own");
    })
    .await
    .unwrap();
}

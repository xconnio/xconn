//! Verifies that an address that tries to join too often is refused before anything is authenticated.
#![cfg(all(feature = "quic", feature = "webtransport", feature = "yamux"))]

use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use xconn_core::{
    Codec, Error,
    client::Client,
    peer::TransportPeer,
    quic,
    rawsocket::{client_handshake, server_handshake},
    router::{AsyncAuthenticator, RealmConfig, Router},
    server::Server,
    session::Session,
    wampproto::{
        authenticators::{
            anonymous::AnonymousAuthenticator,
            server::{AuthRequest, AuthResponse},
        },
        messages::types::Error as AuthError,
    },
    webtransport,
};

const REFUSED: &str = "io.xconn.error.authentication_rate_limit_exceeded";

/// Refills too slowly to matter during a test.
fn limited(burst: u32) -> Router {
    let router = Router::new().with_authentication_rate_limit(1, burst).unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    router
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// Accepts the ticket "good" and counts how often the router asks it anything.
#[derive(Default)]
struct Counting {
    methods: AtomicUsize,
    authenticated: AtomicUsize,
}

#[async_trait::async_trait]
impl AsyncAuthenticator for Counting {
    fn methods(&self, _: &str, _: &str) -> Vec<String> {
        self.methods.fetch_add(1, Ordering::SeqCst);
        vec!["ticket".into()]
    }

    async fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, AuthError> {
        self.authenticated.fetch_add(1, Ordering::SeqCst);
        match request.ticket.as_deref() {
            Some("good") => Ok(AuthResponse::new(&request.authid, "anonymous")),
            _ => Err(AuthError::new("denied")),
        }
    }
}

/// Connects to `router` as if from `ip`.
async fn connect(router: &Router, ip: &str) -> Box<dyn TransportPeer> {
    let listener = TcpListener::bind(local()).await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (accepted, _) = listener.accept().await.unwrap();
    let (router, ip) = (router.clone(), ip.parse::<IpAddr>().unwrap());
    tokio::spawn(async move {
        let (peer, codec) = server_handshake(Box::new(accepted)).await.unwrap();
        let _ = router.accept_from(peer, Box::new(codec), Some(ip), None).await;
    });
    client_handshake(Box::new(stream), Codec::Json).await.unwrap()
}

async fn ask(peer: &dyn TransportPeer, message: String) -> String {
    peer.write(message.into_bytes()).await.unwrap();
    let reply = timeout(Duration::from_secs(5), peer.read()).await.unwrap().unwrap();
    String::from_utf8(reply).unwrap()
}

/// Sends HELLO on a new connection and returns the reply.
async fn hello(router: &Router, ip: &str, realm: &str, authid: &str) -> (Box<dyn TransportPeer>, String) {
    let peer = connect(router, ip).await;
    let hello = format!(
        r#"[1,"{realm}",{{"roles":{{"caller":{{}}}},"authid":"{authid}","authmethods":["ticket","anonymous"]}}]"#
    );
    let reply = ask(peer.as_ref(), hello).await;
    (peer, reply)
}

async fn login(router: &Router, ip: &str, authid: &str, ticket: &str) -> String {
    let (peer, challenge) = hello(router, ip, "account", authid).await;
    assert!(challenge.starts_with("[4,"), "{challenge}");
    ask(peer.as_ref(), format!(r#"[5,"{ticket}",{{}}]"#)).await
}

#[test]
fn limits_must_be_positive() {
    assert!(Router::new().with_authentication_rate_limit(0, 1).is_err());
    assert!(Router::new().with_authentication_rate_limit(1, 0).is_err());
}

#[tokio::test]
async fn refused_attempts_never_reach_the_authenticator() {
    let router = limited(5);
    let counting = Arc::new(Counting::default());
    router.add_realm("account", RealmConfig::default()).unwrap();
    router.set_async_authenticator("account", counting.clone()).unwrap();
    let ip = "192.0.2.1";

    // Each of these is one attempt, whatever its outcome, authid or realm.
    assert!(login(&router, ip, "alice", "good").await.starts_with("[2,"));
    assert!(login(&router, ip, "bob", "bad").await.starts_with("[3,"));
    let (abandoned, challenge) = hello(&router, ip, "account", "carol").await;
    assert!(challenge.starts_with("[4,"), "{challenge}");
    drop(abandoned);
    assert!(hello(&router, ip, "realm", "dave").await.1.starts_with("[2,"));
    let unknown = hello(&router, ip, "missing", "erin").await.1;
    assert!(unknown.contains("wamp.error.no_such_realm"), "{unknown}");

    let asked = || {
        (
            counting.methods.load(Ordering::SeqCst),
            counting.authenticated.load(Ordering::SeqCst),
        )
    };
    assert_eq!(asked(), (3, 2));
    // The reply is the same whether or not the realm exists.
    for (realm, authid) in [
        ("account", "alice"),
        ("account", "frank"),
        ("realm", ""),
        ("missing", ""),
    ] {
        let refused = hello(&router, ip, realm, authid).await.1;
        assert!(refused.starts_with("[3,") && refused.contains(REFUSED), "{refused}");
    }
    assert_eq!(asked(), (3, 2));

    assert!(login(&router, "192.0.2.2", "alice", "good").await.starts_with("[2,"));
}

#[tokio::test]
async fn simultaneous_attempts_never_exceed_the_burst() {
    let router = limited(5);
    let mut attempts = tokio::task::JoinSet::new();
    for _ in 0..20 {
        let router = router.clone();
        attempts.spawn(async move { hello(&router, "192.0.2.1", "realm", "").await.1 });
    }
    let replies = attempts.join_all().await;
    assert_eq!(replies.iter().filter(|reply| reply.starts_with("[2,")).count(), 5);
    assert_eq!(replies.iter().filter(|reply| reply.contains(REFUSED)).count(), 15);
}

fn client() -> Client {
    Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()))
}

async fn join(client: Client, url: &str) -> Result<Session, Error> {
    timeout(Duration::from_secs(5), client.connect(url, "realm"))
        .await
        .expect("the join was neither accepted nor refused")
}

/// The allowance covers one join. Another is refused, and the first session stays usable.
async fn assert_limited(url: &str, client: impl Fn() -> Client) {
    let session = join(client(), url).await.unwrap();
    let Err(error) = join(client(), url).await else {
        panic!("the join was not refused");
    };
    assert!(error.to_string().contains(REFUSED), "refused for another reason");
    let published = session.publish("topic").option("acknowledge", true).send().await;
    assert!(published.unwrap().unwrap().error.is_none());
}

#[tokio::test]
async fn every_network_transport_is_limited() {
    let server = Server::rawsocket(limited(1), local()).await.unwrap();
    assert_limited(&format!("rs://{}", server.local_addr), client).await;
    let server = Server::websocket(limited(1), local()).await.unwrap();
    assert_limited(&format!("ws://{}/ws", server.local_addr), client).await;
    let server = Server::yamux(limited(1), local()).await.unwrap();
    assert_limited(&format!("yamux://{}", server.local_addr), client).await;

    let generated = rcgen::generate_simple_self_signed(vec![local().ip().to_string()]).unwrap();
    let certificate = generated.cert.der().clone();
    let key = generated.signing_key.serialize_der();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificate.clone()).unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();

    let server = quic::Listener::with_certificate(limited(1), local(), vec![certificate.to_vec()], key.clone())
        .await
        .unwrap();
    // Both sessions share one connection.
    let pool = client().with_tls(tls.clone()).into_transport_pool().unwrap();
    assert_limited(&format!("quic://{}", server.local_addr), || {
        client().with_transport_pool(&pool)
    })
    .await;
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(key).into();
    let server = webtransport::Listener::with_certificate(limited(1), local(), vec![certificate], key, None)
        .await
        .unwrap();
    assert_limited(&format!("https://{}", server.local_addr), || {
        client().with_tls(tls.clone())
    })
    .await;
}

#[tokio::test]
async fn sessions_without_an_address_are_exempt() {
    let router = limited(1);
    for _ in 0..3 {
        let auth = Box::new(AnonymousAuthenticator::default());
        router.connect("realm", Box::new(Codec::Json), auth).await.unwrap();
        router
            .connect_internal("realm", "app", "anonymous", Box::new(Codec::Json))
            .await
            .unwrap();
    }
    #[cfg(unix)]
    {
        let path = std::env::temp_dir().join(format!("xconn-authentication-rate-{}.sock", std::process::id()));
        let _server = xconn_core::server::UnixServer::listen(router, path.to_str().unwrap(), false)
            .await
            .unwrap();
        for _ in 0..3 {
            join(client(), &format!("unix+rs://{}", path.display())).await.unwrap();
        }
    }
}

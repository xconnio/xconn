//! `Client::connect` with `quic://`, `https://` and `xconn://` URLs.
#![cfg(all(feature = "quic", feature = "yamux", feature = "webtransport"))]
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use xconn_core::{
    Result as RpcResult,
    router::{RealmConfig, Router},
    server::Server,
    *,
};

fn router() -> Router {
    let router = Router::new();
    router.add_realm("realm1", RealmConfig::default()).unwrap();
    router
}

/// The session alone keeps its connection open: register and call through it.
async fn call_self(session: &Session) {
    session
        .register("com.example.echo", |invocation| async move {
            RpcResult::arg(invocation.arg_str_or(0, "").to_owned())
        })
        .send()
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let result = session.call("com.example.echo").arg("hello").send().await.unwrap();
    assert_eq!(result.arg_str_or(0, ""), "hello");
}

#[tokio::test]
async fn a_fingerprint_overrides_loopback_trust() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let authenticated = Arc::new(AtomicBool::new(false));
    let observed = authenticated.clone();
    let mut config = RealmConfig::default();
    let authenticate = config.authentication;
    config.authentication = Arc::new(move || {
        observed.store(true, Ordering::SeqCst);
        authenticate()
    });
    let router = Router::new();
    router.add_realm("realm1", config).unwrap();
    let server = quic::Listener::bind(router, "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let url = format!("quic://{}", server.local_addr);
    let pinned = |pin| Client::default().with_certificate_fingerprint(pin).unwrap();
    let wrong = pinned([0; 32]).connect(&url, "realm1").await;
    assert!(wrong.err().unwrap().message.contains("fingerprint mismatch"));
    assert!(!authenticated.load(Ordering::SeqCst));
    let pin = Sha256::digest(&server.certificate).into();
    let session = pinned(pin).connect(&url, "realm1").await.unwrap();
    assert!(authenticated.load(Ordering::SeqCst));
    session.leave().await.unwrap();
    assert!(
        pinned(pin)
            .with_root_certificates([server.certificate.to_vec()])
            .is_err()
    );
    let roots = Client::default()
        .with_root_certificates([server.certificate.to_vec()])
        .unwrap();
    assert!(roots.with_certificate_fingerprint(pin).is_err());
    let plaintext = pinned(pin).connect("yamux://localhost:1", "realm1").await;
    assert!(plaintext.err().unwrap().message.contains("secure"));
}

#[tokio::test]
async fn quic_url_trusts_a_self_signed_loopback_router() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("quic://127.0.0.1:{}", server.local_addr.port());
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        call_self(&session).await;
        session.leave().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn https_url_connects_over_webtransport() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = webtransport::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let url = format!("https://localhost:{}", server.local_addr.port());
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        call_self(&session).await;
        session.leave().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xconn_url_uses_quic_without_touching_tcp() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let tcp = tokio::net::TcpListener::bind(server.local_addr).await.unwrap();
        let url = format!("xconn://127.0.0.1:{}", server.local_addr.port());
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        assert_eq!(session.transport(), Some("quic"));
        call_self(&session).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), tcp.accept())
                .await
                .is_err(),
            "QUIC connected, so TCP should not have been tried"
        );
        session.leave().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xconn_url_falls_back_to_yamux_when_udp_gets_no_answer() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = Server::yamux(router(), "127.0.0.1:0".parse().unwrap()).await.unwrap();
        // Hold the UDP port so QUIC packets go unanswered, as on a network that drops UDP.
        let _silent = std::net::UdpSocket::bind(server.local_addr).unwrap();
        let url = format!("xconn://localhost:{}", server.local_addr.port());
        let started = Instant::now();
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        assert_eq!(session.transport(), Some("yamux"));
        assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
        call_self(&session).await;

        #[cfg(feature = "rpc-streams")]
        {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (reference, mut remote) = session.offer_stream().await.unwrap();
            session
                .register("com.example.stream", move |_| {
                    let reference = reference.clone();
                    async move { RpcResult::arg(reference) }
                })
                .send()
                .await
                .unwrap();
            let args = session.call("com.example.stream").send().await.unwrap().args.unwrap();
            let mut local = session.open_stream_argument(&args[0]).await.unwrap();
            local.write_all(b"ping").await.unwrap();
            let mut data = [0; 4];
            remote.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"ping");
        }

        session.leave().await.unwrap();
        server.close();
    })
    .await
    .unwrap();
}

fn empty_roots() -> rustls::ClientConfig {
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth()
}

#[tokio::test]
async fn explicit_trust_settings_are_never_silently_ignored() {
    for url in [
        "ws://localhost",
        "rs://localhost",
        "yamux://localhost",
        "unix:///tmp/xconn",
    ] {
        let error = Client::default()
            .with_tls(empty_roots())
            .connect(url, "realm1")
            .await
            .unwrap_err();
        assert!(error.message.contains("secure router URL"), "{error}");
    }
    let url = "https://localhost";
    let hashes = || Client::default().with_certificate_hashes([[0; 32]]);
    let error = Client::default()
        .with_certificate_hashes([])
        .connect(url, "realm1")
        .await
        .unwrap_err();
    assert!(error.message.contains("at least one"), "{error}");
    let error = hashes()
        .with_tls(empty_roots())
        .connect(url, "realm1")
        .await
        .unwrap_err();
    assert!(error.message.contains("either"), "{error}");
    let error = hashes().connect("xconn://localhost", "realm1").await.unwrap_err();
    assert!(error.message.contains("https://"), "{error}");
    for uri in ["https://user@localhost", "https://localhost/#fragment"] {
        let error = hashes().connect(uri, "realm1").await.unwrap_err();
        assert!(error.message.contains("userinfo or fragment"), "{error}");
    }
}

#[tokio::test]
async fn explicit_tls_disables_plaintext_loopback_fallback() {
    let server = Server::yamux(router(), "127.0.0.1:0".parse().unwrap()).await.unwrap();
    let url = format!("xconn://{}", server.local_addr);
    let result = Client::default().with_tls(empty_roots()).connect(&url, "realm1").await;
    let error = result.unwrap_err();
    assert!(error.message.contains("yamux on TCP failed"), "{error}");
}

#[tokio::test]
async fn xconn_url_falls_back_to_tls_yamux_on_a_loopback_router_with_a_certificate() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let pin = Sha256::digest(generated.cert.der()).into();
        let root = generated.cert.der().to_vec();
        let tls =
            rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![generated.cert.der().clone()],
                    rustls::pki_types::PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der()).into(),
                )
                .unwrap();
        let server = Server::yamux_tls(router(), "127.0.0.1:0".parse().unwrap(), std::sync::Arc::new(tls))
            .await
            .unwrap();
        let _silent = std::net::UdpSocket::bind(server.local_addr).unwrap();
        let url = format!("xconn://localhost:{}", server.local_addr.port());
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        call_self(&session).await;
        session.leave().await.unwrap();
        let pinned = |pin| Client::default().with_certificate_fingerprint(pin).unwrap();
        let session = pinned(pin).connect(&url, "realm1").await.unwrap();
        assert_eq!(session.transport(), Some("yamux"));
        session.leave().await.unwrap();
        let wrong = pinned([0; 32]).connect(&url, "realm1").await;
        assert!(wrong.err().unwrap().message.contains("fingerprint mismatch"));

        // This certificate is valid for localhost but not the loopback IP.
        let roots = || Client::default().with_root_certificates([root.clone()]).unwrap();
        let session = roots().connect(&url, "realm1").await.unwrap();
        session.leave().await.unwrap();
        let ip = format!("yamuxs://{}", server.local_addr);
        assert!(roots().connect(&ip, "realm1").await.is_err());
        server.close();
    })
    .await
    .unwrap();
}

/// QUIC that answers late, through a relay that holds each datagram for `delay`.
async fn slow_udp_relay(target: std::net::SocketAddr, delay: Duration) -> std::net::SocketAddr {
    let socket = std::sync::Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let upstream = std::sync::Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        upstream.connect(target).await.unwrap();
        let client = std::sync::Arc::new(std::sync::Mutex::new(None));
        let (downstream, back) = (socket.clone(), client.clone());
        let reader = upstream.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; 65536];
            while let Ok(size) = reader.recv(&mut buffer).await {
                let peer = *back.lock().unwrap();
                if let Some(peer) = peer {
                    let _ = downstream.send_to(&buffer[..size], peer).await;
                }
            }
        });
        let mut buffer = vec![0; 65536];
        while let Ok((size, peer)) = socket.recv_from(&mut buffer).await {
            *client.lock().unwrap() = Some(peer);
            let (upstream, data) = (upstream.clone(), buffer[..size].to_vec());
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = upstream.send(&data).await;
            });
        }
    });
    address
}

#[tokio::test]
async fn xconn_url_keeps_slow_quic_when_tcp_is_not_yamux() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let quic = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let relay = slow_udp_relay(quic.local_addr, Duration::from_millis(500)).await;
        // TCP at the same port accepts and hangs up, as a router without yamux there might.
        let tcp = tokio::net::TcpListener::bind(relay).await.unwrap();
        tokio::spawn(async move {
            while let Ok((stream, _)) = tcp.accept().await {
                drop(stream);
            }
        });
        let url = format!("xconn://127.0.0.1:{}", relay.port());
        let session = Client::default().connect(&url, "realm1").await.unwrap();
        call_self(&session).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xconn_url_reports_both_transports_soon_when_nothing_listens() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let started = Instant::now();
        let error = Client::default()
            .connect(&format!("xconn://127.0.0.1:{port}"), "realm1")
            .await
            .err()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
        assert!(error.to_string().contains("QUIC on UDP failed"), "{error}");
        assert!(error.to_string().contains("yamux on TCP failed"), "{error}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn xconn_url_rejects_a_path() {
    let error = Client::default()
        .connect("xconn://localhost:8080/ws", "realm1")
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("has no path"), "{error}");
}

#[tokio::test]
async fn an_address_without_a_scheme_is_an_xconn_url() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let server = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        for address in [
            format!("127.0.0.1:{}", server.local_addr.port()),
            format!("localhost:{}", server.local_addr.port()),
        ] {
            let session = Client::default().connect(&address, "realm1").await.unwrap();
            call_self(&session).await;
            session.leave().await.unwrap();
        }
        let ipv6 = quic::Listener::bind(router(), "[::1]:0".parse().unwrap()).await;
        if let Ok(ipv6) = ipv6 {
            let address = format!("[::1]:{}", ipv6.local_addr.port());
            let session = Client::default().connect(&address, "realm1").await.unwrap();
            call_self(&session).await;
        }
        let error = Client::default().connect("::1:8080", "realm1").await.err().unwrap();
        assert!(error.to_string().contains("in brackets"), "{error}");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_url_sessions_outlast_the_quic_idle_timeout() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let quic = quic::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let web = webtransport::Listener::bind(router(), "127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let client = |url: String| async move { Client::default().connect(&url, "realm1").await.unwrap() };
        let over_quic = client(format!("xconn://127.0.0.1:{}", quic.local_addr.port())).await;
        let over_webtransport = client(format!("https://localhost:{}", web.local_addr.port())).await;
        // QUIC closes a connection after 30 seconds without packets.
        tokio::time::sleep(Duration::from_secs(35)).await;
        call_self(&over_quic).await;
        call_self(&over_webtransport).await;
    })
    .await
    .unwrap();
}

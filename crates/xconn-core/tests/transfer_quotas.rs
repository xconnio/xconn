//! Daily and monthly transfer quotas of users and realms, as clients see them.
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use xconn_core::{
    Codec,
    peer::TransportPeer,
    rawsocket::client_handshake,
    router::{RealmConfig, Router, TransferQuota},
    server::Server,
    wampproto::{
        authenticators::server::{AuthRequest, AuthResponse, ServerAuthenticator},
        messages::types::Error as AuthenticationError,
    },
};

const PUBLISH: &str = r#"[16,1,{"acknowledge":true},"topic"]"#;
const SIZE: u64 = PUBLISH.len() as u64;
const EXCEEDED: &str = "io.xconn.error.quota_exceeded";

/// Accepts every ticket. The ticket names the account, unless it is empty.
struct Tickets;

impl ServerAuthenticator for Tickets {
    fn methods(&self) -> Vec<String> {
        vec!["ticket".into()]
    }

    fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, AuthenticationError> {
        let mut response = AuthResponse::new(&request.authid, "anonymous");
        response.account = request.ticket.clone().filter(|ticket| !ticket.is_empty());
        Ok(response)
    }
}

fn daily(bytes: u64) -> TransferQuota {
    TransferQuota {
        daily: Some(bytes),
        monthly: None,
    }
}

async fn serve(user: TransferQuota, realm: TransferQuota) -> (Router, Server) {
    let router = Router::new().with_transfer_quotas(user, realm).unwrap();
    for realm in ["realm", "other", "io.xconn.mgmt"] {
        let config = RealmConfig {
            authentication: Arc::new(|| Box::new(Tickets)),
            ..Default::default()
        };
        router.add_realm(realm, config).unwrap();
    }
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap());
    let server = server.await.unwrap();
    (router, server)
}

struct Client(Box<dyn TransportPeer>);

impl Client {
    async fn join(server: &Server, realm: &str, authid: &str, account: &str) -> Self {
        let stream = TcpStream::connect(server.local_addr).await.unwrap();
        let client = Self(client_handshake(Box::new(stream), Codec::Json).await.unwrap());
        let roles = r#"{"caller":{"features":{"progressive_call_invocations":true,"call_canceling":true}},"callee":{"features":{"progressive_call_invocations":true,"progressive_call_results":true,"call_canceling":true}},"publisher":{},"subscriber":{}}"#;
        let hello = format!(r#"[1,"{realm}",{{"roles":{roles},"authid":"{authid}","authmethods":["ticket"]}}]"#);
        client.send(&hello).await;
        client.expect("[4,").await;
        client.send(&format!(r#"[5,"{account}",{{}}]"#)).await;
        client.expect("[2,").await;
        client
    }

    async fn user(server: &Server, realm: &str, authid: &str) -> Self {
        Self::join(server, realm, authid, "").await
    }

    async fn send(&self, json: &str) {
        self.0.write(json.as_bytes().to_vec()).await.unwrap();
    }

    async fn expect(&self, start: &str) -> String {
        let data = timeout(Duration::from_secs(5), self.0.read()).await.unwrap().unwrap();
        let message = String::from_utf8(data).unwrap();
        assert!(message.starts_with(start), "{message} instead of {start}");
        message
    }

    /// Publishes `PUBLISH`, and returns whether it was accepted.
    async fn publish(&self) -> bool {
        self.send(PUBLISH).await;
        let reply = self.expect("[").await;
        assert!(reply.starts_with("[17,1,") || reply.contains(EXCEEDED), "{reply}");
        reply.starts_with("[17,")
    }

    /// Checks that nothing else was sent to this client.
    async fn expect_nothing(&self) {
        self.send(r#"[34,99,99]"#).await;
        self.expect("[8,34,99,").await;
    }

    /// Registers `procedure` or subscribes to it.
    async fn add(&self, json: &str) {
        self.send(json).await;
        let reply = self.expect("[").await;
        assert!(reply.starts_with("[33,") || reply.starts_with("[65,"), "{reply}");
    }
}

fn request(message: &str) -> i64 {
    message.split(',').nth(1).unwrap().parse().unwrap()
}

#[test]
fn quotas_must_be_positive() {
    let none = TransferQuota::default();
    assert!(Router::new().with_transfer_quotas(daily(0), none).is_err());
    assert!(Router::new().with_transfer_quotas(none, daily(0)).is_err());
    assert!(Router::new().with_transfer_quotas(daily(1), none).is_ok());
}

#[tokio::test]
async fn a_user_gets_exactly_its_quota() {
    let (_, server) = serve(daily(3 * SIZE + 1), TransferQuota::default()).await;
    let alice = Client::user(&server, "realm", "alice").await;
    for _ in 0..3 {
        assert!(alice.publish().await);
    }
    alice.send(PUBLISH).await;
    let error = alice.expect(&format!(r#"[8,16,1,{{}},"{EXCEEDED}","#)).await;
    for field in [
        r#""scope":"user""#,
        r#""period":"daily""#,
        r#""executed":false"#,
        r#""resets_at":"#,
    ] {
        assert!(error.contains(field), "{error}");
    }
    // Another session of the same user gets nothing more, and other users are not affected.
    assert!(!Client::user(&server, "realm", "alice").await.publish().await);
    assert!(Client::user(&server, "other", "alice").await.publish().await);
    assert!(Client::user(&server, "realm", "bob").await.publish().await);
}

#[tokio::test]
async fn an_account_has_one_quota_in_all_realms() {
    let (_, server) = serve(daily(2 * SIZE), TransferQuota::default()).await;
    assert!(Client::join(&server, "realm", "alice", "1").await.publish().await);
    assert!(Client::join(&server, "other", "laptop", "1").await.publish().await);
    assert!(!Client::join(&server, "realm", "alice", "1").await.publish().await);
    assert!(Client::join(&server, "realm", "alice", "2").await.publish().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_share_the_quota_of_a_realm() {
    let (_, server) = serve(daily(20 * SIZE), daily(50 * SIZE)).await;
    let server = Arc::new(server);
    let mut users = tokio::task::JoinSet::new();
    for user in 0..10 {
        let server = server.clone();
        users.spawn(async move {
            let client = Client::user(&server, "realm", &format!("user-{user}")).await;
            let mut accepted = 0;
            for _ in 0..30 {
                accepted += u64::from(client.publish().await);
            }
            assert!(accepted <= 20);
            accepted
        });
    }
    assert_eq!(users.join_all().await.iter().sum::<u64>(), 50);
    assert!(Client::user(&server, "other", "user-0").await.publish().await);
}

#[tokio::test]
async fn a_reply_that_does_not_fit_becomes_an_error() {
    let (_, server) = serve(daily(1000), TransferQuota::default()).await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    // Answering other users costs the callee nothing.
    for (id, size, fits) in [(1, 2000, false), (2, 500, true), (3, 500, false), (4, 100, true)] {
        caller.send(&format!(r#"[48,{id},{{}},"data"]"#)).await;
        let invocation = request(&callee.expect("[68,").await);
        let payload = "x".repeat(size);
        callee.send(&format!(r#"[70,{invocation},{{}},["{payload}"]]"#)).await;
        if fits {
            caller.expect(&format!("[50,{id},")).await;
        } else {
            let error = caller.expect(&format!(r#"[8,48,{id},{{}},"{EXCEEDED}","#)).await;
            assert!(error.contains(r#""executed":true"#), "{error}");
        }
    }
    callee.expect_nothing().await;
}

#[tokio::test]
async fn a_quota_ends_a_call_with_progressive_results_once() {
    let (_, server) = serve(daily(1000), TransferQuota::default()).await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    caller.send(r#"[48,1,{"receive_progress":true},"data"]"#).await;
    let invocation = request(&callee.expect("[68,").await);
    let payload = "x".repeat(250);
    for _ in 0..5 {
        callee
            .send(&format!(r#"[70,{invocation},{{"progress":true}},["{payload}"]]"#))
            .await;
    }
    for _ in 0..3 {
        caller.expect("[50,1,").await;
    }
    caller.expect(&format!(r#"[8,48,1,{{}},"{EXCEEDED}","#)).await;
    callee.expect(&format!("[69,{invocation},")).await;
    caller.expect_nothing().await;
    // The next call is not mistaken for the one that ended.
    caller.send(r#"[48,2,{},"missing"]"#).await;
    caller.expect("[8,48,2,").await;
}

#[tokio::test]
async fn a_quota_ends_a_call_with_progressive_input_once() {
    let (_, server) = serve(daily(1000), TransferQuota::default()).await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    caller.send(r#"[48,1,{"progress":true},"data",["first"]]"#).await;
    let invocation = request(&callee.expect("[68,").await);
    let payload = "x".repeat(1000);
    caller
        .send(&format!(r#"[48,1,{{"progress":true}},"data",["{payload}"]]"#))
        .await;
    let error = caller.expect(&format!(r#"[8,48,1,{{}},"{EXCEEDED}","#)).await;
    assert!(error.contains(r#""executed":true"#), "{error}");
    callee.expect(&format!("[69,{invocation},")).await;
    caller.expect_nothing().await;
}

#[tokio::test]
async fn the_rest_of_a_refused_call_does_not_run() {
    let (_, server) = serve(daily(1000), TransferQuota::default()).await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    let payload = "x".repeat(1000);
    let large = format!(r#"[48,1,{{"progress":true}},"data",["{payload}"]]"#);
    for message in [&large, &large, r#"[48,1,{},"data",["last"]]"#] {
        caller.send(message).await;
    }
    let error = caller.expect(&format!(r#"[8,48,1,{{}},"{EXCEEDED}","#)).await;
    assert!(error.contains(r#""executed":false"#), "{error}");
    callee.expect_nothing().await;
    caller.expect_nothing().await;
    // The next call runs.
    caller.send(r#"[48,2,{},"data",["next"]]"#).await;
    assert!(callee.expect("[68,").await.contains("next"));
}

#[tokio::test]
async fn input_refused_twice_ends_its_call_once() {
    let (_, server) = serve(daily(1000), TransferQuota::default()).await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    let payload = "x".repeat(1000);
    let large = format!(r#"[48,1,{{"progress":true}},"data",["{payload}"]]"#);
    for user in 0..10 {
        let caller = Client::user(&server, "realm", &user.to_string()).await;
        for message in [r#"[48,1,{"progress":true},"data",["first"]]"#, &large, &large] {
            caller.send(message).await;
        }
        caller.expect(&format!(r#"[8,48,1,{{}},"{EXCEEDED}","#)).await;
        caller.send(r#"[48,2,{},"missing"]"#).await;
        caller.expect("[8,48,2,").await;
    }
}

#[tokio::test]
async fn a_result_queued_after_a_refused_one_is_not_sent() {
    let (router, server) = serve(daily(1000), TransferQuota::default()).await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::user(&server, "realm", "callee").await;
    callee.add(r#"[64,1,{},"data"]"#).await;
    caller.add(r#"[64,1,{},"sink"]"#).await;
    caller.send(r#"[48,2,{"receive_progress":true},"data"]"#).await;
    let invocation = request(&callee.expect("[68,").await);

    // The caller does not read these, so both results have to wait.
    let session = router.connect_internal("realm", "local", "trusted", Box::new(Codec::Json));
    let session = session.await.unwrap();
    let chunk = "x".repeat(512 * 1024);
    for _ in 0..20 {
        let (session, chunk) = (session.clone(), chunk.clone());
        tokio::spawn(async move { session.call("sink").arg(chunk).send().await });
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let payload = "x".repeat(1000);
    callee
        .send(&format!(r#"[70,{invocation},{{"progress":true}},["{payload}"]]"#))
        .await;
    callee.send(&format!("[70,{invocation},{{}}]")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    for _ in 0..20 {
        caller.expect("[68,").await;
    }
    caller.expect(&format!(r#"[8,48,2,{{}},"{EXCEEDED}","#)).await;
    caller.expect_nothing().await;
}

#[tokio::test]
async fn an_exhausted_subscriber_misses_events_but_can_still_signal() {
    let (_, server) = serve(daily(300), TransferQuota::default()).await;
    let subscriber = Client::user(&server, "realm", "subscriber").await;
    subscriber.add(r#"[32,1,{},"topic"]"#).await;
    subscriber.add(r#"[32,2,{},"io.xconn.peer.laptop.candidates"]"#).await;
    let publish = async |user: &str, topic: &str, size| {
        let publisher = Client::user(&server, "realm", user).await;
        let payload = "x".repeat(size);
        publisher.send(&format!(r#"[16,1,{{}},"{topic}",["{payload}"]]"#)).await;
        publisher.expect_nothing().await;
    };
    publish("one", "topic", 200).await;
    subscriber.expect("[36,").await;
    publish("two", "topic", 200).await;
    subscriber.expect_nothing().await;
    // Nobody else's publication is accepted beyond its quota either.
    publish("three", "topic", 400).await;
    subscriber.expect_nothing().await;

    publish("four", "io.xconn.peer.laptop.candidates", 10_000).await;
    subscriber.expect("[36,").await;
    let large = "x".repeat(16 * 1024);
    subscriber
        .send(&format!(r#"[48,3,{{}},"io.xconn.peer.laptop.offer",["{large}"]]"#))
        .await;
    subscriber.expect(&format!(r#"[8,48,3,{{}},"{EXCEEDED}","#)).await;
    subscriber.send(r#"[48,4,{},"io.xconn.peer.laptop.offer"]"#).await;
    subscriber.expect(r#"[8,48,4,{},"wamp.error.no_such_procedure""#).await;
}

#[tokio::test]
async fn management_and_in_process_sessions_have_no_quota() {
    let (router, server) = serve(daily(1), daily(1)).await;
    assert!(Client::user(&server, "io.xconn.mgmt", "admin").await.publish().await);
    let service = router.connect_internal("realm", "service", "anonymous", Box::new(Codec::Json));
    let service = service.await.unwrap();
    let published = service
        .publish("topic")
        .arg("data")
        .option("acknowledge", true)
        .send()
        .await;
    assert!(published.is_ok());
    assert!(!Client::user(&server, "realm", "user").await.publish().await);
}

#[cfg(all(feature = "rpc-streams", feature = "quic", feature = "yamux"))]
#[tokio::test]
async fn a_stream_passes_what_fits_and_is_cut_off() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use xconn_core::{Result as RpcResult, client::Client, quic::Listener};
    const QUOTA: u64 = 1_000_000;

    for (from, to) in [
        ("quic", "quic"),
        ("quic", "yamux"),
        ("yamux", "quic"),
        ("yamux", "yamux"),
    ] {
        let router = Router::new()
            .with_transfer_quotas(daily(QUOTA), daily(3 * QUOTA))
            .unwrap();
        router.add_realm("realm", RealmConfig::default()).unwrap();
        // All anonymous sessions of a realm are one user.
        let addr = "127.0.0.1:0".parse().unwrap();
        let quic = Listener::bind(router.clone(), addr).await.unwrap();
        let yamux = Server::yamux(router.clone(), addr).await.unwrap();
        let url = |transport| match transport {
            "quic" => format!("quic://{}", quic.local_addr),
            _ => format!("yamux://{}", yamux.local_addr),
        };
        let caller = Client::default().connect(&url(from), "realm").await.unwrap();
        let callee = Client::default().connect(&url(to), "realm").await.unwrap();
        let (sender, mut lengths) = tokio::sync::mpsc::unbounded_channel();
        let registered = callee.register_context("upload", Default::default(), move |inv| {
            let sender = sender.clone();
            async move {
                let mut stream = inv.arg_stream(0).await.unwrap();
                let (mut total, mut buffer) = (0, vec![0; 65_536]);
                while let Ok(size @ 1..) = stream.read(&mut buffer).await {
                    total += size as u64;
                }
                sender.send(total).unwrap();
                RpcResult::arg(true)
            }
        });
        assert!(registered.await.unwrap().error.is_none());

        let (reference, mut stream) = caller.offer_stream().await.unwrap();
        let upload = async { while stream.write_all(&[7; 4096]).await.is_ok() {} };
        let call = caller.call("upload").arg(reference).send();
        let (result, ()) = timeout(Duration::from_secs(10), async { tokio::join!(call, upload) })
            .await
            .unwrap();
        // The caller learns that the transfer is incomplete, even where the callee cannot tell.
        assert_eq!(result.unwrap().error.unwrap().uri, EXCEEDED, "{from} to {to}");
        let received = lengths.recv().await.unwrap();
        assert!(received <= QUOTA, "{from} to {to}: {received}");
        assert!(received > 0, "{from} to {to}");
        let sent = router.traffic().unwrap().total.backend.sent;
        // The router drops what it has buffered for a slow callee. It also sends an INVOCATION.
        assert!((QUOTA - 9000..QUOTA + 200).contains(&sent), "{from} to {to}: {sent}");
    }
}

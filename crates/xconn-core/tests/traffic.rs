//! Compares the traffic a router counts with the bytes its clients send and receive.
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};
use xconn_core::{
    Codec, Error, Result as RpcResult, Serializer, Value,
    peer::TransportPeer,
    rawsocket::client_handshake,
    router::{RealmConfig, Router, Traffic, TrafficBytes, TrafficSnapshot, TrafficUser},
    server::Server,
    wampproto::{
        authenticators::server::{AuthRequest, AuthResponse, ServerAuthenticator},
        messages::types::Error as AuthenticationError,
    },
};

/// Accepts every ticket. The ticket names the account, unless it is empty.
struct Tickets;

impl ServerAuthenticator for Tickets {
    fn methods(&self) -> Vec<String> {
        vec!["anonymous".into(), "ticket".into()]
    }

    fn authenticate(&self, request: &AuthRequest) -> Result<AuthResponse, AuthenticationError> {
        let mut response = AuthResponse::new(&request.authid, "anonymous");
        response.account = request.ticket.clone().filter(|ticket| !ticket.is_empty());
        Ok(response)
    }
}

async fn serve() -> (Router, Server) {
    serve_on(Router::new()).await
}

async fn serve_on(router: Router) -> (Router, Server) {
    let router = router.with_traffic_accounting();
    for realm in ["realm", "other"] {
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

/// A client that counts its own bytes.
struct Client {
    peer: Box<dyn TransportPeer>,
    codec: Codec,
}

impl Client {
    async fn join(server: &Server, codec: Codec, realm: &str, authid: &str, ticket: Option<&str>) -> Self {
        let stream = TcpStream::connect(server.local_addr).await.unwrap();
        let peer = client_handshake(Box::new(stream), codec).await.unwrap();
        let client = Self { peer, codec };
        let method = ticket.map_or("anonymous", |_| "ticket");
        let roles = r#"{"caller":{},"callee":{},"publisher":{},"subscriber":{}}"#;
        let hello = format!(r#"[1,"{realm}",{{"roles":{roles},"authid":"{authid}","authmethods":["{method}"]}}]"#);
        client.send(&hello).await;
        if let Some(ticket) = ticket {
            assert!(client.read().await.0.starts_with("[4,"));
            // A client cannot name its account itself.
            client.send(&format!(r#"[5,"{ticket}",{{"account":"mallory"}}]"#)).await;
        }
        let (welcome, _) = client.read().await;
        assert!(welcome.starts_with("[2,") && !welcome.contains("account"), "{welcome}");
        client
    }

    /// Joins `realm` as a user without an account.
    async fn user(server: &Server, realm: &str, authid: &str) -> Self {
        Self::join(server, Codec::Json, realm, authid, Some("")).await
    }

    /// Sends a message given as JSON and returns its encoded size.
    async fn send(&self, json: &str) -> u64 {
        let message = Codec::Json.deserialize(json.as_bytes().to_vec()).unwrap();
        let data = self.codec.serialize(message.as_ref()).unwrap();
        let size = data.len() as u64;
        self.peer.write(data).await.unwrap();
        size
    }

    /// Returns the next message as JSON, and its encoded size.
    async fn read(&self) -> (String, u64) {
        let data = timeout(Duration::from_secs(5), self.peer.read())
            .await
            .unwrap()
            .unwrap();
        let size = data.len() as u64;
        let message = self.codec.deserialize(data).unwrap();
        let json = Codec::Json.serialize(message.as_ref()).unwrap();
        (String::from_utf8(json).unwrap(), size)
    }

    async fn expect(&self, start: &str) -> (String, u64) {
        let (message, size) = self.read().await;
        assert!(message.starts_with(start), "{message}");
        (message, size)
    }

    /// Sends a SUBSCRIBE or REGISTER. Returns the new ID and the bytes in both directions.
    async fn add(&self, json: &str) -> (i64, TrafficBytes) {
        let received = self.send(json).await;
        let (reply, sent) = self.read().await;
        assert!(reply.starts_with("[33,") || reply.starts_with("[65,"), "{reply}");
        (number(&reply, 2), bytes(received, sent))
    }
}

fn number(json: &str, index: usize) -> i64 {
    let field = json.split(',').nth(index).unwrap();
    field.trim_end_matches(']').parse().unwrap()
}

fn bytes(received: u64, sent: u64) -> TrafficBytes {
    TrafficBytes { received, sent }
}

fn authid(realm: &str, authid: &str) -> TrafficUser {
    TrafficUser::Authid {
        realm: realm.into(),
        authid: authid.into(),
    }
}

/// Every kind in both directions.
fn all(traffic: &Traffic) -> [u64; 8] {
    let Traffic {
        charged,
        backend,
        signaling,
        control,
        ..
    } = traffic;
    let kinds = [charged, backend, signaling, control];
    std::array::from_fn(|index| match index % 2 {
        0 => kinds[index / 2].received,
        _ => kinds[index / 2].sent,
    })
}

fn sum<'a>(parts: impl Iterator<Item = &'a Traffic>) -> [u64; 8] {
    parts
        .map(all)
        .fold([0; 8], |sum, part| std::array::from_fn(|i| sum[i] + part[i]))
}

/// Takes a snapshot and checks that users and realms each add up to the total.
fn snapshot(router: &Router) -> TrafficSnapshot {
    let traffic = router.traffic().unwrap();
    assert_eq!(
        sum(traffic.users.values().chain([&traffic.other_users])),
        all(&traffic.total)
    );
    assert_eq!(
        sum(traffic.realms.values().chain([&traffic.other_realms])),
        all(&traffic.total)
    );
    traffic
}

/// Waits until `done`, because a client can read a message just before the router counts it.
async fn eventually(router: &Router, done: impl Fn(&TrafficSnapshot) -> bool) -> TrafficSnapshot {
    let reached = timeout(Duration::from_secs(5), async {
        loop {
            let traffic = snapshot(router);
            if done(&traffic) {
                return traffic;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    match reached.await {
        Ok(traffic) => traffic,
        Err(_) => panic!("unexpected traffic: {:#?}", snapshot(router)),
    }
}

#[tokio::test]
async fn a_call_is_charged_to_the_caller_only() {
    let (router, server) = serve().await;
    let caller = Client::user(&server, "realm", "caller").await;
    let callee = Client::join(&server, Codec::Cbor, "realm", "callee", Some("")).await;
    let (registration, control) = callee.add(r#"[64,1,{},"echo"]"#).await;
    let (mut charged, mut backend) = (TrafficBytes::default(), TrafficBytes::default());

    for (id, reply) in [(1, "result"), (2, "error")] {
        let payload = "x".repeat(10_000);
        charged.received += caller.send(&format!(r#"[48,{id},{{}},"echo",["{payload}"]]"#)).await;
        let (invocation, size) = callee.expect("[68,").await;
        assert_eq!(number(&invocation, 2), registration);
        backend.sent += size;
        let request = number(&invocation, 1);
        backend.received += match reply {
            "result" => callee.send(&format!(r#"[70,{request},{{}},["{payload}"]]"#)).await,
            _ => callee.send(&format!(r#"[8,68,{request},{{}},"app.failed"]"#)).await,
        };
        charged.sent += caller.read().await.1;
    }
    let traffic = eventually(&router, |traffic| traffic.total.charged == charged).await;
    assert!(charged.received > 20_000 && charged.sent > 10_000);
    let caller = traffic.users[&authid("realm", "caller")];
    assert_eq!(all(&caller), [charged.received, charged.sent, 0, 0, 0, 0, 0, 0]);
    let callee = traffic.users[&authid("realm", "callee")];
    assert_eq!(
        (callee.charged, callee.backend, callee.control),
        (Default::default(), backend, control)
    );
}

#[tokio::test]
async fn each_subscriber_is_charged_for_its_own_copy() {
    let (router, server) = serve().await;
    let publisher = Client::user(&server, "realm", "publisher").await;
    let mut subscribers = Vec::new();
    // Two subscribers share an encoded event, and the others need their own.
    for (name, codec) in [
        ("json", Codec::Json),
        ("json-2", Codec::Json),
        ("cbor", Codec::Cbor),
        ("msgpack", Codec::MsgPack),
    ] {
        let client = Client::join(&server, codec, "realm", name, Some("")).await;
        let (_, control) = client.add(r#"[32,1,{},"topic"]"#).await;
        subscribers.push((name, client, control));
    }
    let publish = publisher.send(r#"[16,1,{},"topic",["hello",[1,2,3]]]"#).await;
    let mut charged = bytes(publish, 0);
    let mut expected = Vec::new();
    for (name, client, control) in &subscribers {
        let (_, size) = client.expect("[36,").await;
        charged.sent += size;
        expected.push((authid("realm", name), bytes(0, size), *control));
    }
    let traffic = eventually(&router, |traffic| traffic.total.charged == charged).await;
    for (user, charged, control) in expected {
        assert_eq!(
            (traffic.users[&user].charged, traffic.users[&user].control),
            (charged, control)
        );
    }
    assert_eq!(traffic.users[&authid("realm", "publisher")].charged, bytes(publish, 0));
}

#[tokio::test]
async fn usage_adds_up_by_account_and_never_by_name_alone() {
    let (router, server) = serve().await;
    let publish = r#"[16,1,{"acknowledge":true},"topic"]"#;
    let size = publish.len() as u64;
    // Each joins, publishes once and leaves. Alice has an account, and Bob is someone else in each realm.
    for (realm, name, ticket) in [
        ("realm", "alice", Some("account-1")),
        ("realm", "alice-laptop", Some("account-1")),
        ("other", "alice", Some("account-1")),
        ("realm", "bob", Some("")),
        ("realm", "bob", Some("")),
        ("other", "bob", Some("")),
        ("realm", "guest", None),
        ("realm", "visitor", None),
    ] {
        let client = Client::join(&server, Codec::Json, realm, name, ticket).await;
        client.send(publish).await;
        client.expect("[17,").await;
    }
    for user in 0..10 {
        let client = Client::user(&server, "realm", &format!("user-{user}")).await;
        client.send(publish).await;
        client.expect("[17,").await;
    }
    let traffic = eventually(&router, |traffic| traffic.total.charged.received == 18 * size).await;
    let charged = |user: TrafficUser| traffic.users[&user].charged.received / size;
    assert_eq!(charged(TrafficUser::Account("account-1".into())), 3);
    assert_eq!(
        (charged(authid("realm", "bob")), charged(authid("other", "bob"))),
        (2, 1)
    );
    assert_eq!(charged(TrafficUser::Anonymous { realm: "realm".into() }), 2);
    assert_eq!(charged(authid("realm", "user-7")), 1);
    assert_eq!(traffic.users.len(), 14);
    assert_eq!(traffic.realms["realm"].charged.received, 16 * size);
    assert_eq!(traffic.realms["other"].charged.received, 2 * size);
}

#[tokio::test]
async fn signaling_is_counted_apart() {
    let (router, server) = serve().await;
    let client = Client::user(&server, "realm", "client").await;
    let machine = Client::user(&server, "realm", "machine").await;
    let mut signaling = TrafficBytes::default();
    let mut charged = TrafficBytes::default();

    machine.add(r#"[64,1,{},"io.xconn.peer.laptop.offer"]"#).await;
    signaling.received += client
        .send(r#"[48,1,{"receive_progress":true},"io.xconn.peer.laptop.offer",["sdp"]]"#)
        .await;
    let (invocation, _) = machine.expect("[68,").await;
    let request = number(&invocation, 1);
    for options in [r#"{"progress":true}"#, "{}"] {
        machine.send(&format!(r#"[70,{request},{options},["answer"]]"#)).await;
        signaling.sent += client.expect("[50,1,").await.1;
    }
    signaling.received += client.send(r#"[48,2,{},"io.xconn.peer.missing.offer"]"#).await;
    signaling.sent += client.expect("[8,48,2,").await.1;
    // The same request ID in an ordinary call.
    charged.received += client.send(r#"[48,1,{},"missing"]"#).await;
    charged.sent += client.expect("[8,48,1,").await.1;

    let (subscription, _) = client.add(r#"[32,3,{},"io.xconn.peer.laptop.candidates"]"#).await;
    client.add(r#"[32,4,{},"topic"]"#).await;
    signaling.received += machine
        .send(r#"[16,5,{},"io.xconn.peer.laptop.candidates",["ice"]]"#)
        .await;
    signaling.sent += client.expect(&format!("[36,{subscription},")).await.1;
    charged.received += machine.send(r#"[16,6,{},"topic",["data"]]"#).await;
    charged.sent += client.expect("[36,").await.1;

    let done = |traffic: &TrafficSnapshot| (traffic.total.signaling, traffic.total.charged) == (signaling, charged);
    eventually(&router, done).await;
}

#[tokio::test]
async fn refused_and_unreadable_messages_count_as_received() {
    let (router, server) = serve().await;
    let client = Client::user(&server, "realm", "client").await;
    let call = client.send(r#"[48,1,{},"missing",["data"]]"#).await;
    let refused = client.expect("[8,48,1,").await.1;
    let garbage = b"not a message".to_vec();
    let size = garbage.len() as u64;
    client.peer.write(garbage).await.unwrap();
    let abort = client.expect("[3,").await.1;

    let traffic = eventually(&router, |traffic| traffic.total.control.sent == abort).await;
    assert_eq!(traffic.total.charged, bytes(call, refused));
    assert_eq!(traffic.total.control, bytes(size, abort));
}

#[tokio::test]
async fn a_message_over_the_rate_limit_counts_as_control() {
    let (router, server) = serve_on(Router::new().with_message_rate_limit(1, 1).unwrap()).await;
    let client = Client::user(&server, "realm", "client").await;
    let publish = client.send(r#"[16,1,{},"topic"]"#).await;
    let refused = client.send(r#"[16,2,{},"topic",["refused"]]"#).await;
    let goodbye = client.expect("[6,").await.1;
    let traffic = eventually(&router, |traffic| traffic.total.control.sent == goodbye).await;
    assert_eq!(traffic.total.charged, bytes(publish, 0));
    assert_eq!(traffic.total.control, bytes(refused, goodbye));
}

#[derive(Debug)]
struct FailingPeer {
    inner: Box<dyn TransportPeer>,
    fail: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl TransportPeer for FailingPeer {
    async fn read(&self) -> Result<Vec<u8>, Error> {
        self.inner.read().await
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), Error> {
        if self.fail.load(Ordering::Relaxed) {
            return Err(Error::new("broken"));
        }
        self.inner.write(data).await
    }
}

#[tokio::test]
async fn failed_writes_are_not_counted() {
    let router = Router::new().with_traffic_accounting();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (client, inner) = xconn_core::peer::MemoryPeer::pair(8);
    let fail = Arc::new(AtomicBool::new(false));
    let peer = FailingPeer {
        inner,
        fail: fail.clone(),
    };
    let accepting = router.clone();
    let session = tokio::spawn(async move { accepting.accept(Box::new(peer), Box::new(Codec::Json)).await });
    client
        .write(br#"[1,"realm",{"roles":{"caller":{}}}]"#.to_vec())
        .await
        .unwrap();
    assert!(client.read().await.unwrap().starts_with(b"[2,"));
    fail.store(true, Ordering::Relaxed);
    let call = br#"[48,1,{},"missing"]"#.to_vec();
    let size = call.len() as u64;
    client.write(call).await.unwrap();
    assert!(
        timeout(Duration::from_secs(5), session)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let traffic = eventually(&router, |traffic| traffic.total.charged.received == size).await;
    assert_eq!(all(&traffic.total), [size, 0, 0, 0, 0, 0, 0, 0]);
}

#[tokio::test]
async fn in_process_sessions_are_not_counted() {
    let (router, server) = serve().await;
    let caller = Client::user(&server, "realm", "caller").await;
    let service = router.connect_internal("realm", "service", "anonymous", Box::new(Codec::Json));
    let service = service.await.unwrap();
    let echo = |_| async { RpcResult::arg(Value::Bool(true)) };
    assert!(service.register("echo", echo).send().await.unwrap().error.is_none());
    let received = caller.send(r#"[48,1,{},"echo"]"#).await;
    let sent = caller.expect("[50,").await.1;
    let traffic = eventually(&router, |traffic| traffic.total.charged == bytes(received, sent)).await;
    assert_eq!(all(&traffic.total), [received, sent, 0, 0, 0, 0, 0, 0]);
    assert_eq!(traffic.users.len(), 1);
}

#[test]
fn accounting_is_off_by_default() {
    assert!(Router::new().traffic().is_none());
}

/// Snapshots while sessions come and go never lose or repeat anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_snapshots_only_grow_and_always_add_up() {
    let (router, server) = serve().await;
    let server = Arc::new(server);
    let publish = r#"[16,1,{"acknowledge":true},"topic"]"#;
    let mut clients = tokio::task::JoinSet::new();
    for user in 0..8 {
        let server = server.clone();
        clients.spawn(async move {
            for _ in 0..20 {
                let client = Client::user(&server, "realm", &format!("user-{}", user % 3)).await;
                for _ in 0..10 {
                    client.send(publish).await;
                    client.expect("[17,").await;
                }
            }
        });
    }
    let mut last = [0; 8];
    let mut snapshots = 0;
    while !clients.is_empty() {
        while let Some(client) = clients.try_join_next() {
            client.unwrap();
        }
        let now = all(&snapshot(&router).total);
        assert!(
            now.iter().zip(last).all(|(now, last)| *now >= last),
            "{last:?} then {now:?}"
        );
        last = now;
        snapshots += 1;
        tokio::task::yield_now().await;
    }
    assert!(snapshots > 10);
    let expected = 8 * 20 * 10 * publish.len() as u64;
    eventually(&router, |traffic| traffic.total.charged.received == expected).await;
}

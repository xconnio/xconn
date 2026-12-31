//! Verifies that a client that stops reading neither slows down nor disconnects other clients.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn_core::{
    Codec, Value,
    client::Client,
    peer::TransportPeer,
    rawsocket::client_handshake,
    router::{RealmConfig, Router},
    server::Server,
    session::Session,
};

const ROUNDS: usize = 60;
const ROUND: usize = 100;
const EVENT_SIZE: usize = 4 * 1024;

const MIB: usize = 1024 * 1024;

async fn router(max_queued_bytes: usize, write_deadline: Duration) -> (Router, Server) {
    let router = Router::new()
        .with_slow_consumer_limits(max_queued_bytes, write_deadline)
        .unwrap();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let server = Server::rawsocket(router.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    (router, server)
}

async fn session(server: &Server) -> Session {
    Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()))
        .connect(&format!("rs://{}", server.local_addr), "realm")
        .await
        .unwrap()
}

/// Connects a client that joins, sends `request`, reads the reply and never reads again.
async fn stalled(server: &Server, request: &str) -> Box<dyn TransportPeer> {
    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let peer = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    let hello = r#"[1,"realm",{"roles":{"subscriber":{},"callee":{}}}]"#;
    peer.write(hello.into()).await.unwrap();
    assert!(peer.read().await.unwrap().starts_with(b"[2,"), "not welcomed");
    peer.write(request.into()).await.unwrap();
    peer.read().await.unwrap();
    peer
}

struct Drained {
    closed: bool,
    received: usize,
    last: Option<String>,
}

/// Reads everything the router sends to a stalled client until the connection closes.
async fn drain(peer: Box<dyn TransportPeer>) -> Drained {
    let mut received = 0;
    let mut last = None;
    let closed = timeout(Duration::from_secs(10), async {
        while let Ok(data) = peer.read().await {
            received += 1;
            last = Some(String::from_utf8_lossy(&data).into_owned());
        }
    })
    .await
    .is_ok();
    Drained { closed, received, last }
}

type Received = Arc<Mutex<Vec<i64>>>;

async fn subscriber(server: &Server) -> (Session, Received) {
    let session = session(server).await;
    let received = Received::default();
    let sink = received.clone();
    session
        .subscribe("feed", move |event| {
            let sink = sink.clone();
            async move {
                if let Some(Value::Int(seq)) = event.args.first() {
                    sink.lock().unwrap().push(*seq);
                }
            }
        })
        .send()
        .await
        .unwrap();
    (session, received)
}

/// Publishes `ROUNDS` rounds of events, waiting after each round until every healthy
/// subscriber has received them, so that only the stalled subscriber falls behind.
async fn publish_rounds(publisher: &Session, healthy: &[Received]) {
    let filler = Value::Str("x".repeat(EVENT_SIZE));
    for round in 0..ROUNDS {
        for i in 0..ROUND {
            let seq = (round * ROUND + i) as i64;
            let last = i == ROUND - 1;
            let response = publisher
                .publish("feed")
                .arg(seq)
                .arg(filler.clone())
                .option("acknowledge", last)
                .send()
                .await
                .expect("publisher was disconnected");
            if let Some(response) = response {
                assert!(response.error.is_none(), "publish failed: {:?}", response.error);
            }
        }

        let expected = (round + 1) * ROUND;
        timeout(Duration::from_secs(5), async {
            while healthy.iter().any(|r| r.lock().unwrap().len() < expected) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("healthy subscribers fell behind in round {round}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_subscriber_does_not_affect_publisher_or_others() {
    let (router, server) = router(MIB, Duration::from_secs(1)).await;
    let _stalled = stalled(&server, r#"[32,1,{},"feed"]"#).await;
    let mut healthy = Vec::new();
    let mut sessions = Vec::new();
    for _ in 0..4 {
        let (session, received) = subscriber(&server).await;
        sessions.push(session);
        healthy.push(received);
    }
    let publisher = session(&server).await;

    timeout(Duration::from_secs(60), publish_rounds(&publisher, &healthy))
        .await
        .expect("publishing slowed down");

    let expected: Vec<i64> = (0..(ROUNDS * ROUND) as i64).collect();
    for received in &healthy {
        assert_eq!(
            *received.lock().unwrap(),
            expected,
            "healthy subscriber lost or reordered events"
        );
    }
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_subscriber_is_disconnected() {
    let (router, server) = router(MIB, Duration::from_secs(1)).await;
    let stalled = stalled(&server, r#"[32,1,{},"feed"]"#).await;
    let (_session, received) = subscriber(&server).await;
    let publisher = session(&server).await;

    publish_rounds(&publisher, &[received]).await;

    let drained = drain(stalled).await;
    assert!(
        drained.closed,
        "router kept the stalled subscriber connected after delivering {} of {} events",
        drained.received,
        ROUNDS * ROUND
    );
    // GOODBYE arrives only if the connection accepts it before the router closes it.
    if let Some(last) = drained.last.filter(|last| last.starts_with("[6,")) {
        assert!(last.contains("xconn.close.slow_consumer"), "{last}");
    }
    assert_eq!(router.slow_consumer_count(), 1);
    router.close();
}

async fn echo(server: &Server, procedure: &str) -> (Session, Arc<AtomicUsize>) {
    let session = session(server).await;
    let invoked = Arc::new(AtomicUsize::new(0));
    let counter = invoked.clone();
    session
        .register(procedure, move |inv| {
            counter.fetch_add(1, Ordering::Relaxed);
            async move { xconn_core::Result::new(inv.args, inv.kwargs) }
        })
        .send()
        .await
        .unwrap();
    (session, invoked)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_built_from_values_count_against_the_limit() {
    let (router, server) = router(MIB, Duration::from_secs(60)).await;
    let stalled = stalled(&server, r#"[32,1,{},"feed"]"#).await;
    // An in-process publisher builds its payloads from values rather than receiving them encoded.
    let publisher = router
        .connect_internal("realm", "publisher", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();

    let filler = Value::Str("x".repeat(64 * 1024));
    for _ in 0..1000 {
        publisher.publish("feed").arg(filler.clone()).send().await.unwrap();
    }

    assert!(
        drain(stalled).await.closed,
        "router kept the stalled subscriber connected"
    );
    assert_eq!(router.slow_consumer_count(), 1);
    router.close();
}

/// Makes `calls` calls of 64 KiB each to a callee that has stopped reading, with `options`, and
/// returns the error URI each call ended with. Panics if a call does not end within 10 seconds
/// or succeeds. Also checks that another client can call another callee until then.
async fn call_stalled_callee(server: &Server, calls: usize, options: &[(&str, Value)]) -> Vec<String> {
    let (_healthy, _) = echo(server, "healthy.echo").await;
    let caller = session(server).await;
    // Calls of `caller` itself would wait behind the data it sends to the stalled callee.
    let other = session(server).await;

    let filler = Value::Str("x".repeat(64 * 1024));
    let pending: Vec<_> = (0..calls)
        .map(|_| {
            let (caller, filler) = (caller.clone(), filler.clone());
            let options = options.iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
            tokio::spawn(async move {
                let call = caller.call("stalled.echo").arg(filler).options(options).send();
                timeout(Duration::from_secs(10), call).await
            })
        })
        .collect();

    while pending.iter().any(|call| !call.is_finished()) {
        let response = timeout(Duration::from_secs(5), other.call("healthy.echo").arg(1).send())
            .await
            .expect("calls to a healthy callee stalled")
            .expect("caller was disconnected");
        assert!(response.error.is_none(), "{:?}", response.error);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut errors = Vec::new();
    for call in pending {
        let result = call
            .await
            .unwrap()
            .expect("a call to the stalled callee never ended")
            .expect("caller was disconnected");
        errors.push(result.error.expect("a stalled callee cannot have answered").uri);
    }
    errors
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_full_callee_are_refused_and_time_out() {
    let (router, server) = router(MIB, Duration::from_secs(60)).await;
    let _stalled = stalled(&server, r#"[64,1,{},"stalled.echo"]"#).await;

    let errors = call_stalled_callee(&server, 600, &[("timeout", Value::Int(2000))]).await;
    assert!(
        errors
            .iter()
            .all(|e| e == "wamp.error.unavailable" || e == "wamp.error.timeout"),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e == "wamp.error.unavailable"),
        "no call was refused"
    );
    assert!(errors.iter().any(|e| e == "wamp.error.timeout"), "no call timed out");

    // The callee is still registered, so it is still connected.
    let caller = session(&server).await;
    let result = caller.call("stalled.echo").send().await.unwrap();
    assert_eq!(result.error.unwrap().uri, "wamp.error.unavailable");
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_skip_a_full_callee_of_a_shared_registration() {
    let (router, server) = router(MIB, Duration::from_secs(60)).await;
    let _stalled = stalled(&server, r#"[64,1,{"invoke":"roundrobin"},"shared.echo"]"#).await;
    // An in-process callee has no queue limit, so only the stalled callee can be full.
    let healthy = router
        .connect_internal("realm", "healthy", "trusted", Box::new(Codec::Json))
        .await
        .unwrap();
    healthy
        .register("shared.echo", |inv| async move {
            xconn_core::Result::new(inv.args, inv.kwargs)
        })
        .option("invoke", "roundrobin")
        .send()
        .await
        .unwrap();
    let caller = session(&server).await;

    // Round-robin sends half of these to the stalled callee until its queue is full.
    let filler = Value::Str("x".repeat(64 * 1024));
    let pending: Vec<_> = (0..600)
        .map(|_| {
            let (caller, filler) = (caller.clone(), filler.clone());
            tokio::spawn(async move {
                let call = caller.call("shared.echo").arg(filler).option("timeout", 2000).send();
                timeout(Duration::from_secs(10), call).await
            })
        })
        .collect();
    let mut errors = Vec::new();
    for call in pending {
        let result = call.await.unwrap().expect("a call never ended").unwrap();
        errors.extend(result.error.map(|e| e.uri));
    }
    assert!(errors.iter().all(|e| e == "wamp.error.timeout"), "{errors:?}");
    assert!(!errors.is_empty(), "the stalled callee received no call");

    // The stalled callee's queue is full, so every call goes to the healthy one.
    for _ in 0..10 {
        let result = caller.call("shared.echo").arg(1).send().await.unwrap();
        assert!(result.error.is_none(), "{:?}", result.error);
    }
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_stalled_callee_end_at_the_write_deadline() {
    let (router, server) = router(64 * MIB, Duration::from_secs(1)).await;
    let stalled = stalled(&server, r#"[64,1,{},"stalled.echo"]"#).await;

    call_stalled_callee(&server, 100, &[]).await;
    assert!(drain(stalled).await.closed, "router kept the stalled callee connected");
    assert_eq!(router.slow_consumer_count(), 1);
    router.close();
}

#[tokio::test]
async fn calls_end_when_their_timeout_expires() {
    let (router, server) = router(MIB, Duration::from_secs(1)).await;
    let callee = session(&server).await;
    callee
        .register("slow.echo", |inv| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            xconn_core::Result::new(inv.args, inv.kwargs)
        })
        .send()
        .await
        .unwrap();
    let caller = session(&server).await;

    let call = caller.call("slow.echo").option("timeout", 200).send();
    let result = timeout(Duration::from_secs(5), call)
        .await
        .expect("the call outlived its timeout")
        .unwrap();
    assert_eq!(result.error.unwrap().uri, "wamp.error.timeout");
    router.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_caller_that_does_not_read_results_is_slowed_down() {
    const CALLS: usize = 1000;
    let (router, server) = router(MIB, Duration::from_secs(1)).await;
    let (_callee, invoked) = echo(&server, "healthy.echo").await;

    let stream = TcpStream::connect(server.local_addr).await.unwrap();
    let caller = client_handshake(Box::new(stream), Codec::Json).await.unwrap();
    caller
        .write(r#"[1,"realm",{"roles":{"caller":{}}}]"#.into())
        .await
        .unwrap();
    assert!(caller.read().await.unwrap().starts_with(b"[2,"), "not welcomed");

    // Each call is 64 KiB, so the calls far exceed the queue limit and the socket buffers.
    let filler = "x".repeat(64 * 1024);
    let writer = tokio::spawn(async move {
        for i in 1..=CALLS {
            let call = format!(r#"[48,{i},{{}},"healthy.echo",["{filler}"]]"#);
            if caller.write(call.into_bytes()).await.is_err() {
                break;
            }
        }
        caller
    });
    tokio::time::sleep(Duration::from_secs(3)).await;

    let invoked = invoked.load(Ordering::Relaxed);
    assert!(
        invoked < CALLS / 2,
        "the router kept reading calls: {invoked} of {CALLS} were invoked"
    );

    let other = session(&server).await;
    let result = timeout(Duration::from_secs(5), other.call("healthy.echo").arg(1).send())
        .await
        .expect("other callers were slowed down")
        .unwrap();
    assert!(result.error.is_none(), "{:?}", result.error);

    writer.abort();
    router.close();
}

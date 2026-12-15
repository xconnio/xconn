//! See benchmarks/probe-watches.md.
use std::time::{Duration, Instant};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Result as RpcResult, Value,
    call::Call,
    router::{RealmConfig, Router},
    session::Session,
};

const PUBLICATIONS: u32 = 20_000;

async fn connect(router: &Router) -> Session {
    let auth = Box::new(AnonymousAuthenticator::default());
    router.connect("realm", Box::new(Codec::Cbor), auth).await.unwrap()
}

async fn subscribe(session: &Session, topic: &str, policy: &str) -> i64 {
    let response = session
        .subscribe(topic, |_| async {})
        .option("match", policy)
        .await
        .unwrap();
    assert!(response.error.is_none());
    response.subscription_id
}

async fn register(session: &Session, procedure: &str, policy: &str) -> i64 {
    let response = session
        .register(procedure, |_| async { RpcResult::default() })
        .option("match", policy)
        .await
        .unwrap();
    assert!(response.error.is_none());
    response.registration_id
}

/// The raw call, so that this also builds without the watch API.
async fn watch(session: &Session, uri: &str, kind: &str) -> Call {
    let call = session
        .call("io.xconn.probe")
        .arg(uri)
        .arg(kind)
        .kwarg("watch", true)
        .stream()
        .await
        .unwrap();
    call.receive().await.unwrap().unwrap();
    call
}

async fn subscribers(session: &Session, topic: &str) -> Vec<Value> {
    let probe = session.call("io.xconn.probe").arg(topic).arg("subscribers");
    probe.await.unwrap().args.unwrap()
}

#[tokio::main]
async fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [scenario, watches, routes, iterations] = args.as_slice() else {
        panic!(
            "Usage: probe_watches <subscribe|subscribe-changed|register|disconnect|publish> <watches> <routes> <iterations>"
        );
    };
    let watches: usize = watches.parse().unwrap();
    let routes: usize = routes.parse().unwrap();
    let iterations: usize = iterations.parse().unwrap();
    assert!(watches <= routes && routes > 0 && iterations > 0);

    let router = Router::new();
    router.add_realm("realm", RealmConfig::default()).unwrap();
    let (holder, watcher) = (connect(&router).await, connect(&router).await);
    let kind = if scenario == "register" {
        "callees"
    } else {
        "subscribers"
    };
    // Routes to other URIs leave the watched ones free to change.
    let name = if matches!(scenario.as_str(), "subscribe-changed" | "disconnect") {
        "other"
    } else {
        "t"
    };
    for i in 0..routes {
        let uri = format!("com.{name}{i}");
        match kind {
            "callees" => register(&holder, &uri, "exact").await,
            _ => subscribe(&holder, &uri, "exact").await,
        };
    }
    let mut calls = Vec::new();
    for i in 0..watches {
        calls.push(watch(&watcher, &format!("com.t{i}"), kind).await);
    }
    // Read the updates, as a client does.
    for call in calls {
        tokio::spawn(async move { while let Ok(Some(_)) = call.receive().await {} });
    }

    let mut times = Vec::new();
    for _ in 0..iterations {
        let begin;
        match scenario.as_str() {
            // The holder already subscribes to every watched topic, so nothing changes.
            "subscribe" => {
                begin = Instant::now();
                let id = subscribe(&holder, "com.", "prefix").await;
                times.push(begin.elapsed());
                holder.unsubscribe(id).await.unwrap();
            }
            // Every watched topic gets its first subscriber.
            "subscribe-changed" => {
                let session = connect(&router).await;
                begin = Instant::now();
                subscribe(&session, "com.", "prefix").await;
                times.push(begin.elapsed());
                session.close().await.unwrap();
            }
            // Every watched procedure already has a callee, so nothing changes.
            "register" => {
                begin = Instant::now();
                let id = register(&holder, "com.", "prefix").await;
                times.push(begin.elapsed());
                holder.unregister(id).await.unwrap();
            }
            // Four patterns match each watched topic, and it loses its only subscriber.
            "disconnect" => {
                let session = connect(&router).await;
                for topic in ["", "c", "com", "com."] {
                    subscribe(&session, topic, "prefix").await;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                begin = Instant::now();
                session.close().await.unwrap();
                // Another session sees the change without waiting for the watcher to read its updates.
                while subscribers(&holder, "com.t0").await != [Value::Int(0)] {}
                times.push(begin.elapsed());
            }
            // Acknowledged publications to one subscriber.
            "publish" => {
                begin = Instant::now();
                for _ in 0..PUBLICATIONS {
                    watcher.publish("com.t0").option("acknowledge", true).await.unwrap();
                }
                times.push(begin.elapsed() / PUBLICATIONS);
            }
            _ => panic!("Unknown scenario"),
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    times.sort();
    println!(
        "{scenario},{watches},{routes},{iterations},{:.1}",
        times[times.len() / 2].as_secs_f64() * 1e6
    );
    router.close();
}

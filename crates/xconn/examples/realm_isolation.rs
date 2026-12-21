//! See benchmarks/realm-isolation.md.
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{Instant, MissedTickBehavior},
};
use xconn::{Codec, Result as RpcResult, session::Session};

mod throughput;
use throughput::{connect, create_router, listen, runtime};

const CODEC: Codec = Codec::MsgPack;
const BUSY_REALM: &str = "realm0";
/// Outstanding calls per caller, or publications per batch.
const IN_FLIGHT: usize = 8;

async fn echo(session: &Session, procedure: &str) {
    let registration = session
        .register(procedure, |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
        .option("invoke", "roundrobin")
        .await
        .unwrap();
    assert!(registration.error.is_none());
}

/// Keep `count` callers busy, each with several calls outstanding.
async fn load_rpc(url: &str, count: usize, payload: &str, done: Arc<AtomicU64>) -> Vec<Session> {
    let mut sessions = Vec::new();
    for _ in 0..count {
        let callee = connect_to(url, BUSY_REALM).await;
        echo(&callee, "echo").await;
        sessions.push(callee);
    }
    for _ in 0..count {
        let caller = connect_to(url, BUSY_REALM).await;
        for _ in 0..IN_FLIGHT {
            let (caller, payload, done) = (caller.clone(), payload.to_owned(), done.clone());
            tokio::spawn(async move {
                loop {
                    let reply = caller.call("echo").arg(payload.clone()).await.unwrap();
                    assert!(reply.error.is_none());
                    done.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        sessions.push(caller);
    }
    sessions
}

/// Publish to `count` subscribers, starting a batch once every subscriber received the last one.
async fn load_pubsub(url: &str, count: usize, payload: &str, done: Arc<AtomicU64>) -> Vec<Session> {
    let mut sessions = Vec::new();
    let received = Arc::new(Notify::new());
    let batch = (count * IN_FLIGHT) as u64;
    for _ in 0..count {
        let subscriber = connect_to(url, BUSY_REALM).await;
        let (received, done) = (received.clone(), done.clone());
        let response = subscriber
            .subscribe("topic", move |_| {
                if (done.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(batch) {
                    received.notify_one();
                }
                async {}
            })
            .await
            .unwrap();
        assert!(response.error.is_none());
        sessions.push(subscriber);
    }
    let publisher = connect_to(url, BUSY_REALM).await;
    sessions.push(publisher.clone());
    let payload = payload.to_owned();
    tokio::spawn(async move {
        loop {
            for _ in 0..IN_FLIGHT {
                publisher.publish("topic").arg(payload.clone()).await.unwrap();
            }
            received.notified().await;
        }
    });
    sessions
}

/// Call an echo procedure at a fixed rate and print latency percentiles in microseconds.
async fn probe(url: &str, realm: &str, rate: u64, seconds: u64) {
    let callee = connect_to(url, realm).await;
    echo(&callee, "probe").await;
    let caller = connect_to(url, realm).await;
    let mut interval = tokio::time::interval(Duration::from_secs(1) / rate as u32);
    interval.set_missed_tick_behavior(MissedTickBehavior::Burst);
    let warmup = rate / 2;
    let mut calls = Vec::new();
    for i in 0..warmup + rate * seconds {
        interval.tick().await;
        let caller = caller.clone();
        // Each call runs in its own task, so a slow reply does not delay the calls after it.
        let call = tokio::spawn(async move {
            let start = Instant::now();
            let reply = caller.call("probe").arg(1).await.unwrap();
            assert!(reply.error.is_none(), "{:?}", reply.error);
            start.elapsed()
        });
        if i >= warmup {
            calls.push(call);
        }
    }
    let mut latencies = Vec::with_capacity(calls.len());
    for call in calls {
        latencies.push(call.await.unwrap().as_micros());
    }
    latencies.sort_unstable();
    let at = |quantile: f64| latencies[((latencies.len() - 1) as f64 * quantile) as usize];
    println!("{},{},{},{}", at(0.5), at(0.99), at(0.999), at(1.0));
}

async fn connect_to(url: &str, realm: &str) -> Session {
    // Only in-process sessions use the router, and there are none here.
    connect(&create_router(0), Some(url), realm, CODEC).await
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["serve", transport, workers] => {
            let runtime = runtime(workers);
            let router = create_router(2);
            let server = runtime.block_on(listen(&router, transport));
            println!("{transport}://{}", server.local_addr);
            std::io::stdin().read_line(&mut String::new()).unwrap();
            server.close();
            router.close();
        }
        ["load", url, workers, kind, count, bytes, seconds] => runtime(workers).block_on(async {
            let count = count.parse().unwrap();
            let payload = "x".repeat(bytes.parse().unwrap());
            let done = Arc::new(AtomicU64::new(0));
            let _sessions = match *kind {
                "rpc" => load_rpc(url, count, &payload, done.clone()).await,
                "pubsub" => load_pubsub(url, count, &payload, done.clone()).await,
                _ => panic!("Expected rpc or pubsub"),
            };
            println!("ready");
            let (before, start) = (done.load(Ordering::Relaxed), Instant::now());
            tokio::time::sleep(Duration::from_secs(seconds.parse().unwrap())).await;
            let count = done.load(Ordering::Relaxed) - before;
            println!("{:.0}", count as f64 / start.elapsed().as_secs_f64());
            // Exit with the load still running, so that calls cut off by closing are not errors.
            std::process::exit(0);
        }),
        ["probe", url, realm, rate, seconds] => {
            runtime("2").block_on(probe(url, realm, rate.parse().unwrap(), seconds.parse().unwrap()));
        }
        _ => panic!(
            "Usage: realm_isolation serve <rs|ws|yamux> <workers>\n\
             \x20      realm_isolation load <URL> <workers> <rpc|pubsub> <callers|subscribers> <bytes> <seconds>\n\
             \x20      realm_isolation probe <URL> <realm> <calls per second> <seconds>"
        ),
    }
}

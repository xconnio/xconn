//! See benchmarks/pubsub-throughput.md.
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Notify, task::JoinSet};
use xconn::{Codec, Value, session::Session};

mod throughput;
use throughput::{connect, create_router, listen, runtime};

const TOPIC: &str = "bench.topic";
const WARMUP: usize = 2;

#[derive(Default)]
struct Deliveries {
    received: AtomicUsize,
    done: Notify,
}

async fn batch(
    publishers: &[Session],
    subscribers: &[Arc<Deliveries>],
    argument: Option<&Value>,
    acknowledge: bool,
    size: usize,
    index: usize,
) {
    let mut tasks = JoinSet::new();
    for (i, publisher) in publishers.iter().enumerate() {
        let count = size / publishers.len() + usize::from(i < size % publishers.len());
        let publisher = publisher.clone();
        let argument = argument.cloned();
        tasks.spawn(async move {
            for _ in 0..count {
                let mut request = publisher.publish(TOPIC);
                if let Some(value) = &argument {
                    request = request.arg(value.clone());
                }
                if acknowledge {
                    let reply = request.option("acknowledge", true).await.unwrap().unwrap();
                    assert!(reply.error.is_none(), "Publication failed: {:?}", reply.error);
                } else {
                    assert!(request.await.unwrap().is_none());
                }
            }
        });
    }
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }

    // A PUBLISHED acknowledgement alone does not confirm delivery to the subscribers.
    for subscriber in subscribers {
        subscriber.done.notified().await;
        assert_eq!(subscriber.received.load(Ordering::Relaxed), index * size);
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [
        transport,
        workers,
        publishers,
        subscribers,
        payload,
        batches,
        extra @ ..,
    ] = args.as_slice()
    else {
        panic!(
            "Usage: pubsub_throughput <memory|rs|ws|yamux> <workers> <publishers> <subscribers> <empty|int|bytes> <batches> [codec] [exact|prefix|wildcard] [idle-topics] [ack|noack] [batch-size]"
        );
    };
    assert!(extra.len() <= 5, "Too many arguments");
    let publishers: usize = publishers.parse().unwrap();
    let subscribers: usize = subscribers.parse().unwrap();
    let batches: usize = batches.parse().unwrap();
    let encoding = extra.first().map_or("msgpack", String::as_str);
    let codec = Codec::from_name(encoding).expect("Expected json, msgpack or cbor");
    let policy = extra.get(1).map_or("exact", String::as_str);
    let pattern = match policy {
        "exact" => TOPIC,
        "prefix" | "wildcard" => "bench.",
        _ => panic!("Expected exact, prefix or wildcard"),
    };
    let idle: usize = extra.get(2).map_or(0, |n| n.parse().unwrap());
    let mode = extra.get(3).map_or("noack", String::as_str);
    assert!(matches!(mode, "ack" | "noack"), "Expected ack or noack");
    let size: usize = extra.get(4).map_or(512, |n| n.parse().unwrap());
    assert!(publishers > 0 && subscribers > 0 && batches > 0 && size >= publishers);
    let argument = match payload.as_str() {
        "empty" => None,
        "int" => Some(Value::Int(1)),
        n => Some(Value::Str("x".repeat(n.parse().unwrap()))),
    };

    runtime(workers).block_on(async {
        let router = create_router(1);
        let server = if transport == "memory" {
            None
        } else {
            Some(listen(&router, transport).await)
        };
        let url = server.as_ref().map(|s| format!("{transport}://{}", s.local_addr));
        let mut sessions = Vec::with_capacity(subscribers);
        let mut counters = Vec::with_capacity(subscribers);
        for _ in 0..subscribers {
            let session = connect(&router, url.as_deref(), "realm0", codec).await;
            let counter = Arc::new(Deliveries::default());
            counters.push(counter.clone());
            let expected = argument.clone();
            let response = session
                .subscribe(pattern, move |event| {
                    let n = counter.received.fetch_add(1, Ordering::Relaxed) + 1;
                    if n == 1 {
                        assert_eq!(event.args.as_slice(), expected.as_slice());
                    }
                    if n.is_multiple_of(size) {
                        counter.done.notify_one();
                    }
                    async {}
                })
                .option("match", policy)
                .await
                .unwrap();
            assert!(response.error.is_none(), "Subscription failed: {:?}", response.error);
            sessions.push(session);
        }
        for i in 0..idle {
            let reply = sessions[0]
                .subscribe(&format!("idle.t{i}"), |_| async {})
                .await
                .unwrap();
            assert!(reply.error.is_none(), "Subscription failed: {:?}", reply.error);
        }
        let mut senders = Vec::with_capacity(publishers);
        for _ in 0..publishers {
            senders.push(connect(&router, url.as_deref(), "realm0", codec).await);
        }
        let run = async |index| {
            tokio::time::timeout(
                Duration::from_secs(30),
                batch(&senders, &counters, argument.as_ref(), mode == "ack", size, index),
            )
            .await
            .expect("Batch did not reach all subscribers");
        };
        for i in 1..=WARMUP {
            run(i).await;
        }
        let start = Instant::now();
        for i in 1..=batches {
            run(WARMUP + i).await;
        }
        let elapsed = start.elapsed().as_secs_f64();
        let publications = batches * size;
        let events = subscribers * publications;
        println!(
            "{transport},{workers},{publishers},{subscribers},{payload},{encoding},{policy},{idle},{mode},\
             {size},{publications},{events},{elapsed:.6},{:.0},{:.0}",
            publications as f64 / elapsed,
            events as f64 / elapsed
        );
        if let Some(server) = server {
            server.close();
        }
        router.close();
    });
}

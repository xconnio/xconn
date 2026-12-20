//! See benchmarks/rpc-throughput.md.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Barrier, Notify};
use xconn::{Codec, Result as RpcResult, Value};

mod throughput;
use throughput::{connect, create_router, listen, runtime};

const WARMUP: usize = 100;

#[cfg(feature = "cluster")]
async fn cluster_pair(
    realms: usize,
) -> (
    xconn::router::Router,
    xconn::router::Router,
    Vec<xconn::cluster::Cluster>,
) {
    use xconn::cluster::{ClusterConfig, ClusterPeer};
    let config = |node| ClusterConfig::new(node, "bench", vec![1; 32], "127.0.0.1:0".parse().unwrap());
    let (b, two) = xconn::router::Router::clustered(config(2)).await.unwrap();
    let mut first = config(1);
    first.peers.push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    let (a, one) = xconn::router::Router::clustered(first).await.unwrap();
    for router in [&a, &b] {
        for i in 0..realms {
            router
                .add_realm(format!("realm{i}"), xconn::router::RealmConfig::default())
                .unwrap();
        }
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while a.peer_state(2).is_none() || b.peer_state(1).is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("cluster link did not come up");
    (a, b, vec![one, two])
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [command, transport, workers, realms] = args.as_slice()
        && command == "serve"
    {
        let runtime = runtime(workers);
        let router = create_router(realms.parse().unwrap());
        let server = runtime.block_on(listen(&router, transport));
        println!("{transport}://{}", server.local_addr);
        std::io::stdin().read_line(&mut String::new()).unwrap();
        server.close();
        router.close();
        return;
    }
    let [transport, workers, realms, callees, payload, calls, extra @ ..] = args.as_slice() else {
        panic!(
            "Usage: rpc_throughput <memory|cluster|rs|ws|yamux|URL> <workers> <realms> <callees> <empty|int|bytes> <calls per caller> [json|msgpack|cbor] [in-flight per caller] [callers]"
        );
    };

    let encoding = extra.first().map(String::as_str).unwrap_or("json");
    let codec = Codec::from_name(encoding).expect("Expected json, msgpack or cbor");
    let in_flight: usize = match extra {
        [] | [_] => 1,
        [_, n] | [_, n, _] => n.parse().unwrap(),
        _ => panic!("Too many arguments"),
    };
    let callers: usize = extra.get(2).map_or(64, |n| n.parse().unwrap());
    assert!(in_flight > 0 && callers > 0);
    let realms: usize = realms.parse().unwrap();
    let callees: usize = callees.parse().unwrap();
    let calls: usize = calls.parse().unwrap();
    assert!(
        calls > 0
            && calls.is_multiple_of(in_flight)
            && realms > 0
            && callees >= realms
            && callers.is_multiple_of(realms)
            && callees.is_multiple_of(realms)
    );
    let argument = match payload.as_str() {
        "empty" => None,
        "int" => Some(Value::Int(1)),
        n => Some(Value::Str("x".repeat(n.parse().unwrap()))),
    };
    runtime(workers).block_on(async {
        let remote =
            transport.starts_with("rs://") || transport.starts_with("ws://") || transport.starts_with("yamux://");
        let clustered = transport == "cluster";
        let router = create_router(if remote || clustered { 0 } else { realms });
        // In cluster mode callers use router A and callees router B, so every call crosses a link.
        #[cfg(feature = "cluster")]
        let (router, callee_router, _links) = if clustered {
            cluster_pair(realms).await
        } else {
            (router.clone(), router, Vec::new())
        };
        #[cfg(not(feature = "cluster"))]
        let callee_router = {
            assert!(!clustered, "cluster mode needs the cluster feature");
            router.clone()
        };
        let server = if remote || transport == "memory" || clustered {
            None
        } else {
            Some(listen(&router, transport).await)
        };
        let url = if remote {
            Some(transport.clone())
        } else {
            server
                .as_ref()
                .map(|server| format!("{transport}://{}", server.local_addr))
        };
        let mut sessions = Vec::new();
        for i in 0..callees {
            let callee = connect(&callee_router, url.as_deref(), &format!("realm{}", i % realms), codec).await;
            let registration = callee
                .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                .option("invoke", "roundrobin")
                .await
                .unwrap();
            assert!(registration.error.is_none());
            sessions.push(callee);
        }
        #[cfg(feature = "cluster")]
        if clustered {
            // Registrations reach the callers' router asynchronously.
            tokio::time::timeout(Duration::from_secs(10), async {
                while router.peer_state(2).is_none_or(|s| s.registrations.len() < callees) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("registrations did not reach the callers' router");
        }
        let ready = Arc::new(Barrier::new(callers * in_flight + 1));
        let start = Arc::new(Notify::new());
        let mut tasks = Vec::new();
        for i in 0..callers {
            let caller = connect(&router, url.as_deref(), &format!("realm{}", i % realms), codec).await;
            for _ in 0..in_flight {
                let caller = caller.clone();
                let ready = ready.clone();
                let start = start.clone();
                let argument = argument.clone();
                tasks.push(tokio::spawn(async move {
                    let warmup = WARMUP.div_ceil(in_flight);
                    for j in 0..warmup + calls / in_flight {
                        if j == warmup {
                            let go = start.notified();
                            ready.wait().await;
                            go.await;
                        }
                        let mut request = caller.call("echo");
                        if let Some(value) = &argument {
                            request = request.arg(value.clone());
                        }
                        let reply = request.await.unwrap();
                        assert!(reply.error.is_none(), "{:?}", reply.error.as_ref().map(|e| &e.uri));
                        if j == 0 {
                            assert_eq!(
                                reply.args.unwrap_or_default(),
                                argument.iter().cloned().collect::<Vec<_>>()
                            );
                        }
                    }
                }));
            }
            sessions.push(caller);
        }
        tokio::time::timeout(Duration::from_secs(30), ready.wait())
            .await
            .expect("Warmup failed");
        let begin = Instant::now();
        start.notify_waiters();
        for task in tasks {
            task.await.unwrap();
        }
        let elapsed = begin.elapsed().as_secs_f64();
        let total = callers * calls;
        println!(
            "{transport},{workers},{realms},{callees},{payload},{encoding},{in_flight},{total},{elapsed:.6},{:.0}",
            total as f64 / elapsed
        );
        if let Some(server) = server {
            server.close();
        }
        router.close();
    });
}

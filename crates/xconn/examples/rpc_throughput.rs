//! See benchmarks/rpc-throughput.md.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Barrier, Notify};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn::{
    Codec, Result as RpcResult, Value,
    client::Client,
    router::{RealmConfig, Router},
    server::Server,
    session::Session,
};

// Measure with the allocator of the xconn CLI. glibc is slow to free memory allocated on another thread.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const WARMUP: usize = 100;

async fn connect(router: &Router, url: Option<&str>, realm: &str, codec: Codec) -> Session {
    let auth = Box::new(AnonymousAuthenticator::default());
    let codec = Box::new(codec);
    match url {
        Some(url) => Client::new(codec, auth).connect(url, realm).await.unwrap(),
        None => router.connect(realm, codec, auth).await.unwrap(),
    }
}

async fn listen(router: &Router, transport: &str) -> Server {
    let addr = "127.0.0.1:0".parse().unwrap();
    match transport {
        "rs" => Server::rawsocket(router.clone(), addr).await.unwrap(),
        "ws" => Server::websocket(router.clone(), addr).await.unwrap(),
        #[cfg(feature = "yamux")]
        "yamux" => Server::yamux(router.clone(), addr).await.unwrap(),
        _ => panic!("Expected rs, ws or yamux (requires the yamux feature)"),
    }
}

fn create_router(realms: usize) -> Router {
    let router = Router::new();
    for i in 0..realms {
        router.add_realm(format!("realm{i}"), RealmConfig::default()).unwrap();
    }
    router
}

fn runtime(workers: &str) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers.parse().unwrap())
        .enable_all()
        .build()
        .unwrap()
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
            "Usage: rpc_throughput <memory|rs|ws|yamux|URL> <workers> <realms> <callees> <empty|int|bytes> <calls per caller> [json|msgpack|cbor] [in-flight per caller] [callers]"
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
        let router = create_router(if remote { 0 } else { realms });
        let server = if remote || transport == "memory" {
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
            let callee = connect(&router, url.as_deref(), &format!("realm{}", i % realms), codec).await;
            let registration = callee
                .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
                .option("invoke", "roundrobin")
                .await
                .unwrap();
            assert!(registration.error.is_none());
            sessions.push(callee);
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
                        assert!(reply.error.is_none());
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

//! Two in-process clients on opposite sides of a TCP cluster link. See docs/cluster.md.
use std::{
    fs,
    time::{Duration, Instant},
};
use xconn::{
    Codec, Result as RpcResult, Router, Value,
    cluster::{ClusterConfig, ClusterPeer},
};

fn config(node: u16) -> ClusterConfig {
    ClusterConfig::new(node, "benchmark", vec![1; 32], "127.0.0.1:0".parse().unwrap())
}

async fn ready(router: &Router, peer: u16) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while router.peer_state(peer).is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("cluster handshake timed out");
}

// The benchmark runs on one thread. Linux reports its CPU time in nanoseconds.
fn cpu() -> Option<u64> {
    fs::read_to_string("/proc/thread-self/schedstat")
        .ok()?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn rss() -> Option<u64> {
    let memory = fs::read_to_string("/proc/self/smaps_rollup").ok()?;
    memory
        .lines()
        .find(|line| line.starts_with("Rss:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

async fn memory() {
    let mut nodes = Vec::new();
    for id in 2..=33 {
        let (router, cluster) = Router::clustered(config(id)).await.unwrap();
        nodes.push((router, cluster));
    }
    // Measure the links separately from the listening routers.
    let mut settings = config(1);
    for (i, (_, cluster)) in nodes.iter().enumerate() {
        settings
            .peers
            .push(ClusterPeer::with_node(cluster.local_addr.to_string(), i as u16 + 2));
    }
    let before = rss().expect("memory measurement needs Linux smaps_rollup");
    let (router, _links) = Router::clustered(settings).await.unwrap();
    for (i, (peer, _)) in nodes.iter().enumerate() {
        ready(&router, i as u16 + 2).await;
        ready(peer, 1).await;
    }
    let delta = rss().unwrap().saturating_sub(before);
    println!(
        "Idle RSS per link (both ends, {} links): {:.1} KiB",
        nodes.len(),
        delta as f64 / nodes.len() as f64
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let arg = std::env::args().nth(1);
    if arg.as_deref() == Some("memory") {
        return memory().await;
    }
    let calls: usize = arg.map_or(10_000, |s| s.parse().expect("expected a call count or memory"));
    assert!(calls > 0);
    let (second, two) = Router::clustered(config(2)).await.unwrap();
    second.add_realm("bench", Default::default()).unwrap();
    let mut settings = config(1);
    settings
        .peers
        .push(ClusterPeer::with_node(two.local_addr.to_string(), 2));
    let (first, one) = Router::clustered(settings).await.unwrap();
    first.add_realm("bench", Default::default()).unwrap();
    ready(&first, 2).await;
    ready(&second, 1).await;
    let callee = second
        .connect_internal("bench", "callee", "trusted", Box::new(Codec::MsgPack))
        .await
        .unwrap();
    let caller = first
        .connect_internal("bench", "caller", "trusted", Box::new(Codec::MsgPack))
        .await
        .unwrap();
    let registration = callee
        .register("echo", |inv| async move { RpcResult::new(inv.args, inv.kwargs) })
        .send()
        .await
        .unwrap();
    assert!(registration.error.is_none());
    tokio::time::timeout(Duration::from_secs(5), async {
        while first.peer_state(2).unwrap().registrations.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let echo = || async {
        let reply = caller.call("echo").arg(1).send().await.unwrap();
        assert_eq!(reply.args.unwrap(), [Value::Int(1)]);
    };
    for _ in 0..100 {
        echo().await;
    }
    let mut samples = Vec::with_capacity(calls);
    let cpu_start = cpu();
    let start = Instant::now();
    for _ in 0..calls {
        let sent = Instant::now();
        echo().await;
        samples.push(sent.elapsed());
    }
    let elapsed = start.elapsed();
    let used = cpu_start.zip(cpu());
    samples.sort_unstable();
    let rate = calls as f64 / elapsed.as_secs_f64();
    println!("{calls} calls, {rate:.0} calls/s, {:.0} link messages/s", 2.0 * rate);
    println!(
        "p50 {:?}, p99 {:?}",
        samples[(calls - 1) / 2],
        samples[(calls - 1) * 99 / 100]
    );
    if let Some((before, after)) = used {
        println!(
            "CPU {:.1} ns/link message",
            (after - before) as f64 / (2.0 * calls as f64)
        );
    }
    one.shutdown().await;
    two.shutdown().await;
}

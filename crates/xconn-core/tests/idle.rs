//! Run alone in release mode. Live bytes exclude allocator metadata and unused pages.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    io::{BufRead, Write},
    process::{Command, Stdio},
    sync::atomic::{AtomicIsize, AtomicUsize, Ordering::Relaxed},
    time::{Duration, Instant},
};
use wampproto::authenticators::anonymous::AnonymousAuthenticator;
use xconn_core::{
    Codec,
    client::Client,
    joiner::{RawSocketJoiner, WebSocketJoiner},
    router::{RealmConfig, Router},
    server::Server,
};

// Compile out both atomic updates during throughput and latency runs.
const PROFILE: bool = option_env!("IDLE_TIMING_ONLY").is_none();
static LIVE: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct CountingAllocator;

// SAFETY: Every allocation and deallocation uses System with the original layout.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if PROFILE && !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
            record(layout.size(), 1);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if PROFILE {
            LIVE.fetch_sub(layout.size(), Relaxed);
            record(layout.size(), -1);
        }
        unsafe { System.dealloc(ptr, layout) }
    }
}

static HIST: [AtomicIsize; 16385] = [const { AtomicIsize::new(0) }; 16385];

fn record(size: usize, n: isize) {
    if let Some(v) = HIST.get(size) {
        v.fetch_add(n, Relaxed);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Linux release experiment with 10,000 TCP sessions. See docs/idle-memory.md"]
async fn idle() {
    let transport = std::env::var("TRANSPORT").unwrap();
    assert!(matches!(transport.as_str(), "ws" | "rs"));
    if std::env::var_os("IDLE_SERVER").is_some() {
        let router = Router::new()
            .with_slow_consumer_limits(1024 * 1024, Duration::from_secs(1))
            .unwrap();
        let initial = LIVE.load(Relaxed);
        for i in 0..100000 {
            router
                .add_realm(format!("realm{i:06}"), RealmConfig::default())
                .unwrap();
        }
        let addr = "127.0.0.1:0".parse().unwrap();
        let server = if transport == "ws" {
            Server::websocket(router.clone(), addr).await
        } else {
            Server::rawsocket(router.clone(), addr).await
        }
        .unwrap();
        let base = LIVE.load(Relaxed);
        let hist: Vec<_> = HIST.iter().map(|v| v.load(Relaxed)).collect();
        println!("READY {} {}", base - initial, server.local_addr);
        for line in std::io::stdin().lock().lines() {
            let line = line.unwrap();
            if PROFILE {
                let live = LIVE.load(Relaxed);
                let rss = std::fs::read_to_string("/proc/self/status").unwrap();
                println!(
                    "{line} live {} {} slow {}",
                    live - base,
                    rss.lines().find(|s| s.starts_with("VmRSS")).unwrap(),
                    router.slow_consumer_count()
                );
            } else {
                println!("{line} slow {}", router.slow_consumer_count());
            }
            // Check eviction while the stalled connection is still open on the client.
            let expected = u64::from(matches!(line.as_str(), "stalled" | "closed"));
            assert_eq!(router.slow_consumer_count(), expected);
            if line == "closed" {
                for i in 0..1000 {
                    assert!(router.sessions(&format!("realm{i:06}")).unwrap().is_empty());
                }
            }
            if line == "idle" {
                for i in 0..1000 {
                    assert_eq!(router.sessions(&format!("realm{i:06}")).unwrap().len(), 10);
                }
            }
            if PROFILE && line == "idle" {
                for (i, v) in HIST.iter().enumerate() {
                    let n = v.load(Relaxed) - hist[i];
                    if n > 5000 {
                        print!("{i}x{n} ");
                    }
                }
                println!();
            }
            println!("DONE");
        }
        return;
    }
    // A fixed client can drive different router builds or an affinity wrapper.
    let router =
        std::env::var_os("IDLE_ROUTER_BIN").unwrap_or_else(|| std::env::current_exe().unwrap().into_os_string());
    let mut child = Command::new(router)
        .args(["--ignored", "--exact", "idle", "--nocapture"])
        .env("IDLE_SERVER", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let addr = loop {
        let line = lines.next().unwrap().unwrap();
        if line.contains("READY") {
            println!("{line}");
            break line.split_whitespace().last().unwrap().to_owned();
        }
    };
    let uri = format!("{transport}://{addr}");
    let mut input = child.stdin.take().unwrap();
    let mut sample = |label: &str| {
        std::thread::sleep(Duration::from_millis(500));
        writeln!(input, "{label}").unwrap();
        for line in lines.by_ref() {
            let line = line.unwrap();
            if line == "DONE" {
                return;
            }
            println!("{line}");
        }
        panic!();
    };
    sample("base");
    let mut sessions = Vec::new();
    for i in 0..10000 {
        sessions.push(
            Client::new(Box::new(Codec::Json), Box::new(AnonymousAuthenticator::default()))
                .connect(&uri, &format!("realm{:06}", i / 10))
                .await
                .unwrap(),
        );
    }
    sample("idle");
    for chunk in sessions.chunks(10).take(32) {
        let registration = chunk[1]
            .register(
                "echo",
                |inv| async move { xconn_core::Result::new(inv.args, inv.kwargs) },
            )
            .await
            .unwrap();
        assert!(registration.error.is_none());
    }
    let calls = if PROFILE { 1_000 } else { 10_000 };
    for size in [32, 8192] {
        let mut lat = Vec::new();
        let start = Instant::now();
        let mut jobs = Vec::new();
        for s in sessions.iter().step_by(10).take(32) {
            let s = s.clone();
            jobs.push(tokio::spawn(async move {
                let mut times = Vec::with_capacity(calls);
                for _ in 0..calls {
                    let t = Instant::now();
                    let reply = s.call("echo").arg("x".repeat(size)).await.unwrap();
                    assert!(reply.error.is_none());
                    times.push(t.elapsed().as_micros());
                }
                times
            }));
        }
        for job in jobs {
            lat.extend(job.await.unwrap());
        }
        let rate = lat.len() as f64 / start.elapsed().as_secs_f64();
        lat.sort_unstable();
        println!(
            "{size} {rate:.0}/s p50 {} p99 {} us",
            lat[lat.len() / 2],
            lat[lat.len() * 99 / 100]
        );
    }
    sample("loaded");
    let auth = Box::new(AnonymousAuthenticator::default());
    let (stalled, _) = if transport == "ws" {
        WebSocketJoiner::new(Box::new(Codec::Json), auth)
            .join(&uri, "realm000000")
            .await
    } else {
        RawSocketJoiner::new(Box::new(Codec::Json), auth)
            .join(&uri, "realm000000")
            .await
    }
    .unwrap();
    stalled.write(br#"[32,1,{},"feed"]"#.to_vec()).await.unwrap();
    assert!(stalled.read().await.unwrap().starts_with(b"[33,"));
    let start = Instant::now();
    for _ in 0..4096 {
        let ack = sessions[0]
            .publish("feed")
            .arg("x".repeat(4096))
            .option("acknowledge", true)
            .send()
            .await
            .unwrap()
            .unwrap();
        assert!(ack.error.is_none());
    }
    println!("4096 publishes in {:?}", start.elapsed());
    sample("stalled");
    drop(stalled);
    for s in sessions {
        s.close().await.unwrap();
    }
    sample("closed");
    drop(input);
    assert!(child.wait().unwrap().success());
}

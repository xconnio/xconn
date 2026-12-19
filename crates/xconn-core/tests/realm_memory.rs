//! Run alone in release mode. Live bytes exclude allocator metadata and unused pages.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use wampproto::{authenticators::anonymous::AnonymousAuthenticator, broker::Broker, dealer::ConcurrentDealer};
use xconn_core::{
    Codec, Result as RpcResult,
    router::{RealmConfig, Router},
};

static LIVE: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

struct CountingAllocator;

// SAFETY: Every allocation and deallocation uses System with the original layout.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn footprint<T>(make: impl FnOnce() -> T) -> usize {
    let before = LIVE.load(Relaxed);
    let value = std::hint::black_box(make());
    size_of_val(&value) + (LIVE.load(Relaxed) - before)
}

#[tokio::test]
#[ignore = "release memory experiment"]
async fn realm_memory() {
    println!(
        "dealer {} broker {} config {}",
        footprint(|| ConcurrentDealer::new(false)),
        footprint(Broker::new),
        footprint(RealmConfig::default)
    );
    let router = Router::new();
    let base = LIVE.load(Relaxed);
    for i in 0..100_000 {
        router
            .add_realm(format!("realm{i:06}"), RealmConfig::default())
            .unwrap();
    }
    println!("empty {}", LIVE.load(Relaxed) - base);
    let mut sessions = Vec::new();
    for i in 0..1000 {
        let session = router
            .connect(
                &format!("realm{i:06}"),
                Box::new(Codec::Cbor),
                Box::new(AnonymousAuthenticator::default()),
            )
            .await
            .unwrap();
        let registration = session
            .register("service.ping", |_| async { RpcResult::default() })
            .await
            .unwrap();
        assert!(registration.error.is_none());
        let subscription = session.subscribe("service.events", |_| async {}).await.unwrap();
        assert!(subscription.error.is_none());
        sessions.push(session);
    }
    tokio::task::yield_now().await;
    println!("one percent connected {}", LIVE.load(Relaxed) - base);
    for session in &sessions {
        assert!(session.call("service.ping").send().await.unwrap().error.is_none());
    }
    tokio::task::yield_now().await;
    println!("after one RPC per connected realm {}", LIVE.load(Relaxed) - base);
    router.close();
}

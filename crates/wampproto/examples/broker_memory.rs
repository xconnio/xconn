//! See benchmarks/pubsub-throughput.md.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};
use wampproto::{
    broker::Broker,
    messages::{publish::Publish, subscribe::Subscribe},
    types::SessionDetails,
};

struct CountingAllocator;

static LIVE: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn main() {
    println!("topics,subscribers_per_topic,cold_bytes,warm_bytes,snapshot_bytes,warm_bytes_per_membership");
    for (topics, subscribers) in [(1, 100_000), (10_000, 10), (10, 100_000)] {
        let mut broker = Broker::new();
        for id in 1..=100_001 {
            broker
                .add_session(SessionDetails::new(
                    id,
                    "realm".into(),
                    format!("u{id}"),
                    "user".into(),
                    false,
                ))
                .unwrap();
        }
        let start = LIVE.load(Relaxed);
        for i in 0..topics {
            let subscribe = Subscribe {
                request_id: i + 1,
                topic: format!("topic.{i}"),
                options: Default::default(),
            };
            for j in 0..subscribers {
                let id = (i * subscribers + j) % 100_000 + 1;
                broker.receive_message(id, &subscribe).unwrap();
            }
        }
        let cold = LIVE.load(Relaxed) - start;
        for i in 0..topics {
            let publication = broker
                .receive_publish(
                    100_001,
                    Publish {
                        request_id: i + 1,
                        topic: format!("topic.{i}"),
                        options: Default::default(),
                        payload: Default::default(),
                    },
                )
                .unwrap();
            assert_eq!(publication.events[0].recipients.len(), subscribers as usize);
        }
        let warm = LIVE.load(Relaxed) - start;
        println!(
            "{topics},{subscribers},{cold},{warm},{},{:.2}",
            warm - cold,
            warm as f64 / (topics * subscribers) as f64
        );
    }
}

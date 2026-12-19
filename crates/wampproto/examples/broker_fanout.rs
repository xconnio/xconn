//! See benchmarks/pubsub-throughput.md.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Instant,
};
use wampproto::{
    broker::Broker,
    messages::{publish::Publish, subscribe::Subscribe, types::Value},
    types::SessionDetails,
};

struct CountingAllocator;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        BYTES.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn main() {
    println!("subscribers,case,ns_per_publish,allocations_per_publish,bytes_per_publish");
    for subscribers in [1, 1000] {
        let mut broker = Broker::new();
        for id in 1..=subscribers + 1 {
            broker
                .add_session(SessionDetails::new(
                    id,
                    "realm".into(),
                    format!("u{id}"),
                    "user".into(),
                    false,
                ))
                .unwrap();
            if id <= subscribers {
                broker
                    .receive_message(
                        id,
                        &Subscribe {
                            request_id: id,
                            options: Default::default(),
                            topic: "topic".into(),
                        },
                    )
                    .unwrap();
            }
        }
        for case in ["filtered_first", "unfiltered", "filtered_after"] {
            let mut times = Vec::with_capacity(101);
            let mut cost = (0, 0);
            for _ in 0..101 {
                // Prepare inputs before counting allocations in receive_publish.
                let messages: Vec<_> = (1..=1000)
                    .map(|request_id| Publish {
                        request_id,
                        topic: "topic".into(),
                        payload: Default::default(),
                        options: if case != "unfiltered" {
                            // Keep fan-out constant while exercising the filter.
                            [("exclude".into(), Value::List(vec![Value::Int(subscribers + 2)]))].into()
                        } else {
                            Default::default()
                        },
                    })
                    .collect();
                ALLOCATIONS.store(0, Relaxed);
                BYTES.store(0, Relaxed);
                let start = Instant::now();
                for message in messages {
                    black_box(broker.receive_publish(subscribers + 1, message).unwrap());
                }
                times.push(start.elapsed().as_nanos() / 1000);
                cost = (ALLOCATIONS.load(Relaxed) / 1000, BYTES.load(Relaxed) / 1000);
            }
            times.sort();
            println!("{subscribers},{case},{},{},{}", times[50], cost.0, cost.1);
        }
    }
}

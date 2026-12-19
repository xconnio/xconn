//! Run alone with --release --ignored --nocapture. Counts requested live heap bytes, excluding allocator overhead.
#![cfg(feature = "router")]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    time::Instant,
};
use wampproto::{
    dealer::ConcurrentDealer,
    messages::{
        register::Register, registered::Registered, types::Value, unregister::Unregister, unregistered::Unregistered,
    },
    types::SessionDetails,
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

fn register(dealer: &mut ConcurrentDealer, shape: &str, i: i64) -> i64 {
    let (policy, procedure) = match shape {
        "exact" | "prefix" => (shape, format!("rpc.{i:06}.run")),
        "trailing" => ("wildcard", format!("rpc.{i:06}.")),
        "leading" => ("wildcard", format!(".{i:06}.run")),
        "deep" => ("wildcard", format!("{i:06}.api..items.run")),
        _ => unreachable!(),
    };
    let reply = dealer
        .registration(
            1,
            Box::new(Register {
                request_id: i + 1,
                procedure,
                options: [("match".into(), Value::str(policy))].into(),
            }),
        )
        .unwrap();
    reply
        .message
        .as_any()
        .downcast_ref::<Registered>()
        .unwrap()
        .registration_id
}

fn unregister(dealer: &mut ConcurrentDealer, registration_id: i64) {
    let reply = dealer
        .registration(
            1,
            Box::new(Unregister {
                request_id: registration_id,
                registration_id,
            }),
        )
        .unwrap();
    assert!(reply.message.as_any().is::<Unregistered>());
}

#[test]
#[ignore = "release memory and timing experiment"]
fn rpc_churn() {
    subscription_cost();
    println!("shape count full_bytes ns_per_replacement churned_bytes one_left_bytes empty_bytes");
    for n in [1, 5, 10, 20, 50, 100, 256, 4096, 16384, 65536] {
        for shape in ["exact", "prefix", "trailing", "leading", "deep"] {
            let mut dealer = ConcurrentDealer::new(false);
            dealer
                .add_session(SessionDetails::new(
                    1,
                    "realm".into(),
                    "user".into(),
                    "role".into(),
                    false,
                ))
                .unwrap();
            let mut ids = Vec::with_capacity(n);
            let base = LIVE.load(Relaxed);
            let bytes = || LIVE.load(Relaxed) - base;
            for i in 0..n {
                ids.push(register(&mut dealer, shape, i as i64));
            }
            let full = bytes();
            let start = Instant::now();
            for i in 0..4096 {
                let id = &mut ids[i % n];
                unregister(&mut dealer, *id);
                *id = register(&mut dealer, shape, (n + i) as i64);
            }
            let ns = start.elapsed().as_nanos() / 4096;
            let churned = bytes();
            assert_eq!(dealer.registrations().count(), n);
            for &id in &ids[1..] {
                unregister(&mut dealer, id);
            }
            let one = bytes();
            unregister(&mut dealer, ids[0]);
            assert_eq!(dealer.registrations().count(), 0);
            println!("{shape} {n} {full} {ns} {churned} {one} {}", bytes());
        }
    }
}

// Keep this in the same test as RPC churn so no other test changes the heap counters.
fn subscription_cost() {
    use wampproto::{
        broker::Broker,
        messages::{publish::Publish, subscribe::Subscribe},
    };
    println!("policy patterns total_bytes exact_ns pattern_ns miss_ns");
    for policy in ["prefix", "wildcard"] {
        let mut broker = Broker::new();
        for id in 1..=2 {
            broker
                .add_session(SessionDetails::new(
                    id,
                    "realm".into(),
                    "user".into(),
                    "role".into(),
                    false,
                ))
                .unwrap();
        }
        let base = LIVE.load(Relaxed);
        let subscribe = |broker: &mut Broker, request_id, topic, policy| {
            broker
                .receive_message(
                    1,
                    &Subscribe {
                        request_id,
                        topic,
                        options: [("match".into(), Value::str(policy))].into(),
                    },
                )
                .unwrap();
        };
        for i in 0..10000 {
            subscribe(&mut broker, i + 1, format!("rpc.{i:05}.run"), "exact");
        }
        let mut previous = 0;
        for n in [0, 1, 5, 10, 20, 50, 100] {
            for i in previous..n {
                subscribe(&mut broker, 10001 + i, format!("svc.{i:03}."), policy);
            }
            previous = n;
            let bytes = LIVE.load(Relaxed) - base;
            let mut publish = |topic: &str, hits| {
                let start = Instant::now();
                for request_id in 1..=10000 {
                    let out = broker
                        .receive_publish(
                            2,
                            Publish {
                                request_id,
                                topic: topic.into(),
                                options: Default::default(),
                                payload: Default::default(),
                            },
                        )
                        .unwrap();
                    assert_eq!(out.events.len(), hits);
                }
                start.elapsed().as_nanos() / 10000
            };
            println!(
                "{policy} {n} {bytes} {} {} {}",
                publish("rpc.09999.run", 1),
                publish("svc.000.run", usize::from(n > 0)),
                publish("svc.999.run", 0)
            );
        }
    }
}

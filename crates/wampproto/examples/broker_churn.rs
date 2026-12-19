//! See benchmarks/pubsub-throughput.md.
use rand::{SeedableRng, rngs::SmallRng, seq::SliceRandom};
use std::time::{Duration, Instant};
use wampproto::{
    broker::Broker,
    messages::{publish::Publish, subscribe::Subscribe, unsubscribe::Unsubscribe},
    types::SessionDetails,
};

fn main() {
    println!("subscribers,churn_ns,held_churn_ns,mixed_ns,random_disconnect_ms,ascending_disconnect_ms");
    for n in [1_000, 10_000, 100_000] {
        let mut ids: Vec<_> = (1..=n).collect();
        ids.shuffle(&mut SmallRng::seed_from_u64(42));
        let subscribe = Subscribe {
            request_id: 1,
            options: Default::default(),
            topic: "topic".into(),
        };
        let setup = || {
            let mut broker = Broker::new();
            for id in 1..=n {
                broker
                    .add_session(SessionDetails::new(
                        id,
                        "realm".into(),
                        format!("u{id}"),
                        "user".into(),
                        false,
                    ))
                    .unwrap();
                broker.receive_message(id, &subscribe).unwrap();
            }
            broker
        };
        let mut broker = setup();
        let subscription_id = broker.subscriptions().next().unwrap().id;
        let unsubscribe = Unsubscribe {
            request_id: 2,
            subscription_id,
        };
        let churn = |broker: &mut Broker, id| {
            broker.receive_message(id, &unsubscribe).unwrap();
            broker.receive_message(id, &subscribe).unwrap();
        };
        let start = Instant::now();
        for &id in ids.iter().cycle().take(10_000) {
            churn(&mut broker, id);
        }
        let normal = start.elapsed().as_nanos() / 10_000;

        let publish = |broker: &mut Broker| {
            broker
                .receive_publish(
                    1,
                    Publish {
                        request_id: 3,
                        options: Default::default(),
                        topic: "topic".into(),
                        payload: Default::default(),
                    },
                )
                .unwrap()
        };
        // Hold a fresh snapshot across each pair, excluding publish and drop time.
        let mut held = Duration::ZERO;
        for &id in &ids[..500] {
            let publication = publish(&mut broker);
            let start = Instant::now();
            churn(&mut broker, id);
            held += start.elapsed();
            assert_eq!(publication.events[0].recipients.len(), n as usize - 1);
        }
        // Invalidate the snapshot before every publish.
        let start = Instant::now();
        for &id in &ids[..500] {
            churn(&mut broker, id);
            std::hint::black_box(publish(&mut broker));
        }
        let mixed = start.elapsed().as_nanos() / 500;
        assert_eq!(
            broker.subscription(subscription_id).unwrap().subscribers.len(),
            n as usize
        );
        let random = disconnect(broker, &ids);
        ids.sort_unstable();
        let ascending = disconnect(setup(), &ids);
        println!(
            "{n},{normal},{},{mixed},{random:.3},{ascending:.3}",
            held.as_nanos() / 500
        );
    }
}

fn disconnect(mut broker: Broker, ids: &[i64]) -> f64 {
    let start = Instant::now();
    for &id in ids {
        broker.remove_session(id).unwrap();
    }
    let elapsed = start.elapsed();
    assert!(!broker.has_subscription("topic"));
    elapsed.as_secs_f64() * 1000.0
}

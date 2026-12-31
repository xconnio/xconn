use super::{ConnectionLimits, ConnectionSlot, OpenConnections};
use std::{
    net::IpAddr,
    sync::{Arc, Barrier},
};

fn limits(total: Option<usize>, per_address: Option<usize>) -> impl Fn(Option<&str>) -> Option<ConnectionSlot> {
    let open = Arc::new(OpenConnections::default());
    move |ip| ConnectionLimits { total, per_address }.reserve(&open, ip.map(|ip| ip.parse::<IpAddr>().unwrap()))
}

#[test]
fn addresses_are_counted_separately_and_within_the_total() {
    let admit = limits(Some(4), Some(2));
    let first = [admit(Some("192.0.2.1")).unwrap(), admit(Some("192.0.2.1")).unwrap()];
    assert!(admit(Some("192.0.2.1")).is_none());
    // The same client over a dual-stack listener.
    assert!(admit(Some("::ffff:192.0.2.1")).is_none());

    let _other = admit(Some("2001:db8:0:1::1")).unwrap();
    // A connection without an address counts only towards the total.
    let _unix = admit(None).unwrap();
    assert!(admit(None).is_none());
    assert!(admit(Some("192.0.2.3")).is_none());

    drop(first);
    let _same_network = admit(Some("2001:db8:0:1:ffff::2")).unwrap();
    assert!(admit(Some("2001:db8:0:1::3")).is_none());
    assert!(admit(Some("192.0.2.1")).is_some());
}

#[test]
fn closed_connections_leave_nothing_behind() {
    let open = Arc::new(OpenConnections::default());
    let limits = ConnectionLimits {
        total: None,
        per_address: Some(1),
    };
    let slots: Vec<_> = (0..1000)
        .map(|n| {
            limits
                .reserve(&open, Some(IpAddr::from(std::net::Ipv4Addr::from_bits(n))))
                .unwrap()
        })
        .collect();
    assert!(limits.reserve(&open, slots[0].client()).is_none());
    drop(slots);
    let counts = open.0.lock().unwrap();
    assert_eq!((counts.total, counts.by_address.len()), (0, 0));
}

#[test]
fn simultaneous_connections_never_exceed_a_limit() {
    for (total, per_address) in [(Some(10), None), (None, Some(10))] {
        let admit = limits(total, per_address);
        let (start, finish) = (Barrier::new(8), Barrier::new(8));
        let admitted: usize = std::thread::scope(|scope| {
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        let slots: Vec<_> = (0..10).filter_map(|_| admit(Some("192.0.2.1"))).collect();
                        // Keep the slots until every thread has tried.
                        finish.wait();
                        slots.len()
                    })
                })
                .collect();
            threads.into_iter().map(|thread| thread.join().unwrap()).sum()
        });
        assert_eq!(admitted, 10);
    }
}

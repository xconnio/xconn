use super::{AddressLimiter, MAX_ADDRESSES, RateLimit, TokenBucket};
use std::{
    net::{IpAddr, Ipv4Addr},
    time::{Duration, Instant},
};

fn bucket(per_second: u32, burst: u32) -> (TokenBucket, Instant) {
    let start = Instant::now();
    (TokenBucket::new(RateLimit::per_second(per_second, burst), start), start)
}

fn take_all(bucket: &mut TokenBucket, now: Instant) -> usize {
    std::iter::repeat_with(|| bucket.take(now))
        .take_while(|taken| *taken)
        .count()
}

#[test]
fn starts_full_and_refills_continuously() {
    let (mut bucket, start) = bucket(10, 3);
    assert_eq!(take_all(&mut bucket, start), 3);

    // Refused attempts keep the partial refill.
    assert!(!bucket.take(start + Duration::from_millis(50)));
    assert!(!bucket.take(start + Duration::from_nanos(99_999_999)));
    assert!(bucket.take(start + Duration::from_millis(100)));
    assert!(!bucket.take(start + Duration::from_millis(100)));
}

#[test]
fn refill_stops_at_the_burst_capacity() {
    let (mut bucket, start) = bucket(10, 3);
    assert_eq!(take_all(&mut bucket, start), 3);
    assert_eq!(take_all(&mut bucket, start + Duration::from_secs(3600)), 3);
}

#[test]
fn a_rate_that_does_not_divide_a_second_loses_nothing() {
    let (mut bucket, start) = bucket(3, 3);
    assert_eq!(take_all(&mut bucket, start), 3);
    // Many small refills add up to exactly one second's worth.
    let taken = (1..=1000)
        .filter(|ms| bucket.take(start + Duration::from_millis(*ms)))
        .count();
    assert_eq!(taken, 3);
}

#[test]
fn a_rate_per_minute_refills_continuously() {
    let start = Instant::now();
    let mut bucket = TokenBucket::new(RateLimit::per_minute(10, 10), start);
    assert_eq!(take_all(&mut bucket, start), 10);
    assert!(!bucket.take(start + Duration::from_nanos(5_999_999_999)));
    assert!(bucket.take(start + Duration::from_secs(6)));
    assert!(!bucket.take(start + Duration::from_secs(6)));
    assert_eq!(take_all(&mut bucket, start + Duration::from_secs(36)), 5);
}

#[test]
fn the_largest_limits_do_not_overflow() {
    let (mut bucket, start) = bucket(u32::MAX, u32::MAX);
    assert!(bucket.take(start));
    assert!(bucket.take(start + Duration::from_secs(u64::from(u32::MAX))));
}

fn limiter(per_second: u32, burst: u32) -> (AddressLimiter, Instant) {
    let limit = RateLimit::per_second(per_second, burst);
    (AddressLimiter::new(limit, "a connection"), Instant::now())
}

fn ip(ip: &str) -> IpAddr {
    ip.parse().unwrap()
}

#[test]
fn addresses_have_their_own_allowance() {
    let (limiter, start) = limiter(20, 2);
    for _ in 0..2 {
        assert!(limiter.allow(ip("192.0.2.1"), start));
    }
    assert!(!limiter.allow(ip("192.0.2.1"), start));
    assert!(limiter.allow(ip("192.0.2.2"), start));

    // One attempt is restored every 50 ms.
    assert!(!limiter.allow(ip("192.0.2.1"), start + Duration::from_millis(49)));
    assert!(limiter.allow(ip("192.0.2.1"), start + Duration::from_millis(50)));
    assert!(!limiter.allow(ip("192.0.2.1"), start + Duration::from_millis(50)));
}

#[test]
fn addresses_of_one_client_share_an_allowance() {
    let (limiter, start) = limiter(1, 1);
    assert!(limiter.allow(ip("192.0.2.1"), start));
    assert!(!limiter.allow(ip("::ffff:192.0.2.1"), start));

    assert!(limiter.allow(ip("2001:db8:0:1::1"), start));
    assert!(!limiter.allow(ip("2001:db8:0:1:ffff::2"), start));
    assert!(limiter.allow(ip("2001:db8:0:2::1"), start));
}

#[test]
fn a_full_table_refuses_new_addresses_and_keeps_restrictions() {
    let (limiter, start) = limiter(1, 1);
    let address = |n: usize| IpAddr::from(Ipv4Addr::from_bits(n as u32));
    for n in 0..MAX_ADDRESSES {
        assert!(limiter.allow(address(n), start));
    }
    assert!(!limiter.allow(address(MAX_ADDRESSES), start));
    assert!(!limiter.allow(address(0), start), "the restriction was reset");
    assert_eq!(limiter.state.lock().unwrap().buckets.len(), MAX_ADDRESSES);

    // Every bucket is full again a second later, so all of them are forgotten.
    let later = start + Duration::from_secs(1);
    assert!(limiter.allow(address(MAX_ADDRESSES), later));
    assert_eq!(limiter.state.lock().unwrap().buckets.len(), 1);
}

#[test]
fn simultaneous_attempts_never_exceed_the_burst() {
    let (limiter, start) = limiter(1, 100);
    let allowed: usize = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| (0..100).filter(|_| limiter.allow(ip("192.0.2.1"), start)).count()))
            .collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).sum()
    });
    assert_eq!(allowed, 100);
}

use super::{MessageRateLimit, TokenBucket};
use std::time::{Duration, Instant};

fn bucket(per_second: u32, burst: u32) -> (TokenBucket, Instant) {
    let start = Instant::now();
    (TokenBucket::new(MessageRateLimit { per_second, burst }, start), start)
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
fn the_largest_limits_do_not_overflow() {
    let (mut bucket, start) = bucket(u32::MAX, u32::MAX);
    assert!(bucket.take(start));
    assert!(bucket.take(start + Duration::from_secs(u64::from(u32::MAX))));
}

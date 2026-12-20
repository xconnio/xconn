use std::time::{Duration, Instant};
use xconn_cluster::liveness::{Action, DEAD_AFTER, Liveness, MAX_TIMING, PING_INTERVAL};

const MS: Duration = Duration::from_millis(1);

#[test]
fn idle_link_pings_at_the_interval() {
    let start = Instant::now();
    let mut live = Liveness::new(start);
    assert_eq!(live.poll(start), Action::Wait);
    assert_eq!(live.deadline(), start + PING_INTERVAL);
    assert_eq!(live.poll(start + PING_INTERVAL - MS), Action::Wait);
    assert_eq!(live.poll(start + PING_INTERVAL), Action::Ping(1));
    // The ping counts as sent.
    assert_eq!(live.poll(start + PING_INTERVAL), Action::Wait);
    assert_eq!(live.deadline(), start + 2 * PING_INTERVAL);
    assert_eq!(live.poll(start + 2 * PING_INTERVAL), Action::Ping(2));
}

#[test]
fn busy_link_sends_no_pings() {
    let start = Instant::now();
    let mut live = Liveness::new(start);
    for step in 1..10 {
        let now = start + step * PING_INTERVAL / 2;
        live.sent(now);
        live.received(now);
        assert_eq!(live.poll(now), Action::Wait);
    }
}

#[test]
fn silent_peer_is_dead() {
    let start = Instant::now();
    let mut live = Liveness::new(start);
    let mut now = start;
    // Our own pings keep going out, but nothing comes back.
    while now < start + DEAD_AFTER - MS {
        now += PING_INTERVAL.min(start + DEAD_AFTER - MS - now);
        assert_ne!(live.poll(now), Action::Dead);
    }
    assert_eq!(live.poll(start + DEAD_AFTER), Action::Dead);
}

#[test]
fn received_frames_keep_the_link_alive() {
    let start = Instant::now();
    let mut live = Liveness::new(start);
    live.received(start + DEAD_AFTER - MS);
    assert_ne!(live.poll(start + DEAD_AFTER), Action::Dead);
    assert_eq!(live.poll(start + 2 * DEAD_AFTER - MS), Action::Dead);
}

#[test]
fn deadline_is_the_earlier_of_ping_and_death() {
    let start = Instant::now();
    let mut live = Liveness::with_timing(start, Duration::from_secs(3), Duration::from_secs(10)).unwrap();
    assert_eq!(live.deadline(), start + Duration::from_secs(3));
    // After a write at 9 s the next ping is due at 12 s, but the link is dead at 10 s.
    live.sent(start + Duration::from_secs(9));
    assert_eq!(live.deadline(), start + Duration::from_secs(10));
}

#[test]
fn invalid_timings_are_refused() {
    let now = Instant::now();
    let second = Duration::from_secs(1);
    assert!(Liveness::with_timing(now, Duration::ZERO, DEAD_AFTER).is_none());
    assert!(Liveness::with_timing(now, second, second).is_none());
    assert!(Liveness::with_timing(now, 2 * second, second).is_none());
    assert!(Liveness::with_timing(now, second, MAX_TIMING + second).is_none());
    assert!(Liveness::with_timing(now, second, Duration::MAX).is_none());
    let live = Liveness::with_timing(now, MAX_TIMING - second, MAX_TIMING).unwrap();
    assert_eq!(live.deadline(), now + MAX_TIMING - second);
}

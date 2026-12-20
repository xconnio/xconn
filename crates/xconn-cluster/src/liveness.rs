//! Link liveness. A side sends `Ping` only when it has sent nothing for a while, and counts the
//! link as dead when it has received nothing for longer. Any frame counts, so a busy link sends no
//! pings at all.
use std::time::{Duration, Instant};

pub const PING_INTERVAL: Duration = Duration::from_secs(2);
pub const DEAD_AFTER: Duration = Duration::from_secs(6);
/// Longest timing [`Liveness::with_timing`] accepts.
pub const MAX_TIMING: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Wait,
    /// Send `Ping` with this token.
    Ping(u64),
    /// Nothing arrived for too long: close the link.
    Dead,
}

#[derive(Debug, Clone)]
pub struct Liveness {
    interval: Duration,
    dead_after: Duration,
    last_received: Instant,
    last_sent: Instant,
    token: u64,
}

impl Liveness {
    pub fn new(now: Instant) -> Self {
        Liveness::with_timing(now, PING_INTERVAL, DEAD_AFTER).expect("the defaults are valid")
    }

    /// `None` unless `0 < interval < dead_after <= MAX_TIMING`. A zero interval would ping on every
    /// poll, and a link must get the chance to ping before it counts as dead.
    pub fn with_timing(now: Instant, interval: Duration, dead_after: Duration) -> Option<Self> {
        if interval.is_zero() || interval >= dead_after || dead_after > MAX_TIMING {
            return None;
        }
        Some(Liveness {
            interval,
            dead_after,
            last_received: now,
            last_sent: now,
            token: 0,
        })
    }

    /// Call after every read that returned bytes, even part of a frame, so a large frame on a slow
    /// link keeps the link alive while it arrives.
    #[inline]
    pub fn received(&mut self, now: Instant) {
        self.last_received = now;
    }

    /// Call after a write.
    #[inline]
    pub fn sent(&mut self, now: Instant) {
        self.last_sent = now;
    }

    /// What to do now. A returned `Ping` counts as sent.
    pub fn poll(&mut self, now: Instant) -> Action {
        if now.saturating_duration_since(self.last_received) >= self.dead_after {
            return Action::Dead;
        }
        if now.saturating_duration_since(self.last_sent) >= self.interval {
            self.last_sent = now;
            self.token = self.token.wrapping_add(1);
            return Action::Ping(self.token);
        }
        Action::Wait
    }

    /// When `poll` next has something to do.
    pub fn deadline(&self) -> Instant {
        (self.last_received + self.dead_after).min(self.last_sent + self.interval)
    }
}

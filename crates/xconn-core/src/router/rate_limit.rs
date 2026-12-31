//! Limits on incoming messages per session and connection attempts per client address.
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv6Addr},
    sync::Mutex,
    time::{Duration, Instant},
};

/// Tokens are counted in billionths, so a rate per second refills a whole number per nanosecond.
const TOKEN: u64 = 1_000_000_000;

/// The most addresses tracked at once. The table takes a few megabytes when full.
const MAX_ADDRESSES: usize = 65_536;

/// The least time between two scans for idle addresses, and between two warnings.
const MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
pub(super) struct RateLimit {
    pub(super) per_second: u32,
    pub(super) burst: u32,
}

impl RateLimit {
    fn capacity(self) -> u64 {
        u64::from(self.burst) * TOKEN
    }
}

/// Starts full and refills continuously up to the burst capacity.
pub(super) struct TokenBucket {
    limit: RateLimit,
    available: u64,
    updated: Instant,
}

impl TokenBucket {
    pub(super) fn new(limit: RateLimit, now: Instant) -> Self {
        Self {
            limit,
            available: limit.capacity(),
            updated: now,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.updated).as_nanos();
        let refilled = u128::from(self.available) + elapsed * u128::from(self.limit.per_second);
        // The capacity fits in u64, so the smaller of the two does as well.
        self.available = refilled.min(u128::from(self.limit.capacity())) as u64;
        self.updated = self.updated.max(now);
    }

    /// Take one token, or return false if none is available.
    pub(super) fn take(&mut self, now: Instant) -> bool {
        self.refill(now);
        match self.available.checked_sub(TOKEN) {
            Some(rest) => {
                self.available = rest;
                true
            }
            None => false,
        }
    }

    fn is_full(&mut self, now: Instant) -> bool {
        self.refill(now);
        self.available == self.limit.capacity()
    }
}

/// A token bucket for each client address, shared by every listener of a router.
pub(super) struct ConnectionLimiter {
    limit: RateLimit,
    state: Mutex<Addresses>,
}

#[derive(Default)]
struct Addresses {
    buckets: HashMap<IpAddr, TokenBucket>,
    swept: Option<Instant>,
    warned: Option<Instant>,
}

/// Whether `MIN_INTERVAL` has passed since `last`. Records `now` if so.
fn due(last: &mut Option<Instant>, now: Instant) -> bool {
    let due = last.is_none_or(|last| now.saturating_duration_since(last) >= MIN_INTERVAL);
    if due {
        *last = Some(now);
    }
    due
}

/// A client usually controls a whole IPv6 /64 network, so its addresses share a bucket.
fn client_network(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64)).into(),
        ip => ip,
    }
}

impl ConnectionLimiter {
    pub(super) fn new(limit: RateLimit) -> Self {
        Self {
            limit,
            state: Mutex::default(),
        }
    }

    /// Charge `ip` for a connection attempt, or return false if it has to be refused.
    pub(super) fn allow(&self, ip: IpAddr, now: Instant) -> bool {
        let network = client_network(ip);
        let mut state = self.state.lock().unwrap();
        let state = &mut *state;
        // A full bucket is the same as a new one, so forgetting it resets no restriction.
        if due(&mut state.swept, now) {
            state.buckets.retain(|_, bucket| !bucket.is_full(now));
        }

        let reason = if let Some(bucket) = state.buckets.get_mut(&network) {
            if bucket.take(now) {
                return true;
            }
            "its address exceeded the connection rate limit"
        } else if state.buckets.len() < MAX_ADDRESSES {
            let mut bucket = TokenBucket::new(self.limit, now);
            bucket.take(now);
            state.buckets.insert(network, bucket);
            return true;
        } else {
            "too many addresses are being tracked"
        };
        if due(&mut state.warned, now) {
            tracing::warn!(%ip, "refused a connection: {reason}");
        }
        false
    }
}

#[cfg(test)]
#[path = "../../tests/internal/rate_limit.rs"]
mod tests;

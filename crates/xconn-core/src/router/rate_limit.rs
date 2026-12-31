//! Limits on incoming messages per session, and on connections and authentication per client address.
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv6Addr},
    sync::Mutex,
    time::{Duration, Instant},
};

/// The parts a token is counted in, so a rate per minute refills a whole number per nanosecond.
const TOKEN: u128 = 60_000_000_000;

/// The most addresses tracked at once. The table takes about 10 MB when full.
const MAX_ADDRESSES: usize = 65_536;

/// The least time between two scans for idle addresses, and between two warnings.
const MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
pub(super) struct RateLimit {
    per_minute: u64,
    burst: u32,
}

impl RateLimit {
    pub(super) fn per_second(rate: u32, burst: u32) -> Self {
        Self {
            per_minute: u64::from(rate) * 60,
            burst,
        }
    }

    pub(super) fn per_minute(rate: u32, burst: u32) -> Self {
        Self {
            per_minute: rate.into(),
            burst,
        }
    }

    fn capacity(self) -> u128 {
        u128::from(self.burst) * TOKEN
    }
}

/// Starts full and refills continuously up to the burst capacity.
pub(super) struct TokenBucket {
    limit: RateLimit,
    available: u128,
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
        let refilled = self.available + elapsed * u128::from(self.limit.per_minute);
        self.available = refilled.min(self.limit.capacity());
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
pub(super) struct AddressLimiter {
    limit: RateLimit,
    /// What is limited, for the log.
    kind: &'static str,
    state: Mutex<Addresses>,
}

#[derive(Default)]
struct Addresses {
    buckets: HashMap<IpAddr, TokenBucket>,
    swept: Option<Instant>,
    warned: Option<Instant>,
}

/// Whether `MIN_INTERVAL` has passed since `last`. Records `now` if so.
pub(super) fn due(last: &mut Option<Instant>, now: Instant) -> bool {
    let due = last.is_none_or(|last| now.saturating_duration_since(last) >= MIN_INTERVAL);
    if due {
        *last = Some(now);
    }
    due
}

/// A client usually controls a whole IPv6 /64 network, so its addresses count as one.
pub(super) fn client_network(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => Ipv6Addr::from_bits(ip.to_bits() & (u128::MAX << 64)).into(),
        ip => ip,
    }
}

impl AddressLimiter {
    pub(super) fn new(limit: RateLimit, kind: &'static str) -> Self {
        Self {
            limit,
            kind,
            state: Mutex::default(),
        }
    }

    /// Charge `ip` for an attempt, or return false if it has to be refused.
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
            "its address exceeded the rate limit"
        } else if state.buckets.len() < MAX_ADDRESSES {
            let mut bucket = TokenBucket::new(self.limit, now);
            bucket.take(now);
            state.buckets.insert(network, bucket);
            return true;
        } else {
            "too many addresses are being tracked"
        };
        if due(&mut state.warned, now) {
            tracing::warn!(%ip, "refused {}: {reason}", self.kind);
        }
        false
    }
}

#[cfg(test)]
#[path = "../../tests/internal/rate_limit.rs"]
mod tests;

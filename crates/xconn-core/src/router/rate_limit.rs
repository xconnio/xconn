//! Per-session limit on incoming messages.
use std::time::Instant;

/// Tokens are counted in billionths, so a rate per second refills a whole number per nanosecond.
const TOKEN: u64 = 1_000_000_000;

#[derive(Clone, Copy)]
pub(super) struct MessageRateLimit {
    pub(super) per_second: u32,
    pub(super) burst: u32,
}

/// Starts full and refills continuously up to the burst capacity.
pub(super) struct TokenBucket {
    limit: MessageRateLimit,
    available: u64,
    updated: Instant,
}

impl TokenBucket {
    pub(super) fn new(limit: MessageRateLimit, now: Instant) -> Self {
        Self {
            limit,
            available: u64::from(limit.burst) * TOKEN,
            updated: now,
        }
    }

    /// Take one token, or return false if none is available.
    pub(super) fn take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.updated).as_nanos();
        let refilled = u128::from(self.available) + elapsed * u128::from(self.limit.per_second);
        // The capacity fits in u64, so the smaller of the two does as well.
        self.available = refilled.min(u128::from(self.limit.burst) * u128::from(TOKEN)) as u64;
        self.updated = now;
        match self.available.checked_sub(TOKEN) {
            Some(rest) => {
                self.available = rest;
                true
            }
            None => false,
        }
    }
}

#[cfg(test)]
#[path = "../../tests/internal/rate_limit.rs"]
mod tests;

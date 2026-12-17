use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct PasswordAttempts {
    started: Option<Instant>,
    counts: HashMap<String, u8>,
}

impl PasswordAttempts {
    pub(super) fn admit(&mut self, authid: &str) -> bool {
        self.expire();
        let account = authid.trim().to_lowercase();
        if self.counts.len() >= 100_000 && !self.counts.contains_key(&account) {
            return false;
        }
        let count = self.counts.entry(account).or_default();
        if *count >= 20 {
            return false;
        }
        *count += 1;
        true
    }

    /// Whether `key` has used up its attempts, without counting one.
    pub(super) fn exhausted(&mut self, key: &str) -> bool {
        self.expire();
        self.counts
            .get(&key.trim().to_lowercase())
            .is_some_and(|count| *count >= 20)
    }

    fn expire(&mut self) {
        if self
            .started
            .is_none_or(|start| start.elapsed() >= Duration::from_secs(15 * 60))
        {
            self.started = Some(Instant::now());
            self.counts.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_password_window_does_not_reset_account_limits() {
        let mut attempts = PasswordAttempts {
            started: Some(Instant::now()),
            counts: (0..100_000).map(|account| (account.to_string(), 20)).collect(),
        };
        assert!(!attempts.admit("new-account"));
        assert!(!attempts.admit(" 0 "));
        assert_eq!(attempts.counts.len(), 100_000);

        attempts.started = Some(Instant::now() - Duration::from_secs(15 * 60));
        assert!(attempts.admit("0"));
        assert_eq!(attempts.counts.len(), 1);
    }

    #[test]
    fn exhausted_counts_no_attempt() {
        let mut attempts = PasswordAttempts::default();
        for _ in 0..19 {
            attempts.admit("realm");
        }
        assert!(!attempts.exhausted("realm"));
        assert!(!attempts.exhausted("realm"));
        attempts.admit("realm");
        assert!(attempts.exhausted("realm"));
    }
}

use crate::error::{IamError, OTP_COOLDOWN, OTP_LIMIT_EXCEEDED};
use crate::model::{OtpState, Timestamp, after};
use sha2::{Digest, Sha256};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct OtpPolicy {
    /// Digits in a code, at most 18.
    pub length: u32,
    pub ttl: Duration,
    pub cooldown: Duration,
    pub max_sends: u32,
    pub send_window: Duration,
    /// Wrong guesses allowed before a new code must be requested, or for a fixed code,
    /// before the send window must end.
    pub max_attempts: u32,
}

impl Default for OtpPolicy {
    fn default() -> Self {
        Self {
            length: 6,
            ttl: Duration::from_secs(5 * 60),
            cooldown: Duration::from_secs(60),
            max_sends: 3,
            send_window: Duration::from_secs(60 * 60),
            max_attempts: 5,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Check {
    Valid(Spent),
    Invalid,
    /// Too many wrong guesses: the state is left as it is.
    Locked,
}

/// Issues a code: `fixed`, if given, in place of a random one. A fixed code has no send
/// limits and does not count towards them. As it never changes, a new request does not clear
/// its wrong guesses: only the end of the send window or a valid code does.
pub(crate) fn issue(
    state: &mut OtpState,
    policy: &OtpPolicy,
    fixed: Option<&str>,
    now: Timestamp,
) -> Result<String, IamError> {
    if let (None, Some(last_sent_at)) = (fixed, state.last_sent_at) {
        let cooldown_ends_at = after(last_sent_at, policy.cooldown);
        if now < cooldown_ends_at {
            let retry_after = (cooldown_ends_at - now + 999) / 1000;
            return Err(IamError::new(
                OTP_COOLDOWN,
                format!("Please wait {retry_after}s before requesting another code"),
            ));
        }
    }

    let window_ends_at = state
        .window_started_at
        .map(|started| after(started, policy.send_window));
    match window_ends_at {
        Some(ends_at) if now < ends_at => {
            let (limited, what) = match fixed {
                Some(_) => (state.verify_attempts >= policy.max_attempts, "incorrect attempts"),
                None => (state.send_count >= policy.max_sends, "code requests"),
            };
            if limited {
                let retry_after = (ends_at - now + 999) / 1000;
                return Err(IamError::new(
                    OTP_LIMIT_EXCEEDED,
                    format!("Too many {what}, try again in {retry_after}s"),
                ));
            }
        }
        _ => {
            state.window_started_at = Some(now);
            state.send_count = 0;
            state.verify_attempts = 0;
        }
    }

    let code = match fixed {
        Some(code) => code.to_owned(),
        None => generate(policy.length)?,
    };
    state.code_hash = Some(hash(&code));
    state.expires_at = Some(after(now, policy.ttl));
    if fixed.is_none() {
        state.last_sent_at = Some(now);
        state.send_count += 1;
        state.verify_attempts = 0;
    }
    Ok(code)
}

/// The send counters survive a valid code, so using one does not reset the send limit.
pub(crate) fn check(state: &mut OtpState, policy: &OtpPolicy, code: &str, now: Timestamp) -> Check {
    if state.verify_attempts >= policy.max_attempts {
        return Check::Locked;
    }
    // Without a live code no guess can succeed, so none is counted.
    if state.expires_at.is_none_or(|expires_at| now > expires_at) {
        return Check::Invalid;
    }
    let valid = state
        .code_hash
        .as_deref()
        .is_some_and(|stored| crate::constant_time_eq(stored.as_bytes(), hash(code).as_bytes()));
    if !valid {
        state.verify_attempts += 1;
        return Check::Invalid;
    }
    let spent = Spent {
        code_hash: state.code_hash.take().unwrap_or_default(),
        expires_at: state.expires_at.take().unwrap_or_default(),
    };
    state.verify_attempts = 0;
    Check::Valid(spent)
}

/// A consumed code, kept so it can be given back if the step it allowed fails.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Spent {
    code_hash: String,
    expires_at: Timestamp,
}

/// Puts a consumed code back, unless a newer one was issued meanwhile.
pub(crate) fn restore(state: &mut OtpState, spent: &Spent) -> bool {
    if state.code_hash.is_some() {
        return false;
    }
    state.code_hash = Some(spent.code_hash.clone());
    state.expires_at = Some(spent.expires_at);
    true
}

fn generate(length: u32) -> Result<String, IamError> {
    let length = length.clamp(1, 18);
    let value = u64::from_le_bytes(crate::random_bytes::<8>()?) % 10u64.pow(length);
    Ok(format!("{value:0width$}", width = length as usize))
}

fn hash(code: &str) -> String {
    hex::encode(Sha256::digest(code.as_bytes()))
}

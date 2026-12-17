//! The subscription guards of a realm: the topics that need one, the sessions that guard them, and
//! the requests that wait for their decision.
use std::{collections::HashMap, time::Duration};
use wampproto::{
    messages::{call::Call, message::Message},
    routing::MatchPolicy,
};

/// Registering this prefix followed by a topic pattern declares a guard. Only the router calls it.
pub(super) const PROCEDURE: &str = "io.xconn.guard.subscription.";
/// Shorter than the time a client waits for SUBSCRIBED, so that it always gets an answer.
pub(super) const TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum requests that wait for a decision in a realm.
const MAX_PENDING: usize = 4096;
/// Maximum requests of one session that wait for a decision, so it cannot exhaust the realm's.
const MAX_SESSION_PENDING: usize = 256;

/// A connected guard.
pub(super) struct Guard {
    pub(super) registration: i64,
    pub(super) session: i64,
    pub(super) uri: String,
    pub(super) policy: MatchPolicy,
}

/// A SUBSCRIBE or a history CALL that waits for a guard. Dropping it disarms the timeout.
pub(super) struct PendingRequest {
    pub(super) session: i64,
    pub(super) topic: String,
    pub(super) registration: i64,
    pub(super) message: Box<dyn Message>,
    pub(super) timer: tokio::task::AbortHandle,
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

pub(super) enum Access {
    /// No guard is required.
    Open,
    /// The guard with this registration decides.
    Ask(i64),
    Refused,
}

#[derive(Default)]
pub(super) struct Guards {
    /// The URIs of all `guard` permissions in the realm.
    policies: Vec<(String, MatchPolicy)>,
    active: Vec<Guard>,
    pending: HashMap<i64, PendingRequest>,
    last_request: i64,
}

impl Guards {
    pub(super) fn set_policies(&mut self, policies: Vec<(String, MatchPolicy)>) {
        self.policies = policies;
    }

    /// Whether `session` may access the topics that `uri` matches. A pattern that could match a
    /// guarded topic is refused, because a guard decides on exact topics only.
    pub(super) fn check(&self, session: i64, uri: &str, policy: MatchPolicy) -> Access {
        let Some((guarded, matching)) = self
            .policies
            .iter()
            .find(|(guarded, matching)| matching.overlaps(guarded, policy, uri))
        else {
            return Access::Open;
        };
        if policy != MatchPolicy::Exact {
            tracing::trace!(
                session,
                pattern = uri,
                r#match = ?policy,
                guarded,
                guarded_match = ?matching,
                "refused a pattern that overlaps a guarded one"
            );
            return Access::Refused;
        }
        let Some(guard) = self.active.iter().find(|guard| guard.policy.matches(&guard.uri, uri)) else {
            tracing::warn!(session, topic = uri, guarded, "no guard is available for the topic");
            return Access::Refused;
        };
        tracing::trace!(
            session,
            topic = uri,
            guard = guard.session,
            pattern = guard.uri,
            r#match = ?guard.policy,
            "matched a guard"
        );
        Access::Ask(guard.registration)
    }

    /// The connected guard that `uri` overlaps.
    pub(super) fn overlapping(&self, uri: &str, policy: MatchPolicy) -> Option<&Guard> {
        self.active
            .iter()
            .find(|guard| guard.policy.overlaps(&guard.uri, policy, uri))
    }

    pub(super) fn add(&mut self, guard: Guard) {
        tracing::debug!(session = guard.session, pattern = guard.uri, r#match = ?guard.policy, "registered a guard");
        self.active.push(guard);
    }

    pub(super) fn get(&self, registration: i64) -> Option<&Guard> {
        self.active.iter().find(|guard| guard.registration == registration)
    }

    pub(super) fn active(&self) -> &[Guard] {
        &self.active
    }

    pub(super) fn remove(&mut self, matches: impl Fn(&Guard) -> bool) {
        self.active.retain(|guard| {
            let remove = matches(guard);
            if remove {
                tracing::debug!(
                    session = guard.session,
                    pattern = guard.uri,
                    r#match = ?guard.policy,
                    "removed a guard"
                );
            }
            !remove
        });
    }

    /// Whether too many requests of the realm, or of `session`, already wait for a decision.
    pub(super) fn is_full(&self, session: i64) -> bool {
        self.pending.len() >= MAX_PENDING
            || self.pending.values().filter(|p| p.session == session).count() >= MAX_SESSION_PENDING
    }

    pub(super) fn next_request(&mut self) -> i64 {
        self.last_request += 1;
        self.last_request
    }

    pub(super) fn insert(&mut self, request: i64, pending: PendingRequest) {
        self.pending.insert(request, pending);
    }

    /// Take a pending request, or None if it was already decided or its session left.
    pub(super) fn take(&mut self, request: i64) -> Option<PendingRequest> {
        self.pending.remove(&request)
    }

    /// Drop the pending history CALL `request_id` of `session`, and return its ID here.
    pub(super) fn take_call(&mut self, session: i64, request_id: i64) -> Option<i64> {
        let request = self.pending.iter().find_map(|(request, pending)| {
            let call = pending.message.as_any().downcast_ref::<Call>()?;
            (pending.session == session && call.request_id == request_id).then_some(*request)
        })?;
        self.pending.remove(&request);
        Some(request)
    }

    /// Drop the pending requests of `session`, and return their IDs.
    pub(super) fn take_session(&mut self, session: i64) -> Vec<i64> {
        self.pending
            .extract_if(|_, pending| pending.session == session)
            .map(|(request, _)| request)
            .collect()
    }
}

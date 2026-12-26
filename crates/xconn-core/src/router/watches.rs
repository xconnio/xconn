//! Availability probes and progressive watch results.
use super::*;
use crate::probe::{ProbeKind, Target, Updates};

/// Answers `io.xconn.probe` with whether there is a callee or subscriber, or keeps the call open
/// and sends a progressive result whenever that changes. Requires the probe action on the URI, not
/// permission to call the procedure.
pub(super) fn answer_probe(
    realm: &Arc<RwLock<Realm>>,
    id: i64,
    attachment: &Arc<()>,
    call: &Call,
) -> Result<(), Error> {
    let target = match call.payload.args() {
        Ok(Some([Value::Str(uri), Value::Str(kind)])) => match kind.as_str() {
            "callees" => Some((uri, ProbeKind::Callees)),
            "subscribers" => Some((uri, ProbeKind::Subscribers)),
            _ => None,
        },
        _ => None,
    };
    let watch = match call
        .payload
        .kwargs()
        .map(|kwargs| kwargs.and_then(|kwargs| kwargs.get("watch")))
    {
        Ok(None | Some(Value::Bool(false))) => Some(false),
        // Updates are progressive results, so the caller must accept them.
        Ok(Some(Value::Bool(true))) if call.options.get("receive_progress") == Some(&Value::Bool(true)) => Some(true),
        _ => None,
    };
    let Some(((uri, kind), watch)) = target.zip(watch) else {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        return guard.deliver(id, call_error(call.request_id, "wamp.error.invalid_argument"));
    };

    let (allowed, authorizer) = {
        let guard = realm.read().unwrap();
        guard.check_attachment(id, attachment)?;
        let client = guard.clients.get(&id).ok_or_else(|| Error::new("unknown session"))?;
        let allowed = guard
            .config
            .roles
            .get(&client.details.auth_role)
            .is_some_and(|rules| rules.iter().any(|p| p.allows(Action::Probe, uri)));
        let authorizer = guard.config.authorizer.clone().filter(|_| !allowed);
        (allowed, authorizer.map(|authorize| (authorize, client.details.clone())))
    };
    // The authorizer may call back into the router.
    let allowed = allowed
        || authorizer.is_some_and(|(authorize, details)| {
            authorize(
                &details,
                &AuthorizationRequest {
                    action: Action::Probe,
                    uri,
                    matching: MatchPolicy::Exact,
                    message: call,
                },
            )
        });

    if allowed && watch {
        // Exclusive access orders the first result before any change.
        let mut guard = realm.write().unwrap();
        guard.check_attachment(id, attachment)?;
        guard.open_watch(id, call.request_id, kind, uri);
        if let Some((request_id, timeout)) = call_timeout(call) {
            guard.arm_timeout(realm, id, request_id, timeout);
        }
        return Ok(());
    }

    let guard = realm.read().unwrap();
    guard.check_attachment(id, attachment)?;
    if !allowed {
        return guard.deliver(id, call_error(call.request_id, "wamp.error.not_authorized"));
    }
    let available = guard.probe(id, kind, uri);
    guard.deliver(
        id,
        Result_ {
            request_id: call.request_id,
            details: HashMap::new(),
            payload: Payload::new(Some(vec![Value::Bool(available)]), None),
        },
    )
}

impl Realm {
    pub(super) fn notify_watches(&self, updates: Updates) {
        for (session, watch) in updates {
            let _ = self.queue(session, Outgoing::Probe(watch), true);
        }
    }

    /// Ends a watch that its caller canceled or whose timeout expired. Returns false if the
    /// request is not a watch.
    pub(super) fn end_watch(&mut self, caller: i64, request_id: i64, uri: &str) -> bool {
        if !self.probes.close((caller, request_id)) {
            return false;
        }
        let error = call_error(request_id, uri);
        self.call_ended(caller, &error);
        let _ = self.deliver_own(caller, Arc::new(error));
        true
    }

    /// Opens a watch and queues its first result.
    fn open_watch(&mut self, session: i64, request_id: i64, kind: ProbeKind, uri: &str) {
        let router = self.answers(uri);
        let (broker, dealer) = (&self.broker, &self.dealer);
        let watch = self
            .probes
            .open((session, request_id), kind, uri, broker, || match kind {
                ProbeKind::Callees => Target::callees(uri, dealer, router),
                ProbeKind::Subscribers => Target::subscribers(uri, broker),
            });
        self.notify_watches(vec![(session, watch)]);
    }

    /// Whether a probe of `uri` by `session` finds a callee or subscriber. A publisher does not
    /// receive its own events by default, so the probing session's subscriptions are left out.
    fn probe(&self, session: i64, kind: ProbeKind, uri: &str) -> bool {
        match kind {
            ProbeKind::Callees => self.answers(uri).unwrap_or_else(|| self.dealer.has_callee(uri)),
            ProbeKind::Subscribers => self.broker.has_subscriber(uri, session),
        }
    }

    /// Whether the router answers `procedure` itself, whatever is registered. None if callees do.
    fn answers(&self, procedure: &str) -> Option<bool> {
        let history = self.broker.has_event_history();
        match procedure {
            PROBE => Some(true),
            HISTORY => Some(history),
            GET_EVENTS if history => Some(true),
            _ if self.config.meta_api && meta::SESSION_PROCEDURES.contains(&procedure) => Some(true),
            _ if is_reserved(procedure) => Some(false),
            _ => None,
        }
    }
}

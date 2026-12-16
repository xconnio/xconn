//! The open watches of a realm. Each watched URI keeps the IDs of the registrations or subscriptions
//! that match it, so a change never needs a scan of the routing tables.
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound,
    sync::{Arc, Mutex},
};
use wampproto::{
    broker::{Broker, Subscription},
    dealer::{ConcurrentDealer, Registration},
    messages::{payload::Payload, result::Result_, types::Value},
    routing::MatchPolicy,
};

#[derive(Clone, Copy, PartialEq)]
pub(super) enum ProbeKind {
    Callees,
    Subscribers,
}

/// A registration or subscription.
pub(super) struct Route<'a> {
    kind: ProbeKind,
    pattern: &'a str,
    policy: MatchPolicy,
    id: i64,
    /// The number of sessions, including one that has just joined or is about to leave.
    sessions: usize,
}

impl Route<'_> {
    fn matches(&self, uri: &str) -> bool {
        self.policy.matches(self.pattern, uri)
    }

    /// Whether one session more or less can change what a watch reports. It cannot while another
    /// callee, or another subscriber besides the watching session, remains.
    fn decides(&self) -> bool {
        match self.kind {
            ProbeKind::Callees => self.sessions == 1,
            ProbeKind::Subscribers => self.sessions <= 2,
        }
    }
}

/// What every URI that matches the wildcard `pattern` starts with: the part before its first empty
/// component or glob.
fn literal_prefix(pattern: &str) -> &str {
    if pattern.starts_with('.') {
        return "";
    }
    let glob = pattern.find(['*', '?', '[', '\\']).unwrap_or(pattern.len());
    let literal = &pattern[..glob];
    literal.find("..").map_or(literal, |dot| &literal[..=dot])
}

impl<'a> From<&'a Registration> for Route<'a> {
    fn from(registration: &'a Registration) -> Self {
        Self {
            kind: ProbeKind::Callees,
            pattern: &registration.procedure,
            policy: registration.match_policy,
            id: registration.id,
            sessions: registration.callees.len(),
        }
    }
}

impl<'a> From<&'a Subscription> for Route<'a> {
    fn from(subscription: &'a Subscription) -> Self {
        Self {
            kind: ProbeKind::Subscribers,
            pattern: &subscription.topic,
            policy: subscription.match_policy,
            id: subscription.id,
            sessions: subscription.subscribers.len(),
        }
    }
}

/// An open `io.xconn.probe` call. At most one update is queued, so a client that reads slowly
/// skips changes that were undone.
pub(super) struct ProbeWatch {
    request_id: i64,
    state: Mutex<WatchState>,
}

#[derive(Default)]
struct WatchState {
    available: bool,
    sent: Option<bool>,
    queued: bool,
}

impl ProbeWatch {
    fn new(request_id: i64) -> Self {
        Self {
            request_id,
            state: Mutex::default(),
        }
    }

    /// Set the availability. Returns true if the watch must be queued.
    fn update(&self, available: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        state.available = available;
        state.sent != Some(available) && !std::mem::replace(&mut state.queued, true)
    }

    /// Take the result to write, or None if the availability returned to the last one written.
    pub(super) fn take(&self) -> Option<Result_> {
        let mut state = self.state.lock().unwrap();
        state.queued = false;
        if state.sent == Some(state.available) {
            return None;
        }
        state.sent = Some(state.available);
        Some(Result_ {
            request_id: self.request_id,
            details: HashMap::from([("progress".into(), Value::Bool(true))]),
            payload: Payload::new(Some(vec![Value::Bool(state.available)]), None),
        })
    }
}

/// Watches to queue, with the session of each.
pub(super) type Updates = Vec<(i64, Arc<ProbeWatch>)>;

/// A watched URI.
pub(super) struct Target {
    kind: ProbeKind,
    /// The IDs of the matching registrations or subscriptions.
    routes: BTreeSet<i64>,
    /// Whether the router answers this procedure itself, if that does not depend on `routes`.
    router: Option<bool>,
    /// By session and request ID.
    watches: HashMap<(i64, i64), Arc<ProbeWatch>>,
}

impl Target {
    pub(super) fn callees(procedure: &str, dealer: &ConcurrentDealer, router: Option<bool>) -> Self {
        Self::new(
            ProbeKind::Callees,
            procedure,
            dealer.registrations().map(Route::from),
            router,
        )
    }

    pub(super) fn subscribers(topic: &str, broker: &Broker) -> Self {
        Self::new(
            ProbeKind::Subscribers,
            topic,
            broker.subscriptions().map(Route::from),
            None,
        )
    }

    fn new<'a>(kind: ProbeKind, uri: &str, routes: impl Iterator<Item = Route<'a>>, router: Option<bool>) -> Self {
        Self {
            kind,
            routes: routes
                .filter(|route| route.matches(uri))
                .map(|route| route.id)
                .collect(),
            router,
            watches: HashMap::new(),
        }
    }

    /// Whether a call by `watcher` would reach a callee, or a publication another subscriber.
    /// `leaving` is a session that is about to leave the given routes, which are sorted.
    fn available(&self, watcher: i64, leaving: Option<(i64, &[i64])>, broker: &Broker) -> bool {
        match self.kind {
            ProbeKind::Callees => self.router.unwrap_or(!self.routes.is_empty()),
            ProbeKind::Subscribers => self.routes.iter().filter_map(|id| broker.subscription(*id)).any(|s| {
                let left = leaving
                    .filter(|(_, routes)| routes.binary_search(&s.id).is_ok())
                    .map(|(session, _)| session);
                s.subscribers.iter().any(|id| *id != watcher && Some(*id) != left)
            }),
        }
    }

    /// Update each watch, and collect those to queue.
    fn refresh(&self, leaving: Option<(i64, &[i64])>, broker: &Broker, updates: &mut Updates) {
        for ((watcher, _), watch) in &self.watches {
            if watch.update(self.available(*watcher, leaving, broker)) {
                updates.push((*watcher, watch.clone()));
            }
        }
    }
}

/// The open watches of a realm, indexed by what they watch.
#[derive(Default)]
pub(super) struct Probes {
    callees: BTreeMap<String, Target>,
    subscribers: BTreeMap<String, Target>,
    /// What each watch watches, by session and request ID.
    open: BTreeMap<(i64, i64), (ProbeKind, String)>,
}

impl Probes {
    fn targets(&mut self, kind: ProbeKind) -> &mut BTreeMap<String, Target> {
        match kind {
            ProbeKind::Callees => &mut self.callees,
            ProbeKind::Subscribers => &mut self.subscribers,
        }
    }

    /// Open the watch `key`, a session and request ID, and return it to be queued with its first
    /// result. `target` reads the routing tables if `uri` has no other watch.
    pub(super) fn open(
        &mut self,
        key: (i64, i64),
        kind: ProbeKind,
        uri: &str,
        broker: &Broker,
        target: impl FnOnce() -> Target,
    ) -> Arc<ProbeWatch> {
        self.close(key);
        self.open.insert(key, (kind, uri.to_owned()));
        let target = self.targets(kind).entry(uri.to_owned()).or_insert_with(target);
        let watch = Arc::new(ProbeWatch::new(key.1));
        watch.update(target.available(key.0, None, broker));
        target.watches.insert(key, watch.clone());
        watch
    }

    pub(super) fn is_open(&self, key: (i64, i64)) -> bool {
        self.open.contains_key(&key)
    }

    /// Returns false if the watch is not open.
    pub(super) fn close(&mut self, key: (i64, i64)) -> bool {
        let Some((kind, uri)) = self.open.remove(&key) else {
            return false;
        };
        let targets = self.targets(kind);
        if let Some(target) = targets.get_mut(&uri) {
            target.watches.remove(&key);
            if target.watches.is_empty() {
                targets.remove(&uri);
            }
        }
        true
    }

    /// A session has joined `route`, perhaps again.
    pub(super) fn join(&mut self, route: Route, broker: &Broker) -> Updates {
        let mut updates = Vec::new();
        if route.decides() {
            self.each_match(&route, |target| {
                target.routes.insert(route.id);
                target.refresh(None, broker, &mut updates);
            });
        }
        updates
    }

    /// `session` is about to leave `route`, which it has.
    pub(super) fn leave(&mut self, session: i64, route: Route, broker: &Broker) -> Updates {
        let mut updates = Vec::new();
        if route.decides() {
            self.each_match(&route, |target| {
                if route.sessions == 1 {
                    target.routes.remove(&route.id);
                }
                target.refresh(Some((session, &[route.id])), broker, &mut updates);
            });
        }
        updates
    }

    fn each_match(&mut self, route: &Route, mut change: impl FnMut(&mut Target)) {
        let targets = self.targets(route.kind);
        match route.policy {
            MatchPolicy::Exact => targets.get_mut(route.pattern).into_iter().for_each(change),
            MatchPolicy::Prefix => targets
                .range_mut::<str, _>((Bound::Included(route.pattern), Bound::Unbounded))
                .take_while(|(uri, _)| route.matches(uri))
                .for_each(|(_, target)| change(target)),
            MatchPolicy::Wildcard => {
                let prefix = literal_prefix(route.pattern);
                targets
                    .range_mut::<str, _>((Bound::Included(prefix), Bound::Unbounded))
                    .take_while(|(uri, _)| uri.starts_with(prefix))
                    .filter(|(uri, _)| route.matches(uri))
                    .for_each(|(_, target)| change(target));
            }
        }
    }

    /// `session` is about to leave the realm. Closes its watches, and changes each watched URI
    /// once, however many of its routes match.
    pub(super) fn remove_session(&mut self, session: i64, broker: &Broker, dealer: &ConcurrentDealer) -> Updates {
        while let Some((&key, _)) = self.open.range((session, i64::MIN)..=(session, i64::MAX)).next() {
            self.close(key);
        }
        let mut updates = Vec::new();
        if self.open.is_empty() {
            return updates;
        }
        // Both tables are in ID order.
        let registrations: Vec<_> = dealer
            .registrations()
            .filter(|r| r.callees == [session])
            .map(|r| r.id)
            .collect();
        let subscriptions: Vec<_> = broker
            .subscriptions()
            .filter(|s| s.subscribers.contains(&session) && Route::from(*s).decides())
            .map(|s| s.id)
            .collect();
        for (targets, routes) in [
            (&mut self.callees, registrations),
            (&mut self.subscribers, subscriptions),
        ] {
            if routes.is_empty() {
                continue;
            }
            for target in targets.values_mut() {
                if target.routes.iter().any(|id| routes.binary_search(id).is_ok()) {
                    let kind = target.kind;
                    // The last session takes the route with it.
                    target.routes.retain(|id| {
                        routes.binary_search(id).is_err()
                            || kind == ProbeKind::Subscribers
                                && broker.subscription(*id).is_some_and(|s| s.subscribers.len() > 1)
                    });
                    target.refresh(Some((session, &routes)), broker, &mut updates);
                }
            }
        }
        updates
    }

    /// The router starts to answer `procedure` itself.
    pub(super) fn answered_by_router(&mut self, procedure: &str, broker: &Broker) -> Updates {
        let mut updates = Vec::new();
        if let Some(target) = self.callees.get_mut(procedure) {
            target.router = Some(true);
            target.refresh(None, broker, &mut updates);
        }
        updates
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_watch_queues_one_update_and_writes_only_changes() {
        let watch = ProbeWatch::new(1);
        let written = || {
            watch
                .take()
                .map(|result| result.payload.args().unwrap().unwrap().to_vec())
        };
        assert!(watch.update(false));
        assert!(!watch.update(true));
        assert_eq!(written(), Some(vec![Value::Bool(true)]));
        assert!(!watch.update(true));
        // A change that is undone before it is written is not sent.
        assert!(watch.update(false));
        assert!(!watch.update(true));
        assert_eq!(written(), None);
        assert!(watch.update(false));
        assert_eq!(written(), Some(vec![Value::Bool(false)]));
    }
}

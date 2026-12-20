//! Pub/sub routing. The host sends the returned deliveries; this module does no I/O.
use crate::{
    idgen::SessionScopeIDGenerator,
    messages::{
        event::Event,
        message::Message,
        payload::Payload,
        publish::Publish,
        published::Published,
        subscribe::Subscribe,
        subscribed::Subscribed,
        types::{Error, Value},
        unsubscribe::Unsubscribe,
        unsubscribed::Unsubscribed,
    },
    routing::{self, LeftRoutes, MatchPolicy, RoutedMessage},
    types::SessionDetails,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque, hash_map::Entry},
    slice,
    sync::{Arc, OnceLock},
    time::Duration,
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

/// Session IDs are the router's own, so they use a fast hash; topics keep the standard hash.
type IdMap<V> = foldhash::HashMap<i64, V>;

const INVALID_ARGUMENT: &str = "wamp.error.invalid_argument";
/// The default realm-wide budget of event history.
pub const DEFAULT_HISTORY_MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct Subscription {
    pub id: i64,
    pub topic: String,
    pub match_policy: MatchPolicy,
    pub subscribers: BTreeSet<i64>,
}

struct SubscriptionEntry {
    subscription: Subscription,
    // Only unfiltered fan-out needs a snapshot. Invalidate it on membership changes.
    snapshot: OnceLock<Arc<Vec<i64>>>,
}

impl SubscriptionEntry {
    fn recipients(&self, exclude: Option<i64>) -> Recipients {
        let subscribers = &self.subscription.subscribers;
        if subscribers.len() == 1 {
            let id = *subscribers.first().unwrap();
            return Recipients(if Some(id) == exclude {
                RecipientList::Owned(Vec::new())
            } else {
                RecipientList::Single(id)
            });
        }
        let ids = self
            .snapshot
            .get_or_init(|| Arc::new(subscribers.iter().copied().collect()));
        Recipients(match exclude.and_then(|id| ids.binary_search(&id).ok()) {
            Some(index) => RecipientList::ExceptPublisher(ids.clone(), index),
            None => RecipientList::Shared(ids.clone()),
        })
    }
}

pub struct EventDelivery {
    pub event: Box<dyn Message>,
    pub recipients: Recipients,
}

/// A snapshot of the sessions selected for one event, in session ID order.
pub struct Recipients(RecipientList);

enum RecipientList {
    Single(i64),
    Shared(Arc<Vec<i64>>),
    ExceptPublisher(Arc<Vec<i64>>, usize),
    Owned(Vec<i64>),
}

impl Recipients {
    pub fn iter(&self) -> RecipientIter<'_> {
        let (before, after): (&[i64], &[i64]) = match &self.0 {
            RecipientList::Single(id) => (slice::from_ref(id), &[]),
            RecipientList::Shared(ids) => (ids, &[]),
            RecipientList::ExceptPublisher(ids, i) => (&ids[..*i], &ids[i + 1..]),
            RecipientList::Owned(ids) => (ids, &[]),
        };
        RecipientIter {
            before: before.iter(),
            after: after.iter(),
        }
    }

    pub fn len(&self) -> usize {
        self.iter().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'a> IntoIterator for &'a Recipients {
    type Item = &'a i64;
    type IntoIter = RecipientIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterates the two disjoint parts of a recipient list around an excluded publisher.
pub struct RecipientIter<'a> {
    before: slice::Iter<'a, i64>,
    after: slice::Iter<'a, i64>,
}

impl<'a> Iterator for RecipientIter<'a> {
    type Item = &'a i64;

    fn next(&mut self) -> Option<Self::Item> {
        self.before.next().or_else(|| self.after.next())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.before.len() + self.after.len();
        (len, Some(len))
    }
}

impl ExactSizeIterator for RecipientIter<'_> {}

pub struct Publication {
    pub events: Vec<EventDelivery>,
    pub ack: Option<RoutedMessage>,
}

/// Keeps the last `max_samples` events of each topic that matches `uri` under `match_policy`,
/// for at most `max_age` when set.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct HistoryRule {
    pub uri: String,
    pub match_policy: MatchPolicy,
    pub max_samples: usize,
    pub max_age: Option<Duration>,
}

impl HistoryRule {
    /// A rule that keeps the last event of each matching topic, with no age limit.
    pub fn new(uri: impl Into<String>, match_policy: MatchPolicy) -> Self {
        Self {
            uri: uri.into(),
            match_policy,
            max_samples: 1,
            max_age: None,
        }
    }

    pub fn exact(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Exact)
    }

    pub fn prefix(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Prefix)
    }

    pub fn wildcard(uri: impl Into<String>) -> Self {
        Self::new(uri, MatchPolicy::Wildcard)
    }

    pub fn max_samples(mut self, max_samples: usize) -> Self {
        self.max_samples = max_samples;
        self
    }

    pub fn max_age(mut self, max_age: Duration) -> Self {
        self.max_age = Some(max_age);
        self
    }

    /// The oldest timestamp still kept at `now`, if the rule has an age limit.
    fn cutoff(&self, now: OffsetDateTime) -> Option<OffsetDateTime> {
        let age = time::Duration::try_from(self.max_age?).ok()?;
        now.checked_sub(age)
    }
}

/// A realm's event history: the rules that choose which topics keep events, and the most bytes
/// all kept events and their topics may take together. A history without rules keeps nothing
/// and disables Event History.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct EventHistory {
    pub rules: Vec<HistoryRule>,
    pub max_bytes: usize,
}

impl Default for EventHistory {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            max_bytes: DEFAULT_HISTORY_MAX_BYTES,
        }
    }
}

impl EventHistory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the realm-wide budget. When it is exceeded, the oldest events of the realm are dropped.
    pub fn max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Add a rule. A publication is kept by the first rule that matches its topic.
    pub fn rule(mut self, rule: HistoryRule) -> Self {
        self.rules.push(rule);
        self
    }

    pub fn is_enabled(&self) -> bool {
        !self.rules.is_empty()
    }

    /// Reject a history that would keep nothing: zero `max_bytes`, or a rule with zero
    /// `max_samples` or a zero `max_age`.
    pub fn validate(&self) -> Result<(), Error> {
        if self.max_bytes == 0 {
            return Err(Error::new("event history: max_bytes must be positive"));
        }

        match self
            .rules
            .iter()
            .find(|rule| rule.max_samples == 0 || rule.max_age.is_some_and(|age| age.is_zero()))
        {
            Some(rule) => Err(Error::new(format!(
                "event history {}: max_samples and max_age must be positive",
                rule.uri
            ))),
            None => Ok(()),
        }
    }
}

type Identities<'a> = [(Option<&'a [Value]>, Option<&'a [Value]>); 2];
type StoredIdentities = [(Option<Vec<Value>>, Option<Vec<Value>>); 2];

struct StoredEvent {
    size: usize,
    publication: i64,
    topic: Arc<str>,
    timestamp: OffsetDateTime,
    payload: Payload,
    /// The publisher's session, authid and authrole, when disclosed.
    publisher: Option<(i64, String, String)>,
    /// The authid and authrole lists, applied to the session reading the history.
    identities: StoredIdentities,
}

/// The stored events of a realm, in at most `max_bytes`.
#[derive(Default)]
struct History {
    rules: Vec<HistoryRule>,
    max_bytes: usize,
    /// Each rule's stored events, by topic.
    topics: Vec<HashMap<Arc<str>, VecDeque<StoredEvent>>>,
    /// The rule and topic of each stored event, by publication, so the oldest is dropped first.
    order: BTreeMap<i64, (usize, Arc<str>)>,
    /// The bytes of the stored events and of their topics.
    bytes: usize,
}

impl History {
    fn new(history: EventHistory) -> Self {
        Self {
            topics: history.rules.iter().map(|_| HashMap::new()).collect(),
            rules: history.rules,
            max_bytes: history.max_bytes,
            ..Default::default()
        }
    }

    /// Keep `event` under `rule`, then drop events past the rule's limits and the realm's budget.
    /// An event that does not fit the budget with its topic is not kept.
    fn insert(
        &mut self,
        rule: usize,
        publication: i64,
        publish: &Publish,
        publisher: Option<&SessionDetails>,
        identities: Identities<'_>,
    ) {
        let publisher_size = publisher.map_or(0, |s| s.authid.len() + s.auth_role.len());
        let identity_size: usize = identities
            .iter()
            .flat_map(|(excluded, eligible)| [*excluded, *eligible])
            .flatten()
            .flatten()
            .map(Value::retained_size)
            .sum();
        let size = size_of::<StoredEvent>() + publish.payload.history_size() + publisher_size + identity_size;
        if size + publish.topic.len() > self.max_bytes {
            return;
        }

        let topic = self.topics[rule]
            .get_key_value(publish.topic.as_str())
            .map_or_else(|| Arc::from(publish.topic.as_str()), |(topic, _)| topic.clone());
        // Store timestamps at the precision returned to readers.
        let now = OffsetDateTime::now_utc();
        let timestamp = now.replace_millisecond(now.millisecond()).unwrap_or(now);
        let cutoff = self.rules[rule].cutoff(timestamp);
        let event = StoredEvent {
            size,
            publication,
            topic: topic.clone(),
            timestamp,
            payload: publish.payload.history_copy(),
            publisher: publisher.map(|s| (s.id, s.authid.clone(), s.auth_role.clone())),
            identities: identities
                .map(|(excluded, eligible)| (excluded.map(<[_]>::to_vec), eligible.map(<[_]>::to_vec))),
        };
        match self.topics[rule].entry(topic.clone()) {
            Entry::Occupied(mut events) => events.get_mut().push_back(event),
            Entry::Vacant(entry) => {
                self.bytes += topic.len();
                entry.insert(VecDeque::from([event]));
            }
        }
        self.order.insert(publication, (rule, topic.clone()));
        self.bytes += size;

        while let Some(events) = self.topics[rule].get(&topic)
            && (events.len() > self.rules[rule].max_samples
                || events.front().is_some_and(|e| cutoff.is_some_and(|t| e.timestamp < t)))
        {
            self.pop(rule, &topic);
        }

        while self.bytes > self.max_bytes
            && let Some((_, (rule, topic))) = self.order.first_key_value()
        {
            let (rule, topic) = (*rule, topic.clone());
            self.pop(rule, &topic);
        }
    }

    /// Drop the oldest event of `topic`, and the topic once it has no events.
    fn pop(&mut self, rule: usize, topic: &str) {
        let Some(events) = self.topics[rule].get_mut(topic) else {
            return;
        };
        let Some(event) = events.pop_front() else {
            return;
        };
        self.order.remove(&event.publication);
        self.bytes -= event.size;

        if events.is_empty() {
            self.topics[rule].remove(topic);
            self.bytes -= topic.len();
        }
    }
}

#[derive(Default)]
pub struct Broker {
    sessions: IdMap<Arc<SessionDetails>>,
    by_session: IdMap<BTreeSet<i64>>,
    subscriptions: BTreeMap<i64, SubscriptionEntry>,
    index: routing::RouteIndex,
    ids: SessionScopeIDGenerator,
    disclose: bool,
    history: History,
}

/// Whether `session` passes a publication's authid and authrole exclusion and eligibility lists.
fn identity_allowed(identities: &Identities, session: &SessionDetails) -> bool {
    let contains = |values: &[Value], identity: &str| {
        values
            .iter()
            .any(|value| matches!(value, Value::Str(value) if value == identity))
    };
    for ((excluded, eligible), identity) in identities.iter().zip([&session.authid, &session.auth_role]) {
        if excluded.is_some_and(|values| contains(values, identity)) {
            return false;
        }
        if eligible.is_some_and(|values| !contains(values, identity)) {
            return false;
        }
    }

    true
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_session(&mut self, details: SessionDetails) -> Result<(), Error> {
        self.add_shared_session(Arc::new(details))
    }

    pub fn add_shared_session(&mut self, details: Arc<SessionDetails>) -> Result<(), Error> {
        if self.sessions.contains_key(&details.id) {
            return Err(Error::new("broker: session already exists"));
        }

        self.sessions.insert(details.id, details);
        Ok(())
    }

    /// Returns the subscriptions the session left.
    pub fn remove_session(&mut self, id: i64) -> Result<LeftRoutes, Error> {
        if self.sessions.remove(&id).is_none() {
            return Err(Error::new("broker: session does not exist"));
        }

        let routes = self.by_session.remove(&id).unwrap_or_default();
        let mut left = Vec::with_capacity(routes.len());
        for route in routes {
            left.push((route, self.remove_subscriber(id, route)));
        }
        Ok(left)
    }

    fn remove_subscriber(&mut self, session: i64, id: i64) -> usize {
        let entry = self.subscriptions.get_mut(&id).unwrap();
        let sub = &mut entry.subscription;
        sub.subscribers.remove(&session);
        entry.snapshot.take();
        let remaining = sub.subscribers.len();
        if remaining == 0 {
            self.index.remove(sub.match_policy, &sub.topic);
            self.subscriptions.remove(&id);
        }
        remaining
    }

    pub fn has_subscription(&self, topic: &str) -> bool {
        self.index.contains(topic)
    }

    fn matching(&self, topic: &str) -> impl Iterator<Item = &SubscriptionEntry> {
        self.index
            .all_matches(topic)
            .into_iter()
            .map(|id| &self.subscriptions[&id])
    }

    fn matching_subscribers<'a>(&'a self, topic: &'a str) -> impl Iterator<Item = &'a BTreeSet<i64>> {
        self.matching(topic).map(|entry| &entry.subscription.subscribers)
    }

    /// The sessions with a subscription, of any match policy, that covers `topic`.
    pub fn subscribers(&self, topic: &str) -> BTreeSet<i64> {
        self.matching_subscribers(topic).flatten().copied().collect()
    }

    /// Whether `topic` has a subscriber other than the session `exclude`.
    pub fn has_subscriber(&self, topic: &str, exclude: i64) -> bool {
        self.matching_subscribers(topic).flatten().any(|id| *id != exclude)
    }

    pub fn auto_disclose_publisher(&mut self, disclose: bool) {
        self.disclose = disclose;
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = &Subscription> {
        self.subscriptions.values().map(|entry| &entry.subscription)
    }

    pub fn subscription(&self, id: i64) -> Option<&Subscription> {
        self.subscriptions.get(&id).map(|entry| &entry.subscription)
    }

    /// Replace the history rules and discard all previously stored events.
    pub fn set_event_history(&mut self, history: EventHistory) {
        self.history = History::new(history);
    }

    pub fn has_event_history(&self) -> bool {
        !self.history.rules.is_empty()
    }

    /// The bytes event history counts against its `max_bytes` budget.
    pub fn event_history_bytes(&self) -> usize {
        self.history.bytes
    }

    /// The stored events of `subscription` that `session` may read, for `wamp.subscription.get_events`.
    /// Events are ordered by publication, oldest first unless `reverse`. Errors are WAMP error URIs.
    pub fn events(
        &self,
        session: i64,
        subscription: i64,
        filters: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, &'static str> {
        self.sessions.get(&session).ok_or("wamp.error.not_authorized")?;
        let sub = self
            .subscription(subscription)
            .ok_or("wamp.error.no_such_subscription")?;
        self.read_history(session, &sub.topic, sub.match_policy, Some(subscription), filters)
    }

    /// The stored events of `topic` that `session` may read, whether or not it has subscribers.
    /// Like [`Broker::events`], without a subscription in the events.
    pub fn topic_events(
        &self,
        session: i64,
        topic: &str,
        filters: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, &'static str> {
        self.read_history(session, topic, MatchPolicy::Exact, None, filters)
    }

    /// Stored events matching the topic, filters and session identity.
    fn read_history(
        &self,
        session: i64,
        pattern: &str,
        policy: MatchPolicy,
        subscription: Option<i64>,
        filters: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, &'static str> {
        let caller = self.sessions.get(&session).ok_or("wamp.error.not_authorized")?;
        let time = |key: &str| match filters.get(key) {
            None => Ok(None),
            Some(Value::Str(value)) => OffsetDateTime::parse(value, &Rfc3339)
                .map(Some)
                .map_err(|_| INVALID_ARGUMENT),
            Some(_) => Err(INVALID_ARGUMENT),
        };
        let positive = |key: &str| match filters.get(key) {
            None => Ok(None),
            Some(value) => crate::messages::schema::WireValue::integer(value)
                .filter(|n| *n > 0)
                .map(Some)
                .ok_or(INVALID_ARGUMENT),
        };
        let reverse = match filters.get("reverse") {
            None => false,
            Some(Value::Bool(reverse)) => *reverse,
            Some(_) => return Err(INVALID_ARGUMENT),
        };
        let topic = match filters.get("topic") {
            None => None,
            Some(Value::Str(topic)) => Some(topic),
            Some(_) => return Err(INVALID_ARGUMENT),
        };
        let limit = positive("limit")?.map_or(usize::MAX, |n| n as usize);
        let (from_time, after_time, before_time, until_time) = (
            time("from_time")?,
            time("after_time")?,
            time("before_time")?,
            time("until_time")?,
        );
        let (from, after, before, until) = (
            positive("from_publication")?,
            positive("after_publication")?,
            positive("before_publication")?,
            positive("until_publication")?,
        );

        let now = OffsetDateTime::now_utc();
        let format =
            time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");
        // An event whose payload cannot be decoded, such as one in an opaque payload serializer, is left out.
        let eligible = |e: &StoredEvent| {
            from_time.is_none_or(|t| e.timestamp >= t)
                && after_time.is_none_or(|t| e.timestamp > t)
                && before_time.is_none_or(|t| e.timestamp < t)
                && until_time.is_none_or(|t| e.timestamp <= t)
                && from.is_none_or(|p| e.publication >= p)
                && after.is_none_or(|p| e.publication > p)
                && before.is_none_or(|p| e.publication < p)
                && until.is_none_or(|p| e.publication <= p)
                && identity_allowed(
                    &e.identities
                        .each_ref()
                        .map(|(excluded, eligible)| (excluded.as_deref(), eligible.as_deref())),
                    caller,
                )
        };
        let to_event = |e: &StoredEvent| {
            let (args, kwargs) = e.payload.to_parts().ok()?;
            let mut event = HashMap::from([
                ("timestamp".into(), Value::Str(e.timestamp.format(format).ok()?)),
                ("publication".into(), Value::Int(e.publication)),
            ]);
            let mut details = HashMap::new();
            if subscription.is_none() || policy != MatchPolicy::Exact || self.disclose {
                details.insert("topic".into(), Value::Str(e.topic.to_string()));
            }
            if let Some((id, authid, authrole)) = &e.publisher {
                details.insert("publisher".into(), Value::UInt(*id as u64));
                details.insert("publisher_authid".into(), Value::Str(authid.clone()));
                details.insert("publisher_authrole".into(), Value::Str(authrole.clone()));
            }

            if let Some(subscription) = subscription {
                event.insert("subscription".into(), Value::Int(subscription));
                event.insert("details".into(), Value::Dict(details));
            } else {
                event.extend(details);
            }
            if let Some(args) = args {
                event.insert("args".into(), Value::List(args));
            }

            if let Some(kwargs) = kwargs {
                event.insert("kwargs".into(), Value::Dict(kwargs));
            }

            Some(Value::Dict(event))
        };

        // A single queue is already in publication order. Stop after enough visible events.
        if let Some(exact) = topic
            .map(String::as_str)
            .or_else(|| (policy == MatchPolicy::Exact).then_some(pattern))
        {
            if !policy.matches(pattern, exact) {
                return Ok(Vec::new());
            }
            for (rule, topics) in self.history.rules.iter().zip(&self.history.topics) {
                if let Some(queue) = topics.get(exact) {
                    let cutoff = rule.cutoff(now);
                    let events = queue
                        .iter()
                        .filter(|e| cutoff.is_none_or(|t| e.timestamp >= t) && eligible(e));
                    return Ok(if reverse {
                        events.rev().filter_map(to_event).take(limit).collect()
                    } else {
                        events.filter_map(to_event).take(limit).collect()
                    });
                }
            }
            return Ok(Vec::new());
        }

        let mut events = Vec::new();
        for (rule, topics) in self.history.rules.iter().zip(&self.history.topics) {
            let cutoff = rule.cutoff(now);
            for (name, queue) in topics {
                if policy.matches(pattern, name) {
                    events.extend(
                        queue
                            .iter()
                            .filter(|e| cutoff.is_none_or(|t| e.timestamp >= t) && eligible(e)),
                    );
                }
            }
        }
        events.sort_unstable_by_key(|e| e.publication);
        if reverse {
            events.reverse();
        }
        Ok(events.into_iter().filter_map(to_event).take(limit).collect())
    }

    pub fn receive_message(&mut self, session: i64, message: &dyn Message) -> Result<RoutedMessage, Error> {
        if !self.sessions.contains_key(&session) {
            return Err(Error::new("broker: unknown session"));
        }

        let any = message.as_any();

        if let Some(subscribe) = any.downcast_ref::<Subscribe>() {
            let request = subscribe.request_id;
            let policy = match MatchPolicy::parse(routing::option(&subscribe.options, "match", "exact")) {
                Ok(p) => p,
                Err(_) => return routing::error(session, 32, request, "wamp.error.invalid_argument"),
            };
            let id = self.index.get(policy, &subscribe.topic).unwrap_or_else(|| {
                let id = self.ids.next_id();
                self.index.insert(policy, &subscribe.topic, id);
                id
            });
            let entry = self.subscriptions.entry(id).or_insert_with(|| SubscriptionEntry {
                subscription: Subscription {
                    id,
                    topic: subscribe.topic.clone(),
                    match_policy: policy,
                    subscribers: BTreeSet::new(),
                },
                snapshot: OnceLock::new(),
            });
            if entry.subscription.subscribers.insert(session) {
                entry.snapshot.take();
            }
            self.by_session.entry(session).or_default().insert(id);
            Ok(RoutedMessage::new(
                session,
                Box::new(Subscribed {
                    request_id: request,
                    subscription_id: id,
                }),
            ))
        } else if let Some(unsubscribe) = any.downcast_ref::<Unsubscribe>() {
            let (request, id) = (unsubscribe.request_id, unsubscribe.subscription_id);
            if !self
                .by_session
                .get_mut(&session)
                .is_some_and(|routes| routes.remove(&id))
            {
                return routing::error(session, 34, request, "wamp.error.no_such_subscription");
            }
            self.remove_subscriber(session, id);

            Ok(RoutedMessage::new(
                session,
                Box::new(Unsubscribed { request_id: request }),
            ))
        } else {
            Err(Error::new("broker: unexpected message"))
        }
    }

    pub fn receive_publish(&mut self, session: i64, publish: Publish) -> Result<Publication, Error> {
        self.receive_publish_with(session, publish, |_, _| None)
    }

    /// Forward the publication before local fan-out. Return a shared publication ID or
    /// `None` to let the broker assign it.
    pub fn receive_publish_with(
        &mut self,
        session: i64,
        publish: Publish,
        forward: impl FnOnce(&Publish, bool) -> Option<i64>,
    ) -> Result<Publication, Error> {
        let sender = self
            .sessions
            .get(&session)
            .ok_or_else(|| Error::new("broker: unknown publisher"))?;
        let disclosed = self.disclose || routing::flag(&publish.options, "disclose_me");
        let publication = forward(&publish, disclosed).unwrap_or_else(|| self.ids.next_id());
        let publisher = disclosed.then(|| sender.clone());
        Ok(self.publish(session, publish, publication, publisher.as_deref(), true))
    }

    /// Deliver an event forwarded by the publisher's broker. The origin handles history and acknowledgements.
    pub fn receive_event(
        &mut self,
        publish: Publish,
        publication: i64,
        publisher: Option<&SessionDetails>,
    ) -> Vec<EventDelivery> {
        self.publish(0, publish, publication, publisher, false).events
    }

    fn publish(
        &mut self,
        session: i64,
        publish: Publish,
        publication: i64,
        publisher: Option<&SessionDetails>,
        local: bool,
    ) -> Publication {
        let opts = &publish.options;
        let exclude_me = local && opts.get("exclude_me") != Some(&Value::Bool(false));
        let list = |key: &str| match opts.get(key) {
            Some(Value::List(values)) => Some(values.as_slice()),
            _ => None,
        };
        let ids = |values: Option<&[Value]>| {
            values.map(|values| {
                values
                    .iter()
                    .filter_map(crate::messages::schema::WireValue::integer)
                    .collect::<Vec<i64>>()
            })
        };
        let (exclude, eligible) = (ids(list("exclude")), ids(list("eligible")));
        let identities = [
            (list("exclude_authid"), list("eligible_authid")),
            (list("exclude_authrole"), list("eligible_authrole")),
        ];
        let by_identity = identities
            .iter()
            .any(|(excluded, eligible)| excluded.is_some() || eligible.is_some());
        let narrowed = exclude.is_some() || eligible.is_some() || by_identity;

        // Events for chosen sessions are not kept: those sessions do not outlive the router.
        if local
            && exclude.is_none()
            && eligible.is_none()
            && let Some(rule) = self
                .history
                .rules
                .iter()
                .position(|rule| rule.match_policy.matches(&rule.uri, &publish.topic))
        {
            self.history.insert(rule, publication, &publish, publisher, identities);
        }

        let ack = (local && routing::flag(opts, "acknowledge")).then(|| {
            RoutedMessage::new(
                session,
                Box::new(Published {
                    request_id: publish.request_id,
                    publication_id: publication,
                }) as Box<dyn Message>,
            )
        });

        let mut events = Vec::new();
        // Each matched subscription waits here until the next one is found, so every event but
        // the last gets a copy of the payload and the last takes it.
        let mut pending: Option<(i64, HashMap<String, Value>, Recipients)> = None;
        let mut deliver = |(subscription_id, details, recipients), payload| {
            events.push(EventDelivery {
                event: Box::new(Event {
                    subscription_id,
                    publication_id: publication,
                    details,
                    payload,
                }),
                recipients,
            })
        };
        for entry in self.matching(&publish.topic) {
            let s = &entry.subscription;
            let recipients = if narrowed {
                let mut ids = Vec::new();
                let select = |id: &i64| {
                    if exclude_me && *id == session {
                        return;
                    }
                    if exclude.as_ref().is_some_and(|ids| ids.contains(id)) {
                        return;
                    }
                    if eligible.as_ref().is_some_and(|ids| !ids.contains(id)) {
                        return;
                    }
                    if !by_identity
                        || self
                            .sessions
                            .get(id)
                            .is_some_and(|subscriber| identity_allowed(&identities, subscriber))
                    {
                        ids.push(*id);
                    }
                };
                match entry.snapshot.get() {
                    Some(snapshot) => snapshot.iter().for_each(select),
                    None => s.subscribers.iter().for_each(select),
                }
                Recipients(RecipientList::Owned(ids))
            } else {
                entry.recipients(exclude_me.then_some(session))
            };
            if recipients.is_empty() {
                continue;
            }

            let with_topic = s.match_policy != MatchPolicy::Exact || self.disclose;
            let mut details = HashMap::with_capacity(usize::from(with_topic) + if publisher.is_some() { 3 } else { 0 });

            if with_topic {
                details.insert("topic".into(), Value::Str(publish.topic.clone()));
            }

            if let Some(sender) = publisher {
                details.insert("publisher".into(), Value::UInt(sender.id as u64));
                details.insert("publisher_authid".into(), Value::Str(sender.authid.clone()));
                details.insert("publisher_authrole".into(), Value::Str(sender.auth_role.clone()));
            }

            if let Some(previous) = pending.replace((s.id, details, recipients)) {
                deliver(previous, publish.payload.clone());
            }
        }
        if let Some(last) = pending {
            deliver(last, publish.payload);
        }
        Publication { events, ack }
    }
}

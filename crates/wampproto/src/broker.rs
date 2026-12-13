//! Pub/sub routing. The host sends the returned deliveries; this module does no I/O.
use crate::{
    idgen::SessionScopeIDGenerator,
    messages::{
        event::Event,
        message::Message,
        publish::Publish,
        published::Published,
        subscribe::Subscribe,
        subscribed::Subscribed,
        types::{Error, Value},
        unsubscribe::Unsubscribe,
        unsubscribed::Unsubscribed,
    },
    routing::{self, MatchPolicy, RoutedMessage},
    types::SessionDetails,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Clone, Debug)]
pub struct Subscription {
    pub id: i64,
    pub topic: String,
    pub match_policy: MatchPolicy,
    pub subscribers: BTreeSet<i64>,
}

pub struct EventDelivery {
    pub event: Box<dyn Message>,
    pub recipients: Vec<i64>,
}

pub struct Publication {
    pub events: Vec<EventDelivery>,
    pub ack: Option<RoutedMessage>,
}

#[derive(Default)]
pub struct Broker {
    sessions: HashMap<i64, SessionDetails>,
    subscriptions: BTreeMap<i64, Subscription>,
    ids: SessionScopeIDGenerator,
    disclose: bool,
}

impl Broker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_session(&mut self, details: SessionDetails) -> Result<(), Error> {
        if self.sessions.contains_key(&details.id) {
            return Err(Error::new("broker: session already exists"));
        }

        self.sessions.insert(details.id, details);
        Ok(())
    }

    pub fn remove_session(&mut self, id: i64) -> Result<(), Error> {
        if self.sessions.remove(&id).is_none() {
            return Err(Error::new("broker: session does not exist"));
        }

        self.subscriptions.retain(|_, s| {
            s.subscribers.remove(&id);
            !s.subscribers.is_empty()
        });
        Ok(())
    }

    pub fn has_subscription(&self, topic: &str) -> bool {
        self.subscriptions.values().any(|s| s.topic == topic)
    }

    pub fn auto_disclose_publisher(&mut self, disclose: bool) {
        self.disclose = disclose;
    }

    pub fn subscriptions(&self) -> impl Iterator<Item = &Subscription> {
        self.subscriptions.values()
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
            let existing = self
                .subscriptions
                .values()
                .find(|s| s.topic == subscribe.topic && s.match_policy == policy)
                .map(|s| s.id);
            let id = existing.unwrap_or_else(|| self.ids.next_id());
            let s = self.subscriptions.entry(id).or_insert_with(|| Subscription {
                id,
                topic: subscribe.topic.clone(),
                match_policy: policy,
                subscribers: BTreeSet::new(),
            });
            s.subscribers.insert(session);
            Ok(RoutedMessage::new(
                session,
                Box::new(Subscribed {
                    request_id: request,
                    subscription_id: id,
                }),
            ))
        } else if let Some(unsubscribe) = any.downcast_ref::<Unsubscribe>() {
            let (request, id) = (unsubscribe.request_id, unsubscribe.subscription_id);
            let Some(sub) = self.subscriptions.get_mut(&id) else {
                return routing::error(session, 34, request, "wamp.error.no_such_subscription");
            };

            if !sub.subscribers.remove(&session) {
                return routing::error(session, 34, request, "wamp.error.no_such_subscription");
            }

            if sub.subscribers.is_empty() {
                self.subscriptions.remove(&id);
            }

            Ok(RoutedMessage::new(
                session,
                Box::new(Unsubscribed { request_id: request }),
            ))
        } else {
            Err(Error::new("broker: unexpected message"))
        }
    }

    pub fn receive_publish(&mut self, session: i64, publish: Publish) -> Result<Publication, Error> {
        let sender = self
            .sessions
            .get(&session)
            .ok_or_else(|| Error::new("broker: unknown publisher"))?;
        let publication = self.ids.next_id();
        let opts = &publish.options;
        let mut matched = Vec::new();
        // Read the filters once: a publication can reach many subscribers.
        let exclude_me = opts.get("exclude_me") != Some(&Value::Bool(false));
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

        for s in self
            .subscriptions
            .values()
            .filter(|s| s.match_policy.matches(&s.topic, &publish.topic))
        {
            let recipients = s
                .subscribers
                .iter()
                .copied()
                .filter(|id| {
                    if exclude_me && *id == session {
                        return false;
                    }
                    if exclude.as_ref().is_some_and(|ids| ids.contains(id)) {
                        return false;
                    }
                    if eligible.as_ref().is_some_and(|ids| !ids.contains(id)) {
                        return false;
                    }
                    if !by_identity {
                        return true;
                    }

                    let Some(subscriber) = self.sessions.get(id) else {
                        return false;
                    };
                    let contains = |values: &[Value], identity: &str| {
                        values
                            .iter()
                            .any(|value| matches!(value, Value::Str(value) if value == identity))
                    };
                    for ((excluded, eligible), identity) in
                        identities.iter().zip([&subscriber.authid, &subscriber.auth_role])
                    {
                        if excluded.is_some_and(|values| contains(values, identity)) {
                            return false;
                        }
                        if eligible.is_some_and(|values| !contains(values, identity)) {
                            return false;
                        }
                    }

                    true
                })
                .collect::<Vec<_>>();
            if recipients.is_empty() {
                continue;
            }

            let mut details = HashMap::new();

            if s.match_policy != MatchPolicy::Exact || self.disclose {
                details.insert("topic".into(), Value::Str(publish.topic.clone()));
            }

            if self.disclose || routing::flag(opts, "disclose_me") {
                details.insert("publisher".into(), Value::UInt(session as u64));
                details.insert("publisher_authid".into(), Value::Str(sender.authid.clone()));
                details.insert("publisher_authrole".into(), Value::Str(sender.auth_role.clone()));
            }

            matched.push((s.id, details, recipients));
        }

        let ack = routing::flag(opts, "acknowledge").then(|| {
            RoutedMessage::new(
                session,
                Box::new(Published {
                    request_id: publish.request_id,
                    publication_id: publication,
                }) as Box<dyn Message>,
            )
        });
        // Every event but the last gets a copy of the payload; the last takes it.
        let mut payload = publish.payload;
        let last = matched.len().saturating_sub(1);
        let events = matched
            .into_iter()
            .enumerate()
            .map(|(i, (subscription_id, details, recipients))| {
                let payload = if i == last {
                    std::mem::take(&mut payload)
                } else {
                    payload.clone()
                };
                EventDelivery {
                    event: Box::new(Event {
                        subscription_id,
                        publication_id: publication,
                        details,
                        payload,
                    }),
                    recipients,
                }
            })
            .collect();
        Ok(Publication { events, ack })
    }
}

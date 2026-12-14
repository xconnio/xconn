# Event history

A realm can keep recent events so that clients can read them later, as described
in the WAMP Advanced Profile (Event History). The router announces
`event_history` in the broker role, and also the `callee` role, when the realm has
at least one history rule. It does not depend on the session meta API.

```rust
use xconn::router::{EventHistory, HistoryRule, RealmConfig};

let config = RealmConfig {
    event_history: EventHistory::new()
        // The last value of the topic, as a latched topic.
        .rule(HistoryRule::exact("device.temperature"))
        .rule(
            HistoryRule::prefix("device.telemetry.")
                .max_samples(100)
                .max_age(Duration::from_secs(3600)),
        )
        .max_bytes(16 * 1024 * 1024),
    ..Default::default()
};
router.add_realm("realm", config)?;
```

Event history is disabled by default. `add_realm` rejects a zero `max_bytes`,
and a rule with a zero `max_samples` or a zero `max_age`.

A rule matches topics as `exact`, `prefix` or `wildcard` and keeps, for each
matching topic, the last `max_samples` events (1 by default) that are no older
than `max_age` (no age limit by default). A publication is kept by the first
rule that matches its topic, so put narrower rules first. The history is held
in memory and is lost when the router stops. An expired event is never
returned, and is dropped when its topic is next published or when the budget
needs its room.

## Memory budget

A pattern rule keeps a separate history for every topic it matches, so even
`max_samples(1)` can keep an event for each of many topics. `max_bytes` bounds
the whole realm's history, 16 MiB by default. It counts each stored topic's
name once, and for each event its payload as received, the disclosed publisher's
authid and authrole, its `authid` and `authrole` lists, and the fixed size of
the event record. The count approximates memory use and does not include
allocator or map overhead.

When an event pushes the realm over its budget, the oldest events of the realm
are dropped, by publication, whatever their topic, until it fits again. A topic
whose last event is dropped is removed and its name no longer counts. An event
that does not fit the budget by itself, with its topic name, is not kept, and
nothing else is dropped for it, so the topic's earlier events are still
returned.

## Reading the history

Call `wamp.subscription.get_events` with a subscription ID. The subscription
must exist, so subscribe first and then read the history, using the publication
IDs to drop events received both ways.

```rust
let subscription = session.subscribe("com.example.a", handler).send().await?;
let history = session
    .call("wamp.subscription.get_events")
    .arg(subscription.subscription_id)
    .kwarg("limit", 10)
    .send()
    .await?;
```

The result has one argument: a list of events, oldest first. Each event is a
dictionary with `timestamp`, `subscription`, `publication`, `topic`, and `args`
and `kwargs` when present. Events whose publisher was disclosed also have
`publisher`, `publisher_authid` and `publisher_authrole`. A pattern subscription
returns the events of every stored topic that it matches.

All keyword arguments are optional, and an event must match all of them:

| Keyword | Meaning |
| --- | --- |
| `limit` | Return at most this many events. |
| `reverse` | Newest first. With `limit`, returns the newest events. |
| `from_time`, `after_time` | Published at or after, or after, an RFC 3339 time. |
| `before_time`, `until_time` | Published before, or at or before, an RFC 3339 time. |
| `from_publication`, `after_publication` | Publication ID at or after, or after, the given ID. |
| `before_publication`, `until_publication` | Publication ID before, or at or before, the given ID. |
| `topic` | Only events published to this topic. |

Timestamps are UTC with millisecond precision, so a returned timestamp can be
passed back as a filter. Publication IDs grow within a realm, so they order its
events.

## Errors

| Error | When |
| --- | --- |
| `wamp.error.not_authorized` | The caller may not subscribe to the subscription's topic. |
| `wamp.error.no_such_subscription` | No subscription has the given ID. |
| `wamp.error.invalid_argument` | A missing subscription ID or a filter of the wrong type. |

The caller needs permission to call `wamp.subscription.get_events` and to
subscribe to the subscription's topic and match policy, through its role or
else the realm authorizer. In a realm without history rules the procedure is
routed like any other call.

## What is not returned

Events published with `exclude` or `eligible` session lists are not kept.
Events whose payload the router cannot decode, such as one in an opaque
`x_payload_serializer`, are left out of results.

Events published with `exclude_authid`, `eligible_authid`, `exclude_authrole`
or `eligible_authrole` are kept, and those lists are applied to the session
reading the history.

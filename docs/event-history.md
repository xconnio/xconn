# Event history

A realm can keep recent events so that clients can read them later, as described
in the WAMP Advanced Profile (Event History). The router announces
`event_history` in the broker role, and also the `callee` role, when the realm has
at least one history rule. It does not depend on the session meta API.

```rust
use xconn::router::{EventHistory, HistoryRule, RealmConfig};

let config = RealmConfig {
    event_history: EventHistory::new()
        // The last value of the topic, available to history queries.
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

With `wildcard`, each empty component matches one nonempty component. For
example, `com..status` matches `com.device.status`. All other text is literal.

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
name once. Each event contributes its fixed record size, retained payload,
disclosed publisher identity and identity filters. The budget counts encoded
bytes for encoded payloads and the size of the values for decoded payloads.
For encoded JSON messages, this includes the two array brackets retained for decoding.
It excludes spare container capacity, allocator and index overhead.
For encoded publications, history copies only the payload. The router can
release the original frame and cached decoded values after live delivery.

When an event pushes the realm over its budget, the oldest events of the realm
are dropped, by publication, whatever their topic, until it fits again. A topic
whose last event is dropped is removed and its name no longer counts. An event
that does not fit the budget by itself, with its topic name, is not kept, and
nothing else is dropped for it, so the topic's earlier events are still
returned.

## Reading the history

`Session::history` reads the events kept for a topic in one call. It does not
create a subscription and works even if nobody has subscribed to the topic.

```rust
let events = session
    .history("device.temperature")
    .limit(10)
    .reverse(true)
    .send()
    .await?;
for event in events {
    println!("{} {} {:?}", event.publication, event.timestamp, event.args);
}
```

It returns `HistoricalEvent`s, oldest first unless `reverse`, each with its
`publication`, `topic`, `timestamp`, `args` and `kwargs`, and `publisher`,
`publisher_authid` and `publisher_authrole` when the publisher was disclosed.
The builder sets the filters below. An event must match all of them:

| Filter | Meaning |
| --- | --- |
| `limit` | Return at most this many events. |
| `reverse` | Newest first. With `limit`, returns the newest events. |
| `from_time`, `after_time` | Published at or after, or after, an RFC 3339 time. |
| `before_time`, `until_time` | Published before, or at or before, an RFC 3339 time. |
| `from_publication`, `after_publication` | Publication ID at or after, or after, the given ID. |
| `before_publication`, `until_publication` | Publication ID before, or at or before, the given ID. |

Timestamps are UTC with millisecond precision, so a returned timestamp can be
passed back as a filter. Publication IDs grow within a realm, so they order its
events.

History queries and live subscriptions are independent. A publication between
a query and a later subscription can be missed. Subscribing first can deliver
live events before the query returns, and the two sets of events can overlap.
There is no atomic transition from history to live delivery.

`Session::history` calls the router procedure `io.xconn.history` with the topic
as its one argument and the filters as keyword arguments. Its result has one
argument: a list of event dictionaries with the keys of `HistoricalEvent` that
are present.

### wamp.subscription.get_events

The WAMP procedure reads the history of an existing subscription. Call it with
a subscription ID and the same filters, plus `topic` to return only the events
of one topic. Each event includes `subscription`, `publication`, `timestamp`,
and a `details` dictionary, plus `args` and `kwargs` when present. As with live
events, `details` includes the concrete topic for a pattern subscription and
publisher information when disclosed.

```rust
let subscription = session.subscribe("device.temperature", handler).send().await?;
let history = session
    .call("wamp.subscription.get_events")
    .arg(subscription.subscription_id)
    .kwarg("limit", 10)
    .send()
    .await?;
```

## Permissions

Grant `history` on the topics a role may read. A client can query stored events
without permission to subscribe or call arbitrary procedures. For example,
this role can read the history of one topic and receive no live updates.

```yaml
roles:
  analyst:
    - uri: device.temperature
      match: exact
      allow: [history]
```

Use `allow: [subscribe, history]` for both kinds of access. Rust's
`Permission::all()` includes history. For a history-only grant, use
`Permission::exact("device.temperature").allow([Action::History])`.

The WAMP procedure also requires `call` on `wamp.subscription.get_events`
and `subscribe` on the subscription. Both topic permissions must cover the
whole subscription even when a query supplies a narrower `topic` filter.
A prefix grant covers narrower prefixes and wildcard patterns whose fixed
prefix it covers. A wildcard grant covers an identical wildcard pattern.
An exact grant only covers an exact subscription.

If the topic is guarded, both interfaces also need the approval of its
[subscription guard](subscription-guards.md).

If a role does not grant history access, the authorizer receives
`Action::History` with the requested topic and match policy. For the WAMP
procedure, it can also receive `Action::Call` and `Action::Subscribe` for
permissions the role lacks. Each check retains the original call in
`request.message()`.

## Errors

`Session::history` returns these as an `Error` whose `application` has the URI.

| Error | When |
| --- | --- |
| `wamp.error.not_authorized` | The caller lacks a required permission. |
| `wamp.error.no_such_procedure` | History is disabled in the realm. |
| `wamp.error.no_such_subscription` | No subscription has the given ID. |
| `wamp.error.invalid_argument` | A missing topic or subscription ID, or a filter of the wrong type or a `limit` below 1. |
| `io.xconn.error.history_too_large` | The encoded reply exceeds the negotiated transport limit. Retry with a smaller `limit` or a narrower time range. |

`io.xconn.history` is reserved even when history is disabled. In that case
the router returns `wamp.error.no_such_procedure` and routes
`wamp.subscription.get_events` as an ordinary call.

## What is not returned

Events published with `exclude` or `eligible` session lists are not kept.
Events whose payload the router cannot decode, such as one in an opaque
`x_payload_serializer`, are left out of results.

Events published with `exclude_authid`, `eligible_authid`, `exclude_authrole`
or `eligible_authrole` are kept, and those lists are applied to the session
reading the history.

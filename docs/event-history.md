# Event history

A dashboard that just connected can show the last temperature reading before
the sensor publishes again. Enable history on the router to keep recent events
in memory. A [live subscription](pubsub.md) alone only delivers new events.

```mermaid
sequenceDiagram
    Sensor->>Router: Publish 21 °C
    Dashboard->>Router: Get last reading
    Router-->>Dashboard: Return 21 °C
    Dashboard->>Router: Subscribe
    Sensor->>Router: Publish 22 °C
    Router-->>Dashboard: Live event 22 °C
```

## Try it locally

Save this as `history.yaml`. The demo lets local clients publish and read
the last two readings on one topic. It also grants [probe access](probe.md)
so you can check for live subscribers.

```yaml title="history.yaml"
version: '1'
listen:
  websocket: 127.0.0.1:8083
realms:
  realm1:
    anonymous_role: demo
    roles:
      demo:
        - uri: device.temperature
          match: exact
          allow: [publish, history, probe]
    event_history:
      rules:
        - uri: device.temperature
          max_samples: 2
```

In one terminal, run `xconn serve -c history.yaml`. In another, publish
three readings, then ask the router for the retained events.

```sh
xconn publish --url ws://127.0.0.1:8083 device.temperature 20
xconn publish --url ws://127.0.0.1:8083 device.temperature 21
xconn publish --url ws://127.0.0.1:8083 device.temperature 22
xconn call --url ws://127.0.0.1:8083 io.xconn.history device.temperature
```

Look for `21` and `22` in the event arguments, oldest first. The third
publication displaced the first. Stop the router with Ctrl+C to clear the
history.

To expire readings after an hour, add `max_age_secs: 3600` beside
`max_samples`. See the [YAML settings](router-settings.md#event-history)
for the per-topic and per-realm limits.

## Configure an embedded Rust router

This fragment adds a realm to an existing `router`. It keeps the latest
temperature and up to an hour of telemetry, capped at 100 events per topic.

```rust
use std::time::Duration;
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

The default budget is 16 MiB per realm. A prefix rule can match thousands
of topics, each with its own sample limit. Set `event_history.max_bytes`
to bound the total. This budget covers topic names, event records, retained
payloads, disclosed publisher identities and filters. Allow extra process
memory for indexes and allocation overhead.

When a new event exceeds the remaining budget, the router evicts the oldest
events across all topics until it fits. If the event and its topic name
cannot fit even in an empty history, the router skips the event and leaves
earlier readings intact.

## Reading the history

`Session::history` reads the events kept for a topic in one call. It does not
create a subscription and works even if nobody has subscribed to the topic.

=== "Rust"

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

=== "Go"

    ```go title="history/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"
    	"time"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	session, err := xconn.ConnectAnonymous(context.Background(), "ws://localhost:8083", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	response := session.History("device.temperature").Limit(10).Reverse(true).Send()
    	if response.Err != nil {
    		log.Fatal(response.Err)
    	}

    	for _, event := range response.Events {
    		fmt.Println(event.Timestamp.Format(time.RFC3339), event.Args())
    	}
    }
    ```

    Run it with `go run ./history`.

=== "Dart"

    ```dart title="bin/history.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("ws://localhost:8083", "realm1");
      final events = await session.history("device.temperature").limit(10).reverse(true);
      for (final event in events) {
        print("${event.timestamp} ${event.args}");
      }
      await session.close();
    }
    ```

    Run it with `dart run bin/history.dart`.

=== "Python"

    ```python title="history.py"
    from xconn import connect_anonymous

    with connect_anonymous("ws://localhost:8083", "realm1") as session:
        for event in session.history("device.temperature").limit(10).reverse(True).send():
            print(event.timestamp, event.args)
    ```

    Run it with `python history.py`. With `AsyncSession`, await the request instead of calling `send()`.

=== "JavaScript"

    ```js title="history.js"
    import { connect } from "@xconnio/xconn";

    const session = await connect("ws://localhost:8083", "realm1");
    for (const event of await session.history("device.temperature").limit(10).reverse()) {
        console.log(event.timestamp, event.args);
    }
    await session.close();
    ```

The Go, Dart, Python and JavaScript programs use the router from [Try it locally](#try-it-locally).
They print the newest reading first, `22` and then `21`.

A read returns `HistoricalEvent`s, oldest first unless `reverse`, each with its
`publication`, `topic`, `timestamp`, `args` and `kwargs`, and `publisher`,
`publisher_authid` and `publisher_authrole` when the publisher was disclosed.
Go reads them as it does for a live event, for example with `event.Topic()`. A
publisher that was not disclosed is zero or empty in Go, null in
Dart, `None` in Python and undefined in JavaScript.

The builder sets the filters below. An event must match all of them. Go, Dart
and JavaScript spell the names their own way, such as `FromTime` and `fromTime`.
All except Rust take their own time type, such as `time.Time`, `DateTime`,
`datetime` or `Date`, instead of an RFC 3339 string:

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
A malformed reply, such as one with an invalid timestamp, is an error without
one, or a `ProtocolError` in Dart, Python and JavaScript.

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

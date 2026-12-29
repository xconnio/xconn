# Roles and permissions

A device should be able to publish readings. A dashboard should be able to
read them without being able to impersonate the device. Give each a separate
role in the same realm. [Authentication](authentication/README.md) identifies
the user, and the role determines which operations the router permits.

## Run a local example

Save this as `permissions.yaml`. It uses port 8082 so you can leave the
[quickstart](router.md) running. The tickets below are public demo values.
Use them only on loopback. For a remote deployment, use unique credentials
and [TLS](transports/websocket.md#use-tls).

```yaml title="permissions.yaml"
version: '1'
listen:
  websocket: 127.0.0.1:8082
realms:
  realm1:
    roles:
      device:
        - uri: home.temperature
          match: exact
          allow: [publish]
      dashboard:
        - uri: home.temperature
          match: exact
          allow: [subscribe]
    users:
      - authid: sensor
        role: device
        ticket: demo-sensor
      - authid: display
        role: dashboard
        ticket: demo-display
```

In **terminal 1**, check the file and start the router.

```sh
xconn validate -c permissions.yaml
xconn serve -c permissions.yaml
```

In **terminal 2**, subscribe as the dashboard. Wait for the subscription
confirmation before publishing.

```sh
xconn subscribe --url ws://127.0.0.1:8082 --authid display --ticket demo-display home.temperature
```

In **terminal 3**, publish a reading as the sensor.

```sh
xconn publish --url ws://127.0.0.1:8082 --authid sensor --ticket demo-sensor home.temperature 21
```

Terminal 2 should show `21` in the event's `args` array.

## Verify that the router denies a write

In terminal 3, repeat the publication with the dashboard credentials.

```sh
xconn publish --url ws://127.0.0.1:8082 --authid display --ticket demo-display home.temperature 99
```

Expect `wamp.error.not_authorized`. The dashboard can log in, but its role
only allows subscriptions. Terminal 2 should receive no new reading.
Press Ctrl+C in terminals 2 and 1 when you finish.

## Choose a match rule

Each permission pairs a URI with a list of allowed operations. A URI is
the name of a procedure or topic. Choose the narrowest match that covers
the names your application uses.

| `match` | Example `uri` | What it covers |
| --- | --- | --- |
| `exact` | `home.temperature` | Only that name |
| `prefix` (default) | `home.` | Every name beginning with `home.` |
| `wildcard` | `home..temperature` | One nonempty component in the gap, such as `home.kitchen.temperature` |

The trailing dot matters. A prefix of `home` also matches `homework`.
An empty prefix (`uri: ''`) covers every name.

Clients can also subscribe or register with a `prefix` or `wildcard` match. The
permission must cover every name that pattern can match. For example, `exact`
permission for `home.temperature` does not allow a prefix subscription to it. A
`wildcard` permission allows a wildcard request only for the same pattern.

## Choose operations

| To let a client… | Add to `allow` |
| --- | --- |
| Offer a procedure | `register` |
| Invoke a procedure | `call` |
| Send events | `publish` |
| Receive live events | `subscribe` |
| Read [past events](event-history.md) | `history` |
| [Check for callees or subscribers](probe.md) | `probe` |
| [Approve subscriptions](subscription-guards.md) | `guard` |

Grant `history` and `subscribe` separately. Granting `guard` makes approval
a requirement for matching subscriptions across the realm, including those
from other roles.

When you [reload a changed realm](management.md), its clients disconnect.
Reconnect them to test their new permissions.

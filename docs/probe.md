# Probing for callees and subscribers

The router procedure `io.xconn.probe` tells whether a call to a procedure would
reach a callee, or whether a topic has subscribers.

```rust
let reply = session.call("io.xconn.probe").arg("com.foo.bar").arg("callees").await?;
```

The answer is a hint. A callee can leave between the probe and the call, so
callers must still handle `wamp.error.no_such_procedure`.

## What is counted

- `callees` counts the callees of the registration that a call would be routed
  to, including prefix and wildcard registrations. A shared registration can
  have several. The calling session counts if it is one of them.
- `subscribers` counts the sessions whose exact, prefix or wildcard
  subscriptions match the topic, each once. The calling session is left out,
  because a publisher does not receive its own events by default.

A procedure that the router answers itself has one callee, the router, whatever
is registered. These are `io.xconn.probe`, `io.xconn.history` and
`wamp.subscription.get_events` with [event history](event-history.md) enabled,
and the `wamp.session.*` procedures with the session meta API enabled. Without
event history, `io.xconn.history` has no callees.

The URI is always exact; a pattern cannot be probed. Publication options such as
`eligible` are not considered.

To skip expensive work when nobody is listening, avoid a probe before each
publication. It costs a round trip, and the router already drops events that
have no subscribers.

## Permissions

Probing reveals when other sessions come and go, so it needs the `probe` action
on the URI. Permission to call, publish or subscribe does not include it.

```yaml
roles:
  backend:
    - uri: com.foo.bar
      match: exact
      allow: [publish, probe]
```

In Rust, grant `Action::Probe`; `Permission::all()` includes it. If no role
permission grants access, the authorizer receives `Action::Probe` with the
probed URI.

## Protocol

Call `io.xconn.probe` with the URI and either `"callees"` or `"subscribers"` as
arguments. The result has one argument, the count.

The procedure name is reserved, so clients cannot register it.

| Error | When |
| --- | --- |
| `wamp.error.not_authorized` | The caller lacks the `probe` permission. |
| `wamp.error.invalid_argument` | A missing or invalid argument. |
| `wamp.error.no_such_procedure` | The router predates probing. |

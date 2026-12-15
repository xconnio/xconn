# Probing for callees and subscribers

`Session::probe` asks the router whether a call to a procedure would reach a
callee, or whether a topic has subscribers.

```rust
if session.probe("com.foo.bar").callees().await?.exists() {
    // A callee is registered.
}

let listeners = session.probe("com.foo.bar").subscribers().await?.count;
```

The blocking API is the same, with an explicit `send()`.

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
is registered:

- `io.xconn.probe`, always.
- `io.xconn.history` and `wamp.subscription.get_events`, with
  [event history](event-history.md) enabled. Without it, `io.xconn.history` has
  no callees.
- The `wamp.session.*` procedures, with the session meta API enabled.

The URI is always exact; a pattern cannot be probed. Publication options such as
`eligible` are not considered.

## Waiting for a callee or subscriber

A probe returns the current count at once, even when it is zero. `wait` returns
once there is a callee or subscriber, immediately if there already is:

```rust
session.probe("com.foo.bar").callees().wait(Duration::from_secs(30)).await?;
```

It fails if the timeout expires or the session disconnects first. To call the
procedure as soon as it is registered, use `CallBuilder::send_when_available`.

## Watching for changes

```rust
let watcher = session
    .probe("com.foo.bar")
    .subscribers()
    .watch(|available| async move {
        println!("Subscribed: {available}");
    })
    .await?;
```

The handler receives a boolean, not a count. It first receives the current
state, so no separate probe is needed, then `true` when the first match appears
and `false` when the last one leaves. Further matches in between are not
reported. Its calls never overlap. Changes that are undone before the handler or
the connection is ready are skipped, so it can miss a callee that left and came
straight back.

Keep the returned `ProbeWatcher`: dropping it ends the watch. The watch also
ends when the session disconnects, without a final call to the handler, and
must be started again on a new session.

To skip expensive work when nobody is listening, watch the topic and keep the
last state in the application. A probe before each publication costs a round
trip, and the router already drops events that have no subscribers.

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
probed URI. Permission is checked when a watch starts, not for each update.

## Protocol

`Session::probe` calls the router procedure `io.xconn.probe` with the URI and
either `"callees"` or `"subscribers"` as arguments. The result has one argument,
the count.

With the keyword argument `watch: true` the call stays open. Its progressive
results have one boolean argument: first the current availability, then each
change. It requires the `receive_progress` option, and ends with
`wamp.error.canceled` when the caller cancels it or its `timeout` option expires.

The procedure name is reserved, so clients cannot register it.

| Error | When |
| --- | --- |
| `wamp.error.not_authorized` | The caller lacks the `probe` permission. |
| `wamp.error.invalid_argument` | A missing or invalid argument, or `watch` without `receive_progress`. |
| `wamp.error.no_such_procedure` | The router predates probing. |

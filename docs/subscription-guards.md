# Subscription guards

A guard lets a trusted backend decide who may subscribe to a topic. The router
knows the subscriber's authenticated identity, and the backend knows, for
example, which customer owns an order.

```rust
let guard = session
    .guard_subscription("com.example.orders.", |request| async move {
        customer_owns_order(&request.authid, &request.topic).await
    })
    .prefix()
    .await?;
```

A guard covers one exact topic unless `prefix()` or `wildcard()` is set. The
handler receives a `SubscriptionGuardRequest` with the exact `topic` and the
subscriber's `session_id`, `authid` and `authrole`, all supplied by the router.
It returns whether to allow the subscription. The blocking API is the same, with
a handler that returns a `bool` and an explicit `send()`.

Subscribers do not change. A rejected subscription fails with
`wamp.error.authorization_failed`, as when the role lacks the permission.

The guard lasts until `guard.remove()` or until its session disconnects.
Dropping the handle does not remove it. After a reconnect, declare it again.

## Permissions

Grant the `guard` action on the topics to protect:

```yaml
roles:
  backend:
    - uri: com.example.orders.
      match: prefix
      allow: [publish, guard]
  customer:
    - uri: com.example.orders.
      match: prefix
      allow: [subscribe]
```

In Rust, grant `Action::Guard`. The grant does two things:

- The role can declare guards. One permission must cover the whole declaration.
- Every role in the realm, including the backend's, needs a guard's approval to
  subscribe to a matching topic. This applies even before a guard connects.

Guarding is opt-in: `Permission::all()` does not include `guard`, and a realm
without the grant needs no guards. The authorizer is not asked for `guard`
access and cannot bypass the requirement.

`Router::remove_role` removes the requirement that the role's grants added,
along with the guards that its sessions declared.

## How the router decides

1. The subscriber needs `subscribe` access as usual. A guard cannot grant it.
2. If the topic is guarded, the router asks the guard that matches it. Only a
   lone `true` approves. The subscription does not exist until then.
3. The router rejects the subscription if no matching guard is connected, or if
   the guard denies it, fails, disconnects, or does not answer within 5 seconds.

A prefix or wildcard subscription that could match a guarded topic is always
rejected, because a guard decides on exact topics. For example, a grant on
`com.orders..updates` blocks a prefix subscription to `com.orders.`, but not a
wildcard subscription to `com.orders..status`.

An approved subscription stays active when its guard disconnects. Approval is
not checked again, so unsubscribe or kill a session to end its access.

Reading [event history](event-history.md) of a guarded topic needs the same
approval, in addition to the `history` permission. It fails with
`wamp.error.not_authorized`, or `wamp.error.canceled` if the caller cancels it
while the guard decides.

Other traffic continues while a guard decides, including the subscriber's. At
most 256 requests of one session and 4096 of a realm wait at a time; further ones
are rejected. An `xconn` client sends its subscriptions one after another, so a
slow guard delays the same session's later ones.

## Several guards

Active guards in a realm cannot overlap. A second declaration that shares any
topic with an active guard fails with `io.xconn.error.guard_overlap`, so each
topic has one guard. Separate guards can divide the topics of one grant. A
replacement can take over once the previous guard is removed or disconnects.

## Logging

The router logs with `tracing`: matches, decisions and overlapping patterns at
TRACE, added and removed guards at DEBUG, and unavailable guards, timeouts and
invalid replies at WARN.

## Protocol

A guard is a WAMP registration of `io.xconn.guard.subscription.` followed by the
topic pattern, with the usual `match` option. Only the router can call it.
The invocation has the keyword arguments `topic`, `session`, `authid` and
`authrole`, and the result must have one boolean argument and no keyword
arguments.

A router that predates guards treats the declaration as an ordinary registration
and does not guard anything, so update the router first.

| Error | When |
| --- | --- |
| `wamp.error.authorization_failed` | The role may not guard the whole pattern, or a client calls a guard. |
| `io.xconn.error.guard_overlap` | The pattern overlaps an active guard. |

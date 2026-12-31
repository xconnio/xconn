# Subscription guards

Suppose each customer can follow their own order at `com.example.orders.42`.
A [role](permissions.md) can allow subscriptions to the orders prefix, but
only your application knows who owns order 42. A guard asks your backend
to check ownership when a customer subscribes.

```mermaid
sequenceDiagram
    Customer->>Router: Subscribe to order 42
    Router->>Guard: Owns order 42?
    Guard-->>Router: Yes
    Router-->>Customer: Subscription confirmed
```

## Permissions

Give the backend `guard` access and customers `subscribe` access. Granting
`guard` takes effect immediately. Have the backend ready before clients start
subscribing. To try it on your computer, save this as `guards.yaml`. The tickets
are public demo values.

```yaml title="guards.yaml"
version: "1"
listen:
  websocket: 127.0.0.1:8084
realms:
  realm1:
    roles:
      backend:
        - uri: com.example.orders.
          match: prefix
          allow: [publish, guard]
      customer:
        - uri: com.example.orders.
          match: prefix
          allow: [subscribe]
    users:
      - authid: backend
        role: backend
        ticket: demo-backend
      - authid: alice
        role: customer
        ticket: demo-alice
      - authid: bob
        role: customer
        ticket: demo-bob
```

```sh
xconn serve --config guards.yaml
```

In Rust, grant `Action::Guard`. The grant does two things:

- The role can declare guards. One permission must cover the whole declaration.
- Every role in the realm, including the backend's, needs a guard's approval to
  subscribe to a matching topic. This applies even before a guard connects.

Guarding is opt-in: `Permission::all()` does not include `guard`, and a realm
without the grant needs no guards. The authorizer is not asked for `guard`
access and cannot bypass the requirement.

Go, Dart and Python have no `guard` permission for embedded routers. Their
sessions can guard topics on an `xconn` router or an embedded Rust router.

`Router::remove_role` removes the requirement that the role's grants added,
along with the guards that its sessions declared.

## Register the guard

In the backend, use a session with the `backend` role. The handler looks up the
order identified by the topic and checks it against the authenticated customer
ID. The Rust fragment calls your own `customer_owns_order` function. The other
programs keep the owners in a map and connect to the router above.

=== "Rust"

    ```rust
    let guard = session
        .guard_subscription("com.example.orders.", |request| async move {
            customer_owns_order(&request.authid, &request.topic).await
        })
        .prefix()
        .await?;
    ```

=== "Go"

    ```go title="guard/main.go"
    package main

    import (
    	"context"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    var owners = map[string]string{"com.example.orders.42": "alice"}

    func main() {
    	ctx := context.Background()
    	session, err := xconn.ConnectTicket(ctx, "ws://localhost:8084", "realm1", "backend", "demo-backend")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	guard := session.GuardSubscription("com.example.orders.", func(
    		_ context.Context, request xconn.SubscriptionGuardRequest,
    	) bool {
    		owner, found := owners[request.Topic]
    		return found && owner == request.AuthID
    	}).Prefix().Send()
    	if guard.Err != nil {
    		log.Fatal(guard.Err)
    	}
    	log.Println("Guarding orders")

    	<-session.Done()
    }
    ```

    Run it with `go run ./guard`.

=== "Dart"

    ```dart title="bin/guard.dart"
    import "package:xconn/xconn.dart";

    const owners = {"com.example.orders.42": "alice"};

    Future<void> main() async {
      final session = await connectTicket("ws://localhost:8084", "realm1", "backend", "demo-backend");
      await session
          .guardSubscription("com.example.orders.", (request) => owners[request.topic] == request.authid)
          .prefix();
      print("Guarding orders");
    }
    ```

    Run it with `dart run bin/guard.dart`.

=== "Python"

    ```python title="guard.py"
    import threading

    from xconn import Client, TicketAuthenticator

    OWNERS = {"com.example.orders.42": "alice"}


    def owns_order(request):
        return OWNERS.get(request.topic) == request.authid


    disconnected = threading.Event()
    client = Client(TicketAuthenticator("backend", "demo-backend"))
    with client.connect("ws://localhost:8084", "realm1", disconnect_callback=disconnected.set) as session:
        session.guard_subscription("com.example.orders.", owns_order).prefix().send()
        print("Guarding orders")
        disconnected.wait()
    ```

    Run it with `python guard.py`.

=== "Python (asyncio)"

    ```python title="guard_async.py"
    import asyncio

    from xconn import AsyncClient, TicketAuthenticator

    OWNERS = {"com.example.orders.42": "alice"}


    async def owns_order(request):
        return OWNERS.get(request.topic) == request.authid


    async def main():
        disconnected = asyncio.Event()
        client = AsyncClient(TicketAuthenticator("backend", "demo-backend"))
        async with await client.connect("ws://localhost:8084", "realm1", disconnect_callback=disconnected.set) as session:
            await session.guard_subscription("com.example.orders.", owns_order).prefix()
            print("Guarding orders")
            await disconnected.wait()


    asyncio.run(main())
    ```

    Run it with `python guard_async.py`.

=== "JavaScript"

    ```js title="guard.mjs"
    import { connectTicket } from "@xconnio/xconn";

    const owners = { "com.example.orders.42": "alice" };

    const session = await connectTicket("ws://localhost:8084", "realm1", "backend", "demo-backend");
    await session
        .guardSubscription("com.example.orders.", ({ topic, authid }) => owners[topic] === authid)
        .prefix();
    console.log("Guarding orders");
    ```

    Run it with `node --import ./setup.mjs guard.mjs`.

A guard covers one exact topic unless `prefix()` or `wildcard()` is set. The
handler receives a `SubscriptionGuardRequest` with the exact topic and the
subscriber's session ID, authid and authrole, all supplied by the router.
It returns whether to allow the subscription. In Rust, the blocking API is the
same, with a handler that returns a `bool` and an explicit `send()`. In Dart, the
handler can return a `bool` or a `Future<bool>`, and an exception denies the
subscription. In Go, the handler's context ends if the router stops waiting.

In Python and JavaScript, only `True` or `true` itself approves. Any other value,
or an exception, denies the subscription. The handler can be a coroutine function
with Python's `AsyncSession`, and can return a promise in JavaScript.

Subscribers do not change. A rejected subscription fails with
`wamp.error.not_authorized`, as when the role lacks the permission.

The guard lasts until `guard.remove()`, `guard.Remove()` in Go, or until its
session disconnects. Dropping the handle does not remove it. After a reconnect,
declare it again.

To check the policy, subscribe as the owner:

```sh
xconn subscribe --url ws://127.0.0.1:8084 --authid alice --ticket demo-alice com.example.orders.42
```

Then repeat as a different customer, which fails with `wamp.error.not_authorized`:

```sh
xconn subscribe --url ws://127.0.0.1:8084 --authid bob --ticket demo-bob com.example.orders.42
```

Stop the backend and try a new subscription. Even the owner should now be denied.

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
| `wamp.error.not_authorized` | The role may not guard the whole pattern, or a client calls a guard. |
| `io.xconn.error.guard_overlap` | The pattern overlaps an active guard. |

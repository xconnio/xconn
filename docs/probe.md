# Probing for callees and subscribers

Use a probe to check whether a service is ready or whether anyone is listening
to a topic. The router answers yes or no without revealing a count. A probe
doesn't reserve a service. A subsequent [call](rpc.md) can still fail with
`wamp.error.no_such_procedure`.

## Try it locally

Start the [event history demo](event-history.md#try-it-locally). Its role
allows `probe` on `device.temperature`. The default quickstart role lacks
this permission.

```sh
xconn call --url ws://127.0.0.1:8083 io.xconn.probe device.temperature subscribers
```

Expect `false` in the result's `args` array. The router can keep past
events even when nobody is listening. To see `true`, add `subscribe` to
the demo role's `allow` list, restart the router and leave this command
running in a separate terminal while you repeat the probe.

```sh
xconn subscribe --url ws://127.0.0.1:8083 device.temperature
```

## Check once

The following fragments use a connected session with [probe permission](#permissions)
on `com.foo.bar`. Use `callees()` for a procedure or `subscribers()` for a topic.
The blocking Rust and Python APIs require an explicit `send()`. Python also has an asyncio API, in which
you can await the probe, `wait()` and `watch()`.

=== "Rust"

    ```rust
    if session.probe("com.foo.bar").callees().await? {
        println!("Service available");
    }
    ```

=== "Go"

    ```go
    response := session.Probe("com.foo.bar").Callees().Send()
    if response.Err != nil {
    	return response.Err
    }
    if response.Available {
    	fmt.Println("Service available")
    }
    ```

=== "Dart"

    ```dart
    if (await session.probe("com.foo.bar").callees()) {
      print("Service available");
    }
    ```

=== "Python"

    ```python
    if session.probe("com.foo.bar").callees().send():
        print("Service available")
    ```

=== "JavaScript"

    ```js
    if (await session.probe("com.foo.bar").callees()) {
        console.log("Service available");
    }
    ```

A missing permission is an error, not a `false` answer.

## What is included

- `callees` looks for an exact, prefix or wildcard registration that matches the
  procedure. The calling session's own registrations are included.
- `subscribers` looks for an exact, prefix or wildcard subscription that matches
  the topic. The calling session's own subscriptions are left out, because a
  publisher does not receive its own events by default.

The router itself answers probes for these built-in procedures:

- `io.xconn.probe`, always.
- `io.xconn.history` and `wamp.subscription.get_events`, with
  [event history](event-history.md) enabled. Without it, `io.xconn.history` has
  no callees.
- The `wamp.session.*` procedures, with the session meta API enabled.

The URI is always exact; a pattern cannot be probed. Publication options such as
`eligible` are not considered.

## Waiting for a callee or subscriber

A probe answers at once, even when nobody is there. `wait` returns once there is
a callee or subscriber, immediately if there already is:

=== "Rust"

    ```rust
    use std::time::Duration;

    session.probe("com.foo.bar").callees().wait(Duration::from_secs(30)).await?;
    ```

=== "Go"

    ```go
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := session.Probe("com.foo.bar").Callees().Wait(ctx); err != nil {
    	return err
    }
    ```

=== "Dart"

    ```dart
    await session.probe("com.foo.bar").callees().wait(timeout: const Duration(seconds: 30));
    ```

=== "Python"

    ```python
    session.probe("com.foo.bar").callees().wait(timeout=30)
    ```

=== "JavaScript"

    ```js
    await session.probe("com.foo.bar").callees().wait({ timeout: 30_000 });
    ```

It fails if the timeout expires or the session disconnects first. A timeout
raises `TimeoutError` in Python and rejects with a `TimeoutError` in JavaScript.
The timeout is optional in both. Pass one to a blocking wait in Python, which
Ctrl+C does not interrupt.

To stop waiting earlier:

- In Go, cancel the context.
- In Dart, [watch](#watching-for-changes) instead and cancel the subscription.
- In Python, cancel the asyncio task.
- In JavaScript, pass an abort `signal`.

To call a procedure as soon as it is registered, wait for its callee and then
send the call once:

=== "Rust"

    ```rust
    session.probe("com.foo.bar").callees().wait(Duration::from_secs(30)).await?;
    let result = session.call("com.foo.bar").await?;
    ```

=== "Go"

    ```go
    if err := session.Probe("com.foo.bar").Callees().Wait(ctx); err != nil {
    	return err
    }
    result := session.Call("com.foo.bar").SendContext(ctx)
    ```

=== "Dart"

    ```dart
    await session.probe("com.foo.bar").callees().wait(timeout: const Duration(seconds: 30));
    final result = await session.call("com.foo.bar");
    ```

=== "Python"

    ```python
    session.probe("com.foo.bar").callees().wait(timeout=30)
    result = session.call("com.foo.bar").send()
    ```

=== "JavaScript"

    ```js
    await session.probe("com.foo.bar").callees().wait({ timeout: 30_000 });
    const result = await session.call("com.foo.bar");
    ```

Waiting needs [probe permission](#permissions) as well as permission to call. Except
in Go, the timeout covers only the wait, not the call. The callee can
disconnect before the call arrives, so still handle errors from the call. In Rust,
check `result.error` for an error from the router or callee.

Don't retry on `wamp.error.no_such_procedure` unless the call is safe to repeat:
a callee can return the same error after doing some of the work.

## Watching for changes

=== "Rust"

    ```rust
    let watcher = session
        .probe("com.foo.bar")
        .subscribers()
        .watch(|available| async move {
            println!("Subscribed: {available}");
        })
        .await?;
    ```

=== "Go"

    ```go title="watch/main.go"
    package main

    import (
    	"context"
    	"fmt"
    	"log"

    	"github.com/xconnio/xconn/bindings/go"
    )

    func main() {
    	ctx := context.Background()
    	session, err := xconn.ConnectAnonymous(ctx, "ws://localhost:8083", "realm1")
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer session.Close()

    	watcher, err := session.Probe("device.temperature").Subscribers().Watch(ctx, func(available bool) {
    		fmt.Println("Subscribed:", available)
    	})
    	if err != nil {
    		log.Fatal(err)
    	}
    	defer watcher.Close()

    	<-session.Done()
    }
    ```

    Run it with `go run ./watch`.

=== "Dart"

    ```dart title="bin/watch.dart"
    import "package:xconn/xconn.dart";

    Future<void> main() async {
      final session = await connectAnonymous("ws://localhost:8083", "realm1");
      await for (final available in session.probe("device.temperature").subscribers().watch()) {
        print("Subscribed: $available");
      }
    }
    ```

    Run it with `dart run bin/watch.dart`.

=== "Python"

    ```python
    def handler(available):
        print("Subscribed:", available)

    watcher = session.probe("com.foo.bar").subscribers().watch(handler)
    ```

=== "JavaScript"

    ```js
    const watcher = await session
        .probe("com.foo.bar")
        .subscribers()
        .watch((available) => console.log("Subscribed:", available));
    ```

The Go and Dart programs use the router from [Try it locally](#try-it-locally),
with `subscribe` added to the demo role. They print `Subscribed: false`, then
`Subscribed: true` once the `xconn subscribe` command runs.

The handler first receives the current state, so no separate probe is needed,
then `true` when the first match appears and `false` when the last one leaves.
Further matches in between are not reported. Its calls never overlap. Changes
that are undone before the handler or the connection is ready are skipped, so it
can miss a callee that left and came straight back.

The watch ends when the session disconnects, without a final call to the
handler, and must be started again on a new session. To end it earlier:

- In Rust, drop the returned `ProbeWatcher`. Keep it for as long as you need the
  watch.
- In Go, close the returned `ProbeWatcher` or cancel the context.
- In Dart, `watch` returns a `Stream<bool>` in place of a handler. Cancel its
  subscription. Changes are skipped while the subscription is paused, which
  includes the time an `await for` spends in its body. The stream closes when
  the session disconnects.
- In Python and JavaScript, call `watcher.cancel()`. The watch stays open if you
  drop the watcher.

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

Go, Dart and Python do not have a `probe` permission for embedded routers. There,
probes are allowed to the default `trusted` role and to an authorizer that accepts
them.

## Protocol

The `probe` method of a session calls the router procedure `io.xconn.probe` with the URI and
either `"callees"` or `"subscribers"` as arguments. The result has one boolean
argument.

With the keyword argument `watch: true` the call stays open. Its progressive
results have one boolean argument: first the current availability, then each
change. It requires the `receive_progress` option, and ends with
`wamp.error.canceled` when the caller cancels it, or `wamp.error.timeout` when its `timeout` option
expires.

The procedure name is reserved, so clients cannot register it.

| Error | When |
| --- | --- |
| `wamp.error.not_authorized` | The caller lacks the `probe` permission. |
| `wamp.error.invalid_argument` | A missing or invalid argument, or `watch` without `receive_progress`. |
| `wamp.error.no_such_procedure` | The router predates probing. |

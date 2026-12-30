# Slow consumers

The router queues outgoing messages separately for each network client.
By default, the router applies a limit of 16 MiB or 65,536 messages,
whichever comes first. It counts replies to the client's own requests
separately from other messages. A single message can exceed the byte limit.

When an event has multiple recipients, writers share its encoded bytes for
each built-in codec. Each subscriber still counts the full estimated event
size and one message against its own limits. Custom serializers encode events
independently unless they opt into a shared codec.

In-process sessions have no queue limits. If they fall behind, the router's
memory use can grow without bound.

```rust
let router = Router::new().with_slow_consumer_limits(16 * 1024 * 1024, Duration::from_secs(10))?;
```

## What happens when the queue is full

| When the queue fills with | Router response |
| --- | --- |
| Events for a subscriber | Disconnect the subscriber with `GOODBYE` and `xconn.close.slow_consumer`. |
| Replies to a caller | Pause reads from the caller until the replies drain. |
| Invocations for a callee | Send new calls to another callee of a shared registration that has room, in the order of its invocation policy. If every callee is full, reject them with `wamp.error.unavailable`. |

Subscribers can reconnect after a disconnect. Publishers and other subscribers
continue normally. The router keeps reading from a busy callee so it can
return results. If the same session also has a full queue of replies to its
own calls, the read pause delays its results for other callers.

The router always queues messages it generates itself, including meta events
and errors for calls that have ended.

Each `Session::probe` watch has at most one update in the queue. The router
writes the state that is current when the client can accept it, so a slow client
skips changes that were undone instead of building up a backlog.

## Monitoring

Each client disconnected as a slow consumer is logged as a `tracing` warning
with its session ID, realm, authid, authrole and the reason.
`Router::slow_consumer_count` returns how many have been disconnected so far.

Set the router limits in the [`clients` section](router-settings.md#client-limits) of the CLI configuration.

## Write deadline

By default, the router disconnects a client if a write blocks for more than
10 seconds. Pending calls to that client fail regardless of its role.

## Busy clients

After processing 32 consecutive messages, a session yields so other sessions
can run even when the client keeps sending messages.

## Vanished clients

Network loss or a NAT timeout can leave a connection half open. Keepalive
detects these connections by pinging idle clients and disconnecting those
that fail to reply in time. While writes are pending, the write deadline
applies instead. The router skips in-process sessions and transports without
ping support, including WebRTC.

```rust
let router = Router::new().with_keepalive(Duration::from_secs(30), Duration::from_secs(10))?;
```

By default, the CLI router pings clients after 30 seconds of inactivity and
waits 10 seconds for a reply. Set `ping_interval_secs` and `ping_timeout_secs`
under `clients` to change these intervals. Set `ping_interval_secs` to zero
to disable pings.

## Call timeouts

A call with the `timeout` option, in milliseconds, ends with
`wamp.error.timeout` when the timeout expires, and the callee receives
`INTERRUPT`.

=== "Rust"

    ```rust
    session.call("example.slow").option("timeout", 5000).await?;
    ```

=== "Go"

    ```go
    result := session.Call("example.slow").CallTimeout(5 * time.Second).Send()
    ```

=== "Python"

    ```python
    session.call("example.slow").call_timeout(5).send()
    ```

=== "Dart"

    ```dart
    await session.call("example.slow").callTimeout(const Duration(seconds: 5));
    ```

=== "JavaScript"

    ```js
    await session.call("example.slow").callTimeout(5000);
    ```

A local limit, such as a Go context's deadline or `timeout()` in Dart and JavaScript, is separate from
this one.

The router's own calls to [subscription guards](subscription-guards.md) time out
after 5 seconds. A guard whose queue is full is not called, and the subscription
is rejected.

## Disconnecting

The router sends `GOODBYE` in place of anything still queued, waits up to a
second for it to be written, and closes the connection. A client that has
stopped reading entirely sees only the close. The session leaves its realm as
usual, and `wamp.session.on_leave` is published. `Router::close` and session
kills send their `GOODBYE` the same way.

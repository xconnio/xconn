# Slow consumers

A client that reads slower than the router sends to it never slows down or
disconnects anyone else. The router queues each client's messages without
waiting for it, and disconnects a client that falls too far behind, as NATS
and Redis do.

A client is a slow consumer when either:

- more than 16 MiB, or 65,536 messages, wait to be sent to it, or
- a write to it blocks for more than 10 seconds. In-process sessions have no
  write deadline.

A single message larger than the limit is still accepted.

```rust
let router = Router::new().with_slow_consumer_limits(16 * 1024 * 1024, Duration::from_secs(10))?;
```

## What happens

- The router sends `GOODBYE` with reason `xconn.close.slow_consumer` in place of
  the queued messages, waits up to a second for it to be written, and closes
  the connection. A client that has stopped reading entirely sees only the
  close.
- The session leaves its realm as usual: `wamp.session.on_leave` is published,
  and its subscriptions and registrations go away. Calls pending on it end
  with an error.
- Messages the router sends on its own account, such as errors for calls that
  ended and meta events, are never refused, so a burst the router causes never
  disconnects a client.

A publisher is never slowed by its subscribers. Healthy subscribers get every
event, in order; a slow one is disconnected rather than silently missing
events, and can reconnect.

`Router::close`, session kills and realm removal send their `GOODBYE` the same
way, ahead of anything still queued.

## Call timeouts

A call with the `timeout` option, in milliseconds, ends with
`wamp.error.canceled` when the timeout expires, and the callee receives
`INTERRUPT`.

```rust
session.call("example.slow").option("timeout", 5000).await?;
```

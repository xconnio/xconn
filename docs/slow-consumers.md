# Slow consumers

A client that reads slower than the router sends to it never slows down or
disconnects anyone else. The router queues each client's messages without
waiting for it.

A client's queue is full when more than 16 MiB, or 65,536 messages, wait to be
sent to it. A single message larger than the limit is still accepted. The
limits don't apply to in-process sessions, which are part of the application:
one that falls behind grows the router's memory instead.

```rust
let router = Router::new().with_slow_consumer_limits(16 * 1024 * 1024, Duration::from_secs(10))?;
```

## What happens when the queue is full

| Slow client | What happens to it | Effect on others |
| --- | --- | --- |
| Subscriber | Disconnected with `GOODBYE` `xconn.close.slow_consumer` | None |
| Caller | The router stops reading from it until its queue drains | None |
| Callee | Stays connected; new calls to it fail with `wamp.error.unavailable` | None |

- A subscriber is disconnected rather than silently missing events, and can
  reconnect. Publishers and other subscribers are never slowed.
- A caller that doesn't read its results only slows itself down. If it is also
  a callee, its results for other callers wait too while it is not read from.
- Messages the router sends on its own account, such as errors for calls that
  ended and meta events, are never dropped or refused.
- A callee whose queue fills with invocations is still read from, so its
  results keep flowing.

## Monitoring

Each client disconnected as a slow consumer is logged as a `tracing` warning
with its session ID, realm, authid, authrole and the reason.
`Router::slow_consumer_count` returns how many have been disconnected so far.

The `xconn` router sets the limits with `clients:` in its
configuration.

## Write deadline

A client whose writes block for more than 10 seconds has stopped reading, and
is disconnected, whatever its role. Calls pending on it end with an error.

## Busy clients

A session handles at most 32 messages in a row before the router lets other
sessions run. A client that sends as fast as it can therefore takes its share
of the router's threads, not all of them, and other clients' calls aren't held
up behind its backlog. Messages a client has already sent, up to those 32, are
dispatched together under one realm lock, so busy clients take that lock less
often.

## Vanished clients

A client that disappears without closing its connection, after a network
loss or a NAT timeout, leaves a half-open connection behind. With keepalive,
the router pings each network client that sent nothing for an interval, and
closes the connection of one that doesn't answer in time, which ends its
session as usual. While messages are
waiting to be written to a client, the write deadline decides instead. In-process
sessions, and transports that can't ping, such as WebRTC, are not pinged.

```rust
let router = Router::new().with_keepalive(Duration::from_secs(30), Duration::from_secs(10))?;
```

The `xconn` router pings a client after 30 seconds of silence by default and
waits 10 seconds for the answer, set with `ping_interval_secs` and `ping_timeout_secs` under
`clients:`. A `ping_interval_secs` of 0 turns pings off.

## Call timeouts

A call with the `timeout` option, in milliseconds, ends with
`wamp.error.canceled` when the timeout expires, and the callee receives
`INTERRUPT`.

```rust
session.call("example.slow").option("timeout", 5000).await?;
```

## Disconnecting

The router sends `GOODBYE` in place of anything still queued, waits up to a
second for it to be written, and closes the connection. A client that has
stopped reading entirely sees only the close. The session leaves its realm as
usual, and `wamp.session.on_leave` is published. `Router::close` and session
kills send their `GOODBYE` the same way.

## TODO

- Shared registrations: when one callee's queue is full, route the call to
  another callee of the registration instead of failing it with
  `wamp.error.unavailable`.

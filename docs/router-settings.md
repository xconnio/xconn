# Router configuration reference

Use this reference for a standalone router. For a complete file you can run,
see [Configure a router](configuration.md). Controllers and agents use
[separate configuration files](controller.md).

## File selection

Both `xconn validate` and `xconn serve` look for `xconn/xconn.yaml` and
`xconn.yaml` in the current directory. If both exist, choose one explicitly.
Relative certificate and key paths start at the configuration file's directory.

```sh
xconn validate -c xconn/xconn.yaml
xconn serve -c xconn/xconn.yaml
```

Validation checks the configuration and TLS files without binding sockets.
A port conflict can still prevent startup.

## Top-level keys

| Key | If omitted | Purpose |
| --- | --- | --- |
| `version` | Required | Use the string `'1'` for the YAML format. |
| `listen` | Required | Define at least one listener. |
| `realms` | Required | Define at least one realm. With `management` enabled, `realms: {}` is valid. |
| `tls` | No shared certificate | Set `cert` and `key` to PEM file paths. |
| `loglevel` | `info` | Choose `trace`, `debug`, `info`, `warn` or `error`. `debug` adds each session that joins or leaves, and each registration and subscription. `trace` adds output from every library. Override with `xconn serve --log-level debug`. |
| `clients` | [Default limits](#client-limits) | Control handshakes, queues and timeouts. |
| `management` | Disabled | Define management `roles` and `users`. [Remote configuration](management.md#manage-configuration-over-wamp) requires `runtime_config: true`. |
| `iam` | Disabled | Configure the [account service](https://github.com/xconnio/xconn/blob/main/crates/xconn/CLI.md#accounts). |
| `cluster` | Disabled | Configure [links to other routers](cluster.md). |

## Listeners

Under `listen`, use `websocket`, `rawsocket`, `yamux`, `quic` or `webtransport`.
Each accepts an address, a mapping with an `address` field, or a list of
either form. This fragment accepts WebSocket connections on two ports.
Only the second port requires JSON.

```yaml
listen:
  websocket:
    - 127.0.0.1:8080
    - address: 127.0.0.1:8081
      serializers: [json]
```

| Listener field | Behavior |
| --- | --- |
| `address` | Required in a mapping. Use an IP address and port, or a Unix socket path for a supported local transport. |
| `serializers` | Defaults to all three [serializers](serializers.md). Choose from `json`, `cbor` and `msgpack`. |
| `cert`, `key` | Supply both to use a listener-specific TLS certificate and private key. Otherwise the listener inherits the top-level pair when available. |
| `tls` | Set to `false` on a TCP listener to opt out of shared TLS. Unix sockets never use TLS. |
| `path`, `cert_hash_address` | [WebTransport](transports/webtransport.md) only. The latter serves the fingerprint of an automatically generated certificate. |

WebSocket, RawSocket and Yamux can share a TCP address if their TLS and
serializer settings agree. Without a certificate these TCP listeners use
plaintext. QUIC requires a certificate. QUIC and WebTransport can share a
UDP address while keeping separate certificates and serializers.

## Realms

Each key under `realms` names a realm. Configure these fields inside that realm.

| Field | Default and effect |
| --- | --- |
| `roles` | Required. Map role names to [permission rules](permissions.md#choose-a-match-rule). |
| `anonymous_role` | Omit to refuse anonymous logins. Otherwise name a role in this realm. |
| `anonymous_authid` | Defaults to `anonymous`. A different requested anonymous ID gets a random ID. |
| `users` | Empty. Each static user needs an `authid`, a `role` and at least one credential. |
| `meta_api` | `false`. Enable the session meta API with `true`. |
| `disclose_caller` | `false`. Enable caller disclosure to procedure handlers with `true`. |
| `event_history` | No retained topics. Configure [history rules](event-history.md) to keep recent events. |

User credentials can include a [ticket](authentication/ticket.md), a
[WAMP-CRA secret](authentication/wampcra.md) or [Cryptosign public keys](authentication/cryptosign.md)
in `authorized_keys`.

## Event history

Under `realms.<name>.event_history`, set `max_bytes` for the whole realm
(default 16 MiB) and add entries to `rules`. The first matching rule wins.
All limits must be positive.

| Rule field | Default and effect |
| --- | --- |
| `uri` | Required. Topic name or pattern. |
| `match` | `exact`, `prefix` or `wildcard`. History defaults to `exact`, while permissions default to `prefix`. |
| `max_samples` | Keep one event per matching topic unless you specify a larger count. |
| `max_age_secs` | No age limit by default. Set a lifetime in seconds, such as `3600` for one hour. |

See the [local example](event-history.md#try-it-locally) to publish and retrieve readings.

## Client limits

All fields under `clients` are optional positive integers. Only
`ping_interval_secs` accepts zero, which disables keepalive pings.

| Field | Default | Effect |
| --- | ---: | --- |
| `max_connections` | unlimited | [Open connections](#open-connections) on the whole router. |
| `max_connections_per_ip` | unlimited | [Open connections](#open-connections) from each IP address. |
| `max_sessions_per_realm` | unlimited | [Sessions joined to each realm](#sessions-per-realm). |
| `max_pending_handshakes` | 1024 | Concurrent [handshakes per TCP or Unix listener](configuration.md#connection-bursts). |
| `max_queued_bytes` | 16777216 | Outgoing queue budget in bytes per network client. A separate 65,536-message limit also applies. |
| `write_deadline_secs` | 10 | Disconnect a client if a write blocks longer than this. |
| `ping_interval_secs` | 30 | Idle seconds before pinging a client on a transport that supports it. |
| `ping_timeout_secs` | 10 | Seconds to wait for a ping reply. |
| `messages_per_second` | unlimited | Average number of messages each session may send per second. |
| `message_burst` | `messages_per_second` | Messages a session may send at once. Requires `messages_per_second`. |
| `connections_per_second` | unlimited | Average number of [new connections per second](#connection-rate) from each IP address. |
| `connection_burst` | `connections_per_second` | Connections an IP address may open at once. Requires `connections_per_second`. |
| `authentications_per_minute` | unlimited | Average number of [attempts to join a realm per minute](#authentication-rate) from each IP address. |
| `authentication_burst` | `authentications_per_minute` | Attempts an IP address may make at once. Requires `authentications_per_minute`. |
| `user_daily_bytes`, `user_monthly_bytes` | unlimited | Bytes [each user may transfer](#transfer-quotas) in a day or month. |
| `realm_daily_bytes`, `realm_monthly_bytes` | unlimited | Bytes [all users of a realm may transfer](#transfer-quotas) in a day or month. |

See [Slow consumers](slow-consumers.md) for how the router handles a full
queue. A procedure call's [timeout](slow-consumers.md#call-timeouts) is a
per-call option in milliseconds.

### Message rate

Limit how fast each session can send messages so a runaway or abusive client
cannot take processing time from others:

```yaml
clients:
  messages_per_second: 1000
  message_burst: 2000
```

In Rust, use `Router::new().with_message_rate_limit(1000, 2000)?`.

A new session can send 2,000 messages at once. Its allowance then refills
continuously at 1,000 messages per second, up to 2,000. Every WAMP message the
client sends after joining counts as one, whatever its type or size. This
includes the results a callee returns and the acknowledgements a client sends.
Messages the router sends, transport pings and RPC stream data do not count.

The router disconnects a session that exceeds the limit with `GOODBYE` and
`xconn.close.rate_limit_exceeded`, and logs a warning with its session ID,
realm, authid and authrole. Replies still queued for it are discarded. A client
that keeps sending may see only the closed connection.

Each session has its own allowance, even when several share a connection or a
user. Reconnecting starts a full one. In-process sessions are exempt. Set the
burst above the largest group of messages a client sends together, such as the
subscriptions and registrations it makes on connecting.

### Open connections

Limit how many connections are open at once, so clients cannot use up the
router's memory and file descriptors by opening connections slowly and keeping
them:

```yaml
clients:
  max_connections: 10000
  max_connections_per_ip: 100
```

Set `max_connections_per_ip` whenever you set `max_connections`. Otherwise a
single client can take every connection and lock everyone else out. In Rust, use
`Router::new().with_max_connections(10000)?.with_max_connections_per_ip(100)?`.
A custom listener calls `Router::admit_connection` and keeps the returned slot
until the connection closes.

A connection counts from the moment the router accepts it until it closes, so
[pending handshakes](configuration.md#connection-bursts) count too. All
listeners of the router share both limits. A connection that carries several
sessions counts once, and still counts after some of them end.

| Transport | `max_connections` | `max_connections_per_ip` |
| --- | --- | --- |
| WebSocket, RawSocket and Yamux over TCP | Counts | Counts |
| QUIC and WebTransport | Counts | Counts |
| Unix sockets | Counts | Exempt |
| In-process sessions and WebRTC | Exempt | Exempt |

Links between cluster nodes and the `cert_hash_address` server do not count.

At a limit, the router refuses new connections as it does for the
[connection rate](#connection-rate), and open ones are not affected. Refused
connections still use up the connection rate. QUIC and WebTransport clients
first prove that they own their address, which usually adds one round trip.
Refusals are logged as warnings, at most one per second.

A client that disappears without closing its connection keeps counting until
the router notices. For WebSocket and RawSocket, this takes up to
`ping_interval_secs` plus `ping_timeout_secs`. If pings are disabled, it can
take much longer. QUIC and WebTransport connections time out after about 30
seconds. The router closes a Yamux connection 30 seconds after its last session
ends, or 30 seconds after connecting if the client opens none. A client that
disappears during a Yamux session therefore counts for up to the ping interval
and timeout plus 30 seconds.

Clients behind one NAT or reverse proxy [share an address](#shared-addresses).
A client that moves to another network keeps counting for the address it
connected from. Keep `max_connections` below the file descriptor limit of the
process, which also covers listeners, files and cluster links.

Each WebTransport listener also has a fixed limit of 1,024 connections. If it
shares its port with QUIC, the QUIC connections count towards it.

### Sessions per realm

Limit how many network sessions are joined to each realm at once, so one realm
cannot use up a router it shares with others:

```yaml
clients:
  max_sessions_per_realm: 1000
```

In Rust, use `Router::new().with_max_sessions_per_realm(1000)?`.

The same limit applies to every realm, and each realm counts its own sessions.
Sessions over WebRTC and Unix sockets count too, and in-process sessions are
exempt. In a cluster, each router counts only the sessions connected to it.

A client that joins a full realm authenticates first. The router then refuses
it with `ABORT` and `io.xconn.error.realm_session_limit_exceeded`. Joined
sessions stay open, including those on the same connection. A session makes
room as soon as it leaves the realm. Refusals are logged as warnings, at most
one per second for each realm.

This limit works independently of the ones on [open
connections](#open-connections). One connection can carry sessions in several
realms, and a connection without a session counts for no realm.

One client can still fill a realm, even over a single QUIC or Yamux connection,
because `max_connections_per_ip` counts connections and not sessions. A full
realm also refuses your own backend services when they reconnect. Set the limit
well above the number of sessions you expect.

### Connection rate

Limit how often each IP address can connect so a client that keeps opening and
closing connections cannot occupy the router:

```yaml
clients:
  connections_per_second: 20
  connection_burst: 40
```

In Rust, use `Router::new().with_connection_rate_limit(20, 40)?`. A custom
listener calls `Router::admit_connection` once for each connection it accepts.

An address can open 40 connections at once. Its allowance then refills
continuously, one connection every 50 ms, up to 40. All listeners of the router
share it, and a failed handshake counts. Sessions that share an existing
connection, and a QUIC client that moves to another network, do not count.

The router refuses excess connections before TLS or WAMP starts. Established
connections stay open.

| Transport | What a refused client sees |
| --- | --- |
| WebSocket, RawSocket and Yamux over TCP | The connection closes without a reply. |
| QUIC and WebTransport | The connection is refused. |
| Unix sockets, in-process sessions and WebRTC | Never refused by this limit. |

Links between cluster nodes and the `cert_hash_address` server do not count.

With this limit on, a new QUIC or WebTransport client first proves that it owns
its address, which usually adds one round trip to connecting. Otherwise, a
forged address could use up the allowance of another client.

#### Shared addresses

The limit uses the address of the network connection and ignores forwarded
headers. Clients behind one NAT or reverse proxy share an allowance, and so do
all addresses in an IPv6 /64 network. To allow for an office of 500 users who
may all reconnect after a restart, raise the burst:

```yaml
clients:
  connections_per_second: 50
  connection_burst: 1000
```

Behind a reverse proxy every client has the address of the proxy, so limit
connections there instead.

#### Tracked addresses

The router tracks up to 65,536 addresses and forgets one once its allowance is
full again, which resets nothing. While the table is full, it refuses addresses
it does not track yet. The table empties sooner when the burst is small compared
to the rate. Refusals are logged as warnings, at most one per second.

### Authentication rate

Limit how often each IP address can try to join a realm. This slows down
password guessing and protects your authentication service from bursts. It also
covers clients that open many sessions over one connection, which the
[connection rate](#connection-rate) does not count:

```yaml
clients:
  authentications_per_minute: 10
  authentication_burst: 10
```

In Rust, use `Router::new().with_authentication_rate_limit(10, 10)?`. The rate
is per minute, unlike the other rates.

An address can make 10 attempts at once. Its allowance then refills
continuously, one attempt every 6 seconds, up to 10. Each time a client asks to
join a realm counts as one attempt, whether it succeeds, fails or is abandoned.
A challenge and its answer belong to the same attempt. Anonymous joins count
too. All realms, users and listeners of the router share the allowance, so
trying another username does not help.

The router refuses an excess attempt with `ABORT` and
`io.xconn.error.authentication_rate_limit_exceeded`, before it looks up the
realm or runs an authenticator. The reply is the same whether or not the realm
or user exists. Established sessions stay open, including those on the same
connection.

Unix sockets, in-process sessions and WebRTC have no client address and are
exempt. A custom listener passes the address to `Router::accept_from` or
`yamux::serve_from`. Sessions accepted in other ways are exempt.

[Shared addresses](#shared-addresses) and [tracked
addresses](#tracked-addresses) work as they do for the connection rate.
Everyone behind one NAT or reverse proxy shares the allowance, including
anonymous clients. Allow for all of them reconnecting after a restart: for an
office of 500 users, set `authentication_burst` to at least 500. A client that
moves to another network keeps the address it connected from.

### Transfer quotas

Limit how many bytes each user and each realm can move through the router in a
day or month, so a few large transfers cannot use up your bandwidth budget:

```yaml
clients:
  user_daily_bytes: 1073741824
  realm_monthly_bytes: 107374182400
```

In Rust:

```rust
let user = TransferQuota { daily: Some(1 << 30), monthly: None };
let realm = TransferQuota { daily: None, monthly: Some(100 << 30) };
let router = Router::new().with_transfer_quotas(user, realm)?;
```

Every user gets the same quota, and so does every realm. A transfer must fit
all the quotas that apply to it, or it is charged to none of them. If Alice has
8 MiB left and the realm she uses has 3 MiB left, she can move 3 MiB there and
5 MiB more in other realms.

Quotas count the `charged` traffic described in [Measure
traffic](traffic.md#what-counts), in both directions together, and the [same
users](traffic.md#who-is-charged). So anonymous sessions of a realm share one
quota, and a machine is not charged for answering calls. Setting a quota also
turns on traffic accounting.

When a transfer does not fit:

| Traffic | What happens |
| --- | --- |
| A call | It fails with `io.xconn.error.quota_exceeded` and does not run. |
| A reply | The caller gets the same error instead. |
| Progressive input or results | The call is cancelled and fails with the same error. |
| A publication | It is not delivered. The publisher gets the error if it asked for an acknowledgement. |
| An event | That subscriber misses it. Its session stays open. |
| A byte stream | It is cut off once the quota is used up, and the last few KiB may not arrive. Its call fails with the error if it is still running. |

Smaller messages can still pass while some bytes are left. The error has these
keyword arguments:

| Argument | Meaning |
| --- | --- |
| `scope` | `user` or `realm`. |
| `period` | `daily` or `monthly`. |
| `resets_at` | When the quota starts over, in seconds since 1970. |
| `executed` | `true` if the procedure may have run. Check before you retry a call that changes something. |

These are never refused: [direct connections](direct-edge-connections.md),
subscriptions, registrations and other control messages, the `io.xconn.mgmt`
realm and in-process sessions. Messages that set up direct connections, below
`io.xconn.peer.`, are free up to 16 KiB each. Larger ones are charged.

Days and months start at midnight UTC. If the router's clock is set back, the
current period continues until its original end.

#### Keep usage across restarts

Choose where to keep the usage, or restarting the router gives everyone a new
quota. For a single machine, use a file:

```yaml
clients:
  user_daily_bytes: 1073741824
  quota_store:
    sqlite: quotas.db
```

The router creates this SQLite file. A relative path starts at the directory of
the configuration file. Each router needs its own file, and a second router that
opens it fails to start.

To keep the usage in PostgreSQL instead, set the URL of a database:

```yaml
clients:
  user_daily_bytes: 1073741824
  quota_store:
    postgres:
      url: postgres://xconn:password@localhost/xconn
      schema: quotas
```

The router creates the schema and its tables if they are missing. `schema` is
optional and defaults to `quotas`. Each router needs its own schema. While one
router uses a schema, another one that is given it fails to start after five
seconds. If a router loses its connection and another one starts with the schema
meanwhile, the first can no longer save and has to be restarted.

The router does not start if it cannot read the file or reach the database.

Usage is written about once a second and when the router stops. If the router
crashes, the usage since the last write is lost. That is normally about a second
of traffic, or a few seconds if the disk or database stalls.

If writing fails, for example because the disk is full or the database is down,
the router logs
`could not save transfer quotas` and keeps trying. Until it succeeds, each user
and realm with a quota can use 64 MiB more, or a tenth of the quota if that is
less. After that, their traffic is refused as in the table above, but with the
error `io.xconn.error.quota_unavailable`, which has only the `executed` argument.
Traffic continues as soon as a write succeeds.

In Rust, implement `QuotaStore` for the storage of your choice and pass it to
`with_quota_store`. Call `save_quotas` before your program exits.

#### Change the quota of one user or realm

A Rust program that embeds the router can change quotas while clients are
connected. The `xconn` command has no way to do this yet.

```rust
use xconn::router::{QuotaPeriod, QuotaSubject, TrafficUser};

let alice = QuotaSubject::User(TrafficUser::Account("alice".into()));
let month = QuotaPeriod::Monthly;

// 100 MiB more, for this month only.
router.extend_quota(&alice, month, 100 << 20).await?;
// 1 GiB each month instead of the router's quota, until you pass None.
router.override_quota(&alice, month, Some(1 << 30)).await?;
// Clear what was used this month.
router.reset_quota(&alice, month).await?;

if let Some(status) = router.quota(&alice) {
    println!("{} of {:?} bytes", status.monthly.used, status.limit.monthly);
}
```

If a user has spent 48 MiB of 50 MiB, an extension of 100 MiB leaves 102 MiB.
The next month starts at 50 MiB again. A reset keeps the extension, and changes
neither the other period nor the [measured traffic](traffic.md).

Each change applies at once, without reconnecting. With a store, it is saved
first. If that fails, you get an error and the quota stays as it was.

Limitations:

- Without a quota file, usage is kept in memory, and restarting the router gives
  everyone a new quota.
- In a cluster, each router counts only its own clients.
- On a Yamux connection, a stream that is cut off still looks like one that ended
  normally if the receiver had already finished sending on it. Compare the size
  with the expected one before you rely on such a reply.
- The router tracks up to 65,536 users and 65,536 realms. Later ones share one
  quota. New users or realms get their own again once there is room, everyone who
  shares that quota has left, and the day or month in which it was used has ended.

## Applying changes

[Reload](management.md#reload-a-running-router) to change listeners, standalone
realms or cluster dial targets. Changing a realm disconnects its clients.
Restart for client limits, logging, management, IAM or its realm, and cluster
identity, listener, secret or queue limits. Restart after replacing TLS
files at unchanged paths.

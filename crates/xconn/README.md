# XConn for Rust

XConn provides asynchronous and blocking WAMP clients and routers. It handles
network I/O and scheduling. The `wampproto` crate manages protocol state and serialization.

## Client

`Client::default()` and the `connect_*` helpers use MessagePack. Use `Client::new` to select another serializer.

The `#[tokio::main]` macro uses Tokio’s multithreaded runtime by default.
Enable both features under `[dependencies]` in `Cargo.toml` for this example.

```toml
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use xconn::client::connect_anonymous;

#[tokio::main]
async fn main() -> Result<(), xconn::Error> {
    let session = connect_anonymous("xconn://localhost:8080", "realm1").await?;

    let result = session.call("example.echo").arg("hello").await?;
    println!("{:?}", result.args);

    session.leave().await
}
```

## Router

```rust,no_run
use xconn::{Codec, Result as RpcResult};
use xconn::router::{RealmConfig, Router};

# async fn example() -> Result<(), xconn::Error> {
let router = Router::new();
router.add_realm("realm1", RealmConfig::default())?;

let session = router.connect_internal(
    "realm1", "backend", "trusted", Box::new(Codec::Json),
).await?;

session.register("example.echo", |invocation| async move {
    RpcResult::new(invocation.args, invocation.kwargs)
}).send().await?;

let result = session.call("example.echo").arg("hello").send().await?;
assert!(result.error.is_none());

session.leave().await?;
router.close();
# Ok(())
# }
```

The `sync` module exposes blocking APIs backed by the same runtime. Events,
invocations, and RPC results share the `Payload` parsing helpers.

## Permissions and authorization

Use `Permission::exact`, `Permission::prefix`, or `Permission::wildcard` to
select URIs. Each rule starts empty. Use `allow` to grant actions or
`Permission::all()` to grant every action on every URI.

```rust
use std::sync::Arc;
use xconn::router::{Action, MatchPolicy, Permission, RealmConfig};

let mut config = RealmConfig::default();
config.roles.insert("reader".into(), vec![
    Permission::prefix("news.").allow([Action::Subscribe]),
    Permission::exact("news.list").allow([Action::Call]),
]);
config.authorizer = Some(Arc::new(|session, request| {
    session.auth_role == "reader"
        && request.action == Action::Subscribe
        && request.matching == MatchPolicy::Exact
        && request.uri == format!("inbox.{}", session.authid)
}));
```

The router checks the role's permissions first. If no rule grants access,
the authorizer decides. Without an authorizer, the router denies the request.

## Without the standard library

The `portable` feature adds `xconn::portable::Session`, a RawSocket client for
microcontrollers with a heap allocator. It joins as a caller, publisher and
subscriber over any socket that implements the `Read` and `Write` traits of
`embedded-io-async` 0.7, such as an embassy-net TCP socket. Pick the serializer
(`cbor`, `msgpack` or `json`) and authentication (`cryptosign` or `wampcra`,
besides Anonymous and Ticket) through `wampproto`'s features. Flash sizes for
each are in [benchmarks/bare-metal](https://github.com/xconnio/xconn/tree/main/benchmarks/bare-metal).
Firmware that runs this client on an ESP32 over Wi-Fi is in
[examples/esp32](https://github.com/xconnio/xconn/tree/main/examples/esp32).

```toml
xconn = { version = "0.10", default-features = false, features = ["portable"] }
wampproto = { version = "0.10", default-features = false, features = ["alloc", "cbor"] }
```

The application connects the socket and drives the session. Each request waits
for its reply, and `next_event` returns events, including those that arrived
during a request. This partial example runs inside the application's async task:

```rust,ignore
use wampproto::authenticators::ticket::TicketAuthenticator;
use wampproto::serializers::codec::Codec;
use wampproto::{HashMap, messages::types::Value};
use xconn::portable::{Config, Session};

let authenticator = TicketAuthenticator::new("device", "ticket", HashMap::new());
let mut session = Session::join(socket, "realm1", Codec::Cbor, Box::new(authenticator), Config::default()).await?;

let subscription = session.subscribe("example.commands").await?;
session.publish("example.readings", vec![Value::Int(21)], HashMap::new()).await?;
let result = session.call("example.echo", vec![Value::Str("hello".into())], HashMap::new()).await?;
let event = session.next_event().await?;
session.leave().await?;
```

`Config` bounds the largest frame accepted from the router, 64 KiB by default,
and the events held while a request waits, 16 by default. The session rejects a
larger frame from its header, before reading the payload, and closes when the
event queue overflows. Router pings are answered while the session reads. Any
future may be dropped, for example in a `select` with a timer, if the socket's
`read` and `write` lose no data when dropped. A dropped request may still reach
the router; its reply is discarded.

At the defaults, the queue can hold 16 frames of up to 64 KiB, about 1 MiB of
wire data, and decoded events can take more heap than that. On a device with
little memory, lower both limits to what the application expects:

```rust,ignore
let config = Config { max_message_size: 4096, max_queued_events: 4 };
```

Disabling the defaults requires either `std` or `portable`.

## Features

| Feature | Purpose |
| --- | --- |
| `std` | The clients, routers and transports above (default) |
| `portable` | RawSocket client for targets without the standard library (`xconn::portable`) |
| `services` | Generic RPC bridges, endpoint discovery, and attachment supervision |
| `crypto` | Re-export portable packet encryption as `xconn::crypto` |
| `cli` | Client commands and router executable with in-memory, SQLite and PostgreSQL account storage |
| `iam` | Account service and in-memory storage through `xconn::iam` |
| `webrtc` | WebRTC data channels and WAMP sessions through `xconn::webrtc` |
| `rpc-streams` | RPC byte streams, including WebRTC streams when `webrtc` is enabled |
| `yamux` | Multiplexed connections over TCP or Unix sockets |
| `sync` | Blocking client and router adapters |
| `quic` | QUIC connections and multiplexed byte streams |
| `webtransport` | WebTransport connections and multiplexed byte streams |
| `stun` | STUN client that detects the NAT type (`xconn::stun`) |

`stream()` starts an owned progressive RPC call. Progressive input and results
are configured independently with `StreamOptions`. These RPCs are distinct
from transport byte streams. Close unfinished calls to cancel remote work.
See the workspace guide at `docs/streaming.md` for ownership and buffering rules.

Enable `webrtc` together with `services` for managed peer connections.

## Command-line tools

Run `cargo install xconn --features cli` to install the
[client commands and router](https://github.com/xconnio/xconn/blob/main/crates/xconn/CLI.md).
The library defaults exclude CLI dependencies.

## Verification

```sh
cargo test --locked -p xconn -p xconn-core --all-features
```

Tests requiring an external Go reference are explicitly ignored in the normal
suite. They accept `XCONN_REFERENCE_GO_BIN` or `XCONN_GO_INTEROP_BIN`; Go reference
build automation will arrive with the cross-language validation milestone.

MIT. Copyright XConnIO Ltd.

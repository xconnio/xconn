# XConn for Rust

XConn provides asynchronous and blocking WAMP clients and an optional embedded
router. It handles network I/O and scheduling. The `wampproto` crate manages protocol state and serialization.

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
    let session = connect_anonymous("ws://localhost:8080/ws", "realm1").await?;

    let result = session.call("example.echo").arg("hello").await?;
    println!("{:?}", result.args);

    session.leave().await
}
```

## Router

Enable the `router` feature for the embedded router, its listeners and the
management service.

```toml
xconn = { version = "0.10", features = ["router"] }
```

```rust,no_run
# #[cfg(feature = "router")]
# mod example {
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
# }
```

The `sync` module exposes blocking APIs backed by the same runtime. Events,
invocations, and RPC results share the `Payload` parsing helpers.

## Permissions and authorization

Use `Permission::exact`, `Permission::prefix`, or `Permission::wildcard` to
select URIs. Each rule starts empty. Use `allow` to grant actions or
`Permission::all()` to grant every action on every URI.

```rust
# #[cfg(feature = "router")]
# fn example() {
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
# }
```

The router checks the role's permissions first. If no rule grants access,
the authorizer decides. Without an authorizer, the router denies the request.

## Features

| Feature | Purpose |
| --- | --- |
| `services` | Generic RPC bridges, endpoint discovery, and attachment supervision |
| `crypto` | Re-export portable packet encryption as `xconn::crypto` |
| `router` | Embedded router, listeners and management service |
| `cli` | Client commands and router executable (enables `router`) with in-memory, SQLite and PostgreSQL account storage |
| `iam` | Account service and in-memory storage through `xconn::iam` |
| `webrtc` | WebRTC data channels and WAMP sessions through `xconn::webrtc` |
| `rpc-streams` | RPC byte streams, including WebRTC streams when `webrtc` is enabled |
| `yamux` | Multiplexed connections over TCP or Unix sockets |
| `sync` | Blocking client adapters, and router adapters with `router` |
| `quic` | QUIC connections and multiplexed byte streams |
| `webtransport` | WebTransport connections and multiplexed byte streams |
| `stun` | STUN client that detects the NAT type (`xconn::stun`) |

`stream()` starts an owned progressive RPC call. Progressive input and results
are configured independently with `StreamOptions`. These RPCs are distinct
from transport byte streams. Close unfinished calls to cancel remote work.
See the workspace guide at `docs/streaming.md` for ownership and buffering rules.

Enable `webrtc` together with `services` for managed peer connections.
See the [RTC patch notes](https://github.com/xconnio/xconn/blob/main/docs/rtc-patch.md)
for the optional handshake latency fix.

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

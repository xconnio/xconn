# XConn for Rust

XConn provides asynchronous and blocking WAMP clients and routers. It handles
network I/O and scheduling. The `wampproto` crate manages protocol state and serialization.

## Client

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

## Features

| Feature | Purpose |
| --- | --- |
| `services` | Generic RPC bridges, endpoint discovery, and attachment supervision |
| `crypto` | Re-export portable packet encryption as `xconn::crypto` |
| `async` | Async client, router, WebSocket and RawSocket transports (enabled by default) |
| `sync` | Blocking client and router adapters (opt-in, enables `async`) |
| `quic` | QUIC connections and multiplexed byte streams |
| `webtransport` | WebTransport connections and multiplexed byte streams |
| `stun` | STUN client that detects the NAT type (`xconn::stun`) |

`stream()` starts an owned progressive RPC call. Progressive input and results
are configured independently with `StreamOptions`. These RPCs are distinct
from transport byte streams. Close unfinished calls to cancel remote work.
See the workspace guide at `docs/streaming.md` for ownership and buffering rules.

## Command-line tools

The `xconn` executable (client commands and the configurable router) lives in
the [`xconn-cli`](https://github.com/xconnio/xconn/tree/main/crates/xconn-cli) crate.

## Verification

```sh
cargo test --locked -p xconn --all-features
```

Tests requiring an external Go reference are explicitly ignored in the normal
suite. They accept `XCONN_REFERENCE_GO_BIN` or `XCONN_GO_INTEROP_BIN`; Go reference
build automation will arrive with the cross-language validation milestone.

MIT. Copyright XConnIO Ltd.

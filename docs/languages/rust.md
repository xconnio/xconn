# Rust

The `xconn` crate has asynchronous and blocking clients, and a router you can embed.

## Install

```sh
cargo new demo
cd demo
cargo add xconn
cargo add tokio --features macros,rt-multi-thread
```

The async client runs on Tokio. For the blocking client, skip Tokio and enable the `sync`
feature instead:

```sh
cargo add xconn --features sync
```

To embed a router, enable the `router` feature:

```sh
cargo add xconn --features router
```

## Use the blocking client

[Start a service](../rpc.md#register-a-procedure) first. With the `sync` feature,
`xconn::sync` has the same methods. Finish each request with `send()`:

```rust
use xconn::Payload;
use xconn::sync::client::connect_anonymous;

fn main() -> Result<(), xconn::Error> {
    let session = connect_anonymous("ws://localhost:8080", "realm1")?;

    let result = session.call("com.example.greet").arg("sync").send()?;
    println!("{}", result.arg_str_or(0, ""));

    session.leave()
}
```

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Streaming calls](../progressive-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Embed a router and set permissions](https://github.com/xconnio/xconn/tree/main/crates/xconn#router)
- [Crate features for QUIC, WebTransport and more](https://github.com/xconnio/xconn/tree/main/crates/xconn#features)

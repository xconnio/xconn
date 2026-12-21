# Rust

The `xconn` crate has asynchronous and blocking clients, and a router you can embed.

## Install

Create a project, then choose the client that fits your application.

```sh
cargo new demo
cd demo
```

=== "Async"

    Use this client in a Tokio application. The examples use `#[tokio::main]`
    and await each request.

    ```sh
    cargo add xconn
    cargo add tokio --features macros,rt-multi-thread
    ```

=== "Blocking"

    Use this client in a synchronous application. Enable the `sync` feature
    and import the client from `xconn::sync`.

    ```sh
    cargo add xconn --features sync
    ```

## Use the blocking client

Finish a regular request with `.send()?`. A streaming call starts with
`.stream()?`. Select **Rust → Blocking** in the [RPC walkthrough](../rpc.md)
to run both the service and the caller. Both clients can use the same router.

Other guides that use `#[tokio::main]` need the Tokio dependency shown
under **Async**, even if you've already enabled `sync`.

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Streaming calls](../streaming-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [Embed a router and set permissions](https://github.com/xconnio/xconn/tree/main/crates/xconn#router)
- [Crate features for QUIC, WebTransport and more](https://github.com/xconnio/xconn/tree/main/crates/xconn#features)

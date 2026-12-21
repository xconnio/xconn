# Rust examples

Run these from the workspace root against a router serving `realm1`:

```sh
cargo run -p xconn --example async_example
cargo run -p xconn --features sync --example sync_example
```

The [streaming test peer](../../xconn-core/tests/support/streaming_peer.rs)
exercises progressive RPCs across languages. Build it with
`cargo build -p xconn-core --example streaming_peer`.

The [RPC](../../../benchmarks/rpc-throughput.md) and
[PubSub](../../../benchmarks/pubsub-throughput.md) throughput examples start their own routers.
The [realm isolation](../../../benchmarks/realm-isolation.md) example is run by its own script.

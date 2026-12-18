# Rust examples

Run these from the workspace root against a router serving `realm1`:

```sh
cargo run -p xconn --example async_example
cargo run -p xconn --features sync --example sync_example
```

The [streaming test peer](../../xconn-core/tests/support/streaming_peer.rs)
exercises progressive RPCs across languages. Build it with
`cargo build -p xconn-core --features router --example streaming_peer`.

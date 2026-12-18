# XConn runtime

This crate implements the runtime shared by the [Rust API](../xconn), IAM,
WebRTC and the native language bindings. Applications normally depend on
`xconn`, which re-exports the runtime.

## Where to work

| Area | Source |
| --- | --- |
| Transport implementations, framing, ping and UDP helpers | [transport](src/transport/) |
| Realm configuration and authorization | [router/config.rs](src/router/config.rs) |
| Incoming message dispatch and RPC delivery | [router/dispatch.rs](src/router/dispatch.rs) |
| Realm state, connection lifecycle and outgoing queues | [router.rs](src/router.rs) |
| Client receive loop, callback dispatch and disconnect cleanup | [session/receive.rs](src/session/receive.rs) |
| Session API, requests and pending replies | [session.rs](src/session.rs) |

Run `cargo test --locked -p xconn-core --all-features` for runtime behavior.
The [integration tests](tests/) cover transport interoperability, session
ownership and slow consumers. Public API checks and CLI tests live in
[xconn](../xconn/tests/).

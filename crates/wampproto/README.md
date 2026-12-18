# Wampproto

A sans-I/O implementation of WAMP for clients and routers.

The crate provides:

- WAMP message schemas and validation.
- JSON, MessagePack, and CBOR codecs.
- Client joining and router acceptance state machines.
- Anonymous, ticket, WAMP-CRA, and cryptosign authentication helpers.
- Broker and dealer routing, including progressive RPC protocol handling.
- Request/session ID generation and RawSocket framing and handshake helpers.

It does not open sockets, spawn tasks, or choose an application execution model.
Feed decoded messages into the protocol components and send their returned
messages using your own transport.

## Cargo features

Starting with 0.10, the default build is a MessagePack client. Add `json`
or `cbor` for other serializers. To restore the previous feature set, add
`router`, `json`, `cbor`, `cryptosign` and `wampcra` alongside the defaults.

For a CBOR-only client, disable the defaults.

```toml
[dependencies]
wampproto = { version = "0.10", default-features = false, features = ["cbor"] }
```

Anonymous and Ticket authentication, RawSocket framing and request IDs
are always available. Add `cryptosign` or `wampcra` independently. WAMP-CRA
uses JSON for its challenge even when the JSON wire codec is disabled.
Add `router` for the acceptor, broker, dealer and session ID generation.
The default acceptor uses MessagePack when enabled, even with all features.
To keep accepting JSON, enable `json` and pass `Box::new(Codec::Json)` as
the first argument to `Acceptor::new`.

At least one serializer must be enabled. `Codec::ALL` lists only enabled
serializers. Their wire IDs stay fixed.

## Testing

Protocol tests cover message validation, codec round trips, authentication,
handshakes, routing, cancellation, and progressive call correlation. Checked-in
Go reference transcripts exercise interoperable router behavior without adding
a Go dependency to the Rust test suite.

```sh
cargo test --locked -p wampproto --all-features
```

MIT. Copyright XConnIO Ltd.

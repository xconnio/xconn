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

For a CBOR-only client, disable the defaults and keep `std`.

```toml
[dependencies]
wampproto = { version = "0.10", default-features = false, features = ["std", "cbor"] }
```

Disabling the defaults requires either `std` or `alloc`. The `router`
feature enables `std`.

Anonymous and Ticket authentication, RawSocket framing and request IDs
are always available. Add `cryptosign` or `wampcra` independently. WAMP-CRA
uses JSON for its challenge even when the JSON wire codec is disabled.
Add `router` for the acceptor, broker, dealer and session ID generation.
The default acceptor uses MessagePack when enabled, even with all features.
To keep accepting JSON, enable `json` and pass `Box::new(Codec::Json)` as
the first argument to `Acceptor::new`.

At least one serializer must be enabled. `Codec::ALL` lists only enabled
serializers. Their wire IDs stay fixed.

## Without the standard library

Use `alloc` instead of `std` for a `no_std` client on a target with a heap
allocator, such as a microcontroller. This build supports CBOR, MessagePack
and JSON, Anonymous and Ticket authentication, the joiner, WAMP messages and
RawSocket framing. WAMP dictionaries use `wampproto::HashMap`, which is
`hashbrown::HashMap` without `std`. If both features are enabled, `std` takes
precedence.

```toml
[dependencies]
wampproto = { version = "0.10", default-features = false, features = ["alloc", "cbor"] }
```

Use `msgpack` in place of `cbor` for MessagePack. Without `std` it writes and
reads the same bytes as with `std`, and refuses values nested deeper than
1024 levels in a message. Unlike the `std` build, `Codec::decode` cannot read
Rust enums.

Use `json` for JSON. It reads and writes binary values as WAMP does: a string
of NUL followed by the bytes in base64. Only `Value` reads such a string back as
bytes. Your own types keep it as a string, and a `ByteArray` field reads the
string's own bytes, so binary fields of your own types don't round-trip.

Add `cryptosign` or `wampcra` for their client authenticators. Each brings
only its own crypto crates, and a Ticket-only build has neither. Without
`std`, the helpers that generate keys, challenges and nonces are unavailable,
since they need a random source and a clock; a router provides those. A salted
WAMP-CRA challenge must carry `iterations` and `keylen`, and is refused
without them rather than signed unsalted.

Targets without atomic compare-and-swap, such as `riscv32imc-unknown-none-elf`
for ESP32-C3, use [portable-atomic](https://docs.rs/portable-atomic). The
application must say how atomics are provided. On a single-core chip, build
with the `portable_atomic_unsafe_assume_single_core` cfg:

```sh
RUSTFLAGS="--cfg portable_atomic_unsafe_assume_single_core" \
  cargo build --target riscv32imc-unknown-none-elf
```

Without it, the build fails in `portable-atomic`. On a multi-core chip,
enable portable-atomic's `critical-section` feature and provide a
critical-section implementation instead.

## Testing

Protocol tests cover message validation, codec round trips, authentication,
handshakes, routing, cancellation, and progressive call correlation. Checked-in
Go reference transcripts exercise interoperable router behavior without adding
a Go dependency to the Rust test suite.

```sh
cargo test --locked -p wampproto --all-features
cargo test --locked -p wampproto --no-default-features --features alloc,cbor
cargo test --locked -p wampproto --no-default-features --features alloc,msgpack
cargo test --locked -p wampproto --no-default-features --features alloc,json
cargo test --locked -p wampproto --no-default-features --features alloc,cbor,cryptosign,wampcra
```

Check the `no_std` client on bare-metal targets:

```sh
rustup target add riscv32imc-unknown-none-elf thumbv7em-none-eabihf
cargo build --locked -p wampproto --no-default-features --features alloc,cbor --target thumbv7em-none-eabihf
RUSTFLAGS="--cfg portable_atomic_unsafe_assume_single_core" \
  cargo build --locked -p wampproto --no-default-features --features alloc,cbor --target riscv32imc-unknown-none-elf
```

Repeat both builds with `alloc,msgpack` for MessagePack or `alloc,json` for JSON.

Add `cryptosign` or `wampcra` to check each authenticator on its own.

MIT. Copyright XConnIO Ltd.

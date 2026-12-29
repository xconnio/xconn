# Rust service APIs

Use these optional APIs alongside [RPC bridges](services.md) or on their
own. Enable `services` for reconnection, discovery and managed peers.
Packet encryption uses the separate `crypto` feature.

## Attachment lifecycle

Use a supervisor when a service should reconnect after a network failure but stop when explicitly
detached.

`services::attachment::supervise` runs application-provided attachment
cycles with bounded exponential retry backoff. A disconnected established
attachment resets backoff. A detached outcome returns control to the application
so it can apply enrollment and credential policy.

Dropping the supervisor future cancels its current cycle or retry wait. A cycle
must own and release its resources when cancelled. The supervisor does not issue
credentials or prescribe an enrollment RPC or storage format.

## Endpoint discovery

`DiscoveryService::start(session, prefix, policy)` hosts an in-memory directory
over ordinary WAMP RPC. It requires an explicit authorization callback. Enable
caller disclosure and session meta events on the hosting realm; realm permissions
remain the application's responsibility.

An endpoint is a service, application, or device. A record contains:

- `id`: nonempty string.
- `addresses`: array of connection hints.
- `capabilities`: string array.
- `metadata`: dictionary visible to authorized readers; omit credentials.

| Procedure suffix | Positional arguments | First result argument |
| --- | --- | --- |
| `.advertise` | Endpoint record | Normalized endpoint record |
| `.get` | Endpoint ID | Endpoint record |
| `.list` | None | Endpoints sorted by ID |
| `.withdraw` | Endpoint ID | Removed endpoint record |

Every operation applies host policy, including filtering list results per caller.
Another authid cannot overwrite or withdraw an existing record. Advertisements
belong to the announcing session and disappear when it leaves. Refreshing a
record from a new session of the same identity transfers its session ownership.

`DiscoveryClient` provides the Rust client API. Discovery does not authenticate
an advertised address or connect automatically. The directory currently supports
queries, not pushed availability subscriptions or persistent storage.

From the XConn repository root, run the example host:

```sh
cargo run -p xconn --features services --example discovery
```

It prints a WebSocket URI and serves realm `example` with prefix `example.peers`.
Pass the printed URI to `xconn call --url <URI> --realm example example.peers.list`.
A fresh directory returns an empty list. The example allows public discovery
and advertising. Supply your own authorization policy in production.

## Packet encryption

The optional `crypto` feature exposes `xconn::crypto`. The independent
[`xconn-crypto`](https://github.com/xconnio/xconn/tree/main/crates/xconn-crypto) crate provides X25519, HKDF-SHA256, and
ChaCha20-Poly1305 packets for native and browser WASM consumers.

Packets contain `12-byte random nonce || ciphertext || 16-byte tag`. Associated
data can authenticate application context without transmitting it. Key agreement
does not authenticate a peer: the application must establish trust in the public
key. Core does not impose an encrypted-stream handshake, replay policy, or key
persistence format.

## Managed direct connections

The optional `services::peer::ManagedConnection` owns direct connections and retry
scheduling while borrowing a hub session. Select once before starting an RPC;
existing calls and streams are never migrated or replayed. Go supplies
automatic routing through `Client.Connect` and realm-scoped `Session.Expose`. See
[Direct edge connections](direct-edge-connections.md).

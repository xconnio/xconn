## 0.14.0

- Look up STUN servers while connecting to the hub, so a slow or lost DNS answer no longer
  makes the first direct connection fail.
- Add authentication, roles and authorizers to embedded routers.
- Keep a connected session open while it has a registration or subscription. A session with
  handlers that is never closed now keeps the program running.

## 0.13.1

## 0.13.0

- **Breaking:** direct connections now use signaling names under `io.xconn.peer.edge.`.
  Upgrade clients and edges together, and update hub permissions to match.
- Establish direct connections with fewer signaling round trips.
- Add `Session.enableDirect` to upgrade a connected session, and `Session.pathChanges` to
  follow changes between routed and direct paths.
- Add `Router` to embed a router, serve clients from it and connect sessions in memory.

## 0.12.1

## 0.12.0

- Add `TransportPool`, which shares a QUIC or TLS Yamux connection between sessions.
- Deliver messages already sent before closing a Yamux session.

## 0.11.2

## 0.11.1

## 0.11.0

## 0.10.0

## 0.9.4

## 0.9.3

## 0.9.2

## 0.9.1

## 0.9.0

## 0.8.1

## 0.8.0

## 0.7.0

## 0.6.9

## 0.6.8

- Keep partially reliable WebRTC channels open when the receive queue fills.

## 0.6.7

## 0.6.6

## 0.6.5

## 0.6.4

## 0.6.3

## 0.6.2

## 0.6.0

- Rename the package to `xconn`.

## 0.1.6

## 0.1.5

- RPC-associated byte streams with indexed access on results and invocations.
- Pin SDK archives and checksums during the shared release workflow.

- QUIC: `verifyPeerCertificate` lets callers verify the server certificate chain
  themselves, e.g. to pin a self-signed certificate.

## 0.1.0

- Initial Dart and Flutter client binding for XConn.
- WAMP RPC and publish/subscribe with authentication and progressive calls/results.
- Direct WebRTC, QUIC, and WebTransport connections.
- Automatically download and verify native SDK 0.1.1 for Android ARM64,
  Linux x86-64/ARM64, and macOS ARM64; no Rust toolchain required.

# Changelog

## 0.14.0

## 0.13.1

- Connect directly faster: WebRTC signaling and the first handshake take fewer round trips.
- A managed peer offers a connection first, and looks its edge up only after a failed attempt.

## 0.13.0

- **Breaking:** direct connections now use signaling names under `io.xconn.peer.edge.`.
  Upgrade clients and edges together, and update hub permissions to match.

## 0.12.1

- Add `TransportPool`, which shares a WebTransport or Yamux over WebSocket connection between sessions.

## 0.12.0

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

- Rename the package to `@xconnio/xconn`.

## 0.1.6

## 0.1.5

- RPC-associated byte streams over WebTransport and WebRTC, with indexed stream access.
- Publish the tested npm package from the shared XConn release tag.

## 0.1.2

- Allow WebRTC WAMP responses up to 16 MiB and advertise that receive limit
  during negotiation, preventing disconnects on multi-megabyte results.
- Keep peer send limits and bounded receive assembly enforced.

## 0.1.1

- Fix browser ICE candidate signaling arguments being sent as a nested array,
  preventing the backend from receiving trickled candidates for NAT traversal.

## 0.1.0

- Initial browser WAMP client backed by the Rust protocol engine.
- Fluent RPC and publish/subscribe APIs, including progressive calls and results.
- JSON, CBOR and MessagePack codecs with WAMP authentication and packet crypto.
- Browser WebRTC and WebTransport connections using browser networking APIs.
- Bundled WebAssembly and TypeScript declarations; no runtime npm dependencies.

# Changelog

## 0.14.0

- Serve QUIC and WebTransport clients from `Router.listen` and `AsyncRouter.listen`.
- Free a QUIC or WebTransport listener's port as soon as it closes.
- Closing an `AsyncListener` no longer blocks the event loop.

## 0.13.1

## 0.13.0

- Add `Router` and `AsyncRouter` to embed a router, serve clients from it and connect
  sessions in memory.
- Support authentication, roles and authorizers on embedded routers.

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

## Unreleased

- Import `connect` from `xconn.framework` instead of `xconn`. Use `ClientConfig.serializer` to select JSON, MessagePack, or CBOR.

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

- Align package versions with the shared XConn SDK and Rust release.
- Publish verified ABI3 wheels through PyPI trusted publishing.

## 0.1.0

- Initial blocking and asyncio Python clients backed by the shared Rust runtime.
- Fluent WAMP RPC and publish/subscribe, authentication, and progressive calls/results.
- Direct QUIC, WebTransport, and WebRTC connections with raw streams/channels.
- PyO3 extension targeting the CPython 3.10+ stable ABI, with no required Python dependencies.

# XConn language bindings

Bindings share the Rust protocol engine. Native adapters delegate networking,
routing, cryptography, and lifecycle management to the shared binding runtime.

| Binding | Package | Supported APIs |
| --- | --- | --- |
| [Browser JS / TypeScript](js) | `@xconnio/xconn` | WebSocket, WebTransport and WebRTC clients through WASM |
| [Dart](dart) | `xconn` | Future-based clients, embedded router with WebSocket, RawSocket and Yamux listeners, QUIC, WebTransport and WebRTC |
| [Python](python) | `xconn` | Blocking/asyncio clients, embedded router with WebSocket, RawSocket, Yamux, QUIC and WebTransport listeners, and WebRTC |
| [Go](go) | `github.com/xconnio/xconn/bindings/go` | Client, router/server, QUIC, WebTransport and WebRTC |

`runtime` implements shared handle, job, and callback ownership. `ffi` exposes
owned buffers through a C ABI. Build the [native SDK](../docs/native-install.md)
for Go and Dart. Python wheels carry their own PyO3 extension. Public package
publication is a separate release step.

Browser networking uses native WebSocket, WebTransport and WebRTC APIs. Its WASM
adapter contains the sans-I/O protocol engine, not the native networking runtime.
Rust and Go expose routers and servers. Python and Dart can serve WebSocket, RawSocket and Yamux
clients from an embedded router with authentication, roles and authorizers. Python also has QUIC and
WebTransport listeners, which Dart does not have yet.

## Transport support

| Platform | WebSocket/WSS | Native QUIC | HTTP/3 WebTransport | WebRTC |
| --- | --- | --- | --- | --- |
| Rust | Yes | Yes | Yes | Yes |
| Go | Yes | Yes | Yes | Yes |
| Python | Yes | Yes | Yes | Yes |
| Dart / Flutter native | Yes | Yes | Yes | Yes |
| Browser JS/TS | Yes | No direct socket API | Yes | Yes |

Browser QUIC connectivity requires a WebTransport listener; native QUIC and
WebTransport are different wire protocols. Dart's FFI package targets native
platforms, not Flutter Web. Native platform libraries still need to be built or
packaged for the deployment target. Browser availability is checked at runtime.

Connection ownership is explicit: a connection can contain several WAMP sessions
and independent streams/channels. Closing one session leaves siblings open;
closing the connection closes all of them. Signaling sessions are borrowed and
remain application-owned. Configure your own ICE servers for NAT traversal.

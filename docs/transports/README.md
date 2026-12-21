# Transports

A transport is how a client's messages travel to the router. Your calls and events are the same
on all of them, and programs on different transports can talk to each other.

**Use an `xconn://` URL unless you have a reason not to**, such as `xconn://localhost:8080`.
The client picks the best transport the router and the network allow:

| Client | First choice | Fallback | Byte streams on the fallback |
| --- | --- | --- | --- |
| Rust, Go, Python, Dart | [QUIC](quic.md) on UDP | [Yamux](yamux.md) on TCP | Yes |
| Browsers | [WebTransport](webtransport.md) on UDP | [WebSocket](websocket.md) on TCP | No |
| Node.js | [WebSocket](websocket.md) on TCP | None | No |

The client tries UDP first. If that hasn't connected within 300 ms, it tries TCP at the same
address too, and uses whichever connects first. Some networks block UDP, so this keeps clients
working there. Without a port, `xconn://` uses 443. An address without a scheme, such as
`localhost:8080`, is an `xconn://` URL. Put an IPv6 address in brackets, as in `[::1]:8080`.

On TCP, `xconn://` uses TLS. A loopback host, `localhost` or an address such as `127.0.0.1`,
is the exception: its traffic never leaves your computer, so the client also accepts plaintext
from it, and trusts any certificate from it. You need no certificate setup to try XConn on your
own computer.

## Compare

| Transport | Use it for | Address | Byte streams |
| --- | --- | --- | --- |
| [QUIC](quic.md) | Native programs, especially on mobile or unreliable networks | `quic://` (UDP) | Yes |
| [WebTransport](webtransport.md) | Browsers | `https://` (UDP) | Yes |
| [Yamux](yamux.md) | Byte streams over TCP or Unix sockets | `yamux://`, `yamuxs://` | Yes |
| [WebSocket](websocket.md) | Node.js, and networks where only HTTP gets through | `ws://`, `wss://` | No |
| [RawSocket](rawsocket.md) | Backend services, with less overhead | `rs://` | No |
| [WebRTC](webrtc.md) | Direct access to an edge router | Set up through a router | Yes |

Byte streams let a call carry files or other raw data. See
[byte streams](../byte-streams.md).

## Language support

| Transport | Rust | Go | Python | Dart | JavaScript |
| --- | --- | --- | --- | --- | --- |
| `xconn://` | Yes | Yes | Yes | Yes | Yes |
| QUIC | Yes | Yes | Yes | Yes | No |
| WebTransport | `webtransport` feature | Yes | Yes | Yes | Browser only |
| Yamux | Yes | Yes | Yes | Yes | No |
| WebSocket | Yes | Yes | Yes | Yes | Yes |
| RawSocket | Yes | Yes | Yes | Yes | No |
| WebRTC | `webrtc` feature | Yes | Yes | Yes | Browser only |

## Router ports

The config from `xconn init router` serves every transport on port 8080:

| Transport | Address |
| --- | --- |
| WebSocket, RawSocket and Yamux | TCP `127.0.0.1:8080` |
| QUIC and WebTransport | UDP `127.0.0.1:8080` |

WebSocket, RawSocket and Yamux aren't encrypted in that config. Before you listen on a public
address, set `tls:` in `xconn.yaml`. QUIC, WebTransport and WebRTC are always encrypted. To let
clients use `xconn://`, serve QUIC or WebTransport on UDP and Yamux or WebSocket on TCP at the
same address, and open both in your firewall.

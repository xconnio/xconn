# Transports

A transport is how a client's messages travel to the router. Your calls and events are the same
on all of them, and programs on different transports can talk to each other.

**Use WebSocket unless you have a reason not to.** It works in every language and passes
through most firewalls and proxies.

## Compare

| Transport | Use it for | Address | Byte streams |
| --- | --- | --- | --- |
| [WebSocket](websocket.md) | Most programs | `ws://`, `wss://` | No |
| [RawSocket](rawsocket.md) | Backend services, with less overhead | `rs://` | No |
| [QUIC](quic.md) | Native apps on mobile or unreliable networks | `host:port` (UDP) | Yes |
| [WebTransport](webtransport.md) | QUIC features in a browser | `https://` (UDP) | Yes |
| [WebRTC](webrtc.md) | Direct connections between peers | Set up through a router | Yes |
| [Yamux](yamux.md) | Byte streams over TCP or Unix sockets | `yamux://`, `yamuxs://` | Yes |

Byte streams let a call carry files or other raw data. See
[streams as arguments and results](../rpc-streams.md).

## Language support

| Transport | Rust | Go | Python | Dart / Flutter | JavaScript |
| --- | --- | --- | --- | --- | --- |
| WebSocket | Yes | Yes | Yes | Yes | Yes |
| RawSocket | Yes | Yes | Yes | Yes | No |
| QUIC | Yes | Yes | Yes | Yes | No |
| WebTransport | Yes | Yes | Yes | Yes | Browser only |
| WebRTC | Not published yet | Yes | Yes | Yes | Browser only |
| Yamux | Yes | Yes | No | Yes | No |

## Router ports

The config from `xconn init` already listens on these:

| Transport | Address |
| --- | --- |
| WebSocket and RawSocket | TCP `127.0.0.1:8080` |
| Yamux | TCP `127.0.0.1:8081` |
| QUIC | UDP `127.0.0.1:8080` |

WebSocket, RawSocket and Yamux aren't encrypted in that config. Before you listen on a public
address, set `tls:` in `xconn.yaml`. QUIC, WebTransport and WebRTC are always encrypted.

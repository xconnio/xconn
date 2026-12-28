# Transports

A transport is how a client's messages travel to the router. Your calls and events are the same
on all of them, and programs on different transports can talk to each other.

**Use an `xconn://` URL unless you have a reason not to**, such as `xconn://localhost:8080`.
The client picks the best transport the router and the network allow:

| Client | First choice | Fallback | Byte streams on the fallback |
| --- | --- | --- | --- |
| Rust, Go, Python, Dart | [QUIC](quic.md) on UDP | [Yamux](yamux.md) on TCP | Yes |
| Browsers | [WebTransport](webtransport.md) on UDP | [WebSocket](websocket.md) on TCP | Yes, with Yamux |
| Node.js | [Yamux over WebSocket](websocket.md) | Standard WAMP over WebSocket | No |

Clients with UDP support try UDP first. After 300 ms they also try TCP at the same
address and use whichever connects first. Some networks block UDP, so this keeps clients
working there. Without a port, `xconn://` uses 443. An address without a scheme, such as
`localhost:8080`, is an `xconn://` URL. Put an IPv6 address in brackets, as in `[::1]:8080`.

On TCP, `xconn://` uses TLS. A loopback host, `localhost` or an address such as `127.0.0.1`,
is the exception: its traffic never leaves your computer, so the client also accepts plaintext
from it, and trusts any certificate from it. You need no certificate setup to try XConn on your
own computer.

## Check which transport connected

After connecting, read `session.transport()` in Rust, `session.Transport()` in Go, or
`session.transport` in Python, Dart and JavaScript. For an `xconn://` URL, native clients
report `quic` or `yamux`. Browsers report `webtransport`, `yamux` for Yamux over WebSocket,
or `websocket` for standard WAMP over WebSocket. Only the first two carry RPC byte streams.

With the [example service](../rpc.md#register-a-procedure) running, use
`xconn call com.example.greet World -v`. The CLI prints connection details, including a line
such as `Joined realm1 over quic`, to standard error and the call result to standard
output.

## Share a connection across realms

Use a transport pool when one application joins several realms on the same router.
Each connect opens a separate WAMP stream with its own authentication, serializer,
session ID and direct-path negotiation. Closing one session or rejecting its login
leaves siblings running. A physical disconnect affects all sessions on that connection.

Share one pool across clients for the lifetime of a network configuration. Without
a pool each connect dials independently. Use the same URL each time, including the
scheme, hostname and port. A bare address expands to `xconn://`.

In Rust, Go, Python and Dart, the pool keeps the selected QUIC or TLS Yamux connection
for that URL, including a secure TCP fallback.
Explicit `quic://` and `yamuxs://` URLs have separate entries. Plaintext, WebTransport,
WebSocket and direct WebRTC paths are never pooled by these clients.

In JavaScript, the pool shares WebTransport and Yamux over WebSocket
(`io.xconn.1`). For `xconn://`, it reuses the winner of the browser's transport
race. Explicit `https://`, `ws://` and `wss://` URLs have separate entries.
A plain WAMP WebSocket has no streams, so each session needs its own connection.
Once the router selects plain WAMP, waiting clients dial in parallel.

These fragments assume a router with account and desktop realms. Use matching
versions of the native library and language package.

=== "JavaScript"

    ```javascript
    import { Client, TransportPool, connect } from "@xconnio/xconn";

    const transportPool = new TransportPool();
    const account = await new Client({ transportPool }).connect(url, "account");
    const desktop = await connect(url, "desktop", { transportPool });
    await transportPool.close();
    // Both sessions remain usable. Close each when finished.
    await account.close();
    await desktop.close();
    ```

    Set `authenticator` and `serializer` on each client. For a private WebTransport
    certificate, use `new TransportPool({ serverCertificateHashes })` and omit
    `serverCertificateHashes` from client options. A closed pool rejects new joins.

=== "Dart"

    ```dart
    final pool = TransportPool();
    final account = await Client(config: accountConfig, transportPool: pool).connect(url, "account");
    final desktop = await Client(config: desktopConfig, transportPool: pool).connect(url, "desktop");
    ```

    Have your connection manager pass the pool into each session helper. Keep
    CryptoSign credentials, MsgPack and direct settings in each `ClientConfig`.
    Call `await pool.close()` when retiring the network or changing protocol.

=== "Rust"

    ```rust
    let pool = xconn::TransportPool::default();
    let account = account_client.with_transport_pool(&pool).connect(url, "account").await?;
    let desktop = desktop_client.with_transport_pool(&pool).connect(url, "desktop").await?;
    ```

    Drop the pool and its clones when done. For custom TLS, configure a client
    and call `client.into_transport_pool()?` to use its TLS settings.

=== "Go"

    ```go
    pool, err := xconn.NewTransportPool(nil)
    if err != nil { return err }
    defer pool.Close()
    accountClient.TransportPool = pool
    desktopClient.TransportPool = pool
    ```

    Call `Connect` on each client. Pass a client with trust settings instead of
    `nil` to configure the pool.

=== "Python"

    ```python
    pool = xconn.TransportPool()
    account = xconn.Client(transport_pool=pool).connect(url, "account")
    desktop = xconn.Client(transport_pool=pool).connect(url, "desktop")
    ```

    The same argument works with `AsyncClient`. Call `pool.close()` when done.

Configure certificate trust once on the pool. For example, Dart accepts
`TransportPool(certificateFingerprint: pin)` or `TransportPool(rootCertificates: roots)`.
Combining pool and client trust settings fails. Use separate pools for different TLS
identities and trust policies. Share only within a trusted application because RPC
stream IDs belong to the physical connection.

Concurrent joins can authenticate independently as soon as the transport is ready. A
connect waits for another one dialing the same URL. After five seconds, or half its own
timeout if that is shorter, one waiter starts a replacement dial. Each waiter that
reaches this deadline waits for the replacement subject only to its own connect
timeout or cancellation.

If the peer resets a stream during the join, the next connect dials again. An
authentication rejection or a reached stream limit leaves the connection reusable. A
connect that times out or is cancelled, or a failed session ping, makes the next connect
dial again. Sessions already on the old connection keep running.

Yamux allows 64 concurrent streams per connection, including WAMP sessions and RPC
streams. Send offered streams with their RPC promptly. The router can hold unclaimed
streams for up to 30 seconds even after the sender drops them. Exceeding the remote
stream limit can close the connection and disconnect every session on it.

An xconn router allows 100 concurrent streams per QUIC connection. At the limit, a connect
waits one second for a free stream and then fails with `QUIC connection stream limit reached`.
On a pooled WebTransport connection, JavaScript also waits up to one second for a
stream and reports `WebTransport connection stream limit reached` if none opens.
Both limits leave the connection reusable. Use another pool if you need more streams.

A pool retains idle connections until they disconnect or you retire the pool.
Close sessions separately and create a fresh pool on network, protocol or identity
changes. Retiring the pool leaves existing sessions running. Close the last session to release
the retired connection, even if you keep its session handle.

Closing a pooled session waits up to three seconds for the router to read the messages
already sent, then frees its stream.

Once a disconnect is detected the next connect dials again. A join racing a disconnect can
fail and is not replayed, except on a native `xconn://` connection where no router has answered yet.

## Connect to a private router

For a self-signed router, obtain the SHA-256 fingerprint of its leaf certificate
from the administrator over a trusted channel. Supply the 32 raw digest bytes
of the DER certificate. Decode hex or Base64 strings first. Pinning replaces
the usual issuer, hostname and date checks. A replacement certificate needs
a new fingerprint.

To allow certificate rotation under a private certificate authority, supply its
DER root certificates instead. These replace the system roots and keep hostname
and validity checks. Choose one trust method. Both require TLS even on loopback
and apply to both QUIC and Yamux when using `xconn://`. A failed TLS check
prevents WAMP authentication on that connection.

These client fragments assume you already have the fingerprint in `pin`.

=== "Go"

    ```go
    client := xconn.Client{CertificateFingerprint: pin} // []byte
    session, err := client.Connect(ctx, "xconn://router.example.com", "realm1")
    ```

    For private roots, set `RootCertificates` to a `[][]byte` instead.

=== "Dart"

    ```dart
    final client = Client(config: ClientConfig(certificateFingerprint: pin)); // Uint8List
    final session = await client.connect("xconn://router.example.com", "realm1");
    ```

    For private roots, set `rootCertificates` to a `List<Uint8List>` instead.

=== "Rust"

    ```rust
    let client = Client::default().with_certificate_fingerprint(pin)?; // [u8; 32]
    let session = client.connect("xconn://router.example.com", "realm1").await?;
    ```

    For private roots, call `with_root_certificates` with a `Vec<Vec<u8>>` instead.

## Configure trust in Rust

Use `Client::connect(url, realm)` for both async and blocking sessions. Use a
`quic://` or `https://` URL to require QUIC or WebTransport. Each call opens a new connection.

* Pass a `rustls::ClientConfig` to `Client::with_tls` before connecting to use your own
  certificate authorities. The client rejects plaintext URLs with this setting.
  On `xconn://`, both QUIC and Yamux use your TLS configuration, even on loopback.
* For `https://`, you can instead use `Client::with_certificate_hashes` with one or more
  SHA-256 certificate hashes, each a 32-byte array. The client rejects empty lists and
  combinations of hashes and `with_tls` before connecting. The server must use an ECDSA
  P-256 certificate valid for at most 14 days.

## Compare

| Transport | Use it for | Address | Byte streams |
| --- | --- | --- | --- |
| [QUIC](quic.md) | Native programs, especially on mobile or unreliable networks | `quic://` (UDP) | Yes |
| [WebTransport](webtransport.md) | Browsers | `https://` (UDP) | Yes |
| [Yamux](yamux.md) | Byte streams over TCP or Unix sockets | `yamux://`, `yamuxs://` | Yes |
| [WebSocket](websocket.md) | Node.js, and networks where only HTTP gets through | `ws://`, `wss://` | With Yamux |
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
| Yamux | Yes | Yes | Yes | Yes | Over WebSocket |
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

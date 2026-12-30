# Direct edge connections

A client can reach a service through a shared **hub router** or connect
directly to the **edge router** that serves the application. The client keeps
its hub session open while it establishes a separate [WebRTC session](transports/webrtc.md)
with the edge router.

For example, a laptop can call a service on an office PC through the hub.
Once the direct connection is ready, new calls go straight to the edge
router running on the PC.

```mermaid
flowchart TD
    L[Client on laptop] <-->|Routed calls| H[Hub router]
    H <--> E[Edge router on office PC]
    L <-->|Direct WebRTC| E
```

| Situation | How the manager handles it |
| --- | --- |
| Still connecting or direct connection unavailable | Through the hub |
| Direct connection healthy | Directly to the edge |
| Direct path fails during a call | That call fails. New calls can use the hub. |

The manager never replays an interrupted call. Subscriptions and publications
stay on the hub. For [byte streams](byte-streams.md), the fallback route
also needs a stream-capable transport such as Yamux or QUIC.

To connect directly to a named application without routed fallback, see
[Rust peers](#rust).

## Before you connect

1. Connect the client and the edge router to the same hub realm.
2. Make the same procedures available through both routes. Use an
   [RPC bridge](services.md#rpc-bridges) if the procedures live only on the edge.
3. Configure authentication and permissions on the edge router.
   The direct session authenticates independently.

The snippets below assume you already have a hub URL, credentials and
a service. For a manual connection walkthrough, use the [WebRTC guide](transports/webrtc.md).

## Go

In Go, use the same session for both paths. This upload assumes an open
file and a context that stays active throughout the transfer.

```go
client := &xconn.Client{Authenticator: userAuthenticator}
session, err := client.Connect(ctx, hubURL, "office-pc")
if err != nil {
    return err
}
defer session.Close()

result := session.Call("app.upload").
    Arg("report.pdf").
    Arg(xconn.ReadStream(file)).
    SendContext(ctx)
```

The edge connects to the same hub and realm, then accepts direct connections:

```go
edgeClient := &xconn.Client{
    Authenticator: edgeAuthenticator,
    RoutedOnly: true,
}

upstream, err := edgeClient.Connect(ctx, hubURL, "office-pc")
if err != nil {
    return err
}
defer upstream.Close()

endpoint, err := upstream.Expose(ctx, localRouter, &xconn.ExposeConfig{
    Authenticator: directAuthenticationPolicy,
})
if err != nil {
    return err
}
defer endpoint.Close()
```

`RoutedOnly: true` disables outgoing discovery for that connection. An edge still
accepts direct connections with `Expose`. Discovery also skips its own session's
advertisement, so it cannot initiate a connection to itself.

`Expose` advertises the edge and accepts direct connections. Avoid registering
a second WebRTC provider with the same names.

Nil ICE servers use `stun:stun.l.google.com:19302`. An explicitly empty
`ICEServers` slice disables external servers; supplied servers replace the default.
No TURN server is configured automatically. Use
`Client.Direct: &xconn.DirectConfig{...}` to override ICE servers,
retry settings, serializer, or direct authentication. Without an authentication
override, direct connections reuse the client's authenticator, but perform a new,
independent WAMP handshake. `ExposeConfig` configures the edge's ICE servers and
server authentication policy.

`session.Path()` reports `PathRouted`, `PathDirect`, or `PathClosed`.
`session.DirectError()` reports the last failed negotiation and clears after success.
`Call(...).SendContext(...)` and `Call(...).StreamContext(...)` select once at
execution. All arguments, cancellation, progressive chunks and results remain on
that selected session. Byte-stream arguments retain the existing restriction to
`Send`/`SendContext`.

## Dart

Direct paths are opt-in. Pass `DirectConfig` to the client:

```dart
final session = await Client(
  config: ClientConfig(authenticator: userAuthenticator, direct: const DirectConfig()),
).connect(hubURL, "office-pc");

final result = await session.call("app.echo").arg("hello").send();
print(await session.path());
```

`session.path()` and `session.directError()` match Go's `Path` and `DirectError`.
For an existing routed session, call `await session.enableDirect()` to start
negotiation with the original client credentials. You can pass a `DirectConfig`
to override the defaults. Concurrent calls share the first manager. The future
completes after startup, while negotiation continues in the background.
Listen to `session.pathChanges` for the current path and changes through
`ConnectionPath.closed`. Cancel the subscription when you stop tracking the session.

If the direct manager cannot start, the session stays routed and `directError()`
reports why.

Calls, streaming calls and `openStream` select a path once, when they start. A
dropped direct path fails calls and streams pinned to it; it does not reroute them
to the hub. Pass the procedure to `offerStream(procedure: ...)` so the stream is
offered on the path that call will use. Calls that carry that reference stay on
that path, whether it is passed as a value or nested up to four levels inside lists
and maps. A stream
reference received in a direct result opens on that path with `openStreamArgument`.
Only references this session offered pin outgoing calls; a received reference
belongs to the peer that offered it.

Pinning follows the reference object itself. A copy, for example from `Map.from`
or a JSON round-trip, loses its pin: calls carrying it select a path again, and
`openStreamArgument` opens it on the hub, where accepting a direct stream fails.
Pass references exactly as they were offered or received. `result.openStream`
always opens on the path the result arrived on, copy or not.

Routed calls go out in the order they are made. Once the direct manager is
running, each call first asks it for a path, which is one more native round trip,
and a call carrying a pinned reference skips that step. Do not rely on submission
order between calls made without awaiting each other.

## Python

Direct paths are opt-in. Without `direct`, every call goes through the hub. Pass a
`DirectConfig` in the client's `TransportConfig`:

=== "Python"

    ```python title="direct.py"
    import time

    from xconn import Client, DirectConfig, TransportConfig

    config = TransportConfig(direct=DirectConfig())
    with Client(config=config).connect("xconn://localhost:8080", "realm1") as session:
        for _ in range(3):
            result = session.call("com.example.echo").arg("hello").send()
            print(session.path.value, result.args)
            if session.direct_error:
                print("no direct connection:", session.direct_error)
            time.sleep(1)
    ```

=== "Python (asyncio)"

    ```python title="direct.py"
    import asyncio

    from xconn import AsyncClient, DirectConfig, TransportConfig


    async def main():
        config = TransportConfig(direct=DirectConfig())
        async with await AsyncClient(config=config).connect("xconn://localhost:8080", "realm1") as session:
            for _ in range(3):
                result = await session.call("com.example.echo").arg("hello")
                print(session.path.value, result.args)
                if session.direct_error:
                    print("no direct connection:", session.direct_error)
                await asyncio.sleep(1)


    asyncio.run(main())
    ```

To try it, start the [local router and its echo procedure](router.md), then run
`python direct.py`. It prints `routed ['hello']` three times, and after the first attempt
also why there is no direct connection, because no edge router is exposed there. With an
edge that serves the same procedure, such as the [Go edge](#go), `routed` changes to
`direct`. Python programs cannot expose an edge themselves.

`DirectConfig` accepts:

| Setting | Default |
| --- | --- |
| `authenticator` | The client's authenticator. The edge router authenticates separately. |
| `serializer` | The client's serializer. |
| `ice_servers` | Google's public STUN server. Pass `[]` for none, or a list such as `[{"urls": ["stun:stun.example.com:3478"]}]`. |
| `connect_timeout` | 20 seconds for each attempt. |
| `retry_interval` | 1 second before the first retry, doubled after each failure up to 30 seconds. The highest value is 30. |

`session.path` is `ConnectionPath.ROUTED`, `DIRECT` or `CLOSED`. `session.direct_error`
is the reason the last attempt failed, or `None` once one succeeds. If the settings are
invalid, the session stays routed and `direct_error` says why.

Each call and `stream()` call selects a path once, when it starts, and fails if that path
is lost. A [byte stream](byte-streams.md#python) passed with `ReadStream` uses the path of its
call. For a two-way stream, name the procedure: `session.offer_stream("app.shell")` offers it
on the path that a call to `app.shell` would use, and the call that passes the reference
follows it, also from a keyword argument or a nested list or dict. Pass the reference
itself, as a copy of it loses its path. A reference works
only on the session that offered it, and all references in one call must have been offered on
the same path.

If the hub connection is lost first, calls continue on the direct connection, but
publications and other hub operations fail. The session ends once both are lost.

`direct` applies to `Client.connect` and `AsyncClient.connect`. Sessions from
`xconn.webrtc` and `Router.connect` ignore it.

## JavaScript

In browsers, `ManagedPeer` borrows an open hub session, and `sessionFor(procedure)`
selects the session for each new operation. See the
[JavaScript README](https://github.com/xconnio/xconn/blob/main/bindings/js/README.md#managed-direct-connections).

## Lifecycle and fallback

- The public session owns its manager. `Session.Close` stops negotiation and
  retries, closes direct connections, and closes the hub connection/session using
  its existing ownership rules.
- Dial contexts bound connection setup. Canceling one after a successful connect
  does not close the session or stop automatic recovery. `Session.Done` closes on
  hub disconnection or explicit closure, not on recoverable direct-path failure.
- New calls prefer a healthy direct session and otherwise use the hub immediately.
  Negotiation never blocks ordinary routed calls. While WebRTC reports its path
  disconnected, about five seconds after traffic stops, new calls use the hub; the
  direct session is kept and used again if ICE recovers, or replaced once it fails.
- After a network change (for example Ethernet to Wi-Fi), a client whose direct
  path stays disconnected for two seconds restarts ICE through the hub. Once the
  answer arrives, ICE has the configured connection timeout to recover before
  another restart. Both peers rebind their sockets to the interfaces present
  now, and the same direct session and channels continue. A restart needs the hub
  session; without it the direct session fails as before.
- Failed attempts retry with exponential backoff, initially one second, capped at
  30 seconds. `RetryInterval` changes the initial delay. `ConnectTimeout` bounds
  discovery plus connection establishment (20 seconds by default). An established
  direct session's disconnection resets the backoff.
- Existing hub operations continue during an upgrade. Interrupted direct calls and
  streams fail; they are never replayed or resumed through the hub.
- `Session.History` in Go and `Session.history` in Dart and Python read from the hub, which has
  the published events. In JavaScript, use `peer.hub.history`.
- Subscriptions, registrations and publications stay on the original hub session.
  Calls under `wamp.` and `io.xconn.peer.` also stay there, preserving meta-session
  identity and signaling ownership, as do `io.xconn.probe` and `io.xconn.history`,
  which the hub's router answers. Other calls select a path once.
- Existing explicit WebRTC constructors and in-process sessions retain their
  lower-level ownership; they do not recursively start another manager.
- Byte-stream fallback requires a stream-capable hub path, such as QUIC or Yamux.
  Plain WebSocket/RawSocket still supports ordinary WAMP. Without an active direct
  path, byte-stream arguments fail before the application call is dispatched.

## Realm-scoped signaling

Each name has its own signaling procedures and topics in the hub realm.
The managed Go, Dart, Python and JavaScript clients use the name `edge`. For a Rust
peer named `alice`, the hub routes these procedures.

```text
io.xconn.peer.alice.resolve           -> ["webrtc", advertising-session-id, peer-realm]
io.xconn.peer.alice.offer             -> existing offer/answer protocol
io.xconn.peer.alice.offer.restart     -> ICE restart of an existing connection
```

A named caller sends its signaling session ID as the second argument of
`offer`. The endpoint appends the three discovery values to its answer, so the
caller can check the endpoint identity and join the target realm in one exchange.
Callers that receive only the answer use `resolve` for discovery. Grant the same
callers access to both procedures because either can return the discovery values.

The caller sends the candidate subscription before the offer and waits for
both replies. Each side includes available ICE candidates with its description
and sends later candidates through the topics below. When the caller requests
progressive results, the provider can send the request ID before the answer
so the caller can publish candidates immediately.

Do not put a [subscription guard](subscription-guards.md) on the candidate
topics. The offer would overtake the subscription while the guard decides,
and the caller could miss candidates.

For the first WAMP channel, a caller can offer a serializer in the
`wamp_protocol` keyword argument, such as `wamp.2.msgpack`. An endpoint that
echoes it agrees to the default 1 MiB message limit in both directions.
WAMP authentication then starts as soon as the channel opens. Without an
echo, and on additional channels, peers exchange the RawSocket handshake first.

The offer response carries a `restartToken`. The caller sends the request ID,
token and new offer together to `offer.restart`. The Rust caller waits for an
answer before applying fresh ICE credentials and rebinding its sockets. If the
request fails or times out, it discards the staged offer. If only the answer
was lost, the provider may already have switched paths. A new restart can
recover the connection while signaling remains available.

An edge that cannot register `offer.restart` still accepts direct connections.
Those connections cannot restart ICE after a network change.

Peers use the connection ID to match ICE candidates to a connection.

```text
io.xconn.peer.alice.offerer_candidates      client -> edge
io.xconn.peer.alice.answerer_candidates     edge -> client
```

The edge registers `resolve` when the provider starts. Closing the endpoint
or losing the signaling session removes the registration. Clients can use
this registration to discover the edge without a separate directory service.

Restrict registration under each name to the identity allowed to claim it.
Limit calls and candidate publication and subscription to authorized participants.
A discovery name is scoped to the signaling realm. The direct WAMP handshake
uses the destination router's own authentication and permissions.

## Rust

Use a named peer when the application hosts its own procedures or topics and
callers should connect directly. Enable `services` and `webrtc` on `xconn`.
Add `rpc-streams` on both sides for [byte streams](byte-streams.md).

Run the local example from the repository root. It starts an in-memory hub,
connects two signaling sessions and disables external ICE servers.

```sh
cargo run --locked -p xconn --features services,webrtc --example peer
```

The example prints `Received hello after closing the hub`.

In separate programs, first connect both applications to the same signaling
realm. The provider fragment assumes an open signaling session called `upstream`.

```rust
use xconn::{Peer, Result as RpcResult, router::RealmConfig};

let peer = Peer::new("device", RealmConfig::default()).await?;
let registration = peer
    .register("app.echo", |inv| async move {
        RpcResult::new(inv.args, inv.kwargs)
    })
    .send()
    .await?;
if let Some(error) = registration.error {
    return Err(xconn::Error::application(error).into());
}
let endpoint = peer.expose(&upstream, "alice").await?;
```

Session methods on `peer`, such as `register`, `subscribe`, `call` and `publish`,
act on its embedded router, not on the signaling router. They use an in-memory
session with the identity `peer` and role `trusted`. If you customize permissions, keep this
role or supply a custom authorizer. Grant the local session permission to
register the procedures and publish the events your application provides. Use `peer.router()` to access the router.
The name passed to `expose` must be unique in the signaling realm and consist
of one or more ASCII letters, digits, underscores or hyphens.

The caller fragment assumes a separate signaling session called `hub`.
Import `PeerClient` to use `connect_peer` on a `Client`.

```rust
use xconn::{Client, PeerClient};

let alice = Client::default().connect_peer(&hub, "alice").await?;
let result = alice.call("app.echo").arg("hello").send().await?;
alice.leave().await?;
```

The returned `Session` supports RPC, PubSub and streams. It joins the peer's
realm, which can differ from the signaling realm. A failed connection returns
an error. No call falls back to the hub.

The snippets use anonymous authentication for local testing. Configure
`RealmConfig.authentication` and permissions before exposing a production peer.
Pass the direct session's serializer and authenticator to `Client::new`.
Use `expose_with_config` and `connect_peer_with_config` with a final
`PeerConfig` argument to replace the default Google STUN server or clear
`ice_servers` for a local connection.

Call `PeerConfig::look_up_servers()` before connecting to the hub to look up the
ICE servers meanwhile. The Go and Dart clients do this for you.

Keep the `Endpoint` alive while accepting connections. Calling
`endpoint.close().await` withdraws the name. Dropping the handle starts the
same cleanup. Local admission stops immediately when withdrawal starts.
The endpoint waits up to two seconds for the hub to remove the registrations.
If the hub is unresponsive, the name may stay reserved until the signaling
session disconnects. Losing the signaling session also ends the exposure. Wait with
`endpoint.closed().await` and expose again after reconnecting. Established
sessions survive withdrawal, but ICE restarts require signaling.
Calling `peer.close().await` or `peer.leave().await` withdraws all names and shuts
down the embedded router and its connections.
The application owns the signaling session throughout.

### Managed fallback in Rust

For automatic fallback, make the same procedures available through both
routes and use the same realm name on both routers. In this caller fragment
the provider has exposed the name `edge`.

```rust
use xconn::{Codec, PeerConfig, connect_managed,
    wampproto::authenticators::anonymous::AnonymousAuthenticator};

let managed = connect_managed(
    hub.clone(),
    "edge",
    PeerConfig::default(),
    || Ok(Box::new(Codec::Cbor)),
    || Ok(Box::new(AnonymousAuthenticator::default())),
)?;

let session = managed.session_for("app.echo")?;
let result = session.call("app.echo").arg("hello").send().await?;
managed.close().await;
```

The factories supply fresh serializer and authentication state for each
attempt. `session_for` keeps meta and signaling calls on the hub. Closing
the manager leaves the hub session open.

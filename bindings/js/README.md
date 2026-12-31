# XConn browser client

Use XConn in the browser without additional npm runtime dependencies.
Rust compiled to WebAssembly handles WAMP authentication, session joins,
message validation, IDs and serialization. TypeScript manages WebSocket I/O,
matches replies to requests and handles promises, callbacks and cancellation.

This package provides WebSocket/WSS clients and direct WebRTC/WebTransport
connections through browser APIs. Tokio, native networking, router algorithms
and C FFI are not shipped to browsers.

## Quick start

Connect to a router and call a procedure that is already registered. An
`xconn://` URL uses WebTransport where the browser has it, and WebSocket
otherwise. `connect()` uses anonymous authentication by default.

```js
import { connect } from "@xconnio/xconn";

const session = await connect("xconn://localhost:8080", "realm1");

try {
    const result = await session.call("com.example.echo").arg("hello");
    console.log(result.argString(0));
} finally {
    await session.close();
}
```

`call`, `register`, `subscribe` and `publish` create inert request builders.
Await the request directly or call `send()` to get a Promise. There are no parallel
`callRequest`/`registerRequest`/`subscribeRequest`/`publishRequest` entry points.
This is a fresh fluent API, not a drop-in replacement for positional xconn-js
session methods. Common connect/authentication helpers retain their names.

Builders offer `.option(key, value)` / `.options(object)`. Call and publication
builders also offer `.arg(value)`, `.args(...values)`, `.kwarg(key, value)` and
`.kwargs(object)`. Register/subscribe offer `.prefix()` and `.wildcard()`, registration adds
`.invoke(policy)`, and publication adds `.acknowledge(value)`, `.excludeMe(value)` and
`.discloseMe(value)`, whose value defaults to `true`.

## Check for callees and subscribers

[`session.probe(uri)`](https://github.com/xconnio/xconn/blob/main/docs/probe.md) checks for, waits for or
watches the `.callees()` of a procedure or the other `.subscribers()` of a topic:

```js
const lamp = session.probe("com.example.lamp");
const available = await lamp.callees();
await lamp.callees().wait({ timeout: 30_000 });
const watcher = await lamp.subscribers().watch((available) => console.log(available));
watcher.cancel();
```

With a `ManagedPeer`, probe on `peer.hub`, even while a direct path is active.

## Guard subscriptions

A [subscription guard](https://github.com/xconnio/xconn/blob/main/docs/subscription-guards.md) decides who may
subscribe to a topic. Only a handler that returns `true`, or a promise of it, approves:

```js
const guard = await session
    .guardSubscription("com.example.orders.", ({ topic, authid }) => owners[topic] === authid)
    .prefix();
await guard.remove();
```

## Reusable client configuration

Use `new Client(options)` to share connection options across sessions.

```js
import { Client, JSONSerializer, TicketAuthenticator } from "@xconnio/xconn";

const client = new Client({
    serializer: new JSONSerializer(),
    authenticator: new TicketAuthenticator("alice", "secret", {}),
    connectTimeout: 20_000,
    closeTimeout: 10_000,
});

const session = await client.connect("wss://example.com", "realm1");
```

Connections initialize WASM automatically. Direct synchronous codecs/auth metadata
and manually constructed Session objects require `await initializeWasm()` first.
Builds with binary codecs default to MessagePack. JSON-only builds default to JSON. Keep the generated
WASM asset beside `dist/wasm/xconn_browser.js`, or supply its URL explicitly to
`initializeWasm(wasmURL)`. Serve WASM as `application/wasm`. Use WSS on HTTPS pages.

The package is modern ESM with TypeScript declarations. Binary codecs preserve
Uint8Array and 64-bit BigInt values. Node 24's global WebSocket can run the same
client with WASM initialized explicitly from a file buffer.

## Cancellation and progressive results

```js
const controller = new AbortController();
const call = await session.call("com.example.long_task")
    .timeout(30_000)
    .signal(controller.signal)
    .stream();

try {
    for await (const result of call.results()) {
        console.log(result.args, result.progress);
    }
} finally {
    await call.close();
}
```

Register handlers may use `await invocation.sendProgress(args, kwargs)` when the
caller requests progressive results. `invocation.signal` observes cancellation.
Use `.stream({ progressiveInput: true })` to send additional chunks with
`call.write(args, kwargs)` and close input with `call.end(args, kwargs)`. Receive
results concurrently for long producers.

Connect timeout defaults to 20 seconds and covers WASM initialization, socket
connection and authentication. Close timeout defaults to 10 seconds. Calls have
no implicit local timeout; `.timeout(milliseconds)` adds one. Zero disables the
corresponding local deadline. `.callTimeout(milliseconds)` is distinct: the router
ends the call with `wamp.error.timeout`.

Pending requests reject on disconnect. `session.onDisconnect(callback)` runs once;
`session.onError(callback)` observes asynchronous handler failures. Close is
idempotent. Custom base sessions extend `BaseSession` and use the raw send/receive
interface; custom serializers/authenticators retain structural interfaces. The
WebSocket-specific `WebSocketBaseSession` does not preserve the old peer-based constructor.

Invocation, Event and Result expose the same [strict payload accessors](https://github.com/xconnio/xconn/blob/main/docs/payload.md).
JS `argInt64` / `kwargInt64` return BigInt; typed defaults use names such as
`argStringOr(0, "fallback")`. See the [cross-language API contract](https://github.com/xconnio/xconn/blob/main/docs/fluent-api.md).

## Build and package

Install the browser client from npm:

```sh
npm install @xconnio/xconn
```

The package includes JavaScript, TypeScript declarations and the compiled WASM
binary. Application installs require no Rust toolchain or native SDK downloads.
Bundlers must preserve or explicitly relocate the WASM asset; pass its URL to
`initializeWasm(wasmURL)` when configuring a custom asset location.

Maintainer builds require Rust,
wasm32-unknown-unknown, wasm-bindgen-cli 0.2.130, Binaryen wasm-opt and Node 20.11+.

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version 0.2.130 --locked

npm --prefix bindings/js ci
npm --prefix bindings/js run build

mkdir -p target/browser-package
(cd bindings/js && npm pack --ignore-scripts --pack-destination ../../target/browser-package)
```

Applications can install the resulting .tgz without Rust, C or native libraries.
The WASM binary is included and installation has no native build step. Bundlers
must preserve or explicitly relocate the WASM asset.

The build discovers wasm-bindgen/wasm-opt on PATH or in wasm-pack's cache;
WASM_BINDGEN_BIN / WASM_OPT_BIN override discovery. Use
`bindings/js/scripts/build.sh json` or `... codecs` for reduced builds. Artifacts
are in dist/. Serve bindings/js over HTTP and open example.html for a plain-browser
example against an existing router; the example starts no router itself.

## Validation

```sh
npm --prefix bindings/js run typecheck
npm --prefix bindings/js run lint
npm --prefix bindings/js run format:check

XCONN_REFERENCE_GO_BIN=/path/to/original-go-reference \
CHROMIUM_BIN=/path/to/chromium npm --prefix bindings/js test
```

Node and real Chromium run the same tests against the original Go router:
authentication across codecs, concurrent/reentrant RPC, PubSub, progressive
results, cancellation, custom adapters, malformed packets, lifecycle and the
shared payload parsing matrix. Without the reference only local tests run;
without Chromium browser tests are skipped. CI requires both and also installs
and tests the packed package outside the checkout. Chromium tests use an isolated
profile and --no-sandbox for the local test process.

[Size measurements](https://github.com/xconnio/xconn/blob/main/benchmarks/browser-wasm/README.md) include WASM,
generated glue and all high-level client modules.

[Result construction and received values](https://github.com/xconnio/xconn/blob/main/docs/results.md) use one payload
type for handler replies, progressive results and completed calls.

Progressive RPCs use the fluent `stream()` terminal (`Stream()`/`StreamContext()` in Go).
See the [cross-language streaming API](https://github.com/xconnio/xconn/blob/main/docs/streaming.md) for examples and lifecycle rules.

### Native adapter ownership

Built-in serializers and authenticators expose an idempotent `free()` method to
release their WASM storage immediately. Reusing the adapter allocates fresh native
storage lazily. A session releases its default serializer on disconnect; connection
setup releases its default authenticator on success or failure. Supplied adapters
remain caller-owned, so free them when all connections using them have finished.

## Browser QUIC connectivity through WebTransport

`connect("xconn://router:443", realm)` uses WebTransport where the browser has it, and falls
back to WebSocket at the same address when WebTransport is missing or doesn't connect in time.
`connect("https://router:443/xconn", realm)` uses WebTransport only.

```typescript
import { connect } from "@xconnio/xconn";

const session = await connect("xconn://router:443", "realm");

try {
    console.log((await session.call("echo").arg("hello").send()).args);
} finally {
    await session.close();
}
```

Networking uses the browser's native WebTransport API; WAMP joining, codecs and
RawSocket framing use Rust/WASM. A WebTransport listener is required; arbitrary
QUIC listeners cannot accept browser connections. The XConn router defaults to
`/xconn`. Browser certificate validation is mandatory. For a loopback host, `xconn://` fetches
the fingerprint of the router's generated certificate from `/wt-cert-hash`. Otherwise, pass
the standard `serverCertificateHashes` option with SHA-256 hashes obtained through a trusted
channel. `connectTimeout` and `signal` bound connection setup.

On WebSocket connections the client offers `io.xconn.1` first, then the configured
serializer's WAMP subprotocol. When the router selects `io.xconn.1`, `session.transport`
is `"yamux"` and RPC byte streams work in browsers and Node.js. With standard WAMP,
`session.transport` is `"websocket"` and RPC byte streams are unavailable.

## Browser WebRTC

Open a signaling session first. The WebRTC dial returns a session with its own
peer connection, which you also close when finished.

```typescript
import { connect, WebRTCConnection } from "@xconnio/xconn";

const signaling = await connect("wss://router", "realm");

try {
    const peer = await WebRTCConnection.connect(signaling, "realm", {
        offerProcedure: "offer",
        remoteCandidatesTopic: "to-client",
        localCandidatesTopic: "to-provider",
    });

    try {
        console.log((await peer.call("echo").arg("hello").send()).args);

        const channel = await peer.connection.openChannel("files");

        try {
            await channel.writeMessage(new TextEncoder().encode("file contents"));
        } finally {
            await channel.close();
        }
    } finally {
        await peer.close();
        await peer.connection.close();
    }
} finally {
    await signaling.close();
}
```

Configure STUN/TURN servers with the standard `iceServers` option.
Browser APIs own ICE, DTLS and SCTP. Rust/WASM owns WAMP state, signaling JSON,
serializer negotiation and the same bounded chunk framing used by native Rust.
The Rust signaling provider's offer/candidate contract is preserved. Early remote
candidates are buffered and applied in order; the signaling subscription remains
active for late trickle candidates until the peer connection closes.

WebRTC WAMP sessions advertise a 16 MiB receive limit and reject larger assembled
messages. Outgoing WAMP messages remain bounded by the remote peer's advertised
limit; chunking does not bypass either limit.

`connectTimeout`, `openTimeout`, `handshakeTimeout` and `signal` bound setup.
Additional sessions use `peer.connection.openSession`. Closing a session leaves
its connection and sibling channels open. The signaling session remains owned by
the application. `openChannel` and `acceptChannel` support remote-initiated raw
channels. `send`/`receive` preserve text and binary packets; `writeMessage` and
`readMessage` use chunk framing for ordered, reliable channels. Reads accept an
optional AbortSignal. Do not mix packet and chunk framing on the same channel.
Incoming and outgoing queues are bounded; large producers should receive
concurrently and handle explicit queue-limit errors. Close resources explicitly.

### Limit received messages

`readMessage` accepts messages of up to 16 MiB. Pass `receiveLimit`, in bytes, to accept less from a
peer you do not trust:

```js
const channel = await connection.openChannel("files", { receiveLimit: 64 * 1024 });
```

`acceptChannel({ receiveLimit })` does the same for a channel that the peer opened. The limit counts the
whole message, however many packets carry it. `readMessage` rejects a larger message and closes the
channel; other channels stay open. The limit does not apply to `receive`, whose packets are at most
65,535 bytes.

### Close a channel

`channel.close()` first sends the queued data, for at most two seconds. Pass a `timeout` in milliseconds to
wait for more or less time, and to learn whether everything was sent:

```js
try {
    await channel.close({ timeout: 30_000 });
} catch (error) {
    console.log("some data may not have been sent:", error);
}
```

The channel is closed either way. A `timeout` of 0 does not wait. Without a `timeout`, `close` does not
report a failed write, or data that is still queued after the two seconds. Both forms reject if the channel is
lost while the browser still holds queued data. Calling `close` again returns the outcome of the first call
and ignores the new `timeout`.

### Find the peer's address

`await connection.selectedRemoteAddress()` returns the address that the connection currently sends to,
without the port. Through a TURN relay, it can be the address of the relay. The result is `undefined` while
the connection has no route, after it closes, and when the browser hides the address.

## Managed direct connections

`ManagedPeer` keeps a hub session in use while it negotiates a direct WebRTC session to
the realm's edge, with the same `io.xconn.peer.*` signaling as the other bindings (see
[Direct edge connections](https://github.com/xconnio/xconn/blob/main/docs/direct-edge-connections.md)).

```typescript
import { connect, CryptoSignAuthenticator, ManagedPeer } from "@xconnio/xconn";

const hub = await connect("wss://router", "office-pc", { authenticator });
const peer = new ManagedPeer(hub, {
    // Called for each attempt.
    authenticator: () => new CryptoSignAuthenticator(authid, privateKey),
});
peer.onPathChange((path) => console.log(path)); // "direct", "routed" or "closed"

const result = await peer.sessionFor("app.echo").call("app.echo").arg("hello").send();

await peer.close(); // the hub session remains open
await hub.close();
```

- `sessionFor(procedure)` selects the direct session if it is usable and the hub
  session otherwise. Select once per operation and use that session for everything
  the operation does: calls, progressive results, `offerStream` and any state tied to
  the session, such as encryption keys.
- An operation lives and dies with the session it was started on. Losing the direct
  session fails its calls and streams; they are not replayed on the hub. Hub
  operations continue across an upgrade.
- Subscribe and register on `hub`: those last as long as the hub session, whatever
  happens to the direct one.
- A realm without an edge, or one that can't be reached directly, stays routed.
  `directError` has the reason, and attempts continue with exponential backoff.
- While ICE reports the direct path interrupted, new operations use the hub; the
  direct session is used again if it recovers.
- The direct session outlives the hub session. The path is `"closed"` once neither is
  left, or after `close()`.

## Publishing

The `npm release` GitHub Actions workflow builds and tests the packed package,
including browser WebRTC and WebTransport, before publishing `@xconnio/xconn`.
Manual runs produce a tested package artifact without publishing.
To retry publication, rerun the failed jobs from the original tag-push run.
One-time setup:

1. Create a GitHub environment named `npm` with a required reviewer.
2. In the npm package settings, add a GitHub Actions trusted publisher:
   owner `xconnio`, repository `xconn`, workflow `npm-release.yaml`,
   environment `npm`. Allow publishing. No npm token secret is needed.

For a release, align the SDK and package versions, then merge the changes and
push the shared root tag:

```sh
git tag -a v0.6.0 -m 'XConn 0.6.0'
git push origin v0.6.0
```

Approve the `npm` environment deployment after the build succeeds. The publish
job uploads the tested tarball using npm trusted publishing with provenance.
The same root tag starts the other XConn releases; see
[binding distribution](../../docs/releases.md).

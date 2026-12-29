# Dart binding

The Dart client uses `Future` for asynchronous WAMP operations and Rust for networking.
Client connections use MessagePack by default.

Install with `dart pub add xconn` or `flutter pub add xconn`.
The first build downloads the native library automatically; see the supported
platforms and requirements below.

Connect to a WAMP router and call a registered `example.echo` procedure:

```dart
import "package:xconn/xconn.dart";

Future<void> main() async {
  final session = await connectAnonymous("xconn://127.0.0.1:8080", "realm1");

  try {
    print((await session.call("example.echo").arg("hello").send()).args);
  } finally {
    await session.close();
  }
}
```

Connect to a Rust, Go, Python or external WAMP router, or [embed one](#embedded-router) in
your program. Client operations use fluent `call`/`register`/`subscribe`/`publish` builders
and `send()`. Progressive calls/results and application callbacks are supported. Custom `BaseSession` implementations and the
`Peer`-backed `PeerBaseSession` adapter remain available. Import custom authenticator interfaces from
`package:xconn/auth.dart`, serializers from `package:xconn/serializers.dart`,
and custom-codec message views from `package:xconn/messages.dart`. No Wampproto
Dart package or separate protocol native library is needed.

Rust owns handshakes, WebSocket/RawSocket networking, codecs and crypto. Operations
run on Tokio; Dart completion ports wake the owning isolate. Custom application
callbacks run in Dart. Sessions require explicit closure: always use `try/finally`
and `await session.close()`, including before disposing isolates. Idle sessions
also have a GC cleanup fallback; active handlers and application references can
keep them alive, and finalizer timing is not guaranteed.

A direct `Client.connect(...).timeout(duration)` cancels ownership of the native
connection attempt. If Rust finishes connecting afterwards, the unclaimed session
is closed. This also applies to `connectAnonymous` and the authentication helpers.
Dart's ordinary Future chaining does not propagate cancellation: applying a timeout
after `.then(...)`, or to unrelated operations, retains normal Dart semantics.

Invocation handlers can await `invocation.onCancel` or check `invocation.cancelled`
to stop work when the caller cancels or the session disconnects. Cancellation is
cooperative; the binding cannot forcibly stop an arbitrary Dart Future. JSON, CBOR and
MessagePack, all authentication methods, progressive inputs/results, custom
adapters and concurrent isolates are tested against the original Go router.

```sh
cd bindings/dart
dart pub get --enforce-lockfile

dart format --output=none --set-exit-if-changed --line-length 120 .
dart analyze --fatal-infos
XCONN_REFERENCE_GO_BIN=/path/to/original-go-reference dart test
```

## Native SDK downloads

Dart 3.10+ build hooks download native SDK **0.1.1** from GitHub Releases,
verify the archive against checksums pinned in this package, and bundle the
library automatically. Rust, Cargo, and a XConn source checkout are not required.

Supported release targets:

- Android ARM64, API 24 or newer.
- Linux x86-64 and ARM64, using the Ubuntu 22.04 SDK builds.
- macOS ARM64.
- iOS ARM64 devices and Apple Silicon simulators, iOS 13 or newer (next SDK release).

The first build needs network access to GitHub. Verified archives and libraries
are cached in the hook's shared output directory and can be reused offline.
Cached archives and libraries are checked again whenever the hook runs;
corrupt cache entries fail the build rather than loading unverified code.
Windows and Intel macOS do not yet have downloadable SDKs.
The existing 0.6.0 release does not include iOS; use a locally built library until
the next SDK and Dart package release.

For development or CI, an explicitly supplied library takes precedence over
downloads. It must match the build target and C ABI; no Rust tools are invoked:

```yaml
hooks:
  user_defines:
    xconn:
      native_library: /absolute/path/to/libxconn_ffi.so
```

The shared release workflow pins `nativeSdkVersion` and all target checksums in
the staged package after the native SDK is published. No second tag or source
commit is required for those generated values. Never replace release assets.
See [release setup](../../docs/releases.md) for pub.dev trusted publishing.

For a standalone Dart application, use `dart build cli` (Dart 3.13+) to produce
an executable **and its bundled native library**. `dart compile exe` alone does
not invoke the native-assets hook. `XCONN_LIBRARY` remains an explicit loader
override for development and tests.

Native-assets loading and packaged CLI execution are verified on Linux x86_64.
Flutter Android and iOS builds use the matching downloaded ARM64 library. Apple and Android
device runtime validation remains separate from archive/bundling checks. Browser clients use the JavaScript binding.
Forced isolate termination still does not guarantee finalizer cleanup.

Await a fluent request with `await session.call('echo').arg('hello')` or
call `send()` explicitly.
The former `do_()` alias has been removed. See the
[shared execution contract](https://github.com/xconnio/xconn/blob/main/docs/fluent-api.md).

Invocation, Event and Result share [strict typed payload accessors](https://github.com/xconnio/xconn/blob/main/docs/payload.md)
with explicit defaults and consistent numeric/binary conversion rules.

[Result construction and received values](https://github.com/xconnio/xconn/blob/main/docs/results.md) use one payload
type for handler replies, progressive results and completed calls.

Progressive RPCs use the fluent `stream()` terminal (`Stream()`/`StreamContext()` in Go).
See the [cross-language streaming API](https://github.com/xconnio/xconn/blob/main/docs/streaming.md) for examples and lifecycle rules.

## Embedded router

Create a router inside your process and manage its realms:

```dart
import "package:xconn/xconn.dart";

Future<void> main() async {
  final router = Router();

  try {
    await router.addRealm("realm1", meta: true, discloseCaller: true, disclosePublisher: true);
    await router.addAlias("realm1", "main");
    print(await router.hasRealm("main")); // true
    await router.removeRealm("main");
  } finally {
    await router.close();
  }
}
```

`meta` enables the realm's session meta procedures and events. `discloseCaller` and
`disclosePublisher` tell callees and subscribers the session ID, authid and authrole of
each caller and publisher, plus the public key of a caller that used cryptosign. All three
are off by default.

An alias is another name for the same realm. Removing one name disconnects the realm's
sessions and leaves the other names in place. Adding a name that is in use, or removing
or aliasing an unknown realm, throws `ProtocolError`.

Closing the router removes its realms and closes its listeners. You can close it more than
once, but any other operation on a closed router throws `StateError`.

### Connect from the same process

Call `connect(realm, authid, authrole)` to use the router from your own application without
opening a port. It returns a regular `Session`:

```dart
import "package:xconn/xconn.dart";

Future<void> main() async {
  final router = Router();

  try {
    await router.addRealm("realm1");
    final backend = await router.connect("realm1", "backend", "trusted");
    final client = await router.connect("realm1", "alice", "trusted");

    await backend.register("greet", (invocation) async => Result(args: ["Hello, ${invocation.args[0]}"])).send();
    print((await client.call("greet").arg("Alice").send()).args); // [Hello, Alice]

    await backend.subscribe("news", (event) => print(event.args)).send(); // [It works]
    await client.publish("news").arg("It works").option("acknowledge", true).send();

    await client.close();
    await backend.close();
  } finally {
    await router.close();
  }
}
```

Your application chooses the `authid` and `authrole`, and the router trusts them without any
authentication, so never take them from unverified input. The role decides what the session
may do. A new realm has the roles `trusted` and `anonymous`, which both allow everything. A
session with any other role is refused every operation. A refused publish throws an error only
if you set its `acknowledge` option. Whatever its role, a local session can set the
`forward_for` call option, which tells the callee whom it calls for, so do not pass on call
options from unverified input either.

Pass `serializer` to replace MessagePack. Connecting to an unknown realm throws
`ProtocolError`. Closing one session leaves the others connected, and closing the router
disconnects them all and ends their pending calls. Keep a reference to each session until you
close it, because Dart can collect an unreferenced session that still has handlers.

Local sessions have no [queue limits](https://github.com/xconnio/xconn/blob/main/docs/slow-consumers.md).
Messages for a session whose handlers fall behind stay in memory until they catch up, so keep
handlers fast or limit how much you publish.

### Accept clients

Call `listen(address, transport)` to accept clients over TCP. The transport is `websocket`
(the default), `rawsocket` or `yamux`. Save this server as `bin/server.dart`. It accepts
WebSocket and RawSocket clients until you press Ctrl+C:

```dart
import "dart:io";

import "package:xconn/xconn.dart";

Future<void> main() async {
  final router = Router();

  try {
    await router.addRealm("realm1");
    final websocket = await router.listen("127.0.0.1:8080");
    final rawsocket = await router.listen("127.0.0.1:0", "rawsocket");
    print("ws://${websocket.address} rs://${rawsocket.address}");
    await ProcessSignal.sigint.watch().first;
  } finally {
    await router.close();
  }
}
```

Run `dart run bin/server.dart`. Port 0 picks a free port, and `address` reports the actual
one. Connect from another program, such as `bin/client.dart`, with the `ws://`, `rs://` or
`yamux://` scheme that matches the transport:

```dart
import "package:xconn/xconn.dart";

Future<void> main() async {
  final session = await connectAnonymous("ws://127.0.0.1:8080", "realm1");

  try {
    await session.register("greet", (invocation) async => Result(args: ["Hello, ${invocation.args[0]}"])).send();
    print((await session.call("greet").arg("Alice").send()).args); // [Hello, Alice]
  } finally {
    await session.close();
  }
}
```

> **Warning:** Every client can join without credentials and call, register, publish and
> subscribe to anything in the realm. The Dart API cannot restrict this yet, and these
> listeners do not use TLS. Listen on a loopback address such as `127.0.0.1`.

`listen` throws `ProtocolError` if it cannot use the address, for example because another
program does. A router can have several listeners. Closing one disconnects its clients and
frees its port, while the others keep serving. A listener stays open until you close it or
its router, even if you keep no reference to either. It does not keep the program running,
so wait for something else, as the server above does.

Flutter also has a class named `Router`. If a file uses both, import XConn with a prefix,
such as `import "package:xconn/xconn.dart" as xconn;`, and create an `xconn.Router()`.

## Progressive results

```dart
final call = await session.call("example.process").arg("input")
    .stream(timeout: const Duration(seconds: 30));

try {
  await for (final result in call.results()) {
    print(result.args);
  }
} finally {
  await call.close();
}
```

Enable input chunks with `stream(progressiveInput: true)`, then `write(args, kwargs)`
and `end(args, kwargs)`. Consume results concurrently for long producers.
Use `receive(timeout: duration)` to limit one wait. After a `TimeoutException`,
call `receive()` again to read from the same RPC. The timeout passed to `stream()`
limits the entire RPC. Use `await for` with `call.results()` to await work for each
result before processing the next one.

## QUIC and WebTransport

Connect with `xconn://host:port`, which uses QUIC and falls back to Yamux on TCP, or with
`quic://host:port` or `https://host:port/path` for QUIC or WebTransport only:

```dart
import 'package:xconn/xconn.dart';

final session = await connectAnonymous('xconn://host:443', 'realm');

try {
  print((await session.call('echo').arg('hello').send()).args);
} finally {
  await session.close();
}
```

A client trusts any certificate from a loopback host such as `localhost`. For another host,
Rust checks the certificate against the system's certificate authorities. Every session can
offer and receive RPC streams.

## WebRTC

```dart
import 'dart:typed_data';

import 'package:xconn/webrtc.dart';
import 'package:xconn/xconn.dart';

final signaling = await Client().connect('wss://router/ws', 'realm');

try {
  final peer = await WebRTCConnection.connect(signaling, 'realm', const WebRTCOptions(
    offerProcedure: 'offer',
    remoteCandidatesTopic: 'to-client',
    localCandidatesTopic: 'to-provider',
  ));

  try {
    print((await peer.call('echo').arg('hello').send()).args);

    final channel = await peer.connection.openChannel('files');

    try {
      await channel.writeMessage(Uint8List.fromList([1, 2, 3]));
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

ICE servers and connection/open/handshake deadlines are configurable. Rust owns
signaling, trickle ICE and chunk framing. WAMP sessions and raw channels share a
connection; closing one session leaves its siblings open. Raw `send`/`receive`
preserve strings versus bytes; `writeMessage`/`readMessage` use ordered, reliable
chunk framing.

## Reusing a host native build

By default, the build hook compiles the Rust library. To reuse a library built
from the same revision for the current host, configure the root pubspec:

```yaml
hooks:
  user_defines:
    xconn:
      native_library: ../../target/release/libxconn_ffi.so
```

The path is relative to that pubspec. The hook tracks the library as a build
dependency and bundles it as usual. Cross-compilation continues to use the
source build path. CI uses this option to share one native build across Go,
Python interoperability tests, and Dart.

For an iOS source build, run these commands on an Apple Silicon Mac with Xcode:

```sh
rustup target add aarch64-apple-ios aarch64-apple-ios-sim
ci/build-ios-sdk.sh target/native-dist
ci/test-ios-sdk.sh target/native-dist
```

Flutter bundles and signs the iOS native library with the app. Publishing the app
still requires your Apple signing configuration; building the SDK does not.

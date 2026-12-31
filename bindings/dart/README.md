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
and `await session.close()`, including before disposing isolates. A session with a
registration or subscription stays open until you remove its handlers or close it,
even if you keep no reference to it. Idle sessions without handlers also have a GC
cleanup fallback, but its timing is not guaranteed.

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
    await client.publish("news").arg("It works").acknowledge(true).send();

    await client.close();
    await backend.close();
  } finally {
    await router.close();
  }
}
```

Your application chooses the `authid` and `authrole`, and the router trusts them without any
authentication, so never take them from unverified input. The role decides what the session
may do. Unless you [restrict access](#restrict-access), a realm has the roles `trusted` and
`anonymous`, which both allow everything. A session with any other role is refused every
operation. A refused publish throws an error only if you set its `acknowledge` option. Whatever
its role, a local session can set the `forward_for` call option, which tells the callee whom it
calls for, so do not pass on call options from unverified input either.

Pass `serializer` to replace MessagePack. Connecting to an unknown realm throws
`ProtocolError`. Closing one session leaves the others connected, and closing the router
disconnects them all and ends their pending calls.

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

> **Warning:** This realm is open. Every client can join without credentials and call, register,
> publish and subscribe to anything in it. [Restrict access](#restrict-access) before you let
> clients you do not trust reach a listener. These listeners do not use TLS, so messages and
> tickets cross the network in clear text. Prefer a loopback address such as `127.0.0.1`, or
> [encrypt connections](#encrypt-connections).

`listen` throws `ProtocolError` if it cannot use the address, for example because another
program does. A router can have several listeners. Closing one disconnects its clients and
frees its port, while the others keep serving. A listener stays open until you close it or
its router, even if you keep no reference to either. It does not keep the program running,
so wait for something else, as the server above does.

Flutter also has a class named `Router`. If a file uses both, import XConn with a prefix,
such as `import "package:xconn/xconn.dart" as xconn;`, and create an `xconn.Router()`.

### Encrypt connections

`listenQuic` accepts [QUIC](https://github.com/xconnio/xconn/blob/main/docs/transports/quic.md)
clients and `listenWebTransport` accepts
[WebTransport](https://github.com/xconnio/xconn/blob/main/docs/transports/webtransport.md)
clients, including browsers. Both run over UDP, are always encrypted and carry RPC streams. They
need a certificate and its private key. For local development, create a self-signed one:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 10 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost,IP:127.0.0.1 \
  -addext basicConstraints=critical,CA:FALSE -keyout key.pem -out cert.pem
```

Save this server as `bin/encrypted_server.dart`:

```dart
import "dart:io";

import "package:xconn/xconn.dart";

Future<void> main() async {
  final certificate = await File("cert.pem").readAsString();
  final privateKey = await File("key.pem").readAsString();
  final router = Router();

  try {
    await router.addRealm("realm1");
    final quic = await router.listenQuic("127.0.0.1:8443", certificate: certificate, privateKey: privateKey);
    final webTransport = await router.listenWebTransport(
      "127.0.0.1:8444",
      certificate: certificate,
      privateKey: privateKey,
      path: "/wamp",
    );
    print("quic://${quic.address} https://${webTransport.address}/wamp");
    await ProcessSignal.sigint.watch().first;
  } finally {
    await router.close();
  }
}
```

Run `dart run bin/encrypted_server.dart`. Then use either URL in `bin/client.dart` from
[Accept clients](#accept-clients), such as `quic://127.0.0.1:8443`. It works without setup because
clients trust any certificate from a loopback host.

`certificate` may hold a whole chain, such as a `fullchain.pem`, with the router's own certificate
first. `privateKey` must match it and must not be encrypted. `path` defaults to `/`, and clients that
ask for another path are refused. To replace an expiring certificate, close the listener and listen
again.

For other hosts, clients check the certificate against the system's certificate authorities. To use
a self-signed one, print its fingerprint and give it to the clients:

```sh
openssl x509 -in cert.pem -outform DER | openssl dgst -sha256 -binary | base64
```

```dart
final client = Client(config: ClientConfig(certificateFingerprint: base64.decode("<fingerprint>")));
final session = await client.connect("quic://192.168.1.20:8443", "realm1");
```

Browsers accept a self-signed certificate only by
[its fingerprint](https://github.com/xconnio/xconn/blob/main/docs/transports/webtransport.md#connect-from-a-browser),
and only if it uses an ECDSA key and is valid for at most 14 days, like the one above.

A certificate or key that is not complete PEM data throws `ArgumentError`. An invalid address or path,
or a key that does not match its certificate, throws `ProtocolError`. [Access rules](#restrict-access)
apply to these listeners too. Remember to open the port for UDP in your firewall.

### Restrict access

Give the router an authenticator to decide who may join, and give the realm roles to decide what
they may do. Here `alice` may subscribe to `news` but not publish to it. Save the server as
`bin/restricted_server.dart`:

```dart
import "dart:io";

import "package:xconn/xconn.dart";

Future<void> main() async {
  final users = {"alice": Credentials("reader", secret: Platform.environment["ALICE_SECRET"])};
  final router = Router(authenticator: (request) => users[request.authid]);

  try {
    await router.addRealm(
      "realm1",
      roles: const {
        "reader": [Permission("news", subscribe: true)],
      },
    );
    final listener = await router.listen("127.0.0.1:8080");
    print("ws://${listener.address}");
    await ProcessSignal.sigint.watch().first;
  } finally {
    await router.close();
  }
}
```

Save the client as `bin/restricted_client.dart`:

```dart
import "dart:io";

import "package:xconn/xconn.dart";

Future<void> main() async {
  final session = await connectCRA("ws://127.0.0.1:8080", "realm1", "alice", Platform.environment["ALICE_SECRET"]!);

  try {
    await session.subscribe("news", (event) => print(event.args)).send();
    print("subscribed");
    await session.publish("news").arg("hello").acknowledge(true).send();
  } on ApplicationError catch (error) {
    print(error);
  } finally {
    await session.close();
  }
}
```

Set `ALICE_SECRET` to the same value in two terminals. Run `dart run bin/restricted_server.dart`
in one and `dart run bin/restricted_client.dart` in the other. The client prints:

```text
subscribed
wamp.error.not_authorized
```

A refused operation throws `ApplicationError`, except a subscription, which throws `ProtocolError`.

**Authentication.** The authenticator runs for every client of every listener on the router.
`request` has the `method`, `realm`, `authid` and `extra` the client sent. Return the
`Credentials` that `authid` must prove, or `null` to reject the client. The client joins under
the `authid` it asked for, so look users up by `authid`, not by key or ticket. Set one field for
each [method](https://github.com/xconnio/xconn/blob/main/docs/authentication/README.md) the user
may log in with:

| Method | `Credentials` |
| --- | --- |
| Ticket | `ticket: "..."` |
| WAMP-CRA | `secret: "..."` |
| Salted WAMP-CRA | `secret: deriveCRAKey(password, salt), salt: salt`. Store the derived key instead of the password, and protect it: it is enough to log in here. |
| Cryptosign | `publicKey: "..."`, in hex |
| Anonymous | `anonymous: true`. The client gets the authid `anonymous`. |

A client that offers several methods uses the first one the router accepts, even if its user has no
credential for it, and is then rejected. Clients should offer only the methods their user has. If your
users share the same methods, accept only those by also passing `methods: ["wampcra"]` to `Router`. The
names are `ticket`, `wampcra`, `cryptosign` and `anonymous`.

XConn checks the proof. To accept tickets you do not store, such as signed tokens, verify
`request.ticket` yourself and return it as `ticket`. Every rejected client gets
`wamp.error.authentication_failed`. With WAMP-CRA, a client can still tell that an authid exists,
because only then does it receive a challenge, which also names the role. Sessions from `connect`
do not go through the authenticator.

**Roles.** Passing `roles` replaces the default roles, so clients can do only what you list, and
`roles: {}` allows nothing. A `Permission` names a URI, a `match` of `exact` (the default),
`prefix` or `wildcard`, and any of `call`, `register`, `publish` and `subscribe`.
[Match rules](https://github.com/xconnio/xconn/blob/main/docs/permissions.md#choose-a-match-rule)
explains the patterns. Change roles later with `addRole(realm, name, permissions)`,
`hasRole(realm, name)` and `removeRole(realm, name)`. Removing a role refuses new operations,
but its sessions keep the subscriptions and registrations they already have.

**Authorizer.** For decisions that depend on more than the role, pass a function to `addRealm`:

```dart
await router.addRealm(
  "realm2",
  roles: {},
  authorizer: (request) => request.action == "call" && request.uri == "inbox.${request.session.authid}",
);
```

The router asks it only about operations that the role does not permit, so it can grant access but
never take away what a role grants. `request` has the `session` details, `action`, `uri` and
`match`. Return `true` to allow the operation. Without `roles`, a realm with an authorizer has no
roles, and the authorizer decides everything.

`action` is `call`, `register`, `publish` or `subscribe`. It is `probe` when a client
[probes](https://github.com/xconnio/xconn/blob/main/docs/probe.md) for callees or subscribers of
`uri`, and `history` when it asks for past events. Do not use the session a decision is about inside
the authorizer. That session waits for the decision, so the operation times out and is denied.

Both functions may return a `Future`, and run in the isolate that created the router or added the
realm. A client waits while its decision is pending, but other clients carry on unless the function
blocks the isolate. All routers in the process share a limit of 128 pending logins and another of
128 pending authorizer decisions, and further requests are denied until one finishes. Keep both
functions fast, because a flood of logins to a slow authenticator can lock out new clients. An
exception or no answer within 10 seconds denies access, and so does closing the router. XConn logs
the type and stack trace of an exception with `dart:developer`, but not its message, which may
contain a secret. A router with either function keeps the program running until you close it.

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

### Limit received messages

`readMessage` accepts messages of up to 16 MiB. Pass `receiveLimit`, in bytes, to accept less
from a peer you do not trust:

```dart
final channel = await peer.connection.openChannel('files', receiveLimit: 64 * 1024);
```

`acceptChannel(receiveLimit: ...)` does the same for a channel that the peer opened. The limit
counts the whole message, however many packets carry it. A larger message throws `ProtocolError`.
The channel stays open and the next `readMessage` returns the message after it. The limit does not
apply to `receive`, whose packets are at most 65,535 bytes.

### Close a channel

`close()` first sends the queued data, for at most two seconds. Pass a `timeout` to wait for more
or less time, for example on a slow network:

```dart
try {
  await channel.close(timeout: const Duration(seconds: 30));
} on ProtocolError catch (error) {
  print('some data may not have been sent: $error');
}
```

The channel is closed either way, and other channels stay open. `Duration.zero` does not wait.
`null` waits until the data is sent or the connection is lost. Calling `close` again returns the
outcome of the first call and ignores the new `timeout`.

### Find the peer's address

`await peer.connection.selectedRemoteAddress` is the address that the connection currently sends
to, without the port. Through a TURN relay it can be the address of the relay. A browser that hides
its local address can appear as a name ending in `.local`. The result is `null` while the
connection has no route. After `connection.close()` it throws `StateError`.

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

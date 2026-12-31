# Python binding

Use the blocking client in synchronous code and `AsyncClient` with `asyncio`.
Connect either client to a Rust, Go, Python or external WAMP router.

```python
from xconn import Client

with Client().connect("xconn://127.0.0.1:8080", "realm1") as session:
    result = session.call("example.echo").arg("hello").send()
    print(result.args)
```

```python
from xconn import AsyncClient


async def main():
    async with await AsyncClient().connect("xconn://127.0.0.1:8080", "realm1") as session:
        result = await session.call("example.echo").arg("hello")
        print(result.args)
```

The package includes its own `xconn.auth`, `xconn.serializers` and custom-peer
message views. Built-in JSON/CBOR/MessagePack codecs and anonymous/ticket/CRA/
cryptosign authentication execute in Rust. One native PyO3 extension handles all
operations; no standalone Wampproto Python package is required. Client/session
operations use fluent `call`/`register`/`subscribe`/`publish` builders with a
`send()` method. Async sessions also support direct awaiting. Application
callbacks, progress and custom transport/codec adapters remain available.

`App`/`Component` helpers remain optional client composition APIs. Server
and `start_router` conveniences have been removed.

## Installation

```sh
uv add xconn
# Or install into an existing environment:
uv pip install xconn
```

The package imports as `xconn`. A matching prebuilt ABI3 wheel contains the
native extension; users need no Rust toolchain or separate SDK. Wheels support
CPython 3.10 and newer. Source builds require Rust and the platform build tools.
Linux wheels must be built in manylinux containers and repaired to bundle
external TLS libraries before publication. See
[binding packaging](https://github.com/xconnio/xconn/blob/main/docs/releases.md).

Application configuration helpers have optional dependencies:

```sh
uv add 'xconn[framework]'
```

Blocking and asyncio clients use MessagePack by default. Set the framework
connection’s `serializer` to `"json"`, `"msgpack"`, or `"cbor"`.
Environment configuration reads `XCORN_SERIALIZER`.

```python
from xconn.framework import ClientConfig, connect

config = ClientConfig(url="xconn://127.0.0.1:8080", realm="realm1", serializer="msgpack")
connect("main:app", config)
```

## Development and release builds

From the workspace root, use `uv` to build the source archive and a wheel from
that archive, then install the wheel in an isolated environment:

```sh
uv build bindings/python --out-dir target/python-dist

uv venv target/python-release-venv
uv pip install --python target/python-release-venv/bin/python target/python-dist/xconn-*.whl
uv pip install --python target/python-release-venv/bin/python pytest pytest-asyncio ruff==0.17.1

cargo build -p xconn --features cli
target/python-release-venv/bin/python -m pytest bindings/python/tests
```

The `Python release` workflow builds and tests wheels and one source archive on
Linux x86-64/ARM64 and macOS ARM64. A shared `vVERSION` tag publishes the verified
artifacts to PyPI using trusted publishing and the `pypi` environment. Manual
runs build artifacts without publishing. To retry publication, rerun the failed
jobs from the original tag-push run. See
[binding distribution](../../docs/releases.md) for setup and release ordering.

The Rust executable is used only by test fixtures. Client tests also exercise the
independent original Go router when `XCONN_REFERENCE_GO_BIN` is configured.
The Python CI workflow runs inherited lint rules and Python tests, including
streaming against a separate Go binding process. Python callbacks execute outside Rust locks;
asyncio completions wake the event loop without polling or one waiting native
thread per operation. Explicitly close sessions.

Use `send()` with a blocking session:
`session.call("echo").arg("hello").send()`, or
`await session.call("echo").arg("hello")` with AsyncSession.
The former `do()` spelling has been removed. See the
[shared execution contract](https://github.com/xconnio/xconn/blob/main/docs/fluent-api.md).

Invocation, Event and Result share [strict typed payload accessors](https://github.com/xconnio/xconn/blob/main/docs/payload.md)
with explicit defaults and consistent numeric/binary conversion rules.

[Result construction and received values](https://github.com/xconnio/xconn/blob/main/docs/results.md) use one payload
type for handler replies, progressive results and completed calls.

Progressive RPCs use the fluent `stream()` terminal (`Stream()`/`StreamContext()` in Go).
See the [cross-language streaming API](https://github.com/xconnio/xconn/blob/main/docs/streaming.md) for examples and lifecycle rules.

## Embedded router

Create a router inside your process and manage its realms:

```python
from xconn import Router

with Router() as router:
    router.add_realm("realm1", meta=True, disclose_caller=True, disclose_publisher=True)
    router.add_alias("realm1", "main")
    print(router.has_realm("main"))  # True
    router.remove_realm("main")
```

With asyncio, use `AsyncRouter` and await each operation:

```python
import asyncio

from xconn import AsyncRouter


async def main():
    async with AsyncRouter() as router:
        await router.add_realm("realm1")
        print(await router.has_realm("realm1"))  # True


asyncio.run(main())
```

`meta` enables the realm's session meta procedures and events. `disclose_caller` and
`disclose_publisher` tell callees and subscribers the session ID, authid and authrole of
each caller and publisher, plus the public key of a caller that used cryptosign. All three
are off by default.

An alias is another name for the same realm. Removing one name disconnects the realm's
sessions and leaves the other names in place. Adding a name that is in use, or removing
or aliasing an unknown realm, raises `RuntimeError`.

Closing the router removes its realms and closes its listeners. You can close it more than
once, but any other operation on a closed router raises `RuntimeError`. Always use `with` or
call `close()`: a router you only stop referencing keeps running, and its ports stay open.

### Connect from the same process

Call `connect(realm, authid, authrole)` to use the router from your own application without
opening a port. It returns a regular `Session`:

```python
import queue

from xconn import Result, Router

with Router() as router:
    router.add_realm("realm1")
    backend = router.connect("realm1", "backend", "trusted")
    client = router.connect("realm1", "alice", "trusted")

    backend.register("greet", lambda invocation: Result([f"Hello, {invocation.args[0]}"])).send()
    print(client.call("greet").arg("Alice").send().args)  # ['Hello, Alice']

    events = queue.SimpleQueue()
    backend.subscribe("news", events.put).send()
    client.publish("news").arg("It works").send()
    print(events.get().args)  # ['It works']

    client.close()
    backend.close()
```

With `AsyncRouter`, `connect()` returns an `AsyncSession`:

```python
import asyncio

from xconn import AsyncRouter, Result


async def greet(invocation):
    return Result([f"Hello, {invocation.args[0]}"])


async def main():
    async with AsyncRouter() as router:
        await router.add_realm("realm1")
        async with (
            await router.connect("realm1", "backend", "trusted") as backend,
            await router.connect("realm1", "alice", "trusted") as client,
        ):
            await backend.register("greet", greet)
            print((await client.call("greet").arg("Alice")).args)  # ['Hello, Alice']


asyncio.run(main())
```

Your application chooses the `authid` and `authrole`, and the router trusts them without any
authentication, so never take them from unverified input. The role decides what the session
may do. Unless you [restrict access](#restrict-access), a realm has the roles `trusted` and
`anonymous`, which both allow everything. A session with any other role is refused every
operation. A refused publish raises an error only if you set its `acknowledge` option. Whatever
its role, a local session can set the `forward_for` call option, which tells the callee whom it
calls for, so do not pass on call options from unverified input either.

Pass a serializer as the fourth argument to replace MessagePack. Connecting to an unknown
realm raises `RuntimeError`. Local sessions do not support `ping()`. Closing one leaves the
others connected, and closing the router disconnects them all and ends their pending calls.

Local sessions have no [queue limits](https://github.com/xconnio/xconn/blob/main/docs/slow-consumers.md).
Messages for a session whose handlers fall behind stay in memory until they catch up, so keep
handlers fast or limit how much you publish.

### Accept clients

Call `listen(address, transport)` to accept clients over TCP. The transport is `websocket`
(the default), `rawsocket` or `yamux`. For encrypted connections over UDP, see
[Accept QUIC and WebTransport clients](#accept-quic-and-webtransport-clients). This server accepts
WebSocket and RawSocket clients until you press Ctrl+C:

```python title="server.py"
import time

from xconn import Router

with Router() as router:
    router.add_realm("realm1")
    websocket = router.listen("127.0.0.1:8080")
    rawsocket = router.listen("127.0.0.1:0", "rawsocket")
    print(f"ws://{websocket.address}", f"rs://{rawsocket.address}", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
```

Run `python server.py`. Port 0 picks a free port, and `address` reports the actual one.
Connect from another program with the `ws://`, `rs://` or `yamux://` scheme that matches
the transport:

```python title="client.py"
from xconn import Client, Result

with Client().connect("ws://127.0.0.1:8080", "realm1") as session:
    session.register("greet", lambda invocation: Result([f"Hello, {invocation.args[0]}"])).send()
    print(session.call("greet").arg("Alice").send().args)  # ['Hello, Alice']
```

> **Warning:** This realm is open. Every client can join without credentials and call, register,
> publish and subscribe to anything in it. [Restrict access](#restrict-access) before you let
> clients you do not trust reach a listener. The TCP listeners do not use TLS, so messages and
> tickets cross the network in clear text. Prefer a loopback address such as `127.0.0.1` for them.

`listen` raises `RuntimeError` if it cannot use the address, for example because another
program does. A router can have several listeners. Closing one disconnects its clients and
frees its port, while the others keep serving. With `AsyncRouter`, await `listen()` and
`close()`. If you cancel `listen()`, its port may stay in use briefly, so an immediate retry
on the same port can fail.

### Accept QUIC and WebTransport clients

[QUIC](https://github.com/xconnio/xconn/blob/main/docs/transports/quic.md) and
[WebTransport](https://github.com/xconnio/xconn/blob/main/docs/transports/webtransport.md) listeners
always encrypt, so they need a certificate and its private key. For a test on your own computer, make
a self-signed certificate with OpenSSL:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 365 \
  -keyout key.pem -out cert.pem -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE"
```

Pass the contents of both PEM files, not their names. This server accepts clients over both
transports:

```python title="secure_server.py"
import time
from pathlib import Path

from xconn import Router

certificate = Path("cert.pem").read_bytes()
private_key = Path("key.pem").read_bytes()

with Router() as router:
    router.add_realm("realm1")
    quic = router.listen("127.0.0.1:8443", "quic", certificate=certificate, private_key=private_key)
    webtransport = router.listen(
        "127.0.0.1:8444", "webtransport", certificate=certificate, private_key=private_key, path="/wamp"
    )
    print(f"quic://{quic.address}", f"https://{webtransport.address}/wamp", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
```

The client registers a procedure over QUIC and calls it over WebTransport:

```python title="secure_client.py"
from xconn import Client, Result

with (
    Client().connect("quic://127.0.0.1:8443", "realm1") as backend,
    Client().connect("https://127.0.0.1:8444/wamp", "realm1") as caller,
):
    backend.register("greet", lambda invocation: Result([f"Hello, {invocation.args[0]}"])).send()
    print(caller.call("greet").arg("Alice").send().args)
```

Run `python secure_server.py`, which prints:

```text
quic://127.0.0.1:8443 https://127.0.0.1:8444/wamp
```

Then run `python secure_client.py` in another terminal:

```text
['Hello, Alice']
```

`certificate` may hold a whole chain, with the router's own certificate first. `private_key` must
match it and must not be encrypted. A QUIC listener without either makes a new self-signed certificate
for `localhost`, for tests on one computer. WebTransport needs both and a `path`, and turns away
clients that ask for another path.

**Trust the certificate.** Python clients trust any certificate from a loopback host. For another host,
the certificate's `subjectAltName` must contain the host name or IP address that clients connect to,
and its issuer must be one of the client system's certificate authorities. A certificate from a public
authority needs no setup. To use a self-signed one, copy `cert.pem`, but never `key.pem`, to the client
and run it with `SSL_CERT_FILE=cert.pem`. That process then trusts only the certificates in the file.
Clients in other languages can also
[pin a certificate](https://github.com/xconnio/xconn/blob/main/docs/transports/README.md#connect-to-a-private-router).
Browsers need a certificate they trust, or
[its fingerprint](https://github.com/xconnio/xconn/blob/main/docs/transports/webtransport.md#connect-from-a-browser)
if it is valid for at most 14 days.

An option that is missing, is not PEM data or belongs to another transport raises `ValueError`. An
invalid path, or a key that does not match its certificate, raises `RuntimeError`. Remember to open the
port for UDP in your firewall.

### Restrict access

Give the router an authenticator to decide who may join, and give the realm roles to decide what
they may do. Here `alice` may subscribe to `news` but not publish to it:

```python title="restricted_server.py"
import os
import time

from xconn import Credentials, Permission, Router

USERS = {"alice": Credentials("reader", secret=os.environ["ALICE_SECRET"])}


def authenticate(request):
    return USERS.get(request.authid)


with Router(authenticate) as router:
    router.add_realm("realm1", roles={"reader": [Permission("news", subscribe=True)]})
    print(f"ws://{router.listen('127.0.0.1:8080').address}", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
```

```python title="restricted_client.py"
import os

from xconn import Client, WAMPCRAAuthenticator

alice = WAMPCRAAuthenticator("alice", os.environ["ALICE_SECRET"])
with Client(alice).connect("ws://127.0.0.1:8080", "realm1") as session:
    session.subscribe("news", lambda event: print(event.args)).send()
    print("subscribed")
    try:
        session.publish("news").arg("hello").acknowledge(True).send()
    except RuntimeError as error:
        print(error)
```

Set `ALICE_SECRET` to the same value in two terminals. Run `python restricted_server.py` in one
and `python restricted_client.py` in the other. The client prints:

```text
subscribed
wamp.error.not_authorized
```

**Authentication.** The authenticator runs for every client of every listener on the router.
`request` has the `method`, `realm`, `authid` and `extra` the client sent. Return the
`Credentials` that `authid` must prove, or `None` to reject the client. The client joins under
the `authid` it asked for, so look users up by `authid`, not by key or ticket. Set one field for
each [method](https://github.com/xconnio/xconn/blob/main/docs/authentication/README.md) the user
may log in with:

| Method | `Credentials` |
| --- | --- |
| Ticket | `ticket="..."` |
| WAMP-CRA | `secret="..."` |
| Salted WAMP-CRA | `secret=derive_cra_key(password, salt), salt=salt`. Store the derived key instead of the password, and protect it: it is enough to log in here. |
| Cryptosign | `public_key="..."`, in hex |
| Anonymous | `anonymous=True`. The client gets the authid `anonymous`. |

A client that offers several methods uses the first one the router accepts, even if its user has no
credential for it, and is then rejected. Clients should offer only the methods their user has. If your
users share the same methods, accept only those with `Router(authenticate, methods=["wampcra"])`. The
names are `ticket`, `wampcra`, `cryptosign` and `anonymous`.

XConn checks the proof. To accept tickets you do not store, such as signed tokens, verify
`request.ticket` yourself and return it as `ticket`. Every rejected client gets
`wamp.error.authentication_failed`. With WAMP-CRA, a client can still tell that an authid exists,
because only then does it receive a challenge, which also names the role. Sessions from `connect`
do not go through the authenticator.

**Roles.** Passing `roles` replaces the default roles, so clients can do only what you list, and
`roles={}` allows nothing. A `Permission` names a URI, a `match` of `exact` (the default),
`prefix` or `wildcard`, and any of `call`, `register`, `publish` and `subscribe`.
[Match rules](https://github.com/xconnio/xconn/blob/main/docs/permissions.md#choose-a-match-rule)
explains the patterns. Change roles later with `add_role(realm, name, permissions)`,
`has_role(realm, name)` and `remove_role(realm, name)`. Removing a role refuses new operations,
but its sessions keep the subscriptions and registrations they already have.

> **Warning:** Permissions are checked against the URI a client sends, not against its own match
> option. A client that may subscribe to exactly `news` can also subscribe to the prefix `news`
> and receive `news.private`. Wildcard permissions can be widened the same way, and so can
> `register`. Only a `prefix` permission reliably limits which patterns a client may subscribe or
> register with.

**Authorizer.** For decisions that depend on more than the role, pass a function to `add_realm`:

```python
def authorize(request):
    return request.action == "call" and request.uri == f"inbox.{request.session.authid}"


router.add_realm("realm2", roles={}, authorizer=authorize)
```

The router asks it only about operations that the role does not permit, so it can grant access but
never take away what a role grants. `request` has the `session` details, `action`, `uri` and
`match`. Return `True` to allow the operation. Without `roles`, a realm with an authorizer has no
roles, and the authorizer decides everything.

`action` is `call`, `register`, `publish` or `subscribe`. It is `probe` when a client
[probes](https://github.com/xconnio/xconn/blob/main/docs/probe.md) for callees or subscribers of
`uri`, and `history` when it asks for past events. Do not use the session a decision is about inside
the authorizer. That session waits for the decision, so the operation times out and is denied.

Cancelling `add_realm`, `remove_realm` or `add_alias` on an `AsyncRouter` does not undo the change.

Both functions run on their own thread, several at a time, so protect shared data. `AsyncRouter`
also accepts `async` functions, which run on its event loop. A client waits while its decision is
pending, but other clients carry on. All routers in the process share a limit of 128 pending logins
and another of 128 pending authorizer decisions, and further requests are denied until one finishes.
Keep both functions fast, because a flood of logins to a slow authenticator can lock out new
clients. An exception, a wrong return type or no answer within 10 seconds denies access, and so does
closing the router. A function that is still running after 10 seconds counts towards the limit until
it returns. XConn logs the type and location of an exception but not its message, which may contain
a secret.

## Check for callees and subscribers

[`session.probe(uri)`](https://github.com/xconnio/xconn/blob/main/docs/probe.md) checks for, waits for or watches
the `callees()` of a procedure or the other `subscribers()` of a topic:

```python
available = session.probe("com.example.lamp").callees().send()
session.probe("com.example.lamp").callees().wait(timeout=30)
watcher = session.probe("com.example.lamp").subscribers().watch(print)
watcher.cancel()
```

With `AsyncSession`, await the probe, `wait()`, `watch()` and `cancel()`. A watch handler can be a coroutine function.

## Guard subscriptions

A [subscription guard](https://github.com/xconnio/xconn/blob/main/docs/subscription-guards.md) decides who may
subscribe to a topic. Only a handler that returns `True` approves:

```python
guard = (
    session.guard_subscription(
        "com.example.orders.",
        lambda request: owners.get(request.topic) == request.authid,
    )
    .prefix()
    .send()
)
guard.remove()
```

With `AsyncSession`, await the request and `remove()`. The handler can be a coroutine function.

## Progressive results

```python
with session.call("example.process").arg("input").stream(timeout=30) as call:
    for result in call.results():
        print(result.args, result.progress)
```

With asyncio, use `async with` and `async for`:

```python
async with await session.call("example.process").arg("input").stream(timeout=30) as call:
    async for result in call:
        print(result.args, result.progress)
```

Each loop receives progress updates and the final result. Enable input chunks
with `stream(progressive_input=True)`, then use `write(...)` and `end(...)`.

## Byte streams

Pass `ReadStream(file)` as an argument or result to send a file without loading it into memory,
and open it on the other side with `arg_stream(index)`. Both sessions need QUIC, WebTransport, Yamux
or WebRTC, or be in the same process as the router. See
[byte streams](https://github.com/xconnio/xconn/blob/main/docs/byte-streams.md#python) for complete
upload and download programs.

## QUIC and WebTransport

Connect with `xconn://host:port`, which uses QUIC and falls back to Yamux on TCP, or with
`quic://host:port` or `https://host:port/path` for QUIC or WebTransport only:

```python
from xconn import Client

session = Client().connect("xconn://host:443", "realm")
try:
    print(session.call("echo").arg("hello").send().args)
finally:
    session.close()
```

A client trusts any certificate from a loopback host such as `localhost`. For another host,
Rust checks the certificate against the system's certificate authorities. To serve these clients from
Python, see [Accept QUIC and WebTransport clients](#accept-quic-and-webtransport-clients).

## Direct connections

A session can stay connected to a hub router and call the edge router behind it directly:

```python
from xconn import Client, DirectConfig, TransportConfig

client = Client(config=TransportConfig(direct=DirectConfig()))
```

Calls use the hub until a direct connection is ready, and again whenever it is lost. See
[direct edge connections](https://github.com/xconnio/xconn/blob/main/docs/direct-edge-connections.md#python)
for complete programs and settings. The section below opens a WebRTC session without a fallback.

## WebRTC

```python
from xconn import AsyncClient
from xconn.webrtc import WebRTCOptions, connect_async

signaling = await AsyncClient().connect("wss://router/ws", "realm")

try:
    peer = await connect_async(
        signaling,
        "realm",
        WebRTCOptions(
            offer_procedure="offer",
            remote_candidates_topic="to-client",
            local_candidates_topic="to-provider",
        ),
    )

    async with peer.connection as connection:
        try:
            print((await peer.call("echo").arg("hello").send()).args)

            async with await connection.open_channel("files") as channel:
                await channel.write_message(b"file contents")
        finally:
            await peer.close()
finally:
    await signaling.close()
```

`connect` is the blocking equivalent. ICE servers and connection, session-open,
and handshake deadlines are configured through `WebRTCOptions`. Rust handles
trickle ICE, candidate ordering, signaling, and channel framing. A connection can
open additional WAMP sessions and accept remote channels. Closing a WAMP session
leaves its connection and other channels open; close the connection explicitly.
Raw `send`/`receive` preserve text versus binary packets. `write_message` and
`read_message` use the shared chunk framing for larger messages; use the same
framing mode at both ends. Packet channels may be configured as ordered or
unreliable; chunked messages require ordered, reliable channels.

### Limit queued data

`write_message` returns once a message is queued, which can be long before it is sent.
Wait before each message to limit how much of a large transfer is held in memory:

```python
def send_file(channel, path):
    with open(path, "rb") as file:
        while chunk := file.read(16_000):
            channel.wait_drained(256 * 1024, timeout=30)
            channel.write_message(chunk)

    channel.wait_drained(0, timeout=30)
```

With asyncio, the event loop keeps running during each wait:

```python
async def send_file(channel, path):
    with open(path, "rb") as file:
        while chunk := file.read(16_000):
            await channel.wait_drained(256 * 1024, timeout=30)
            await channel.write_message(chunk)

    await channel.wait_drained(0, timeout=30)
```

This queues at most 256 KiB plus one message. `wait_drained(threshold)` returns once at most
`threshold` bytes are queued, immediately if that is already so. It raises `RuntimeError`
if the channel closes first. `buffered_amount()` returns the current number of queued bytes,
and 0 after the connection or the peer closed the channel. Without these waits, sends block
only while 512 KiB or more are queued. `close()` waits at most two seconds for queued data
unless you give it [another timeout](#close-a-channel).

Bytes stay queued until the peer's transport acknowledges them, not until its application
reads them, or until SCTP, the protocol under data channels, abandons them. It abandons packets only
on channels with `max_retransmits` or `max_packet_life_time`, so `wait_drained(0)` can succeed there
even if some packets were lost. A reliable channel closes when its application falls more than 64 packets behind,
so have a slow reader confirm its progress with messages of its own.

### Wait for a channel to close

`wait_closed()` returns when either side closes the channel or its connection is lost, also if
that happened before the call. It does not consume messages:

```python
reason = channel.wait_closed()
print("closed" if reason is None else f"failed: {reason}")
```

Use `await channel.wait_closed()` with asyncio. The reason describes an error on the channel
itself, such as a full receive queue. It is `None` after a normal close, a lost connection or a
local `close()`. A peer that disappears without closing is noticed after about 30 seconds.

Unread packets stay readable after the peer closes. On a channel with `max_retransmits` or
`max_packet_life_time`, several hundred unread packets can hide that the peer closed only that
channel, so keep reading while you wait. A local `close()` ends the wait before it has sent the
queued data. Call `wait_drained(0)` first if another thread or task closes the connection after
`wait_closed()`.

Both waits take a `timeout` in seconds; `None` (the default) or 0 means no limit. An expired
timeout raises `RuntimeError`. Timeouts and asyncio cancellation leave the channel open. Closing the
channel or connection releases waits in other threads and tasks. Ctrl+C does not interrupt a
blocking wait, so pass a `timeout` if your program must react to it.

### Limit received messages

`read_message` accepts messages of up to 16 MiB. Pass `receive_limit`, in bytes, to accept less
from a peer you do not trust:

```python
with connection.open_channel("files", receive_limit=64 * 1024) as channel:
    try:
        print(len(channel.read_message()))
    except RuntimeError as error:
        print(error)  # message exceeds receive limit
```

`accept_channel(receive_limit=...)` does the same for a channel that the peer opened. The limit
counts the whole message, however many packets carry it, and applies from the first message. A
larger message raises `RuntimeError` as soon as the limit is passed, without storing the rest.
The channel stays open and the next `read_message` returns the message after it. Keep reading, as
the skipped packets still count towards the 64 that may be unread.

The limit must be from 1 byte to 16 MiB, the most that `write_message` sends. It does not apply
to `receive`, whose packets are at most 65,535 bytes, and it does not tell the peer what you accept.

### Close a channel

`close()` first sends the queued data, for at most two seconds. Pass a `timeout` in seconds to
wait for more or less time, for example on a slow network:

```python
try:
    channel.close(timeout=30)
except RuntimeError as error:
    print(f"some data may not have been sent: {error}")
```

The channel is closed even if `close` raises or its asyncio task is cancelled. Data still queued
then may or may not arrive. Unlike in the waits above, 0 does not wait at all. `None` waits until
the data is sent or the connection is lost. Closing a closed channel does nothing, and other
channels on the connection stay open.

`close` does not raise if the peer closed the channel first. Call `wait_drained(0)` before it to be
sure that the peer's transport received everything sent on a reliable channel.

### Find the peer's address

`connection.selected_remote_address()` returns the address that the connection currently sends to:

```python
address = connection.selected_remote_address()
print("no route" if address is None else address)
```

The address has no port and can change while the connection is open. Through a TURN relay it can be
the address of the relay instead of the peer. A browser that hides its local address can appear as a
name ending in `.local`. The result is `None` once the connection is known to be lost, about 30
seconds after a peer disappears without closing. Calling it after `connection.close()` raises
`RuntimeError`.

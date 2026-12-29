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
may do. A new realm has the roles `trusted` and `anonymous`, which both allow everything. A
session with any other role is refused every operation. A refused publish raises an error only
if you set its `acknowledge` option. Whatever its role, a local session can set the
`forward_for` call option, which tells the callee whom it calls for, so do not pass on call
options from unverified input either.

Pass a serializer as the fourth argument to replace MessagePack. Connecting to an unknown
realm raises `RuntimeError`. Local sessions do not support `ping()`. Closing one leaves the
others connected, and closing the router disconnects them all and ends their pending calls.

Local sessions have no [queue limits](https://github.com/xconnio/xconn/blob/main/docs/slow-consumers.md).
Messages for a session whose handlers fall behind stay in memory until they catch up, so keep
handlers fast or limit how much you publish.

### Accept clients

Call `listen(address, transport)` to accept clients over TCP. The transport is `websocket`
(the default), `rawsocket` or `yamux`. This server accepts WebSocket and RawSocket clients
until you press Ctrl+C:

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

> **Warning:** Every client can join without credentials and call, register, publish and
> subscribe to anything in the realm. The Python API cannot restrict this yet, and these
> listeners do not use TLS. Listen on a loopback address such as `127.0.0.1`.

`listen` raises `RuntimeError` if it cannot use the address, for example because another
program does. A router can have several listeners. Closing one disconnects its clients and
frees its port, while the others keep serving. With `AsyncRouter`, await `listen()` and
`close()`. If you cancel `listen()`, its port may stay in use briefly, so an immediate retry
on the same port can fail.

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
Rust checks the certificate against the system's certificate authorities.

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

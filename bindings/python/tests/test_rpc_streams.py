import asyncio
import copy
import inspect
import io
import os
import pickle
import threading
import time

import pytest
from test_router import settle
from xconn import (
    ApplicationError,
    AsyncClient,
    AsyncRouter,
    Client,
    ReadStream,
    Result,
    Router,
)
from xconn.webrtc import WebRTCOptions, connect, connect_async

DATA = os.urandom(3_000_000)  # Many frames, and more than any buffer on the way.


@pytest.fixture(params=[(Router, Client), (AsyncRouter, AsyncClient)], ids=["blocking", "asyncio"])
async def router(request):
    router_type, client_type = request.param
    router = router_type()
    await settle(router.add_realm("realm"))
    sessions = []

    async def session(transport="local"):
        if transport == "local":
            opened = router.connect("realm", str(len(sessions)), "trusted")
        else:
            listener = await settle(router.listen("127.0.0.1:0", transport))
            scheme = {"quic": "quic", "websocket": "ws"}[transport]
            opened = client_type().connect(f"{scheme}://{listener.address}", "realm")
        sessions.append(await settle(opened))
        return sessions[-1]

    yield session
    for opened in sessions:
        await settle(opened.close())
    await settle(router.close())


def is_async(session):
    return inspect.iscoroutinefunction(session.close)


def handler(session, function):
    """Turn a coroutine function into a handler for either API."""
    if is_async(session):
        return function

    def blocking(invocation):
        return asyncio.run(function(invocation))

    return blocking


async def read_all(stream):
    data = bytearray()
    while chunk := await settle(stream.read()):
        data += chunk
    return bytes(data)


async def until(condition):
    deadline = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)


@pytest.mark.parametrize("transport", ["local", "quic"])
async def test_uploads_and_downloads(router, transport):
    service, caller = await router(transport), await router(transport)

    async def upload(invocation):
        stream = await settle(invocation.arg_stream(1))
        received = await read_all(stream)
        await settle(stream.close())
        return Result([invocation.args[0], received == DATA])

    source = io.BytesIO(DATA)
    await settle(service.register("upload", handler(service, upload)).send())
    result = await settle(caller.call("upload").arg("name").arg(ReadStream(source)).send())
    assert result.args == ["name", True]
    await until(lambda: source.closed)

    download = io.BytesIO(DATA)

    async def handle_download(_):
        return Result(["name", ReadStream(download)])

    await settle(service.register("download", handler(service, handle_download)).send())
    result = await settle(caller.call("download").send())
    assert result.args[0] == "name"
    stream = await settle(result.arg_stream(1))
    # The transfer outlives the call, and waits for a slow reader. QUIC buffers more than this file.
    first = await settle(stream.read(10))
    assert len(first) == 10
    await asyncio.sleep(0.05)
    assert transport == "quic" or download.tell() < len(DATA)
    assert first + await read_all(stream) == DATA
    await settle(stream.close())
    await until(lambda: download.closed)
    with pytest.raises(RuntimeError, match="already opened"):
        await settle(result.arg_stream(1))
    with pytest.raises(RuntimeError, match="closed"):
        await settle(stream.read())


async def test_two_way_streams(router):
    service, caller = await router("quic"), await router("quic")

    async def echo(invocation):
        stream = await settle(invocation.arg_stream(0))
        while data := await settle(stream.read()):
            await settle(stream.write(data))
        await settle(stream.write_eof())
        await settle(stream.close())
        return Result(["done"])

    await settle(service.register("echo", handler(service, echo)).send())
    reference, stream = await settle(caller.offer_stream())
    request = caller.call("echo").arg(reference)
    reply = asyncio.ensure_future(request.send() if is_async(caller) else asyncio.to_thread(request.send))
    await asyncio.sleep(0.05)  # A blocking read below would keep the call from starting.
    for message in (b"first", b"", b"second"):
        await settle(stream.write(message))
        if message:
            assert await settle(stream.read()) == message
    await settle(stream.write_eof())
    assert await settle(stream.read()) == b""
    assert (await asyncio.wait_for(reply, 5)).args == ["done"]
    await settle(stream.close())
    await settle(stream.close())


async def test_a_source_is_sent_once_and_closed_if_the_call_fails(router):
    caller = await router()
    source = io.BytesIO(DATA)
    stream = ReadStream(source)
    with pytest.raises(ApplicationError, match="wamp.error.no_such_procedure"):
        await settle(caller.call("missing").arg(stream).send())
    await until(lambda: source.closed)
    other = io.BytesIO(DATA)
    with pytest.raises(ValueError, match="already been sent"):
        await settle(caller.call("missing").arg(ReadStream(other)).arg(stream).send())
    assert other.closed

    for invalid in (None, b"bytes", io.StringIO("text")):
        with pytest.raises(TypeError, match="readable binary object"):
            ReadStream(invalid)


async def test_a_source_that_fails_is_reported(router):
    service, caller = await router(), await router()

    class Failing(io.BytesIO):
        def read(self, size=-1):
            data = super().read(size)
            if not data:
                raise OSError("disk failed")
            return data

    async def upload(invocation):
        return Result([len(await read_all(await settle(invocation.arg_stream(0))))])

    await settle(service.register("upload", handler(service, upload)).send())
    source = Failing(b"partial")
    with pytest.raises(OSError, match="disk failed"):
        await settle(caller.call("upload").arg(ReadStream(source)).send())
    await until(lambda: source.closed)


async def test_a_failed_source_is_reported_even_if_the_handler_refuses_the_data(router):
    service, caller = await router(), await router()

    class Failing(io.BytesIO):
        def read(self, size=-1):
            raise OSError("disk failed")

    async def upload(invocation):
        await read_all(await settle(invocation.arg_stream(0)))
        raise ApplicationError("app.incomplete")

    await settle(service.register("upload", handler(service, upload)).send())
    with pytest.raises(OSError, match="disk failed") as failure:
        await settle(caller.call("upload").arg(ReadStream(Failing())).send())
    assert failure.value.__cause__.uri == "app.incomplete"
    with pytest.raises(ApplicationError, match="app.incomplete"):
        await settle(caller.call("upload").arg(ReadStream(io.BytesIO(b"data"))).send())


async def test_sources_that_cannot_be_sent_are_closed(router):
    session = await router()
    source = io.BytesIO(DATA)

    def operations():
        yield lambda: session.call("app").kwarg("file", ReadStream(source)).send()
        yield lambda: session.call("app").arg([ReadStream(source)]).send()
        yield lambda: session.call("app").arg(ReadStream(source)).stream()
        yield lambda: session.call("app").kwarg("file", ReadStream(source)).stream()
        yield lambda: session.publish("app").arg(ReadStream(source)).send()

    for operation in operations():
        source = io.BytesIO(DATA)
        with pytest.raises(TypeError):
            await settle(operation())
        assert source.closed


async def test_a_negative_read_size_is_refused(router):
    _, stream = await settle((await router()).offer_stream())
    with pytest.raises(ValueError, match="must not be negative"):
        await settle(stream.read(-1))
    await settle(stream.close())


@pytest.mark.parametrize("data", [None, "text"])
async def test_a_source_that_does_not_return_bytes_is_reported(router, data):
    service, caller = await router(), await router()

    class Source(io.BytesIO):
        def read(self, size=-1):
            return data

    async def upload(invocation):
        return Result([len(await read_all(await settle(invocation.arg_stream(0))))])

    await settle(service.register("upload", handler(service, upload)).send())
    source = Source()
    with pytest.raises(TypeError, match="bytes-like"):
        await settle(caller.call("upload").arg(ReadStream(source)).send())
    await until(lambda: source.closed)


async def test_dropped_streams_do_not_use_up_the_connection(router):
    service, caller = await router("quic"), await router("quic")

    async def echo(invocation):
        data = await read_all(await settle(invocation.arg_stream(0)))
        return Result([ReadStream(io.BytesIO(data))])

    await settle(service.register("echo", handler(service, echo)).send())
    for _ in range(150):  # QUIC allows about 100 open streams.
        request = caller.call("echo").arg(ReadStream(io.BytesIO(b"data")))
        result = await asyncio.wait_for(request.send() if is_async(caller) else asyncio.to_thread(request.send), 5)
        assert await read_all(await settle(result.arg_stream(0))) == b"data"


async def test_results_with_unsupported_values_are_refused(router):
    service, caller = await router(), await router()
    source = io.BytesIO(DATA)

    async def download(invocation):
        return Result([ReadStream(source), object()]) if invocation.args else Result(kwargs={"a": ReadStream(source)})

    await settle(service.register("download", handler(service, download)).send())
    for args in ([], [1]):
        request = caller.call("download").args(*args)
        with pytest.raises(ApplicationError, match="runtime_error"):
            await asyncio.wait_for(request.send() if is_async(caller) else asyncio.to_thread(request.send), 5)
    await until(lambda: source.closed)


async def test_results_can_be_copied_and_pickled(router):
    session = await router()

    async def echo(invocation):
        return Result(invocation.args)

    await settle(session.register("echo", handler(session, echo)).send())
    result = await settle(session.call("echo").arg("text").send())
    assert copy.deepcopy(result) == pickle.loads(pickle.dumps(result)) == result


async def test_many_transfers_leave_the_thread_pool_free():
    """Offers wait for a free stream without occupying asyncio's worker threads."""
    async with AsyncRouter() as router:
        await router.add_realm("realm")
        listener = await router.listen("127.0.0.1:0", "quic")
        sessions = [await AsyncClient().connect(f"quic://{listener.address}", "realm") for _ in range(2)]
        service, caller = sessions
        sources = []

        async def download(_):
            sources.append(io.BytesIO(b"data"))
            return Result([ReadStream(sources[-1])])

        await service.register("download", download).send()
        calls = [asyncio.create_task(caller.call("download").send()) for _ in range(150)]
        await asyncio.sleep(0.3)
        assert await asyncio.wait_for(asyncio.to_thread(int), 2) == 0
        for session in sessions:
            await session.close()
        await asyncio.gather(*calls, return_exceptions=True)
        await until(lambda: all(source.closed for source in sources))


async def test_transports_and_references_without_streams_are_refused(router):
    service, caller = await router("websocket"), await router("websocket")

    async def download(_):
        return Result([ReadStream(sources[1])])

    sources = [io.BytesIO(DATA), io.BytesIO(DATA)]
    await settle(service.register("download", handler(service, download)).send())
    with pytest.raises(RuntimeError, match="does not support RPC streams"):
        await settle(caller.call("download").arg(ReadStream(sources[0])).send())
    with pytest.raises(ApplicationError, match="does not support RPC streams"):
        await settle(caller.call("download").send())
    with pytest.raises(RuntimeError, match="does not support RPC streams"):
        await settle(caller.offer_stream())
    assert all(source.closed for source in sources)

    local = await router()

    async def echo(invocation):
        return Result(invocation.args)

    await settle(local.register("echo", handler(local, echo)).send())
    result = await settle(local.call("echo").arg("text").send())
    with pytest.raises(RuntimeError, match="not a stream"):
        await settle(result.arg_stream(0))
    with pytest.raises(ValueError, match="Missing positional argument 1"):
        await settle(result.arg_stream(1))
    with pytest.raises(RuntimeError, match="no stream transport"):
        Result([1]).arg_stream(0)


@pytest.mark.parametrize("transport", ["local", "quic"])
@pytest.mark.parametrize("end", ["close", "session"])
async def test_closing_releases_pending_reads_and_writes(router, transport, end):
    service, caller = await router(transport), await router(transport)
    opened = asyncio.Queue()
    loop = asyncio.get_running_loop()

    async def hold(invocation):
        loop.call_soon_threadsafe(opened.put_nowait, await settle(invocation.arg_stream(0)))
        return Result()

    await settle(service.register("hold", handler(service, hold)).send())

    async def pending(function):
        try:
            data = await function() if is_async(caller) else await asyncio.to_thread(function)
        except RuntimeError:
            return
        # In process, the router ends the stream itself when a session leaves.
        assert (transport, end, data) == ("local", "session", b"")

    references = [await settle(caller.offer_stream()) for _ in range(2)]
    (_, reading), (_, writing) = references

    def fill():
        while True:
            writing.write(DATA)

    async def fill_async():
        while True:
            await writing.write(DATA)

    waits = [
        asyncio.create_task(pending(reading.read)),
        asyncio.create_task(pending(fill_async if is_async(caller) else fill)),
    ]
    await asyncio.sleep(0.1)
    assert not any(wait.done() for wait in waits)
    if end == "session":
        await settle(caller.close())
    else:
        await settle(reading.close())
        await settle(writing.close())
    await asyncio.wait_for(asyncio.gather(*waits), 5)


async def test_cancelling_a_call_stops_its_source():
    """The source is closed, and the handler's pending read ends."""
    async with AsyncRouter() as router:
        await router.add_realm("realm")
        service = await router.connect("realm", "service", "trusted")
        caller = await router.connect("realm", "caller", "trusted")
        started = asyncio.Event()

        async def upload(invocation):
            async with await invocation.arg_stream(0) as stream:
                await stream.read()
                started.set()
                await asyncio.Event().wait()

        await service.register("upload", upload).send()
        source = io.BytesIO(DATA)
        call = asyncio.create_task(caller.call("upload").arg(ReadStream(source)).send())
        await asyncio.wait_for(started.wait(), 5)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        await until(lambda: source.closed)


async def test_a_slow_source_does_not_block_the_event_loop():
    async with AsyncRouter() as router:
        await router.add_realm("realm")
        session = await router.connect("realm", "session", "trusted")
        release = threading.Event()

        class Slow(io.BytesIO):
            def read(self, size=-1):
                release.wait(5)
                return super().read(size)

        async def upload(invocation):
            async with await invocation.arg_stream(0) as stream:
                return Result([await stream.read()])

        await session.register("upload", upload).send()
        call = asyncio.create_task(session.call("upload").arg(ReadStream(Slow(b"data"))).send())
        await asyncio.sleep(0.05)
        assert not call.done()
        release.set()
        assert (await asyncio.wait_for(call, 5)).args == [b"data"]


async def test_a_source_that_fails_to_close_hides_neither_the_error_nor_other_sources(router, caplog):
    session, closed = await router("websocket"), []

    class Failing:
        def read(self, size):
            return b""

        def close(self):
            closed.append(self)
            raise OSError("close failed")

    def operations(*streams):
        yield RuntimeError, "does not support RPC streams", session.call("app").args(*streams)
        yield TypeError, "unsupported|expected", session.call("app").kwarg("files", list(streams))
        yield TypeError, "unsupported|expected", session.publish("app").args(*streams)

    for index in range(3):
        sources = [Failing(), Failing()]
        error, message, request = list(operations(*map(ReadStream, sources)))[index]
        with pytest.raises(error, match=message):
            await settle(request.send())
        assert closed == sources
        closed.clear()
    assert caplog.text.count("OSError: close failed") == 6


@pytest.mark.parametrize("path", ["offer", "call", "stream", "publish", "result offer", "result"])
async def test_closing_an_unsent_source_does_not_block_the_event_loop(path):
    closing, release, closed = threading.Event(), threading.Event(), []

    class Slow(io.BytesIO):
        def close(self):
            closing.set()
            closed.append(release.wait(2))  # False if the event loop is blocked meanwhile.

    async with AsyncRouter() as router:
        await router.add_realm("realm")
        listener = await router.listen("127.0.0.1:0", "websocket")  # Cannot carry streams.
        async with await AsyncClient().connect(f"ws://{listener.address}", "realm") as session:
            source = ReadStream(Slow(DATA))

            async def download(_):
                return Result([source]) if path == "result offer" else Result(kwargs={"file": source})

            await session.register("download", download).send()
            operation = {
                "offer": lambda: session.call("app").arg(source).send(),
                "call": lambda: session.call("app").kwarg("file", source).send(),
                "stream": lambda: session.call("app").arg(source).stream(),
                "publish": lambda: session.publish("app").arg(source).send(),
            }.get(path, lambda: session.call("download").send())
            running = asyncio.ensure_future(operation())
            await until(closing.is_set)
            release.set()
            with pytest.raises((TypeError, RuntimeError, ApplicationError)):
                await asyncio.wait_for(running, 5)
    assert closed == [True]


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_streams_over_webrtc_and_webtransport(transport_peer, asynchronous):
    options = WebRTCOptions("offer", "to-client", "to-provider")
    client = (AsyncClient if asynchronous else Client)()
    signaling = await settle(client.connect(transport_peer["ws"], "realm"))
    peer = await settle((connect_async if asynchronous else connect)(signaling, "realm", options))
    webtransport = await settle(client.connect(transport_peer["webtransport"], "realm"))
    try:
        for session in (peer, webtransport):
            result = await settle(session.call("rpc.stream").send())
            stream = await settle(result.arg_stream(1))
            for data in (b"\x00\xff", DATA[:200_000]):
                await settle(stream.write(data))
                received = b""
                while len(received) < len(data):
                    received += await settle(stream.read())
                assert received == data
            await settle(stream.write_eof())
            assert await read_all(stream) == b""
            await settle(stream.close())
    finally:
        await settle(webtransport.close())
        await settle(peer.close())
        await settle(peer.connection.close())
        await settle(signaling.close())

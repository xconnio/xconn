import asyncio
import inspect
import io
import os
import threading
import time
from datetime import timedelta

import pytest
from test_router import settle
from xconn import (
    AnonymousAuthenticator,
    ApplicationError,
    AsyncClient,
    Client,
    ConnectionPath,
    DirectConfig,
    JSONSerializer,
    ReadStream,
    Result,
    TicketAuthenticator,
    TransportConfig,
)
from xconn import _bridge as bridge

DATA = os.urandom(300_000)


@pytest.fixture(params=[Client, AsyncClient], ids=["blocking", "asyncio"])
async def connect(request, transport_peer):
    """Connect to the peer. Its "edge" realm answers app.path on the hub and on the edge router."""
    sessions = []
    addresses = {**transport_peer, "quic_url": f"quic://{transport_peer['quic']}"}

    async def connect(realm="edge", transport="ws", client=None, **direct):
        config = TransportConfig(direct=DirectConfig(**{"ice_servers": [], "retry_interval": 0.05, **direct}))
        session = await settle(request.param(config=config, **(client or {})).connect(addresses[transport], realm))
        sessions.append(session)
        return session

    yield connect
    for session in sessions:
        await settle(session.close())


async def until(condition):
    deadline = time.monotonic() + 15
    while not condition():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.005)


async def on_path(session, path):
    await until(lambda: session.path == path)


async def call(session, procedure, *args):
    return (await settle(session.call(procedure).args(*args).send())).args


async def end_direct_session(session):
    """End the direct session as the edge router does when it stops."""
    handle = session._path_for("app.path")
    assert handle != session._handle
    await bridge.execute_async("leave", handle=handle)


async def test_calls_start_on_the_hub_and_move_to_the_direct_path(connect):
    session = await connect()
    assert await call(session, "app.path") in (["routed"], ["direct"])
    await on_path(session, ConnectionPath.DIRECT)
    assert session.direct_error is None
    assert await call(session, "app.path") == ["direct"]
    stream = await settle(session.call("app.path").stream())
    assert (await settle(stream.receive())).args == ["direct"]
    for procedure in ("wamp.session.get", "io.xconn.peer.edge.offer", "io.xconn.probe"):
        assert session._path_for(procedure) == session._handle

    await settle(session.close())
    assert session.path == ConnectionPath.CLOSED
    with pytest.raises(RuntimeError):
        await call(session, "app.path")


async def test_probes_events_and_registrations_stay_on_the_hub(connect):
    session = await connect()
    await on_path(session, "direct")
    assert await settle(session.probe("app.path").callees().send())
    assert session._path_for("io.xconn.history") == session._handle
    events = asyncio.Queue()
    loop = asyncio.get_running_loop()
    await settle(
        session.subscribe("app.topic", lambda event: loop.call_soon_threadsafe(events.put_nowait, event.args)).send()
    )
    await settle(session.publish("app.topic").arg("hello").option("exclude_me", False).send())
    assert await asyncio.wait_for(events.get(), 5) == ["hello"]
    await settle(session.register("app.mine", lambda _: None).send())
    # It is registered on the hub, and calls to it now go to the edge router.
    assert await settle(session.probe("app.mine").callees().send())
    with pytest.raises(ApplicationError, match="no_such_procedure"):
        await call(session, "app.mine")


async def test_a_lost_direct_path_fails_its_calls_and_is_restored(connect):
    session = await connect(retry_interval=1)
    await on_path(session, "direct")
    reference, stream = await settle(session.offer_stream("rpc.upload"))
    request = session.call("rpc.upload").arg(None).arg(reference)
    pending = asyncio.ensure_future(
        request.send() if inspect.iscoroutinefunction(session.close) else asyncio.to_thread(request.send)
    )
    await asyncio.sleep(0.05)  # A blocking read below would keep the call from starting.
    await settle(stream.write(b"echo"))
    assert await settle(stream.read()) == b"echo"

    await end_direct_session(session)
    # The hub has no rpc.upload: a replayed call would fail with no_such_procedure.
    with pytest.raises((RuntimeError, ApplicationError)) as failure:
        await asyncio.wait_for(pending, 5)
    assert "no_such_procedure" not in str(failure.value)
    await settle(stream.close())
    await on_path(session, "routed")
    assert await call(session, "app.path") == ["routed"]
    await on_path(session, "direct")
    assert await call(session, "app.path") == ["direct"]


async def test_streams_use_the_path_of_their_call(connect):
    session = await connect()  # The hub connection is a WebSocket, which has no streams.
    await on_path(session, "direct")
    source = io.BytesIO(DATA)

    async def upload():
        # The peer sends everything back, so the call ends once the file is sent.
        await call(session, "rpc.upload", None, ReadStream(source))

    await asyncio.wait_for(upload(), 10)
    await until(lambda: source.closed)
    with pytest.raises(RuntimeError, match="does not support RPC streams"):
        await settle(session.offer_stream())


async def test_unavailable_direct_connections_leave_the_session_routed(connect):
    # Nothing accepts direct connections in this realm.
    session = await connect("realm")
    await until(lambda: session.direct_error)
    assert "no_such_procedure" in session.direct_error
    assert session.path == ConnectionPath.ROUTED
    assert await call(session, "echo", "hello") == ["hello"]
    assert (await settle(session.close())) is None
    assert session.path == ConnectionPath.CLOSED

    for setting in (
        {"ice_servers": [{"urls": 42}]},
        {"ice_servers": [object()]},
        {"connect_timeout": timedelta(1)},
        {"connect_timeout": 10**30},
        {"serializer": object()},
        {"authenticator": object()},
    ):
        invalid = await connect(**setting)
        assert invalid.direct_error
        assert invalid.path == ConnectionPath.ROUTED
        assert await call(invalid, "app.path") == ["routed"]

    slow = await connect(connect_timeout=0.001)
    await until(lambda: slow.direct_error == "direct connection timed out")


async def test_the_direct_connection_authenticates_independently(connect):
    session = await connect(authenticator=TicketAuthenticator("user", "secret"))
    await until(lambda: session.direct_error)
    assert session.path == ConnectionPath.ROUTED
    assert await call(session, "app.path") == ["routed"]


async def test_busy_callbacks_do_not_hold_up_closing(connect):
    release, started = threading.Event(), threading.Event()

    class Slow(JSONSerializer):
        def serialize(self, message):
            started.set()
            release.wait(20)
            return super().serialize(message)

    # Authenticators run on the same thread as this serializer.
    session = await connect(serializer=Slow())
    await until(started.is_set)
    begin = time.monotonic()
    await settle(session.close())
    assert time.monotonic() - begin < 3
    release.set()


async def test_references_work_only_on_the_session_that_offered_them(connect):
    first, second = await connect(), await connect()
    for session in (first, second):
        await on_path(session, "direct")
    foreign, _ = await settle(first.offer_stream("rpc.upload"))
    own, _ = await settle(second.offer_stream("rpc.upload"))
    for references in ([foreign], [own, foreign]):
        source = io.BytesIO(DATA)
        with pytest.raises(ValueError, match="another session"):
            await call(second, "rpc.upload", None, *references, ReadStream(source))
        assert source.closed


async def test_references_from_different_paths_are_refused(connect):
    session = await connect(transport="quic_url")
    routed, _ = await settle(session.offer_stream())
    await on_path(session, "direct")
    direct, _ = await settle(session.offer_stream("rpc.upload"))
    with pytest.raises(ValueError, match="different paths"):
        await call(session, "rpc.upload", None, routed, direct)

    # A result returns to the hub, whichever path new calls use.
    results = [Result([direct]), Result([[direct]]), Result(kwargs={"stream": direct})]
    await settle(session.register("app.offer", lambda invocation: results[invocation.args[0]]).send())
    other = await connect(transport="quic_url", connect_timeout=0.001)
    for index in range(len(results)):
        with pytest.raises(ApplicationError, match="runtime_error") as failure:
            await call(other, "app.offer", index)
        assert "direct call" in failure.value.args[0]


async def test_calls_follow_a_reference_anywhere_in_their_arguments(connect):
    session = await connect(transport="quic_url")
    await on_path(session, "direct")
    for arguments in (
        lambda reference: ([reference], {}),
        lambda reference: ([], {"stream": reference}),
        lambda reference: ([{"streams": [reference]}], {}),
        lambda reference: ([], {"options": {"stream": (reference,)}}),
    ):
        for streaming in (False, True):
            routed, stream = await settle(session.offer_stream())
            args, kwargs = arguments(routed)
            request = session.call("app.path").args(*args).kwargs(**kwargs)
            if streaming:
                result = await settle((await settle(request.stream())).receive())
            else:
                result = await settle(request.send())
            assert result.args == ["routed"]
            await settle(stream.close())
    assert await call(session, "app.path") == ["direct"]


async def test_a_source_is_closed_if_the_session_has_ended(connect):
    session = await connect()
    await settle(session.close())
    source = io.BytesIO(DATA)
    with pytest.raises(RuntimeError):
        await call(session, "rpc.upload", None, ReadStream(source))
    assert source.closed


async def test_custom_serializers_serve_every_attempt(connect):
    class Custom(JSONSerializer):
        pass

    for options in ({"serializer": Custom()}, {"client": {"serializer": Custom()}}):
        session = await connect(**options)
        await on_path(session, "direct")
        assert await call(session, "app.path") == ["direct"]
        await end_direct_session(session)
        await until(lambda session=session: session._path_for("") == session._handle)
        await on_path(session, "direct")
        assert await call(session, "app.path") == ["direct"]


@pytest.mark.parametrize("client", [Client, AsyncClient])
async def test_routed_only_sessions_do_not_search_for_references(transport_peer, client, monkeypatch):
    """The search takes noticeable time for large values."""

    def search(*_):
        raise AssertionError("searched for stream references")

    monkeypatch.setattr("xconn.direct._references", search)
    session = await settle(client().connect(transport_peer["ws"], "edge"))
    await settle(session.register("app.echo", lambda invocation: Result(invocation.args)).send())
    assert await call(session, "app.echo", [1]) == [[1]]
    stream = await settle(session.call("app.echo").arg([1]).stream())
    assert (await settle(stream.receive())).args == [[1]]
    await settle(session.close())


async def test_sessions_are_routed_only_by_default(transport_peer):
    with Client().connect(transport_peer["ws"], "edge") as session:
        assert session.path == ConnectionPath.ROUTED
        assert session.direct_error is None
        assert session.call("app.path").send().args == ["routed"]
    assert session.path == ConnectionPath.CLOSED


async def test_calls_continue_on_the_direct_path_without_the_hub(connect):
    session = await connect()
    await on_path(session, "direct")
    await bridge.execute_async("leave", handle=session._handle)
    with pytest.raises(RuntimeError):
        await settle(session.publish("app.topic").option("acknowledge", True).send())
    assert session.path == ConnectionPath.DIRECT
    assert await call(session, "app.path") == ["direct"]

    await end_direct_session(session)
    await on_path(session, "closed")
    with pytest.raises(RuntimeError):
        await call(session, "app.path")


@pytest.mark.parametrize("client", [Client, AsyncClient])
async def test_losing_both_connections_ends_the_session(disposable_peer, client):
    config = TransportConfig(direct=DirectConfig(authenticator=AnonymousAuthenticator(""), ice_servers=[]))
    lost = asyncio.Event()
    loop = asyncio.get_running_loop()
    session = await settle(
        client(config=config).connect(
            disposable_peer["ws"], "edge", disconnect_callback=lambda: loop.call_soon_threadsafe(lost.set)
        )
    )
    await on_path(session, "direct")
    disposable_peer["process"].stdin.close()
    await asyncio.wait_for(lost.wait(), 15)
    assert session.path == ConnectionPath.CLOSED
    # Applications that reconnect may never close the lost session.
    await until(lambda: not session._direct._callbacks.worker.is_alive())
    await settle(session.close())

"""Embedded router lifecycle and realm management."""

import asyncio
import inspect
import queue
import threading

import pytest
from xconn import ApplicationError, AsyncRouter, AsyncSession, Result, Router, Session
from xconn import _bridge as bridge
from xconn import async_client as async_client_module
from xconn import client as client_module
from xconn.serializers import JSONSerializer
from xconn.types import TransportConfig


async def settle(value):
    return await value if inspect.isawaitable(value) else value


async def receive(messages):
    return await asyncio.to_thread(messages.get, timeout=5)


@pytest.fixture(params=[Router, AsyncRouter])
def router_type(request):
    return request.param


async def test_realms_and_aliases(router_type):
    router = router_type()
    try:
        assert await settle(router.has_realm("realm1")) is False
        await settle(router.add_realm("realm1"))
        await settle(router.add_alias("realm1", "alias"))
        assert await settle(router.has_realm("realm1")) is True
        assert await settle(router.has_realm("alias")) is True

        for add in (lambda: router.add_realm("realm1"), lambda: router.add_alias("realm1", "alias")):
            with pytest.raises(RuntimeError, match="realm already exists"):
                await settle(add())

        # An alias outlives the name it was created from.
        await settle(router.remove_realm("realm1"))
        assert await settle(router.has_realm("realm1")) is False
        assert await settle(router.has_realm("alias")) is True

        for unknown in (lambda: router.remove_realm("realm1"), lambda: router.add_alias("realm1", "other")):
            with pytest.raises(RuntimeError, match="no such realm"):
                await settle(unknown())
    finally:
        await settle(router.close())


async def test_routers_are_isolated(router_type):
    first, second = router_type(), router_type()
    try:
        await settle(first.add_realm("realm1"))
        assert await settle(second.has_realm("realm1")) is False
        await settle(second.add_realm("realm1"))
        await settle(first.close())
        assert await settle(second.has_realm("realm1")) is True
    finally:
        await settle(first.close())
        await settle(second.close())


async def test_close_releases_router_and_rejects_operations(router_type):
    for _ in range(50):
        router = router_type()
        handle = router._handle
        await settle(router.add_realm("realm1"))
        await settle(router.close())
        await settle(router.close())

        with pytest.raises(RuntimeError, match="closed or invalid resource"):
            bridge.execute("realm_has", handle=handle, realm="realm1")

    for operation in (
        lambda: router.add_realm("realm2"),
        lambda: router.has_realm("realm1"),
        lambda: router.remove_realm("realm1"),
        lambda: router.add_alias("realm1", "alias"),
    ):
        with pytest.raises(RuntimeError, match="closed"):
            await settle(operation())


async def test_context_managers():
    with Router() as router:
        router.add_realm("realm1")
    with pytest.raises(RuntimeError, match="closed"):
        router.has_realm("realm1")

    async with AsyncRouter() as router:
        await router.add_realm("realm1")
    with pytest.raises(RuntimeError, match="closed"):
        await router.has_realm("realm1")


@pytest.mark.parametrize("option", [None, "meta", "disclose_caller", "disclose_publisher"])
async def test_realm_options(router_type, option):
    router = router_type()
    try:
        await settle(router.add_realm("realm1", **({option: True} if option else {})))
        await check_realm_options(router, option)
    finally:
        await settle(router.close())


async def check_realm_options(router, option):
    details, joins = queue.Queue(), queue.Queue()
    first = await settle(router.connect("realm1", "first", "trusted"))
    await settle(first.subscribe("wamp.session.on_join", joins.put).send())
    await settle(first.subscribe("events", lambda event: details.put(event.details)).send())
    await settle(first.register("echo", lambda inv: details.put(inv.details)).send())

    second = await settle(router.connect("realm1", "second", "trusted"))
    await settle(second.call("echo").send())
    assert (await receive(details)).get("caller") == (
        second.details.session_id if option == "disclose_caller" else None
    )
    await settle(second.publish("events").option("acknowledge", True).send())
    assert (await receive(details)).get("publisher") == (
        second.details.session_id if option == "disclose_publisher" else None
    )

    if option == "meta":
        await receive(joins)
    else:
        assert joins.empty()

    for session in (first, second):
        await settle(session.close())


async def test_local_sessions_exchange_calls_and_events(router_type):
    class RecordingSerializer(JSONSerializer):
        messages = 0

        def serialize(self, message):
            self.messages += 1
            return super().serialize(message)

    serializer = RecordingSerializer()
    events = queue.Queue()
    router = router_type()
    try:
        await settle(router.add_realm("realm1", disclose_caller=True, disclose_publisher=True))
        backend = await settle(router.connect("realm1", "backend", "trusted"))
        client = await settle(router.connect("realm1", "alice", "anonymous", serializer))
        assert isinstance(client, AsyncSession if router_type is AsyncRouter else Session)
        assert (client.details.authid, client.details.authrole) == ("alice", "anonymous")
        assert client.details.realm == "realm1"

        def identify(invocation):
            return Result([invocation.details["caller_authid"], invocation.details["caller_authrole"]])

        await settle(backend.register("identify", identify).send())
        await settle(backend.subscribe("events", events.put).send())
        assert (await settle(client.call("identify").send())).args == ["alice", "anonymous"]
        await settle(client.publish("events").arg("hello").send())
        event = await receive(events)
        assert (event.args, event.details["publisher_authid"]) == (["hello"], "alice")
        assert serializer.messages

        # Closing one session leaves the other usable.
        await settle(client.close())
        assert (await settle(backend.call("identify").send())).args == ["backend", "trusted"]
        await settle(backend.close())
    finally:
        await settle(router.close())


async def test_local_sessions_are_limited_to_their_realm_and_role(router_type):
    router = router_type()
    try:
        for realm in ("realm1", "realm2"):
            await settle(router.add_realm(realm))
        await settle(router.add_alias("realm1", "alias"))
        backend = await settle(router.connect("realm1", "backend", "trusted"))
        await settle(backend.register("echo", lambda inv: Result(inv.args)).send())
        events = queue.Queue()
        await settle(backend.subscribe("events", events.put).send())
        for realm in ("realm2", "alias"):
            session = await settle(router.connect(realm, "publisher", "trusted"))
            await settle(session.publish("events").arg(realm).option("acknowledge", True).send())
            await settle(session.close())
        assert (await receive(events)).args == ["alias"]

        for realm, role, error in (
            ("realm2", "trusted", "wamp.error.no_such_procedure"),
            ("realm1", "unknown", "wamp.error.not_authorized"),
        ):
            session = await settle(router.connect(realm, "other", role))
            with pytest.raises(ApplicationError, match=error):
                await settle(session.call("echo").send())
            await settle(session.close())
        with pytest.raises(RuntimeError, match="no such realm"):
            await settle(router.connect("unknown", "other", "trusted"))
        await settle(backend.close())
    finally:
        await settle(router.close())


@pytest.mark.parametrize(
    "end, error",
    [(lambda router: router.close(), "closed"), (lambda router: router.remove_realm("realm1"), "no such realm")],
    ids=["close", "remove_realm"],
)
async def test_closing_the_router_or_realm_releases_pending_calls(router_type, end, error):
    started, release = threading.Event(), threading.Event()
    router = router_type()
    try:
        await settle(router.add_realm("realm1"))
        backend = await settle(router.connect("realm1", "backend", "trusted"))
        client = await settle(router.connect("realm1", "client", "trusted"))

        def wait(_):
            started.set()
            release.wait(10)

        await settle(backend.register("wait", wait).send())
        send = client.call("wait").send
        pending = asyncio.create_task(send() if router_type is AsyncRouter else asyncio.to_thread(send))
        assert await asyncio.to_thread(started.wait, 5)
        await settle(end(router))
        with pytest.raises((ApplicationError, RuntimeError)):
            await asyncio.wait_for(pending, 5)
        with pytest.raises((ApplicationError, RuntimeError)):
            await settle(client.call("wait").send())
        with pytest.raises(RuntimeError, match=error):
            await settle(router.connect("realm1", "client", "trusted"))
    finally:
        release.set()
        await settle(router.close())


async def test_cancelled_connect_leaves_no_session():
    async with AsyncRouter() as router:
        await router.add_realm("realm1", meta=True)
        async with await router.connect("realm1", "observer", "trusted") as observer:
            cancelled = 0
            for attempt in range(100):
                connecting = asyncio.create_task(router.connect("realm1", "client", "trusted"))
                await asyncio.sleep(attempt % 10 * 0.00002)
                connecting.cancel()
                try:
                    await (await connecting).close()
                except asyncio.CancelledError:
                    cancelled += 1
            assert cancelled

            async def only_observer_left():
                while (await observer.call("wamp.session.count")).args != [1]:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(only_observer_left(), 5)


async def test_local_sessions_are_not_pinged(router_type, monkeypatch):
    for module in (client_module, async_client_module):
        monkeypatch.setattr(module, "TransportConfig", lambda: TransportConfig(ping_interval=0.01))
    router = router_type()
    try:
        await settle(router.add_realm("realm1"))
        session = await settle(router.connect("realm1", "backend", "trusted"))
        await asyncio.sleep(0.2)  # Long enough for many pings, which would close the session.
        await settle(session.register("echo", lambda inv: Result(inv.args)).send())
        await settle(session.close())
    finally:
        await settle(router.close())

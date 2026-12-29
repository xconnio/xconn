"""Embedded router lifecycle and realm management."""

import inspect
import queue

import pytest
from xconn import AsyncRouter, Client, Router
from xconn import _bridge as bridge


async def settle(value):
    return await value if inspect.isawaitable(value) else value


@pytest.fixture(params=[Router, AsyncRouter])
def router_type(request):
    return request.param


def connect(router, realm):
    # There is no public in-memory connection yet, so use the native operation.
    return Client()._connect_native("connect_local", {"handle": router._handle, "realm": realm})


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
        check_realm_options(router, option)
    finally:
        await settle(router.close())


def check_realm_options(router, option):
    details, joins = queue.Queue(), queue.Queue()

    with connect(router, "realm1") as first:
        first.subscribe("wamp.session.on_join", joins.put).send()
        first.subscribe("events", lambda event: details.put(event.details)).send()
        first.register("echo", lambda inv: details.put(inv.details)).send()

        with connect(router, "realm1") as second:
            second.call("echo").send()
            assert details.get(timeout=5).get("caller") == (
                second.details.session_id if option == "disclose_caller" else None
            )
            second.publish("events").option("acknowledge", True).send()
            assert details.get(timeout=5).get("publisher") == (
                second.details.session_id if option == "disclose_publisher" else None
            )

        if option == "meta":
            joins.get(timeout=5)
        else:
            assert joins.empty()

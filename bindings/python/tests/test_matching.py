import asyncio
import queue

import pytest
from test_router import settle
from xconn import ApplicationError, AsyncRouter, Result, Router
from xconn.types import InvokeOptions


@pytest.fixture(params=[Router, AsyncRouter])
async def sessions(request):
    router = request.param()
    await settle(router.add_realm("realm"))
    yield [await settle(router.connect("realm", name, "trusted")) for name in ("session", "other")]
    await settle(router.close())


def returns(session, value):
    def handler(_):
        return Result([value])

    async def async_handler(_):
        return Result([value])

    return async_handler if asyncio.iscoroutinefunction(session.close) else handler


@pytest.mark.parametrize(
    ("uri", "configure", "matching", "others"),
    [
        ("app.lamp", lambda request: request, ["app.lamp"], ["app.lamp.on", "app.lamps", "app"]),
        (
            "app.lamp.",
            lambda request: request.prefix(),
            ["app.lamp.on", "app.lamp.on.now"],
            ["app.lamp", "app.fan.on"],
        ),
        (
            "app..on",
            lambda request: request.wildcard(),
            ["app.lamp.on", "app.fan.on"],
            ["app.lamp.off", "app.on", "app.lamp.on.now"],
        ),
    ],
    ids=["exact", "prefix", "wildcard"],
)
async def test_matching(sessions, uri, configure, matching, others):
    session, other = sessions
    events = queue.Queue()
    await settle(configure(session.register(uri, returns(session, "done"))).send())
    await settle(configure(session.subscribe(uri, events.put)).send())

    for uri in others:
        with pytest.raises(ApplicationError, match="wamp.error.no_such_procedure"):
            await settle(other.call(uri).send())
        await settle(other.publish(uri).arg(uri).acknowledge(True).send())
    for uri in matching:
        assert (await settle(other.call(uri).send())).args == ["done"]
        await settle(other.publish(uri).arg(uri).acknowledge(True).send())
    # Events arrive in order, so the others were not delivered.
    assert [(await asyncio.to_thread(events.get, timeout=5)).args for _ in matching] == [[uri] for uri in matching]


@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        (InvokeOptions.FIRST, ["aaaa"]),
        (InvokeOptions.LAST, ["bbbb"]),
        (InvokeOptions.ROUNDROBIN, ["abab"]),
        ("roundrobin", ["abab"]),
        (InvokeOptions.RANDOM, [f"{n:04b}".replace("0", "a").replace("1", "b") for n in range(16)]),
    ],
)
async def test_invocation_policies_choose_between_sessions(sessions, policy, expected):
    session, other = sessions
    await settle(session.register("work", returns(session, "a")).invoke(policy).send())
    await settle(other.register("work", returns(other, "b")).invoke(policy).send())
    assert "".join([(await settle(session.call("work").send())).args[0] for _ in range(4)]) in expected


async def test_single_allows_one_session(sessions):
    session, other = sessions
    await settle(session.register("work", returns(session, "a")).invoke(InvokeOptions.SINGLE).send())
    with pytest.raises(ApplicationError, match="wamp.error.procedure_already_exists"):
        await settle(other.register("work", returns(other, "b")).invoke(InvokeOptions.SINGLE).send())
    with pytest.raises(ValueError, match="unknown"):
        session.register("work", returns(session, "a")).invoke("unknown")

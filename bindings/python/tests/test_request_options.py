import asyncio
import queue
import time
from decimal import localcontext

import pytest
from test_router import settle
from xconn import ApplicationError, AsyncRouter, Result, Router
from xconn.requests import CallRequest, PublishRequest, RegisterRequest, SubscribeRequest


@pytest.fixture(params=[Router, AsyncRouter])
async def router(request):
    router = request.param()
    await settle(router.add_realm("realm"))
    yield router
    await settle(router.close())


def test_a_call_timeout_is_in_whole_milliseconds():
    # The router takes 0 as no limit, so a shorter limit must not become 0.
    for seconds, milliseconds in ((5, 5000), (0, 0), (1.1, 1100), (0.000001, 1), (0.001001, 2)):
        assert CallRequest("echo").call_timeout(seconds).request_options == {"timeout": milliseconds}
    for seconds in (-1, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="call timeout"):
            CallRequest("echo").call_timeout(seconds)


def test_a_call_timeout_ignores_the_decimal_context():
    with localcontext() as ctx:
        ctx.prec = 4
        assert CallRequest("echo").call_timeout(1.0001).request_options["timeout"] == 1001


def test_publish_helpers_keep_explicit_false_values():
    assert PublishRequest("events").request_options is None
    assert PublishRequest("events").acknowledge(False).exclude_me(False).disclose_me(False).request_options == {
        "acknowledge": False,
        "exclude_me": False,
        "disclose_me": False,
    }


@pytest.mark.parametrize(
    "request_type",
    [
        CallRequest,
        PublishRequest,
        lambda uri: RegisterRequest(uri, print),
        lambda uri: SubscribeRequest(uri, print),
    ],
    ids=["call", "publish", "register", "subscribe"],
)
def test_options_merge_and_the_last_value_of_a_repeated_key_wins(request_type):
    shared = {"a": 1, "b": 1}
    request = request_type("test").option("a", 0).options(**shared).option("b", 2).options(c=False)
    assert request.request_options == {"a": 1, "b": 2, "c": False}
    assert shared == {"a": 1, "b": 1}


def test_helpers_and_options_follow_the_same_rule():
    publish = PublishRequest("test").acknowledge(True).disclose_me(False)
    assert publish.options(exclude_me=True, disclose_me=True).exclude_me(False).request_options == {
        "acknowledge": True,
        "exclude_me": False,
        "disclose_me": True,
    }
    register = RegisterRequest("test", print).prefix().invoke("last").options(match="wildcard")
    assert register.request_options == {"match": "wildcard", "invoke": "last"}
    assert SubscribeRequest("test", print).option("match", "prefix").wildcard().request_options == {"match": "wildcard"}
    call = CallRequest("test").call_timeout(5).options(x_test=1)
    assert call.request_options == {"timeout": 5000, "x_test": 1}


@pytest.mark.parametrize("request_type", [CallRequest, PublishRequest])
def test_arguments_keep_their_order_and_the_last_value_of_a_repeated_key_wins(request_type):
    request = request_type("test").arg("a").args("b", "c").args().arg("d")
    request.kwarg("x", "0").kwargs(x="1", y="1").kwarg("y", "2").kwargs(z=False)
    assert request.arguments == ["a", "b", "c", "d"]
    assert request.keyword_arguments == {"x": "1", "y": "2", "z": False}


async def test_a_publisher_controls_self_delivery_and_disclosure(router):
    session = await settle(router.connect("realm", "session", "trusted"))
    other = await settle(router.connect("realm", "other", "trusted"))
    own, others = queue.Queue(), queue.Queue()
    await settle(session.subscribe("events", own.put).send())
    await settle(other.subscribe("events", others.put).send())

    await settle(session.publish("events").arg(1).acknowledge(True).send())
    await settle(session.publish("events").arg(2).acknowledge(True).exclude_me(True).disclose_me(False).send())
    await settle(session.publish("events").arg(3).acknowledge(True).exclude_me(False).disclose_me(True).send())

    events = [await asyncio.to_thread(others.get, timeout=5) for _ in range(3)]
    assert [event.args for event in events] == [[1], [2], [3]]
    assert [event.details.get("publisher") for event in events] == [None, None, session.details.session_id]
    # Events arrive in order, so the first two were not delivered to their publisher.
    assert (await asyncio.to_thread(own.get, timeout=5)).args == [3]


async def test_only_an_acknowledged_publish_reports_a_refusal(router):
    session = await settle(router.connect("realm", "session", "guest"))
    with pytest.raises(ApplicationError, match="wamp.error.not_authorized"):
        await settle(session.publish("events").acknowledge(True).send())
    await settle(session.publish("events").acknowledge(False).send())
    await settle(session.publish("events").send())


async def test_the_router_ends_a_call_after_its_timeout(router):
    callee = await settle(router.connect("realm", "callee", "trusted"))
    caller = await settle(router.connect("realm", "caller", "trusted"))
    if isinstance(router, AsyncRouter):

        async def slow(_):
            await asyncio.sleep(0.2)
            return Result(["done"])
    else:

        def slow(_):
            time.sleep(0.2)
            return Result(["done"])

    await settle(callee.register("slow", slow).send())
    for seconds in (0.000001, 0.02):
        with pytest.raises(ApplicationError, match="wamp.error.timeout"):
            await settle(caller.call("slow").call_timeout(seconds).send())
    for seconds in (0, 10):
        assert (await settle(caller.call("slow").call_timeout(seconds).send())).args == ["done"]

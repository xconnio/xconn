import asyncio
import queue

import pytest
from router_fixture import AsyncRouter, Router
from xconn import Result


def test_blocking_fluent_requests_route_and_await_does_not_execute_them():
    with Router("realm") as router, router.connect() as session:
        invoked = []

        def echo(inv):
            invoked.append(True)
            return Result.create(*(inv.args or []), **(inv.kwargs or {}))

        registration = session.register("fluent.echo", echo).invoke("single").send()
        request = session.call("fluent.echo").arg("hello").kwarg("enabled", True)
        with pytest.raises(TypeError, match="AsyncSession"):
            request.__await__()
        assert not invoked
        result = request.send()
        assert result.arg_str_or(0, "") == "hello"
        assert result.kwarg_bool_or("enabled", False)
        request.send()
        assert len(invoked) == 2
        events = queue.Queue()
        subscription = session.subscribe("fluent.events", events.put).match("exact").send()
        session.publish("fluent.events").arg(42).options(exclude_me=False, acknowledge=True).send()
        assert events.get(timeout=3).args == [42]
        subscription.unsubscribe()
        registration.unregister()


def test_async_fluent_requests_share_dispatch():
    async def scenario():
        async with AsyncRouter("realm") as router, await router.connect() as session:

            async def echo(inv):
                return Result.create(*(inv.args or []), **(inv.kwargs or {}))

            register = session.register("fluent.echo", echo)
            registration, same_registration = await asyncio.gather(register, register.send())
            assert registration is same_registration
            call = session.call("fluent.echo").arg("done")
            result, same_result = await asyncio.gather(call, asyncio.create_task(call.send()))
            assert result is same_result
            assert await call.send() is result
            assert result.args == ["done"]
            event = asyncio.get_running_loop().create_future()
            subscribe = session.subscribe("fluent.events", event.set_result)
            subscription, same_subscription = await asyncio.gather(subscribe, subscribe.send())
            assert subscription is same_subscription
            publish = session.publish("fluent.events").arg(42).options(exclude_me=False, acknowledge=True)
            await asyncio.gather(publish, publish.send())
            assert (await asyncio.wait_for(event, 3)).args == [42]
            await subscription.unsubscribe()
            await registration.unregister()

    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_cancelling_an_async_request_cancels_its_shared_execution():
    async def scenario():
        async with AsyncRouter("realm") as router, await router.connect() as session:
            started = asyncio.Event()
            stopped = asyncio.Event()

            async def blocked(_):
                started.set()
                try:
                    await asyncio.Future()
                finally:
                    stopped.set()

            await session.register("fluent.cancel", blocked).send()
            request = session.call("fluent.cancel")
            task = asyncio.create_task(request.send())
            other_waiter = asyncio.ensure_future(request)
            await asyncio.wait_for(started.wait(), 3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            with pytest.raises(asyncio.CancelledError):
                await other_waiter
            await asyncio.wait_for(stopped.wait(), 3)

    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_result_integer_defaults_handle_non_finite_values():
    result = Result([float("inf"), float("nan")], {"value": float("-inf")})
    assert result.arg_int_or(0, 7) == 7
    assert result.arg_int_or(1, 8) == 8
    assert result.kwarg_int_or("value", 9) == 9

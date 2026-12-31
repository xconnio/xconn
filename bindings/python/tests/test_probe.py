import asyncio
import inspect
import threading
import time

import pytest
from test_router import settle
from xconn import ApplicationError, AsyncRouter, AsyncSession, Result, Router
from xconn import _bridge as bridge


@pytest.fixture(params=[Router, AsyncRouter])
async def router(request):
    router = request.param()
    await settle(router.add_realm("realm"))
    yield router
    await settle(router.close())


@pytest.fixture
async def sessions(router):
    return [await settle(router.connect("realm", name, "trusted")) for name in ("session", "other")]


class States:
    """A handler that records what a watch reports."""

    def __init__(self, session):
        self.seen, self.changed = [], threading.Condition()
        self.asynchronous = inspect.iscoroutinefunction(session.close)

    def _add(self, available):
        with self.changed:
            self.seen.append(available)
            self.changed.notify_all()

    @property
    def handler(self):
        async def handler(available):
            self._add(available)

        return handler if self.asynchronous else self._add

    async def expect(self, *states):
        def wait():
            with self.changed:
                self.changed.wait_for(lambda: len(self.seen) >= len(states), timeout=5)

        await asyncio.to_thread(wait)
        assert self.seen == list(states)


def handler(_):
    return Result()


def waiting(request, timeout=5):
    if inspect.iscoroutinefunction(request._session.close):
        return asyncio.ensure_future(request.wait(timeout))
    return asyncio.ensure_future(asyncio.to_thread(request.wait, timeout))


@pytest.mark.parametrize("configure", [None, "prefix", "wildcard"])
async def test_a_probe_finds_exact_and_pattern_matches(sessions, configure):
    session, other = sessions
    pattern = {None: "app.lamp.on", "prefix": "app.lamp.", "wildcard": "app..on"}[configure]

    def configured(request):
        return getattr(request, configure)() if configure else request

    callees, subscribers = (
        (lambda: session.probe("app.lamp.on").callees()),
        (lambda: session.probe("app.lamp.on").subscribers()),
    )
    assert await settle(callees().send()) is False
    assert await settle(subscribers().send()) is False
    registration = await settle(configured(other.register(pattern, handler)).send())
    subscription = await settle(configured(other.subscribe(pattern, handler)).send())
    assert await settle(callees().send()) is True
    assert await settle(subscribers().send()) is True
    assert await settle(session.probe("app.fan.off").callees().send()) is False
    await settle(registration.unregister())
    await settle(subscription.unsubscribe())
    assert await settle(callees().send()) is False
    assert await settle(subscribers().send()) is False


async def test_a_saved_probe_asks_again_each_time(sessions):
    session, other = sessions
    for request, make, undo in [
        (session.probe("app").callees(), lambda: other.register("app", handler).send(), "unregister"),
        (session.probe("app").subscribers(), lambda: other.subscribe("app", handler).send(), "unsubscribe"),
    ]:
        assert await settle(request.send()) is False
        found = await settle(make())
        assert await settle(request.send()) is True
        if isinstance(session, AsyncSession):
            assert await request is True
        await settle(getattr(found, undo)())
        assert await settle(request.send()) is False


async def test_own_registrations_count_and_own_subscriptions_do_not(sessions):
    session, other = sessions
    await settle(session.register("own", handler).send())
    await settle(session.subscribe("own", handler).send())
    assert await settle(session.probe("own").callees().send()) is True
    assert await settle(session.probe("own").subscribers().send()) is False
    assert await settle(other.probe("own").subscribers().send()) is True


async def test_wait_returns_at_the_first_match(sessions):
    session, other = sessions
    for request, make in [
        (lambda: session.probe("app").callees(), lambda: other.register("app", handler).send()),
        (lambda: session.probe("app").subscribers(), lambda: other.subscribe("app", handler).send()),
    ]:
        wait = waiting(request())
        await asyncio.sleep(0.05)
        assert not wait.done()
        await settle(make())
        await asyncio.wait_for(wait, 5)
        await settle(request().wait(0))  # Returns at once, and 0 means no limit.


async def test_wait_tells_a_timeout_from_a_disconnect(sessions):
    session, _ = sessions
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="probe wait timed out"):
        await waiting(session.probe("app").callees(), 0.05)
    assert time.monotonic() - started < 2

    wait = waiting(session.probe("app").callees(), None)
    await asyncio.sleep(0.05)
    await settle(session.close())
    with pytest.raises(RuntimeError) as error:
        await asyncio.wait_for(wait, 5)
    assert not isinstance(error.value, ApplicationError)


async def test_a_watch_reports_the_state_and_each_change(sessions):
    session, other = sessions
    states = States(session)
    watcher = await settle(session.probe("app").subscribers().watch(states.handler))
    await states.expect(False)
    # The watching session's own subscription does not count, and neither does a second peer.
    await settle(session.subscribe("app", handler).send())
    first = await settle(other.subscribe("app", handler).send())
    await states.expect(False, True)
    await settle(first.unsubscribe())
    await states.expect(False, True, False)

    await settle(watcher.cancel())
    await settle(watcher.cancel())
    await settle(other.subscribe("app", handler).send())
    await asyncio.sleep(0.1)
    assert states.seen == [False, True, False]


async def test_changes_between_several_peers_are_not_reported(router, sessions):
    session, other = sessions
    third = await settle(router.connect("realm", "third", "trusted"))
    states = States(session)
    await settle(session.probe("app").callees().watch(states.handler))
    await states.expect(False)
    registrations = [await settle(peer.register("app", handler).invoke("roundrobin").send()) for peer in (other, third)]
    await states.expect(False, True)
    await settle(registrations[0].unregister())
    # The last callee leaves by disconnecting.
    await settle(third.close())
    await states.expect(False, True, False)


async def test_calls_never_overlap_and_undone_changes_are_skipped(sessions):
    session, other = sessions
    seen, running, overlapped = [], [], []
    entered, release = threading.Event(), threading.Event()

    def slow(available):
        overlapped.extend(running)
        running.append(available)
        seen.append(available)
        entered.set()
        release.wait(5)
        running.remove(available)

    watcher = await settle(session.probe("app").callees().watch(slow))
    assert await asyncio.to_thread(entered.wait, 5)
    for _ in range(50):
        registration = await settle(other.register("app", handler).send())
        await settle(registration.unregister())
    await settle(other.register("app", handler).send())
    # The last change has reached the client once a later request has been answered.
    assert await settle(session.probe("app").callees().send()) is True
    release.set()
    deadline = time.monotonic() + 5
    while len(seen) < 2 and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    assert (seen, overlapped) == ([False, True], [])
    await settle(watcher.cancel())


async def test_a_failing_handler_does_not_end_the_watch(sessions):
    session, other = sessions
    asyncio.get_running_loop().set_exception_handler(lambda *_: None)
    states = States(session)

    def fail(available):
        states._add(available)
        raise ValueError("handler failed")

    await settle(session.probe("app").callees().watch(fail))
    await states.expect(False)
    await settle(other.register("app", handler).send())
    await states.expect(False, True)


async def test_a_disconnect_ends_the_watch(sessions):
    session, _ = sessions
    states = States(session)
    watcher = await settle(session.probe("app").callees().watch(states.handler))
    await states.expect(False)
    await settle(session.close())
    deadline = time.monotonic() + 5
    while not watcher._cancelled and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    assert watcher._cancelled
    assert states.seen == [False]
    with pytest.raises(RuntimeError, match="closed or invalid resource"):
        bridge.execute("probe_watch_next", handle=watcher._handle)


async def test_a_denied_probe_raises(router):
    await settle(router.add_role("realm", "member", []))
    session = await settle(router.connect("realm", "member", "member"))
    for operation in (
        lambda: session.probe("app").callees().send(),
        lambda: session.probe("app").subscribers().wait(5),
        lambda: session.probe("app").callees().watch(print),
    ):
        with pytest.raises(ApplicationError, match="wamp.error.not_authorized"):
            await settle(operation())


async def test_cancelling_an_asyncio_wait_releases_it():
    async with AsyncRouter() as router:
        await router.add_realm("realm")
        session = await router.connect("realm", "session", "trusted")
        wait = asyncio.create_task(session.probe("app").callees().wait())
        await asyncio.sleep(0.05)
        wait.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait
        assert await session.probe("app").callees() is False


async def test_probe_handlers_must_be_callable(sessions):
    with pytest.raises(TypeError, match="callable"):
        sessions[0].probe("app").callees().watch(None)


async def test_blocking_sessions_refuse_coroutine_handlers():
    async def function(_):
        pass

    class Handler:
        async def __call__(self, _):
            pass

    with Router() as router:
        router.add_realm("realm")
        session = router.connect("realm", "session", "trusted")
        for handler in (function, Handler()):
            with pytest.raises(TypeError, match="AsyncSession"):
                session.probe("app").callees().watch(handler)


async def test_asyncio_sessions_await_any_handler_that_returns_a_coroutine():
    states = asyncio.Queue()

    class Handler:
        async def __call__(self, available):
            await states.put(available)

    async with AsyncRouter() as router:
        await router.add_realm("realm")
        session = await router.connect("realm", "session", "trusted")
        for handler in (Handler(), lambda available: states.put(available)):
            watcher = await session.probe("app").callees().watch(handler)
            assert await asyncio.wait_for(states.get(), 5) is False
            await watcher.cancel()


async def test_a_watch_opened_as_the_session_ends_is_released():
    async with AsyncRouter() as router:
        await router.add_realm("realm")
        session = await router.connect("realm", "session", "trusted")
        watcher = await session.probe("app").callees().watch(print)
        for task in session._tasks:
            task.cancel()  # Before it has started.
        await asyncio.sleep(0.05)
        with pytest.raises(RuntimeError, match="closed or invalid resource"):
            await bridge.execute_async("probe_watch_next", handle=watcher._handle)

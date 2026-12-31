import asyncio
import gc
import json
import threading
import time
import weakref

import pytest
from cli_router import cli_router
from test_router import settle
from xconn import (
    ApplicationError,
    AsyncClient,
    Client,
    JSONSerializer,
    SubscriptionGuardRequest,
    TicketAuthenticator,
)

DENIED = "wamp.error.not_authorized"


@pytest.fixture
def router(tmp_path):
    """Run the xconn CLI, because embedded routers in Python have no guard permission."""

    def role(*allow):
        return [{"uri": "orders.", "match": "prefix", "allow": allow}]

    roles = {
        "backend": role("publish", "guard"),
        "customer": [*role("subscribe"), {"uri": "news", "allow": ["subscribe"]}],
    }
    users = {"backend": "backend", "alice": "customer", "bob": "customer"}
    config = {
        "version": "1",
        "listen": {"websocket": "127.0.0.1:0", "rawsocket": "127.0.0.1:0"},
        "realms": {
            "realm": {
                "roles": roles,
                "users": [{"authid": user, "role": role, "ticket": f"{user}-ticket"} for user, role in users.items()],
            }
        },
    }
    with cli_router(tmp_path, config) as addresses:
        yield addresses["ws"]


@pytest.fixture(params=[Client, AsyncClient], ids=["blocking", "asyncio"])
async def connect(request, router):
    sessions = []

    async def connect(authid):
        client = request.param(TicketAuthenticator(authid, f"{authid}-ticket"))
        sessions.append(await settle(client.connect(router, "realm")))
        return sessions[-1]

    yield connect
    for session in sessions:
        await settle(session.close())


async def in_thread(function):
    """Wait for a request without blocking the event loop, for either API."""
    result = await asyncio.to_thread(function)
    return await settle(result)


def subscribe(session, topic, handler=print):
    return in_thread(lambda: session.subscribe(topic, handler).send())


async def refused(session, topic):
    with pytest.raises(RuntimeError, match=DENIED):
        await subscribe(session, topic)


async def test_a_guard_decides_who_subscribes(connect):
    backend, alice, bob = await connect("backend"), await connect("alice"), await connect("bob")
    await refused(alice, "orders.42")  # The grant applies before a guard connects.

    requests = []

    def owns(request):
        requests.append(request)
        return request.authid == "alice"

    guard = await settle(backend.guard_subscription("orders.", owns).prefix().send())
    events = asyncio.Queue()
    loop = asyncio.get_running_loop()
    await subscribe(alice, "orders.42", lambda event: loop.call_soon_threadsafe(events.put_nowait, "alice"))
    with pytest.raises(RuntimeError, match=DENIED):
        await subscribe(bob, "orders.42", lambda event: loop.call_soon_threadsafe(events.put_nowait, "bob"))
    assert requests == [
        SubscriptionGuardRequest("orders.42", alice.details.session_id, "alice", "customer"),
        SubscriptionGuardRequest("orders.42", bob.details.session_id, "bob", "customer"),
    ]

    # Removing the guard denies new subscriptions and keeps approved ones.
    await settle(guard.remove())
    await refused(alice, "orders.43")
    assert len(requests) == 2
    for _ in range(2):
        await settle(backend.publish("orders.42").option("acknowledge", True).send())
        assert await asyncio.wait_for(events.get(), 5) == "alice"


async def test_guards_match_exact_topics_unless_a_pattern_is_set(connect):
    backend, alice = await connect("backend"), await connect("alice")
    await settle(backend.guard_subscription("orders.1", lambda _: True).send())
    await settle(backend.guard_subscription("orders..status", lambda _: True).wildcard().send())
    gc.collect()  # The guards stay active without their handles.
    await subscribe(alice, "orders.1")
    await subscribe(alice, "orders.2.status")
    await refused(alice, "orders.1.total")
    await refused(alice, "orders.2")

    for request, uri in (
        (backend.guard_subscription("orders.", lambda _: True).prefix(), "io.xconn.error.guard_overlap"),
        (alice.guard_subscription("orders.3", lambda _: True), DENIED),
        (backend.guard_subscription("news", lambda _: True), DENIED),
    ):
        with pytest.raises(ApplicationError, match=uri):
            await settle(request.send())


async def test_only_true_approves(connect):
    backend, alice = await connect("backend"), await connect("alice")

    def decide(request):
        kind = request.topic.removeprefix("orders.")
        if kind == "raises":
            raise RuntimeError("lookup failed")
        if kind == "hangs":
            time.sleep(6)
        return {"hangs": True, "true": True, "one": 1, "text": "yes", "none": None, "false": False}[kind]

    await settle(backend.guard_subscription("orders.", decide).prefix().send())
    for kind in ("one", "text", "none", "false", "raises", "hangs"):
        await refused(alice, f"orders.{kind}")
    await subscribe(alice, "orders.true")


async def test_a_lost_guard_denies_and_releases_its_handler(connect):
    backend, alice = await connect("backend"), await connect("alice")
    deciding, decide = asyncio.Event(), threading.Event()
    loop = asyncio.get_running_loop()

    class Guard:
        def __call__(self, request):
            if request.topic == "orders.slow":
                loop.call_soon_threadsafe(deciding.set)
                decide.wait(10)
            return True

    handler = Guard()
    released = weakref.ref(handler)
    await settle(backend.guard_subscription("orders.", handler).prefix().send())
    del handler
    events = asyncio.Queue()
    await subscribe(alice, "orders.1", lambda event: loop.call_soon_threadsafe(events.put_nowait, event))

    pending = asyncio.create_task(refused(alice, "orders.slow"))
    await asyncio.wait_for(deciding.wait(), 5)
    await settle(backend.close())
    await asyncio.wait_for(pending, 5)
    decide.set()
    await refused(alice, "orders.2")

    replacement = await connect("backend")
    await settle(replacement.publish("orders.1").option("acknowledge", True).send())
    await asyncio.wait_for(events.get(), 5)
    await settle(replacement.guard_subscription("orders.", lambda _: True).prefix().send())
    await subscribe(alice, "orders.2")

    deadline = time.monotonic() + 5
    while released() is not None and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
        gc.collect()
    assert released() is None


async def test_removing_a_guard_releases_its_handler(connect):
    backend = await connect("backend")

    class Guard:
        def __call__(self, _):
            return True

    handler = Guard()
    released = weakref.ref(handler)
    guard = await settle(backend.guard_subscription("orders.", handler).prefix().send())
    del handler
    await settle(guard.remove())
    gc.collect()
    assert released() is None


async def test_coroutine_handlers(router):
    async def owns(request):
        await asyncio.sleep(0)
        return request.authid == "alice"

    class Owns:
        async def __call__(self, request):
            return await owns(request)

    async def connect(authid):
        return await AsyncClient(TicketAuthenticator(authid, f"{authid}-ticket")).connect(router, "realm")

    async with await connect("backend") as backend, await connect("alice") as alice, await connect("bob") as bob:
        for number, handler in enumerate((owns, Owns(), lambda request: owns(request))):
            await backend.guard_subscription(f"orders.{number}", handler)
            await alice.subscribe(f"orders.{number}", print)
            with pytest.raises(RuntimeError, match=DENIED):
                await bob.subscribe(f"orders.{number}", print)

    with Client(TicketAuthenticator("backend", "backend-ticket")).connect(router, "realm") as session:
        for handler in (owns, Owns()):
            with pytest.raises(TypeError, match="AsyncSession"):
                session.guard_subscription("orders.", handler).send()
        with pytest.raises(TypeError, match="callable"):
            session.guard_subscription("orders.", None)


VALID = {"topic": "orders.1", "session": 1, "authid": "alice", "authrole": "customer"}
MALFORMED = [
    *(
        {**VALID, "session": session}
        for session in (True, False, "1", [1], 1.0, 1.5, None, 0, -1, 2**53 + 1, 2**64 - 1)
    ),
    *({**VALID, field: value} for field in ("topic", "authid", "authrole") for value in (1, True, None, ["alice"])),
    *({key: value for key, value in VALID.items() if key != field} for field in VALID),
    {},
]


@pytest.mark.parametrize("client", [Client, AsyncClient])
async def test_malformed_requests_are_denied_without_asking_the_handler(client):
    """Use a RawSocket peer in place of the router, which sends only valid requests."""
    requests = [VALID, *MALFORMED, {**VALID, "session": 2**53}]
    replies, answered = {}, asyncio.Event()

    async def serve(reader, writer):
        def send(message):
            data = json.dumps(message).encode()
            writer.write(len(data).to_bytes(4, "big") + data)

        writer.write(await reader.readexactly(4))  # Accept the client's own handshake.
        while await reader.read(1):
            message = json.loads(await reader.readexactly(int.from_bytes(await reader.readexactly(3), "big")))
            if message[0] == 1:
                details = {"authid": "a", "authrole": "a", "authmethod": "anonymous", "roles": {"dealer": {}}}
                send([2, 1, details])
            elif message[0] == 64:
                send([65, message[1], 1])
                for number, request in enumerate(requests, 1):
                    send([68, number, 1, {}, [], request])
            elif message[0] == 6:
                send([6, {}, "wamp.close.goodbye_and_out"])
            else:
                replies[message[1] if message[0] == 70 else message[2]] = message
                if len(replies) == len(requests):
                    answered.set()
        writer.close()

    asked = []

    def approve(request):
        asked.append(request)
        return True

    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        session = await in_thread(
            lambda: client(serializer=JSONSerializer()).connect(f"rs://127.0.0.1:{port}", "realm")
        )
        await in_thread(lambda: session.guard_subscription("orders.", approve).prefix().send())
        await asyncio.wait_for(answered.wait(), 10)
        await in_thread(session.close)

    assert sorted(request.session_id for request in asked) == [1, 2**53]
    assert SubscriptionGuardRequest("orders.1", 1, "alice", "customer") in asked
    for number, request in enumerate(requests, 1):
        approved = replies[number][0] == 70 and replies[number][3] == [True]
        assert approved == (number in (1, len(requests))), request

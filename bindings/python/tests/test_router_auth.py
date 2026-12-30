"""Authentication, roles and authorizers of embedded routers."""

import asyncio
import gc
import logging
import os
import queue
import subprocess
import threading
import weakref

import pytest
from test_router import settle
from test_router_listeners import SCHEMES, listen, url
from xconn import (
    AnonymousAuthenticator,
    AsyncRouter,
    Client,
    Credentials,
    CryptoSignAuthenticator,
    Permission,
    Result,
    Router,
    TicketAuthenticator,
    WAMPCRAAuthenticator,
    derive_cra_key,
)
from xconn import router as router_module
from xconn.types import MatchOptions

KEY, OTHER_KEY = "11" * 32, "22" * 32
PUBLIC_KEY = CryptoSignAuthenticator("", KEY).auth_extra["pubkey"]
USERS = {
    "ticket": Credentials("reader", ticket="secret"),
    "unicode": Credentials("reader", ticket="sécret"),
    "cra": Credentials("reader", secret="secret"),
    "salted": Credentials(
        "reader", secret=derive_cra_key("secret", "salt", 500, 24), salt="salt", iterations=500, keylen=24
    ),
    "key": Credentials("reader", public_key=PUBLIC_KEY.upper()),
    "bytes": Credentials("reader", secret=b"secret"),
    "bytes-salt": Credentials("reader", secret="secret", salt=b"salt"),
    "bad-role": Credentials(MatchOptions, ticket="secret"),
    "empty": Credentials("reader", ticket="", secret="", public_key=""),
}
ACCEPTED = [
    TicketAuthenticator("ticket", "secret"),
    TicketAuthenticator("unicode", "sécret"),
    WAMPCRAAuthenticator("cra", "secret"),
    WAMPCRAAuthenticator("salted", "secret"),
    CryptoSignAuthenticator("key", KEY),
]
REJECTED = [
    TicketAuthenticator("ticket", "wrong"),
    TicketAuthenticator("unknown", "secret"),
    TicketAuthenticator("cra", "secret"),
    TicketAuthenticator("empty", ""),
    TicketAuthenticator("bad-role", "secret"),
    WAMPCRAAuthenticator("cra", "wrong"),
    WAMPCRAAuthenticator("salted", "wrong"),
    WAMPCRAAuthenticator("unknown", "secret"),
    WAMPCRAAuthenticator("ticket", "secret"),
    WAMPCRAAuthenticator("empty", ""),
    WAMPCRAAuthenticator("bytes", "secret"),
    WAMPCRAAuthenticator("bytes-salt", "secret"),
    CryptoSignAuthenticator("key", OTHER_KEY),
    CryptoSignAuthenticator("unknown", KEY),
    CryptoSignAuthenticator("ticket", KEY),
    AnonymousAuthenticator("ticket"),
    None,
]
ALL = Permission("", "prefix", call=True, register=True, publish=True, subscribe=True)
OPERATIONS = {
    "call": lambda session, uri: session.call(uri).send(),
    "register": lambda session, uri: session.register(uri, lambda inv: Result(inv.args)).send().unregister(),
    "publish": lambda session, uri: session.publish(uri).option("acknowledge", True).send(),
    "subscribe": lambda session, uri: session.subscribe(uri, lambda event: None).send().unsubscribe(),
}


@pytest.fixture(params=[Router, AsyncRouter])
def router_type(request):
    return request.param


async def join(listener, authenticator=None, realm="realm", transport="websocket"):
    # Joining waits for the router, whose callbacks may need this event loop.
    return await asyncio.to_thread(Client(authenticator).connect, url(listener, transport), realm)


def lookup(request):
    return USERS.get(request.authid)


async def alookup(request):
    await asyncio.sleep(0)
    return USERS.get(request.authid)


def allowed(session, action, uri):
    try:
        OPERATIONS[action](session, uri)
    except RuntimeError as error:
        # An allowed call has no callee here.
        if "no_such_procedure" in str(error):
            return True
        assert "not_authorized" in str(error)
        return False
    return True


async def permits(session, action, uri):
    return await asyncio.to_thread(allowed, session, action, uri)


def callback_threads():
    return [thread for thread in threading.enumerate() if thread.name == "xconn-policy"]


@pytest.mark.parametrize("make, authenticate", [(Router, lookup), (AsyncRouter, alookup)])
async def test_every_listener_authenticates_clients(make, authenticate):
    router = make(authenticate)
    try:
        await settle(router.add_realm("realm"))
        for transport in SCHEMES:
            listener = await settle(listen(router, transport))
            for authenticator in ACCEPTED:
                session = await join(listener, authenticator, transport=transport)
                assert (session.details.authid, session.details.authrole) == (authenticator.authid, "reader")
                session.close()
            messages = set()
            for authenticator in REJECTED:
                with pytest.raises(RuntimeError) as refused:
                    await join(listener, authenticator, transport=transport)
                messages.add(str(refused.value))
            # The same answer for every reason, so it does not tell which authids exist.
            assert len(messages) == 1 and "authentication_failed" in messages.pop()
    finally:
        await settle(router.close())


async def test_anonymous_clients_cannot_choose_their_authid(router_type):
    router = router_type(lambda request: Credentials("guest", anonymous=True))
    try:
        await settle(router.add_realm("realm"))
        session = await join(await settle(router.listen("127.0.0.1:0")), AnonymousAuthenticator("admin"))
        assert (session.details.authid, session.details.authrole) == ("anonymous", "guest")
        session.close()
    finally:
        await settle(router.close())


async def test_authenticator_failures_reject_the_client_without_leaking_secrets(router_type, caplog):
    def fail(request):
        raise KeyError(request.ticket)

    async def afail(request):
        raise KeyError(request.ticket)

    callbacks = [fail, lambda request: True, lambda request: {"authrole": "reader"}]
    for callback in [*callbacks, afail] if router_type is AsyncRouter else callbacks:
        router = router_type(callback)
        try:
            await settle(router.add_realm("realm"))
            listener = await settle(router.listen("127.0.0.1:0"))
            with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError) as refused:
                await join(listener, TicketAuthenticator("user", "hunter2"))
            assert "authentication_failed" in str(refused.value)
        finally:
            await settle(router.close())
    assert "KeyError" in caplog.text and "hunter2" not in caplog.text + str(refused.value)


def test_reprs_hide_secrets():
    request = router_module.AuthRequest("ticket", "realm", "user", {}, ticket="hunter2")
    assert "hunter2" not in repr(request) + repr(Credentials("reader", ticket="hunter2", secret="hunter2"))


def test_rejects_an_authenticator_that_cannot_be_called():
    with pytest.raises(TypeError, match="callable"):
        Router(USERS)


@pytest.mark.parametrize("roles", [{}, {"reader": [ALL]}])
async def test_restricted_realm_drops_the_default_roles(router_type, roles):
    router = router_type()
    try:
        await settle(router.add_realm("realm", roles=roles))
        listener = await settle(router.listen("127.0.0.1:0"))
        sessions = [await join(listener)]
        for role in ("anonymous", "trusted", "", "unknown"):
            assert await settle(router.has_role("realm", role)) is False
            sessions.append(await asyncio.to_thread(connect_locally, router, role))
        for session in sessions:
            for action in OPERATIONS:
                assert await permits(session, action, "com.example") is False
    finally:
        await settle(router.close())


def connect_locally(router, role, realm="realm"):
    # A blocking session for either kind of router, so that the tests share their operations.
    return router_module._connect_local(Client(), router, realm, "local", role)


async def test_realm_without_roles_stays_open(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        session = await join(await settle(router.listen("127.0.0.1:0")))
        for action in OPERATIONS:
            assert await permits(session, action, "com.example") is True
        session.close()
    finally:
        await settle(router.close())


@pytest.mark.parametrize("action", OPERATIONS)
def test_permissions_match_uris(action):
    cases = {
        "exact": ("com.example.a", ["com.example.a"], ["com.example.ab", "com.example"]),
        "prefix": ("com.example.", ["com.example.a", "com.example.a.b"], ["com.other"]),
        "wildcard": ("com..a", ["com.example.a"], ["com.example.b", "com.example.a.b"]),
    }
    with Router() as router:
        for match, (uri, granted, refused) in cases.items():
            permission = Permission(uri, MatchOptions(match), **{action: True})
            router.add_realm(match, roles={"member": [permission], "other": []})
            member, other = connect_locally(router, "member", match), connect_locally(router, "other", match)
            for name in granted:
                assert allowed(member, action, name)
                assert not allowed(other, action, name)
                for denied in OPERATIONS.keys() - {action}:
                    assert not allowed(member, denied, name)
            for name in refused:
                assert not allowed(member, action, name)


@pytest.mark.parametrize("transport", ["websocket", "quic", "webtransport"])
async def test_authenticated_roles_are_isolated_end_to_end(router_type, transport):
    users = {"writer": Credentials("writer", ticket="w"), "reader": Credentials("reader", ticket="r")}
    router = router_type(lambda request: users.get(request.authid))
    try:
        roles = {
            "writer": [Permission("news", publish=True), Permission("add", register=True)],
            "reader": [Permission("news", subscribe=True), Permission("add", call=True)],
        }
        await settle(router.add_realm("realm", roles=roles))
        listener = await settle(listen(router, transport))
        writer = await join(listener, TicketAuthenticator("writer", "w"), transport=transport)
        reader = await join(listener, TicketAuthenticator("reader", "r"), transport=transport)
        events = queue.Queue()
        writer.register("add", lambda inv: Result([sum(inv.args)])).send()
        reader.subscribe("news", lambda event: events.put(event.args)).send()
        assert reader.call("add").args(1, 2).send().args == [3]
        assert not allowed(reader, "publish", "news")
        assert not allowed(writer, "subscribe", "news")
        assert not allowed(writer, "call", "add")
        writer.publish("news").arg("hello").option("acknowledge", True).send()
        assert await asyncio.to_thread(events.get, timeout=5) == ["hello"]
        reader.close()
        writer.close()
    finally:
        await settle(router.close())


async def test_roles_change_at_runtime(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm", roles={}))
        session = connect_locally(router, "member")
        assert await permits(session, "publish", "news") is False
        await settle(router.add_role("realm", "member", [Permission("news", publish=True)]))
        assert await settle(router.has_role("realm", "member")) is True
        assert await permits(session, "publish", "news") is True
        with pytest.raises(RuntimeError, match="role already exists"):
            await settle(router.add_role("realm", "member", []))
        await settle(router.remove_role("realm", "member"))
        assert await settle(router.has_role("realm", "member")) is False
        assert await permits(session, "publish", "news") is False
        with pytest.raises(RuntimeError, match="no such role"):
            await settle(router.remove_role("realm", "member"))
    finally:
        await settle(router.close())


async def test_invalid_permissions(router_type):
    router = router_type()
    try:
        with pytest.raises(ValueError, match="nonsense"):
            await settle(router.add_realm("realm", roles={"member": [Permission("news", "nonsense")]}))
        assert await settle(router.has_realm("realm")) is False
    finally:
        await settle(router.close())


@pytest.mark.parametrize("transport", ["websocket", "quic", "webtransport"])
async def test_authorizer_decides_what_roles_do_not_grant(router_type, transport):
    requests = []

    def authorize(request):
        requests.append(request)
        if request.uri == "raise":
            raise RuntimeError("policy failed")
        return {"allow": True, "deny": False, "truthy": 1, "none": None}[request.uri]

    async def aauthorize(request):
        return authorize(request)

    for authorizer in [authorize, aauthorize] if router_type is AsyncRouter else [authorize]:
        router = router_type()
        try:
            roles = {"member": [Permission("role", publish=True)]}
            await settle(router.add_realm("realm", roles=roles, authorizer=authorizer))
            listener = await settle(listen(router, transport))
            for session in (connect_locally(router, "member"), await join(listener, transport=transport)):
                for action in OPERATIONS:
                    requests.clear()
                    assert await permits(session, action, "allow") is True
                    assert (requests[0].session, requests[0].action) == (session.details, action)
                    assert (requests[0].uri, requests[0].match) == ("allow", "exact")
                    for uri in ("deny", "raise", "truthy", "none"):
                        assert await permits(session, action, uri) is False
            requests.clear()
            local = connect_locally(router, "member")
            assert await permits(local, "publish", "role") is True
            assert not requests
            await asyncio.to_thread(local.subscribe("allow", print).option("match", "prefix").send)
            assert requests[0].match == "prefix"
        finally:
            await settle(router.close())


async def test_probes_reach_the_authorizer_with_their_target():
    requests = []

    def authorize(request):
        requests.append((request.action, request.uri))
        return request.action == "call" or request.uri == "public"

    with Router() as router:
        router.add_realm("realm", authorizer=authorize)
        session = connect_locally(router, "member")
        assert session.call("io.xconn.probe").args("public", "subscribers").send().args == [False]
        with pytest.raises(RuntimeError, match="not_authorized"):
            session.call("io.xconn.probe").args("private", "subscribers").send()
    assert requests == [("probe", "public"), ("probe", "private")]


async def test_authorizer_does_not_convert_client_payloads(monkeypatch):
    received = []
    decide = router_module._authorize
    monkeypatch.setattr(router_module, "_authorize", lambda ask, fields: received.append(fields) or decide(ask, fields))
    with Router() as router:
        router.add_realm("realm", authorizer=lambda request: True)
        session = await join(router.listen("127.0.0.1:0"))
        session.publish("news").arg("payload").option("acknowledge", True).send()
        session.close()
    assert received[0].keys() == {"session_id", "realm", "authid", "authrole", "action", "uri", "match"}


async def test_only_selected_methods_are_offered(router_type):
    methods = ["wampcra", "ticket"]
    router = router_type(lambda request: Credentials("reader", ticket="secret", anonymous=True), methods=methods)
    try:
        await settle(router.add_realm("realm"))
        listener = await settle(router.listen("127.0.0.1:0"))
        (await join(listener, TicketAuthenticator("user", "secret"))).close()
        with pytest.raises(RuntimeError):
            await join(listener)
    finally:
        await settle(router.close())
    for invalid in (["tickets"], "ticket", []):
        with pytest.raises(ValueError, match="methods"):
            router_type(lookup, methods=invalid)
    with pytest.raises(ValueError, match="authenticator"):
        router_type(methods=methods)


async def test_cancelled_realm_changes_still_finish():
    async def cancel(change):
        task = asyncio.create_task(change)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    async def until(condition):
        while not await condition():
            await asyncio.sleep(0.01)

    async with AsyncRouter() as router:
        await cancel(router.add_realm("realm", authorizer=lambda request: True))
        await asyncio.wait_for(until(lambda: router.has_realm("realm")), 5)
        assert await permits(connect_locally(router, "member"), "publish", "news") is True
        await cancel(router.add_alias("realm", "alias"))
        await asyncio.wait_for(until(lambda: router.has_realm("alias")), 5)
        await cancel(router.remove_realm("realm"))

        async def removed():
            return not await router.has_realm("realm")

        await asyncio.wait_for(until(removed), 5)
        assert await permits(connect_locally(router, "member", "alias"), "publish", "news") is True


def test_alias_keeps_the_authorizer_when_its_realm_is_removed_meanwhile(monkeypatch):
    with Router() as router:
        router.add_realm("realm", authorizer=lambda request: True)
        request = router._request

        def remove_after_alias(method, **fields):
            request(method, **fields)
            if method == "realm_alias":
                router.remove_realm("realm")

        monkeypatch.setattr(router, "_request", remove_after_alias)
        router.add_alias("realm", "alias")
        assert allowed(connect_locally(router, "member", "alias"), "publish", "news")


async def test_failed_alias_keeps_both_authorizers(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm", authorizer=lambda request: True))
        await settle(router.add_realm("other", authorizer=lambda request: True))
        await settle(router.add_realm("open"))
        for taken in ("other", "open", "realm"):
            with pytest.raises(RuntimeError):
                await settle(router.add_alias("realm", taken))
        await settle(router.remove_realm("open"))
        for realm in ("realm", "other"):
            assert await permits(connect_locally(router, "member", realm), "publish", "news") is True
    finally:
        await settle(router.close())


async def test_authorizer_alone_replaces_the_default_roles(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm", authorizer=lambda request: False))
        assert await permits(connect_locally(router, "trusted"), "publish", "news") is False
    finally:
        await settle(router.close())


async def test_blocked_callback_does_not_hold_up_others(router_type):
    """More blocked decisions than a thread pool or the native runtime has workers."""
    entered, release = threading.Semaphore(0), threading.Event()

    def authorize(request):
        if request.uri == "slow":
            entered.release()
            release.wait(10)
        return True

    router = router_type()
    try:
        await settle(router.add_realm("realm", authorizer=authorize))
        slow = [connect_locally(router, "member") for _ in range(40)]
        waiting = [threading.Thread(target=allowed, args=(session, "publish", "slow")) for session in slow]
        for thread in waiting:
            thread.start()
        for _ in waiting:
            assert await asyncio.to_thread(entered.acquire, timeout=5)
        other = connect_locally(router, "member")
        assert await asyncio.wait_for(permits(other, "publish", "fast"), 5) is True
        release.set()
        for thread in waiting:
            await asyncio.to_thread(thread.join, 5)
            assert not thread.is_alive()
    finally:
        release.set()
        await settle(router.close())


async def test_decisions_beyond_the_limit_are_denied(monkeypatch):
    monkeypatch.setattr(router_module, "_POLICY_TIMEOUT", 1)
    entered, release = threading.Semaphore(0), threading.Event()

    def authorize(request):
        if request.uri == "slow":
            entered.release()
            release.wait(10)
        return True

    with Router(lookup) as router:
        for realm in ("realm", "other"):
            router.add_realm(realm, authorizer=authorize)
        listener = router.listen("127.0.0.1:0")
        slow = [connect_locally(router, "member") for _ in range(128)]
        waiting = [threading.Thread(target=allowed, args=(session, "publish", "slow")) for session in slow]
        try:
            for thread in waiting:
                thread.start()
            for _ in waiting:
                assert await asyncio.to_thread(entered.acquire, timeout=5)
            # All realms share the limit. Logins have their own.
            other = connect_locally(router, "member", "other")
            assert not allowed(other, "publish", "fast")
            (await join(listener, TicketAuthenticator("ticket", "secret"))).close()
            # A function still running after the timeout keeps its slot.
            for thread in waiting:
                await asyncio.to_thread(thread.join, 5)
                assert not thread.is_alive()
            assert not allowed(other, "publish", "fast")
        finally:
            release.set()

        async def slots_return():
            while not allowed(other, "publish", "fast"):
                await asyncio.sleep(0.01)

        await asyncio.wait_for(slots_return(), 5)


def test_a_thread_that_cannot_start_denies_and_frees_its_slot(monkeypatch):
    start = threading.Thread.start

    def fail(thread):
        if thread._target.__name__ == "_respond":
            raise RuntimeError("can't start new thread")
        start(thread)

    with Router() as router:
        router.add_realm("realm", authorizer=lambda request: True)
        session = connect_locally(router, "member")
        with monkeypatch.context() as patch:
            patch.setattr(threading.Thread, "start", fail)
            # More than the limit, so each must give its slot back.
            assert not any(allowed(session, "publish", "news") for _ in range(130))
        assert allowed(session, "publish", "news")


def test_callbacks_can_use_the_router():
    def authorize(request):
        router.add_role("realm", request.uri, [])
        return helper.call("policy").arg(request.uri).send().args[0]

    def authenticate(request):
        return Credentials(helper.call("role").send().args[0], ticket="secret")

    with Router(authenticate) as router:
        router.add_realm("realm", roles={"helper": [ALL]}, authorizer=authorize)
        helper = router.connect("realm", "helper", "helper")
        helper.register("policy", lambda inv: Result([inv.args[0] == "good"])).send()
        helper.register("role", lambda inv: Result(["member"])).send()
        listener = router.listen("127.0.0.1:0")
        with Client(TicketAuthenticator("user", "secret")).connect(f"ws://{listener.address}", "realm") as session:
            assert session.details.authrole == "member"
            assert allowed(session, "publish", "good")
            assert not allowed(session, "publish", "bad")


async def test_async_callbacks_can_use_the_router():
    async def authorize(request):
        return (await helper.call("policy").arg(request.uri)).args[0]

    async with AsyncRouter() as router:
        await router.add_realm("realm", roles={"helper": [ALL]}, authorizer=authorize)
        helper = await router.connect("realm", "helper", "helper")
        await helper.register("policy", lambda inv: Result([inv.args[0] == "good"]))
        session = connect_locally(router, "member")
        assert await permits(session, "publish", "good") is True
        assert await permits(session, "publish", "bad") is False


async def test_unanswered_callbacks_time_out(router_type, monkeypatch):
    monkeypatch.setattr(router_module, "_POLICY_TIMEOUT", 0.2)
    release, cancelled = threading.Event(), asyncio.Event()

    def block(request):
        release.wait(10)
        return True

    async def ablock(request):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    router = router_type()
    try:
        await settle(router.add_realm("blocked", authorizer=block))
        assert await permits(connect_locally(router, "member", "blocked"), "publish", "news") is False
        if router_type is AsyncRouter:
            await router.add_realm("waiting", authorizer=ablock)
            assert await permits(connect_locally(router, "member", "waiting"), "publish", "news") is False
            await asyncio.wait_for(cancelled.wait(), 5)
    finally:
        release.set()
        await settle(router.close())


async def test_closing_the_router_cancels_waiting_callbacks():
    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def authenticate(request):
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    router = AsyncRouter(authenticate)
    await router.add_realm("realm")
    listener = await router.listen("127.0.0.1:0")
    joining = asyncio.create_task(join(listener, TicketAuthenticator("user", "secret")))
    await asyncio.wait_for(entered.wait(), 5)
    await router.close()
    await asyncio.wait_for(cancelled.wait(), 5)
    with pytest.raises(RuntimeError):
        await asyncio.wait_for(joining, 5)


class Policy:
    def __call__(self, request):
        return True


async def released(reference):
    for thread in callback_threads():
        await asyncio.to_thread(thread.join, 5)
    # A native thread can hold on to the error of a failed request for a few milliseconds.
    for _ in range(100):
        gc.collect()
        if reference() is None:
            return True
        await asyncio.sleep(0.01)
    return False


async def test_closing_the_router_releases_callbacks(router_type):
    assert not callback_threads()
    authenticator, authorizer = Policy(), Policy()
    references = [weakref.ref(authenticator), weakref.ref(authorizer)]
    router = router_type(authenticator)
    await settle(router.add_realm("realm", authorizer=authorizer))
    await settle(router.listen("127.0.0.1:0"))
    del authenticator, authorizer
    await settle(router.close())
    del router
    assert [await released(reference) for reference in references] == [True, True]


async def test_removing_a_realm_releases_its_authorizer(router_type):
    authorizer = Policy()
    reference = weakref.ref(authorizer)
    router = router_type()
    try:
        await settle(router.add_realm("realm", authorizer=authorizer))
        del authorizer
        await settle(router.add_alias("realm", "alias"))
        await settle(router.remove_realm("realm"))
        # The alias keeps the realm and its authorizer.
        assert await permits(connect_locally(router, "member", "alias"), "publish", "news") is True
        await settle(router.remove_realm("alias"))
        assert await released(reference)

        failed = Policy()
        reference = weakref.ref(failed)
        await settle(router.add_realm("realm"))
        with pytest.raises(RuntimeError, match="realm already exists"):
            await settle(router.add_realm("realm", authorizer=failed))
        del failed
        assert await released(reference)
    finally:
        await settle(router.close())


@pytest.mark.parametrize("transport", ["ws", "rs"])
def test_original_go_client_authenticates(transport):
    binary = os.environ.get("XCONN_REFERENCE_GO_BIN")
    if not binary:
        pytest.skip("requires original Go reference")
    interop = Credentials("member", ticket="secret", secret="secret", public_key=PUBLIC_KEY)
    key = derive_cra_key("secret", "interop-salt")
    users = {"interop": interop, "salted": Credentials("member", secret=key, salt="interop-salt")}

    def authenticate(request):
        if request.method == "anonymous":
            return Credentials("member", anonymous=True)
        return users.get(request.authid)

    with Router(authenticate) as router:
        router.add_realm("realm", roles={"member": [Permission("binary.echo", call=True, register=True)]})
        listener = router.listen("127.0.0.1:0", {"ws": "websocket", "rs": "rawsocket"}[transport])
        uri = f"{transport}://{listener.address}"
        output = subprocess.run([binary, "router-client", uri], capture_output=True, text=True, timeout=60)
        assert output.returncode == 0, output.stderr
        assert output.stdout.strip() == "router-ok"

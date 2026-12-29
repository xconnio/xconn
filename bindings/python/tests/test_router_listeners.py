"""Clients reach an embedded router through its listeners."""

import asyncio
import json
import os
import queue
import socket
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_router import settle
from xconn import AsyncRouter, Client, Result, Router
from xconn import _bridge as bridge

SCHEMES = {"websocket": "ws", "rawsocket": "rs", "yamux": "yamux"}


@pytest.fixture(params=[Router, AsyncRouter])
def router_type(request):
    return request.param


def connect(listener, transport):
    return Client().connect(f"{SCHEMES[transport]}://{listener.address}", "realm")


def bind(address):
    host, port = address.rsplit(":", 1)
    return socket.create_server((host, int(port)))


async def test_clients_on_different_listeners_share_a_realm(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        listeners = {transport: await settle(router.listen("127.0.0.1:0", transport)) for transport in SCHEMES}
        assert len({listener.address for listener in listeners.values()}) == len(SCHEMES)
        sessions = {transport: connect(listener, transport) for transport, listener in listeners.items()}
        events = queue.Queue()

        for transport, session in sessions.items():
            session.register(f"echo.{transport}", lambda inv: Result(inv.args)).send()
            session.subscribe("events", lambda event, name=transport: events.put((name, event.args))).send()

        for transport, session in sessions.items():
            for callee in SCHEMES:
                assert session.call(f"echo.{callee}").arg(transport).send().args == [transport]
            session.publish("events").arg(transport).option("acknowledge", True).send()
            others = {(name, transport) for name in SCHEMES if name != transport}
            assert {(name, args[0]) for name, args in (events.get(timeout=5) for _ in others)} == others

        for session in sessions.values():
            session.close()
    finally:
        await settle(router.close())


async def test_closing_a_listener_leaves_the_others_serving(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        closed = await settle(router.listen("127.0.0.1:0", "websocket"))
        other = await settle(router.listen("127.0.0.1:0", "rawsocket"))
        with connect(closed, "websocket") as dropped, connect(other, "rawsocket") as existing:
            existing.register("echo", lambda inv: Result(inv.args)).send()
            assert dropped.call("echo").arg(1).send().args == [1]
            await settle(closed.close())
            await settle(closed.close())

            with pytest.raises(RuntimeError):
                dropped.call("echo").arg(1).send()
            with pytest.raises(ConnectionRefusedError):
                host, port = closed.address.rsplit(":", 1)
                socket.create_connection((host, int(port)), timeout=5)
            with connect(other, "rawsocket") as added:
                assert added.call("echo").arg(1).send().args == [1]
    finally:
        await settle(router.close())


@pytest.mark.parametrize("transport", SCHEMES)
async def test_closing_the_router_releases_its_ports(router_type, transport):
    for _ in range(20):
        router = router_type()
        listener = await settle(router.listen("127.0.0.1:0", transport))
        await settle(router.close())
        bind(listener.address).close()
        await settle(listener.close())
        await settle(router.close())


async def test_router_forgets_closed_listeners(router_type):
    router = router_type()
    try:
        kept = await settle(router.listen("127.0.0.1:0"))
        await settle((await settle(router.listen("127.0.0.1:0"))).close())
        assert router._listeners == {kept}
    finally:
        await settle(router.close())
    assert not router._listeners


@pytest.mark.parametrize("target", ["listener", "router"])
def test_every_concurrent_close_waits_for_the_port(target):
    def close_and_bind(resource, address):
        resource.close()
        # Both threads bind, so allow them to share the port with each other but not with a listener.
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind(address)

    with ThreadPoolExecutor(2) as threads:
        for _ in range(200):
            with Router() as router:
                listener = router.listen("127.0.0.1:0")
                host, port = listener.address.rsplit(":", 1)
                resource = listener if target == "listener" else router
                closing = [threads.submit(close_and_bind, resource, (host, int(port))) for _ in range(2)]
                for result in closing:
                    result.result(timeout=5)


def test_close_can_interrupt_itself(monkeypatch):
    """A signal handler may close the router while the thread it interrupts is closing it."""
    router = Router()
    router.listen("127.0.0.1:0")
    execute = bridge.execute

    def interrupted(method, **fields):
        router.close()
        return execute(method, **fields)

    monkeypatch.setattr(bridge, "execute", interrupted)
    closing = threading.Thread(target=router.close, daemon=True)
    closing.start()
    closing.join(timeout=5)
    assert not closing.is_alive(), "close deadlocked"


async def test_failed_listen(router_type):
    router = router_type()
    try:
        with socket.create_server(("127.0.0.1", 0)) as taken:
            address = f"127.0.0.1:{taken.getsockname()[1]}"
            with pytest.raises(RuntimeError, match="(?i)address already in use"):
                await settle(router.listen(address))
        # The failure leaves the router usable and the address free.
        assert (await settle(router.listen(address))).address == address
        with pytest.raises(RuntimeError, match="unsupported listener transport"):
            await settle(router.listen("127.0.0.1:0", "unknown"))
    finally:
        await settle(router.close())
    with pytest.raises(RuntimeError, match="closed"):
        await settle(router.listen("127.0.0.1:0"))


async def test_closing_the_router_while_a_listener_starts():
    router = AsyncRouter()
    starting = asyncio.create_task(router.listen("127.0.0.1:0"))
    await asyncio.sleep(0)
    await router.close()
    with pytest.raises(RuntimeError, match="closed"):
        await starting


@pytest.mark.parametrize("transport", ["websocket", "rawsocket"])
def test_original_go_client_against_python_router(transport):
    binary = os.environ.get("XCONN_REFERENCE_GO_BIN")
    if not binary:
        pytest.skip("requires original Go reference")
    with Router() as router:
        router.add_realm("realm")
        listener = router.listen("127.0.0.1:0", transport)
        with connect(listener, transport) as callee:
            callee.register("rust.echo", lambda inv: Result(inv.args)).send()
            uri = f"{SCHEMES[transport]}://{listener.address}"
            output = subprocess.run([binary, "client", uri], capture_output=True, text=True, timeout=30)
            assert output.returncode == 0, output.stderr
            assert output.stdout.strip() == "ok"


def test_plain_socket_client_against_python_router():
    """RPC and pub/sub for a client that shares no code with XConn: JSON over RawSocket."""
    with Router() as router:
        router.add_realm("realm")
        raw, websocket = router.listen("127.0.0.1:0", "rawsocket"), router.listen("127.0.0.1:0", "websocket")
        host, port = raw.address.rsplit(":", 1)
        events = queue.Queue()
        with (
            connect(websocket, "websocket") as session,
            socket.create_connection((host, int(port)), timeout=5) as stream,
            stream.makefile("rb") as reader,
        ):
            session.register("echo", lambda inv: Result(inv.args)).send()
            session.subscribe("to-session", lambda event: events.put(event.args)).send()

            def send(*message):
                data = json.dumps(message).encode()
                stream.sendall(len(data).to_bytes(4, "big") + data)

            def receive():
                return json.loads(reader.read(int.from_bytes(reader.read(4), "big")))

            stream.sendall(b"\x7f\xf1\x00\x00")  # Offer JSON with 16 MiB messages.
            assert reader.read(4)[:1] == b"\x7f"
            send(1, "realm", {"roles": {"caller": {}, "publisher": {}, "subscriber": {}}})
            assert receive()[0] == 2
            send(48, 1, {}, "echo", ["hello"])
            assert receive() == [50, 1, {}, ["hello"]]
            send(16, 2, {}, "to-session", ["from socket"])
            assert events.get(timeout=5) == ["from socket"]
            send(32, 3, {}, "to-socket")
            subscribed = receive()
            assert subscribed[:2] == [33, 3]
            session.publish("to-socket").arg("from session").send()
            event = receive()
            assert (event[:2], event[4]) == ([36, subscribed[2]], ["from session"])

"""Clients reach an embedded router through its listeners."""

import asyncio
import base64
import json
import os
import queue
import socket
import ssl
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_router import settle
from xconn import AsyncRouter, Client, Result, Router
from xconn import _bridge as bridge
from xconn import router as router_module

SCHEMES = {"websocket": "ws", "rawsocket": "rs", "yamux": "yamux", "quic": "quic", "webtransport": "https"}
# A self-signed certificate for localhost and 127.0.0.1, valid until 2126.
CERTIFICATE = """\
-----BEGIN CERTIFICATE-----
MIIBmTCCAT6gAwIBAgIUC8i6JBKWLVuR4rc+01J7TRcHrR8wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIzMDA4MTY1NFoYDzIxMjYxMjA2
MDgxNjU0WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQr3N9E6LcKl8ozq+HdLWv8zxrHOv7tIZ50v8U9umhRb88d8CGCtKho
qnodre9fVeGGWJs2URUJ2NwzVYMk2A8Io2wwajAdBgNVHQ4EFgQU7Z5jKN8i+Fwm
Ez7WrbHspgOmAcEwHwYDVR0jBBgwFoAU7Z5jKN8i+FwmEz7WrbHspgOmAcEwGgYD
VR0RBBMwEYIJbG9jYWxob3N0hwR/AAABMAwGA1UdEwEB/wQCMAAwCgYIKoZIzj0E
AwIDSQAwRgIhAOFciIx3o6ZNmKnVwW04GO1FGBuMK2JTb7WBjrIJf7vtAiEAsqJg
BSAIOjgBBtAdOAqBH0sicRBHIFsGgibhVbnMn6w=
-----END CERTIFICATE-----
"""
PRIVATE_KEY = """\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg7ENchQkDFn0y6ZJS
SxnN9HWUsCZydiVT9pibUYzI31yhRANCAAQr3N9E6LcKl8ozq+HdLWv8zxrHOv7t
IZ50v8U9umhRb88d8CGCtKhoqnodre9fVeGGWJs2URUJ2NwzVYMk2A8I
-----END PRIVATE KEY-----
"""
OTHER_KEY = """\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg2Uq2aYMkcLZCJUa8
0D96yfN74k2JRLFgVtZi+aTXY8+hRANCAATIverEPlABw4wi11GXlh0Y8YgqynJ7
mCYpe+N77e8P1V5O91uWGbW/WP8R04vLiaARVRFRxraIEn38m6Aj5Bc7
-----END PRIVATE KEY-----
"""
IDENTITY = {"certificate": CERTIFICATE, "private_key": PRIVATE_KEY}
OPTIONS = {"quic": IDENTITY, "webtransport": {**IDENTITY, "path": "/wamp"}}


@pytest.fixture(params=[Router, AsyncRouter])
def router_type(request):
    return request.param


def listen(router, transport, address="127.0.0.1:0"):
    return router.listen(address, transport, **OPTIONS.get(transport, {}))


def url(listener, transport):
    return f"{SCHEMES[transport]}://{listener.address}{OPTIONS.get(transport, {}).get('path', '')}"


def connect(listener, transport):
    return Client().connect(url(listener, transport), "realm")


def bind(address, transport, share=False):
    host, port = address.rsplit(":", 1)
    probe = socket.socket(type=socket.SOCK_DGRAM if transport in OPTIONS else socket.SOCK_STREAM)
    if share or transport not in OPTIONS:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    probe.bind((host, int(port)))
    return probe


async def test_clients_on_different_listeners_share_a_realm(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        listeners = {transport: await settle(listen(router, transport)) for transport in SCHEMES}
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


@pytest.mark.parametrize("transport", ["websocket", "quic", "webtransport"])
async def test_closing_a_listener_leaves_the_others_serving(router_type, transport):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        closed = await settle(listen(router, transport))
        other = await settle(router.listen("127.0.0.1:0", "rawsocket"))
        with connect(closed, transport) as dropped, connect(other, "rawsocket") as existing:
            existing.register("echo", lambda inv: Result(inv.args)).send()
            assert dropped.call("echo").arg(1).send().args == [1]
            await settle(closed.close())
            await settle(closed.close())

            with pytest.raises(RuntimeError):
                dropped.call("echo").arg(1).send()
            bind(closed.address, transport).close()
            with connect(other, "rawsocket") as added:
                assert added.call("echo").arg(1).send().args == [1]
    finally:
        await settle(router.close())


@pytest.mark.parametrize("transport", SCHEMES)
async def test_closing_the_router_releases_its_ports(router_type, transport):
    for _ in range(5 if transport == "webtransport" else 20):
        router = router_type()
        await settle(router.add_realm("realm"))
        listener = await settle(listen(router, transport))
        session = connect(listener, transport)
        await settle(router.close())
        bind(listener.address, transport).close()
        assert await asyncio.to_thread(session._stopped.wait, 5), "the client was not disconnected"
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


@pytest.mark.parametrize("transport, rounds", [("websocket", 200), ("quic", 50), ("webtransport", 5)])
@pytest.mark.parametrize("target", ["listener", "router"])
def test_every_concurrent_close_waits_for_the_port(target, transport, rounds):
    def close_and_bind(resource, address):
        resource.close()
        # Both threads bind, so allow them to share the port with each other but not with a listener.
        bind(address, transport, share=True).close()

    with ThreadPoolExecutor(2) as threads:
        for _ in range(rounds):
            with Router() as router:
                router.add_realm("realm")
                listener = listen(router, transport)
                if transport in OPTIONS:
                    connect(listener, transport)
                resource = listener if target == "listener" else router
                closing = [threads.submit(close_and_bind, resource, listener.address) for _ in range(2)]
                for result in closing:
                    result.result(timeout=5)


@pytest.mark.parametrize("transport", OPTIONS)
async def test_closing_a_listener_does_not_wait_for_a_pending_login(router_type, transport):
    asked, answer = threading.Event(), threading.Event()

    def authenticate(request):
        asked.set()
        answer.wait(10)

    router = router_type(authenticate)
    try:
        await settle(router.add_realm("realm"))
        listener = await settle(listen(router, transport))
        joining = asyncio.create_task(asyncio.to_thread(connect, listener, transport))
        assert await asyncio.to_thread(asked.wait, 5)
        started = time.monotonic()
        await settle(listener.close())
        assert time.monotonic() - started < 5
        bind(listener.address, transport).close()
        answer.set()
        with pytest.raises(RuntimeError):
            await joining
    finally:
        answer.set()
        await settle(router.close())


@pytest.mark.parametrize("transport", ["websocket", "quic", "webtransport"])
@pytest.mark.parametrize("target", ["listener", "router"])
async def test_async_close_neither_blocks_the_loop_nor_stops_when_cancelled(target, transport):
    router = AsyncRouter()
    await router.add_realm("realm")
    listeners = [await listen(router, transport) for _ in range(2)]
    for listener in listeners:
        await asyncio.to_thread(connect, listener, transport)
    close = router.close if target == "router" else listeners[0].close
    closing = [asyncio.create_task(close()) for _ in range(2)]
    # Each task has started by now. One that waited without yielding to the loop would be done.
    await asyncio.sleep(0)
    assert not any(task.done() for task in closing)

    closing[0].cancel()
    await closing[1]
    with pytest.raises(asyncio.CancelledError):
        await closing[0]
    for listener in listeners if target == "router" else listeners[:1]:
        bind(listener.address, transport).close()
        assert listener not in router._listeners
    await router.close()


@pytest.mark.parametrize("transport", OPTIONS)
def test_async_close_finishes_after_its_loop_ends(transport):
    async def main():
        router = AsyncRouter()
        await router.add_realm("realm")
        listeners = [await listen(router, transport) for _ in range(2)]
        for listener in listeners:
            await asyncio.to_thread(connect, listener, transport)
        # The loop cancels this task when main returns.
        closing = asyncio.create_task(router.close())
        await asyncio.sleep(0)
        assert not closing.done()
        return router, listeners

    router, listeners = asyncio.run(main())
    asyncio.run(router.close())
    for listener in listeners:
        bind(listener.address, transport).close()
    assert not router._listeners


@pytest.mark.parametrize("target", ["listener", "router"])
@pytest.mark.parametrize("transport", OPTIONS)
def test_cancelling_the_only_close_leaves_no_jobs(monkeypatch, target, transport):
    jobs = []
    start = bridge.start

    def record(method, **fields):
        jobs.append(start(method, **fields))
        return jobs[-1]

    async def main():
        router = AsyncRouter()
        await router.add_realm("realm")
        listeners = [await listen(router, transport) for _ in range(3 if target == "router" else 1)]
        for listener in listeners:
            await asyncio.to_thread(connect, listener, transport)
        monkeypatch.setattr(bridge, "start", record)
        closing = asyncio.create_task(router.close() if target == "router" else listeners[0].close())
        await asyncio.sleep(0)
        closing.cancel()
        return [listener.address for listener in listeners]

    addresses = asyncio.run(main())
    assert len(jobs) == len(addresses)
    for job, address in zip(jobs, addresses, strict=True):
        # Waiting for a finished job succeeds for as long as the job is still there.
        with pytest.raises(RuntimeError, match="invalid operation"):
            for _ in range(500):
                bridge._native.wait(job)
                time.sleep(0.01)
        bind(address, transport).close()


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


@pytest.mark.parametrize("transport", OPTIONS)
async def test_secure_listeners_reject_invalid_configuration(router_type, transport, caplog):
    secret = PRIVATE_KEY.splitlines()[1]
    garbage = PRIVATE_KEY.replace(secret, "AAAA" + secret[4:])
    invalid = [
        ({"private_key": None}, ValueError, "set together"),
        ({"certificate": None}, ValueError, "set together"),
        ({"certificate": ""}, ValueError, "certificate must be PEM"),
        ({"certificate": "cert.pem"}, ValueError, "certificate must be PEM"),
        ({"certificate": PRIVATE_KEY}, ValueError, "certificate must be PEM"),
        ({"certificate": CERTIFICATE.replace("MII", "!!!")}, ValueError, "certificate must be PEM"),
        ({"certificate": CERTIFICATE.replace("MII", "AAA")}, RuntimeError, "(?i)certificate"),
        ({"certificate": ssl.PEM_cert_to_DER_cert(CERTIFICATE)}, ValueError, "certificate must be PEM"),
        ({"private_key": b"garbage"}, ValueError, "private_key must be PEM"),
        ({"private_key": CERTIFICATE}, ValueError, "private_key must be PEM"),
        ({"private_key": PRIVATE_KEY.replace("PRIVATE", "ENCRYPTED PRIVATE")}, ValueError, "must not be encrypted"),
        ({"private_key": PRIVATE_KEY.replace("\n", "", 1)[:-30]}, ValueError, "private_key must be PEM"),
        ({"private_key": garbage}, RuntimeError, "(?i)key"),
        ({"private_key": OTHER_KEY}, RuntimeError, "(?i)keys may not be consistent"),
        ({"private_key": 5}, TypeError, "bytes"),
    ]
    if transport == "webtransport":
        invalid += [
            ({"certificate": None, "private_key": None}, ValueError, "requires a certificate"),
            ({"path": None}, ValueError, "path"),
            ({"path": ""}, RuntimeError, "path must start with /"),
            ({"path": "wamp"}, RuntimeError, "path must start with /"),
            ({"path": "/wamp?query"}, RuntimeError, "path must start with /"),
            ({"path": 5}, RuntimeError, "path"),
        ]
    else:
        invalid.append(({"path": "/wamp"}, ValueError, "path requires the webtransport"))
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        with bind("127.0.0.1:0", transport) as free:
            address = f"127.0.0.1:{free.getsockname()[1]}"
            with pytest.raises(RuntimeError, match="(?i)address already in use"):
                await settle(listen(router, transport, address))
        for options, error, message in invalid:
            with pytest.raises(error, match=message) as failure:
                await settle(router.listen(address, transport, **{**OPTIONS[transport], **options}))
            assert secret[4:] not in str(failure.value) + repr(failure.value) + caplog.text
            bind(address, transport).close()
        listener = await settle(listen(router, transport, address))
        assert listener.address == address
        connect(listener, transport).close()
    finally:
        await settle(router.close())


@pytest.mark.parametrize(
    "certificate, private_key",
    [
        (CERTIFICATE * 2, PRIVATE_KEY),
        (CERTIFICATE * 2, PRIVATE_KEY.replace("PRIVATE", "EC PRIVATE")),
        (CERTIFICATE * 2, PRIVATE_KEY.replace("PRIVATE", "RSA PRIVATE")),
        ((CERTIFICATE * 2).replace("\n", "\r\n").encode(), PRIVATE_KEY.replace("\n", "\r\n").encode()),
        (PRIVATE_KEY + CERTIFICATE * 2, CERTIFICATE + PRIVATE_KEY),
    ],
    ids=["chain", "ec", "rsa", "crlf", "one file"],
)
def test_pem_formats(certificate, private_key):
    with Router() as router:
        _, fields = router_module._listen_request(router, "", "quic", certificate, private_key, None)
    assert fields["certificates"] == [ssl.PEM_cert_to_DER_cert(CERTIFICATE)] * 2
    assert fields["private_key"] == base64.b64decode("".join(PRIVATE_KEY.splitlines()[1:-1]))


@pytest.mark.parametrize(
    "certificate, private_key",
    [
        (CERTIFICATE + CERTIFICATE[:-30], PRIVATE_KEY),
        (CERTIFICATE[:-30] + CERTIFICATE, PRIVATE_KEY),
        (CERTIFICATE, PRIVATE_KEY.replace("MIG", "\udc80IG")),
    ],
    ids=["truncated last", "truncated first", "surrogate"],
)
def test_damaged_pem_is_rejected(certificate, private_key):
    with Router() as router, pytest.raises(ValueError, match="must be PEM") as failure:
        router.listen("127.0.0.1:0", "quic", certificate=certificate, private_key=private_key)
    assert failure.value.__cause__ is None and failure.value.__context__ is None


async def test_clear_text_listeners_reject_secure_options(router_type):
    router = router_type()
    try:
        for transport in ("websocket", "rawsocket", "yamux", "unknown"):
            for options in (IDENTITY, {"certificate": CERTIFICATE}, {"private_key": PRIVATE_KEY}, {"path": "/wamp"}):
                with pytest.raises(ValueError, match="webtransport transport"):
                    await settle(router.listen("127.0.0.1:0", transport, **options))
        assert not router._listeners
    finally:
        await settle(router.close())


async def test_quic_generates_a_certificate(router_type):
    router = router_type()
    try:
        await settle(router.add_realm("realm"))
        listener = await settle(router.listen("localhost:0", "quic"))
        connect(listener, "quic").close()
    finally:
        await settle(router.close())


def test_webtransport_serves_only_its_path():
    with Router() as router:
        router.add_realm("realm")
        listener = listen(router, "webtransport")
        with pytest.raises(RuntimeError):
            Client().connect(f"https://{listener.address}/other", "realm")
        connect(listener, "webtransport").close()


@pytest.mark.parametrize("transport", ["websocket", "quic", "webtransport"])
async def test_closing_the_router_while_a_listener_starts(transport):
    router = AsyncRouter()
    starting = asyncio.create_task(listen(router, transport))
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


CLIENT_PROCESS = """
import queue
import sys

from xconn import Client, Result

url, name, other = sys.argv[1:]
events = queue.Queue()
with Client().connect(url, "realm") as session:
    session.register(f"echo.{name}", lambda inv: Result(inv.args)).send()
    session.subscribe(f"to.{name}", lambda event: events.put(event.args)).send()
    print("ready", flush=True)
    sys.stdin.readline()
    assert session.call(f"echo.{other}").arg(name).send().args == [name]
    session.publish(f"to.{other}").arg(name).option("acknowledge", True).send()
    assert events.get(timeout=10) == [other]
    print("done", flush=True)
    sys.stdin.readline()
"""


def test_client_processes_on_quic_and_webtransport_reach_each_other():
    with Router() as router:
        router.add_realm("realm")
        clients = []
        try:
            for transport, other in (("quic", "webtransport"), ("webtransport", "quic")):
                command = [sys.executable, "-c", CLIENT_PROCESS, url(listen(router, transport), transport)]
                pipes = {"stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "text": True}
                clients.append(subprocess.Popen([*command, transport, other], **pipes))
            for expected in ("ready\n", "done\n"):
                assert [client.stdout.readline() for client in clients] == [expected] * 2
                for client in clients:
                    client.stdin.write("\n")
                    client.stdin.flush()
            assert [client.wait(timeout=10) for client in clients] == [0, 0]
        finally:
            for client in clients:
                client.kill()
                client.communicate()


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

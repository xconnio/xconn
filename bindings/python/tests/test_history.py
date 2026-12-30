import asyncio
import json
import re
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from test_router import settle
from xconn import ApplicationError, AsyncClient, Client, JSONSerializer
from xconn.exception import ProtocolError

TOPIC = "app.lamp"


@pytest.fixture
def router(tmp_path):
    """Run the xconn CLI, because embedded routers in Python cannot keep event history."""

    def role(*allow):
        return {"anonymous_role": "user", "roles": {"user": [{"uri": "app.", "match": "prefix", "allow": allow}]}}

    rules = [{"uri": "app.", "match": "prefix", "max_samples": 10}]
    config = {
        "version": "1",
        "listen": {"websocket": "127.0.0.1:0", "rawsocket": "127.0.0.1:0"},
        "realms": {
            "realm": {**role("publish", "history"), "event_history": {"rules": rules}},
            "plain": role("history"),
        },
    }
    path = tmp_path / "history.yaml"
    path.write_text(json.dumps(config))
    binary = Path(__file__).resolve().parents[3] / "target/debug/xconn"
    with (tmp_path / "router.log").open("w+") as log:
        process = subprocess.Popen([str(binary), "serve", "-c", str(path)], stdout=subprocess.DEVNULL, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while "Router ready" not in (output := (tmp_path / "router.log").read_text()):
                assert process.poll() is None and time.monotonic() < deadline, f"router did not start: {output}"
                time.sleep(0.01)
            yield {scheme: re.search(rf"{scheme}://[\d.:]+", output)[0] for scheme in ("ws", "rs")}
        finally:
            process.terminate()
            process.wait(timeout=5)


@pytest.fixture(params=[Client, AsyncClient])
async def connect(request, router):
    sessions = []

    async def connect(scheme="ws", realm="realm"):
        sessions.append(await settle(request.param().connect(router[scheme], realm)))
        return sessions[-1]

    yield connect
    for session in sessions:
        await settle(session.close())


async def test_filters_select_events(connect):
    session = await connect()
    for i in range(5):
        request = session.publish(TOPIC).arg(i).kwarg("unit", "C").acknowledge(True).disclose_me(i == 4)
        await settle(request.send())
        time.sleep(0.003)  # Give each event its own timestamp, which has millisecond precision.

    def history():
        return session.history(TOPIC)

    events = await settle(history().send())
    assert len(events) == 5
    middle, last = events[2], events[4]
    assert (middle.topic, middle.kwarg_str("unit"), middle.timestamp.tzinfo) == (TOPIC, "C", timezone.utc)
    assert abs(datetime.now(timezone.utc) - middle.timestamp) < timedelta(minutes=1)
    assert (middle.publisher, middle.publisher_authid, middle.publisher_authrole) == (None, None, None)
    details = session.details
    assert (last.publisher, last.publisher_authid, last.publisher_authrole) == (
        details.session_id,
        details.authid,
        "user",
    )

    at, publication = middle.timestamp, middle.publication
    for name, request, expected in [
        ("limit", history().limit(2), [0, 1]),
        ("reverse", history().reverse(True), [4, 3, 2, 1, 0]),
        ("newest", history().reverse(True).limit(2), [4, 3]),
        ("not reversed", history().reverse(True).reverse(False).limit(1), [0]),
        ("from publication", history().from_publication(publication), [2, 3, 4]),
        ("after publication", history().after_publication(publication), [3, 4]),
        ("before publication", history().before_publication(publication), [0, 1]),
        ("until publication", history().until_publication(publication), [0, 1, 2]),
        ("from time", history().from_time(at), [2, 3, 4]),
        ("after time", history().after_time(at), [3, 4]),
        ("before time", history().before_time(at), [0, 1]),
        ("until time", history().until_time(at), [0, 1, 2]),
        ("other time zone", history().from_time(at.astimezone(timezone(timedelta(hours=5)))), [2, 3, 4]),
        ("local time", history().from_time(at.astimezone().replace(tzinfo=None)), [2, 3, 4]),
        ("within millisecond", history().from_time(at + timedelta(microseconds=1)), [3, 4]),
        ("combined", history().after_time(at).until_publication(events[3].publication), [3]),
        ("no match", history().after_publication(last.publication), []),
        ("no events", session.history("app.unused"), []),
    ]:
        assert [event.arg_int(0) for event in await settle(request.send())] == expected, name


async def test_errors_keep_the_uri_of_the_router(connect):
    session, plain = await connect(), await connect(realm="plain")
    for request, uri in [
        (session.history("secret"), "wamp.error.not_authorized"),
        (session.history(TOPIC).limit(0), "wamp.error.invalid_argument"),
        (session.history(TOPIC).from_publication(-1), "wamp.error.invalid_argument"),
        (plain.history(TOPIC), "wamp.error.no_such_procedure"),
    ]:
        with pytest.raises(ApplicationError) as error:
            await settle(request.send())
        assert error.value.uri == uri


async def test_an_oversized_reply_is_an_error(connect):
    # Together, these events exceed the 1 MiB that a RawSocket client accepts in one message.
    session = await connect("rs")
    for _ in range(2):
        await settle(session.publish("app.large").arg("x" * (600 << 10)).acknowledge(True).send())
    with pytest.raises(ApplicationError) as error:
        await settle(session.history("app.large").send())
    assert error.value.uri == "io.xconn.error.history_too_large"
    assert len(await settle(session.history("app.large").limit(1).send())) == 1


EVENT = {"publication": 1, "topic": TOPIC, "timestamp": "2026-12-30T10:00:00.123Z"}


async def read_reply(client, reply):
    """Read history from a RawSocket peer that answers every call with these arguments."""

    async def serve(reader, writer):
        writer.write(await reader.readexactly(4))  # Accept the client's own handshake.
        while header := await reader.read(1):
            length = int.from_bytes(await reader.readexactly(3), "big")
            message = json.loads(await reader.readexactly(length))
            assert header == b"\0"
            answer = {
                1: [2, 1, {"authid": "a", "authrole": "a", "authmethod": "anonymous", "roles": {"dealer": {}}}],
                6: [6, {}, "wamp.close.goodbye_and_out"],
                48: [50, message[1], {}, reply],
            }[message[0]]
            data = json.dumps(answer).encode()
            writer.write(len(data).to_bytes(4, "big") + data)
        writer.close()

    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        connected = await asyncio.to_thread(
            client(serializer=JSONSerializer()).connect, f"rs://127.0.0.1:{port}", "realm"
        )
        session = await settle(connected)
        try:
            return await settle(await asyncio.to_thread(session.history(TOPIC).send))
        finally:
            await settle(await asyncio.to_thread(session.close))


@pytest.mark.parametrize("client", [Client, AsyncClient])
async def test_malformed_replies_are_refused(client):
    (event,) = await read_reply(client, [[EVENT]])
    assert (event.publication, event.args, event.kwargs) == (1, [], {})
    assert (event.publisher, event.publisher_authid, event.publisher_authrole) == (None, None, None)
    (event,) = await read_reply(client, [[{**EVENT, "timestamp": "2026-12-31T03:30:00+05:30"}]])
    assert event.timestamp == datetime(2026, 12, 30, 22, tzinfo=timezone.utc)
    assert await read_reply(client, [[]]) == []
    for reply in [
        [],
        [None],
        [[None]],
        [[{**EVENT, "publication": "1"}]],
        [[{**EVENT, "topic": 1}]],
        [[{**EVENT, "timestamp": "0"}]],
        [[{**EVENT, "timestamp": "2026-12-31"}]],
        [[{**EVENT, "timestamp": "2026-02-30T00:00:00Z"}]],
        [[{**EVENT, "args": "text"}]],
        [[{**EVENT, "kwargs": []}]],
        [[{**EVENT, "publisher": True}]],
        [[{**EVENT, "publisher_authid": None}]],
    ]:
        with pytest.raises(ProtocolError, match="invalid event history result"):
            await read_reply(client, reply)

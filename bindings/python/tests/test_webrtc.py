import asyncio
import os
import signal
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import asynccontextmanager, contextmanager
from threading import Event

import pytest
from xconn import AsyncClient, Client
from xconn.webrtc import WebRTCOptions, connect, connect_async

OPTIONS = WebRTCOptions("offer", "to-client", "to-provider")
DATA = b"payload" * 15_000


def test_webrtc_sessions_and_large_raw_messages(transport_peer):
    signaling = Client().connect(transport_peer["ws"], "realm")
    try:
        peer = connect(signaling, "realm", OPTIONS)
        with peer.connection as connection:
            with pytest.raises(RuntimeError, match="timed out"):
                connection.accept_channel(timeout=0.01)
            second = connection.open_session("realm")
            try:
                assert peer.call("echo").arg("rtc").send().args == ["rtc"]
                peer.close()
                assert second.call("echo").arg(42).send().args == [42]
                with connection.open_channel("files") as channel:
                    data = b"payload" * 20000
                    channel.write_message(data)
                    assert channel.read_message() == data
                    channel.write_message(b"")
                    assert channel.read_message() == b""
            finally:
                peer.close()
                second.close()
        assert signaling.call("echo").arg("still connected").send().args == ["still connected"]
    finally:
        signaling.close()


@pytest.mark.asyncio
async def test_async_webrtc_and_cancelled_channel_read(transport_peer):
    signaling = await AsyncClient().connect(transport_peer["ws"], "realm")
    try:
        peer = await connect_async(signaling, "realm", OPTIONS)
        async with peer.connection as connection:
            with pytest.raises(RuntimeError, match="timed out"):
                await connection.accept_channel(timeout=0.01)
            try:
                assert (await peer.call("echo").arg(42).send()).args == [42]
                async with await connection.open_channel("files") as channel:
                    with pytest.raises(asyncio.TimeoutError):
                        await asyncio.wait_for(channel.read_message(), 0.02)
                    await channel.write_message(b"after cancellation")
                    assert await channel.read_message() == b"after cancellation"
            finally:
                await peer.close()
    finally:
        await signaling.close()


@contextmanager
def paused(peer):
    """Stop the peer process, so nothing sent to it is acknowledged."""
    pid = peer["process"].pid
    os.kill(pid, signal.SIGSTOP)
    os.waitpid(pid, os.WUNTRACED)
    try:
        yield
    finally:
        os.kill(pid, signal.SIGCONT)


@contextmanager
def raw_channel(peer, label="files"):
    with Client().connect(peer["ws"], "realm") as signaling:
        session = connect(signaling, "realm", OPTIONS)
        with session.connection as connection:
            yield connection, connection.open_channel(label)


@asynccontextmanager
async def async_raw_channel(peer, label="files"):
    async with await AsyncClient().connect(peer["ws"], "realm") as signaling:
        session = await connect_async(signaling, "realm", OPTIONS)
        async with session.connection as connection:
            yield connection, await connection.open_channel(label)


def test_buffered_amount_and_independent_drain_waits(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (_, channel):
        assert channel.buffered_amount() == 0
        channel.wait_drained(0, timeout=20)

        with paused(transport_peer):
            channel.write_message(DATA)
            queued = channel.buffered_amount()
            assert queued >= len(DATA)
            channel.wait_drained(queued, timeout=5)
            with pytest.raises(RuntimeError, match="timed out"):
                channel.wait_drained(queued - 1, timeout=0.05)

            waits = [pool.submit(channel.wait_drained, threshold, timeout=20) for threshold in (0, queued // 2)]
            # A higher threshold must neither wake nor delay the waits above.
            channel.wait_drained(queued, timeout=5)
            assert not wait(waits, timeout=0.1).done

        for drained in waits:
            drained.result(10)
        channel.wait_drained(0, timeout=10)
        assert channel.buffered_amount() == 0
        assert channel.read_message() == DATA


def test_drain_waits_ignore_earlier_drains(transport_peer):
    with raw_channel(transport_peer) as (_, channel):
        for _ in range(3):
            channel.write_message(DATA)
            channel.wait_drained(0, timeout=10)
            assert channel.buffered_amount() == 0
            assert channel.read_message() == DATA


def test_paced_transfer_stays_bounded_with_a_slow_receiver(transport_peer):
    limit = 48_000
    # Fewer echoes than the receive queue holds, so they can be read afterwards.
    chunks = [bytes([index]) * 16_000 for index in range(60)]
    started, done = Event(), Event()

    def slow_down():
        while not done.is_set():
            with paused(transport_peer):
                started.set()
                done.wait(0.03)
            done.wait(0.01)

    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (_, channel):
        slow = pool.submit(slow_down)
        try:
            assert started.wait(5)
            peak = 0
            for chunk in chunks:
                channel.wait_drained(limit, timeout=20)
                channel.write_message(chunk)
                peak = max(peak, channel.buffered_amount())
            channel.wait_drained(0, timeout=20)
        finally:
            done.set()
        slow.result(5)
        # Each message adds one framing byte.
        assert 16_000 < peak <= limit + 16_001
        assert [channel.read_message() for _ in chunks] == chunks


@pytest.mark.asyncio
async def test_async_waits_leave_the_loop_and_channel_usable(transport_peer):
    async with async_raw_channel(transport_peer) as (_, channel):
        assert await channel.buffered_amount() == 0
        await channel.wait_drained(0, timeout=20)

        with paused(transport_peer):
            await channel.write_message(DATA)
            assert await channel.buffered_amount() >= len(DATA)
            waits = [
                asyncio.create_task(channel.wait_drained(0, timeout=20)),
                asyncio.create_task(channel.wait_closed(timeout=20)),
            ]
            # The peer stays paused, so the waits would time out here if they blocked the loop.
            assert not (await asyncio.wait(waits, timeout=0.1))[0]
            with pytest.raises(RuntimeError, match="timed out"):
                await channel.wait_drained(0, timeout=0.02)
            with pytest.raises(RuntimeError, match="timed out"):
                await channel.wait_closed(timeout=0.02)
            for task in waits:
                task.cancel()
            assert all(
                isinstance(result, asyncio.CancelledError)
                for result in await asyncio.gather(*waits, return_exceptions=True)
            )

        await channel.wait_drained(0, timeout=10)
        assert await channel.read_message() == DATA


@pytest.mark.parametrize("owner", ["channel", "connection"])
def test_local_close_releases_waits(transport_peer, owner):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (connection, channel):
        with pytest.raises(RuntimeError, match="timed out"):
            channel.wait_closed(timeout=0.01)

        with paused(transport_peer):
            channel.write_message(DATA)
            closed = pool.submit(channel.wait_closed, timeout=20)
            drained = pool.submit(channel.wait_drained, 0, timeout=20)
            assert not wait([closed, drained], timeout=0.1).done
            if owner == "channel":
                # The paused peer cannot take the queued data.
                with pytest.raises(RuntimeError, match="flush timeout"):
                    channel.close()
            else:
                connection.close()
            assert closed.result(5) is None
            with pytest.raises(RuntimeError, match="closed"):
                drained.result(5)

        assert channel.wait_closed(timeout=5) is None
        with pytest.raises(RuntimeError, match="closed"):
            channel.wait_drained(0, timeout=20)


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", ["channel", "connection"])
async def test_async_local_close_releases_waits(transport_peer, owner):
    async with async_raw_channel(transport_peer) as (connection, channel):
        with paused(transport_peer):
            await channel.write_message(DATA)
            closed = asyncio.create_task(channel.wait_closed(timeout=20))
            drained = asyncio.create_task(channel.wait_drained(0, timeout=20))
            assert not (await asyncio.wait([closed, drained], timeout=0.1))[0]
            if owner == "channel":
                with pytest.raises(RuntimeError, match="flush timeout"):
                    await channel.close()
            else:
                await connection.close()
            assert await asyncio.wait_for(closed, 5) is None
            with pytest.raises(RuntimeError, match="closed"):
                await asyncio.wait_for(drained, 5)

        assert await channel.wait_closed(timeout=5) is None


def test_remote_close_is_seen_without_reading(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (connection, channel):
        channel.write_message(b"unread")
        closed = pool.submit(channel.wait_closed, timeout=20)
        # An invalid frame makes the peer drop its channel.
        channel.send(b"\x02\x01")
        assert closed.result(10) is None
        assert channel.wait_closed(timeout=5) is None
        with pytest.raises(RuntimeError, match="closed"):
            channel.wait_drained(0, timeout=20)
        assert channel.read_message() == b"unread"
        with connection.open_channel("files") as other:
            other.write_message(b"still connected")
            assert other.read_message() == b"still connected"


@pytest.mark.asyncio
async def test_async_remote_close_and_failure_reason(transport_peer):
    async with async_raw_channel(transport_peer) as (connection, channel):
        closed = asyncio.create_task(channel.wait_closed(timeout=20))
        await channel.send(b"\x02\x01")
        assert await asyncio.wait_for(closed, 10) is None

        unread = await connection.open_channel("packets")
        with pytest.raises(RuntimeError, match="closed|overflow"):
            # More echoes than the receive queue holds.
            for index in range(200):
                await unread.send(b"packet")
                if index % 20 == 0:
                    await unread.wait_drained(0, timeout=20)
        assert await unread.wait_closed(timeout=10) == "WebRTC receive queue overflow"


def test_peer_shutdown_releases_waits(disposable_peer):
    with ThreadPoolExecutor() as pool, raw_channel(disposable_peer) as (_, channel):
        with paused(disposable_peer):
            channel.write_message(DATA)
            closed = pool.submit(channel.wait_closed, timeout=20)
            drained = pool.submit(channel.wait_drained, 0, timeout=20)
            assert not wait([closed, drained], timeout=0.1).done
            disposable_peer["process"].stdin.close()

        assert closed.result() is None
        # The peer may still acknowledge the data before it closes.
        error = drained.exception()
        assert error is None or "closed" in str(error)
        with pytest.raises(RuntimeError, match="closed"):
            channel.wait_drained(0, timeout=5)

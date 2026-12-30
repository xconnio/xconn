import asyncio
import os
import signal
import time
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import asynccontextmanager, contextmanager
from ipaddress import ip_address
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
            # A busy machine can lose the peer's last packet. The loss is then noticed after 30 seconds.
            closed = pool.submit(channel.wait_closed, timeout=60)
            drained = pool.submit(channel.wait_drained, 0, timeout=60)
            assert not wait([closed, drained], timeout=0.1).done
            disposable_peer["process"].stdin.close()

        assert closed.result() is None
        # The peer may still acknowledge the data before it closes.
        error = drained.exception()
        assert error is None or "closed" in str(error)
        with pytest.raises(RuntimeError, match="closed"):
            channel.wait_drained(0, timeout=5)


def test_selected_remote_address(transport_peer):
    with raw_channel(transport_peer) as (connection, _):
        assert ip_address(connection.selected_remote_address())
        # End the connection as a network failure does, keeping the handle.
        connection._request("webrtc_connection_close")
        assert connection.selected_remote_address() is None
    with pytest.raises(RuntimeError, match="closed"):
        connection.selected_remote_address()


@pytest.mark.asyncio
async def test_async_selected_remote_address(transport_peer):
    async with async_raw_channel(transport_peer) as (connection, _):
        assert ip_address(await connection.selected_remote_address())
        await connection._request("webrtc_connection_close")
        assert await connection.selected_remote_address() is None
    with pytest.raises(RuntimeError, match="closed"):
        await connection.selected_remote_address()


# One and three fragments.
@pytest.mark.parametrize("limit", [5, 40_000])
def test_receive_limit(transport_peer, limit):
    with raw_channel(transport_peer) as (connection, unlimited):
        with connection.open_channel("files", receive_limit=limit) as channel:
            for extra in (1, limit):
                channel.write_message(b"a" * limit)
                channel.write_message(b"b" * (limit + extra))
                channel.write_message(b"next")
                assert channel.read_message() == b"a" * limit
                with pytest.raises(RuntimeError, match="receive limit"):
                    channel.read_message()
                # Not the rest of the oversized message.
                assert channel.read_message() == b"next"
        unlimited.write_message(DATA)
        assert unlimited.read_message() == DATA


def test_receive_limit_on_accepted_channels(transport_peer):
    with raw_channel(transport_peer, "trigger-remote") as (connection, _):
        with pytest.raises(RuntimeError, match="receive_limit"):
            connection.accept_channel(receive_limit=0)
        with connection.accept_channel(receive_limit=11) as channel:
            # The peer sends "server first", 12 bytes, before the channel is accepted.
            with pytest.raises(RuntimeError, match="receive limit"):
                channel.read_message()
            channel.write_message(b"b" * 11)
            assert channel.read_message() == b"b" * 11


@pytest.mark.parametrize("limit", [0, -1, 1.5, True, "5", 16 * 1024 * 1024 + 1])
def test_invalid_receive_limits(transport_peer, limit):
    with raw_channel(transport_peer) as (connection, _):
        with pytest.raises(RuntimeError, match="receive_limit"):
            connection.open_channel("files", receive_limit=limit)


@pytest.mark.asyncio
async def test_async_receive_limit(transport_peer):
    async with async_raw_channel(transport_peer, "trigger-remote") as (connection, _):
        accepted = await connection.accept_channel(receive_limit=11)
        opened = await connection.open_channel("files", receive_limit=11)
        with pytest.raises(RuntimeError, match="receive limit"):
            await accepted.read_message()
        await opened.write_message(b"b" * 40_000)
        with pytest.raises(RuntimeError, match="receive limit"):
            await opened.read_message()
        for channel in (accepted, opened):
            await channel.write_message(b"b" * 11)
            assert await channel.read_message() == b"b" * 11


def test_close_timeout_releases_the_channel(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (connection, channel):
        unsent = connection.open_channel("files")
        other = connection.open_channel("files")
        with paused(transport_peer):
            # More than the send buffer holds, so the write blocks.
            write = pool.submit(channel.write_message, DATA * 10)
            assert not wait([write], timeout=0.1).done
            started = time.monotonic()
            with pytest.raises(RuntimeError, match="flush timeout"):
                channel.close(timeout=0.1)
            # Sooner than the default of two seconds.
            assert time.monotonic() - started < 1.5
            with pytest.raises(RuntimeError, match="closed"):
                write.result(5)
            assert channel.wait_closed(timeout=5) is None
            channel.close()

            unsent.write_message(DATA)
            with pytest.raises(RuntimeError, match="flush timeout"):
                unsent.close(timeout=0)

        with pytest.raises(RuntimeError, match="closed"):
            channel.write_message(b"closed")
        other.write_message(b"still connected")
        assert other.read_message() == b"still connected"


def test_close_waits_longer_than_the_default(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (connection, channel):
        unlimited = connection.open_channel("files")
        other = connection.open_channel("files")
        with paused(transport_peer):
            channel.write_message(DATA)
            unlimited.write_message(DATA)
            closed = [pool.submit(channel.close, timeout=20), pool.submit(unlimited.close, timeout=None)]
            assert not wait(closed, timeout=2.2, return_when="FIRST_COMPLETED").done
        for result in closed:
            result.result(10)
        channel.close(timeout=0)
        other.write_message(b"still connected")
        assert other.read_message() == b"still connected"


def test_close_stops_waiting_when_the_connection_closes(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (connection, channel):
        with paused(transport_peer):
            channel.write_message(DATA)
            closed = pool.submit(channel.close, timeout=20)
            assert not wait([closed], timeout=0.1).done
            connection.close()
            with pytest.raises(RuntimeError, match="before the queued data was sent"):
                closed.result(5)


def test_another_close_does_not_fail_one_whose_data_is_sent(transport_peer):
    with ThreadPoolExecutor() as pool, raw_channel(transport_peer) as (_, channel):
        with paused(transport_peer):
            channel.write_message(DATA)
            closed = pool.submit(channel.close, timeout=20)
            assert not wait([closed], timeout=0.1).done
            with pytest.raises(RuntimeError, match="flush timeout"):
                channel.close(timeout=0)
        assert closed.result(10) is None


@pytest.mark.parametrize("timeout", [-1, float("nan"), float("inf"), "1"])
def test_invalid_close_timeouts_still_close(transport_peer, timeout):
    with raw_channel(transport_peer) as (_, channel):
        with pytest.raises(RuntimeError, match="close_timeout"):
            channel.close(timeout=timeout)
        assert channel.wait_closed(timeout=5) is None
        channel.close()


@pytest.mark.asyncio
async def test_async_close_timeout_and_cancellation(transport_peer):
    async with async_raw_channel(transport_peer) as (connection, channel):
        cancelled = await connection.open_channel("files")
        drained = await connection.open_channel("files")
        other = await connection.open_channel("files")
        with paused(transport_peer):
            for unsent in (channel, cancelled, drained):
                await unsent.write_message(DATA)
            started = time.monotonic()
            with pytest.raises(RuntimeError, match="flush timeout"):
                await channel.close(timeout=0.1)
            assert time.monotonic() - started < 1.5
            await channel.close()

            closed = asyncio.create_task(cancelled.wait_closed(timeout=20))
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cancelled.close(timeout=20), 0.1)
            assert await asyncio.wait_for(closed, 5) is None
            await cancelled.close()

            draining = asyncio.create_task(drained.close(timeout=20))
            assert not (await asyncio.wait([draining], timeout=0.1))[0]

        await asyncio.wait_for(draining, 10)
        await other.write_message(b"still connected")
        assert await other.read_message() == b"still connected"

"""Byte streams passed as RPC arguments and results."""

from __future__ import annotations

import asyncio
import io
import logging
import threading
import weakref

from . import _bridge as bridge
from ._transport import _AsyncResource, _Resource

CHUNK_SIZE = 65536


def _read_size(size):
    if size < 0:
        raise ValueError("read size must not be negative")
    return min(size, 1024 * 1024)


def _close_when_dropped(stream):
    # A connection allows a limited number of open streams.
    weakref.finalize(stream, bridge.execute, "close", handle=stream._handle).atexit = False


def close_all(session):
    """Release the streams, and the reads and writes waiting on them, when their session ends."""
    for reference in session._streams.valuerefs():
        if (stream := reference()) is not None and stream._handle:
            bridge.execute("close", handle=stream._handle)


class RPCStream(_Resource):
    """One end of a byte stream. Close it when finished; it also ends with its session."""

    def __init__(self, response, session):
        super().__init__(response)
        session._streams[self._handle] = self
        _close_when_dropped(self)

    def read(self, size: int = CHUNK_SIZE) -> bytes:
        """Wait for data and return at most size bytes, or b"" once the other side has finished writing."""
        return self._request("quic_read", size=_read_size(size))

    def write(self, data) -> None:
        """Write all the data, waiting while the other side reads slowly."""
        view = memoryview(data).cast("B")
        while view:
            view = view[self._request("quic_write", data=bytes(view[:CHUNK_SIZE])) :]

    def write_eof(self) -> None:
        """Finish writing. The other side can still send."""
        self._request("quic_finish")


class AsyncRPCStream(_AsyncResource):
    """One end of a byte stream. Close it when finished; it also ends with its session."""

    def __init__(self, response, session):
        super().__init__(response)
        session._streams[self._handle] = self
        _close_when_dropped(self)

    async def read(self, size: int = CHUNK_SIZE) -> bytes:
        """Wait for data and return at most size bytes, or b"" once the other side has finished writing."""
        return await self._request("quic_read", size=_read_size(size))

    async def write(self, data) -> None:
        """Write all the data, waiting while the other side reads slowly."""
        view = memoryview(data).cast("B")
        while view:
            view = view[await self._request("quic_write", data=bytes(view[:CHUNK_SIZE])) :]

    async def write_eof(self) -> None:
        """Finish writing. The other side can still send."""
        await self._request("quic_finish")


class ReadStream:
    """Send a binary file or similar object as an RPC argument or result.

    A thread reads it while it is sent, and closes it afterwards, also if the call fails.
    """

    def __init__(self, source):
        if isinstance(source, io.TextIOBase) or not callable(getattr(source, "read", None)):
            raise TypeError("stream source must be a readable binary object")
        self._source = source
        self._error: Exception | None = None
        self._unused = threading.Lock()

    def _claim(self):
        if not self._unused.acquire(blocking=False):
            raise ValueError("stream source has already been sent")

    def _close(self):
        close = getattr(self._source, "close", None)
        if close is None:
            return
        try:
            close()
        except Exception:  # The other sources still need closing, and the call may have its own error.
            logging.getLogger(__name__).exception("XConn stream source failed to close")

    def _send(self, stream: RPCStream):
        try:
            with stream:
                while True:
                    try:
                        data = memoryview(self._source.read(CHUNK_SIZE))
                    except Exception as error:
                        logging.getLogger(__name__).exception("XConn stream source failed")
                        self._error = error
                        return
                    if not data:
                        break
                    stream.write(data)
                stream.write_eof()
                # Closing earlier could drop data that is still on its way.
                while stream.read():
                    pass
        except RuntimeError:
            pass  # The other side, the call or the session ended first.
        finally:
            self._close()


class Transfers:
    """The sources sent with one call or reply."""

    def __init__(self, session):
        self._session = session
        self._sources: list[ReadStream] = []
        self._streams: list[RPCStream] = []

    def start(self, args):
        """Start sending each source in args, and return args with the references that replace them."""
        offers = []
        try:
            self._claim(args)
            for _ in self._sources:
                offers.append(bridge.execute("rpc_stream_offer", handle=self._session._handle))
            return self._send(args, offers)
        except BaseException:
            _close_all(self._abandon(offers, args))
            raise

    async def start_async(self, args):
        offers = []
        try:
            self._claim(args)
            for _ in self._sources:
                offers.append(await bridge.execute_async("rpc_stream_offer", handle=self._session._handle))
            return self._send(args, offers)
        except BaseException:
            await _close_all_async(self._abandon(offers, args))
            raise

    def _claim(self, args):
        for value in args:
            if isinstance(value, ReadStream):
                value._claim()
                self._sources.append(value)

    def _send(self, args, offers):
        self._streams = [RPCStream(offer, self._session) for offer in offers]
        for source, stream in zip(self._sources, self._streams, strict=True):
            threading.Thread(target=source._send, args=(stream,), daemon=True, name="xconn-stream").start()
        references = iter([offer["reference"] for offer in offers])
        return [next(references) if isinstance(value, ReadStream) else value for value in args]

    def _abandon(self, offers, args):
        """Close the offered streams, and return the sources left to close."""
        for offer in offers:
            bridge.execute("close", handle=offer["handle"])
        return [*self._sources, *_claim_unsent(args)]

    def close(self):
        """Stop sending. Each source is closed once its current read returns."""
        for stream in self._streams:
            stream.close()

    def raise_error(self, cause=None):
        """Raise the error of a source that could not be read to its end."""
        for source in self._sources:
            if source._error is not None:
                raise source._error from cause


def _claim_unsent(*values):
    """Claim and return the sources in values that nothing has started to send."""
    sources = []
    for value in values:
        if isinstance(value, ReadStream):
            if value._unused.acquire(blocking=False):
                sources.append(value)
        elif isinstance(value, dict):
            sources += _claim_unsent(*value.values())
        elif isinstance(value, (list, tuple)):
            sources += _claim_unsent(*value)
    return sources


def _close_all(sources):
    for source in sources:
        source._close()


async def _close_all_async(sources):
    """Close the sources in a thread, as closing may block. Cancelling the caller does not stop it."""
    if sources:
        await asyncio.shield(asyncio.get_running_loop().run_in_executor(None, _close_all, sources))


def close_sources(*values):
    """Close the sources in values that nothing has started to send."""
    _close_all(_claim_unsent(*values))


async def close_sources_async(*values):
    await _close_all_async(_claim_unsent(*values))


def has_sources(args) -> bool:
    return any(isinstance(value, ReadStream) for value in args or ())

"""Checks for callees and subscribers through the shared Rust client."""

from __future__ import annotations

import asyncio
import inspect
import logging
import threading
from collections.abc import Callable

from . import _bridge as bridge
from .requests import _Request


class Probe:
    """Choose what to probe a URI for."""

    def __init__(self, uri: str, session=None):
        self.uri = uri
        self._session = session

    def callees(self) -> ProbeRequest:
        """Look for a callee that a call to this procedure can reach."""
        return ProbeRequest(self.uri, "callees", self._session)

    def subscribers(self) -> ProbeRequest:
        """Look for another session subscribed to this topic, directly or by a pattern."""
        return ProbeRequest(self.uri, "subscribers", self._session)


class ProbeRequest(_Request):
    """Send or await it to check once, or use wait() or watch()."""

    _execute_method = "_execute_probe"

    def __init__(self, uri: str, kind: str, session=None):
        self.uri = uri
        self.kind = kind
        super().__init__(session)

    async def _complete(self, execute):
        # Availability changes, so do not keep the first answer as other requests do.
        return await execute(self)

    def _start(self, method, **fields):
        self._executor()  # Checks that there is a session.
        return self._session._request(method, uri=self.uri, kind=self.kind, **fields)

    def wait(self, timeout: float | None = None):
        """Wait until there is a callee or subscriber, and return at once if there already is.

        Raises TimeoutError after timeout seconds. None or 0 means no limit.
        """
        found = self._start("probe_wait", timeout=timeout)
        if inspect.isawaitable(found):
            return self._wait_async(found)
        self._check(found)

    async def _wait_async(self, found):
        self._check(await found)

    @staticmethod
    def _check(found):
        if not found:
            raise TimeoutError("probe wait timed out")

    def watch(self, handler: Callable):
        """Call handler with whether there is a callee or subscriber, then with each change.

        Calls never overlap, and changes that are undone while the handler runs are skipped.
        Returns a watcher. The watch ends when it is cancelled or the session disconnects.
        """
        if not callable(handler):
            raise TypeError("probe handler must be callable")
        if not inspect.iscoroutinefunction(self._executor()) and (
            inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(type(handler).__call__)
        ):
            raise TypeError("a coroutine handler needs an AsyncSession")
        opened = self._start("probe_watch")
        if inspect.isawaitable(opened):
            return self._watch_async(opened, handler)
        return ProbeWatcher(opened["handle"], handler)

    async def _watch_async(self, opened, handler):
        return AsyncProbeWatcher((await opened)["handle"], handler, self._session)


class ProbeWatcher:
    def __init__(self, handle, handler):
        self._handle, self._handler, self._cancelled = handle, handler, False
        threading.Thread(target=self._run, daemon=True, name="xconn-probe").start()

    def _run(self):
        try:
            while (available := bridge.execute("probe_watch_next", handle=self._handle)) is not None:
                if self._cancelled:
                    break
                try:
                    self._handler(available)
                except Exception:
                    logging.getLogger(__name__).exception("XConn probe handler failed")
        except RuntimeError:
            pass  # Cancelled between two reads.
        finally:
            self.cancel()

    def cancel(self):
        """End the watch. A handler call that is running finishes."""
        self._cancelled = True
        bridge.execute("close", handle=self._handle)


class AsyncProbeWatcher:
    def __init__(self, handle, handler, session):
        self._handle, self._handler, self._cancelled = handle, handler, False
        # The session cancels its tasks when it ends.
        task = asyncio.create_task(self._run())
        session._tasks.add(task)
        task.add_done_callback(session._tasks.discard)
        # Runs even if the task is cancelled before it starts.
        task.add_done_callback(lambda _: bridge.execute("close", handle=handle))

    async def _run(self):
        try:
            while (available := await bridge.execute_async("probe_watch_next", handle=self._handle)) is not None:
                if self._cancelled:
                    break
                try:
                    if inspect.iscoroutinefunction(self._handler):
                        await self._handler(available)
                    else:
                        result = await asyncio.to_thread(self._handler, available)
                        if inspect.isawaitable(result):
                            await result
                except Exception as error:
                    asyncio.get_running_loop().call_exception_handler(
                        {"message": "XConn probe handler failed", "exception": error}
                    )
        except RuntimeError:
            pass  # Cancelled between two reads.
        finally:
            self._cancelled = True

    async def cancel(self):
        """End the watch. A handler call that is running finishes."""
        self._cancelled = True
        bridge.execute("close", handle=self._handle)

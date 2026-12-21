"""Native handle ownership shared by connection-oriented transports."""

from . import _bridge as bridge


class _Resource:
    def __init__(self, response):
        self._handle = response["handle"]

    def _request(self, method, **fields):
        if not self._handle:
            raise RuntimeError("transport resource closed")
        return bridge.execute(method, handle=self._handle, **fields)

    def close(self):
        handle, self._handle = self._handle, 0
        if handle:
            bridge.execute("close", handle=handle)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class _AsyncResource:
    def __init__(self, response):
        self._handle = response["handle"]

    async def _request(self, method, **fields):
        if not self._handle:
            raise RuntimeError("transport resource closed")
        return await bridge.execute_async(method, handle=self._handle, **fields)

    async def close(self):
        handle, self._handle = self._handle, 0
        if handle:
            # Releasing a handle is immediate and cannot be interrupted by task cancellation.
            bridge.execute("close", handle=handle)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()

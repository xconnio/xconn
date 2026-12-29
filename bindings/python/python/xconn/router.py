"""Embedded routers backed by the shared Rust runtime."""

import threading

from . import _bridge as bridge
from ._transport import _AsyncResource, _Resource


def _realm_config(meta, disclose_caller, disclose_publisher):
    return {"meta": meta, "disclose_caller": disclose_caller, "disclose_publisher": disclose_publisher}


class Listener(_Resource):
    def __init__(self, response, listeners):
        super().__init__(response)
        self.address = response["address"]
        self._listeners = listeners
        # Reentrant, because a signal handler may close the listener while this thread is closing it.
        self._closing = threading.RLock()
        listeners.add(self)

    def close(self):
        # Another thread may be closing it already. Return only once the port is free.
        with self._closing:
            super().close()
        self._listeners.discard(self)


class AsyncListener(_AsyncResource):
    def __init__(self, response, listeners):
        super().__init__(response)
        self.address = response["address"]
        self._listeners = listeners
        listeners.add(self)

    async def close(self):
        await super().close()
        self._listeners.discard(self)


class Router(_Resource):
    def __init__(self):
        super().__init__(bridge.execute("router_new"))
        self._listeners = set()

    def add_realm(self, name, *, meta=False, disclose_caller=False, disclose_publisher=False):
        config = _realm_config(meta, disclose_caller, disclose_publisher)
        self._request("realm_add", realm=name, config=config)

    def has_realm(self, name):
        return self._request("realm_has", realm=name)

    def remove_realm(self, name):
        self._request("realm_remove", realm=name)

    def add_alias(self, realm, alias):
        self._request("realm_alias", realm=realm, alias=alias)

    def listen(self, address, transport="websocket"):
        listener = Listener(self._request("listen", address=address, transport=transport), self._listeners)
        if not self._handle:
            listener.close()
            raise RuntimeError("router closed while starting a listener")
        return listener

    def close(self):
        super().close()
        for listener in list(self._listeners):
            listener.close()


class AsyncRouter(_AsyncResource):
    def __init__(self):
        # Creating a router does no I/O, so it does not hold up the event loop.
        super().__init__(bridge.execute("router_new"))
        self._listeners = set()

    async def add_realm(self, name, *, meta=False, disclose_caller=False, disclose_publisher=False):
        config = _realm_config(meta, disclose_caller, disclose_publisher)
        await self._request("realm_add", realm=name, config=config)

    async def has_realm(self, name):
        return await self._request("realm_has", realm=name)

    async def remove_realm(self, name):
        await self._request("realm_remove", realm=name)

    async def add_alias(self, realm, alias):
        await self._request("realm_alias", realm=realm, alias=alias)

    async def listen(self, address, transport="websocket"):
        response = await self._request("listen", address=address, transport=transport)
        listener = AsyncListener(response, self._listeners)
        if not self._handle:
            await listener.close()
            raise RuntimeError("router closed while starting a listener")
        return listener

    async def close(self):
        await super().close()
        for listener in list(self._listeners):
            await listener.close()

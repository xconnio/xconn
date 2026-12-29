"""Embedded routers backed by the shared Rust runtime."""

from . import _bridge as bridge
from ._transport import _AsyncResource, _Resource


def _realm_config(meta, disclose_caller, disclose_publisher):
    return {"meta": meta, "disclose_caller": disclose_caller, "disclose_publisher": disclose_publisher}


class Router(_Resource):
    def __init__(self):
        super().__init__(bridge.execute("router_new"))

    def add_realm(self, name, *, meta=False, disclose_caller=False, disclose_publisher=False):
        config = _realm_config(meta, disclose_caller, disclose_publisher)
        self._request("realm_add", realm=name, config=config)

    def has_realm(self, name):
        return self._request("realm_has", realm=name)

    def remove_realm(self, name):
        self._request("realm_remove", realm=name)

    def add_alias(self, realm, alias):
        self._request("realm_alias", realm=realm, alias=alias)


class AsyncRouter(_AsyncResource):
    def __init__(self):
        # Creating a router does no I/O, so it does not hold up the event loop.
        super().__init__(bridge.execute("router_new"))

    async def add_realm(self, name, *, meta=False, disclose_caller=False, disclose_publisher=False):
        config = _realm_config(meta, disclose_caller, disclose_publisher)
        await self._request("realm_add", realm=name, config=config)

    async def has_realm(self, name):
        return await self._request("realm_has", realm=name)

    async def remove_realm(self, name):
        await self._request("realm_remove", realm=name)

    async def add_alias(self, realm, alias):
        await self._request("realm_alias", realm=realm, alias=alias)

"""Embedded routers backed by the shared Rust runtime."""

import asyncio
import base64
import contextlib
import inspect
import logging
import re
import threading
import traceback

from . import _bridge as bridge
from ._transport import _AsyncResource, _Resource
from .async_client import AsyncClient
from .auth import AuthorizationRequest, AuthRequest, Credentials
from .client import Client
from .types import SessionDetails

_AUTH_METHODS = ["anonymous", "ticket", "wampcra", "cryptosign"]
# Matches how long the router waits for each handshake message.
_POLICY_TIMEOUT = 10


class _Policy(_Resource):
    """Asks the application for access decisions. Anything but a valid answer denies access."""

    def __init__(self, callback, decide, loop=None):
        if not callable(callback):
            raise TypeError("authenticator and authorizer must be callable")
        super().__init__(bridge.execute("callbacks_new", timeout=_POLICY_TIMEOUT))
        self._callback, self._decide, self._loop = callback, decide, loop
        self._waiting = set()
        threading.Thread(target=self._run, args=(self._handle,), daemon=True, name="xconn-policy").start()

    def _run(self, handle):
        while True:
            try:
                event = bridge.execute("callbacks_next", handle=handle)
            except RuntimeError:
                return
            if event is None:
                return
            # One thread each, so that a slow decision does not hold up the others.
            try:
                threading.Thread(target=self._respond, args=(handle, event), daemon=True).start()
            except RuntimeError:
                self._reply(handle, event, None)

    def _respond(self, handle, event):
        try:
            self._reply(handle, event, self._decide(self._ask, event["value"]))
        except BaseException as error:
            self._reply(handle, event, None)
            if self._handle:
                # The message may quote a credential, so log only where the error happened.
                logging.getLogger(__name__).error(
                    "XConn denied access because a callback failed with %s\n%s",
                    type(error).__name__,
                    "".join(traceback.format_tb(error.__traceback__)),
                )

    def _reply(self, handle, event, value):
        # The request may have timed out, or the router may have closed.
        with contextlib.suppress(RuntimeError):
            bridge.execute("callbacks_reply", handle=handle, id=event["id"], value=value)

    def _ask(self, request):
        answer = self._callback(request)
        if self._loop is None or not inspect.isawaitable(answer):
            return answer
        waiting = asyncio.run_coroutine_threadsafe(answer, self._loop)
        self._waiting.add(waiting)
        try:
            if not self._handle:
                raise RuntimeError("router closed")
            return waiting.result(_POLICY_TIMEOUT)
        finally:
            waiting.cancel()
            self._waiting.discard(waiting)

    def close(self):
        super().close()
        for waiting in list(self._waiting):
            waiting.cancel()


def _authenticate(ask, fields):
    request = AuthRequest(**fields)
    credentials = ask(request)
    if credentials is None:
        return None
    if not isinstance(credentials, Credentials):
        raise TypeError("an authenticator must return Credentials or None")
    return credentials._grant(request)


def _authorize(ask, fields):
    session = SessionDetails(fields["session_id"], fields["authid"], fields["authrole"], fields["realm"])
    allowed = ask(AuthorizationRequest(session, fields["action"], fields["uri"], fields["match"]))
    if not isinstance(allowed, bool):
        raise TypeError("an authorizer must return a bool")
    return allowed


def _authenticator(callback):
    return None if callback is None else _Policy(callback, _authenticate)


def _auth_methods(authenticator, methods):
    if methods is None:
        return _AUTH_METHODS
    if authenticator is None:
        raise ValueError("methods require an authenticator")
    methods = list(methods)
    if not methods or not set(methods) <= set(_AUTH_METHODS):
        raise ValueError(f"methods must be some of {', '.join(_AUTH_METHODS)}")
    return methods


def _server_auth(router):
    if router._authenticator is None:
        return {}
    return {"server_auth": {"methods": router._methods, "callback": router._authenticator._handle}}


def _decode_pem(option, value, label):
    # A strict encoding error would hold the value, which may be a private key.
    data = value.encode(errors="replace") if isinstance(value, str) else value
    blocks = re.findall(rb"-----BEGIN (%b)-----(.*?)-----END \1-----" % label, data, re.DOTALL)
    try:
        der = [base64.b64decode(b"".join(body.split()), validate=True) for _, body in blocks]
    except ValueError:
        der = []
    if not der or len(der) != len(re.findall(rb"-----BEGIN %b-----" % label, data)):
        raise ValueError(f"{option} must be PEM data, and a private key must not be encrypted")
    return der


def _listen_request(router, address, transport, certificate, private_key, path):
    """Choose the native method and its fields. An option that the transport would ignore is an error."""
    fields = {"address": address, **_server_auth(router)}
    if transport != "webtransport" and path is not None:
        raise ValueError("path requires the webtransport transport")
    if transport not in ("quic", "webtransport"):
        if certificate is not None or private_key is not None:
            raise ValueError("certificate and private_key require the quic or webtransport transport")
        return "listen", {"transport": transport, **fields}

    if (certificate is None) != (private_key is None):
        raise ValueError("certificate and private_key must be set together")
    if certificate is not None:
        fields["certificates"] = _decode_pem("certificate", certificate, b"CERTIFICATE")
        fields["private_key"] = _decode_pem("private_key", private_key, b"(?:RSA |EC )?PRIVATE KEY")[0]
    if transport == "webtransport":
        if certificate is None or path is None:
            raise ValueError("webtransport requires a certificate, private_key and path")
        fields["path"] = path
    return f"{transport}_listen", fields


@contextlib.contextmanager
def _authorizer(router, realm, callback, loop=None):
    if callback is None:
        yield {}
        return
    policy = _Policy(callback, _authorize, loop)
    try:
        yield {"callback": policy._handle, "message": False}
    except BaseException:
        policy.close()
        raise
    router._authorizers[realm] = policy
    if not router._handle:
        policy.close()


@contextlib.contextmanager
def _release_authorizer(router, realm):
    policy = router._authorizers.pop(realm, None)
    try:
        yield
    finally:
        # An alias may still use it.
        if policy is not None and policy not in router._authorizers.values():
            policy.close()


@contextlib.contextmanager
def _share_authorizer(router, realm, alias):
    policy = router._authorizers.get(realm)
    if policy is None or alias in router._authorizers:
        yield
        return
    # Record the alias first, so that removing the realm meanwhile does not close its authorizer.
    router._authorizers[alias] = policy
    try:
        yield
    except BaseException:
        with _release_authorizer(router, alias):
            raise


def _close_policies(router):
    for policy in [router._authenticator, *list(router._authorizers.values())]:
        if policy is not None:
            policy.close()


def _permissions(permissions):
    return [permission._fields() for permission in permissions]


def _realm_config(meta, disclose_caller, disclose_publisher, roles, authorizer):
    config = {"meta": meta, "disclose_caller": disclose_caller, "disclose_publisher": disclose_publisher}
    if roles is not None or authorizer is not None:
        # The default roles allow everything, so any access control replaces them.
        config["default_roles"] = False
        config["roles"] = [
            {"name": name, "permissions": _permissions(permissions)} for name, permissions in (roles or {}).items()
        ]
    return config


def _connect_local(client, router, realm, authid, authrole):
    fields = {"handle": router._handle, "realm": realm, "authid": authid, "authrole": authrole}
    # A session in the same process does not support pings, and a failed ping would close it.
    fields["ping_interval"] = None
    return client._connect_native("connect_internal", fields)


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

    def _start_close(self):
        handle, self._handle = self._handle, 0
        if handle:
            self._closing = bridge.start("close", handle=handle)

    async def close(self):
        # A QUIC or WebTransport listener takes a moment to tell its clients, so do not hold up the event loop.
        self._start_close()
        await bridge.finish(self._closing)
        self._listeners.discard(self)


class Router(_Resource):
    def __init__(self, authenticator=None, *, methods=None):
        self._methods = _auth_methods(authenticator, methods)
        self._authenticator = _authenticator(authenticator)
        super().__init__(bridge.execute("router_new"))
        self._listeners = set()
        self._authorizers = {}

    def add_realm(
        self, name, *, meta=False, disclose_caller=False, disclose_publisher=False, roles=None, authorizer=None
    ):
        config = _realm_config(meta, disclose_caller, disclose_publisher, roles, authorizer)
        with _authorizer(self, name, authorizer) as fields:
            self._request("realm_add", realm=name, config={**config, **fields})

    def has_realm(self, name):
        return self._request("realm_has", realm=name)

    def remove_realm(self, name):
        with _release_authorizer(self, name):
            self._request("realm_remove", realm=name)

    def add_alias(self, realm, alias):
        with _share_authorizer(self, realm, alias):
            self._request("realm_alias", realm=realm, alias=alias)

    def add_role(self, realm, name, permissions):
        self._request("role_add", realm=realm, name=name, permissions=_permissions(permissions))

    def has_role(self, realm, name):
        return self._request("role_has", realm=realm, name=name)

    def remove_role(self, realm, name):
        self._request("role_remove", realm=realm, name=name)

    def connect(self, realm, authid, authrole, serializer=None):
        return _connect_local(Client(serializer=serializer), self, realm, authid, authrole)

    def listen(self, address, transport="websocket", *, certificate=None, private_key=None, path=None):
        method, fields = _listen_request(self, address, transport, certificate, private_key, path)
        listener = Listener(self._request(method, **fields), self._listeners)
        if not self._handle:
            listener.close()
            raise RuntimeError("router closed while starting a listener")
        return listener

    def close(self):
        super().close()
        _close_policies(self)
        for listener in list(self._listeners):
            listener.close()


class AsyncRouter(_AsyncResource):
    def __init__(self, authenticator=None, *, methods=None):
        self._methods = _auth_methods(authenticator, methods)
        self._authenticator = _authenticator(authenticator)
        # Creating a router does no I/O, so it does not hold up the event loop.
        super().__init__(bridge.execute("router_new"))
        self._listeners = set()
        self._authorizers = {}
        self._changes = set()

    async def _change(self, manager, method, **fields):
        async def change():
            with manager as extra:
                if extra:
                    fields["config"].update(extra)
                await self._request(method, **fields)

        # Finish even if the caller is cancelled, so that the authorizers still match the realms.
        task = asyncio.create_task(change())
        self._changes.add(task)
        task.add_done_callback(self._changes.discard)
        await asyncio.shield(task)

    async def add_realm(
        self, name, *, meta=False, disclose_caller=False, disclose_publisher=False, roles=None, authorizer=None
    ):
        config = _realm_config(meta, disclose_caller, disclose_publisher, roles, authorizer)
        manager = _authorizer(self, name, authorizer, asyncio.get_running_loop())
        await self._change(manager, "realm_add", realm=name, config=config)

    async def has_realm(self, name):
        return await self._request("realm_has", realm=name)

    async def remove_realm(self, name):
        await self._change(_release_authorizer(self, name), "realm_remove", realm=name)

    async def add_alias(self, realm, alias):
        await self._change(_share_authorizer(self, realm, alias), "realm_alias", realm=realm, alias=alias)

    async def add_role(self, realm, name, permissions):
        await self._request("role_add", realm=realm, name=name, permissions=_permissions(permissions))

    async def has_role(self, realm, name):
        return await self._request("role_has", realm=realm, name=name)

    async def remove_role(self, realm, name):
        await self._request("role_remove", realm=realm, name=name)

    async def connect(self, realm, authid, authrole, serializer=None):
        return await _connect_local(AsyncClient(serializer=serializer), self, realm, authid, authrole)

    async def listen(self, address, transport="websocket", *, certificate=None, private_key=None, path=None):
        if self._authenticator is not None:
            self._authenticator._loop = asyncio.get_running_loop()
        method, fields = _listen_request(self, address, transport, certificate, private_key, path)
        listener = AsyncListener(await self._request(method, **fields), self._listeners)
        if not self._handle:
            await listener.close()
            raise RuntimeError("router closed while starting a listener")
        return listener

    async def close(self):
        await super().close()
        _close_policies(self)
        listeners = list(self._listeners)
        # Start them all first, so that cancelling this call leaves none open.
        for listener in listeners:
            listener._start_close()
        for listener in listeners:
            await listener.close()

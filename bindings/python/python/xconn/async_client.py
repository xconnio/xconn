"""Asyncio API: native futures wake the loop; handlers run on the Python side."""

import asyncio
import contextlib
import inspect
import itertools
import weakref
from typing import Any

from xconn import serializers

from . import _bridge as bridge
from .direct import DirectPaths, DirectPeer, StreamReference
from .discovery import AsyncDiscovery
from .guard import GuardRequest, SubscriptionGuard
from .history import HistoryRequest, historical_events
from .probe import Probe, ProbeRequest
from .requests import CallRequest, PublishRequest, RegisterRequest, SubscribeRequest
from .rpc_streams import AsyncRPCStream, Transfers, close_all, close_sources_async, has_sources
from .types import Event, Invocation, SessionDetails, TransportConfig


class Registration:
    def __init__(self, registration_id, session, token=None):
        self.registration_id, self._session, self._token = (
            registration_id,
            session,
            token,
        )

    async def unregister(self):
        await self._session._request("unregister", id=self.registration_id)
        self._session._callbacks.pop(self._token, None)


class Subscription:
    def __init__(self, subscription_id, session, token=None):
        self.subscription_id, self._session, self._token = (
            subscription_id,
            session,
            token,
        )

    async def unsubscribe(self):
        await self._session._request("unsubscribe", id=self.subscription_id, token=self._token)
        self._session._callbacks.pop(self._token, None)


class AsyncSession(DirectPaths):
    def discovery(self, prefix):
        return AsyncDiscovery(self, prefix)

    def __init__(self, base_session, config=None):
        self._base_session = None if isinstance(base_session, dict) else base_session
        callbacks = None

        if self._base_session is not None:
            response, callbacks = bridge.session_from_base(base_session, asynchronous=True)
        else:
            response = base_session

        self._config = TransportConfig() if config is None else config
        self._disconnect_callbacks = []
        self._host_callbacks = callbacks
        self._handle = response["handle"]
        self.transport = response.get("transport")
        self.details = SessionDetails(
            response["session_id"], response["authid"], response["authrole"], response.get("realm", "")
        )
        self._callbacks = {}
        self._streams = weakref.WeakValueDictionary()
        self._tasks = set()
        self._invocations = {}
        self._closing = False
        self._tokens = itertools.count(1)
        self._reader = asyncio.create_task(self._events())

    async def _request(self, method, **fields):
        return await bridge.execute_async(method, handle=self._handle, **fields)

    async def _events(self):
        try:
            while True:
                event = await self._request("next_event")

                if event is None:
                    break

                await self._dispatch_event(event)
        except RuntimeError as error:
            if not self._closing:
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "XConn event reader failed", "exception": error}
                )
        finally:
            close_all(self)
            self._callbacks.clear()
            if self._direct is not None:
                self._direct.close()
            for task in self._tasks:
                task.cancel()

            for callback in self._disconnect_callbacks:
                try:
                    result = callback()
                    if inspect.isawaitable(result):
                        await result
                except Exception as error:
                    asyncio.get_running_loop().call_exception_handler(
                        {"message": "XConn disconnect handler failed", "exception": error}
                    )

    async def _dispatch_event(self, event):
        if event["kind"] == "interrupt":
            task = self._invocations.get(event["id"])
            if task is not None:
                task.cancel()
            return

        callback = self._callbacks.get(event["token"])
        if callback is None:
            if event["kind"] == "invocation":
                try:
                    await self._request("reply", id=event["id"], error={"uri": "wamp.error.canceled"})
                except RuntimeError:
                    # The native invocation can disappear during cancellation.
                    pass
            return

        task = asyncio.create_task(self._dispatch(event, callback))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

        if event["kind"] == "invocation":
            self._invocations[event["id"]] = task
            task.add_done_callback(lambda done, key=event["id"]: self._invocations.pop(key, None))

    async def _dispatch(self, event, callback):
        transfers = Transfers(self)
        if event["kind"] == "invocation":
            value = Invocation(event["args"], event["kwargs"], event["details"])
            value._send_progress_fn = lambda a, kw: self._request(
                "invocation_progress", id=event["id"], args=a, kwargs=kw
            )
            value._open_stream = self._accept_stream
        else:
            value = Event(event["args"], event["kwargs"], event["details"])

        try:
            if inspect.iscoroutinefunction(callback):
                response = await callback(value)
            else:
                response = await asyncio.to_thread(callback, value)

            if event["kind"] == "event":
                return

            response = bridge.reply(response, progressive_input=bool(value.details.get("progress")))
            if self._offered_path(response.get("args"), response.get("kwargs")) not in (None, self._handle):
                raise ValueError("a result cannot carry a stream that was offered for a direct call")
            if has_sources(response.get("args")):
                response["args"] = await transfers.start_async(response["args"], self._handle)
        except asyncio.CancelledError:
            transfers.close()
            raise
        except Exception as error:  # User handler failures become WAMP ERROR replies.
            if event["kind"] == "event":
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "XConn event handler failed", "exception": error}
                )
                return

            response = bridge.failure(error)

        try:
            await self._request("reply", id=event["id"], **response)
        except RuntimeError:
            transfers.close()
        except (TypeError, ValueError, OverflowError) as error:  # The result has an unsupported value.
            transfers.close()
            await close_sources_async(response.get("kwargs"), response.get("args"))
            with contextlib.suppress(RuntimeError):
                await self._request("reply", id=event["id"], **bridge.failure(error))
        except asyncio.CancelledError:
            transfers.close()
            raise

    def call(self, procedure: str) -> CallRequest:
        return CallRequest(procedure, session=self)

    def register(self, procedure: str, invocation_handler) -> RegisterRequest:
        return RegisterRequest(procedure, invocation_handler, session=self)

    def publish(self, topic: str) -> PublishRequest:
        return PublishRequest(topic, session=self)

    def subscribe(self, topic: str, event_handler) -> SubscribeRequest:
        return SubscribeRequest(topic, event_handler, session=self)

    def guard_subscription(self, topic: str, handler) -> GuardRequest:
        """Prepare a guard that decides who may subscribe to a topic. It lasts until removed or disconnected.

        The handler gets a SubscriptionGuardRequest. Only a handler that returns True approves.
        """
        return GuardRequest(topic, handler, session=self)

    def probe(self, uri: str) -> Probe:
        """Check, wait for or watch the callees of a procedure or the subscribers of a topic."""
        return Probe(uri, session=self)

    def history(self, topic: str) -> HistoryRequest:
        """Prepare a read of a topic's event history. It needs no subscription."""
        return HistoryRequest(topic, session=self)

    async def _execute_history(self, req: HistoryRequest):
        return historical_events(await self._request("history", uri=req.topic, kwargs=req._filters))

    async def _execute_probe(self, req: ProbeRequest):
        return await self._request("probe", uri=req.uri, kind=req.kind)

    async def offer_stream(self, procedure: str | None = None) -> tuple[Any, AsyncRPCStream]:
        """Return a reference to pass as an RPC argument or result, and this end of its byte stream.

        With a procedure, the stream uses a direct connection if a call to it would.
        """
        path = self._handle if procedure is None else self._path_for(procedure)
        response = await bridge.execute_async("rpc_stream_offer", handle=path)
        return StreamReference(response["reference"], self._handle, path), AsyncRPCStream(response, self)

    async def _accept_stream(self, reference, path=None) -> AsyncRPCStream:
        response = await bridge.execute_async("rpc_stream_accept", handle=path or self._handle, reference=reference)
        return AsyncRPCStream(response, self)

    async def _execute_call(self, req: CallRequest):
        transfers, args = Transfers(self), req.arguments
        try:
            path = self._path_for(req.procedure, args, req.keyword_arguments)
            if has_sources(args):
                args = await transfers.start_async(args, path)
            result = bridge.result(
                await bridge.execute_async(
                    "call",
                    handle=path,
                    uri=req.procedure,
                    args=args,
                    kwargs=req.keyword_arguments,
                    options=req.request_options,
                )
            )
        except Exception as error:
            # Reading the source failed first, so the handler's error may only be a consequence.
            transfers.raise_error(error)
            raise
        finally:
            transfers.close()
            await close_sources_async(req.arguments, req.keyword_arguments)
        # The receiver took the end of a failed source for the end of its data.
        transfers.raise_error()
        result._open_stream = lambda reference: self._accept_stream(reference, path)
        return result

    async def _execute_register(self, req: RegisterRequest):
        return await self._register(req.procedure, req.handler, options=req.request_options)

    async def _execute_guard(self, req: GuardRequest):
        return SubscriptionGuard(await self._register(*req._asyncio()))

    async def _execute_publish(self, req: PublishRequest):
        try:
            return await self._publish(
                req.topic,
                args=req.arguments,
                kwargs=req.keyword_arguments,
                options=req.request_options,
            )
        finally:
            await close_sources_async(req.arguments, req.keyword_arguments)

    async def _execute_subscribe(self, req: SubscribeRequest):
        return await self._subscribe(req.topic, req.handler, options=req.request_options)

    async def _register(self, procedure, invocation_handler, options=None):
        if not callable(invocation_handler):
            raise TypeError("invocation handler must be callable")

        token = next(self._tokens)
        self._callbacks[token] = invocation_handler

        try:
            response = await self._request("register", uri=procedure, token=token, options=options)
            return Registration(response["id"], self, token)
        except BaseException:
            self._callbacks.pop(token, None)
            raise

    async def _subscribe(self, topic, event_handler, options=None):
        if not callable(event_handler):
            raise TypeError("event handler must be callable")

        token = next(self._tokens)
        self._callbacks[token] = event_handler

        try:
            response = await self._request("subscribe", uri=topic, token=token, options=options)
            return Subscription(response["id"], self, token)
        except BaseException:
            self._callbacks.pop(token, None)
            raise

    async def _publish(self, topic, args=None, kwargs=None, options=None):
        await self._request("publish", uri=topic, args=args, kwargs=kwargs, options=options)

    async def leave(self):
        try:
            await self._request("leave")
        finally:
            await self.close()

    async def close(self):
        self._closing = True

        if self._host_callbacks is not None and self._base_session is not None and self._host_callbacks.claim_close():
            await self._base_session.close()

        if self._direct is not None:
            self._direct.close()

        await self._request("close")

        if self._reader is not asyncio.current_task():
            await asyncio.wait_for(asyncio.shield(self._reader), self._config.close_timeout)

        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)

        if self._host_callbacks is not None:
            await asyncio.to_thread(self._host_callbacks.close)
            self._host_callbacks = None

    async def ping(self, timeout=10):
        if self._base_session is not None:
            return await self._base_session.transport.ping(timeout)

        return await self._request("ping", timeout=timeout)

    def _connected(self):
        return not self._reader.done()

    def _on_disconnect(self, callback):
        if callback is not None:
            self._disconnect_callbacks.append(callback)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()


class AsyncClient:
    def __init__(self, authenticator=None, serializer=None, config=None, transport_pool=None):
        self.transport_pool = transport_pool
        self.authenticator = authenticator
        self.serializer = serializers.MsgPackSerializer() if serializer is None else serializer
        self.config = TransportConfig() if config is None else config

    async def connect(self, uri, realm, connect_callback=None, disconnect_callback=None):
        return await self._connect_native(
            "connect", {"uri": uri, "realm": realm}, connect_callback, disconnect_callback
        )

    async def _connect_native(
        self, method, fields, connect_callback=None, disconnect_callback=None, session_factory=AsyncSession
    ):
        if method == "connect" and self.transport_pool is not None:
            fields["transport_pool"] = self.transport_pool._handle
        if self.config.tcp_nodelay:
            raise NotImplementedError("tcp_nodelay configuration is not exposed by the native binding yet")

        fields = {
            "open_timeout": self.config.open_timeout,
            "ping_interval": self.config.ping_interval,
            "ping_timeout": self.config.ping_timeout,
            **fields,
        }
        direct = self.config.direct if method == "connect" else None
        if direct is not None and direct.ice_servers is None:
            fields["direct"] = {}  # Looks up the default server while the hub connection opens.
        callbacks = None

        try:
            if self.authenticator is not None or bridge.custom_serializer(self.serializer):
                callbacks = bridge.AuthCallbacks(self.authenticator, self.serializer)

            response = await bridge.execute_async(
                method,
                **fields,
                auth=callbacks.fields() if callbacks else bridge.credentials(self.authenticator),
                serializer=bridge.serializer_fields(self.serializer, callbacks),
            )
            session = session_factory(response, self.config)

            if bridge.custom_serializer(self.serializer):
                session._host_callbacks = callbacks
                callbacks = None

            session._on_disconnect(disconnect_callback)

            if direct is not None:
                session._direct = DirectPeer(session, direct, self.authenticator, self.serializer)

            if connect_callback is not None:
                try:
                    result = connect_callback()
                    if inspect.isawaitable(result):
                        await result
                except BaseException:
                    await session.close()
                    raise

            return session
        except BaseException as error:
            if callbacks is not None and callbacks.error is not None:
                raise callbacks.error from error

            raise
        finally:
            if callbacks is not None:
                await asyncio.to_thread(callbacks.close)


async def connect(
    uri, realm, authenticator=None, serializer=None, config=None, connect_callback=None, disconnect_callback=None
):
    return await AsyncClient(authenticator, serializer, config).connect(
        uri, realm, connect_callback, disconnect_callback
    )


async def connect_anonymous(uri, realm):
    return await AsyncClient().connect(uri, realm)

"""Blocking Python API. Callbacks run in a Python worker pool, outside Rust."""

import collections
import contextlib
import itertools
import logging
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from xconn import serializers

from . import _bridge as bridge
from .direct import DirectPaths, DirectPeer, StreamReference
from .discovery import Discovery
from .guard import GuardRequest, SubscriptionGuard
from .history import HistoryRequest, historical_events
from .probe import Probe, ProbeRequest
from .requests import CallRequest, PublishRequest, RegisterRequest, SubscribeRequest
from .rpc_streams import RPCStream, Transfers, close_all, close_sources, has_sources
from .types import Event, Invocation, SessionDetails, TransportConfig


class Registration:
    def __init__(self, registration_id, session, token=None):
        self.registration_id, self._session, self._token = (
            registration_id,
            session,
            token,
        )

    def unregister(self):
        self._session._request("unregister", id=self.registration_id)
        self._session._callbacks.pop(self._token, None)


class Subscription:
    def __init__(self, subscription_id, session, token=None):
        self.subscription_id, self._session, self._token = (
            subscription_id,
            session,
            token,
        )

    def unsubscribe(self):
        self._session._request("unsubscribe", id=self.subscription_id, token=self._token)
        self._session._callbacks.pop(self._token, None)


class Session(DirectPaths):
    def discovery(self, prefix):
        return Discovery(self, prefix)

    def __init__(self, base_session, config=None):
        self._base_session = None if isinstance(base_session, dict) else base_session
        callbacks = None

        if self._base_session is not None:
            response, callbacks = bridge.session_from_base(base_session, asynchronous=False)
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
        self._callbacks, self._invocations = {}, {}
        self._streams = weakref.WeakValueDictionary()
        self._tokens = itertools.count(1)
        self._executor = ThreadPoolExecutor(thread_name_prefix="xconn-handler")
        self._queues, self._queues_lock = {}, threading.Lock()
        self._stopped = threading.Event()
        self._reader = threading.Thread(target=self._events, daemon=True, name="xconn-events")
        self._reader.start()

    def _request(self, method, **fields):
        return bridge.execute(method, handle=self._handle, **fields)

    def _events(self):
        try:
            while True:
                event = self._request("next_event")

                if event is None:
                    break

                if event["kind"] == "interrupt":
                    # An interrupt ends the whole call, including progressive invocations
                    # still queued, whose own interrupts may arrive after they start.
                    interrupted = self._invocations.get(event["id"])

                    if interrupted is not None:
                        for invocation in list(self._invocations.values()):
                            if invocation._request == interrupted._request:
                                invocation._cancelled = True

                    continue

                callback = self._callbacks.get(event["token"])

                if callback is None and event["kind"] == "invocation":
                    try:
                        self._request("reply", id=event["id"], error={"uri": "wamp.error.canceled"})
                    except RuntimeError:
                        pass

                if callback is not None:
                    if event["kind"] == "invocation":
                        inv = Invocation(event["args"], event["kwargs"], event["details"])
                        inv._send_progress_fn = lambda a, kw, invocation_id=event["id"]: self._request(
                            "invocation_progress", id=invocation_id, args=a, kwargs=kw
                        )
                        inv._request = event["request"]
                        inv._open_stream = self._accept_stream
                        self._invocations[event["id"]] = inv

                    self._submit(event, callback)
        except RuntimeError:
            pass
        finally:
            close_all(self)
            self._callbacks.clear()
            if self._direct is not None:
                self._direct.close()
            # Drop handlers not yet started, as shutting down the pool does for its own queue.
            with self._queues_lock:
                for queue in self._queues.values():
                    queue.clear()

            self._executor.shutdown(wait=False, cancel_futures=True)
            self._stopped.set()

            for callback in self._disconnect_callbacks:
                try:
                    callback()
                except Exception:
                    logging.getLogger(__name__).exception("XConn disconnect handler failed")

    def _submit(self, event, callback):
        # One subscription's events, and one call's progressive invocations, run
        # one at a time in arrival order; other work runs concurrently.
        key = ("event", event["token"]) if event["kind"] == "event" else ("call", event["request"])
        with self._queues_lock:
            # A key stays queued while its drain runs, even with nothing left in it.
            queue = self._queues.get(key)
            if queue is not None:
                queue.append((event, callback))
                return

            self._queues[key] = collections.deque([(event, callback)])

        self._executor.submit(self._drain, key)

    def _drain(self, key):
        finished = False
        try:
            while True:
                with self._queues_lock:
                    queue = self._queues[key]
                    if not queue:
                        del self._queues[key]
                        finished = True
                        return

                    event, callback = queue.popleft()

                try:
                    self._dispatch(event, callback)
                except Exception:
                    logging.getLogger(__name__).exception("XConn handler dispatch failed")
        finally:
            # A BaseException such as SystemExit must not strand the rest of the queue.
            if not finished:
                try:
                    self._executor.submit(self._drain, key)
                except RuntimeError:
                    pass  # The session ended and its pool shut down.

    def _dispatch(self, event, callback):
        if event["kind"] == "event":
            try:
                callback(Event(event["args"], event["kwargs"], event["details"]))
            except Exception:
                logging.getLogger(__name__).exception("XConn event handler failed")

            return

        invocation, transfers = self._invocations[event["id"]], Transfers(self)

        if invocation.cancelled:
            self._invocations.pop(event["id"], None)
            return

        try:
            response = bridge.reply(callback(invocation), progressive_input=bool(invocation.details.get("progress")))
            if self._offered_path(response.get("args"), response.get("kwargs")) not in (None, self._handle):
                raise ValueError("a result cannot carry a stream that was offered for a direct call")
            if has_sources(response.get("args")):
                response["args"] = transfers.start(response["args"], self._handle)
        except Exception as error:  # User handler failures become WAMP ERROR replies.
            response = bridge.failure(error)
        finally:
            self._invocations.pop(event["id"], None)

        try:
            self._request("reply", id=event["id"], **response)
        except RuntimeError:
            transfers.close()  # Cancellation or disconnect can finish the invocation first.
        except (TypeError, ValueError, OverflowError) as error:  # The result has an unsupported value.
            transfers.close()
            close_sources(response.get("kwargs"), response.get("args"))
            with contextlib.suppress(RuntimeError):
                self._request("reply", id=event["id"], **bridge.failure(error))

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

    def _execute_history(self, req: HistoryRequest):
        return historical_events(self._request("history", uri=req.topic, kwargs=req._filters))

    def _execute_probe(self, req: ProbeRequest):
        return self._request("probe", uri=req.uri, kind=req.kind)

    def offer_stream(self, procedure: str | None = None) -> tuple[Any, RPCStream]:
        """Return a reference to pass as an RPC argument or result, and this end of its byte stream.

        With a procedure, the stream uses a direct connection if a call to it would.
        """
        path = self._handle if procedure is None else self._path_for(procedure)
        response = bridge.execute("rpc_stream_offer", handle=path)
        return StreamReference(response["reference"], self._handle, path), RPCStream(response, self)

    def _accept_stream(self, reference, path=None) -> RPCStream:
        response = bridge.execute("rpc_stream_accept", handle=path or self._handle, reference=reference)
        return RPCStream(response, self)

    def _execute_call(self, req: CallRequest):
        transfers, args = Transfers(self), req.arguments
        try:
            path = self._path_for(req.procedure, args, req.keyword_arguments)
            if has_sources(args):
                args = transfers.start(args, path)
            result = bridge.result(
                bridge.execute(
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
            close_sources(req.arguments, req.keyword_arguments)
        # The receiver took the end of a failed source for the end of its data.
        transfers.raise_error()
        result._open_stream = lambda reference: self._accept_stream(reference, path)
        return result

    def _execute_register(self, req: RegisterRequest):
        return self._register(req.procedure, req.handler, options=req.request_options)

    def _execute_guard(self, req: GuardRequest):
        return SubscriptionGuard(self._register(*req._blocking()))

    def _execute_publish(self, req: PublishRequest):
        try:
            return self._publish(
                req.topic,
                args=req.arguments,
                kwargs=req.keyword_arguments,
                options=req.request_options,
            )
        finally:
            close_sources(req.arguments, req.keyword_arguments)

    def _execute_subscribe(self, req: SubscribeRequest):
        return self._subscribe(req.topic, req.handler, options=req.request_options)

    def _register(self, procedure, invocation_handler, options=None):
        if not callable(invocation_handler):
            raise TypeError("invocation handler must be callable")

        token = next(self._tokens)
        self._callbacks[token] = invocation_handler

        try:
            response = self._request("register", uri=procedure, token=token, options=options)
            return Registration(response["id"], self, token)
        except BaseException:
            self._callbacks.pop(token, None)
            raise

    def _subscribe(self, topic, event_handler, options=None):
        if not callable(event_handler):
            raise TypeError("event handler must be callable")

        token = next(self._tokens)
        self._callbacks[token] = event_handler

        try:
            response = self._request("subscribe", uri=topic, token=token, options=options)
            return Subscription(response["id"], self, token)
        except BaseException:
            self._callbacks.pop(token, None)
            raise

    def _publish(self, topic, args=None, kwargs=None, options=None):
        self._request("publish", uri=topic, args=args, kwargs=kwargs, options=options)

    def leave(self):
        try:
            self._request("leave")
        finally:
            self.close()

    def close(self):
        if self._host_callbacks is not None and self._base_session is not None and self._host_callbacks.claim_close():
            self._base_session.close()

        if self._direct is not None:
            self._direct.close()

        self._request("close")
        self._stopped.wait(self._config.close_timeout)

        if self._host_callbacks is not None:
            self._host_callbacks.close()
            self._host_callbacks = None

    def ping(self, timeout=10):
        if self._base_session is not None:
            return self._base_session.transport.ping(timeout)

        return self._request("ping", timeout=timeout)

    def _connected(self):
        return not self._stopped.is_set()

    def _on_disconnect(self, callback):
        if callback is not None:
            self._disconnect_callbacks.append(callback)

    def run_forever(self):
        try:
            self._stopped.wait()
        except KeyboardInterrupt:
            self.leave()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class TransportPool:
    """Share secure multiplexed connections across clients on one network."""

    def __init__(self):
        self._handle = bridge.execute("transport_pool_new")["handle"]

    def close(self):
        bridge.execute("close", handle=self._handle)


class Client:
    def __init__(self, authenticator=None, serializer=None, config=None, transport_pool=None):
        self.transport_pool = transport_pool
        self.authenticator = authenticator
        self.serializer = serializers.MsgPackSerializer() if serializer is None else serializer
        self.config = TransportConfig() if config is None else config

    def connect(self, uri, realm, connect_callback=None, disconnect_callback=None):
        return self._connect_native("connect", {"uri": uri, "realm": realm}, connect_callback, disconnect_callback)

    def _connect_native(self, method, fields, connect_callback=None, disconnect_callback=None, session_factory=Session):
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

            response = bridge.execute(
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
                    connect_callback()
                except BaseException:
                    session.close()
                    raise

            return session
        except BaseException as error:
            if callbacks is not None and callbacks.error is not None:
                raise callbacks.error from error

            raise
        finally:
            if callbacks is not None:
                callbacks.close()


def connect_anonymous(uri, realm):
    return Client().connect(uri, realm)


def connect(
    uri, realm, authenticator=None, serializer=None, config=None, connect_callback=None, disconnect_callback=None
):
    return Client(authenticator, serializer, config).connect(uri, realm, connect_callback, disconnect_callback)

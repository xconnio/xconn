from __future__ import annotations

import asyncio
import inspect
import math
from collections.abc import Callable
from fractions import Fraction
from typing import Any

from . import _bridge as bridge
from .rpc_streams import close_sources, close_sources_async
from .types import InvokeOptions


def is_coroutine_handler(handler) -> bool:
    return inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(type(handler).__call__)


async def call_handler(handler, value):
    """Call an ordinary or coroutine handler without blocking the event loop."""
    if inspect.iscoroutinefunction(handler):
        return await handler(value)
    result = await asyncio.to_thread(handler, value)
    return await result if inspect.isawaitable(result) else result


class _Request:
    _execute_method: str

    def __init__(self, session):
        self._session = session
        self._completion: asyncio.Task | None = None
        self._streaming = False
        self._sent = False

    def _executor(self):
        if self._session is None:
            raise RuntimeError(f"{type(self).__name__} is not attached to a session")
        return getattr(self._session, self._execute_method)

    async def _complete(self, execute):
        if self._streaming:
            raise RuntimeError("Request already started with stream()")
        if self._completion is None:
            self._completion = asyncio.create_task(execute(self))
        return await self._completion

    def send(self):
        execute = self._executor()
        if inspect.iscoroutinefunction(execute):
            return self._complete(execute)
        if self._streaming:
            raise RuntimeError("Request already started with stream()")
        self._sent = True
        return execute(self)

    def __await__(self):
        execute = self._executor()
        if not inspect.iscoroutinefunction(execute):
            raise TypeError("Use send() for a blocking session; await requires AsyncSession")
        return self._complete(execute).__await__()


class CallRequest(_Request):
    _execute_method = "_execute_call"

    def __init__(self, procedure: str, session=None):
        self.procedure = procedure
        super().__init__(session)
        self._args: list[Any] | None = None
        self._kwargs: dict[str, Any] | None = None
        self._options: dict[str, Any] = {}

    @property
    def arguments(self) -> list[Any] | None:
        return self._args

    @property
    def keyword_arguments(self) -> dict[str, Any] | None:
        return self._kwargs

    @property
    def request_options(self) -> dict[str, Any] | None:
        return self._options if self._options else None

    def arg(self, val: Any) -> CallRequest:
        if self._args is None:
            self._args = []

        self._args.append(val)
        return self

    def args(self, *vals: Any) -> CallRequest:
        if self._args is None:
            self._args = []

        self._args.extend(vals)
        return self

    def kwarg(self, key: str, val: Any) -> CallRequest:
        if self._kwargs is None:
            self._kwargs = {}

        self._kwargs[key] = val
        return self

    def kwargs(self, **kwargs: Any) -> CallRequest:
        if self._kwargs is None:
            self._kwargs = {}

        self._kwargs.update(kwargs)
        return self

    def option(self, key: str, val: Any) -> CallRequest:
        self._options[key] = val
        return self

    def options(self, **options: Any) -> CallRequest:
        self._options.update(options)
        return self

    def call_timeout(self, seconds: float) -> CallRequest:
        """Ask the router to end the call with wamp.error.timeout after this time, rounded up to a millisecond.

        Zero sets no limit. This does not limit how long the caller waits for a reply.
        """
        if not 0 <= seconds < math.inf:
            raise ValueError("call timeout must be a finite number of seconds, 0 or more")

        # Exact, because 1.1 * 1000 is slightly more than 1100 and Decimal rounds to the ambient context.
        return self.option("timeout", math.ceil(Fraction(str(float(seconds))) * 1000))

    def stream(self, *, progressive_input=False, progressive_results=True, buffer_size=32, timeout=None):
        """Open an RPC with independently configurable progressive input and results."""
        from .call import Call

        if self._session is None:
            raise RuntimeError("CallRequest is not attached to a session")

        if not isinstance(progressive_input, bool):
            raise TypeError("progressive_input must be a boolean")

        if not isinstance(progressive_results, bool):
            raise TypeError("progressive_results must be a boolean")

        if type(buffer_size) is not int or not 1 <= buffer_size <= 65536:
            raise ValueError("result buffer size must be between 1 and 65536")

        if timeout is not None:
            if not isinstance(timeout, (int, float)) or isinstance(timeout, bool):
                raise TypeError("timeout must be a number or None")
            # The runtime converts seconds to f64 before constructing a Rust Duration.
            if not 0 <= timeout < 2**64 or float(timeout) >= 2**64:
                raise ValueError("invalid timeout")

        fields = dict(
            uri=self.procedure,
            args=self.arguments,
            kwargs=self.keyword_arguments,
            options=self.request_options,
            progressive_input=progressive_input,
            progressive_results=progressive_results,
            buffer_size=buffer_size,
            timeout=timeout,
        )

        if inspect.iscoroutinefunction(self._session._request):
            return self._open_stream(fields)

        self._start_stream()
        try:
            path = self._session._path_for(self.procedure, self.arguments, self.keyword_arguments)
            return Call(bridge.execute("stream_open", handle=path, **fields)["handle"])
        finally:
            close_sources(self.arguments, self.keyword_arguments)

    def _start_stream(self):
        if self._streaming or self._sent or self._completion is not None:
            raise RuntimeError("Request already started")
        self._streaming = True

    async def _open_stream(self, fields):
        from .call import open_async

        self._start_stream()
        try:
            return await open_async(self._session, fields)
        finally:
            await close_sources_async(self.arguments, self.keyword_arguments)


class RegisterRequest(_Request):
    _execute_method = "_execute_register"

    def __init__(self, procedure: str, handler: Callable, session=None):
        self.procedure = procedure
        self.handler = handler
        super().__init__(session)
        self._options: dict[str, Any] = {}

    @property
    def request_options(self) -> dict[str, Any] | None:
        return self._options if self._options else None

    def option(self, key: str, val: Any) -> RegisterRequest:
        self._options[key] = val
        return self

    def options(self, **options: Any) -> RegisterRequest:
        self._options.update(options)
        return self

    def prefix(self) -> RegisterRequest:
        """Register for every procedure that starts with the URI."""
        return self.option("match", "prefix")

    def wildcard(self) -> RegisterRequest:
        """Register for every procedure that matches the URI, in which an empty component matches any."""
        return self.option("match", "wildcard")

    def invoke(self, policy: InvokeOptions | str) -> RegisterRequest:
        """Let several sessions register the procedure and choose which one gets each call.

        Every session must use the same policy. The default, InvokeOptions.SINGLE, allows one session.
        """
        return self.option("invoke", InvokeOptions(policy).value)


class PublishRequest(_Request):
    _execute_method = "_execute_publish"

    def __init__(self, topic: str, session=None):
        self.topic = topic
        super().__init__(session)
        self._args: list[Any] | None = None
        self._kwargs: dict[str, Any] | None = None
        self._options: dict[str, Any] = {}

    @property
    def arguments(self) -> list[Any] | None:
        return self._args

    @property
    def keyword_arguments(self) -> dict[str, Any] | None:
        return self._kwargs

    @property
    def request_options(self) -> dict[str, Any] | None:
        return self._options if self._options else None

    def arg(self, val: Any) -> PublishRequest:
        if self._args is None:
            self._args = []

        self._args.append(val)
        return self

    def args(self, *vals: Any) -> PublishRequest:
        if self._args is None:
            self._args = []

        self._args.extend(vals)
        return self

    def kwarg(self, key: str, val: Any) -> PublishRequest:
        if self._kwargs is None:
            self._kwargs = {}

        self._kwargs[key] = val
        return self

    def kwargs(self, **kwargs: Any) -> PublishRequest:
        if self._kwargs is None:
            self._kwargs = {}

        self._kwargs.update(kwargs)
        return self

    def option(self, key: str, val: Any) -> PublishRequest:
        self._options[key] = val
        return self

    def options(self, **options: Any) -> PublishRequest:
        self._options.update(options)
        return self

    def acknowledge(self, val: bool) -> PublishRequest:
        """Ask the router to confirm the event, so that a refused publish raises an error."""
        return self.option("acknowledge", val)

    def exclude_me(self, val: bool) -> PublishRequest:
        """Set whether to leave out this session if it subscribes to the topic, which is the default."""
        return self.option("exclude_me", val)

    def disclose_me(self, val: bool) -> PublishRequest:
        """Ask the router to tell subscribers who published the event."""
        return self.option("disclose_me", val)


class SubscribeRequest(_Request):
    _execute_method = "_execute_subscribe"

    def __init__(self, topic: str, handler: Callable, session=None):
        self.topic = topic
        self.handler = handler
        super().__init__(session)
        self._options: dict[str, Any] = {}

    @property
    def request_options(self) -> dict[str, Any] | None:
        return self._options if self._options else None

    def option(self, key: str, val: Any) -> SubscribeRequest:
        self._options[key] = val
        return self

    def options(self, **options: Any) -> SubscribeRequest:
        self._options.update(options)
        return self

    def prefix(self) -> SubscribeRequest:
        """Subscribe to every topic that starts with the URI."""
        return self.option("match", "prefix")

    def wildcard(self) -> SubscribeRequest:
        """Subscribe to every topic that matches the URI, in which an empty component matches any."""
        return self.option("match", "wildcard")

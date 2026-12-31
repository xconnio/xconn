"""Guards that decide who may subscribe to a topic."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from . import _bridge as bridge
from .requests import _Request, call_handler, is_coroutine_handler
from .types import Result

PROCEDURE = "io.xconn.guard.subscription."


@dataclass(frozen=True)
class SubscriptionGuardRequest:
    """A subscription to decide on. The router supplies the identity, so the subscriber cannot forge it."""

    topic: str
    session_id: int
    authid: str
    authrole: str


class SubscriptionGuard:
    """A declared guard. It stays active if this object is dropped."""

    def __init__(self, registration):
        self._registration = registration

    def remove(self):
        """Stop guarding. With an AsyncSession, await the result.

        The router rejects new subscriptions to the topics until another guard is available, and
        keeps approved ones.
        """
        return self._registration.unregister()


class GuardRequest(_Request):
    """Declares a guard for one exact topic, unless prefix() or wildcard() is set."""

    _execute_method = "_execute_guard"

    def __init__(self, topic: str, handler: Callable[[SubscriptionGuardRequest], bool | Awaitable[bool]], session=None):
        if not callable(handler):
            raise TypeError("subscription guard handler must be callable")
        self.topic = topic
        self.handler = handler
        self.match = "exact"
        super().__init__(session)

    def prefix(self) -> GuardRequest:
        """Guard every topic that starts with the URI."""
        self.match = "prefix"
        return self

    def wildcard(self) -> GuardRequest:
        """Guard every topic that matches the URI, in which an empty component matches any."""
        self.match = "wildcard"
        return self

    def _registration(self, decide):
        return PROCEDURE + self.topic, decide, {"match": self.match}

    def _blocking(self):
        if is_coroutine_handler(self.handler):
            raise TypeError("a coroutine handler needs an AsyncSession")
        return self._registration(lambda invocation: _reply(self.handler(_request(invocation))))

    def _asyncio(self):
        async def decide(invocation):
            return _reply(await call_handler(self.handler, _request(invocation)))

        return self._registration(decide)


def _request(invocation):
    fields = bridge.execute("guard_request", kwargs=invocation.kwargs)
    return SubscriptionGuardRequest(fields["topic"], fields["session"], fields["authid"], fields["authrole"])


def _reply(decision):
    # Other true values, such as a forgotten coroutine, must not approve.
    return Result([decision is True])

"""Reads of the events that the router kept for a topic."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .exception import ProtocolError
from .payload import Payload
from .requests import _Request


@dataclass
class HistoricalEvent(Payload):
    """An event kept by the router. The publisher fields are None unless the publisher was disclosed."""

    publication: int
    topic: str
    timestamp: datetime  # When the router received it, in UTC with millisecond precision.
    args: list[Any]
    kwargs: dict[str, Any]
    publisher: int | None = None  # The session ID.
    publisher_authid: str | None = None
    publisher_authrole: str | None = None


def historical_events(events) -> list[HistoricalEvent]:
    try:
        # Python 3.10 cannot parse the Z suffix.
        return [
            HistoricalEvent(**{**event, "timestamp": datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))})
            for event in events
        ]
    except ValueError as error:
        raise ProtocolError("invalid event history result") from error


class HistoryRequest(_Request):
    """Reads the events the router kept for a topic. An event must match every filter set."""

    _execute_method = "_execute_history"

    def __init__(self, topic: str, session=None):
        self.topic = topic
        super().__init__(session)
        self._filters: dict[str, Any] = {}

    def _filter(self, key: str, value: Any) -> HistoryRequest:
        self._filters[key] = value
        return self

    def _time_filter(self, key: str, time: datetime) -> HistoryRequest:
        # Like the datetime module, this takes a time without a time zone as local time.
        return self._filter(key, time.astimezone(timezone.utc).isoformat())

    def limit(self, limit: int) -> HistoryRequest:
        """Return at most this many events."""
        return self._filter("limit", limit)

    def reverse(self, reverse: bool) -> HistoryRequest:
        """Set whether to return the newest events first."""
        return self._filter("reverse", reverse)

    def from_time(self, time: datetime) -> HistoryRequest:
        """Return events published at or after this time."""
        return self._time_filter("from_time", time)

    def after_time(self, time: datetime) -> HistoryRequest:
        """Return events published after this time."""
        return self._time_filter("after_time", time)

    def before_time(self, time: datetime) -> HistoryRequest:
        """Return events published before this time."""
        return self._time_filter("before_time", time)

    def until_time(self, time: datetime) -> HistoryRequest:
        """Return events published at or before this time."""
        return self._time_filter("until_time", time)

    def from_publication(self, publication: int) -> HistoryRequest:
        """Return the event with this publication ID and later ones."""
        return self._filter("from_publication", publication)

    def after_publication(self, publication: int) -> HistoryRequest:
        """Return events later than this publication ID."""
        return self._filter("after_publication", publication)

    def before_publication(self, publication: int) -> HistoryRequest:
        """Return events earlier than this publication ID."""
        return self._filter("before_publication", publication)

    def until_publication(self, publication: int) -> HistoryRequest:
        """Return the event with this publication ID and earlier ones."""
        return self._filter("until_publication", publication)

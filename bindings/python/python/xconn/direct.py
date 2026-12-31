"""Direct connections to the edge router that serves the hub session's realm."""

from __future__ import annotations

from enum import Enum

from . import _bridge as bridge
from .types import DirectConfig


class ConnectionPath(str, Enum):
    ROUTED = "routed"
    DIRECT = "direct"
    CLOSED = "closed"


class StreamReference(dict):
    """A reference to an offered stream. Calls that pass it stay on the path it was offered on."""

    def __init__(self, reference, session, path):
        super().__init__(reference)
        self.session, self.path = session, path


def _references(*values):
    """Find the stream references in values, also in nested lists and dicts."""
    for value in values:
        if not isinstance(value, (dict, list, tuple)):
            continue
        if isinstance(value, StreamReference):
            yield value
        else:
            yield from _references(*(value.values() if isinstance(value, dict) else value))


class DirectPeer:
    """Keeps trying to connect directly, and chooses the path of each new call."""

    def __init__(self, session, config: DirectConfig, authenticator, serializer):
        self._handle, self.error = 0, None
        authenticator = config.authenticator or authenticator
        serializer = config.serializer or serializer
        self._callbacks = None
        if authenticator is not None or bridge.custom_serializer(serializer):
            # Every attempt authenticates again.
            self._callbacks = bridge.AuthCallbacks(authenticator, serializer)

        options = {key: getattr(config, key) for key in ("ice_servers", "connect_timeout", "retry_interval")}
        try:
            self._handle = bridge.execute(
                "webrtc_peer_start",
                session=session._handle,
                auth=self._callbacks.fields() if self._callbacks else {},
                serializer=bridge.serializer_fields(serializer, self._callbacks),
                **{key: value for key, value in options.items() if value is not None},
            )["handle"]
        except Exception as error:
            self.error = str(error)  # The session still works through the hub.
            self.close()

    def status(self):
        return bridge.execute("webrtc_peer_status", handle=self._handle)

    def close(self):
        if self._handle:
            bridge.execute("close", handle=self._handle)
        if self._callbacks is not None:
            # This does not wait for an authenticator that is still running.
            bridge.execute("close", handle=self._callbacks.handle)


class DirectPaths:
    """The part of a session that chooses between the hub and a direct connection."""

    _direct: DirectPeer | None = None

    @property
    def path(self) -> ConnectionPath:
        """The path that new calls use."""
        if self._direct is None or not self._direct._handle:
            return ConnectionPath.ROUTED if self._connected() else ConnectionPath.CLOSED
        try:
            return ConnectionPath(self._direct.status()["path"])
        except RuntimeError:
            return ConnectionPath.CLOSED

    @property
    def direct_error(self) -> str | None:
        """Why the last attempt to connect directly failed, or None once one succeeds."""
        if self._direct is None or not self._direct._handle:
            return self._direct and self._direct.error
        try:
            return self._direct.status()["direct_error"]
        except RuntimeError:
            return None

    def _offered_path(self, *values) -> int | None:
        """Return the path of the stream references in values. Elsewhere, they would name unrelated streams."""
        if self._direct is None:
            return None  # Every stream uses the hub, so skip the search, which is slow for large values.
        path = None
        for reference in _references(*values):
            if reference.session != self._handle:
                raise ValueError("stream reference was offered by another session")
            if path not in (None, reference.path):
                raise ValueError("stream references were offered on different paths")
            path = reference.path
        return path

    def _path_for(self, procedure, *values) -> int:
        """Return the handle of the session for one call. The call never moves to another."""
        path = self._offered_path(*values)
        if path is not None:
            return path
        if self._direct is None or not self._direct._handle:
            return self._handle
        try:
            return bridge.execute("webrtc_peer_select", handle=self._direct._handle, procedure=procedure)["handle"]
        except RuntimeError:
            return self._handle  # The session has ended, which the call reports.

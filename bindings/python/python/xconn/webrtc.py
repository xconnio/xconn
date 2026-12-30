"""WAMP-signaled WebRTC clients and raw channels backed by Rust."""

from dataclasses import asdict, dataclass, field

from ._transport import _AsyncResource, _Resource
from .async_client import AsyncClient, AsyncSession
from .client import Client, Session


@dataclass(frozen=True)
class WebRTCOptions:
    offer_procedure: str
    remote_candidates_topic: str
    local_candidates_topic: str
    ice_servers: list[dict] = field(default_factory=list)
    connect_timeout: float = 20
    open_timeout: float = 20
    handshake_timeout: float = 5


def _channel_options(ordered, max_retransmits, max_packet_life_time):
    options = {"ordered": ordered}
    if max_retransmits is not None:
        options["max_retransmits"] = max_retransmits
    if max_packet_life_time is not None:
        options["max_packet_life_time"] = max_packet_life_time
    return options


class DataChannel(_Resource):
    def __init__(self, response):
        super().__init__(response)
        self.label = response["label"]
        self.protocol = response["protocol"]

    def send(self, data):
        if isinstance(data, str):
            self._request("webrtc_send_text", text=data)
        else:
            self._request("webrtc_write_packet", data=bytes(data))

    def receive(self):
        packet = self._request("webrtc_read_data_packet")
        return packet["data"].decode("utf-8") if packet["is_string"] else packet["data"]

    def write_message(self, data):
        self._request("webrtc_write_message", data=bytes(data))

    def read_message(self):
        return self._request("webrtc_read_message")

    def buffered_amount(self):
        """Return how many sent bytes the peer has not acknowledged and SCTP has not abandoned yet."""
        return self._request("webrtc_buffered_amount")

    def wait_drained(self, threshold, *, timeout=None):
        """Wait until at most threshold bytes are queued; raise RuntimeError if the channel closes first.

        A timeout of None or 0 means no limit.
        """
        self._request("webrtc_buffered_wait", threshold=threshold, operation_timeout=timeout)

    def wait_closed(self, *, timeout=None):
        """Wait until either side closes the channel or it fails; return the failure reason if one is known.

        A timeout of None or 0 means no limit.
        """
        try:
            return self._request("webrtc_channel_failure", operation_timeout=timeout)
        except RuntimeError:
            # close() releases the handle, possibly while this call starts.
            if self._handle:
                raise

    def close(self, *, timeout=2):
        """Send queued data, then close; raise RuntimeError if some is still queued after timeout seconds.

        The channel is closed either way. A timeout of 0 does not wait, and None means no limit.
        """
        if self._handle:
            try:
                self._request("webrtc_channel_close", close_timeout=timeout)
            finally:
                super().close()


class AsyncDataChannel(_AsyncResource):
    def __init__(self, response):
        super().__init__(response)
        self.label = response["label"]
        self.protocol = response["protocol"]

    async def send(self, data):
        if isinstance(data, str):
            await self._request("webrtc_send_text", text=data)
        else:
            await self._request("webrtc_write_packet", data=bytes(data))

    async def receive(self):
        packet = await self._request("webrtc_read_data_packet")
        return packet["data"].decode("utf-8") if packet["is_string"] else packet["data"]

    async def write_message(self, data):
        await self._request("webrtc_write_message", data=bytes(data))

    async def read_message(self):
        return await self._request("webrtc_read_message")

    async def buffered_amount(self):
        """Return how many sent bytes the peer has not acknowledged and SCTP has not abandoned yet."""
        return await self._request("webrtc_buffered_amount")

    async def wait_drained(self, threshold, *, timeout=None):
        """Wait until at most threshold bytes are queued; raise RuntimeError if the channel closes first.

        A timeout of None or 0 means no limit.
        """
        await self._request("webrtc_buffered_wait", threshold=threshold, operation_timeout=timeout)

    async def wait_closed(self, *, timeout=None):
        """Wait until either side closes the channel or it fails; return the failure reason if one is known.

        A timeout of None or 0 means no limit.
        """
        try:
            return await self._request("webrtc_channel_failure", operation_timeout=timeout)
        except RuntimeError:
            # close() releases the handle, possibly while this call starts.
            if self._handle:
                raise

    async def close(self, *, timeout=2):
        """Send queued data, then close; raise RuntimeError if some is still queued after timeout seconds.

        The channel is closed either way. A timeout of 0 does not wait, and None means no limit.
        """
        if self._handle:
            try:
                await self._request("webrtc_channel_close", close_timeout=timeout)
            finally:
                await super().close()


class WebRTCConnection(_Resource):
    def open_session(self, realm, *, client=None):
        return (client or Client())._connect_native(
            "webrtc_open_session",
            {"handle": self._handle, "realm": realm},
            session_factory=lambda response, config: WebRTCSession(response, config, connection=self),
        )

    def open_channel(
        self,
        label,
        *,
        ordered=True,
        max_retransmits=None,
        max_packet_life_time=None,
        receive_limit=None,
        timeout=20,
    ):
        options = _channel_options(ordered, max_retransmits, max_packet_life_time)
        return DataChannel(
            self._request(
                "webrtc_channel_open",
                label=label,
                options=options,
                receive_limit=receive_limit,
                open_timeout=timeout,
                operation_timeout=timeout,
            )
        )

    def accept_channel(self, *, receive_limit=None, timeout=20):
        return DataChannel(
            self._request(
                "webrtc_channel_accept", receive_limit=receive_limit, open_timeout=timeout, operation_timeout=timeout
            )
        )

    def selected_remote_address(self):
        """Return the address of the peer or its TURN relay, or None if the connection has no route."""
        return self._request("webrtc_remote_address")

    def close(self):
        if self._handle:
            try:
                self._request("webrtc_connection_close")
            finally:
                super().close()


class AsyncWebRTCConnection(_AsyncResource):
    async def open_session(self, realm, *, client=None):
        return await (client or AsyncClient())._connect_native(
            "webrtc_open_session",
            {"handle": self._handle, "realm": realm},
            session_factory=lambda response, config: AsyncWebRTCSession(response, config, connection=self),
        )

    async def open_channel(
        self,
        label,
        *,
        ordered=True,
        max_retransmits=None,
        max_packet_life_time=None,
        receive_limit=None,
        timeout=20,
    ):
        options = _channel_options(ordered, max_retransmits, max_packet_life_time)
        return AsyncDataChannel(
            await self._request(
                "webrtc_channel_open",
                label=label,
                options=options,
                receive_limit=receive_limit,
                open_timeout=timeout,
                operation_timeout=timeout,
            )
        )

    async def accept_channel(self, *, receive_limit=None, timeout=20):
        return AsyncDataChannel(
            await self._request(
                "webrtc_channel_accept", receive_limit=receive_limit, open_timeout=timeout, operation_timeout=timeout
            )
        )

    async def selected_remote_address(self):
        """Return the address of the peer or its TURN relay, or None if the connection has no route."""
        return await self._request("webrtc_remote_address")

    async def close(self):
        if self._handle:
            try:
                await self._request("webrtc_connection_close")
            finally:
                await super().close()


class WebRTCSession(Session):
    def __init__(self, response, config=None, *, connection=None):
        super().__init__(response, config)
        self.connection = connection or WebRTCConnection({"handle": response["connection"]})


class AsyncWebRTCSession(AsyncSession):
    def __init__(self, response, config=None, *, connection=None):
        super().__init__(response, config)
        self.connection = connection or AsyncWebRTCConnection({"handle": response["connection"]})


def connect(signaling, realm, options, *, client=None):
    """Join WAMP over a new WebRTC peer; signaling remains caller-owned."""
    return (client or Client())._connect_native(
        "webrtc_connect",
        {"signaling": signaling._handle, "realm": realm, **asdict(options)},
        session_factory=WebRTCSession,
    )


async def connect_async(signaling, realm, options, *, client=None):
    """Asyncio equivalent of connect; cancelling setup releases native resources."""
    return await (client or AsyncClient())._connect_native(
        "webrtc_connect",
        {"signaling": signaling._handle, "realm": realm, **asdict(options)},
        session_factory=AsyncWebRTCSession,
    )

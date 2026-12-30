"""Python XConn client APIs backed by the shared Rust runtime."""

from xconn.auth import (
    AnonymousAuthenticator,
    AuthorizationRequest,
    AuthRequest,
    Credentials,
    CryptoSignAuthenticator,
    Permission,
    TicketAuthenticator,
    WAMPCRAAuthenticator,
    derive_cra_key,
)
from xconn.serializers import CBORSerializer, JSONSerializer, MsgPackSerializer

from .app import App, Component, register, subscribe
from .async_client import AsyncClient, AsyncSession
from .call import AsyncCall, Call
from .client import Client, Session, TransportPool, connect_anonymous
from .direct import ConnectionPath
from .discovery import AsyncDiscovery, Discovery, Endpoint
from .exception import ApplicationError
from .guard import SubscriptionGuard, SubscriptionGuardRequest
from .history import HistoricalEvent
from .payload import PayloadError
from .router import AsyncListener, AsyncRouter, Listener, Router
from .rpc_streams import AsyncRPCStream, ReadStream, RPCStream
from .types import DirectConfig, Event, Invocation, Result, TransportConfig
from .utils import run

__all__ = [
    "Endpoint",
    "Discovery",
    "AsyncDiscovery",
    "App",
    "Component",
    "register",
    "subscribe",
    "Client",
    "TransportPool",
    "AsyncClient",
    "AsyncSession",
    "Router",
    "AsyncRouter",
    "Listener",
    "AsyncListener",
    "run",
    "AnonymousAuthenticator",
    "TicketAuthenticator",
    "WAMPCRAAuthenticator",
    "CryptoSignAuthenticator",
    "AuthRequest",
    "Credentials",
    "derive_cra_key",
    "Permission",
    "AuthorizationRequest",
    "JSONSerializer",
    "MsgPackSerializer",
    "CBORSerializer",
    "ApplicationError",
    "PayloadError",
    "Event",
    "HistoricalEvent",
    "Invocation",
    "SubscriptionGuard",
    "SubscriptionGuardRequest",
    "Result",
    "Call",
    "AsyncCall",
    "ReadStream",
    "RPCStream",
    "AsyncRPCStream",
    "Session",
    "TransportConfig",
    "DirectConfig",
    "ConnectionPath",
    "connect_anonymous",
]

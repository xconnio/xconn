"""Python XConn client APIs backed by the shared Rust runtime."""

from xconn.auth import AnonymousAuthenticator, CryptoSignAuthenticator, TicketAuthenticator, WAMPCRAAuthenticator
from xconn.serializers import CBORSerializer, JSONSerializer, MsgPackSerializer

from .app import App, Component, register, subscribe
from .async_client import AsyncClient, AsyncSession
from .call import AsyncCall, Call
from .client import Client, Session, connect_anonymous
from .discovery import AsyncDiscovery, Discovery, Endpoint
from .exception import ApplicationError
from .payload import PayloadError
from .types import Event, Invocation, Result
from .utils import run


def connect(app, config, directory="."):
    # Application/configuration dependencies are loaded only when this API is used.
    from ._framework.helpers import connect as connect_app

    return connect_app(app, config, directory=directory)


__all__ = [
    "Endpoint",
    "Discovery",
    "AsyncDiscovery",
    "App",
    "Component",
    "register",
    "subscribe",
    "Client",
    "AsyncClient",
    "AsyncSession",
    "run",
    "connect",
    "AnonymousAuthenticator",
    "TicketAuthenticator",
    "WAMPCRAAuthenticator",
    "CryptoSignAuthenticator",
    "JSONSerializer",
    "MsgPackSerializer",
    "CBORSerializer",
    "ApplicationError",
    "PayloadError",
    "Event",
    "Invocation",
    "Result",
    "Call",
    "AsyncCall",
    "Session",
    "connect_anonymous",
]

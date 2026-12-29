"""Client authenticators and router access control backed by the shared Rust runtime."""

import hmac
from dataclasses import dataclass, field

from .messages import Authenticate, call
from .types import MatchOptions, SessionDetails


class IClientAuthenticator:
    def __init__(self, method, authid, auth_extra=None):
        self.auth_method = method
        self.authid = authid
        self.auth_extra = {} if auth_extra is None else auth_extra

    def authenticate(self, challenge):
        raise NotImplementedError()

    def _fields(self):
        return {"method": self.auth_method, "authid": self.authid, "extra": self.auth_extra}


class AnonymousAuthenticator(IClientAuthenticator):
    def __init__(self, authid="", auth_extra=None):
        super().__init__("anonymous", authid, auth_extra)


class _ChallengeAuthenticator(IClientAuthenticator):
    def __init__(self, method, authid, credential, auth_extra):
        super().__init__(method, authid, auth_extra)
        self._credential = credential

    def authenticate(self, challenge):
        wire = call("auth", self.auth_method, self.authid, self._credential, challenge.marshal())
        return Authenticate(wire[1], wire[2])


class TicketAuthenticator(_ChallengeAuthenticator):
    def __init__(self, authid, ticket, auth_extra=None):
        super().__init__("ticket", authid, ticket, auth_extra)


class WAMPCRAAuthenticator(_ChallengeAuthenticator):
    def __init__(self, authid, secret, auth_extra=None):
        super().__init__("wampcra", authid, secret, auth_extra)


class CryptoSignAuthenticator(_ChallengeAuthenticator):
    def __init__(self, authid, private_key, auth_extra=None):
        extra = call("crypto_extra", authid, private_key, auth_extra or {})
        super().__init__("cryptosign", authid, private_key, extra)


def derive_cra_key(secret: str, salt: str, iterations: int = 1000, keylen: int = 32) -> str:
    """Return the key to store as `Credentials.secret` for salted WAMP-CRA."""
    return call("cra_derive", salt, secret, iterations, keylen).decode()


@dataclass(frozen=True)
class AuthRequest:
    """A client asking to join. Nothing in it is proven yet."""

    method: str
    realm: str
    authid: str
    extra: dict
    ticket: str | None = field(default=None, repr=False)
    public_key: str | None = None


@dataclass(frozen=True)
class Credentials:
    """What a client must prove to join under the authid it asked for, and the role it then gets.

    A method whose credential is missing or empty is refused. `secret` is the WAMP-CRA secret, or
    the result of `derive_cra_key` when `salt` is set.
    """

    authrole: str
    ticket: str | None = field(default=None, repr=False)
    secret: str | None = field(default=None, repr=False)
    salt: str | None = None
    iterations: int = 1000
    keylen: int = 32
    public_key: str | None = None
    anonymous: bool = False

    def _grant(self, request):
        grant = {"authid": request.authid, "authrole": self.authrole}

        if request.method == "ticket" and self.ticket:
            return grant if hmac.compare_digest(self.ticket.encode(), request.ticket.encode()) else None
        if request.method == "cryptosign" and self.public_key:
            # Rust makes the client prove that it holds the private key.
            return grant if self.public_key.lower() == request.public_key else None
        if request.method == "wampcra" and self.secret:
            if not isinstance(self.secret, str) or not isinstance(self.salt, str | None):
                raise TypeError("secret and salt must be str")
            # Rust sends the challenge and verifies the signature.
            salted = {"salt": self.salt, "iterations": self.iterations, "keylen": self.keylen} if self.salt else {}
            return {**grant, "secret": self.secret, **salted}
        if request.method == "anonymous" and self.anonymous is True:
            # Anyone can claim any authid here, so do not pass it on.
            return {**grant, "authid": "anonymous"}

        return None


@dataclass(frozen=True)
class Permission:
    """Operations a role may use on the URIs that match."""

    uri: str
    match: MatchOptions | str = MatchOptions.EXACT
    call: bool = False
    register: bool = False
    publish: bool = False
    subscribe: bool = False

    def _fields(self):
        return {**vars(self), "match": MatchOptions(self.match).value}


@dataclass(frozen=True)
class AuthorizationRequest:
    """An operation that the role of `session` does not permit.

    `action` is "call", "register", "publish", "subscribe", "probe" or "history". A registration or
    subscription covers every URI that `uri` matches under `match`.
    """

    session: SessionDetails
    action: str
    uri: str
    match: str

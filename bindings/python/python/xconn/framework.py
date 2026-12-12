"""Application configuration and startup for users of xconn[framework]."""

from ._framework.helpers import connect
from ._framework.types import ClientConfig

__all__ = ["ClientConfig", "connect"]

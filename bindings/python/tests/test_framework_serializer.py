import asyncio
from unittest.mock import patch

import pytest
from pydantic import ValidationError
from xconn import App, AsyncClient, Client
from xconn._framework.async_ import _connect_async
from xconn._framework.helpers import load_config_from_env
from xconn._framework.sync import _connect_sync
from xconn._framework.types import CommandArgs
from xconn.framework import ClientConfig


@pytest.mark.parametrize(
    "options, expected", [({}, "msgpack"), ({"serializer": "cbor"}, "cbor"), ({"serializer": "json"}, "json")]
)
def test_framework_serializer(options, expected):
    config = ClientConfig(url="ws://localhost", realm="realm", **options)
    with patch.object(Client, "connect", autospec=True) as connect:
        _connect_sync(App(), config)
        assert connect.call_args.args[0].serializer == expected

    with patch.object(AsyncClient, "connect", autospec=True) as connect:
        asyncio.run(_connect_async(App(), config))
        assert connect.call_args.args[0].serializer == expected


def test_environment_serializer(monkeypatch):
    args = CommandArgs(APP="main:app", url="ws://localhost", realm="realm", reload=False)
    monkeypatch.delenv("XCORN_SERIALIZER", raising=False)
    assert load_config_from_env(args).serializer == "msgpack"
    monkeypatch.setenv("XCORN_SERIALIZER", "cbor")
    assert load_config_from_env(args).serializer == "cbor"
    monkeypatch.setenv("XCORN_SERIALIZER", "unknown")
    with pytest.raises(ValidationError, match="serializer"):
        load_config_from_env(args)

import pytest
from xconn.webtransport import AsyncWebTransportConnection, WebTransportConnection


def test_webtransport_verifies_certificates_and_transports_rpc_and_bytes(transport_peer):
    url = transport_peer["webtransport"]
    with pytest.raises(RuntimeError):
        WebTransportConnection.connect(url)
    with WebTransportConnection.connect(
        url, certificate=bytes.fromhex(transport_peer["webtransport_certificate"])
    ) as peer:
        session = peer.open_session("realm")
        try:
            assert session.call("echo").arg("HTTP/3").send().args == ["HTTP/3"]
            with pytest.raises(RuntimeError, match="raw streams are reserved"):
                peer.open_stream()
        finally:
            session.close()


@pytest.mark.asyncio
async def test_async_webtransport_session_and_stream(transport_peer):
    async with await AsyncWebTransportConnection.connect(
        transport_peer["webtransport"], certificate=bytes.fromhex(transport_peer["webtransport_certificate"])
    ) as peer:
        session = await peer.open_session("realm")
        try:
            assert (await session.call("echo").arg(42).send()).args == [42]
            with pytest.raises(RuntimeError, match="raw streams are reserved"):
                await peer.open_stream()
        finally:
            await session.close()

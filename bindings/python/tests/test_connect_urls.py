import pytest
from xconn import AsyncClient, Client


def test_quic_and_webtransport_urls_carry_rpc(transport_peer):
    # Clients trust any certificate on a loopback address.
    for url in ("quic://" + transport_peer["quic"], transport_peer["webtransport"]):
        session = Client().connect(url, "realm")
        try:
            assert session.transport == ("quic" if url.startswith("quic:") else "webtransport")
            assert session.call("echo").arg(url).send().args == [url]
        finally:
            session.close()


@pytest.mark.asyncio
async def test_async_quic_and_webtransport_urls_carry_rpc(transport_peer):
    for url in ("quic://" + transport_peer["quic"], transport_peer["webtransport"]):
        session = await AsyncClient().connect(url, "realm")
        try:
            assert session.transport == ("quic" if url.startswith("quic:") else "webtransport")
            assert (await session.call("echo").arg(42).send()).args == [42]
        finally:
            await session.close()

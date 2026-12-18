import pytest
from xconn.quic import AsyncQUICConnection, QUICConnection


def test_quic_sessions_streams_and_certificate_validation(transport_peer):
    with pytest.raises(RuntimeError):
        QUICConnection.connect(
            transport_peer["quic"],
            server_name="wrong.invalid",
            certificate=bytes.fromhex(transport_peer["quic_certificate"]),
        )
    with QUICConnection.connect(
        transport_peer["quic"], server_name="localhost", certificate=bytes.fromhex(transport_peer["quic_certificate"])
    ) as connection:
        first = connection.open_session("realm")
        second = connection.open_session("realm")
        try:
            assert first.call("echo").arg("first").send().args == ["first"]
            first.close()
            assert second.call("echo").arg("second").send().args == ["second"]
            with pytest.raises(RuntimeError, match="raw streams are reserved"):
                connection.open_stream()
        finally:
            first.close()
            second.close()


@pytest.mark.asyncio
async def test_async_quic_and_cancelled_read(transport_peer):
    async with await AsyncQUICConnection.connect(
        transport_peer["quic"], server_name="localhost", certificate=bytes.fromhex(transport_peer["quic_certificate"])
    ) as connection:
        session = await connection.open_session("realm")
        try:
            assert (await session.call("echo").arg(42).send()).args == [42]
            with pytest.raises(RuntimeError, match="raw streams are reserved"):
                await connection.open_stream()
        finally:
            await session.close()

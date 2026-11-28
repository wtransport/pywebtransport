"""Integration tests for resource management and error handling."""

import asyncio

import pytest

from pywebtransport import ClientConfig, ClientError, TimeoutError, WebTransportClient, WebTransportSession


@pytest.mark.parametrize(argnames="server_config", argvalues=[{"max_connections": 1}], indirect=True)
async def test_max_connections_limit_rejection(
    sessions: tuple[WebTransportSession, WebTransportSession], client_config: ClientConfig, url: str
) -> None:
    async with WebTransportClient(config=client_config) as second_client:
        with pytest.raises(expected_exception=ClientError):
            await second_client.connect(url=url)


@pytest.mark.parametrize(
    argnames="client_config, server_config",
    argvalues=[({"stream_create_timeout": 0.5}, {"initial_max_streams_bidi": 2})],
    indirect=True,
)
async def test_max_streams_limit(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, _ = sessions

    for _ in range(2):
        await client_session.create_bidirectional_stream()

    with pytest.raises(expected_exception=TimeoutError):
        await client_session.create_bidirectional_stream()


@pytest.mark.parametrize(argnames="client_config", argvalues=[{"pending_datagram_ttl": 0.2}], indirect=True)
async def test_pending_datagram_ttl_expiry(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    await server_session.send_datagram(data=b"stale")
    await asyncio.sleep(delay=0.5)
    await server_session.send_datagram(data=b"fresh")

    assert await client_session.read_datagram() == b"fresh"

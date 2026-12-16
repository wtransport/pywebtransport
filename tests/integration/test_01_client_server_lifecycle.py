"""Integration tests for the basic client-server connection lifecycle."""

import asyncio
import ssl

import pytest

from pywebtransport import (
    ClientConfig,
    ClientError,
    SessionClosed,
    SessionDraining,
    SessionError,
    WebTransportClient,
    WebTransportServer,
    WebTransportSession,
)
from pywebtransport.types import SessionState


@pytest.mark.parametrize(
    argnames="server_config",
    argvalues=[{"verify_mode": ssl.CERT_OPTIONAL}, {"verify_mode": ssl.CERT_REQUIRED}],
    indirect=True,
)
async def test_client_certificate_exposed(
    client_certificate: bytes, client_certificate_config: ClientConfig, server: WebTransportServer, url: str
) -> None:
    async with WebTransportClient(config=client_certificate_config) as client:
        client_session = await client.connect(url=url)
        connection = await anext(server.incoming_connections())
        server_session = await anext(connection.incoming_sessions())

        async with client_session, server_session:
            await server_session.accept()
            await client_session.wait_ready()

            assert await server_session.connection.get_peer_certificates() == [client_certificate]


async def test_client_initiated_close(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=server_session.events.wait_for(event_type=SessionClosed, timeout=2.0))
        await client_session.close(reason="client-initiated close")

    assert client_session.is_closed is True
    assert server_session.is_closed is True


async def test_client_initiated_drain(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=server_session.events.wait_for(event_type=SessionDraining, timeout=2.0))
        await client_session.drain()

    assert (await client_session.diagnose()).state == SessionState.DRAINING
    assert (await server_session.diagnose()).state == SessionState.DRAINING
    assert client_session.is_closed is False
    assert server_session.is_closed is False


@pytest.mark.parametrize(argnames="server_config", argvalues=[{"verify_mode": ssl.CERT_OPTIONAL}], indirect=True)
async def test_optional_client_certificate_without_certificate_connects(
    sessions: tuple[WebTransportSession, WebTransportSession],
) -> None:
    client_session, server_session = sessions

    assert await server_session.connection.get_peer_certificates() == []
    assert client_session.is_closed is False
    assert server_session.is_closed is False


async def test_peer_certificates_exposed(
    sessions: tuple[WebTransportSession, WebTransportSession], server_certificate: bytes
) -> None:
    client_session, server_session = sessions

    assert await client_session.connection.get_peer_certificates() == [server_certificate]
    assert await server_session.connection.get_peer_certificates() == []


async def test_rejected_session_fails(connecting_sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = connecting_sessions

    await server_session.reject()
    with pytest.raises(expected_exception=SessionError) as exception_info:
        await client_session.wait_ready()

    assert client_session.is_closed is True
    assert server_session.is_closed is True
    assert exception_info.value.response_headers == ((b":status", b"403"),)
    assert exception_info.value.status_code == 403


async def test_server_certificate_hashes_match_connects(
    server: WebTransportServer, server_certificate_hash: bytes, url: str
) -> None:
    config = ClientConfig(server_certificate_hashes=[server_certificate_hash])

    async with WebTransportClient(config=config) as client:
        client_session = await client.connect(url=url)
        connection = await anext(server.incoming_connections())
        server_session = await anext(connection.incoming_sessions())

        async with client_session, server_session:
            await server_session.accept()
            await client_session.wait_ready()

            assert client_session.is_closed is False
            assert server_session.is_closed is False


async def test_server_certificate_hashes_mismatch_fails(url: str) -> None:
    config = ClientConfig(server_certificate_hashes=[bytes(32)])

    async with WebTransportClient(config=config) as client:
        with pytest.raises(expected_exception=ClientError):
            await client.connect(url=url)


async def test_server_initiated_close(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=client_session.events.wait_for(event_type=SessionClosed, timeout=2.0))
        await server_session.close(reason="server-initiated close")

    assert client_session.is_closed is True
    assert server_session.is_closed is True


async def test_server_initiated_connection_drain(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=client_session.events.wait_for(event_type=SessionDraining, timeout=2.0))
        await server_session.connection.drain()

    assert (await client_session.diagnose()).state == SessionState.DRAINING
    assert (await server_session.diagnose()).state == SessionState.DRAINING
    assert client_session.is_closed is False
    assert server_session.is_closed is False


async def test_successful_connection_and_session(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    await client_session.wait_ready()
    await server_session.wait_ready()

    assert client_session.is_closed is False
    assert server_session.is_closed is False
    assert server_session.path == client_session.path

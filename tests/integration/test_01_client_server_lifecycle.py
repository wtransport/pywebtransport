"""Integration tests for the basic client-server connection lifecycle."""

import asyncio

import pytest

from pywebtransport import (
    ClientConfig,
    ClientError,
    SessionError,
    WebTransportClient,
    WebTransportServer,
    WebTransportSession,
)
from pywebtransport.types import EventType


async def test_client_initiated_close(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=server_session.events.wait_for(event_type=EventType.SESSION_CLOSED, timeout=2.0))
        await client_session.close(reason="client-initiated close")

    assert client_session.is_closed is True
    assert server_session.is_closed is True


async def test_rejected_session_fails(connecting_sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = connecting_sessions

    await server_session.reject()
    with pytest.raises(expected_exception=SessionError) as exception_info:
        await client_session.wait_ready()

    assert client_session.is_closed is True
    assert server_session.is_closed is True
    assert exception_info.value.response_headers == [(b":status", b"403")]
    assert exception_info.value.status_code == 403


async def test_server_cert_hashes_match_connects(server: WebTransportServer, server_cert_hash: bytes, url: str) -> None:
    config = ClientConfig(server_cert_hashes=[server_cert_hash])

    async with WebTransportClient(config=config) as client:
        client_session = await client.connect(url=url)
        connection = await anext(server.incoming_connections())
        server_session = await anext(connection.incoming_sessions())

        async with client_session, server_session:
            await server_session.accept()
            await client_session.wait_ready()

            assert client_session.is_closed is False
            assert server_session.is_closed is False


async def test_server_cert_hashes_mismatch_fails(url: str) -> None:
    config = ClientConfig(server_cert_hashes=[bytes(32)])

    async with WebTransportClient(config=config) as client:
        with pytest.raises(expected_exception=ClientError):
            await client.connect(url=url)


async def test_server_initiated_close(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    async with asyncio.TaskGroup() as task_group:
        task_group.create_task(coro=client_session.events.wait_for(event_type=EventType.SESSION_CLOSED, timeout=2.0))
        await server_session.close(reason="server-initiated close")

    assert client_session.is_closed is True
    assert server_session.is_closed is True


async def test_successful_connection_and_session(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    await client_session.wait_ready()
    await server_session.wait_ready()

    assert client_session.is_closed is False
    assert server_session.is_closed is False
    assert server_session.path == client_session.path

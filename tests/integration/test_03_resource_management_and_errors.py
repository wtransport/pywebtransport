"""Integration tests for resource management and error handling."""

import asyncio

import pytest

from pywebtransport import (
    ClientConfiguration,
    ConnectionTermination,
    H3ErrorCode,
    ServerConfiguration,
    WebTransportClient,
    WebTransportConnectionError,
    WebTransportServer,
    WebTransportSession,
    WebTransportSessionError,
    WebTransportStreamError,
)


async def test_malformed_certificate_path_fails() -> None:
    configuration = ServerConfiguration(certfile="localhost\0.crt", keyfile="localhost.key")

    async with WebTransportServer(configuration=configuration) as server:
        with pytest.raises(expected_exception=ValueError):
            await server.listen(host="127.0.0.1", port=0)


@pytest.mark.parametrize(argnames="server_configuration", argvalues=[{"max_connections": 1}], indirect=True)
async def test_max_connections_limit_rejection(
    sessions: tuple[WebTransportSession, WebTransportSession], client_configuration: ClientConfiguration, url: str
) -> None:
    async with WebTransportClient(configuration=client_configuration) as second_client:
        with pytest.raises(expected_exception=WebTransportConnectionError):
            await second_client.connect(url=url)


@pytest.mark.parametrize(argnames="client_configuration", argvalues=[{"max_sessions": 1}], indirect=True)
async def test_max_sessions_limit_rejection(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, _ = sessions

    with pytest.raises(expected_exception=WebTransportSessionError):
        await client_session.connection.create_session(path="/")


@pytest.mark.parametrize(
    argnames="client_configuration, server_configuration",
    argvalues=[({"stream_create_timeout": 0.5}, {"initial_max_streams_bidi": 2})],
    indirect=True,
)
async def test_max_streams_limit(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, _ = sessions

    for _ in range(2):
        await client_session.create_bidirectional_stream()

    with pytest.raises(expected_exception=TimeoutError):
        await client_session.create_bidirectional_stream()


@pytest.mark.parametrize(
    argnames="client_configuration, server_configuration",
    argvalues=[({"stream_create_timeout": 0.5}, {"max_streams_bidi": 1})],
    indirect=True,
)
async def test_max_streams_limit_blocks_session(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, _ = sessions

    with pytest.raises(expected_exception=TimeoutError):
        await client_session.connection.create_session(path="/")

    assert client_session.is_closed is False


async def test_peer_connection_close_fails_session(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions
    connection = client_session.connection

    await server_session.connection.close(error_code=H3ErrorCode.H3_INTERNAL_ERROR, reason="bye")
    with pytest.raises(expected_exception=WebTransportConnectionError) as read_exception_info:
        await client_session.read_datagram()
    with pytest.raises(expected_exception=WebTransportConnectionError) as session_exception_info:
        await client_session.diagnose()
    with pytest.raises(expected_exception=WebTransportConnectionError) as connection_exception_info:
        await connection.diagnose()

    for exception_info in (read_exception_info, session_exception_info, connection_exception_info):
        assert exception_info.value.termination == ConnectionTermination.PEER_CLOSE
        assert exception_info.value.h3_error_code == H3ErrorCode.H3_INTERNAL_ERROR
        assert exception_info.value.quic_error_code is None
        assert exception_info.value.reason == "bye"


async def test_peer_reset_fails_read(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions
    client_stream = await client_session.create_bidirectional_stream()
    await client_stream.write(data=b"data")
    server_stream = await anext(server_session.incoming_bidirectional_streams())

    await server_stream.reset(error_code=1)
    with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
        await client_stream.read()

    assert exception_info.value.error_code == 1


async def test_peer_session_close_fails_read(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions
    stream = await client_session.create_bidirectional_stream()

    await server_session.close(error_code=7, reason="bye")
    with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
        await stream.read()

    assert exception_info.value.error_code == 7
    assert exception_info.value.reason == "bye"


@pytest.mark.parametrize(argnames="client_configuration", argvalues=[{"pending_datagram_ttl": 0.2}], indirect=True)
async def test_pending_datagram_ttl_expiry(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, server_session = sessions

    assert await server_session.send_datagram(data=b"stale") is True
    await asyncio.sleep(delay=0.5)
    await server_session.send_datagram(data=b"fresh")

    assert await client_session.read_datagram() == b"fresh"


async def test_terminated_stream_fails(sessions: tuple[WebTransportSession, WebTransportSession]) -> None:
    client_session, _ = sessions
    stream = await client_session.create_bidirectional_stream()

    await stream.stop_receiving(error_code=1)
    diagnostics = await stream.diagnose()
    await stream.reset(error_code=2)
    with pytest.raises(expected_exception=WebTransportStreamError) as read_exception_info:
        await stream.read()
    with pytest.raises(expected_exception=WebTransportStreamError) as write_exception_info:
        await stream.write(data=b"data")

    assert stream.is_closed is True
    assert isinstance(diagnostics.receive_error, WebTransportStreamError)
    assert diagnostics.receive_error.error_code == 1
    assert diagnostics.send_error is None
    assert read_exception_info.value.error_code == 1
    assert write_exception_info.value.error_code == 2

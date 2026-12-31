"""Configuration and fixtures for pywebtransport integration tests."""

import hashlib
import ssl
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Final

import pytest

from pywebtransport import (
    ClientConfiguration,
    ServerConfiguration,
    WebTransportClient,
    WebTransportServer,
    WebTransportSession,
    generate_certificate,
)

CERTIFICATE_HOST: Final[str] = "localhost"


@pytest.fixture(scope="session")
def certificates_directory(tmp_path_factory: pytest.TempPathFactory) -> Path:
    certificate_directory = tmp_path_factory.mktemp(basename="certs")
    generate_certificate(
        host=CERTIFICATE_HOST,
        cafile=str(certificate_directory / f"{CERTIFICATE_HOST}_ca.crt"),
        certfile=str(certificate_directory / f"{CERTIFICATE_HOST}.crt"),
        keyfile=str(certificate_directory / f"{CERTIFICATE_HOST}.key"),
    )
    generate_certificate(
        host=CERTIFICATE_HOST,
        cafile=str(certificate_directory / f"{CERTIFICATE_HOST}_client_ca.crt"),
        certfile=str(certificate_directory / f"{CERTIFICATE_HOST}_client.crt"),
        keyfile=str(certificate_directory / f"{CERTIFICATE_HOST}_client.key"),
        is_client=True,
    )
    return certificate_directory


@pytest.fixture
async def client(client_configuration: ClientConfiguration) -> AsyncGenerator[WebTransportClient, None]:
    async with WebTransportClient(configuration=client_configuration) as client:
        yield client


@pytest.fixture
def client_certificate(certificates_directory: Path) -> bytes:
    pem_certificate = (certificates_directory / f"{CERTIFICATE_HOST}_client.crt").read_text(encoding="utf-8")
    return ssl.PEM_cert_to_DER_cert(pem_cert_string=pem_certificate)


@pytest.fixture
def client_certificate_configuration(certificates_directory: Path) -> ClientConfiguration:
    return ClientConfiguration(
        certfile=str(certificates_directory / f"{CERTIFICATE_HOST}_client.crt"),
        keyfile=str(certificates_directory / f"{CERTIFICATE_HOST}_client.key"),
        verify_mode=ssl.CERT_NONE,
    )


@pytest.fixture
def client_configuration(request: pytest.FixtureRequest) -> ClientConfiguration:
    return ClientConfiguration(verify_mode=ssl.CERT_NONE, **getattr(request, "param", {}))


@pytest.fixture
async def connecting_sessions(
    client: WebTransportClient, server: WebTransportServer, url: str
) -> AsyncGenerator[tuple[WebTransportSession, WebTransportSession], None]:
    client_session = await client.connect(url=url)
    connection = await anext(server.incoming_connections())
    server_session = await anext(connection.incoming_sessions())

    async with client_session, server_session:
        yield client_session, server_session


@pytest.fixture
async def server(server_configuration: ServerConfiguration) -> AsyncGenerator[WebTransportServer, None]:
    async with WebTransportServer(configuration=server_configuration) as server:
        await server.listen(host="127.0.0.1", port=0)
        yield server


@pytest.fixture
def server_certificate(certificates_directory: Path) -> bytes:
    pem_certificate = (certificates_directory / f"{CERTIFICATE_HOST}.crt").read_text(encoding="utf-8")
    return ssl.PEM_cert_to_DER_cert(pem_cert_string=pem_certificate)


@pytest.fixture
def server_certificate_hash(server_certificate: bytes) -> bytes:
    return hashlib.sha256(server_certificate).digest()


@pytest.fixture
def server_configuration(request: pytest.FixtureRequest, certificates_directory: Path) -> ServerConfiguration:
    return ServerConfiguration(
        cafile=str(certificates_directory / f"{CERTIFICATE_HOST}_client_ca.crt"),
        certfile=str(certificates_directory / f"{CERTIFICATE_HOST}.crt"),
        keyfile=str(certificates_directory / f"{CERTIFICATE_HOST}.key"),
        **getattr(request, "param", {}),
    )


@pytest.fixture
async def sessions(
    connecting_sessions: tuple[WebTransportSession, WebTransportSession],
) -> tuple[WebTransportSession, WebTransportSession]:
    client_session, server_session = connecting_sessions

    await server_session.accept()
    await client_session.wait_ready()

    return client_session, server_session


@pytest.fixture
def url(server: WebTransportServer) -> str:
    host, port = server.local_addresses[0][:2]
    return f"https://{host}:{port}/"

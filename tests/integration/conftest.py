"""Configuration and fixtures for pywebtransport integration tests."""

import hashlib
import socket
import ssl
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Final, cast

import pytest

from pywebtransport import ClientConfig, ServerConfig, WebTransportClient, WebTransportServer, WebTransportSession
from pywebtransport.utils import generate_server_cert

CERT_HOST: Final[str] = "localhost"


def find_free_port() -> int:
    with socket.socket(family=socket.AF_INET, type=socket.SOCK_STREAM) as probe_socket:
        probe_socket.bind(("127.0.0.1", 0))
        return cast(int, probe_socket.getsockname()[1])


@pytest.fixture(scope="session")
def certificates_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    cert_dir = tmp_path_factory.mktemp(basename="certs")
    generate_server_cert(
        host=CERT_HOST,
        ca_certs=str(cert_dir / f"{CERT_HOST}_ca.crt"),
        certfile=str(cert_dir / f"{CERT_HOST}.crt"),
        keyfile=str(cert_dir / f"{CERT_HOST}.key"),
    )
    return cert_dir


@pytest.fixture
async def client(client_config: ClientConfig) -> AsyncGenerator[WebTransportClient, None]:
    async with WebTransportClient(config=client_config) as client:
        yield client


@pytest.fixture
def client_config(request: pytest.FixtureRequest) -> ClientConfig:
    return ClientConfig(verify_mode=ssl.CERT_NONE, **getattr(request, "param", {}))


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
async def server(server_config: ServerConfig) -> AsyncGenerator[WebTransportServer, None]:
    async with WebTransportServer(config=server_config) as server:
        await server.listen(host="127.0.0.1", port=find_free_port())
        yield server


@pytest.fixture
def server_cert_hash(certificates_dir: Path) -> bytes:
    pem_cert = (certificates_dir / f"{CERT_HOST}.crt").read_text(encoding="utf-8")
    return hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem_cert_string=pem_cert)).digest()


@pytest.fixture
def server_config(request: pytest.FixtureRequest, certificates_dir: Path) -> ServerConfig:
    return ServerConfig(
        certfile=str(certificates_dir / f"{CERT_HOST}.crt"),
        keyfile=str(certificates_dir / f"{CERT_HOST}.key"),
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

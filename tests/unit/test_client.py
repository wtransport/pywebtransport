"""Unit tests for the pywebtransport.client module."""

import asyncio
import ipaddress
import math
import socket
from typing import Any

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfiguration,
    WebTransportClient,
    WebTransportConnection,
    WebTransportConnectionError,
    WebTransportSession,
    __version__,
)
from pywebtransport._controller.controller import EndpointController
from pywebtransport.client import (
    _ConnectionTarget,
    _discover_nat64_prefixes,
    _extract_nat64_prefix,
    _has_source_address,
    _parse_webtransport_url,
    _remove_dot_segments,
    _resolve_host,
    _synthesize_nat64_address,
)


class TestWebTransportClient:

    @pytest.fixture
    def client(self, mock_client_configuration: Any, mock_controller_class: Any) -> WebTransportClient:
        return WebTransportClient(configuration=mock_client_configuration)

    @pytest.fixture
    def mock_client_configuration(self, mocker: MockerFixture) -> Any:
        mock = mocker.create_autospec(spec=ClientConfiguration, instance=True)
        mock.connect_timeout = 10.0
        mock.headers = ()
        mock.wt_available_protocols = None

        return mock

    @pytest.fixture
    def mock_connection_class(self, mocker: MockerFixture, mock_webtransport_connection: Any) -> Any:
        return mocker.patch(
            target="pywebtransport.client.WebTransportConnection", return_value=mock_webtransport_connection
        )

    @pytest.fixture
    def mock_controller(self, mocker: MockerFixture, mock_webtransport_connection: Any) -> Any:
        controller = mocker.create_autospec(spec=EndpointController, instance=True)
        controller.create_connection.return_value = mock_webtransport_connection
        controller.local_addresses = [("192.0.2.1", 0)]

        return controller

    @pytest.fixture
    def mock_controller_class(self, mocker: MockerFixture, mock_controller: Any) -> Any:
        return mocker.patch(target="pywebtransport.client.EndpointController", return_value=mock_controller)

    @pytest.fixture
    def mock_resolve_host(self, mocker: MockerFixture) -> Any:
        return mocker.patch(
            target="pywebtransport.client._resolve_host",
            new_callable=mocker.AsyncMock,
            return_value=[("192.0.2.1", 443)],
        )

    @pytest.fixture
    def mock_session(self, mocker: MockerFixture) -> Any:
        session = mocker.create_autospec(spec=WebTransportSession, instance=True)

        return session

    @pytest.fixture
    def mock_webtransport_connection(self, mocker: MockerFixture, mock_session: Any) -> Any:
        connection = mocker.create_autospec(spec=WebTransportConnection, instance=True)
        connection._execute_create_session_command.return_value = mock_session

        return connection

    async def test_close_concurrent_cancelled(self, client: WebTransportClient, mock_controller: Any) -> None:
        resume_event = asyncio.Event()
        mock_controller.close.side_effect = resume_event.wait
        close_task = asyncio.create_task(coro=client.close())
        await asyncio.sleep(delay=0)
        concurrent_close_task = asyncio.create_task(coro=client.close())
        await asyncio.sleep(delay=0)

        concurrent_close_task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await concurrent_close_task

        assert not client.is_closed

        resume_event.set()
        await close_task

        mock_controller.close.assert_awaited_once()
        assert client.is_closed

    async def test_close_idempotency_and_concurrency(self, client: WebTransportClient, mock_controller: Any) -> None:
        await asyncio.gather(client.close(), client.close())

        mock_controller.close.assert_awaited_once()
        assert client.is_closed

    async def test_close_reaches_terminal_state_on_controller_error(
        self, client: WebTransportClient, mock_controller: Any
    ) -> None:
        mock_controller.close.side_effect = RuntimeError("controller close failed")

        with pytest.raises(expected_exception=RuntimeError, match="controller close failed"):
            await client.close()

        assert client.is_closed

    async def test_close_sequential_calls(self, client: WebTransportClient) -> None:
        await client.close()

        assert client.is_closed

        await client.close()

    async def test_connect_arguments_changed_while_connecting(
        self,
        client: WebTransportClient,
        mock_controller: Any,
        mock_webtransport_connection: Any,
        mock_resolve_host: Any,
    ) -> None:
        headers: dict[str | bytes, str | bytes] = {"x-local": "1"}
        wt_available_protocols = ["h3"]

        async def create_connection(**kwargs: Any) -> Any:
            headers["x-local"] = "2"
            wt_available_protocols.append("dummy")
            return mock_webtransport_connection

        mock_controller.create_connection.side_effect = create_connection

        await client.connect(url="https://example.com", headers=headers, wt_available_protocols=wt_available_protocols)

        _, session_kwargs = mock_webtransport_connection._execute_create_session_command.call_args
        session_request = session_kwargs["session_request"]
        assert session_request.headers == [(b"user-agent", f"PyWebTransport/{__version__}"), (b"x-local", "1")]
        assert session_request.wt_available_protocols == ["h3"]

    async def test_connect_controller_raises_exception(
        self, client: WebTransportClient, mock_controller: Any, mock_resolve_host: Any
    ) -> None:
        error = WebTransportConnectionError("wt_connection establish failed")
        mock_controller.create_connection.side_effect = error

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await client.connect(url="https://example.com")

        assert exception_info.value is error

    async def test_connect_fails_during_session_creation(
        self, client: WebTransportClient, mock_webtransport_connection: Any, mock_resolve_host: Any
    ) -> None:
        error = WebTransportConnectionError("wt_connection abort")
        mock_webtransport_connection._execute_create_session_command.side_effect = error

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await client.connect(url="https://example.com")

        assert exception_info.value is error
        mock_webtransport_connection.close.assert_awaited_once_with()

    async def test_connect_fails_during_start(self, client: WebTransportClient, mock_controller: Any) -> None:
        error = FileNotFoundError("No such file or directory (os error 2)")
        mock_controller.start.side_effect = error

        with pytest.raises(expected_exception=FileNotFoundError) as exception_info:
            await client.connect(url="https://example.com")

        assert exception_info.value is error
        mock_controller.create_connection.assert_not_awaited()

    @pytest.mark.parametrize(argnames="connect_timeout, timeout", argvalues=[(0.01, None), (math.inf, 0.01)])
    async def test_connect_failure_timeout_during_session(
        self,
        client: WebTransportClient,
        mock_client_configuration: Any,
        mock_webtransport_connection: Any,
        mock_resolve_host: Any,
        connect_timeout: float,
        timeout: float | None,
    ) -> None:
        async def execute_create_session_command(**kwargs: Any) -> Any:
            await asyncio.Event().wait()

        mock_client_configuration.connect_timeout = connect_timeout
        mock_webtransport_connection._execute_create_session_command.side_effect = execute_create_session_command

        with pytest.raises(expected_exception=TimeoutError):
            await client.connect(url="https://example.com", timeout=timeout)

        mock_webtransport_connection.close.assert_awaited_once_with()

    async def test_connect_success(
        self,
        client: WebTransportClient,
        mock_client_configuration: Any,
        mock_controller: Any,
        mock_webtransport_connection: Any,
        mock_session: Any,
        mock_resolve_host: Any,
    ) -> None:
        mock_client_configuration.headers = (("x-global", "1"),)

        session = await client.connect(
            url="https://example.com:4433/chat", headers={"x-local": "2"}, wt_available_protocols=["h3", "dummy"]
        )

        mock_controller.start.assert_awaited_once_with()
        mock_resolve_host.assert_awaited_once_with(host="example.com", port=4433)
        mock_controller.create_connection.assert_awaited_once_with(
            authority="example.com:4433", remote_addresses=[("192.0.2.1", 443)], server_name="example.com"
        )
        mock_webtransport_connection._execute_create_session_command.assert_awaited_once()

        _, session_kwargs = mock_webtransport_connection._execute_create_session_command.call_args
        session_request = session_kwargs["session_request"]
        assert session_request.headers == [
            (b"user-agent", f"PyWebTransport/{__version__}"),
            (b"x-global", "1"),
            (b"x-local", "2"),
        ]
        assert session_request.path == "/chat"
        assert session_request.wt_available_protocols == ["h3", "dummy"]

        mock_webtransport_connection.close.assert_not_awaited()
        assert session is mock_session

    async def test_connect_type_error(self, client: WebTransportClient, mock_controller: Any) -> None:
        with pytest.raises(expected_exception=TypeError):
            await client.connect(url="https://example.com", wt_available_protocols=[1])  # type: ignore[list-item]

        mock_controller.start.assert_not_awaited()

    async def test_connect_when_close_called(self, client: WebTransportClient, mock_controller: Any) -> None:
        close_task = asyncio.create_task(coro=client.close())
        await asyncio.sleep(delay=0)

        with pytest.raises(expected_exception=ValueError, match="wt_client validate failed"):
            await client.connect(url="https://example.com")

        await close_task
        mock_controller.start.assert_not_awaited()

    async def test_connect_when_closed(self, client: WebTransportClient, mock_controller: Any) -> None:
        await client.close()

        with pytest.raises(expected_exception=ValueError, match="wt_client validate failed"):
            await client.connect(url="https://example.com")

        mock_controller.start.assert_not_awaited()

    async def test_connect_when_closing(self, client: WebTransportClient, mock_controller: Any) -> None:
        closing_event = asyncio.Event()
        resume_event = asyncio.Event()

        async def mock_close() -> None:
            closing_event.set()
            await resume_event.wait()

        mock_controller.close.side_effect = mock_close
        close_task = asyncio.create_task(coro=client.close())
        await closing_event.wait()

        with pytest.raises(expected_exception=ValueError, match="wt_client validate failed"):
            await client.connect(url="https://example.com")

        assert not client.is_closed
        resume_event.set()
        await close_task

        assert client.is_closed

    async def test_context_manager(self, client: WebTransportClient) -> None:
        async with client as entered_client:
            assert entered_client is client
            assert not client.is_closed

        assert client.is_closed

    def test_initialization_connection_factory(
        self, client: WebTransportClient, mock_controller: Any, mock_controller_class: Any, mock_connection_class: Any
    ) -> None:
        connection_factory = mock_controller_class.call_args.kwargs["connection_factory"]

        result = connection_factory(mock_controller, 7)

        assert result is mock_connection_class.return_value
        mock_connection_class.assert_called_once_with(
            handle=7, controller=mock_controller, configuration=client.configuration, is_client=True
        )

    def test_initialization_custom_configuration(
        self, mocker: MockerFixture, mock_controller_class: Any, mock_controller: Any
    ) -> None:
        mock_configuration = mocker.create_autospec(spec=ClientConfiguration, instance=True)

        client = WebTransportClient(configuration=mock_configuration)

        assert client.configuration is mock_configuration
        mock_controller_class.assert_called_once_with(
            connection_factory=mocker.ANY, configuration=mock_configuration, is_client=True
        )
        assert client._controller is mock_controller
        assert not client.is_closed

    def test_initialization_default(self) -> None:
        client = WebTransportClient()

        assert isinstance(client.configuration, ClientConfiguration)
        assert isinstance(client._controller, EndpointController)
        assert not client.is_closed

    def test_initialization_invalid_configuration(self) -> None:
        with pytest.raises(expected_exception=TypeError, match="wt_client validate invalid"):
            WebTransportClient(configuration={})  # type: ignore[arg-type]

    def test_local_addresses(self, client: WebTransportClient) -> None:
        assert client.local_addresses == [("192.0.2.1", 0)]


async def test_discover_nat64_prefixes_gaierror(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.side_effect = socket.gaierror("Name or service not known")
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)

    result = await _discover_nat64_prefixes()

    assert result == []


async def test_discover_nat64_prefixes_multiple_prefixes_and_deduplication(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.return_value = [
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("64:ff9b::c000:aa", 0, 0, 0)),
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("2001:db8:64::c000:aa", 0, 0, 0)),
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("64:ff9b::c000:ab", 0, 0, 0)),
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("2001:db8::1", 0, 0, 0)),
    ]
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)

    result = await _discover_nat64_prefixes()

    mock_loop.getaddrinfo.assert_awaited_once_with(
        host=b"ipv4only.arpa.", port=None, family=socket.AF_INET6, type=socket.SOCK_DGRAM
    )
    assert result == [
        ipaddress.IPv6Network(address="64:ff9b::/96"),
        ipaddress.IPv6Network(address="2001:db8:64::/96"),
    ]


@pytest.mark.parametrize(
    argnames="ip_address",
    argvalues=["2001:db8:0:0:100:c000:aa:0", "2001:db8::1", "c000:aa:1:0:c0:0:aa00:0"],
)
def test_extract_nat64_prefix_not_found(ip_address: str) -> None:
    result = _extract_nat64_prefix(ip_address=ipaddress.IPv6Address(address=ip_address))

    assert result is None


@pytest.mark.parametrize(
    argnames="ip_address, expected",
    argvalues=[
        ("2001:db8:122:344::c000:aa", "2001:db8:122:344::/96"),
        ("2001:db8:122:344:c0:0:aa00:0", "2001:db8:122:344::/64"),
        ("2001:db8:122:3c0:0:aa::", "2001:db8:122:300::/56"),
        ("2001:db8:122:c000:0:aa00::", "2001:db8:122::/48"),
        ("2001:db8:1c0:0:aa::", "2001:db8:100::/40"),
        ("2001:db8:c000:aa::", "2001:db8::/32"),
        ("64:ff9b::c000:ab", "64:ff9b::/96"),
        ("c000:aa:1:0:c0:0:ab00:0", "c000:aa:1::/64"),
    ],
)
def test_extract_nat64_prefix_success(ip_address: str, expected: str) -> None:
    result = _extract_nat64_prefix(ip_address=ipaddress.IPv6Address(address=ip_address))

    assert result == ipaddress.IPv6Network(address=expected)


@pytest.mark.parametrize(
    argnames="side_effect, expected",
    argvalues=[(None, True), (OSError(), False)],
)
def test_has_source_address(mocker: MockerFixture, side_effect: OSError | None, expected: bool) -> None:
    mock_socket = mocker.create_autospec(spec=socket.socket, instance=True)
    mock_socket.__enter__.return_value = mock_socket
    mock_socket.connect.side_effect = side_effect
    mock_socket_class = mocker.patch(target="socket.socket", return_value=mock_socket)

    result = _has_source_address(family=socket.AF_INET, address=("192.0.2.1", 443))

    mock_socket_class.assert_called_once_with(family=socket.AF_INET, type=socket.SOCK_DGRAM)
    mock_socket.connect.assert_called_once_with(("192.0.2.1", 443))
    assert result is expected


@pytest.mark.parametrize(
    argnames="url, expected_message",
    argvalues=[
        ("http://example.com", "http_scheme validate invalid"),
        ("https://", "http_uri validate invalid"),
        ("https://[1::2::3]", "http_host validate invalid"),
        ("https://[fe80::1%25eth0]", "http_uri validate invalid"),
        ("https://[v1.x]", "http_uri validate invalid"),
        ("https://example.com/café", "http_uri validate invalid"),
        ("https://example.com:0", "http_port validate invalid"),
        ("https://example.com:65536", "http_port validate invalid"),
        ("https://example.com:notaport", "http_uri validate invalid"),
        ("https://example.com\\@evil.com/", "http_uri validate invalid"),
        ("https://fa%C3%9F.de", "http_host validate invalid"),
        ("https://faß.de", "http_uri validate invalid"),
        ("https://localhost%00.evil.com", "http_host validate invalid"),
    ],
)
def test_parse_webtransport_url_raises_error(url: str, expected_message: str) -> None:
    with pytest.raises(expected_exception=ValueError, match=expected_message):
        _parse_webtransport_url(url=url)


def test_parse_webtransport_url_raises_error_on_oversized_port() -> None:
    port = "1" * 5000

    with pytest.raises(expected_exception=ValueError, match="http_port validate invalid") as exception_info:
        _parse_webtransport_url(url=f"https://example.com:{port}")

    assert isinstance(exception_info.value.__cause__, ValueError)


@pytest.mark.parametrize(
    argnames="url, expected",
    argvalues=[
        ("HTTPS://example.com", _ConnectionTarget(authority="example.com", host="example.com", path="/", port=443)),
        (
            "https://EXAMPLE.com:443/a",
            _ConnectionTarget(authority="example.com", host="example.com", path="/a", port=443),
        ),
        ("https://[2001:DB8::1]", _ConnectionTarget(authority="[2001:db8::1]", host="2001:db8::1", path="/", port=443)),
        ("https://[::1]:9090/q?a=1#f", _ConnectionTarget(authority="[::1]:9090", host="::1", path="/q?a=1", port=9090)),
        ("https://ex%61mple.com", _ConnectionTarget(authority="example.com", host="example.com", path="/", port=443)),
        ("https://example.com", _ConnectionTarget(authority="example.com", host="example.com", path="/", port=443)),
        (
            "https://example.com/a%41",
            _ConnectionTarget(authority="example.com", host="example.com", path="/a%41", port=443),
        ),
        (
            "https://example.com/a/./b/../c",
            _ConnectionTarget(authority="example.com", host="example.com", path="/a/c", port=443),
        ),
        ("https://example.com:/x", _ConnectionTarget(authority="example.com", host="example.com", path="/x", port=443)),
        (
            "https://example.com:0443",
            _ConnectionTarget(authority="example.com", host="example.com", path="/", port=443),
        ),
        ("https://example.com:1", _ConnectionTarget(authority="example.com:1", host="example.com", path="/", port=1)),
        (
            "https://example.com?x=1",
            _ConnectionTarget(authority="example.com", host="example.com", path="/?x=1", port=443),
        ),
        (
            "https://localhost:8080/path",
            _ConnectionTarget(authority="localhost:8080", host="localhost", path="/path", port=8080),
        ),
        (
            "https://user:pass@test.com:4433",
            _ConnectionTarget(authority="test.com:4433", host="test.com", path="/", port=4433),
        ),
    ],
)
def test_parse_webtransport_url_success(url: str, expected: _ConnectionTarget) -> None:
    parsed_url = _parse_webtransport_url(url=url)

    assert parsed_url == expected


@pytest.mark.parametrize(
    argnames="path, expected",
    argvalues=[
        ("/..", "/"),
        ("//", "//"),
        ("/a/.", "/a/"),
        ("/a/b/..", "/a/"),
        ("/a/b/c/./../../g", "/a/g"),
    ],
)
def test_remove_dot_segments(path: str, expected: str) -> None:
    result = _remove_dot_segments(path=path)

    assert result == expected


async def test_resolve_host_domain_name(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.return_value = [(socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("192.0.2.100", 443))]
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)
    mock_has_source_address = mocker.patch(target="pywebtransport.client._has_source_address", return_value=True)

    result = await _resolve_host(host="example.com", port=443)

    assert result == [("192.0.2.100", 443)]
    mock_loop.getaddrinfo.assert_awaited_once_with(
        host=b"example.com", port=443, family=socket.AF_UNSPEC, type=socket.SOCK_DGRAM
    )
    mock_has_source_address.assert_called_once_with(family=socket.AF_INET, address=("192.0.2.100", 443))


async def test_resolve_host_gaierror(mocker: MockerFixture) -> None:
    error = socket.gaierror("Name or service not known")
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.side_effect = error
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)

    with pytest.raises(expected_exception=socket.gaierror) as exception_info:
        await _resolve_host(host="a..b", port=443)

    assert exception_info.value is error


async def test_resolve_host_ipv4_fast_path(mocker: MockerFixture) -> None:
    mock_loop = mocker.patch(target="asyncio.get_running_loop")
    mocker.patch(target="pywebtransport.client._has_source_address", return_value=True)

    result = await _resolve_host(host="192.0.2.1", port=443)

    assert result == [("192.0.2.1", 443)]
    mock_loop.assert_not_called()


async def test_resolve_host_ipv6_fast_path(mocker: MockerFixture) -> None:
    mock_loop = mocker.patch(target="asyncio.get_running_loop")

    result = await _resolve_host(host="2001:db8::1", port=443)

    assert result == [("2001:db8::1", 443, 0, 0)]
    mock_loop.assert_not_called()


async def test_resolve_host_multiple_ips_and_deduplication(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.return_value = [
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("2001:db8::1", 443, 0, 0)),
        (socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("192.0.2.100", 443)),
        (socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("192.0.2.100", 443)),
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("2001:db8::2", 443, 0, 0)),
    ]
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)
    mocker.patch(target="pywebtransport.client._has_source_address", return_value=True)

    result = await _resolve_host(host="multihomed.local", port=443)

    assert result == [("2001:db8::1", 443, 0, 0), ("192.0.2.100", 443), ("2001:db8::2", 443, 0, 0)]


async def test_resolve_host_nat64_prefixes_not_discovered(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.return_value = [(socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("192.0.2.100", 443))]
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)
    mocker.patch(target="pywebtransport.client._has_source_address", return_value=False)
    mock_discover_nat64_prefixes = mocker.patch(
        target="pywebtransport.client._discover_nat64_prefixes", new_callable=mocker.AsyncMock, return_value=[]
    )

    result = await _resolve_host(host="example.com", port=443)

    mock_discover_nat64_prefixes.assert_awaited_once_with()
    assert result == [("192.0.2.100", 443)]


async def test_resolve_host_nat64_synthesis(mocker: MockerFixture) -> None:
    mock_loop = mocker.create_autospec(spec=asyncio.AbstractEventLoop, instance=True)
    mock_loop.getaddrinfo.return_value = [
        (socket.AF_INET6, socket.SOCK_DGRAM, 17, "", ("64:ff9b::808:808", 443, 0, 0)),
        (socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("8.8.8.8", 443)),
        (socket.AF_INET, socket.SOCK_DGRAM, 17, "", ("10.0.0.5", 443)),
    ]
    mocker.patch(target="asyncio.get_running_loop", return_value=mock_loop)
    mocker.patch(target="pywebtransport.client._has_source_address", return_value=False)
    mock_discover_nat64_prefixes = mocker.patch(
        target="pywebtransport.client._discover_nat64_prefixes",
        new_callable=mocker.AsyncMock,
        return_value=[ipaddress.IPv6Network(address="64:ff9b::/96"), ipaddress.IPv6Network(address="2001:db8:64::/96")],
    )

    result = await _resolve_host(host="example.com", port=443)

    mock_discover_nat64_prefixes.assert_awaited_once_with()
    assert result == [
        ("64:ff9b::808:808", 443, 0, 0),
        ("2001:db8:64::808:808", 443, 0, 0),
        ("2001:db8:64::a00:5", 443, 0, 0),
    ]


@pytest.mark.parametrize(argnames="host", argvalues=["0.0.0.0", "::"])
async def test_resolve_host_unspecified_address(host: str) -> None:
    with pytest.raises(expected_exception=ValueError, match="http_host validate invalid"):
        await _resolve_host(host=host, port=443)


@pytest.mark.parametrize(
    argnames="prefix, expected",
    argvalues=[
        ("2001:db8:100::/40", "2001:db8:1c0:2:21::"),
        ("2001:db8:122:300::/56", "2001:db8:122:3c0:0:221::"),
        ("2001:db8:122:344::/64", "2001:db8:122:344:c0:2:2100:0"),
        ("2001:db8:122:344::/96", "2001:db8:122:344::c000:221"),
        ("2001:db8:122::/48", "2001:db8:122:c000:2:2100::"),
        ("2001:db8::/32", "2001:db8:c000:221::"),
    ],
)
def test_synthesize_nat64_address(prefix: str, expected: str) -> None:
    result = _synthesize_nat64_address(
        prefix=ipaddress.IPv6Network(address=prefix), ip_address=ipaddress.IPv4Address(address="192.0.2.33")
    )

    assert result == ipaddress.IPv6Address(address=expected)

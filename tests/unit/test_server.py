"""Unit tests for the pywebtransport.server module."""

import asyncio
from typing import Any

import pytest
from pytest_mock import MockerFixture

from pywebtransport import ServerConfiguration, WebTransportConnection, WebTransportServer
from pywebtransport._controller.controller import EndpointController


class TestWebTransportServer:

    @pytest.fixture
    def mock_connection_class(self, mocker: MockerFixture) -> Any:
        mock_connection = mocker.create_autospec(spec=WebTransportConnection, instance=True)
        mock_connection.handle = 42

        return mocker.patch(target="pywebtransport.server.WebTransportConnection", return_value=mock_connection)

    @pytest.fixture
    def mock_controller(self, mocker: MockerFixture) -> Any:
        controller = mocker.create_autospec(spec=EndpointController, instance=True)
        controller.local_addresses = [("127.0.0.1", 4433)]
        controller.is_running = True
        return controller

    @pytest.fixture
    def mock_endpoint_controller_class(self, mocker: MockerFixture, mock_controller: Any) -> Any:
        return mocker.patch(target="pywebtransport.server.EndpointController", return_value=mock_controller)

    @pytest.fixture
    def mock_server_configuration(self) -> ServerConfiguration:
        return ServerConfiguration(
            max_connections=10,
            max_idle_timeout=60.0,
            bind_host="127.0.0.1",
            bind_port=4433,
            certfile="cert.pem",
            keyfile="key.pem",
        )

    @pytest.fixture
    def server(self, mock_server_configuration: ServerConfiguration) -> WebTransportServer:
        return WebTransportServer(configuration=mock_server_configuration)

    async def test_async_context_manager(self, server: WebTransportServer, mocker: MockerFixture) -> None:
        mock_close = mocker.patch.object(target=server, attribute="close", new_callable=mocker.AsyncMock)

        async with server as entered_server:
            assert entered_server is server
            mock_close.assert_not_awaited()

        mock_close.assert_awaited_once()

    async def test_async_context_manager_with_exception(
        self, server: WebTransportServer, mocker: MockerFixture
    ) -> None:
        mock_close = mocker.patch.object(target=server, attribute="close", new_callable=mocker.AsyncMock)

        with pytest.raises(expected_exception=ValueError, match="test exception"):
            async with server:
                raise ValueError("test exception")

        mock_close.assert_awaited_once()

    async def test_close(
        self,
        server: WebTransportServer,
        mock_endpoint_controller_class: Any,
        mock_controller: Any,
    ) -> None:
        await server.listen()

        await server.close()

        mock_controller.close.assert_awaited_once()
        assert server.is_closed
        assert server._controller is None
        assert server._incoming_connections_updated.is_set()

    async def test_close_concurrent_cancelled(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        await server.listen()
        resume_event = asyncio.Event()
        mock_controller.close.side_effect = resume_event.wait
        close_task = asyncio.create_task(coro=server.close())
        await asyncio.sleep(delay=0)
        concurrent_close_task = asyncio.create_task(coro=server.close())
        await asyncio.sleep(delay=0)

        concurrent_close_task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await concurrent_close_task

        assert not server.is_closed

        resume_event.set()
        await close_task

        mock_controller.close.assert_awaited_once()
        assert server.is_closed

    async def test_close_idempotency(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        await server.listen()

        await server.close()

        mock_controller.close.assert_awaited_once()

        await server.close()

        mock_controller.close.assert_awaited_once()
        assert not server.is_serving

    async def test_close_reaches_terminal_state_on_controller_error(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        await server.listen()
        mock_controller.close.side_effect = RuntimeError("controller close failed")

        with pytest.raises(expected_exception=RuntimeError, match="controller close failed"):
            await server.close()

        assert server.is_closed
        assert server._incoming_connections_updated.is_set()

    async def test_close_without_listen(self, server: WebTransportServer) -> None:
        await server.close()

        assert server.is_closed
        assert not server.is_serving
        assert server._incoming_connections_updated.is_set()

    def test_create_connection_success(
        self, server: WebTransportServer, mock_connection_class: Any, mock_controller: Any
    ) -> None:
        result = server._create_connection(mock_controller, 1)

        mock_connection_class.assert_called_once_with(
            handle=1, controller=mock_controller, configuration=server._configuration, is_client=False
        )
        assert result is mock_connection_class.return_value
        assert server._incoming_connections == {1: result}
        assert server._incoming_connections_updated.is_set()

    def test_handle_connection_closed(
        self, server: WebTransportServer, mock_connection_class: Any, mock_controller: Any
    ) -> None:
        connection = server._create_connection(mock_controller, 1)
        server._create_connection(mock_controller, 2)

        server._handle_connection_closed(2)
        server._handle_connection_closed(3)

        assert server._incoming_connections == {1: connection}

    async def test_incoming_connections_aborted(self, server: WebTransportServer) -> None:
        error = RuntimeError("runtime_reactor abort")
        connection_task = asyncio.create_task(coro=anext(server.incoming_connections()))
        await asyncio.sleep(delay=0)

        server._handle_runtime_aborted(error)

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await connection_task

        assert exception_info.value is not error
        assert repr(exception_info.value) == repr(error)

        await server.close()

        with pytest.raises(expected_exception=RuntimeError, match="runtime_reactor abort"):
            await anext(server.incoming_connections())

    async def test_incoming_connections_skips_closed_connection(
        self, server: WebTransportServer, mock_connection_class: Any, mock_controller: Any
    ) -> None:
        server._create_connection(mock_controller, 1)
        server._handle_connection_closed(1)
        connection_task = asyncio.create_task(coro=anext(server.incoming_connections()))
        await asyncio.sleep(delay=0)

        assert not connection_task.done()

        connection = server._create_connection(mock_controller, 2)

        assert await connection_task is connection

    async def test_incoming_connections_until_closed(self, server: WebTransportServer, mocker: MockerFixture) -> None:
        connections = [mocker.create_autospec(spec=WebTransportConnection, instance=True) for _ in range(2)]
        server._incoming_connections.update({1: connections[0], 2: connections[1]})
        incoming_connections = server.incoming_connections()

        assert [await anext(incoming_connections) for _ in range(2)] == connections

        connection_task = asyncio.create_task(coro=anext(incoming_connections, None))
        await asyncio.sleep(delay=0)
        await server.close()

        assert await connection_task is None
        assert [connection async for connection in server.incoming_connections()] == []

    def test_init_with_custom_configuration(
        self, server: WebTransportServer, mock_server_configuration: ServerConfiguration
    ) -> None:
        assert server.configuration is mock_server_configuration

    def test_init_with_invalid_configuration(self) -> None:
        with pytest.raises(expected_exception=TypeError, match="wt_server validate invalid"):
            WebTransportServer(configuration={})  # type: ignore[arg-type]

    def test_is_closed_default(self, server: WebTransportServer) -> None:
        assert not server.is_closed

    async def test_listen_after_close_called_raises_error(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any
    ) -> None:
        close_task = asyncio.create_task(coro=server.close())
        await asyncio.sleep(delay=0)

        with pytest.raises(expected_exception=ValueError, match="wt_server validate failed"):
            await server.listen()

        await close_task
        mock_endpoint_controller_class.assert_not_called()

    async def test_listen_after_close_raises_error(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any
    ) -> None:
        await server.listen()
        await server.close()

        with pytest.raises(expected_exception=ValueError, match="wt_server validate failed"):
            await server.listen()

    async def test_listen_cancelled_while_starting(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        async def mock_start() -> None:
            await asyncio.Event().wait()

        mock_controller.start.side_effect = mock_start
        listen_task = asyncio.create_task(coro=server.listen())
        await asyncio.sleep(delay=0)

        listen_task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await listen_task

        mock_controller.close.assert_awaited_once()
        assert server._controller is None
        assert not server.is_serving

    async def test_listen_failure(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        error = FileNotFoundError("No such file or directory (os error 2)")
        mock_controller.start.side_effect = error

        with pytest.raises(expected_exception=FileNotFoundError) as exception_info:
            await server.listen()

        assert exception_info.value is error
        mock_controller.close.assert_awaited_once()
        assert server._controller is None
        assert not server.is_serving

    async def test_listen_raises_error_if_already_closing(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        closing_event = asyncio.Event()
        resume_event = asyncio.Event()

        async def mock_start() -> None:
            await closing_event.wait()
            raise ValueError("runtime_reactor validate failed")

        async def mock_close() -> None:
            if not closing_event.is_set():
                closing_event.set()
                await resume_event.wait()

        mock_controller.start.side_effect = mock_start
        mock_controller.close.side_effect = mock_close
        listen_task = asyncio.create_task(coro=server.listen())
        await asyncio.sleep(delay=0)
        close_task = asyncio.create_task(coro=server.close())

        with pytest.raises(expected_exception=ValueError, match="runtime_reactor validate failed"):
            await listen_task

        with pytest.raises(expected_exception=ValueError, match="wt_server validate failed"):
            await server.listen()

        assert not server.is_closed
        resume_event.set()
        await close_task

        mock_endpoint_controller_class.assert_called_once()
        assert server.is_closed

    async def test_listen_raises_error_if_already_serving(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any
    ) -> None:
        await server.listen()

        with pytest.raises(expected_exception=ValueError, match="wt_server validate failed"):
            await server.listen()

        mock_endpoint_controller_class.assert_called_once()
        assert server.is_serving

    async def test_listen_success(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        await server.listen()

        mock_endpoint_controller_class.assert_called_once()
        call_kwargs = mock_endpoint_controller_class.call_args.kwargs
        assert call_kwargs["configuration"] is server._configuration
        assert call_kwargs["is_client"] is False

        assert call_kwargs["connection_factory"] == server._create_connection
        assert call_kwargs["abort_handler"] == server._handle_runtime_aborted
        assert call_kwargs["connection_close_handler"] == server._handle_connection_closed

        mock_controller.start.assert_awaited_once_with()
        mock_controller.close.assert_not_awaited()
        assert server.is_serving
        assert server.local_addresses == [("127.0.0.1", 4433)]

    async def test_listen_success_no_addresses(
        self, server: WebTransportServer, mock_endpoint_controller_class: Any, mock_controller: Any
    ) -> None:
        mock_controller.local_addresses = []

        await server.listen()

        assert server.is_serving
        assert server.local_addresses == []

    @pytest.mark.parametrize(
        argnames="kwargs, expected_host, expected_port",
        argvalues=[({"host": "1.2.3.4"}, "1.2.3.4", 4433), ({"port": 9999}, "127.0.0.1", 9999)],
    )
    async def test_listen_with_explicit_host_port(
        self,
        server: WebTransportServer,
        mock_endpoint_controller_class: Any,
        kwargs: dict[str, Any],
        expected_host: str,
        expected_port: int,
    ) -> None:
        await server.listen(**kwargs)

        mock_endpoint_controller_class.assert_called_once()
        call_kwargs = mock_endpoint_controller_class.call_args.kwargs

        assert call_kwargs["configuration"].bind_host == expected_host
        assert call_kwargs["configuration"].bind_port == expected_port
        assert call_kwargs["configuration"] is server._configuration
        assert call_kwargs["is_client"] is False
        assert server.is_serving
        assert server.configuration.bind_host == expected_host
        assert server.configuration.bind_port == expected_port
        assert call_kwargs["connection_factory"] == server._create_connection

    def test_local_addresses_no_controller(self, server: WebTransportServer) -> None:
        server._controller = None

        assert server.local_addresses == []

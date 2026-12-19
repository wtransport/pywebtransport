"""Unit tests for the pywebtransport._controller.controller module."""

import asyncio
import socket
from collections.abc import Iterator
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfig,
    ConnectionClosed,
    ConnectionError,
    ConnectionEstablished,
    SessionDraining,
    StreamClosed,
    WebTransportConnection,
)
from pywebtransport._controller.abi import (
    COMMAND_FAILED,
    COMPLETE_USER_COMMAND,
    CONNECTION_CLOSED,
    CONNECTION_EFFECTS,
    CONNECTION_ESTABLISHED,
    CONNECTION_SPAWNED,
    EMIT_CONNECTION_EVENT,
    EMIT_SESSION_EVENT,
    EMIT_STREAM_EVENT,
    FAIL_USER_COMMAND,
    REACTOR_SHUTDOWN,
    SESSION_DRAINING,
    STREAM_CLOSED,
)
from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import EmitConnectionEvent, UserDrainConnection
from pywebtransport._controller.pending import PendingCommandManager
from pywebtransport._pywebtransport import Endpoint, Waker


class TestEndpointController:

    @pytest.fixture
    def controller(
        self, mock_config: Any, mock_connection_factory: Any, mock_endpoint: Any, mocker: MockerFixture
    ) -> Iterator[EndpointController]:
        read_socket, write_socket = socket.socketpair()
        read_socket.setblocking(False)
        write_socket.setblocking(False)
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        controller._endpoint = mock_endpoint
        controller._read_socket = read_socket
        controller._write_socket = write_socket
        controller._waker_task = mocker.create_autospec(spec=asyncio.Task, instance=True)
        controller._waker_task.done.return_value = True

        yield controller

        read_socket.close()
        write_socket.close()

    @pytest.fixture
    def mock_config(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=ClientConfig, instance=True)

    @pytest.fixture
    def mock_connection(self, mocker: MockerFixture) -> Any:
        connection = mocker.create_autospec(spec=WebTransportConnection, instance=True)
        connection.handle = 1

        return connection

    @pytest.fixture
    def mock_connection_factory(self, mocker: MockerFixture) -> Any:
        return mocker.Mock()

    @pytest.fixture
    def mock_endpoint(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=Endpoint, instance=True)

    @pytest.fixture
    def mock_waker(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=Waker, instance=True)

    async def test_close_cancelled_while_releasing(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        resume_event = asyncio.Event()

        async def mock_wait() -> None:
            await resume_event.wait()

        mocker.patch.object(target=controller._runtime_shutdown_event, attribute="wait", new=mock_wait)
        close_task = asyncio.create_task(coro=controller.close())
        await asyncio.sleep(delay=0.01)

        assert controller.is_running is False
        close_task.cancel()
        await asyncio.sleep(delay=0.01)
        resume_event.set()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await close_task

        assert controller._is_closed is True
        mock_endpoint.close.assert_called_once()

    async def test_close_idempotent(self, controller: EndpointController) -> None:
        controller._runtime_shutdown_event.set()
        await controller.close()

        await controller.close()

        assert controller._is_closed is True

    async def test_close_not_started(self, mock_config: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller.close()

        assert controller._is_closed is True

    async def test_close_oserror(self, controller: EndpointController, mocker: MockerFixture) -> None:
        controller._runtime_shutdown_event.set()
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.close.side_effect = OSError("mock close error")
        controller._read_socket = mock_read_socket

        await controller.close()

        assert controller._is_closed is True

    async def test_close_success(
        self, controller: EndpointController, mock_endpoint: Any, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        controller._remote_addresses[1] = ("127.0.0.1", 443)

        async def pending() -> None:
            await asyncio.Event().wait()

        waker_task = asyncio.create_task(coro=pending())
        controller._waker_task = waker_task
        controller._runtime_shutdown_event.set()

        await controller.close()

        mock_endpoint.close.assert_called_once()
        assert controller._endpoint is None
        mock_connection._handle_closed.assert_called_once_with()
        assert controller._is_closed is True
        assert not controller._connections
        assert not controller._remote_addresses
        assert waker_task.cancelled()

    async def test_close_timeout(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        async def mock_wait() -> None:
            raise asyncio.TimeoutError()

        mocker.patch.object(target=controller._runtime_shutdown_event, attribute="wait", new=mock_wait)

        await controller.close()

        assert controller._is_closed is True
        mock_endpoint.close.assert_called_once()

    async def test_create_connection_cancelled_after_completion_closes_connection(
        self, controller: EndpointController, mock_endpoint: Any, mock_connection: Any
    ) -> None:
        mock_connection.handle = 42
        controller._connections[mock_connection.handle] = mock_connection
        task = asyncio.create_task(
            coro=controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )
        )
        await asyncio.sleep(delay=0)
        command_id = mock_endpoint.create_connection.call_args.kwargs["command_id"]
        controller._pending_manager.complete_command(command_id=command_id, result=42)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        await asyncio.gather(*controller._background_tasks)
        mock_endpoint.cancel_create_connection_command.assert_not_called()
        mock_connection.close.assert_awaited_once()

    async def test_create_connection_cancelled_canceller_failure(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        mock_endpoint.cancel_create_connection_command.side_effect = RuntimeError("channel closed")
        task = asyncio.create_task(
            coro=controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )
        )
        await asyncio.sleep(delay=0)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert not controller._pending_manager._commands
        mock_warning.assert_called_once()

    async def test_create_connection_cancelled_cancels_command(
        self, controller: EndpointController, mock_endpoint: Any
    ) -> None:
        task = asyncio.create_task(
            coro=controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )
        )
        await asyncio.sleep(delay=0)
        command_id = mock_endpoint.create_connection.call_args.kwargs["command_id"]

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        mock_endpoint.cancel_create_connection_command.assert_called_once_with(command_id=command_id)

    async def test_create_connection_cancelled_without_endpoint(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        task = asyncio.create_task(
            coro=controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )
        )
        await asyncio.sleep(delay=0)
        controller._endpoint = None

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert not controller._pending_manager._commands
        mock_endpoint.cancel_create_connection_command.assert_not_called()
        mock_warning.assert_called_once()

    async def test_create_connection_failure(self, controller: EndpointController, mock_endpoint: Any) -> None:
        mock_endpoint.create_connection.side_effect = ValueError("mock connection error")

        with pytest.raises(expected_exception=ConnectionError, match="wt_connection open failed"):
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )

        assert not controller._pending_manager._commands

    async def test_create_connection_failure_connection_error(
        self, controller: EndpointController, mock_endpoint: Any
    ) -> None:
        exception = ConnectionError(message="native connection error")
        mock_endpoint.create_connection.side_effect = exception

        with pytest.raises(expected_exception=ConnectionError) as exception_info:
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )

        assert exception_info.value is exception
        assert not controller._pending_manager._commands

    async def test_create_connection_not_started(self, mock_config: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        with pytest.raises(expected_exception=ConnectionError, match="wt_connection open failed"):
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )

        assert not controller._pending_manager._commands

    async def test_create_connection_success(
        self, controller: EndpointController, mock_endpoint: Any, mock_connection: Any, mocker: MockerFixture
    ) -> None:
        mock_connection.handle = 42
        controller._connections[mock_connection.handle] = mock_connection

        def mock_create_connection(*args: Any, **kwargs: Any) -> None:
            controller._pending_manager.complete_command(command_id=kwargs["command_id"], result=42)

        mock_endpoint.create_connection.side_effect = mock_create_connection

        result = await controller.create_connection(
            authority="localhost:4433", remote_addresses=[("127.0.0.1", 4433)], server_name="localhost"
        )

        assert result is mock_connection
        mock_endpoint.create_connection.assert_called_once_with(
            command_id=mocker.ANY,
            authority="localhost:4433",
            remote_addresses=[("127.0.0.1", 4433)],
            server_name="localhost",
        )

    async def test_create_task(self, controller: EndpointController) -> None:
        resume_event = asyncio.Event()

        async def pending() -> None:
            await resume_event.wait()

        controller.create_task(coro=pending())

        (task,) = controller._background_tasks
        assert not task.done()

        resume_event.set()
        await task

        assert not controller._background_tasks

    async def test_execute_command_cancelled_after_completion_releases_result(
        self, controller: EndpointController
    ) -> None:
        command_ids: list[int] = []
        cancelled_command_ids: list[int] = []
        released_results: list[object] = []
        task = asyncio.create_task(
            coro=controller.execute_command(
                dispatcher=command_ids.append, canceller=cancelled_command_ids.append, releaser=released_results.append
            )
        )
        await asyncio.sleep(delay=0)
        controller._pending_manager.complete_command(command_id=command_ids[0], result="result")

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert cancelled_command_ids == []
        assert released_results == ["result"]

    async def test_execute_command_cancelled_after_completion_without_releaser(
        self, controller: EndpointController
    ) -> None:
        command_ids: list[int] = []
        cancelled_command_ids: list[int] = []
        task = asyncio.create_task(
            coro=controller.execute_command(dispatcher=command_ids.append, canceller=cancelled_command_ids.append)
        )
        await asyncio.sleep(delay=0)
        controller._pending_manager.complete_command(command_id=command_ids[0], result="result")

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert cancelled_command_ids == []
        assert not controller._pending_manager._commands

    async def test_execute_command_cancelled_after_failure(self, controller: EndpointController) -> None:
        command_ids: list[int] = []
        cancelled_command_ids: list[int] = []
        released_results: list[object] = []
        task = asyncio.create_task(
            coro=controller.execute_command(
                dispatcher=command_ids.append, canceller=cancelled_command_ids.append, releaser=released_results.append
            )
        )
        await asyncio.sleep(delay=0)
        controller._pending_manager.fail_command(command_id=command_ids[0], exception=ValueError("fail"))

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert cancelled_command_ids == []
        assert released_results == []

    async def test_execute_command_cancelled_canceller_failure(
        self, controller: EndpointController, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        command_ids: list[int] = []

        def canceller(command_id: int) -> None:
            raise ConnectionError(message="rt_event send failed")

        task = asyncio.create_task(coro=controller.execute_command(dispatcher=command_ids.append, canceller=canceller))
        await asyncio.sleep(delay=0)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert not controller._pending_manager._commands
        mock_warning.assert_called_once()

    async def test_execute_command_cancelled_cancels_command(self, controller: EndpointController) -> None:
        command_ids: list[int] = []
        cancelled_command_ids: list[int] = []
        released_results: list[object] = []
        task = asyncio.create_task(
            coro=controller.execute_command(
                dispatcher=command_ids.append, canceller=cancelled_command_ids.append, releaser=released_results.append
            )
        )
        await asyncio.sleep(delay=0)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert cancelled_command_ids == command_ids
        assert command_ids[0] in controller._pending_manager._commands
        assert released_results == []

    async def test_execute_command_cancelled_evicts_command(self, controller: EndpointController) -> None:
        command_ids: list[int] = []
        task = asyncio.create_task(coro=controller.execute_command(dispatcher=command_ids.append))
        await asyncio.sleep(delay=0)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert len(command_ids) == 1
        assert not controller._pending_manager._commands

    def test_get_local_addresses(self, controller: EndpointController, mock_endpoint: Any) -> None:
        mock_endpoint.get_local_addresses.return_value = [("127.0.0.1", 443)]

        result = controller.get_local_addresses()

        assert result == [("127.0.0.1", 443)]
        mock_endpoint.get_local_addresses.assert_called_once()

    def test_get_local_addresses_not_started(self, mock_config: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        result = controller.get_local_addresses()

        assert result == []

    def test_get_remote_address_none(self, controller: EndpointController) -> None:
        result = controller.get_remote_address(handle=999)

        assert result is None

    def test_init_state(self, mock_config: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        assert controller._is_closed is False
        assert isinstance(controller._pending_manager, PendingCommandManager)
        assert controller._endpoint is None
        assert controller._read_socket is None
        assert controller._write_socket is None
        assert controller._waker_task is None

    def test_is_running(self, controller: EndpointController) -> None:
        assert controller.is_running is True

    def test_is_running_not_started(self, mock_config: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        assert controller.is_running is False

    async def test_process_effects_complete_user_command(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command()
        effects = [(COMPLETE_USER_COMMAND, (command_id, "success_result"))]

        controller._process_effects(handle=1, effects=effects)

        assert future.done()
        assert future.result() == "success_result"

    def test_process_effects_emit_connection_event_closed(
        self, controller: EndpointController, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        controller._remote_addresses[1] = ("127.0.0.1", 443)
        effects = [(EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (100, "timeout"))))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_connection_event.assert_called_once_with(
            event=ConnectionClosed(connection_handle=1, error_code=100, reason="timeout")
        )
        assert 1 not in controller._connections
        assert controller.get_remote_address(handle=1) is None

    def test_process_effects_emit_connection_event_established(
        self, controller: EndpointController, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        effects = [(EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ())))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_connection_event.assert_called_once_with(event=ConnectionEstablished(connection_handle=1))
        assert controller._connections[1] is mock_connection

    def test_process_effects_emit_session_event(self, controller: EndpointController, mock_connection: Any) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        effects = [(EMIT_SESSION_EVENT, ((SESSION_DRAINING, ()), 10))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_session_event.assert_called_once_with(event=SessionDraining(session_id=10))

    def test_process_effects_emit_stream_event(self, controller: EndpointController, mock_connection: Any) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        effects = [(EMIT_STREAM_EVENT, ((STREAM_CLOSED, ()), 20))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_stream_event.assert_called_once_with(event=StreamClosed(stream_id=20))

    def test_process_effects_exception(self, controller: EndpointController, mocker: MockerFixture) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        effects = [(COMPLETE_USER_COMMAND, "not_a_tuple"), (FAIL_USER_COMMAND, "not_a_tuple")]

        controller._process_effects(handle=1, effects=effects)

        assert mock_warning.call_count == 2

    async def test_process_effects_fail_user_command(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command()
        exception = ValueError("fail")
        effects = [(FAIL_USER_COMMAND, (command_id, exception))]

        controller._process_effects(handle=1, effects=effects)

        assert future.done()
        assert future.exception() == exception

    def test_process_effects_multiple_effects_in_batch(
        self, controller: EndpointController, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        controller._remote_addresses[1] = ("127.0.0.1", 443)
        effects = [
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ()))),
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (100, "timeout")))),
        ]

        controller._process_effects(handle=1, effects=effects)

        assert mock_connection._emit_connection_event.call_count == 2

    def test_process_effects_unmatched_effect_continues_batch(
        self, controller: EndpointController, mocker: MockerFixture, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        controller._remote_addresses[1] = ("127.0.0.1", 443)
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_effect",
            side_effect=[
                object(),
                EmitConnectionEvent(event=ConnectionClosed(connection_handle=1, error_code=100, reason="timeout")),
            ],
        )
        effects = [(999, None), (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (100, "timeout"))))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_connection_event.assert_called_once()

    async def test_process_runtime_event_command_failed(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command()
        exception = ConnectionError(message="handshake failed", error_code=100)

        controller._process_runtime_event(event_tuple=(COMMAND_FAILED, (command_id, exception)))

        assert future.done()
        assert future.exception() is exception

    def test_process_runtime_event_connection_effects(
        self, controller: EndpointController, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        payload = ([(EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ())))], 1)

        controller._process_runtime_event(event_tuple=(CONNECTION_EFFECTS, payload))

        mock_connection._emit_connection_event.assert_called_once_with(event=ConnectionEstablished(connection_handle=1))

    def test_process_runtime_event_connection_spawned(
        self, controller: EndpointController, mock_connection: Any, mock_connection_factory: Any
    ) -> None:
        mock_connection_factory.return_value = mock_connection
        payload: tuple[Any, ...] = (
            [(EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ())))],
            1,
            ("127.0.0.1", 443),
        )

        controller._process_runtime_event(event_tuple=(CONNECTION_SPAWNED, payload))

        assert controller.get_remote_address(handle=1) == ("127.0.0.1", 443)
        mock_connection_factory.assert_called_once_with(controller, 1)
        assert controller._connections[1] is mock_connection
        cast(Any, mock_connection)._emit_connection_event.assert_called_once_with(
            event=ConnectionEstablished(connection_handle=1)
        )

    def test_process_runtime_event_reactor_shutdown(
        self, controller: EndpointController, mocker: MockerFixture
    ) -> None:
        mock_event = mocker.create_autospec(spec=asyncio.Event, instance=True)
        controller._runtime_shutdown_event = mock_event

        controller._process_runtime_event(event_tuple=(REACTOR_SHUTDOWN, None))

        mock_event.set.assert_called_once()

    def test_process_runtime_event_unknown_opcode(self, controller: EndpointController, mocker: MockerFixture) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")

        controller._process_runtime_event(event_tuple=(999, None))

        mock_warning.assert_called_once()

    def test_process_runtime_event_unmatched_runtime_event(
        self, controller: EndpointController, mocker: MockerFixture
    ) -> None:
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_runtime_event", return_value=object()
        )
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")

        controller._process_runtime_event(event_tuple=(999, None))

        mock_warning.assert_not_called()
        assert not controller._remote_addresses
        assert not controller._runtime_shutdown_event.is_set()

    async def test_run_waker_loop_cancelled(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(
            target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=asyncio.CancelledError()
        )
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_endpoint.poll_runtime_events.assert_not_called()

    async def test_run_waker_loop_drain_eof(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=[b"x", b""])
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.recv.side_effect = [b"y", b""]
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        assert mock_read_socket.recv.call_count == 2

    async def test_run_waker_loop_drains_events_after_close(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        received = iter([b"x", b""])

        async def mock_sock_recv(*args: Any, **kwargs: Any) -> bytes:
            controller._is_closed = True
            return next(received)

        loop = asyncio.get_running_loop()
        mocker.patch.object(
            target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=mock_sock_recv
        )
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.recv.side_effect = BlockingIOError()
        mock_endpoint.poll_runtime_events.return_value = [(REACTOR_SHUTDOWN, None)]

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_endpoint.poll_runtime_events.assert_called_once()
        assert controller._runtime_shutdown_event.is_set()

    async def test_run_waker_loop_oserror(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(
            target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=OSError("mock error")
        )
        mock_debug = mocker.patch(target="pywebtransport._controller.controller._logger.debug")
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_debug.assert_called_once()

    async def test_run_waker_loop_oserror_when_closed(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        async def mock_sock_recv(*args: Any, **kwargs: Any) -> bytes:
            controller._is_closed = True
            raise OSError("mock error")

        loop = asyncio.get_running_loop()
        mocker.patch.object(
            target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=mock_sock_recv
        )
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_debug = mocker.patch(target="pywebtransport._controller.controller._logger.debug")

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_debug.assert_not_called()

    async def test_run_waker_loop_poll_exception(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=[b"x", b""])
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.recv.side_effect = BlockingIOError()
        mock_endpoint.poll_runtime_events.side_effect = RuntimeError("poll error")
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_endpoint.poll_runtime_events.assert_called_once()

    async def test_run_waker_loop_processes_multiple_events(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=[b"x", b""])
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.recv.side_effect = BlockingIOError()
        mock_endpoint.poll_runtime_events.return_value = [
            (CONNECTION_SPAWNED, ([], 1, ("127.0.0.1", 443))),
            (CONNECTION_SPAWNED, ([], 2, ("127.0.0.1", 444))),
        ]
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        assert controller.get_remote_address(handle=1) == ("127.0.0.1", 443)
        assert controller.get_remote_address(handle=2) == ("127.0.0.1", 444)

    async def test_run_waker_loop_success(
        self, mock_endpoint: Any, mock_waker: Any, mocker: MockerFixture, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="sock_recv", new_callable=mocker.AsyncMock, side_effect=[b"x", b""])
        mock_read_socket = mocker.create_autospec(spec=socket.socket, instance=True)
        mock_read_socket.recv.side_effect = BlockingIOError()
        mock_endpoint.poll_runtime_events.return_value = [(CONNECTION_SPAWNED, ([], 1, ("127.0.0.1", 443)))]
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller._run_waker_loop(endpoint=mock_endpoint, waker=mock_waker, read_socket=mock_read_socket)

        mock_waker.clear.assert_called_once()
        mock_endpoint.poll_runtime_events.assert_called_once()

    def test_send_protocol_event_exception(self, controller: EndpointController, mocker: MockerFixture) -> None:
        event = UserDrainConnection(command_id=7)
        mock_convert = mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_protocol_event",
            side_effect=ValueError("mock convert error"),
        )

        with pytest.raises(
            expected_exception=ConnectionError, match="rt_event send failed actual=UserDrainConnection"
        ) as exception_info:
            controller.send_protocol_event(handle=1, command_id=7, event=event)

        assert exception_info.value.connection_handle == 1
        mock_convert.assert_called_once_with(event=event)

    def test_send_protocol_event_not_started(
        self, mock_config: Any, mock_connection_factory: Any, mocker: MockerFixture
    ) -> None:
        event = UserDrainConnection(command_id=7)
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_protocol_event", return_value=(99, ())
        )
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        with pytest.raises(
            expected_exception=ConnectionError, match="rt_event send failed actual=UserDrainConnection"
        ) as exception_info:
            controller.send_protocol_event(handle=1, command_id=7, event=event)

        assert exception_info.value.connection_handle == 1

    def test_send_protocol_event_success(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        event = UserDrainConnection(command_id=7)
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_protocol_event", return_value=(99, ())
        )

        controller.send_protocol_event(handle=1, command_id=7, event=event)

        mock_endpoint.handle_protocol_event.assert_called_once_with(handle=1, command_id=7, event=(99, ()))

    async def test_start_cancelled_while_acquiring(
        self, mocker: MockerFixture, mock_endpoint: Any, mock_waker: Any, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        resume_event = asyncio.Event()

        async def mock_run_in_executor(executor: Any, func: Any) -> Any:
            await resume_event.wait()
            return mock_endpoint

        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="run_in_executor", new=mock_run_in_executor)
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        start_task = asyncio.create_task(coro=controller.start())
        await asyncio.sleep(delay=0.01)

        start_task.cancel()
        await asyncio.sleep(delay=0.01)
        resume_event.set()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await start_task

        assert controller._endpoint is mock_endpoint
        assert controller._waker_task is not None
        assert controller._read_socket is not None
        assert controller._write_socket is not None
        controller._waker_task.cancel()
        controller._read_socket.close()
        controller._write_socket.close()

    async def test_start_closed_while_acquiring(
        self, mocker: MockerFixture, mock_endpoint: Any, mock_waker: Any, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        resume_event = asyncio.Event()

        async def mock_run_in_executor(executor: Any, func: Any) -> Any:
            await resume_event.wait()
            return mock_endpoint

        loop = asyncio.get_running_loop()
        mocker.patch.object(target=loop, attribute="run_in_executor", new=mock_run_in_executor)
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)
        start_task = asyncio.create_task(coro=controller.start())
        await asyncio.sleep(delay=0.01)

        close_task = asyncio.create_task(coro=controller.close())
        await asyncio.sleep(delay=0.01)
        resume_event.set()

        with pytest.raises(expected_exception=RuntimeError, match="rt validate failed"):
            await start_task

        await close_task
        mock_endpoint.close.assert_called_once()
        assert controller._endpoint is None
        assert controller._read_socket is None
        assert controller._write_socket is None
        assert controller._waker_task is None

    async def test_start_idempotent(self, controller: EndpointController, mock_endpoint: Any) -> None:
        await controller.start()

        assert controller._endpoint is mock_endpoint

    async def test_start_rollback_closes_endpoint_on_later_failure(
        self, mocker: MockerFixture, mock_endpoint: Any, mock_waker: Any, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Endpoint", return_value=mock_endpoint)
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        loop = asyncio.get_running_loop()
        real_create_task = loop.create_task
        call_count = 0

        def mock_create_task(coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                coro.close()
                raise RuntimeError("mock task error")
            return real_create_task(coro=coro, **kwargs)

        mocker.patch.object(target=loop, attribute="create_task", new=mock_create_task)
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        with pytest.raises(expected_exception=RuntimeError, match="mock task error"):
            await controller.start()

        mock_endpoint.close.assert_called_once()
        assert controller._endpoint is None

    async def test_start_rollback_on_endpoint_failure(
        self, mocker: MockerFixture, mock_waker: Any, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        mocker.patch(
            target="pywebtransport._controller.controller.Endpoint", side_effect=ValueError("mock endpoint error")
        )
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        with pytest.raises(expected_exception=ValueError, match="mock endpoint error"):
            await controller.start()

        assert controller._endpoint is None
        assert controller._read_socket is None
        assert controller._write_socket is None

    async def test_start_success(
        self, mocker: MockerFixture, mock_endpoint: Any, mock_waker: Any, mock_config: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Endpoint", return_value=mock_endpoint)
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        controller = EndpointController(connection_factory=mock_connection_factory, config=mock_config, is_client=True)

        await controller.start()

        assert controller._endpoint is mock_endpoint
        assert isinstance(controller._read_socket, socket.socket)
        assert isinstance(controller._write_socket, socket.socket)
        assert controller._waker_task is not None
        assert not controller._waker_task.done()

        controller._waker_task.cancel()
        assert controller._read_socket is not None
        assert controller._write_socket is not None
        controller._read_socket.close()
        controller._write_socket.close()

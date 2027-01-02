"""Unit tests for the pywebtransport._controller.controller module."""

import asyncio
import socket
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfiguration,
    ConnectionClosed,
    ConnectionEstablished,
    ConnectionTermination,
    SessionDraining,
    StreamClosed,
    WebTransportConnection,
    WebTransportConnectionError,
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
    RETURN_USER_COMMAND,
    SESSION_DRAINING,
    STREAM_CLOSED,
)
from pywebtransport._controller.controller import EndpointController, _WakerProtocol
from pywebtransport._controller.events import (
    EmitConnectionEvent,
    UserCloseConnection,
    UserCloseSession,
    UserDrainConnection,
    UserResetStream,
    UserStopStream,
)
from pywebtransport._controller.pending import PendingCommandManager
from pywebtransport._pywebtransport import Endpoint, Waker


class TestEndpointController:

    @pytest.fixture
    def controller(
        self, mock_configuration: Any, mock_connection_factory: Any, mock_endpoint: Any, mocker: MockerFixture
    ) -> EndpointController:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )
        controller._endpoint = mock_endpoint
        controller._read_transport = mocker.create_autospec(spec=asyncio.Transport, instance=True)
        controller._write_socket = mocker.create_autospec(spec=socket.socket, instance=True)

        return controller

    @pytest.fixture
    def mock_configuration(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=ClientConfiguration, instance=True)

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
        endpoint = mocker.create_autospec(spec=Endpoint, instance=True)
        endpoint.poll_runtime_events.return_value = []

        return endpoint

    @pytest.fixture
    def mock_waker(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=Waker, instance=True)

    async def test_close_cancelled(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        loop = asyncio.get_running_loop()
        close_future: asyncio.Future[None] = loop.create_future()
        mocker.patch.object(target=loop, attribute="run_in_executor", return_value=close_future)
        close_task = asyncio.create_task(coro=controller.close())
        await asyncio.sleep(delay=0)

        close_task.cancel()
        await asyncio.sleep(delay=0)
        close_task.cancel()
        await asyncio.sleep(delay=0)

        assert controller.is_running is False
        cast(Any, controller._write_socket).close.assert_not_called()

        close_future.set_result(None)

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await close_task

        mock_endpoint.poll_runtime_events.assert_called_once()
        assert controller._endpoint is None
        cast(Any, controller._read_transport).close.assert_called_once()
        cast(Any, controller._write_socket).close.assert_called_once()

    async def test_close_executor_cancelled(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        loop = asyncio.get_running_loop()
        close_future: asyncio.Future[None] = loop.create_future()
        close_future.cancel()
        mocker.patch.object(target=loop, attribute="run_in_executor", return_value=close_future)

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await controller.close()

        assert controller._endpoint is mock_endpoint
        cast(Any, controller._read_transport).close.assert_not_called()
        cast(Any, controller._write_socket).close.assert_not_called()

    async def test_close_idempotent(self, controller: EndpointController) -> None:
        await controller.close()

        await controller.close()

        cast(Any, controller._write_socket).close.assert_called_once()

    async def test_close_not_started(self, mock_configuration: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        await controller.close()

        assert controller._is_closed is True

    async def test_close_success(
        self, controller: EndpointController, mock_endpoint: Any, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection

        def mock_close() -> None:
            mock_endpoint.poll_runtime_events.return_value = [(REACTOR_SHUTDOWN, (False,))]

        mock_endpoint.close.side_effect = mock_close

        await controller.close()

        assert controller._is_closed is True
        mock_endpoint.close.assert_called_once()
        mock_connection._emit_connection_event.assert_called_once()
        assert not controller._connections
        assert controller._endpoint is None
        cast(Any, controller._read_transport).close.assert_called_once()
        cast(Any, controller._write_socket).close.assert_called_once()

    async def test_create_connection_aborted(self, controller: EndpointController, mock_endpoint: Any) -> None:
        controller._is_aborted = True

        with pytest.raises(expected_exception=RuntimeError, match="runtime_reactor abort"):
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )

        mock_endpoint.create_connection.assert_not_called()

    async def test_create_connection_aborted_while_pending(self, controller: EndpointController) -> None:
        task = asyncio.create_task(
            coro=controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )
        )
        await asyncio.sleep(delay=0)

        controller._process_runtime_event(event_tuple=(REACTOR_SHUTDOWN, (True,)))

        with pytest.raises(expected_exception=RuntimeError, match="runtime_reactor abort"):
            await task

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

    async def test_create_connection_failure(self, controller: EndpointController, mock_endpoint: Any) -> None:
        exception = RuntimeError("runtime_socket_address convert invalid")
        mock_endpoint.create_connection.side_effect = exception

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 70000)], server_name="localhost"
            )

        assert exception_info.value is exception
        assert not controller._pending_manager._commands

    async def test_create_connection_not_started(self, mock_configuration: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        with pytest.raises(expected_exception=ValueError, match="runtime_reactor validate failed"):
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

    async def test_create_connection_while_closing(self, controller: EndpointController, mock_endpoint: Any) -> None:
        close_task = asyncio.create_task(coro=controller.close())
        await asyncio.sleep(delay=0)

        with pytest.raises(expected_exception=ValueError, match="runtime_reactor validate failed"):
            await controller.create_connection(
                authority="localhost", remote_addresses=[("127.0.0.1", 443)], server_name="localhost"
            )

        mock_endpoint.create_connection.assert_not_called()

        await close_task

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
                dispatcher=command_ids.append,
                exception_factory=None,
                canceller=cancelled_command_ids.append,
                releaser=released_results.append,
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
            coro=controller.execute_command(
                dispatcher=command_ids.append, exception_factory=None, canceller=cancelled_command_ids.append
            )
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
                dispatcher=command_ids.append,
                exception_factory=None,
                canceller=cancelled_command_ids.append,
                releaser=released_results.append,
            )
        )
        await asyncio.sleep(delay=0)
        controller._pending_manager.fail_command(command_id=command_ids[0], exception=ValueError("fail"))

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert cancelled_command_ids == []
        assert released_results == []

    async def test_execute_command_cancelled_cancels_command(self, controller: EndpointController) -> None:
        command_ids: list[int] = []
        cancelled_command_ids: list[int] = []
        released_results: list[object] = []
        task = asyncio.create_task(
            coro=controller.execute_command(
                dispatcher=command_ids.append,
                exception_factory=None,
                canceller=cancelled_command_ids.append,
                releaser=released_results.append,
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
        task = asyncio.create_task(
            coro=controller.execute_command(dispatcher=command_ids.append, exception_factory=None)
        )
        await asyncio.sleep(delay=0)

        task.cancel()

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await task

        assert len(command_ids) == 1
        assert not controller._pending_manager._commands

    async def test_execute_command_dispatcher_failure(self, controller: EndpointController) -> None:
        exception = OverflowError("can't convert negative int to unsigned")

        def dispatcher(command_id: int) -> None:
            raise exception

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await controller.execute_command(dispatcher=dispatcher, exception_factory=None)

        assert exception_info.value is exception
        assert not controller._pending_manager._commands

    def test_init_state(self, mock_configuration: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        assert controller._is_aborted is False
        assert controller._is_closed is False
        assert isinstance(controller._pending_manager, PendingCommandManager)
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    def test_is_running(self, controller: EndpointController) -> None:
        assert controller.is_running is True

    def test_is_running_aborted(self, controller: EndpointController) -> None:
        controller._is_aborted = True

        assert controller.is_running is False

    def test_is_running_not_started(self, mock_configuration: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        assert controller.is_running is False

    def test_local_addresses(self, controller: EndpointController, mock_endpoint: Any) -> None:
        mock_endpoint.local_addresses = [("127.0.0.1", 443)]

        assert controller.local_addresses == [("127.0.0.1", 443)]

    def test_local_addresses_aborted(self, controller: EndpointController) -> None:
        controller._is_aborted = True

        assert controller.local_addresses == []

    def test_local_addresses_not_started(self, mock_configuration: Any, mock_connection_factory: Any) -> None:
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        assert controller.local_addresses == []

    async def test_process_effects_complete_user_command(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command(exception_factory=None)
        effects = [(COMPLETE_USER_COMMAND, (command_id, "success_result"))]

        controller._process_effects(handle=1, effects=effects)

        assert future.done()
        assert future.result() == "success_result"

    def test_process_effects_emit_connection_event_closed(
        self, controller: EndpointController, mock_connection: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        controller._connections[mock_connection.handle] = mock_connection
        effects = [
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (None, None, None, ConnectionTermination.IDLE_TIMEOUT)))),
        ]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_connection_event.assert_called_once_with(
            event=ConnectionClosed(
                connection_handle=1,
                h3_error_code=None,
                quic_error_code=None,
                reason=None,
                termination=ConnectionTermination.IDLE_TIMEOUT,
            )
        )
        assert 1 not in controller._connections
        mock_warning.assert_not_called()

    def test_process_effects_emit_connection_event_closed_with_handler(
        self, mock_configuration: Any, mock_connection: Any, mock_connection_factory: Any, mocker: MockerFixture
    ) -> None:
        mock_connection_close_handler = mocker.Mock()
        controller = EndpointController(
            connection_factory=mock_connection_factory,
            configuration=mock_configuration,
            is_client=True,
            connection_close_handler=mock_connection_close_handler,
        )
        controller._connections[mock_connection.handle] = mock_connection
        effects = [
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (None, None, None, ConnectionTermination.IDLE_TIMEOUT)))),
        ]

        controller._process_effects(handle=1, effects=effects)

        mock_connection_close_handler.assert_called_once_with(1)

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
        effects = [(EMIT_STREAM_EVENT, ((STREAM_CLOSED, (None, None)), 20))]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_stream_event.assert_called_once_with(
            event=StreamClosed(receive_error=None, send_error=None, stream_id=20)
        )

    def test_process_effects_exception(self, controller: EndpointController, mocker: MockerFixture) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        effects = [(COMPLETE_USER_COMMAND, "not_a_tuple"), (FAIL_USER_COMMAND, "not_a_tuple")]

        controller._process_effects(handle=1, effects=effects)

        assert mock_warning.call_count == 2

    async def test_process_effects_fail_user_command(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command(exception_factory=None)
        exception = ValueError("fail")
        effects = [(FAIL_USER_COMMAND, (command_id, exception))]

        controller._process_effects(handle=1, effects=effects)

        assert future.done()
        assert future.exception() == exception

    def test_process_effects_multiple_effects_in_batch(
        self, controller: EndpointController, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        effects = [
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_ESTABLISHED, ()))),
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (None, None, None, ConnectionTermination.IDLE_TIMEOUT)))),
        ]

        controller._process_effects(handle=1, effects=effects)

        assert mock_connection._emit_connection_event.call_count == 2

    async def test_process_effects_return_user_command(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command(exception_factory=None)
        effects = [(RETURN_USER_COMMAND, (command_id,))]

        controller._process_effects(handle=1, effects=effects)

        assert future.done()
        assert future.result() is None

    def test_process_effects_unmatched_effect_continues_batch(
        self, controller: EndpointController, mocker: MockerFixture, mock_connection: Any
    ) -> None:
        controller._connections[mock_connection.handle] = mock_connection
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_effect",
            side_effect=[
                object(),
                EmitConnectionEvent(
                    event=ConnectionClosed(
                        connection_handle=1,
                        h3_error_code=None,
                        quic_error_code=None,
                        reason=None,
                        termination=ConnectionTermination.IDLE_TIMEOUT,
                    )
                ),
            ],
        )
        effects = [
            (999, None),
            (EMIT_CONNECTION_EVENT, (1, (CONNECTION_CLOSED, (None, None, None, ConnectionTermination.IDLE_TIMEOUT)))),
        ]

        controller._process_effects(handle=1, effects=effects)

        mock_connection._emit_connection_event.assert_called_once()

    async def test_process_runtime_event_command_failed(self, controller: EndpointController) -> None:
        command_id, future = controller._pending_manager.create_command(exception_factory=None)
        exception = WebTransportConnectionError("handshake failed")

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

        controller._process_runtime_event(event_tuple=(CONNECTION_SPAWNED, (1,)))

        mock_connection_factory.assert_called_once_with(controller, 1)
        assert controller._connections[1] is mock_connection

    async def test_process_runtime_event_reactor_shutdown(
        self, controller: EndpointController, mock_connection: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        controller._connections[mock_connection.handle] = mock_connection
        _, future = controller._pending_manager.create_command(exception_factory=None)

        controller._process_runtime_event(event_tuple=(REACTOR_SHUTDOWN, (False,)))

        mock_connection._emit_connection_event.assert_called_once_with(
            event=ConnectionClosed(
                connection_handle=1, h3_error_code=None, quic_error_code=None, reason=None, termination=None
            )
        )
        assert not controller._connections
        assert future.done()
        assert future.result() is None
        assert controller._is_aborted is False
        mock_warning.assert_not_called()

    def test_process_runtime_event_reactor_shutdown_panicking(
        self, mock_configuration: Any, mock_connection: Any, mock_connection_factory: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        mock_abort_handler = mocker.Mock()
        mock_connection_close_handler = mocker.Mock()
        controller = EndpointController(
            connection_factory=mock_connection_factory,
            configuration=mock_configuration,
            is_client=True,
            abort_handler=mock_abort_handler,
            connection_close_handler=mock_connection_close_handler,
        )
        controller._connections[mock_connection.handle] = mock_connection

        controller._process_runtime_event(event_tuple=(REACTOR_SHUTDOWN, (True,)))

        mock_connection_close_handler.assert_called_once_with(1)
        assert controller._is_aborted is True
        mock_warning.assert_called_once_with("runtime_reactor abort")
        mock_abort_handler.assert_called_once()
        assert repr(mock_abort_handler.call_args.args[0]) == repr(RuntimeError("runtime_reactor abort"))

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
        assert not controller._connections
        assert controller.is_running is True

    def test_process_runtime_events_failure(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        mock_endpoint.poll_runtime_events.side_effect = RuntimeError("poll error")
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")

        controller._process_runtime_events()

        mock_warning.assert_called_once_with("runtime_event receive failed", exc_info=True)

    def test_process_runtime_events_not_started(
        self, mock_configuration: Any, mock_connection_factory: Any, mocker: MockerFixture
    ) -> None:
        mock_warning = mocker.patch(target="pywebtransport._controller.controller._logger.warning")
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        controller._process_runtime_events()

        mock_warning.assert_not_called()

    def test_process_runtime_events_success(self, controller: EndpointController, mock_endpoint: Any) -> None:
        mock_endpoint.poll_runtime_events.return_value = [
            (CONNECTION_SPAWNED, (1,)),
            (CONNECTION_SPAWNED, (2,)),
        ]

        controller._process_runtime_events()

        mock_endpoint.poll_runtime_events.assert_called_once()
        assert list(controller._connections) == [1, 2]

    def test_send_protocol_event_exception(self, controller: EndpointController, mock_endpoint: Any) -> None:
        exception = OverflowError("number too large to fit in target type")
        mock_endpoint.handle_protocol_event.side_effect = exception

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            controller.send_protocol_event(
                handle=1, command_id=7, event=UserStopStream(command_id=7, error_code=2**32, stream_id=4)
            )

        assert exception_info.value is exception

    def test_send_protocol_event_success(
        self, controller: EndpointController, mock_endpoint: Any, mocker: MockerFixture
    ) -> None:
        event = UserDrainConnection(command_id=7)
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_protocol_event", return_value=(99, ())
        )

        controller.send_protocol_event(handle=1, command_id=7, event=event)

        mock_endpoint.handle_protocol_event.assert_called_once_with(handle=1, command_id=7, event=(99, ()))

    async def test_start_cancelled(
        self,
        mocker: MockerFixture,
        mock_endpoint: Any,
        mock_waker: Any,
        mock_configuration: Any,
        mock_connection_factory: Any,
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        read_socket, write_socket = socket.socketpair()
        mocker.patch(target="socket.socketpair", return_value=(read_socket, write_socket))
        loop = asyncio.get_running_loop()
        endpoint_future: asyncio.Future[Any] = loop.create_future()
        starting_event = asyncio.Event()

        def mock_run_in_executor(*args: Any, **kwargs: Any) -> asyncio.Future[Any]:
            starting_event.set()
            return endpoint_future

        mocker.patch.object(target=loop, attribute="run_in_executor", side_effect=mock_run_in_executor)
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )
        start_task = asyncio.create_task(coro=controller.start())
        await starting_event.wait()

        start_task.cancel()
        await asyncio.sleep(delay=0)

        assert write_socket.fileno() != -1

        endpoint_future.set_result(mock_endpoint)

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await start_task

        mock_endpoint.close.assert_called_once()
        assert write_socket.fileno() == -1
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    async def test_start_closed_while_starting(
        self,
        mocker: MockerFixture,
        mock_endpoint: Any,
        mock_waker: Any,
        mock_configuration: Any,
        mock_connection_factory: Any,
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        read_socket, write_socket = socket.socketpair()
        mocker.patch(target="socket.socketpair", return_value=(read_socket, write_socket))
        loop = asyncio.get_running_loop()
        endpoint_future: asyncio.Future[Any] = loop.create_future()
        starting_event = asyncio.Event()

        def mock_run_in_executor(*args: Any, **kwargs: Any) -> asyncio.Future[Any]:
            starting_event.set()
            return endpoint_future

        mocker.patch.object(target=loop, attribute="run_in_executor", side_effect=mock_run_in_executor)
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )
        start_task = asyncio.create_task(coro=controller.start())
        await starting_event.wait()

        close_task = asyncio.create_task(coro=controller.close())
        await asyncio.sleep(delay=0)
        endpoint_future.set_result(mock_endpoint)

        with pytest.raises(expected_exception=ValueError, match="runtime_reactor validate failed"):
            await start_task

        await close_task
        mock_endpoint.close.assert_called_once()
        assert write_socket.fileno() == -1
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    async def test_start_idempotent(self, controller: EndpointController, mock_endpoint: Any) -> None:
        await controller.start()

        assert controller._endpoint is mock_endpoint

    async def test_start_rollback_on_endpoint_failure(
        self, mocker: MockerFixture, mock_waker: Any, mock_configuration: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        mocker.patch(
            target="pywebtransport._controller.controller.Endpoint", side_effect=ValueError("mock endpoint error")
        )
        read_socket, write_socket = socket.socketpair()
        mocker.patch(target="socket.socketpair", return_value=(read_socket, write_socket))
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        with pytest.raises(expected_exception=ValueError, match="mock endpoint error"):
            await controller.start()

        await asyncio.sleep(delay=0)
        assert read_socket.fileno() == -1
        assert write_socket.fileno() == -1
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    async def test_start_rollback_on_executor_cancelled(
        self, mocker: MockerFixture, mock_waker: Any, mock_configuration: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        read_socket, write_socket = socket.socketpair()
        mocker.patch(target="socket.socketpair", return_value=(read_socket, write_socket))
        loop = asyncio.get_running_loop()
        endpoint_future: asyncio.Future[Any] = loop.create_future()
        endpoint_future.cancel()
        mocker.patch.object(target=loop, attribute="run_in_executor", return_value=endpoint_future)
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await controller.start()

        await asyncio.sleep(delay=0)
        assert read_socket.fileno() == -1
        assert write_socket.fileno() == -1
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    async def test_start_rollback_on_transport_failure(
        self, mocker: MockerFixture, mock_waker: Any, mock_configuration: Any, mock_connection_factory: Any
    ) -> None:
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        read_socket, write_socket = socket.socketpair()
        mocker.patch(target="socket.socketpair", return_value=(read_socket, write_socket))
        loop = asyncio.get_running_loop()
        mocker.patch.object(
            target=loop,
            attribute="create_connection",
            new_callable=mocker.AsyncMock,
            side_effect=OSError("mock transport error"),
        )
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        with pytest.raises(expected_exception=OSError, match="mock transport error"):
            await controller.start()

        assert read_socket.fileno() == -1
        assert write_socket.fileno() == -1
        assert controller._endpoint is None
        assert controller._read_transport is None
        assert controller._write_socket is None

    async def test_start_success(
        self,
        mocker: MockerFixture,
        mock_endpoint: Any,
        mock_waker: Any,
        mock_configuration: Any,
        mock_connection_factory: Any,
    ) -> None:
        clearing_event = asyncio.Event()
        mock_waker.clear.side_effect = clearing_event.set
        mocker.patch(target="pywebtransport._controller.controller.Endpoint", return_value=mock_endpoint)
        mocker.patch(target="pywebtransport._controller.controller.Waker", return_value=mock_waker)
        controller = EndpointController(
            connection_factory=mock_connection_factory, configuration=mock_configuration, is_client=True
        )

        await controller.start()

        assert isinstance(controller._read_transport, asyncio.Transport)
        assert isinstance(controller._write_socket, socket.socket)
        assert controller.is_running is True
        mock_endpoint.poll_runtime_events.assert_called_once()

        controller._write_socket.send(b"\x01")
        await clearing_event.wait()

        mock_waker.clear.assert_called_once()
        assert mock_endpoint.poll_runtime_events.call_count == 2

        await controller.close()

    def test_validate_protocol_event(self, mocker: MockerFixture) -> None:
        event = UserDrainConnection(command_id=7)
        mock_endpoint_class = mocker.patch(target="pywebtransport._controller.controller.Endpoint")
        mocker.patch(
            target="pywebtransport._controller.controller.conversion.convert_protocol_event", return_value=(99, ())
        )

        EndpointController.validate_protocol_event(event=event)

        mock_endpoint_class.validate_protocol_event.assert_called_once_with(event=(99, ()))

    @pytest.mark.parametrize(
        argnames="event_class, kwargs, max_error_code",
        argvalues=[
            (UserCloseConnection, {"reason": None}, 2**62 - 1),
            (UserCloseSession, {"reason": None, "session_id": 0}, 2**32 - 1),
            (UserResetStream, {"stream_id": 4}, 2**32 - 1),
            (UserStopStream, {"stream_id": 4}, 2**32 - 1),
        ],
    )
    def test_validate_protocol_event_error_code_range(
        self, event_class: type[Any], kwargs: dict[str, Any], max_error_code: int
    ) -> None:
        EndpointController.validate_protocol_event(event=event_class(command_id=1, error_code=max_error_code, **kwargs))

        with pytest.raises(expected_exception=OverflowError):
            EndpointController.validate_protocol_event(
                event=event_class(command_id=1, error_code=max_error_code + 1, **kwargs)
            )


class TestWakerProtocol:

    def test_data_received(self, mocker: MockerFixture) -> None:
        mock_waker = mocker.create_autospec(spec=Waker, instance=True)
        mock_wake_handler = mocker.Mock()
        manager = mocker.Mock()
        manager.attach_mock(mock=mock_waker.clear, attribute="clear")
        manager.attach_mock(mock=mock_wake_handler, attribute="wake_handler")
        protocol = _WakerProtocol(waker=mock_waker, wake_handler=mock_wake_handler)

        protocol.data_received(b"\x01")

        assert [mock_call[0] for mock_call in manager.mock_calls] == ["clear", "wake_handler"]

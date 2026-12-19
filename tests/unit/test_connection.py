"""Unit tests for the pywebtransport.connection module."""

import asyncio
import dataclasses
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfig,
    ConnectionClosed,
    ConnectionError,
    ConnectionEstablished,
    ErrorCodes,
    SessionClosed,
    SessionDataBlocked,
    SessionError,
    SessionPending,
    SessionReady,
    SessionRequestReceived,
    StreamAllDataCommitted,
    StreamClosed,
    StreamError,
    StreamOpened,
    TimeoutError,
    WebTransportBidirectionalStream,
    WebTransportConnection,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportSession,
    WebTransportStream,
)
from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    UserCancelCreateSessionCommand,
    UserCloseConnection,
    UserCreateSession,
    UserDrainConnection,
    UserGetConnectionDiagnostics,
    UserGetPeerCertificates,
)
from pywebtransport.connection import ConnectionDiagnostics
from pywebtransport.events import EventEmitter
from pywebtransport.types import ConnectionState, StreamDirection


class TestConnectionDiagnostics:

    def test_init(self) -> None:
        diagnostics = ConnectionDiagnostics(
            close_code=None,
            close_reason=None,
            closed_at=None,
            connected_at=100.0,
            connection_handle=42,
            is_client=True,
            local_goaway_sent=False,
            peer_enable_connect_protocol=1,
            peer_goaway_received=False,
            peer_h3_datagram=1,
            peer_initial_max_data=4 * 1024 * 1024,
            peer_initial_max_streams_bidi=10,
            peer_initial_max_streams_uni=10,
            peer_max_datagram_frame_size_received=True,
            peer_max_field_section_size=65536,
            peer_settings_received=True,
            peer_wt_enabled=1,
            state=ConnectionState.CONNECTED,
        )

        assert diagnostics.close_code is None
        assert diagnostics.close_reason is None
        assert diagnostics.closed_at is None
        assert diagnostics.connected_at == 100.0
        assert diagnostics.connection_handle == 42
        assert diagnostics.is_client is True
        assert diagnostics.local_goaway_sent is False
        assert diagnostics.peer_enable_connect_protocol == 1
        assert diagnostics.peer_goaway_received is False
        assert diagnostics.peer_h3_datagram == 1
        assert diagnostics.peer_initial_max_data == 4 * 1024 * 1024
        assert diagnostics.peer_initial_max_streams_bidi == 10
        assert diagnostics.peer_initial_max_streams_uni == 10
        assert diagnostics.peer_max_datagram_frame_size_received is True
        assert diagnostics.peer_max_field_section_size == 65536
        assert diagnostics.peer_settings_received is True
        assert diagnostics.peer_wt_enabled == 1
        assert diagnostics.state == ConnectionState.CONNECTED

        with pytest.raises(expected_exception=dataclasses.FrozenInstanceError):
            cast(Any, diagnostics).state = ConnectionState.CLOSED

        assert not hasattr(diagnostics, "__dict__")


class TestWebTransportConnection:

    @pytest.fixture
    def connection(self, mock_config: Any, mock_controller: Any, mocker: MockerFixture) -> WebTransportConnection:
        connection = WebTransportConnection(handle=42, controller=mock_controller, config=mock_config, is_client=True)
        connection.events = mocker.create_autospec(spec=EventEmitter, instance=True)

        return connection

    @pytest.fixture
    def mock_config(self, mocker: MockerFixture) -> Any:
        config = mocker.create_autospec(spec=ClientConfig, instance=True)

        return config

    @pytest.fixture
    def mock_controller(self, mocker: MockerFixture) -> Any:
        controller = mocker.create_autospec(spec=EndpointController, instance=True)
        controller.get_remote_address.return_value = ("127.0.0.1", 443)

        return controller

    @pytest.fixture
    def mock_session_class(self, mocker: MockerFixture) -> Any:
        return mocker.patch(target="pywebtransport.connection.WebTransportSession")

    async def test_close_already_closed(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        connection._handle_closed()

        await connection.close()

        mock_controller.execute_command.assert_not_called()

    async def test_close_cancelled(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = asyncio.CancelledError

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await connection.close()

    async def test_close_connection_error_channel_closed(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        mock_controller.execute_command.side_effect = ConnectionError(message="channel closed")
        spy_logger = mocker.patch(target="pywebtransport.connection._logger")

        await connection.close()

        spy_logger.warning.assert_not_called()

    async def test_close_connection_error_warning(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        mock_controller.execute_command.side_effect = ConnectionError(message="something failed")
        spy_logger = mocker.patch(target="pywebtransport.connection._logger")

        await connection.close()

        spy_logger.warning.assert_called_with(
            "wt_connection close failed connection_handle=%d err=%s", 42, mocker.ANY, exc_info=True
        )

    async def test_close_generic_error(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        mock_controller.execute_command.side_effect = ValueError("unexpected")
        spy_logger = mocker.patch(target="pywebtransport.connection._logger")

        await connection.close()

        spy_logger.warning.assert_called_with(
            "wt_connection close failed connection_handle=%d err=%s", 42, mocker.ANY, exc_info=True
        )

    async def test_close_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any) -> None:
            dispatcher(123)

        mock_controller.execute_command.side_effect = fake_execute

        await connection.close()

        mock_controller.send_protocol_event.assert_called_once()
        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] == 123
        assert isinstance(event, UserCloseConnection)
        assert event.command_id == 123
        assert event.error_code == ErrorCodes.H3_NO_ERROR
        assert event.reason is None

    async def test_context_manager(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        async with connection as entered_connection:
            assert entered_connection is connection

        spy_close.assert_awaited_once_with(error_code=ErrorCodes.H3_NO_ERROR)

    async def test_context_manager_cancelled(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        with pytest.raises(expected_exception=asyncio.CancelledError):
            async with connection:
                raise asyncio.CancelledError

        spy_close.assert_awaited_once_with(error_code=ErrorCodes.H3_NO_ERROR)

    async def test_context_manager_exception_with_error_code(
        self, connection: WebTransportConnection, mocker: MockerFixture
    ) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        with pytest.raises(expected_exception=ConnectionError):
            async with connection:
                raise ConnectionError(message="fail", error_code=123)

        spy_close.assert_awaited_once_with(error_code=123)

    async def test_context_manager_generic_error(
        self, connection: WebTransportConnection, mocker: MockerFixture
    ) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        with pytest.raises(expected_exception=RuntimeError):
            async with connection:
                raise RuntimeError("fail")

        spy_close.assert_awaited_once_with(error_code=ErrorCodes.H3_INTERNAL_ERROR)

    async def test_create_session_cancelled(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any, canceller: Any, releaser: Any) -> Any:
            dispatcher(100)
            canceller(100)
            raise asyncio.CancelledError

        mock_controller.execute_command.side_effect = fake_execute

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await connection.create_session(path="/")

        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] == 100
        assert isinstance(event, UserCancelCreateSessionCommand)
        assert event.command_id == 100

    async def test_create_session_closed(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        connection._handle_closed()

        with pytest.raises(
            expected_exception=ConnectionError, match="wt_connection resolve failed connection_handle=42"
        ):
            await connection.create_session(path="/")

        mock_controller.execute_command.assert_not_called()

    async def test_create_session_connection_error(
        self, connection: WebTransportConnection, mock_controller: Any
    ) -> None:
        mock_controller.execute_command.side_effect = ConnectionError(message="fail")

        with pytest.raises(expected_exception=ConnectionError):
            await connection.create_session(path="/")

    async def test_create_session_generic_error(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = ValueError("fail")

        with pytest.raises(expected_exception=SessionError, match="wt_session create failed connection_handle=42"):
            await connection.create_session(path="/")

    @pytest.mark.parametrize(
        argnames="kwargs, expected_headers, expected_wt_available_protocols",
        argvalues=[
            ({"headers": {"a": "b"}, "wt_available_protocols": ["h3"]}, {"a": "b"}, ["h3"]),
            ({}, {}, None),
        ],
    )
    async def test_create_session_success(
        self,
        connection: WebTransportConnection,
        mock_controller: Any,
        mocker: MockerFixture,
        kwargs: dict[str, Any],
        expected_headers: dict[str, str],
        expected_wt_available_protocols: list[str] | None,
    ) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any, canceller: Any, releaser: Any) -> Any:
            dispatcher(100)
            return resolver(1)

        mock_controller.execute_command.side_effect = fake_execute
        session_mock = mocker.create_autospec(spec=WebTransportSession, instance=True)
        connection._session_handles[1] = session_mock

        session = await connection.create_session(path="/", **kwargs)

        assert session is session_mock
        mock_controller.send_protocol_event.assert_called_once()
        call_kwargs = mock_controller.send_protocol_event.call_args[1]

        assert call_kwargs["handle"] == 42
        event = call_kwargs["event"]
        assert isinstance(event, UserCreateSession)
        assert event.command_id == 100
        assert event.headers == expected_headers
        assert event.path == "/"
        assert event.wt_available_protocols == expected_wt_available_protocols

    async def test_create_session_timeout(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = asyncio.TimeoutError

        with pytest.raises(expected_exception=TimeoutError, match="wt_session create failed connection_handle=42"):
            await connection.create_session(path="/")

    async def test_diagnose_cancelled(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = asyncio.CancelledError

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await connection.diagnose()

    async def test_diagnose_closed(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        connection._handle_closed()

        with pytest.raises(
            expected_exception=ConnectionError, match="wt_connection resolve failed connection_handle=42"
        ):
            await connection.diagnose()

        mock_controller.execute_command.assert_not_called()

    async def test_diagnose_connection_error(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = ConnectionError(message="fail")

        with pytest.raises(expected_exception=ConnectionError):
            await connection.diagnose()

    async def test_diagnose_generic_error(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.execute_command.side_effect = ValueError("fail")

        with pytest.raises(expected_exception=ConnectionError, match="wt_connection resolve failed"):
            await connection.diagnose()

    async def test_diagnose_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        diagnostic_data_raw: dict[str, Any] = {
            "close_code": None,
            "close_reason": None,
            "closed_at": None,
            "connected_at": 1.0,
            "connection_handle": 42,
            "is_client": True,
            "local_goaway_sent": False,
            "peer_enable_connect_protocol": 1,
            "peer_goaway_received": False,
            "peer_h3_datagram": 1,
            "peer_initial_max_data": 4 * 1024 * 1024,
            "peer_initial_max_streams_bidi": 10,
            "peer_initial_max_streams_uni": 10,
            "peer_max_datagram_frame_size_received": True,
            "peer_max_field_section_size": 65536,
            "peer_settings_received": True,
            "peer_wt_enabled": 1,
            "state": ConnectionState.CONNECTED,
        }

        async def fake_execute(dispatcher: Any, resolver: Any) -> dict[str, Any]:
            dispatcher(1)
            return diagnostic_data_raw

        mock_controller.execute_command.side_effect = fake_execute

        diagnostics = await connection.diagnose()

        assert diagnostics == ConnectionDiagnostics(**diagnostic_data_raw)
        mock_controller.send_protocol_event.assert_called_once()

        kwargs = mock_controller.send_protocol_event.call_args[1]

        assert kwargs["handle"] == 42
        event = kwargs["event"]
        assert isinstance(event, UserGetConnectionDiagnostics)
        assert event.command_id == 1

    async def test_drain_closed(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        connection._handle_closed()

        with pytest.raises(
            expected_exception=ConnectionError, match="wt_connection resolve failed connection_handle=42"
        ):
            await connection.drain()

        mock_controller.execute_command.assert_not_called()

    async def test_drain_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any) -> None:
            dispatcher(123)

        mock_controller.execute_command.side_effect = fake_execute

        await connection.drain()

        mock_controller.send_protocol_event.assert_called_once()
        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] == 123
        assert isinstance(event, UserDrainConnection)
        assert event.command_id == 123

    def test_emit_connection_event_closed(self, connection: WebTransportConnection) -> None:
        event = ConnectionClosed(connection_handle=42, error_code=0, reason="")

        connection._emit_connection_event(event=event)

        assert connection.is_closed is True
        cast(Any, connection.events._emit).assert_called_once_with(event=event)

    def test_emit_connection_event_established(self, connection: WebTransportConnection) -> None:
        event = ConnectionEstablished(connection_handle=42)

        connection._emit_connection_event(event=event)

        assert connection.is_closed is False
        cast(Any, connection.events._emit).assert_called_once_with(event=event)

    def test_emit_session_event_and_close(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._session_handles[1] = session_handle
        blocked_event = SessionDataBlocked(session_id=1)

        connection._emit_session_event(event=blocked_event)

        session_handle.events._emit.assert_called_once_with(event=blocked_event)

        closed_event = SessionClosed(error_code=7, reason="", response_headers=None, session_id=1, status_code=None)
        connection._emit_session_event(event=closed_event)

        assert 1 not in connection._session_handles
        session_handle._handle_closed.assert_called_once_with(response_headers=None, status_code=None, error_code=7)
        session_handle.events._emit.assert_called_with(event=closed_event)

    def test_emit_session_event_client_creation(
        self, connection: WebTransportConnection, mock_session_class: Any
    ) -> None:
        event = SessionPending(headers=(), path="/", session_id=1, wt_available_protocols=("h3",))

        connection._emit_session_event(event=event)

        session = mock_session_class.return_value
        mock_session_class.assert_called_once_with(
            session_id=1, connection=connection, path="/", headers=(), wt_available_protocols=("h3",)
        )
        assert connection._session_handles[1] is session
        assert connection._incoming_sessions.empty()
        cast(Any, connection.events._emit).assert_called_once_with(event=event)

    def test_emit_session_event_ready(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._session_handles[1] = session_handle
        event = SessionReady(response_headers=((b":status", b"200"),), session_id=1, status_code=200, wt_protocol="h3")

        connection._emit_session_event(event=event)

        session_handle._handle_ready.assert_called_once_with(
            response_headers=((b":status", b"200"),), wt_protocol="h3", status_code=200
        )
        session_handle.events._emit.assert_called_once_with(event=event)

    def test_emit_session_event_server_request(
        self, connection: WebTransportConnection, mock_session_class: Any
    ) -> None:
        event = SessionRequestReceived(headers=(), path="/", session_id=2, wt_available_protocols=None)

        connection._emit_session_event(event=event)

        assert connection._session_handles[2] is mock_session_class.return_value
        assert connection._incoming_sessions.get_nowait() is mock_session_class.return_value

    def test_emit_stream_event_all_data_committed(
        self, connection: WebTransportConnection, mocker: MockerFixture
    ) -> None:
        stream_handle = mocker.create_autospec(spec=WebTransportStream, instance=True)
        stream_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._stream_handles[10] = stream_handle
        event = StreamAllDataCommitted(stream_id=10)

        connection._emit_stream_event(event=event)

        stream_handle._handle_closed.assert_not_called()
        stream_handle.events._emit.assert_called_once_with(event=event)

    def test_emit_stream_event_closed(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        stream_handle = mocker.create_autospec(spec=WebTransportStream, instance=True)
        stream_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._stream_handles[10] = stream_handle
        event = StreamClosed(stream_id=10)

        connection._emit_stream_event(event=event)

        assert 10 not in connection._stream_handles
        stream_handle._handle_closed.assert_called_once_with()
        stream_handle.events._emit.assert_called_once_with(event=event)

    @pytest.mark.parametrize(
        argnames="direction, handle_class, is_peer_initiated",
        argvalues=[
            (StreamDirection.BIDIRECTIONAL, WebTransportBidirectionalStream, True),
            (StreamDirection.RECEIVE_ONLY, WebTransportReceiveStream, True),
            (StreamDirection.SEND_ONLY, WebTransportSendStream, False),
        ],
    )
    def test_emit_stream_event_opened_success(
        self,
        connection: WebTransportConnection,
        mocker: MockerFixture,
        direction: StreamDirection,
        handle_class: type[WebTransportStream],
        is_peer_initiated: bool,
    ) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._session_handles[1] = session_handle
        event = StreamOpened(direction=direction, is_peer_initiated=is_peer_initiated, session_id=1, stream_id=10)

        connection._emit_stream_event(event=event)

        stream = connection._stream_handles[10]
        assert isinstance(stream, handle_class)
        assert stream.stream_id == 10
        assert stream.session is session_handle
        assert stream.is_peer_initiated is is_peer_initiated
        session_handle._handle_stream_opened.assert_called_once_with(stream=stream)
        session_handle.events._emit.assert_called_once_with(event=event)

    async def test_execute_command_cancel_event_factory(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)

        async def fake_execute(dispatcher: Any, resolver: Any, canceller: Any, releaser: Any) -> None:
            dispatcher(99)
            canceller(99)
            releaser(session_handle)

        mock_controller.execute_command.side_effect = fake_execute
        event = UserCreateSession(command_id=99, headers={}, path="/", wt_available_protocols=None)
        cancel_event = UserCancelCreateSessionCommand(command_id=99)

        await connection._execute_command(
            event_factory=lambda command_id: event, cancel_event_factory=lambda command_id: cancel_event
        )

        assert mock_controller.send_protocol_event.call_args_list == [
            mocker.call(handle=42, command_id=99, event=event),
            mocker.call(handle=42, command_id=99, event=cancel_event),
        ]
        mock_controller.create_task.assert_called_once()
        session_handle.close.assert_not_awaited()

        await mock_controller.create_task.call_args.kwargs["coro"]

        session_handle.close.assert_awaited_once_with()

    async def test_execute_command_success(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any) -> str:
            dispatcher(99)
            return "done"

        mock_controller.execute_command.side_effect = fake_execute
        event = UserGetConnectionDiagnostics(command_id=99)

        resolver = mocker.Mock()

        result = await connection._execute_command(event_factory=lambda command_id: event, resolver=resolver)

        assert result == "done"
        mock_controller.execute_command.assert_called_once()
        assert mock_controller.execute_command.call_args.kwargs["resolver"] is resolver
        mock_controller.send_protocol_event.assert_called_once_with(handle=42, command_id=99, event=event)

    async def test_get_peer_certificates_closed(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        connection._handle_closed()

        with pytest.raises(
            expected_exception=ConnectionError, match="wt_connection resolve failed connection_handle=42"
        ):
            await connection.get_peer_certificates()

        mock_controller.execute_command.assert_not_called()

    async def test_get_peer_certificates_success(
        self, connection: WebTransportConnection, mock_controller: Any
    ) -> None:
        async def fake_execute(dispatcher: Any, resolver: Any) -> list[bytes]:
            dispatcher(123)
            return [b"cert"]

        mock_controller.execute_command.side_effect = fake_execute

        peer_certificates = await connection.get_peer_certificates()

        assert peer_certificates == [b"cert"]
        mock_controller.send_protocol_event.assert_called_once()
        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] == 123
        assert isinstance(event, UserGetPeerCertificates)
        assert event.command_id == 123

    def test_handle_closed(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        stream_handle = mocker.create_autospec(spec=WebTransportStream, instance=True)
        connection._session_handles[1] = session_handle
        connection._stream_handles[10] = stream_handle

        connection._handle_closed()

        assert connection.is_closed is True
        session_handle._handle_closed.assert_called_once_with(response_headers=None, status_code=None, error_code=None)
        stream_handle._handle_closed.assert_called_once_with()
        assert not connection._session_handles
        assert not connection._stream_handles
        assert connection._incoming_sessions.get_nowait() is None

    async def test_incoming_sessions_until_closed(
        self, connection: WebTransportConnection, mocker: MockerFixture
    ) -> None:
        session = mocker.create_autospec(spec=WebTransportSession, instance=True)
        connection._incoming_sessions.put_nowait(item=session)
        connection._incoming_sessions.put_nowait(item=None)

        sessions = [item async for item in connection.incoming_sessions()]

        assert sessions == [session]
        assert connection._incoming_sessions.get_nowait() is None

    def test_init(
        self,
        connection: WebTransportConnection,
        mock_config: Any,
        mock_controller: Any,
    ) -> None:
        assert connection._handle == 42
        assert connection._controller is mock_controller
        assert connection._config is mock_config
        assert connection._is_client is True
        assert isinstance(connection._incoming_sessions, asyncio.Queue)
        assert connection._is_closed is False
        assert connection._session_handles == {}
        assert connection._stream_handles == {}
        assert connection.events is not None

        assert not hasattr(connection, "__dict__")

    def test_properties(self, connection: WebTransportConnection, mock_config: Any) -> None:
        assert connection.config is mock_config
        assert connection.handle == 42
        assert connection.is_client is True
        assert connection.is_closed is False

    async def test_release_handle_stream(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        stream_handle = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)

        await connection._release_handle(handle=stream_handle)

        stream_handle.close.assert_awaited_once_with(error_code=ErrorCodes.APP_NO_ERROR)

    @pytest.mark.parametrize(argnames="exception_class", argvalues=[ConnectionError, StreamError])
    async def test_release_handle_stream_failure(
        self,
        connection: WebTransportConnection,
        mocker: MockerFixture,
        exception_class: type[ConnectionError] | type[StreamError],
    ) -> None:
        error = exception_class(message="fail")
        stream_handle = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)
        stream_handle.stream_id = 10
        stream_handle.close.side_effect = error
        spy_logger = mocker.patch(target="pywebtransport.connection._logger")

        await connection._release_handle(handle=stream_handle)

        spy_logger.warning.assert_called_with("wt_stream abort failed stream_id=%d err=%s", 10, error, exc_info=True)

    def test_remote_address(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        assert connection.remote_address == ("127.0.0.1", 443)
        mock_controller.get_remote_address.assert_called_once_with(handle=42)

        mock_controller.get_remote_address.reset_mock()

        assert connection.remote_address == ("127.0.0.1", 443)
        mock_controller.get_remote_address.assert_called_once_with(handle=42)

    def test_remote_address_returns_none(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        mock_controller.get_remote_address.return_value = None

        assert connection.remote_address is None

        mock_controller.get_remote_address.assert_called_once_with(handle=42)

    def test_resolve_stream_handle_success(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        stream_handle = mocker.create_autospec(spec=WebTransportStream, instance=True)
        connection._stream_handles[10] = stream_handle

        result = connection._resolve_stream_handle(10)

        assert result is stream_handle

    def test_sessions(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        session = mocker.create_autospec(spec=WebTransportSession, instance=True)
        connection._session_handles[1] = session

        assert connection.sessions == [session]

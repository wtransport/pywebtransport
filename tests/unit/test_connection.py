"""Unit tests for the pywebtransport.connection module."""

import asyncio
import dataclasses
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfiguration,
    ConnectionClosed,
    ConnectionDiagnostics,
    ConnectionEstablished,
    ConnectionState,
    ConnectionTermination,
    EventEmitter,
    H3ErrorCode,
    ServerConfiguration,
    SessionClosed,
    SessionDataBlocked,
    SessionPending,
    SessionReady,
    SessionRequestReceived,
    StreamAllDataCommitted,
    StreamClosed,
    StreamDirection,
    StreamOpened,
    WebTransportBidirectionalStream,
    WebTransportConnection,
    WebTransportConnectionError,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportSession,
    WebTransportSessionError,
    WebTransportStream,
    WebTransportStreamError,
    __version__,
)
from pywebtransport._controller.controller import EndpointController
from pywebtransport._controller.events import (
    UserCancelCreateSessionCommand,
    UserCloseConnection,
    UserCreateSession,
    UserDrainConnection,
    UserGetConnectionDiagnostics,
    UserGetPeerCertificates,
    UserGetRemoteAddress,
)
from pywebtransport.connection import _merge_headers


class TestConnectionDiagnostics:

    def test_init(self) -> None:
        diagnostics = ConnectionDiagnostics(
            connected_at=100.0,
            connection_handle=42,
            error=None,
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

        assert diagnostics.connected_at == 100.0
        assert diagnostics.connection_handle == 42
        assert diagnostics.error is None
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
    def connection(
        self, mock_configuration: Any, mock_controller: Any, mocker: MockerFixture
    ) -> WebTransportConnection:
        connection = WebTransportConnection(
            handle=42, controller=mock_controller, configuration=mock_configuration, is_client=True
        )
        connection.events = mocker.create_autospec(spec=EventEmitter, instance=True)

        return connection

    @pytest.fixture
    def connection_error(self) -> WebTransportConnectionError:
        return WebTransportConnectionError(
            message="wt_connection validate failed",
            termination=ConnectionTermination.PEER_CLOSE,
            h3_error_code=H3ErrorCode.H3_NO_ERROR,
            reason="bye",
        )

    @pytest.fixture
    def mock_configuration(self, mocker: MockerFixture) -> Any:
        configuration = mocker.create_autospec(spec=ClientConfiguration, instance=True)
        configuration.headers = ()
        configuration.stream_create_timeout = 10.0
        configuration.wt_available_protocols = None

        return configuration

    @pytest.fixture
    def mock_controller(self, mocker: MockerFixture) -> Any:
        controller = mocker.create_autospec(spec=EndpointController, instance=True)

        return controller

    @pytest.fixture
    def mock_session_class(self, mocker: MockerFixture) -> Any:
        return mocker.patch(target="pywebtransport.connection.WebTransportSession")

    async def test_close_already_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        await connection.close()

        mock_controller.execute_command.assert_not_called()

    async def test_close_already_closed_type_error(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=TypeError):
            await connection.close(reason=123)  # type: ignore[arg-type]

    async def test_close_failure(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        error = OverflowError("can't convert negative int to unsigned")
        mock_controller.execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await connection.close(error_code=-1)

        assert exception_info.value is error

    async def test_close_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> None:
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
        assert event.error_code == H3ErrorCode.H3_NO_ERROR
        assert event.reason is None

    async def test_context_manager(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        async with connection as entered_connection:
            assert entered_connection is connection

        spy_close.assert_awaited_once_with()

    async def test_context_manager_exception_with_error_code(
        self, connection: WebTransportConnection, mocker: MockerFixture
    ) -> None:
        spy_close = mocker.patch.object(target=WebTransportConnection, attribute="close", new_callable=mocker.AsyncMock)

        class CustomError(Exception):
            error_code = 999

        with pytest.raises(expected_exception=CustomError):
            async with connection:
                raise CustomError()

        spy_close.assert_awaited_once_with()

    async def test_create_session_cancelled(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(
            dispatcher: Any, exception_factory: Any, resolver: Any, canceller: Any, releaser: Any
        ) -> Any:
            dispatcher(100)
            canceller(100)
            raise asyncio.CancelledError

        mock_controller.execute_command.side_effect = fake_execute

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await connection.create_session(path="/")

        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] is None
        assert isinstance(event, UserCancelCreateSessionCommand)
        assert event.command_id == 100

    async def test_create_session_cancelled_when_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        async def fake_execute(
            dispatcher: Any, exception_factory: Any, resolver: Any, canceller: Any, releaser: Any
        ) -> Any:
            connection._handle_closed(error=connection_error)
            canceller(100)
            raise asyncio.CancelledError

        mock_controller.execute_command.side_effect = fake_execute

        with pytest.raises(expected_exception=asyncio.CancelledError):
            await connection.create_session(path="/")

        mock_controller.send_protocol_event.assert_not_called()

    async def test_create_session_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await connection.create_session(path="/")

        assert exception_info.value is not connection_error
        assert repr(exception_info.value) == repr(connection_error)
        mock_controller.execute_command.assert_not_called()

    async def test_create_session_closed_type_error(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=TypeError):
            await connection.create_session(path="/", headers={1: "a"})  # type: ignore[dict-item]

    async def test_create_session_failure(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_controller.execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await connection.create_session(path="/")

        assert exception_info.value is error

    async def test_create_session_server_connection(self, mock_controller: Any) -> None:
        connection = WebTransportConnection(
            handle=42,
            controller=mock_controller,
            configuration=ServerConfiguration(certfile="cert.pem", keyfile="key.pem"),
            is_client=False,
        )
        error = ValueError("wt_connection validate invalid")

        async def fake_execute(
            dispatcher: Any, exception_factory: Any, resolver: Any, canceller: Any, releaser: Any
        ) -> Any:
            dispatcher(100)
            raise error

        mock_controller.execute_command.side_effect = fake_execute

        with pytest.raises(expected_exception=ValueError) as exception_info:
            await connection.create_session(path="/", headers={"a": "b"}, wt_available_protocols=["h3"])

        mock_controller.send_protocol_event.assert_called_once_with(
            handle=42,
            command_id=100,
            event=UserCreateSession(command_id=100, headers={"a": "b"}, path="/", wt_available_protocols=["h3"]),
        )
        assert exception_info.value is error

    @pytest.mark.parametrize(
        argnames="configuration, kwargs, expected_headers, expected_wt_available_protocols",
        argvalues=[
            (ClientConfiguration(), {}, [(b"user-agent", f"PyWebTransport/{__version__}")], None),
            (
                ClientConfiguration(headers={"User-Agent": "ConfigUA/1.0"}, wt_available_protocols=["h3"]),
                {},
                [(b"user-agent", "ConfigUA/1.0")],
                ["h3"],
            ),
            (
                ClientConfiguration(headers={"x-global": "1", "x-tenant": "a"}, wt_available_protocols=["h3"]),
                {"headers": {"User-Agent": "ExplicitUA/1.0", "X-Global": "2"}, "wt_available_protocols": []},
                [(b"x-tenant", "a"), (b"user-agent", "ExplicitUA/1.0"), (b"x-global", "2")],
                [],
            ),
        ],
    )
    async def test_create_session_success(
        self,
        mock_controller: Any,
        mocker: MockerFixture,
        configuration: ClientConfiguration,
        kwargs: dict[str, Any],
        expected_headers: list[tuple[bytes, str]],
        expected_wt_available_protocols: list[str] | None,
    ) -> None:
        connection = WebTransportConnection(
            handle=42, controller=mock_controller, configuration=configuration, is_client=True
        )

        async def fake_execute(
            dispatcher: Any, exception_factory: Any, resolver: Any, canceller: Any, releaser: Any
        ) -> Any:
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

    async def test_create_session_timeout(
        self, connection: WebTransportConnection, mock_configuration: Any, mock_controller: Any
    ) -> None:
        async def fake_execute(**kwargs: Any) -> Any:
            await asyncio.Event().wait()

        mock_configuration.stream_create_timeout = 0.01
        mock_controller.execute_command.side_effect = fake_execute

        with pytest.raises(expected_exception=TimeoutError):
            await connection.create_session(path="/")

    async def test_diagnose_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await connection.diagnose()

        assert exception_info.value is not connection_error
        assert repr(exception_info.value) == repr(connection_error)
        mock_controller.execute_command.assert_not_called()

    async def test_diagnose_failure(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_controller.execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await connection.diagnose()

        assert exception_info.value is error

    async def test_diagnose_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        diagnostic_data_raw: dict[str, Any] = {
            "connected_at": 1.0,
            "connection_handle": 42,
            "error": None,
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

        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> dict[str, Any]:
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

    async def test_drain_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await connection.drain()

        assert exception_info.value is not connection_error
        assert repr(exception_info.value) == repr(connection_error)
        mock_controller.execute_command.assert_not_called()

    async def test_drain_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> None:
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

    def test_emit_connection_event_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError
    ) -> None:
        event = ConnectionClosed(
            connection_handle=42,
            h3_error_code=H3ErrorCode.H3_NO_ERROR,
            quic_error_code=None,
            reason="bye",
            termination=ConnectionTermination.PEER_CLOSE,
        )

        connection._emit_connection_event(event=event)

        assert connection.is_closed is True
        assert repr(connection._error) == repr(connection_error)
        cast(Any, connection.events._emit).assert_called_once_with(event=event)

    def test_emit_connection_event_closed_by_runtime(self, connection: WebTransportConnection) -> None:
        event = ConnectionClosed(
            connection_handle=42, h3_error_code=None, quic_error_code=None, reason=None, termination=None
        )

        connection._emit_connection_event(event=event)

        assert connection.is_closed is True
        assert repr(connection._error) == repr(RuntimeError("runtime_reactor abort"))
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
        connection._incoming_sessions.update({1: session_handle, 2: session_handle})
        blocked_event = SessionDataBlocked(session_id=1)

        connection._emit_session_event(event=blocked_event)

        session_handle.events._emit.assert_called_once_with(event=blocked_event)

        closed_event = SessionClosed(
            connection_error=None,
            error_code=7,
            reason="bye",
            response_headers=((b":status", b"200"),),
            session_id=1,
            status_code=200,
        )
        connection._emit_session_event(event=closed_event)

        assert 1 not in connection._session_handles
        assert connection._incoming_sessions == {2: session_handle}
        session_handle._handle_closed.assert_called_once()
        assert repr(session_handle._handle_closed.call_args.kwargs["error"]) == repr(
            WebTransportSessionError(
                message="wt_session validate failed",
                response_headers=((b":status", b"200"),),
                status_code=200,
                error_code=7,
                reason="bye",
            )
        )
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
        assert not connection._incoming_sessions
        cast(Any, connection.events._emit).assert_called_once_with(event=event)

    def test_emit_session_event_closed_by_connection(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mocker: MockerFixture
    ) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._session_handles[1] = session_handle
        event = SessionClosed(
            connection_error=connection_error,
            error_code=None,
            reason=None,
            response_headers=None,
            session_id=1,
            status_code=None,
        )

        connection._emit_session_event(event=event)

        assert 1 not in connection._session_handles
        session_handle._handle_closed.assert_called_once_with(error=connection_error)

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
        assert connection._incoming_sessions == {2: mock_session_class.return_value}
        assert connection._incoming_sessions_updated.is_set()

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
        receive_error = WebTransportStreamError(message="wt_receive_stream validate failed", error_code=1)
        send_error = WebTransportStreamError(message="wt_send_stream validate failed", error_code=2)
        event = StreamClosed(receive_error=receive_error, send_error=send_error, stream_id=10)

        connection._emit_stream_event(event=event)

        assert 10 not in connection._stream_handles
        stream_handle._handle_closed.assert_called_once_with(receive_error=receive_error, send_error=send_error)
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

        async def fake_execute(
            dispatcher: Any, exception_factory: Any, resolver: Any, canceller: Any, releaser: Any
        ) -> None:
            dispatcher(99)
            canceller(99)
            releaser(session_handle)

        mock_controller.execute_command.side_effect = fake_execute
        event = UserCreateSession(command_id=99, headers={}, path="/", wt_available_protocols=None)
        cancel_event = UserCancelCreateSessionCommand(command_id=99)
        exception_factory = mocker.Mock()

        await connection._execute_command(
            event_factory=lambda command_id: event,
            exception_factory=exception_factory,
            cancel_event_factory=lambda command_id: cancel_event,
        )

        assert mock_controller.execute_command.call_args.kwargs["exception_factory"] is exception_factory
        assert mock_controller.send_protocol_event.call_args_list == [
            mocker.call(handle=42, command_id=99, event=event),
            mocker.call(handle=42, command_id=None, event=cancel_event),
        ]
        mock_controller.create_task.assert_called_once()
        session_handle.close.assert_not_awaited()

        await mock_controller.create_task.call_args.kwargs["coro"]

        session_handle.close.assert_awaited_once_with(error_code=0)

    async def test_execute_command_success(
        self, connection: WebTransportConnection, mock_controller: Any, mocker: MockerFixture
    ) -> None:
        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> str:
            dispatcher(99)
            return "done"

        mock_controller.execute_command.side_effect = fake_execute
        event = UserGetConnectionDiagnostics(command_id=99)

        exception_factory = mocker.Mock()
        resolver = mocker.Mock()

        result = await connection._execute_command(
            event_factory=lambda command_id: event, exception_factory=exception_factory, resolver=resolver
        )

        assert result == "done"
        mock_controller.execute_command.assert_called_once()
        assert mock_controller.execute_command.call_args.kwargs["exception_factory"] is exception_factory
        assert mock_controller.execute_command.call_args.kwargs["resolver"] is resolver
        mock_controller.send_protocol_event.assert_called_once_with(handle=42, command_id=99, event=event)

    async def test_get_peer_certificates_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await connection.get_peer_certificates()

        assert exception_info.value is not connection_error
        assert repr(exception_info.value) == repr(connection_error)
        mock_controller.execute_command.assert_not_called()

    async def test_get_peer_certificates_success(
        self, connection: WebTransportConnection, mock_controller: Any
    ) -> None:
        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> list[bytes]:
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

    async def test_get_remote_address_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mock_controller: Any
    ) -> None:
        connection._handle_closed(error=connection_error)

        with pytest.raises(expected_exception=WebTransportConnectionError) as exception_info:
            await connection.get_remote_address()

        assert exception_info.value is not connection_error
        assert repr(exception_info.value) == repr(connection_error)
        mock_controller.execute_command.assert_not_called()

    async def test_get_remote_address_success(self, connection: WebTransportConnection, mock_controller: Any) -> None:
        async def fake_execute(dispatcher: Any, exception_factory: Any, resolver: Any) -> tuple[str, int]:
            dispatcher(123)
            return ("127.0.0.1", 443)

        mock_controller.execute_command.side_effect = fake_execute

        remote_address = await connection.get_remote_address()

        assert remote_address == ("127.0.0.1", 443)
        mock_controller.send_protocol_event.assert_called_once()
        kwargs = mock_controller.send_protocol_event.call_args[1]
        event = kwargs["event"]

        assert kwargs["handle"] == 42
        assert kwargs["command_id"] == 123
        assert isinstance(event, UserGetRemoteAddress)
        assert event.command_id == 123

    @pytest.mark.parametrize(
        argnames="handle_class, has_receive_error, has_send_error",
        argvalues=[
            (WebTransportBidirectionalStream, True, True),
            (WebTransportReceiveStream, True, False),
            (WebTransportSendStream, False, True),
        ],
    )
    def test_handle_closed(
        self,
        connection: WebTransportConnection,
        connection_error: WebTransportConnectionError,
        mocker: MockerFixture,
        handle_class: type[WebTransportStream],
        has_receive_error: bool,
        has_send_error: bool,
    ) -> None:
        session_handle = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        stream_handle = mocker.create_autospec(spec=handle_class, instance=True)
        stream_handle.events = mocker.create_autospec(spec=EventEmitter, instance=True)
        connection._session_handles[1] = session_handle
        connection._stream_handles[10] = stream_handle
        receive_error = connection_error if has_receive_error else None
        send_error = connection_error if has_send_error else None

        connection._handle_closed(error=connection_error)

        assert connection.is_closed is True
        stream_handle._handle_closed.assert_called_once_with(receive_error=receive_error, send_error=send_error)
        session_handle._handle_closed.assert_called_once_with(error=connection_error)
        assert cast(Any, connection.events._emit).call_args_list == [
            mocker.call(event=StreamClosed(receive_error=receive_error, send_error=send_error, stream_id=10)),
            mocker.call(
                event=SessionClosed(
                    connection_error=connection_error,
                    error_code=None,
                    reason=None,
                    response_headers=None,
                    session_id=1,
                    status_code=None,
                )
            ),
        ]
        assert not connection._stream_handles
        assert not connection._session_handles
        assert connection._incoming_sessions_updated.is_set()

    async def test_incoming_sessions_skips_closed_session(
        self, connection: WebTransportConnection, mock_session_class: Any
    ) -> None:
        connection._emit_session_event(
            event=SessionRequestReceived(headers=(), path="/", session_id=0, wt_available_protocols=None)
        )
        connection._emit_session_event(
            event=SessionClosed(
                connection_error=None,
                error_code=None,
                reason=None,
                response_headers=None,
                session_id=0,
                status_code=None,
            )
        )
        session_task = asyncio.create_task(coro=anext(connection.incoming_sessions()))
        await asyncio.sleep(delay=0)

        assert not session_task.done()

        connection._emit_session_event(
            event=SessionRequestReceived(headers=(), path="/", session_id=4, wt_available_protocols=None)
        )

        assert await session_task is mock_session_class.return_value

    async def test_incoming_sessions_until_closed(
        self, connection: WebTransportConnection, connection_error: WebTransportConnectionError, mocker: MockerFixture
    ) -> None:
        sessions = [mocker.create_autospec(spec=WebTransportSession, instance=True) for _ in range(2)]
        connection._incoming_sessions.update({0: sessions[0], 4: sessions[1]})
        incoming_sessions = connection.incoming_sessions()

        assert [await anext(incoming_sessions) for _ in range(2)] == sessions

        session_task = asyncio.create_task(coro=anext(incoming_sessions, None))
        await asyncio.sleep(delay=0)
        connection._handle_closed(error=connection_error)

        assert await session_task is None
        assert [session async for session in connection.incoming_sessions()] == []

    def test_init(
        self,
        connection: WebTransportConnection,
        mock_configuration: Any,
        mock_controller: Any,
    ) -> None:
        assert connection._handle == 42
        assert connection._controller is mock_controller
        assert connection._configuration is mock_configuration
        assert connection._is_client is True
        assert connection._error is None
        assert connection._incoming_sessions == {}
        assert not connection._incoming_sessions_updated.is_set()
        assert connection._session_handles == {}
        assert connection._stream_handles == {}
        assert connection.events is not None

        assert not hasattr(connection, "__dict__")

    def test_properties(self, connection: WebTransportConnection, mock_configuration: Any) -> None:
        assert connection.configuration is mock_configuration
        assert connection.handle == 42
        assert connection.is_client is True
        assert connection.is_closed is False

    def test_resolve_stream_handle_success(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        stream_handle = mocker.create_autospec(spec=WebTransportStream, instance=True)
        connection._stream_handles[10] = stream_handle

        result = connection._resolve_stream_handle(10)

        assert result is stream_handle

    def test_sessions(self, connection: WebTransportConnection, mocker: MockerFixture) -> None:
        session = mocker.create_autospec(spec=WebTransportSession, instance=True)
        connection._session_handles[1] = session

        assert connection.sessions == [session]


def test_merge_headers_dict() -> None:
    result = _merge_headers(base=[(b"a", "1")], update={"B": "2", "K": "3"})

    assert result == [(b"a", "1"), (b"b", "2"), ("K".encode(), "3")]


def test_merge_headers_list() -> None:
    result = _merge_headers(
        base=[(b"a", "1"), (b"a", "2"), (b"b", "3")],
        update=[("A", "4"), (b"A", "5"), (bytearray(b"A"), "6")],  # type: ignore[list-item]
    )

    assert result == [(b"b", "3"), (b"a", "4"), (b"a", "5"), (b"a", "6")]

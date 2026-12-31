"""Unit tests for the pywebtransport.session module."""

import asyncio
import dataclasses
from collections.abc import AsyncIterator
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ClientConfiguration,
    ConnectionTermination,
    SessionDiagnostics,
    SessionState,
    WebTransportBidirectionalStream,
    WebTransportConnection,
    WebTransportConnectionError,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportSession,
    WebTransportSessionError,
)
from pywebtransport._controller.events import (
    UserAcceptSession,
    UserCancelCreateStreamCommand,
    UserCloseSession,
    UserCreateStream,
    UserDrainSession,
    UserGetKeyingMaterial,
    UserGetMaxDatagramSize,
    UserGetSessionDiagnostics,
    UserReadDatagram,
    UserRejectSession,
    UserSendDatagram,
)


class TestSessionDiagnostics:

    def test_init(self) -> None:
        diagnostics = SessionDiagnostics(
            created_at=100.0,
            data_consumed=40,
            data_received=80,
            data_sent=50,
            flow_control_negotiated=True,
            headers=((b":authority", b"example.com"),),
            is_client=True,
            local_max_data=4 * 1024 * 1024,
            local_max_streams_bidi=10,
            local_max_streams_uni=10,
            local_streams_bidi_opened=1,
            local_streams_uni_opened=0,
            path="/",
            peer_max_data=4 * 1024 * 1024,
            peer_max_streams_bidi=10,
            peer_max_streams_uni=10,
            peer_streams_bidi_closed=1,
            peer_streams_bidi_opened=2,
            peer_streams_uni_closed=0,
            peer_streams_uni_opened=0,
            ready_at=101.0,
            response_headers=((b":status", b"200"),),
            session_id=1,
            state=SessionState.CONNECTED,
            status_code=200,
            wt_available_protocols=("p1", "p2"),
            wt_protocol="p1",
        )

        assert diagnostics.flow_control_negotiated is True
        assert diagnostics.is_client is True
        assert diagnostics.data_consumed == 40
        assert diagnostics.data_received == 80
        assert diagnostics.peer_streams_bidi_closed == 1
        assert diagnostics.session_id == 1
        assert diagnostics.state == SessionState.CONNECTED
        assert diagnostics.wt_available_protocols == ("p1", "p2")
        assert diagnostics.wt_protocol == "p1"

        with pytest.raises(expected_exception=dataclasses.FrozenInstanceError):
            cast(Any, diagnostics).state = SessionState.CLOSED

        assert not hasattr(diagnostics, "__dict__")


class TestWebTransportSession:

    @pytest.fixture
    def mock_configuration(self, mocker: MockerFixture) -> Any:
        configuration = mocker.create_autospec(spec=ClientConfiguration, instance=True)
        configuration.stream_create_timeout = 0.1

        return configuration

    @pytest.fixture
    def mock_connection(self, mock_configuration: Any, mocker: MockerFixture) -> Any:
        connection = mocker.create_autospec(spec=WebTransportConnection, instance=True)
        connection.configuration = mock_configuration

        return connection

    @pytest.fixture
    def responses(self, mock_connection: Any) -> asyncio.Queue[asyncio.Future[bytes]]:
        responses: asyncio.Queue[asyncio.Future[bytes]] = asyncio.Queue()

        async def execute_command(**kwargs: Any) -> bytes:
            response: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
            responses.put_nowait(item=response)
            return await response

        mock_connection._execute_command.side_effect = execute_command

        return responses

    @pytest.fixture
    async def session(self, mock_connection: Any) -> WebTransportSession:
        return WebTransportSession(
            session_id=1,
            connection=mock_connection,
            path="/chat",
            headers=((b"user-agent", b"TestClient"),),
            wt_available_protocols=None,
        )

    @pytest.fixture
    def session_error(self) -> WebTransportSessionError:
        return WebTransportSessionError(message="wt_session validate failed", error_code=7, reason="bye")

    async def test_accept_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.accept()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_accept_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.accept(wt_protocol="h2")

        assert exception_info.value is error
        assert session.is_closed is False
        assert session.wt_protocol is None

    @pytest.mark.parametrize(
        argnames="kwargs, expected_headers, expected_wt_protocol",
        argvalues=[
            ({"headers": {b"server": b"pywebtransport"}, "wt_protocol": "h3"}, {b"server": b"pywebtransport"}, "h3"),
            ({}, {}, None),
        ],
    )
    async def test_accept_success(
        self,
        session: WebTransportSession,
        mock_connection: Any,
        kwargs: dict[str, Any],
        expected_headers: dict[bytes, bytes],
        expected_wt_protocol: str | None,
    ) -> None:
        mock_connection._execute_command.return_value = None

        await session.accept(**kwargs)

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserAcceptSession)
        assert event.headers == expected_headers
        assert event.session_id == 1
        assert event.wt_protocol == expected_wt_protocol
        assert session.is_closed is False
        assert session._ready.done() is False

    @pytest.mark.parametrize(
        argnames="test_error_code, test_reason, expected_code, expected_reason",
        argvalues=[
            (100, "Done", 100, "Done"),
            (None, None, 0, None),
        ],
    )
    async def test_close(
        self,
        session: WebTransportSession,
        mock_connection: Any,
        test_error_code: int | None,
        test_reason: str | None,
        expected_code: int,
        expected_reason: str | None,
    ) -> None:
        mock_connection._execute_command.return_value = None

        if test_error_code is not None:
            await session.close(error_code=test_error_code, reason=test_reason)
        else:
            await session.close()

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserCloseSession)
        assert event.error_code == expected_code
        assert event.reason == expected_reason
        assert event.session_id == 1

    async def test_close_already_closed(
        self,
        session: WebTransportSession,
        session_error: WebTransportSessionError,
        mock_connection: Any,
        mocker: MockerFixture,
    ) -> None:
        mocker.patch.object(target=session, attribute="_connection", return_value=None)
        session._handle_closed(error=session_error)

        await session.close()

        mock_connection._execute_command.assert_not_called()

    async def test_close_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = OverflowError("out of range integral type conversion attempted")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await session.close(error_code=-1)

        assert exception_info.value is error

    def test_connection_property_gone(self, session: WebTransportSession) -> None:
        session._connection = lambda: None  # type: ignore[assignment]

        with pytest.raises(expected_exception=WebTransportConnectionError, match="wt_connection resolve failed"):
            _ = session.connection

    async def test_context_manager(self, session: WebTransportSession, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportSession, attribute="close", new_callable=mocker.AsyncMock)

        async with session as entered_session:
            assert entered_session is session

        spy_close.assert_awaited_once_with()

    async def test_context_manager_exception_with_error_code(
        self, session: WebTransportSession, mocker: MockerFixture
    ) -> None:
        spy_close = mocker.patch.object(target=WebTransportSession, attribute="close", new_callable=mocker.AsyncMock)

        class CustomError(Exception):
            error_code = 999

        with pytest.raises(expected_exception=CustomError):
            async with session:
                raise CustomError()

        spy_close.assert_awaited_once_with()

    async def test_create_stream_closed(
        self,
        session: WebTransportSession,
        session_error: WebTransportSessionError,
        mock_connection: Any,
        mocker: MockerFixture,
    ) -> None:
        mocker.patch.object(target=session, attribute="_connection", return_value=None)
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.create_bidirectional_stream()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_create_stream_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.create_bidirectional_stream()

        assert exception_info.value is error

    @pytest.mark.parametrize(
        argnames="method, stream_type, is_unidirectional",
        argvalues=[
            ("create_bidirectional_stream", WebTransportBidirectionalStream, False),
            ("create_unidirectional_stream", WebTransportSendStream, True),
        ],
    )
    async def test_create_stream_success(
        self,
        session: WebTransportSession,
        session_error: WebTransportSessionError,
        mock_connection: Any,
        mocker: MockerFixture,
        method: str,
        stream_type: type,
        is_unidirectional: bool,
    ) -> None:
        mock_stream = mocker.create_autospec(spec=stream_type, instance=True)
        mock_connection._execute_command.return_value = mock_stream
        create_method = getattr(session, method)

        stream = await create_method()

        assert stream is mock_stream
        mock_connection._execute_command.assert_awaited_once()
        kwargs = mock_connection._execute_command.call_args.kwargs
        assert kwargs["resolver"] is mock_connection._resolve_stream_handle
        event = kwargs["event_factory"](123)
        cancel_event = kwargs["cancel_event_factory"](123)
        session._handle_closed(error=session_error)
        exception = kwargs["exception_factory"]()

        assert isinstance(event, UserCreateStream)
        assert event.is_unidirectional is is_unidirectional
        assert event.session_id == 1
        assert isinstance(cancel_event, UserCancelCreateStreamCommand)
        assert cancel_event.command_id == 123
        assert cancel_event.session_id == 1
        assert exception is not session_error
        assert repr(exception) == repr(session_error)

    async def test_create_stream_timeout(
        self, session: WebTransportSession, mock_configuration: Any, mock_connection: Any
    ) -> None:
        async def execute_command(**kwargs: Any) -> Any:
            await asyncio.Event().wait()

        mock_configuration.stream_create_timeout = 0.01
        mock_connection._execute_command.side_effect = execute_command

        with pytest.raises(expected_exception=TimeoutError):
            await session.create_bidirectional_stream()

    async def test_diagnose_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.diagnose()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_diagnose_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.diagnose()

        assert exception_info.value is error

    async def test_diagnose_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        data: dict[str, Any] = {
            "created_at": 0.0,
            "data_consumed": 0,
            "data_received": 0,
            "data_sent": 0,
            "flow_control_negotiated": True,
            "headers": (),
            "is_client": False,
            "local_max_data": 0,
            "local_max_streams_bidi": 0,
            "local_max_streams_uni": 0,
            "local_streams_bidi_opened": 0,
            "local_streams_uni_opened": 0,
            "path": "/",
            "peer_max_data": 0,
            "peer_max_streams_bidi": 0,
            "peer_max_streams_uni": 0,
            "peer_streams_bidi_closed": 0,
            "peer_streams_bidi_opened": 0,
            "peer_streams_uni_closed": 0,
            "peer_streams_uni_opened": 0,
            "ready_at": None,
            "response_headers": None,
            "session_id": 1,
            "state": SessionState.CONNECTED,
            "status_code": None,
            "wt_available_protocols": ("p1", "p2"),
            "wt_protocol": "p1",
        }
        mock_connection._execute_command.return_value = data

        diagnostics = await session.diagnose()

        assert diagnostics == SessionDiagnostics(**data)
        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserGetSessionDiagnostics)
        assert event.session_id == 1

    async def test_drain_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.drain()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_drain_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        await session.drain()

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserDrainSession)
        assert event.command_id == 123
        assert event.session_id == 1

    async def test_export_keying_material_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.export_keying_material(label="test", context=b"", length=32)

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_export_keying_material_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = OverflowError("out of range integral type conversion attempted")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await session.export_keying_material(label="test", context=b"", length=70000)

        assert exception_info.value is error

    async def test_export_keying_material_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = b"key_material_bytes"

        result = await session.export_keying_material(label="exporter", context=b"context", length=18)

        assert result == b"key_material_bytes"
        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserGetKeyingMaterial)
        assert event.context == b"context"
        assert event.label == "exporter"
        assert event.length == 18
        assert event.session_id == 1

    async def test_get_max_datagram_size_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.get_max_datagram_size()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_get_max_datagram_size_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.get_max_datagram_size()

        assert exception_info.value is error

    async def test_get_max_datagram_size_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = 1162

        result = await session.get_max_datagram_size()

        assert result == 1162
        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserGetMaxDatagramSize)
        assert event.session_id == 1

    def test_handle_closed(self, session: WebTransportSession, session_error: WebTransportSessionError) -> None:
        session._handle_closed(error=session_error)

        assert session.is_closed is True
        assert session._incoming_bidirectional_streams.qsize() == 1
        assert session._incoming_bidirectional_streams.get_nowait() is None
        assert session._incoming_unidirectional_streams.qsize() == 1
        assert session._incoming_unidirectional_streams.get_nowait() is None
        error = session._ready.result()
        assert isinstance(error, WebTransportSessionError)
        assert str(error) == "wt_session establish failed"
        assert error.error_code == 7
        assert error.reason == "bye"
        assert str(session_error) == "wt_session validate failed"

    def test_handle_closed_after_ready(
        self, session: WebTransportSession, session_error: WebTransportSessionError
    ) -> None:
        session._handle_ready(response_headers=((b":status", b"200"),), wt_protocol=None, status_code=200)

        session._handle_closed(error=session_error)

        assert session.is_closed is True
        assert session._ready.result() is None

    def test_handle_closed_by_connection(self, session: WebTransportSession) -> None:
        session._handle_closed(
            error=WebTransportConnectionError(
                message="wt_connection validate failed", termination=ConnectionTermination.IDLE_TIMEOUT
            )
        )

        assert session.is_closed is True
        assert session.response_headers is None
        error = session._ready.result()
        assert isinstance(error, WebTransportConnectionError)
        assert str(error) == "wt_session establish failed"
        assert error.termination == ConnectionTermination.IDLE_TIMEOUT

    def test_handle_closed_with_response(self, session: WebTransportSession) -> None:
        session._handle_closed(
            error=WebTransportSessionError(
                message="wt_session validate failed", response_headers=((b":status", b"403"),), status_code=403
            )
        )

        assert session.response_headers == ((b":status", b"403"),)
        assert session.status_code == 403
        error = session._ready.result()
        assert isinstance(error, WebTransportSessionError)
        assert error.response_headers == ((b":status", b"403"),)
        assert error.status_code == 403

    def test_handle_ready(self, session: WebTransportSession) -> None:
        session._handle_ready(response_headers=((b":status", b"200"),), wt_protocol="custom-h3", status_code=200)

        assert session.response_headers == ((b":status", b"200"),)
        assert session.status_code == 200
        assert session.wt_protocol == "custom-h3"
        assert session._ready.result() is None

    def test_handle_stream_opened_bidirectional(self, session: WebTransportSession, mocker: MockerFixture) -> None:
        stream = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)
        stream.is_peer_initiated = True

        session._handle_stream_opened(stream=stream)

        assert session._incoming_bidirectional_streams.qsize() == 1
        assert session._incoming_bidirectional_streams.get_nowait() is stream
        assert session._incoming_unidirectional_streams.empty()

    def test_handle_stream_opened_local_stream_ignored(
        self, session: WebTransportSession, mocker: MockerFixture
    ) -> None:
        stream = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)
        stream.is_peer_initiated = False

        session._handle_stream_opened(stream=stream)

        assert session._incoming_bidirectional_streams.empty()
        assert session._incoming_unidirectional_streams.empty()

    def test_handle_stream_opened_send_stream_ignored(
        self, session: WebTransportSession, mocker: MockerFixture
    ) -> None:
        stream = mocker.create_autospec(spec=WebTransportSendStream, instance=True)

        session._handle_stream_opened(stream=stream)

        assert session._incoming_bidirectional_streams.empty()
        assert session._incoming_unidirectional_streams.empty()

    def test_handle_stream_opened_unidirectional(self, session: WebTransportSession, mocker: MockerFixture) -> None:
        stream = mocker.create_autospec(spec=WebTransportReceiveStream, instance=True)

        session._handle_stream_opened(stream=stream)

        assert session._incoming_unidirectional_streams.qsize() == 1
        assert session._incoming_unidirectional_streams.get_nowait() is stream
        assert session._incoming_bidirectional_streams.empty()

    async def test_incoming_bidirectional_streams(self, session: WebTransportSession, mocker: MockerFixture) -> None:
        stream1 = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)
        stream2 = mocker.create_autospec(spec=WebTransportBidirectionalStream, instance=True)
        session._incoming_bidirectional_streams.put_nowait(item=stream1)
        session._incoming_bidirectional_streams.put_nowait(item=stream2)
        session._incoming_bidirectional_streams.put_nowait(item=None)

        generator = session.incoming_bidirectional_streams()
        results: list[WebTransportBidirectionalStream] = []
        async for stream in generator:
            results.append(stream)

        assert results == [stream1, stream2]
        assert isinstance(generator, AsyncIterator)
        assert session._incoming_bidirectional_streams.get_nowait() is None

    async def test_incoming_unidirectional_streams(self, session: WebTransportSession, mocker: MockerFixture) -> None:
        stream1 = mocker.create_autospec(spec=WebTransportReceiveStream, instance=True)
        stream2 = mocker.create_autospec(spec=WebTransportReceiveStream, instance=True)
        session._incoming_unidirectional_streams.put_nowait(item=stream1)
        session._incoming_unidirectional_streams.put_nowait(item=stream2)
        session._incoming_unidirectional_streams.put_nowait(item=None)

        generator = session.incoming_unidirectional_streams()
        results: list[WebTransportReceiveStream] = []
        async for stream in generator:
            results.append(stream)

        assert results == [stream1, stream2]
        assert isinstance(generator, AsyncIterator)
        assert session._incoming_unidirectional_streams.get_nowait() is None

    def test_init(self, session: WebTransportSession, mock_connection: Any) -> None:
        assert session._session_id == 1
        assert session._connection() is mock_connection
        assert session._path == "/chat"
        assert session._headers == ((b"user-agent", b"TestClient"),)
        assert session._wt_available_protocols is None
        assert isinstance(session._datagram_read_lock, asyncio.Lock)
        assert session._datagram_read_task is None
        assert session._error is None
        assert isinstance(session._incoming_bidirectional_streams, asyncio.Queue)
        assert isinstance(session._incoming_unidirectional_streams, asyncio.Queue)
        assert session._ready.done() is False
        assert session._wt_protocol is None
        assert session.events is not None

        assert not hasattr(session, "__dict__")

    def test_properties(self, session: WebTransportSession, mock_connection: Any) -> None:
        assert session.connection is mock_connection
        assert session.headers == ((b"user-agent", b"TestClient"),)
        assert session.is_closed is False
        assert session.path == "/chat"
        assert session.session_id == 1
        assert session.wt_available_protocols is None
        assert session.wt_protocol is None

    async def test_read_datagram_cancelled_reader_keeps_command(
        self, session: WebTransportSession, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        reader = asyncio.create_task(coro=session.read_datagram())
        response = await responses.get()

        reader.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await reader
        response.set_result(b"datagram")

        assert await session.read_datagram() == b"datagram"

    async def test_read_datagram_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.read_datagram()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_read_datagram_concurrent_readers_receive_in_turn(
        self, session: WebTransportSession, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        async def read_twice() -> list[bytes]:
            return [await session.read_datagram() for _ in range(2)]

        first_reader = asyncio.create_task(coro=read_twice())
        second_reader = asyncio.create_task(coro=read_twice())
        for datagram in (b"1", b"2", b"3", b"4"):
            response = await responses.get()
            response.set_result(datagram)

        assert await first_reader == [b"1", b"3"]
        assert await second_reader == [b"2", b"4"]

    async def test_read_datagram_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.read_datagram()

        assert exception_info.value is error
        assert session._datagram_read_task is None

    async def test_read_datagram_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = b"datagram"

        result = await session.read_datagram()

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserReadDatagram)
        assert event.command_id == 123
        assert event.session_id == session.session_id
        assert result == b"datagram"
        assert session._datagram_read_task is None

    async def test_reject_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.reject()

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_reject_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = OverflowError("out of range integral type conversion attempted")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await session.reject(status_code=70000)

        assert exception_info.value is error

    @pytest.mark.parametrize(
        argnames="kwargs, expected_headers, expected_status_code",
        argvalues=[
            ({"headers": {b"retry-after": b"120"}, "status_code": 429}, {b"retry-after": b"120"}, 429),
            ({}, {}, 403),
        ],
    )
    async def test_reject_success(
        self,
        session: WebTransportSession,
        mock_connection: Any,
        kwargs: dict[str, Any],
        expected_headers: dict[bytes, bytes],
        expected_status_code: int,
    ) -> None:
        mock_connection._execute_command.return_value = None

        await session.reject(**kwargs)

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserRejectSession)
        assert event.headers == expected_headers
        assert event.session_id == 1
        assert event.status_code == expected_status_code
        assert session.is_closed is False
        assert session._incoming_bidirectional_streams.empty()
        assert session._incoming_unidirectional_streams.empty()

    async def test_send_datagram_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError, mock_connection: Any
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.send_datagram(data=b"test")

        assert exception_info.value is not session_error
        assert repr(exception_info.value) == repr(session_error)
        mock_connection._execute_command.assert_not_called()

    async def test_send_datagram_closed_type_error(
        self, session: WebTransportSession, session_error: WebTransportSessionError
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=TypeError):
            await session.send_datagram(data="test")  # type: ignore[arg-type]

    async def test_send_datagram_failure(self, session: WebTransportSession, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await session.send_datagram(data=b"test")

        assert exception_info.value is error

    async def test_send_datagram_success(self, session: WebTransportSession, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = False

        result = await session.send_datagram(data=b"test")

        assert result is False
        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)

        assert isinstance(event, UserSendDatagram)
        assert event.data == b"test"
        assert event.session_id == 1

    async def test_wait_ready_cancelled_waiter_keeps_readiness(self, session: WebTransportSession) -> None:
        waiter = asyncio.create_task(coro=session.wait_ready())
        await asyncio.sleep(delay=0)

        waiter.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await waiter
        session._handle_ready(response_headers=((b":status", b"200"),), wt_protocol=None, status_code=200)

        await session.wait_ready()

    async def test_wait_ready_closed(
        self, session: WebTransportSession, session_error: WebTransportSessionError
    ) -> None:
        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await session.wait_ready()

        assert exception_info.value is not session._ready.result()
        assert str(exception_info.value) == "wt_session establish failed"
        assert exception_info.value.error_code == 7

    async def test_wait_ready_waits_and_fails(
        self, session: WebTransportSession, session_error: WebTransportSessionError
    ) -> None:
        waiter = asyncio.create_task(coro=session.wait_ready())
        await asyncio.sleep(delay=0)

        assert not waiter.done()

        session._handle_closed(error=session_error)

        with pytest.raises(expected_exception=WebTransportSessionError) as exception_info:
            await waiter

        assert exception_info.value.error_code == 7

    async def test_wait_ready_waits_and_succeeds(self, session: WebTransportSession) -> None:
        waiter = asyncio.create_task(coro=session.wait_ready())
        await asyncio.sleep(delay=0)

        assert not waiter.done()

        session._handle_ready(response_headers=((b":status", b"200"),), wt_protocol="h3", status_code=200)
        await waiter

        assert session.wt_protocol == "h3"

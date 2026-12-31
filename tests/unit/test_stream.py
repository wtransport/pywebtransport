"""Unit tests for the pywebtransport.stream module."""

import asyncio
import dataclasses
from typing import Any, cast

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    StreamDiagnostics,
    StreamDirection,
    StreamReceiveState,
    StreamSendState,
    WebTransportBidirectionalStream,
    WebTransportConnection,
    WebTransportConnectionError,
    WebTransportError,
    WebTransportReceiveStream,
    WebTransportSendStream,
    WebTransportSession,
    WebTransportSessionError,
    WebTransportStream,
    WebTransportStreamError,
)
from pywebtransport._controller.events import (
    UserGetStreamDiagnostics,
    UserReadStream,
    UserResetStream,
    UserStopStream,
    UserWriteStream,
)


class TestStreamDiagnostics:

    def test_init(self) -> None:
        diagnostics = StreamDiagnostics(
            created_at=100.0,
            direction=StreamDirection.BIDIRECTIONAL,
            is_peer_initiated=True,
            receive_error=None,
            receive_state=StreamReceiveState.RECEIVE,
            send_error=None,
            send_state=StreamSendState.READY,
            session_id=100,
            stream_id=1,
        )

        assert diagnostics.stream_id == 1
        assert diagnostics.receive_state == StreamReceiveState.RECEIVE
        assert diagnostics.send_state == StreamSendState.READY
        assert diagnostics.is_peer_initiated is True

        with pytest.raises(expected_exception=dataclasses.FrozenInstanceError):
            cast(Any, diagnostics).send_state = StreamSendState.RESET_SENT

        assert not hasattr(diagnostics, "__dict__")


class TestWebTransportStream:

    @pytest.fixture
    def mock_connection(self, mocker: MockerFixture) -> Any:
        return mocker.create_autospec(spec=WebTransportConnection, instance=True)

    @pytest.fixture
    def mock_session(self, mock_connection: Any, mocker: MockerFixture) -> Any:
        session = mocker.create_autospec(spec=WebTransportSession, instance=True)
        session.connection = mock_connection

        return session

    @pytest.fixture
    def receive_error(self) -> WebTransportStreamError:
        return WebTransportStreamError(message="wt_receive_stream validate failed", error_code=1)

    @pytest.fixture
    def send_error(self) -> WebTransportStreamError:
        return WebTransportStreamError(message="wt_send_stream validate failed", error_code=2)

    @pytest.fixture
    def stream(self, mock_session: Any) -> WebTransportStream:
        return WebTransportStream(stream_id=1, session=mock_session, is_peer_initiated=False)

    async def test_diagnose_closed(
        self,
        stream: WebTransportStream,
        receive_error: WebTransportStreamError,
        send_error: WebTransportStreamError,
        mock_connection: Any,
    ) -> None:
        stream._handle_closed(receive_error=receive_error, send_error=send_error)

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.diagnose()

        assert str(exception_info.value) == "wt_stream validate failed"
        assert exception_info.value.error_code is None
        mock_connection._execute_command.assert_not_called()

    @pytest.mark.parametrize(
        argnames="receive_error, send_error, expected_exception",
        argvalues=[
            (RuntimeError("runtime_reactor abort"), None, RuntimeError),
            (WebTransportConnectionError(message="wt_connection validate failed"), None, WebTransportConnectionError),
            (None, WebTransportSessionError(message="wt_session validate failed"), WebTransportSessionError),
        ],
    )
    async def test_diagnose_closed_by_session_connection_or_runtime(
        self,
        stream: WebTransportStream,
        mock_connection: Any,
        receive_error: RuntimeError | WebTransportError | None,
        send_error: WebTransportError | None,
        expected_exception: type[RuntimeError | WebTransportError],
    ) -> None:
        stream._handle_closed(receive_error=receive_error, send_error=send_error)

        with pytest.raises(expected_exception=expected_exception) as exception_info:
            await stream.diagnose()

        assert exception_info.value is not receive_error
        assert exception_info.value is not send_error
        mock_connection._execute_command.assert_not_called()

    async def test_diagnose_failure(self, stream: WebTransportStream, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await stream.diagnose()

        assert exception_info.value is error

    async def test_diagnose_success(self, stream: WebTransportStream, mock_connection: Any) -> None:
        data: dict[str, Any] = {
            "created_at": 0.0,
            "direction": StreamDirection.BIDIRECTIONAL,
            "is_peer_initiated": False,
            "receive_error": None,
            "receive_state": StreamReceiveState.RECEIVE,
            "send_error": None,
            "send_state": StreamSendState.READY,
            "session_id": 100,
            "stream_id": stream.stream_id,
        }
        mock_connection._execute_command.return_value = data

        diagnostics = await stream.diagnose()

        mock_connection._execute_command.assert_awaited_once()
        kwargs = mock_connection._execute_command.call_args.kwargs
        event = kwargs["event_factory"](123)
        assert isinstance(event, UserGetStreamDiagnostics)
        assert event.stream_id == stream.stream_id
        assert diagnostics == StreamDiagnostics(**data)

    def test_handle_closed(
        self, stream: WebTransportStream, receive_error: WebTransportStreamError, send_error: WebTransportStreamError
    ) -> None:
        stream._handle_closed(receive_error=receive_error, send_error=send_error)

        assert stream.is_closed is True
        assert stream._receive_error is receive_error
        assert stream._send_error is send_error

    def test_init(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert stream._stream_id == stream.stream_id
        assert stream._session() is mock_session
        assert stream._is_peer_initiated is False
        assert stream._is_closed is False
        assert stream._receive_error is None
        assert stream._send_error is None
        assert stream.events is not None

        assert not hasattr(stream, "__dict__")

    def test_is_peer_initiated_property(self, stream: WebTransportStream, mock_session: Any) -> None:
        peer_stream = type(stream)(stream_id=stream.stream_id, session=mock_session, is_peer_initiated=True)

        assert peer_stream.is_peer_initiated is True
        assert stream.is_peer_initiated is False

    def test_properties(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert stream.is_closed is False
        assert stream.is_peer_initiated is False
        assert stream.session is mock_session
        assert stream.stream_id == 1

    def test_session_property_gone(self, stream: WebTransportStream) -> None:
        stream._session = lambda: None  # type: ignore[assignment]

        with pytest.raises(expected_exception=WebTransportSessionError, match="wt_session resolve failed"):
            _ = stream.session


class TestWebTransportBidirectionalStream(TestWebTransportStream):

    @pytest.fixture
    def stream(self, mock_session: Any) -> WebTransportBidirectionalStream:
        return WebTransportBidirectionalStream(stream_id=4, session=mock_session, is_peer_initiated=False)

    async def test_close(self, stream: WebTransportBidirectionalStream, mocker: MockerFixture) -> None:
        manager = mocker.Mock()
        spy_stop = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="stop_receiving", new_callable=mocker.AsyncMock
        )
        spy_close = mocker.patch.object(target=WebTransportSendStream, attribute="close", new_callable=mocker.AsyncMock)
        manager.attach_mock(mock=spy_stop, attribute="stop_receiving")
        manager.attach_mock(mock=spy_close, attribute="close")

        await stream.close(error_code=10)

        spy_stop.assert_awaited_once_with(error_code=10)
        spy_close.assert_awaited_once_with(error_code=10)
        assert [mock_call[0] for mock_call in manager.mock_calls] == ["stop_receiving", "close"]

    async def test_close_no_args(self, stream: WebTransportBidirectionalStream, mocker: MockerFixture) -> None:
        spy_stop = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="stop_receiving", new_callable=mocker.AsyncMock
        )
        spy_close = mocker.patch.object(target=WebTransportSendStream, attribute="close", new_callable=mocker.AsyncMock)

        await stream.close()

        spy_stop.assert_awaited_once_with()
        spy_close.assert_awaited_once_with(error_code=None)

    async def test_context_manager(self, stream: WebTransportBidirectionalStream, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(
            target=WebTransportBidirectionalStream, attribute="close", new_callable=mocker.AsyncMock
        )

        async with stream as entered:
            assert entered is stream

        spy_close.assert_awaited_once_with(error_code=None)

    def test_init(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportBidirectionalStream)
        assert stream._stream_id == 4
        assert stream._session() is mock_session
        assert stream._is_peer_initiated is False
        assert stream._is_closed is False
        assert stream._receive_error is None
        assert stream._send_error is None
        assert stream.events is not None
        assert stream._buffer == []
        assert stream._eof is False
        assert isinstance(stream._read_lock, asyncio.Lock)
        assert stream._read_task is None

        assert not hasattr(stream, "__dict__")

    def test_properties(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportBidirectionalStream)
        assert stream.direction == StreamDirection.BIDIRECTIONAL
        assert stream.is_closed is False
        assert stream.is_peer_initiated is False
        assert stream.session is mock_session
        assert stream.stream_id == 4


class TestWebTransportReceiveStream(TestWebTransportStream):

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
    def stream(self, mock_session: Any) -> WebTransportReceiveStream:
        return WebTransportReceiveStream(stream_id=2, session=mock_session, is_peer_initiated=False)

    async def test_aiter(self, stream: WebTransportReceiveStream, mocker: MockerFixture) -> None:
        mocker.patch.object(target=WebTransportReceiveStream, attribute="read", side_effect=[b"1", b"2", b""])

        chunks = [chunk async for chunk in stream]

        assert chunks == [b"1", b"2"]

    async def test_close(self, stream: WebTransportReceiveStream, mocker: MockerFixture) -> None:
        spy_stop = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="stop_receiving", new_callable=mocker.AsyncMock
        )

        await stream.close(error_code=7)

        spy_stop.assert_awaited_once_with(error_code=7)

    async def test_close_no_args(self, stream: WebTransportReceiveStream, mocker: MockerFixture) -> None:
        spy_stop = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="stop_receiving", new_callable=mocker.AsyncMock
        )

        await stream.close()

        spy_stop.assert_awaited_once_with(error_code=0)

    async def test_context_manager(self, stream: WebTransportReceiveStream, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="close", new_callable=mocker.AsyncMock
        )

        async with stream as entered:
            assert entered is stream

        spy_close.assert_awaited_once_with()

    async def test_context_manager_exit_error(self, stream: WebTransportReceiveStream, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(
            target=WebTransportReceiveStream, attribute="close", new_callable=mocker.AsyncMock
        )

        class CustomError(Exception):
            error_code = 999

        with pytest.raises(expected_exception=CustomError):
            async with stream:
                raise CustomError()

        spy_close.assert_awaited_once_with()

    def test_init(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportReceiveStream)
        assert stream._stream_id == 2
        assert stream._session() is mock_session
        assert stream._is_peer_initiated is False
        assert stream._is_closed is False
        assert stream._receive_error is None
        assert stream._send_error is None
        assert stream.events is not None
        assert stream._buffer == []
        assert stream._eof is False
        assert isinstance(stream._read_lock, asyncio.Lock)
        assert stream._read_task is None

        assert not hasattr(stream, "__dict__")

    def test_properties(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportReceiveStream)
        assert stream.direction == StreamDirection.RECEIVE_ONLY
        assert stream.is_closed is False
        assert stream.is_peer_initiated is False
        assert stream.session is mock_session
        assert stream.stream_id == 2

    async def test_read_all(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.side_effect = [b"b", b""]
        stream._buffer = [b"a"]

        assert await stream.read_all() == b"ab"
        events = [mock_call.kwargs["event_factory"](123) for mock_call in mock_connection._execute_command.mock_calls]
        assert [event.max_size for event in events] == [None, None]

    async def test_read_all_failure_keeps_data(
        self, stream: WebTransportReceiveStream, receive_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        mock_connection._execute_command.side_effect = [b"a", b"b", receive_error]

        with pytest.raises(expected_exception=WebTransportStreamError):
            await stream.read_all()

        assert await stream.read() == b"ab"

    async def test_read_buffer_partial(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        stream._buffer = [b"abcdef"]

        data = await stream.read(max_size=2)

        assert data == b"ab"
        assert stream._buffer == [b"cdef"]
        mock_connection._execute_command.assert_not_called()

    async def test_read_buffer_unlimited(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        stream._buffer = [b"ab", b"cdef"]

        data = await stream.read()

        assert data == b"abcdef"
        assert stream._buffer == []
        mock_connection._execute_command.assert_not_called()

    async def test_read_closed(
        self, stream: WebTransportReceiveStream, receive_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        stream._handle_closed(receive_error=receive_error, send_error=None)

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.read()

        assert exception_info.value is not receive_error
        assert repr(exception_info.value) == repr(receive_error)
        mock_connection._execute_command.assert_not_called()

    async def test_read_closed_while_pending(
        self, stream: WebTransportReceiveStream, receive_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        async def execute_command(**kwargs: Any) -> bytes:
            stream._handle_closed(receive_error=receive_error, send_error=None)
            raise kwargs["exception_factory"]()

        mock_connection._execute_command.side_effect = execute_command

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.read()

        assert repr(exception_info.value) == repr(receive_error)

    async def test_read_closed_without_error(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        stream._handle_closed(receive_error=None, send_error=None)

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.read()

        assert str(exception_info.value) == "wt_receive_stream validate failed"
        assert exception_info.value.error_code is None
        mock_connection._execute_command.assert_not_called()

    async def test_read_concurrent_readers_receive_in_turn(
        self, stream: WebTransportReceiveStream, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        async def read_twice() -> list[bytes]:
            return [await stream.read() for _ in range(2)]

        first_reader = asyncio.create_task(coro=read_twice())
        second_reader = asyncio.create_task(coro=read_twice())
        for chunk in (b"1", b"2", b"3", b"4"):
            response = await responses.get()
            response.set_result(chunk)

        assert await first_reader == [b"1", b"3"]
        assert await second_reader == [b"2", b"4"]

    async def test_read_eof(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = b""

        data = await stream.read()

        assert data == b""
        assert stream._eof is True

        mock_connection._execute_command.reset_mock()

        assert await stream.read() == b""
        mock_connection._execute_command.assert_not_called()

    async def test_read_failure(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        error = OverflowError("int too big to convert")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await stream.read(max_size=2**64)

        assert exception_info.value is error
        assert stream._eof is False
        assert stream._read_task is None

    async def test_read_negative_max_size(self, stream: WebTransportReceiveStream) -> None:
        with pytest.raises(expected_exception=ValueError):
            await stream.read(max_size=-2)

    async def test_read_retained_command_buffers_excess(
        self, stream: WebTransportReceiveStream, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        unbounded_reader = asyncio.create_task(coro=stream.read())
        bounded_reader = asyncio.create_task(coro=stream.read(max_size=2))
        response = await responses.get()

        unbounded_reader.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await unbounded_reader
        response.set_result(b"abcdef")

        assert await bounded_reader == b"ab"
        assert stream._buffer == [b"cdef"]

    @pytest.mark.parametrize(argnames="max_size, expected_size", argvalues=[(-1, None), (10, 10)])
    async def test_read_success(
        self,
        stream: WebTransportReceiveStream,
        mock_connection: Any,
        max_size: int,
        expected_size: int | None,
    ) -> None:
        mock_connection._execute_command.return_value = b"data"

        data = await stream.read(max_size=max_size)

        assert data == b"data"
        assert stream._read_task is None
        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserReadStream)
        assert event.max_size == expected_size
        assert event.stream_id == 2

    async def test_read_type_error(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        with pytest.raises(expected_exception=TypeError):
            await stream.read(max_size=1.5)  # type: ignore[arg-type]

        mock_connection._execute_command.assert_not_called()

    async def test_read_zero_max_size(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = b""

        data = await stream.read(max_size=0)

        assert data == b""
        assert stream._eof is False
        assert stream._read_task is None
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserReadStream)
        assert event.max_size == 0

    async def test_read_zero_max_size_failure(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await stream.read(max_size=0)

        assert exception_info.value is error

    async def test_read_zero_max_size_keeps_retained_command(
        self, stream: WebTransportReceiveStream, mock_connection: Any, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        reader = asyncio.create_task(coro=stream.read())
        response = await responses.get()
        reader.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await reader
        response.set_result(b"data")
        mock_connection._execute_command.side_effect = [b""]

        assert await stream.read(max_size=0) == b""
        assert stream._read_task is not None
        assert await stream.read() == b"data"

    async def test_readexactly(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.side_effect = [b"34", b"56"]
        stream._buffer = [b"12"]

        assert await stream.readexactly(size=6) == b"123456"
        assert stream._buffer == []
        events = [mock_call.kwargs["event_factory"](123) for mock_call in mock_connection._execute_command.mock_calls]
        assert [event.max_size for event in events] == [4, 2]

    async def test_readexactly_cancelled_reader_keeps_data(
        self, stream: WebTransportReceiveStream, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        reader = asyncio.create_task(coro=stream.readexactly(size=4))
        first_response = await responses.get()
        first_response.set_result(b"12")
        second_response = await responses.get()

        reader.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await reader
        second_response.set_result(b"34")

        assert await stream.read() == b"12"
        assert await stream.read() == b"34"

    async def test_readexactly_concurrent_readers_receive_in_turn(
        self, stream: WebTransportReceiveStream, responses: asyncio.Queue[asyncio.Future[bytes]]
    ) -> None:
        first_reader = asyncio.create_task(coro=stream.readexactly(size=4))
        second_reader = asyncio.create_task(coro=stream.read_all())
        for chunk in (b"12", b"34", b"56", b""):
            response = await responses.get()
            response.set_result(chunk)

        assert await first_reader == b"1234"
        assert await second_reader == b"56"

    async def test_readexactly_incomplete(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.side_effect = [b"12", b""]

        with pytest.raises(expected_exception=asyncio.IncompleteReadError) as exception_info:
            await stream.readexactly(size=5)

        assert exception_info.value.partial == b"12"
        assert exception_info.value.expected == 5
        assert stream._buffer == []

    async def test_readexactly_negative_size(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        with pytest.raises(expected_exception=ValueError):
            await stream.readexactly(size=-1)

        mock_connection._execute_command.assert_not_called()

    async def test_readexactly_session_gone(self, stream: WebTransportReceiveStream) -> None:
        stream._buffer = [b"abcdef"]
        stream._session = lambda: None  # type: ignore[assignment]

        assert await stream.readexactly(size=2) == b"ab"
        assert stream._buffer == [b"cdef"]

    async def test_readexactly_type_error(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        with pytest.raises(expected_exception=TypeError):
            await stream.readexactly(size=0.0)  # type: ignore[arg-type]

        mock_connection._execute_command.assert_not_called()

    async def test_readexactly_zero_size(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = b""

        assert await stream.readexactly(size=0) == b""

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserReadStream)
        assert event.max_size == 0

    @pytest.mark.parametrize(
        argnames="test_error_code, expected_code",
        argvalues=[
            (123, 123),
            (None, 0),
        ],
    )
    async def test_stop_receiving(
        self,
        stream: WebTransportReceiveStream,
        mock_connection: Any,
        test_error_code: int | None,
        expected_code: int,
    ) -> None:
        mock_connection._execute_command.return_value = None

        if test_error_code is not None:
            await stream.stop_receiving(error_code=test_error_code)
        else:
            await stream.stop_receiving()

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserStopStream)
        assert event.error_code == expected_code
        assert event.stream_id == 2

    async def test_stop_receiving_closed(
        self, stream: WebTransportReceiveStream, receive_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        stream._handle_closed(receive_error=receive_error, send_error=None)

        await stream.stop_receiving()

        mock_connection._execute_command.assert_not_called()

    async def test_stop_receiving_discards_retained_command(
        self,
        stream: WebTransportReceiveStream,
        receive_error: WebTransportStreamError,
        mock_connection: Any,
        responses: asyncio.Queue[asyncio.Future[bytes]],
    ) -> None:
        reader = asyncio.create_task(coro=stream.read())
        response = await responses.get()
        reader.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await reader
        response.set_result(b"data")
        mock_connection._execute_command.side_effect = [None, receive_error]

        await stream.stop_receiving()

        with pytest.raises(expected_exception=WebTransportStreamError):
            await stream.read()

    async def test_stop_receiving_failure(self, stream: WebTransportReceiveStream, mock_connection: Any) -> None:
        error = OverflowError("out of range integral type conversion attempted")
        mock_connection._execute_command.side_effect = error
        stream._buffer = [b"data"]

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await stream.stop_receiving(error_code=-1)

        assert exception_info.value is error
        assert stream._buffer == [b"data"]

    async def test_stop_receiving_while_reading_discards_data(
        self,
        stream: WebTransportReceiveStream,
        receive_error: WebTransportStreamError,
        mock_connection: Any,
        responses: asyncio.Queue[asyncio.Future[bytes]],
    ) -> None:
        reader = asyncio.create_task(coro=stream.readexactly(size=4))
        response = await responses.get()
        response.set_result(b"12")
        mock_connection._execute_command.side_effect = [None, receive_error, receive_error]

        await stream.stop_receiving()

        with pytest.raises(expected_exception=WebTransportStreamError):
            await reader
        with pytest.raises(expected_exception=WebTransportStreamError):
            await stream.read()


class TestWebTransportSendStream(TestWebTransportStream):

    @pytest.fixture
    def stream(self, mock_session: Any) -> WebTransportSendStream:
        return WebTransportSendStream(stream_id=3, session=mock_session, is_peer_initiated=False)

    async def test_close(self, stream: WebTransportSendStream, mocker: MockerFixture) -> None:
        spy_write = mocker.patch.object(target=WebTransportSendStream, attribute="write", new_callable=mocker.AsyncMock)

        await stream.close()

        spy_write.assert_awaited_once_with(data=b"", end_stream=True)

    async def test_close_closed(
        self,
        stream: WebTransportSendStream,
        send_error: WebTransportStreamError,
        mock_connection: Any,
        mocker: MockerFixture,
    ) -> None:
        mocker.patch.object(target=stream, attribute="_session", return_value=None)
        stream._handle_closed(receive_error=None, send_error=send_error)

        await stream.close()
        await stream.close(error_code=1)

        mock_connection._execute_command.assert_not_called()

    async def test_close_with_error(self, stream: WebTransportSendStream, mocker: MockerFixture) -> None:
        spy_reset = mocker.patch.object(target=WebTransportSendStream, attribute="reset", new_callable=mocker.AsyncMock)

        await stream.close(error_code=1)

        spy_reset.assert_awaited_once_with(error_code=1)

    async def test_context_manager(self, stream: WebTransportSendStream, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportSendStream, attribute="close", new_callable=mocker.AsyncMock)

        async with stream as entered:
            assert entered is stream

        spy_close.assert_awaited_once_with(error_code=None)

    async def test_context_manager_exit_error(self, stream: WebTransportSendStream, mocker: MockerFixture) -> None:
        spy_close = mocker.patch.object(target=WebTransportSendStream, attribute="close", new_callable=mocker.AsyncMock)

        class CustomError(Exception):
            error_code = 999

        with pytest.raises(expected_exception=CustomError):
            async with stream:
                raise CustomError()

        spy_close.assert_awaited_once_with(error_code=0)

    def test_init(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportSendStream)
        assert stream._stream_id == 3
        assert stream._session() is mock_session
        assert stream._is_peer_initiated is False
        assert stream._is_closed is False
        assert stream._receive_error is None
        assert stream._send_error is None
        assert stream.events is not None

        assert not hasattr(stream, "__dict__")

    def test_properties(self, stream: WebTransportStream, mock_session: Any) -> None:
        assert isinstance(stream, WebTransportSendStream)
        assert stream.direction == StreamDirection.SEND_ONLY
        assert stream.is_closed is False
        assert stream.is_peer_initiated is False
        assert stream.session is mock_session
        assert stream.stream_id == 3

    @pytest.mark.parametrize(
        argnames="test_error_code, expected_code",
        argvalues=[
            (99, 99),
            (None, 0),
        ],
    )
    async def test_reset(
        self,
        stream: WebTransportSendStream,
        mock_connection: Any,
        test_error_code: int | None,
        expected_code: int,
    ) -> None:
        mock_connection._execute_command.return_value = None

        if test_error_code is not None:
            await stream.reset(error_code=test_error_code)
        else:
            await stream.reset()

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserResetStream)
        assert event.error_code == expected_code
        assert event.stream_id == 3

    async def test_reset_closed(
        self, stream: WebTransportSendStream, send_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        stream._handle_closed(receive_error=None, send_error=send_error)

        await stream.reset()

        mock_connection._execute_command.assert_not_called()

    async def test_reset_failure(self, stream: WebTransportSendStream, mock_connection: Any) -> None:
        error = OverflowError("out of range integral type conversion attempted")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=OverflowError) as exception_info:
            await stream.reset(error_code=-1)

        assert exception_info.value is error

    async def test_write(self, stream: WebTransportSendStream, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = None

        await stream.write(data=b"test", end_stream=True)

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserWriteStream)
        assert event.data == b"test"
        assert event.end_stream is True
        assert event.stream_id == 3

    @pytest.mark.parametrize(argnames="data, end_stream", argvalues=[(b"", False), (b"test", True)])
    async def test_write_closed(
        self,
        stream: WebTransportSendStream,
        send_error: WebTransportStreamError,
        mock_connection: Any,
        data: bytes,
        end_stream: bool,
    ) -> None:
        stream._handle_closed(receive_error=None, send_error=send_error)

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.write(data=data, end_stream=end_stream)

        assert exception_info.value is not send_error
        assert repr(exception_info.value) == repr(send_error)
        mock_connection._execute_command.assert_not_called()

    async def test_write_closed_type_error(
        self, stream: WebTransportSendStream, send_error: WebTransportStreamError
    ) -> None:
        stream._handle_closed(receive_error=None, send_error=send_error)

        with pytest.raises(expected_exception=TypeError):
            await stream.write(data=123)  # type: ignore[arg-type]

    async def test_write_closed_while_pending(
        self, stream: WebTransportSendStream, send_error: WebTransportStreamError, mock_connection: Any
    ) -> None:
        async def execute_command(**kwargs: Any) -> None:
            stream._handle_closed(receive_error=None, send_error=send_error)
            raise kwargs["exception_factory"]()

        mock_connection._execute_command.side_effect = execute_command

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.write(data=b"test")

        assert repr(exception_info.value) == repr(send_error)

    async def test_write_closed_without_error(self, stream: WebTransportSendStream, mock_connection: Any) -> None:
        stream._handle_closed(receive_error=None, send_error=None)

        with pytest.raises(expected_exception=WebTransportStreamError) as exception_info:
            await stream.write(data=b"test")

        assert str(exception_info.value) == "wt_send_stream validate failed"
        assert exception_info.value.error_code is None
        mock_connection._execute_command.assert_not_called()

    async def test_write_empty_not_end_stream(self, stream: WebTransportSendStream, mock_connection: Any) -> None:
        mock_connection._execute_command.return_value = None

        await stream.write(data=b"", end_stream=False)

        mock_connection._execute_command.assert_awaited_once()
        event = mock_connection._execute_command.call_args.kwargs["event_factory"](123)
        assert isinstance(event, UserWriteStream)
        assert event.data == b""
        assert event.end_stream is False

    async def test_write_failure(self, stream: WebTransportSendStream, mock_connection: Any) -> None:
        error = RuntimeError("runtime_reactor abort")
        mock_connection._execute_command.side_effect = error

        with pytest.raises(expected_exception=RuntimeError) as exception_info:
            await stream.write(data=b"payload")

        assert exception_info.value is error

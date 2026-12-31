"""Unit tests for the pywebtransport.events module."""

import asyncio
from collections import defaultdict
from typing import Any

import pytest
from pytest_mock import MockerFixture

from pywebtransport import (
    ConnectionClosed,
    ConnectionTermination,
    EventEmitter,
    SessionClosed,
    SessionReady,
    StreamClosed,
    StreamDirection,
    StreamOpened,
    StreamResetReceived,
)


@pytest.fixture
def mock_logger(mocker: MockerFixture) -> Any:
    return mocker.patch(target="pywebtransport.events._logger")


class TestEvent:

    def test_event_equality(self) -> None:
        event1 = StreamResetReceived(error_code=7, stream_id=1)
        event2 = StreamResetReceived(error_code=7, stream_id=1)
        event3 = StreamResetReceived(error_code=8, stream_id=1)

        assert event1 == event2
        assert event1 != event3

    def test_event_explicit_init(self) -> None:
        event = StreamResetReceived(error_code=7, stream_id=1)

        assert event.error_code == 7
        assert event.stream_id == 1
        assert not hasattr(event, "__dict__")


class TestEventEmitter:

    @pytest.fixture
    def emitter(self) -> EventEmitter:
        return EventEmitter()

    async def test_emit_defers_dispatch_in_order(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        reset_event = StreamResetReceived(error_code=7, stream_id=1)
        closed_event = StreamClosed(receive_error=None, send_error=None, stream_id=1)

        emitter._emit(event=reset_event)
        emitter._emit(event=closed_event)
        emitter.on(event_type=StreamClosed, handler=handler)
        emitter.on(event_type=StreamResetReceived, handler=handler)
        await asyncio.sleep(delay=0)

        assert handler.call_args_list == [mocker.call(reset_event), mocker.call(closed_event)]

    async def test_emit_with_no_handlers(self, emitter: EventEmitter, mock_logger: Any) -> None:
        emitter._emit(
            event=SessionClosed(
                connection_error=None,
                error_code=None,
                reason=None,
                response_headers=None,
                session_id=0,
                status_code=None,
            )
        )
        await asyncio.sleep(delay=0)

        mock_logger.warning.assert_not_called()

    async def test_handler_raises_exception(
        self, emitter: EventEmitter, mocker: MockerFixture, mock_logger: Any
    ) -> None:
        handler1 = mocker.Mock(side_effect=ValueError("handler failed"))
        handler2 = mocker.Mock()
        emitter.on(event_type=SessionReady, handler=handler1)
        emitter.on(event_type=SessionReady, handler=handler2)

        emitter._emit(event=SessionReady(response_headers=(), session_id=0, status_code=200, wt_protocol=None))
        await asyncio.sleep(delay=0)

        handler1.assert_called_once()
        mock_logger.warning.assert_called_once_with(
            "runtime_handler receive failed actual=%r", "SessionReady", exc_info=True
        )
        handler2.assert_called_once()

    def test_init(self) -> None:
        emitter = EventEmitter()

        assert isinstance(emitter._handlers, defaultdict)
        assert isinstance(emitter._once_handlers, defaultdict)

        assert not hasattr(emitter, "__dict__")

    async def test_off(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.on(event_type=ConnectionClosed, handler=handler)

        emitter.off(event_type=ConnectionClosed, handler=handler)
        emitter._emit(
            event=ConnectionClosed(
                connection_handle=0,
                h3_error_code=None,
                quic_error_code=None,
                reason=None,
                termination=ConnectionTermination.IDLE_TIMEOUT,
            )
        )
        await asyncio.sleep(delay=0)

        handler.assert_not_called()

    async def test_off_all_handlers_for_event(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler1 = mocker.Mock()
        handler2 = mocker.Mock()
        emitter.on(event_type=SessionReady, handler=handler1)
        emitter.once(event_type=SessionReady, handler=handler2)

        emitter.off(event_type=SessionReady, handler=None)
        emitter._emit(event=SessionReady(response_headers=(), session_id=0, status_code=200, wt_protocol=None))
        await asyncio.sleep(delay=0)

        handler1.assert_not_called()
        handler2.assert_not_called()

    async def test_off_removes_once_handler(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.once(event_type=ConnectionClosed, handler=handler)

        emitter.off(event_type=ConnectionClosed, handler=handler)
        emitter._emit(
            event=ConnectionClosed(
                connection_handle=0,
                h3_error_code=None,
                quic_error_code=None,
                reason=None,
                termination=ConnectionTermination.IDLE_TIMEOUT,
            )
        )
        await asyncio.sleep(delay=0)

        handler.assert_not_called()

    def test_off_unknown_handler(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.on(event_type=SessionReady, handler=handler)
        unknown = mocker.Mock()

        emitter.off(event_type=SessionReady, handler=unknown)

        assert handler in emitter._handlers[SessionReady]

    def test_on_duplicate_handler(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.on(event_type=SessionReady, handler=handler)

        emitter.on(event_type=SessionReady, handler=handler)

        assert len(emitter._handlers[SessionReady]) == 1

    async def test_once(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.once(event_type=StreamOpened, handler=handler)
        event = StreamOpened(
            direction=StreamDirection.BIDIRECTIONAL, is_peer_initiated=False, session_id=0, stream_id=4
        )

        emitter._emit(event=event)
        emitter._emit(event=event)
        await asyncio.sleep(delay=0)

        handler.assert_called_once()
        assert len(emitter._once_handlers[StreamOpened]) == 0

    def test_once_duplicate_handler(self, emitter: EventEmitter, mocker: MockerFixture) -> None:
        handler = mocker.Mock()
        emitter.once(event_type=SessionReady, handler=handler)

        emitter.once(event_type=SessionReady, handler=handler)

        assert len(emitter._once_handlers[SessionReady]) == 1

    async def test_wait_for_is_cancelled(self, emitter: EventEmitter) -> None:
        wait_task = asyncio.create_task(coro=emitter.wait_for(event_type=SessionReady))
        await asyncio.sleep(delay=0)

        assert len(emitter._handlers[SessionReady]) == 1
        wait_task.cancel()
        with pytest.raises(expected_exception=asyncio.CancelledError):
            await wait_task

        assert len(emitter._handlers[SessionReady]) == 0

    async def test_wait_for_success(self, emitter: EventEmitter) -> None:
        wait_task = asyncio.create_task(coro=emitter.wait_for(event_type=SessionReady))
        await asyncio.sleep(delay=0)
        event = SessionReady(response_headers=(), session_id=0, status_code=200, wt_protocol=None)

        emitter._emit(event=event)
        try:
            async with asyncio.timeout(delay=1):
                result = await wait_task
        except TimeoutError:
            wait_task.cancel()
            raise

        assert result is event

    async def test_wait_for_timeout(self, emitter: EventEmitter) -> None:
        with pytest.raises(expected_exception=TimeoutError):
            await emitter.wait_for(event_type=SessionReady, timeout=0.01)

    async def test_wait_for_tuple_of_events(self, emitter: EventEmitter) -> None:
        wait_task = asyncio.create_task(coro=emitter.wait_for(event_type=(SessionReady, StreamOpened)))
        await asyncio.sleep(delay=0)
        event = StreamOpened(
            direction=StreamDirection.BIDIRECTIONAL, is_peer_initiated=False, session_id=0, stream_id=4
        )

        emitter._emit(event=event)
        emitter._emit(event=SessionReady(response_headers=(), session_id=0, status_code=200, wt_protocol=None))

        try:
            async with asyncio.timeout(delay=1):
                result = await wait_task
        except TimeoutError:
            wait_task.cancel()
            raise

        assert result is event

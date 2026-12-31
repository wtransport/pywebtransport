"""Unit tests for the pywebtransport.exceptions module."""

from typing import Any

import pytest

from pywebtransport import (
    ConnectionTermination,
    WebTransportConnectionError,
    WebTransportError,
    WebTransportSessionError,
    WebTransportStreamError,
)


class TestSubclassExceptions:

    @pytest.mark.parametrize(
        argnames="exception, expected_representation",
        argvalues=[
            (
                WebTransportConnectionError(
                    message="connection closed",
                    termination=ConnectionTermination.PEER_CLOSE,
                    h3_error_code=256,
                    reason="bye",
                ),
                "WebTransportConnectionError('connection closed', "
                "termination=<ConnectionTermination.PEER_CLOSE: 'peer_close'>, "
                "h3_error_code=256, quic_error_code=None, reason='bye')",
            ),
            (
                WebTransportSessionError(
                    message="session rejected", response_headers=((b":status", b"403"),), status_code=403
                ),
                "WebTransportSessionError('session rejected', response_headers=((b':status', b'403'),), "
                "status_code=403, error_code=None, reason=None)",
            ),
        ],
    )
    def test_custom_attributes_in_repr(self, exception: WebTransportError, expected_representation: str) -> None:
        assert repr(exception) == expected_representation

    @pytest.mark.parametrize(
        argnames="exception, expected_attributes",
        argvalues=[
            (
                WebTransportConnectionError(message="test"),
                {"termination": None, "h3_error_code": None, "quic_error_code": None, "reason": None},
            ),
            (
                WebTransportSessionError(message="test"),
                {"response_headers": None, "status_code": None, "error_code": None, "reason": None},
            ),
            (WebTransportStreamError(message="test"), {"error_code": None}),
        ],
    )
    def test_subclass_initialization_defaults(
        self, exception: WebTransportError, expected_attributes: dict[str, Any]
    ) -> None:
        assert str(exception) == "test"
        assert vars(exception) == expected_attributes


class TestWebTransportErrorBase:

    def test_notes_not_in_repr(self) -> None:
        exception = WebTransportError("base error")
        exception.add_note("note")

        assert repr(exception) == "WebTransportError('base error')"

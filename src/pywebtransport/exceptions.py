"""Common exceptions."""

from __future__ import annotations

__all__: list[str] = [
    "WebTransportConnectionError",
    "WebTransportError",
    "WebTransportSessionError",
    "WebTransportStreamError",
]

from pywebtransport.types import ApplicationErrorCode, ConnectionTermination


class WebTransportError(Exception):
    """Manage the base WebTransport exception."""

    def __repr__(self) -> str:
        """Return the debug representation."""
        representation_parts = [repr(argument) for argument in self.args]

        for key, value in self.__dict__.items():
            if not key.startswith("_"):
                representation_parts.append(f"{key}={value!r}")

        return f"{self.__class__.__name__}({', '.join(representation_parts)})"


class WebTransportConnectionError(WebTransportError):
    """Manage WebTransport connection-related errors."""

    def __init__(
        self,
        message: str,
        *,
        termination: ConnectionTermination | None = None,
        h3_error_code: int | None = None,
        quic_error_code: int | None = None,
        reason: str | None = None,
    ) -> None:
        """Initialize the instance."""
        super().__init__(message)
        self.termination = termination
        self.h3_error_code = h3_error_code
        self.quic_error_code = quic_error_code
        self.reason = reason


class WebTransportSessionError(WebTransportError):
    """Manage WebTransport session-related errors."""

    def __init__(
        self,
        message: str,
        *,
        response_headers: tuple[tuple[bytes, bytes], ...] | None = None,
        status_code: int | None = None,
        error_code: ApplicationErrorCode | None = None,
        reason: str | None = None,
    ) -> None:
        """Initialize the instance."""
        super().__init__(message)
        self.response_headers = response_headers
        self.status_code = status_code
        self.error_code = error_code
        self.reason = reason


class WebTransportStreamError(WebTransportError):
    """Manage WebTransport stream-related errors."""

    def __init__(self, message: str, *, error_code: ApplicationErrorCode | None = None) -> None:
        """Initialize the instance."""
        super().__init__(message)
        self.error_code = error_code

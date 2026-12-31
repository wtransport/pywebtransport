"""General utilities."""

from __future__ import annotations

__all__: list[str] = ["generate_certificate", "initialize_tracing"]

from pywebtransport import _pywebtransport


def generate_certificate(
    *, host: str, cafile: str, certfile: str, keyfile: str, is_client: bool = False, validity_days: int = 365
) -> None:
    """Generate a host certificate signed by a new certificate authority."""
    _pywebtransport.generate_certificate(
        host=host, cafile=cafile, certfile=certfile, keyfile=keyfile, is_client=is_client, validity_days=validity_days
    )


def initialize_tracing() -> None:
    """Initialize tracing output to standard error."""
    _pywebtransport.initialize_tracing()

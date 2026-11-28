"""General utilities."""

from __future__ import annotations

from pywebtransport._pywebtransport import generate_server_cert, init_tracing

__all__: list[str] = ["generate_server_cert", "init_tracing"]

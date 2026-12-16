"""Package version."""

from __future__ import annotations

__all__: list[str] = ["__version__"]

import importlib.metadata

__version__: str = importlib.metadata.version(distribution_name="pywebtransport")

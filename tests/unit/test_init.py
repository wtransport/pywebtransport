"""Unit tests for the pywebtransport.__init__ module."""

import importlib
import pkgutil

import pywebtransport


class TestPyWebTransportInit:

    def test_exports_public_names(self) -> None:
        modules = [
            importlib.import_module(name=f"pywebtransport.{module_info.name}")
            for module_info in pkgutil.iter_modules(path=pywebtransport.__path__)
            if not module_info.name.startswith("_")
        ]

        assert sorted(pywebtransport.__all__) == sorted(name for module in modules for name in module.__all__)
        for module in modules:
            for name in module.__all__:
                assert getattr(pywebtransport, name) is getattr(module, name)

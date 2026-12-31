"""Unit tests for the pywebtransport.utilities module."""

from pathlib import Path

import pytest

from pywebtransport import generate_certificate, initialize_tracing


def test_generate_certificate(tmp_path: Path) -> None:
    cafile = tmp_path / "ca.pem"
    certfile = tmp_path / "cert.pem"
    keyfile = tmp_path / "key.pem"

    generate_certificate(host="localhost", cafile=str(cafile), certfile=str(certfile), keyfile=str(keyfile))

    assert cafile.is_file()
    assert certfile.is_file()
    assert keyfile.is_file()


def test_generate_certificate_invalid_host(tmp_path: Path) -> None:
    with pytest.raises(expected_exception=ValueError):
        generate_certificate(
            host="faß.de",
            cafile=str(tmp_path / "ca.pem"),
            certfile=str(tmp_path / "cert.pem"),
            keyfile=str(tmp_path / "key.pem"),
        )


def test_initialize_tracing() -> None:

    initialize_tracing()

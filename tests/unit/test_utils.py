"""Unit tests for the pywebtransport.utils module."""

from pathlib import Path

from pywebtransport.utils import generate_certificate, init_tracing


def test_generate_certificate(tmp_path: Path) -> None:
    cafile = tmp_path / "ca.pem"
    certfile = tmp_path / "cert.pem"
    keyfile = tmp_path / "key.pem"

    generate_certificate(host="localhost", cafile=str(cafile), certfile=str(certfile), keyfile=str(keyfile))

    assert cafile.is_file()
    assert certfile.is_file()
    assert keyfile.is_file()


def test_init_tracing() -> None:

    init_tracing()

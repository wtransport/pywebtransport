"""Unit tests for the pywebtransport.utils module."""

from pathlib import Path

from pywebtransport.utils import generate_server_cert, init_tracing


def test_generate_server_cert(tmp_path: Path) -> None:
    ca_certs = tmp_path / "ca.pem"
    certfile = tmp_path / "cert.pem"
    keyfile = tmp_path / "key.pem"

    generate_server_cert(host="localhost", ca_certs=str(ca_certs), certfile=str(certfile), keyfile=str(keyfile))

    assert ca_certs.is_file()
    assert certfile.is_file()
    assert keyfile.is_file()


def test_init_tracing() -> None:

    init_tracing()

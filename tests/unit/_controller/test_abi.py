"""Unit tests for the pywebtransport._controller.abi module."""

import pytest

from pywebtransport._controller import abi


class TestAbi:

    @pytest.mark.parametrize(
        argnames="constant_name, expected_value",
        argvalues=[
            ("ABI_VERSION", 11),
            ("COMMAND_FAILED", 0x00),
            ("COMPLETE_USER_COMMAND", 0x01),
            ("CONNECTION_CLOSED", 0x02),
            ("CONNECTION_EFFECTS", 0x03),
            ("CONNECTION_ESTABLISHED", 0x04),
            ("CONNECTION_MAX_STREAMS_BIDI_UPDATED", 0x05),
            ("CONNECTION_MAX_STREAMS_UNI_UPDATED", 0x06),
            ("CONNECTION_SPAWNED", 0x07),
            ("EMIT_CONNECTION_EVENT", 0x08),
            ("EMIT_SESSION_EVENT", 0x09),
            ("EMIT_STREAM_EVENT", 0x0A),
            ("FAIL_USER_COMMAND", 0x0B),
            ("REACTOR_SHUTDOWN", 0x0C),
            ("RETURN_USER_COMMAND", 0x0D),
            ("SESSION_CLOSED", 0x0E),
            ("SESSION_DATA_BLOCKED", 0x0F),
            ("SESSION_DRAINING", 0x10),
            ("SESSION_MAX_DATA_UPDATED", 0x11),
            ("SESSION_MAX_STREAMS_BIDI_UPDATED", 0x12),
            ("SESSION_MAX_STREAMS_UNI_UPDATED", 0x13),
            ("SESSION_PENDING", 0x14),
            ("SESSION_READY", 0x15),
            ("SESSION_REQUEST_RECEIVED", 0x16),
            ("SESSION_STREAMS_BLOCKED_BIDI", 0x17),
            ("SESSION_STREAMS_BLOCKED_UNI", 0x18),
            ("STREAM_ALL_DATA_COMMITTED", 0x19),
            ("STREAM_CLOSED", 0x1A),
            ("STREAM_OPENED", 0x1B),
            ("STREAM_RESET_RECEIVED", 0x1C),
            ("STREAM_STOP_SENDING_RECEIVED", 0x1D),
            ("USER_ACCEPT_SESSION", 0x1E),
            ("USER_CANCEL_CREATE_SESSION_COMMAND", 0x1F),
            ("USER_CANCEL_CREATE_STREAM_COMMAND", 0x20),
            ("USER_CLOSE_CONNECTION", 0x21),
            ("USER_CLOSE_SESSION", 0x22),
            ("USER_CREATE_SESSION", 0x23),
            ("USER_CREATE_STREAM", 0x24),
            ("USER_DRAIN_CONNECTION", 0x25),
            ("USER_DRAIN_SESSION", 0x26),
            ("USER_GET_CONNECTION_DIAGNOSTICS", 0x27),
            ("USER_GET_KEYING_MATERIAL", 0x28),
            ("USER_GET_MAX_DATAGRAM_SIZE", 0x29),
            ("USER_GET_PEER_CERTIFICATES", 0x2A),
            ("USER_GET_REMOTE_ADDRESS", 0x2B),
            ("USER_GET_SESSION_DIAGNOSTICS", 0x2C),
            ("USER_GET_STREAM_DIAGNOSTICS", 0x2D),
            ("USER_READ_DATAGRAM", 0x2E),
            ("USER_READ_STREAM", 0x2F),
            ("USER_REJECT_SESSION", 0x30),
            ("USER_RESET_STREAM", 0x31),
            ("USER_SEND_DATAGRAM", 0x32),
            ("USER_STOP_STREAM", 0x33),
            ("USER_WRITE_STREAM", 0x34),
        ],
    )
    def test_abi_constants(self, *, constant_name: str, expected_value: int) -> None:
        actual_value = getattr(abi, constant_name)

        assert isinstance(actual_value, int)
        assert actual_value == expected_value

    def test_all_declaration(self) -> None:
        assert abi.__all__ == []

    def test_opcodes_uniqueness(self) -> None:
        opcodes = [
            value
            for name, value in vars(abi).items()
            if name.isupper() and name != "ABI_VERSION" and isinstance(value, int)
        ]

        assert len(opcodes) == len(set(opcodes))

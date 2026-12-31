"""Unit tests for the pywebtransport.constants module."""

from enum import IntEnum

import pytest

from pywebtransport import H3ErrorCode, QuicErrorCode


class TestH3ErrorCode:

    def test_error_code_is_int_enum(self) -> None:
        assert issubclass(H3ErrorCode, IntEnum)

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (H3ErrorCode.H3_CLOSED_CRITICAL_STREAM, 0x0104),
            (H3ErrorCode.H3_CONNECT_ERROR, 0x010F),
            (H3ErrorCode.H3_DATAGRAM_ERROR, 0x0033),
            (H3ErrorCode.H3_EXCESSIVE_LOAD, 0x0107),
            (H3ErrorCode.H3_FRAME_ERROR, 0x0106),
            (H3ErrorCode.H3_FRAME_UNEXPECTED, 0x0105),
            (H3ErrorCode.H3_GENERAL_PROTOCOL_ERROR, 0x0101),
            (H3ErrorCode.H3_ID_ERROR, 0x0108),
            (H3ErrorCode.H3_INTERNAL_ERROR, 0x0102),
            (H3ErrorCode.H3_MESSAGE_ERROR, 0x010E),
            (H3ErrorCode.H3_MISSING_SETTINGS, 0x010A),
            (H3ErrorCode.H3_NO_ERROR, 0x0100),
            (H3ErrorCode.H3_REQUEST_CANCELLED, 0x010C),
            (H3ErrorCode.H3_REQUEST_INCOMPLETE, 0x010D),
            (H3ErrorCode.H3_REQUEST_REJECTED, 0x010B),
            (H3ErrorCode.H3_SETTINGS_ERROR, 0x0109),
            (H3ErrorCode.H3_STREAM_CREATION_ERROR, 0x0103),
            (H3ErrorCode.H3_VERSION_FALLBACK, 0x0110),
            (H3ErrorCode.QPACK_DECODER_STREAM_ERROR, 0x0202),
            (H3ErrorCode.QPACK_DECOMPRESSION_FAILED, 0x0200),
            (H3ErrorCode.QPACK_ENCODER_STREAM_ERROR, 0x0201),
            (H3ErrorCode.WT_ALPN_ERROR, 0x0817B3DD),
            (H3ErrorCode.WT_APPLICATION_ERROR_FIRST, 0x52E4A40FA8DB),
            (H3ErrorCode.WT_APPLICATION_ERROR_LAST, 0x52E5AC983162),
            (H3ErrorCode.WT_BUFFERED_STREAM_REJECTED, 0x3994BD84),
            (H3ErrorCode.WT_FLOW_CONTROL_ERROR, 0x045D4487),
            (H3ErrorCode.WT_REQUIREMENTS_NOT_MET, 0x212C0D48),
            (H3ErrorCode.WT_SESSION_GONE, 0x170D7B68),
        ],
    )
    def test_error_code_values(self, member: H3ErrorCode, expected_value: int) -> None:
        assert member.value == expected_value


class TestQuicErrorCode:

    def test_error_code_is_int_enum(self) -> None:
        assert issubclass(QuicErrorCode, IntEnum)

    @pytest.mark.parametrize(
        argnames="member, expected_value",
        argvalues=[
            (QuicErrorCode.AEAD_LIMIT_REACHED, 0x0F),
            (QuicErrorCode.APPLICATION_ERROR, 0x0C),
            (QuicErrorCode.CONNECTION_ID_LIMIT_ERROR, 0x09),
            (QuicErrorCode.CONNECTION_REFUSED, 0x02),
            (QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, 0x0D),
            (QuicErrorCode.CRYPTO_ERROR_FIRST, 0x0100),
            (QuicErrorCode.CRYPTO_ERROR_LAST, 0x01FF),
            (QuicErrorCode.FINAL_SIZE_ERROR, 0x06),
            (QuicErrorCode.FLOW_CONTROL_ERROR, 0x03),
            (QuicErrorCode.FRAME_ENCODING_ERROR, 0x07),
            (QuicErrorCode.INTERNAL_ERROR, 0x01),
            (QuicErrorCode.INVALID_TOKEN, 0x0B),
            (QuicErrorCode.KEY_UPDATE_ERROR, 0x0E),
            (QuicErrorCode.NO_ERROR, 0x00),
            (QuicErrorCode.NO_VIABLE_PATH, 0x10),
            (QuicErrorCode.PROTOCOL_VIOLATION, 0x0A),
            (QuicErrorCode.STREAM_LIMIT_ERROR, 0x04),
            (QuicErrorCode.STREAM_STATE_ERROR, 0x05),
            (QuicErrorCode.TRANSPORT_PARAMETER_ERROR, 0x08),
        ],
    )
    def test_error_code_values(self, member: QuicErrorCode, expected_value: int) -> None:
        assert member.value == expected_value

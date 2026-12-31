//! Unit tests for the `crate::protocol::utilities` module.

use std::borrow::Cow;
use std::io::Cursor;

use bytes::{Buf, Bytes, BytesMut};
use rstest::rstest;

use super::*;
use crate::common::constants::{
    ERR_H3_CLOSED_CRITICAL_STREAM, ERR_H3_CONNECT_ERROR, ERR_H3_DATAGRAM_ERROR,
    ERR_H3_EXCESSIVE_LOAD, ERR_H3_FRAME_ERROR, ERR_H3_FRAME_UNEXPECTED,
    ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_ID_ERROR, ERR_H3_INTERNAL_ERROR, ERR_H3_MESSAGE_ERROR,
    ERR_H3_MISSING_SETTINGS, ERR_H3_NO_ERROR, ERR_H3_REQUEST_CANCELLED, ERR_H3_REQUEST_INCOMPLETE,
    ERR_H3_REQUEST_REJECTED, ERR_H3_SETTINGS_ERROR, ERR_H3_STREAM_CREATION_ERROR,
    ERR_H3_VERSION_FALLBACK, ERR_QPACK_DECODER_STREAM_ERROR, ERR_QPACK_DECOMPRESSION_FAILED,
    ERR_QPACK_ENCODER_STREAM_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_APPLICATION_ERROR_FIRST,
    ERR_WT_BUFFERED_STREAM_REJECTED, ERR_WT_FLOW_CONTROL_ERROR, ERR_WT_REQUIREMENTS_NOT_MET,
    ERR_WT_SESSION_GONE,
};
use crate::common::types::{ApplicationErrorCode, H3ErrorCode};

#[rstest]
#[case(ERR_WT_APPLICATION_ERROR_FIRST - 1, None)]
#[case(ERR_WT_APPLICATION_ERROR_FIRST, Some(0))]
#[case(ERR_WT_APPLICATION_ERROR_FIRST + 1, Some(1))]
#[case(ERR_WT_APPLICATION_ERROR_FIRST + 30, None)]
#[case(ERR_WT_APPLICATION_ERROR_FIRST + 31, Some(30))]
fn test_application_error_code_mapping_logic(
    #[case] error_code: H3ErrorCode,
    #[case] expected: Option<ApplicationErrorCode>,
) {
    let result = application_error_code(error_code);

    assert_eq!(result, expected);
}

#[test]
fn test_combine_header_absent_returns_none() {
    let headers = vec![(Bytes::from("server"), Bytes::from("rust"))];

    let result = combine_header(&headers, b"wt-protocol");

    assert!(result.is_none());
}

#[test]
fn test_combine_header_multiple_lines_joins_in_order() {
    let headers = vec![
        (Bytes::from("wt-available-protocols"), Bytes::from("\"h3\"")),
        (Bytes::from("server"), Bytes::from("rust")),
        (Bytes::from("wt-available-protocols"), Bytes::from("\"p1\"")),
        (Bytes::from("wt-available-protocols"), Bytes::from("\"p2\"")),
    ];

    let result = combine_header(&headers, b"wt-available-protocols");

    assert!(matches!(
        result,
        Some(Cow::Owned(value)) if value == b"\"h3\", \"p1\", \"p2\""
    ));
}

#[test]
fn test_combine_header_single_line_borrows_value() {
    let headers = vec![
        (Bytes::from("wt-protocol"), Bytes::from("\"h3\"")),
        (Bytes::from("server"), Bytes::from("rust")),
    ];

    let result = combine_header(&headers, b"wt-protocol");

    assert!(matches!(result, Some(Cow::Borrowed(b"\"h3\""))));
}

#[test]
fn test_encode_wt_protocol_list_empty() {
    let protocols: Vec<String> = vec![];
    let result = encode_wt_protocol_list(&protocols);
    assert_eq!(result, Some(Bytes::new()));
}

#[test]
fn test_encode_wt_protocol_list_escapes() {
    let protocols = vec!["h3".to_owned(), "my\\proto\"".to_owned()];
    let result = encode_wt_protocol_list(&protocols);
    assert_eq!(
        result,
        Some(Bytes::from_static(b"\"h3\", \"my\\\\proto\\\"\""))
    );
}

#[test]
fn test_encode_wt_protocol_list_invalid() {
    let protocols = vec!["invalid\n\r".to_owned()];
    let result = encode_wt_protocol_list(&protocols);
    assert_eq!(result, None);
}

#[test]
fn test_encode_wt_protocol_list_multiple() {
    let protocols = vec!["p1".to_owned(), "p2".to_owned(), "p3".to_owned()];
    let result = encode_wt_protocol_list(&protocols);
    assert_eq!(result, Some(Bytes::from_static(b"\"p1\", \"p2\", \"p3\"")));
}

#[test]
fn test_field_size_calculation() {
    let result = field_size(b"accept", b"*/*");

    assert_eq!(result, 41);
}

#[rstest]
#[case(0, ERR_WT_APPLICATION_ERROR_FIRST)]
#[case(1, ERR_WT_APPLICATION_ERROR_FIRST + 1)]
#[case(30, ERR_WT_APPLICATION_ERROR_FIRST + 31)]
fn test_h3_error_code_mapping_valid(
    #[case] error_code: ApplicationErrorCode,
    #[case] expected: H3ErrorCode,
) {
    let result = h3_error_code(error_code);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"connection", b"close", true, true)]
#[case(b"keep-alive", b"timeout=5", false, true)]
#[case(b"proxy-connection", b"keep-alive", true, true)]
#[case(b"te", b"Trailers", true, false)]
#[case(b"te", b"gzip", true, true)]
#[case(b"te", b"trailers", false, true)]
#[case(b"te", b"trailers", true, false)]
#[case(b"transfer-encoding", b"chunked", false, true)]
#[case(b"upgrade", b"websocket", true, true)]
#[case(b"user-agent", b"pywebtransport", true, false)]
fn test_is_connection_specific_header_classification(
    #[case] key: &[u8],
    #[case] value: &[u8],
    #[case] is_request: bool,
    #[case] expected: bool,
) {
    let result = is_connection_specific_header(key, value, is_request);

    assert_eq!(result, expected);
}

#[rstest]
#[case(ERR_H3_CLOSED_CRITICAL_STREAM, false)]
#[case(ERR_H3_CONNECT_ERROR, false)]
#[case(ERR_H3_DATAGRAM_ERROR, false)]
#[case(ERR_H3_EXCESSIVE_LOAD, false)]
#[case(ERR_H3_FRAME_ERROR, false)]
#[case(ERR_H3_FRAME_UNEXPECTED, false)]
#[case(ERR_H3_GENERAL_PROTOCOL_ERROR, false)]
#[case(ERR_H3_ID_ERROR, false)]
#[case(ERR_H3_INTERNAL_ERROR, false)]
#[case(ERR_H3_MESSAGE_ERROR, false)]
#[case(ERR_H3_MISSING_SETTINGS, false)]
#[case(ERR_H3_NO_ERROR, true)]
#[case(ERR_H3_REQUEST_CANCELLED, false)]
#[case(ERR_H3_REQUEST_INCOMPLETE, false)]
#[case(ERR_H3_REQUEST_REJECTED, false)]
#[case(ERR_H3_SETTINGS_ERROR, false)]
#[case(ERR_H3_STREAM_CREATION_ERROR, false)]
#[case(ERR_H3_VERSION_FALLBACK, false)]
#[case(ERR_QPACK_DECODER_STREAM_ERROR, false)]
#[case(ERR_QPACK_DECOMPRESSION_FAILED, false)]
#[case(ERR_QPACK_ENCODER_STREAM_ERROR, false)]
#[case(ERR_WT_ALPN_ERROR, false)]
#[case(ERR_WT_BUFFERED_STREAM_REJECTED, false)]
#[case(ERR_WT_FLOW_CONTROL_ERROR, false)]
#[case(ERR_WT_REQUIREMENTS_NOT_MET, false)]
#[case(ERR_WT_SESSION_GONE, false)]
#[case(H3_ERROR_RESERVED_OFFSET, true)]
fn test_is_h3_no_error_classification(#[case] error_code: H3ErrorCode, #[case] expected: bool) {
    let result = is_h3_no_error(error_code);

    assert_eq!(result, expected);
}

#[rstest]
#[case(0, false, true)]
#[case(0, true, false)]
#[case(1, false, false)]
#[case(1, true, true)]
fn test_is_peer_initiated_stream_context_check(
    #[case] stream_id: u64,
    #[case] is_client: bool,
    #[case] expected: bool,
) {
    let result = is_peer_initiated_stream(stream_id, is_client);

    assert_eq!(result, expected);
}

#[rstest]
#[case(0, false)]
#[case(1, false)]
#[case(2, true)]
#[case(3, true)]
fn test_is_unidirectional_stream_logic(#[case] stream_id: u64, #[case] expected: bool) {
    let result = is_unidirectional_stream(stream_id);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"example.com", true)]
#[case(b"example.com:44a", false)]
#[case(b"user name@example.com", false)]
#[case(b"user:info@example.com", true)]
#[case(b"user@example.com:44a", false)]
fn test_is_valid_authority_syntax(#[case] authority: &[u8], #[case] expected: bool) {
    let result = is_valid_authority(authority);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"", b"value", false)]
#[case(b":", b"value", false)]
#[case(b":path", b"/", true)]
#[case(b"Content-Type", b"text/plain", false)]
#[case(b"bad name", b"value", false)]
#[case(b"bad:name", b"value", false)]
#[case(b"content-type", b"text/plain", true)]
#[case(b"x-delete", b"\x7f", false)]
#[case(b"x-empty", b"", true)]
#[case(b"x-inner-whitespace", b"a b\tc", true)]
#[case(b"x-leading", b" value", false)]
#[case(b"x-line-break", b"line\r\nbreak", false)]
#[case(b"x-obs-text", b"caf\xe9", true)]
#[case(b"x-trailing", b"value\t", false)]
fn test_is_valid_header_syntax(#[case] key: &[u8], #[case] value: &[u8], #[case] expected: bool) {
    let result = is_valid_header(key, value);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"", false)]
#[case(b"*", false)]
#[case(b"/", true)]
#[case(b"//x", true)]
#[case(b"/a#b", false)]
#[case(b"/a%4", false)]
#[case(b"/a%41", true)]
#[case(b"/a%zz", false)]
#[case(b"/a:b@c?d=1&e/f?g", true)]
#[case(b"/caf\xc3\xa9", false)]
fn test_is_valid_path_syntax(#[case] path: &[u8], #[case] expected: bool) {
    let result = is_valid_path(path);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"", false)]
#[case(b"1http", false)]
#[case(b"HTTPS", true)]
#[case(b"a1+b-c.d", true)]
#[case(b"ht tp", false)]
fn test_is_valid_scheme_syntax(#[case] scheme: &[u8], #[case] expected: bool) {
    let result = is_valid_scheme(scheme);

    assert_eq!(result, expected);
}

#[rstest]
#[case(0, true)]
#[case(1, false)]
#[case(2, false)]
#[case(3, false)]
#[case(4, true)]
fn test_is_valid_session_id_logic(#[case] session_id: u64, #[case] expected: bool) {
    let result = is_valid_session_id(session_id);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"", false)]
#[case(b"!#$%&'*+-.^_`|~0Aa", true)]
#[case(b"GE T", false)]
fn test_is_valid_token_syntax(#[case] token: &[u8], #[case] expected: bool) {
    let result = is_valid_token(token);

    assert_eq!(result, expected);
}

#[rstest]
#[case(b"", Some((b"".as_slice(), None)))]
#[case(b"[::1", None)]
#[case(b"[::1]:4433", Some((b"[::1]".as_slice(), Some(b"4433".as_slice()))))]
#[case(b"[::1]x", None)]
#[case(b"[V1.x]", Some((b"[V1.x]".as_slice(), None)))]
#[case(b"[fe80::1%25eth0]", None)]
#[case(b"[v.x]", None)]
#[case(b"[v1.%41]", None)]
#[case(b"[v1.]", None)]
#[case(b"[v1.x/y]", None)]
#[case(b"[v1.x:y]", Some((b"[v1.x:y]".as_slice(), None)))]
#[case(b"[v1]", None)]
#[case(b"example.com", Some((b"example.com".as_slice(), None)))]
#[case(b"example.com:", Some((b"example.com".as_slice(), Some(b"".as_slice()))))]
#[case(b"example.com:44a", None)]
#[case(b"user@example.com", None)]
fn test_parse_host_port_syntax(
    #[case] host_port: &[u8],
    #[case] expected: Option<(&[u8], Option<&[u8]>)>,
) {
    let result = parse_host_port(host_port);

    assert_eq!(result, expected);
}

#[rstest]
#[case::boolean(b"\"h3\";a=?1, \"p1\"")]
#[case::byte_sequence_double_padding(b"\"h3\";a=:YQ==:, \"p1\"")]
#[case::byte_sequence_empty(b"\"h3\";a=::, \"p1\"")]
#[case::byte_sequence_unpadded(b"\"h3\";a=:YWI:, \"p1\"")]
#[case::date(b"\"h3\";a=@1659578233, \"p1\"")]
#[case::decimal(b"\"h3\";a=-1.5, \"p1\"")]
#[case::display_string(b"\"h3\";a=%\"caf%c3%a9 ok\", \"p1\"")]
#[case::integer(b"\"h3\";a=42, \"p1\"")]
#[case::keys_only(b"\"h3\"; a;*b, \"p1\"")]
#[case::string(b"\"h3\";a=\"v\", \"p1\"")]
#[case::token(b"\"h3\";a=Tok/x:y, \"p1\"")]
fn test_parse_wt_protocol_list_ignores_parameters(#[case] header: &[u8]) {
    let result = parse_wt_protocol_list(header);

    assert_eq!(result, Some(vec!["h3".to_owned(), "p1".to_owned()]));
}

#[test]
fn test_parse_wt_protocol_list_invalid() {
    let unclosed = b"\"h3";
    let bad_escape = b"\"h3\\\"";
    let trailing_backslash = b"\"h3\\";
    let invalid_char = b"\"\x01\"";
    let no_quotes = b"h3";

    assert_eq!(parse_wt_protocol_list(unclosed), None);
    assert_eq!(parse_wt_protocol_list(bad_escape), None);
    assert_eq!(parse_wt_protocol_list(trailing_backslash), None);
    assert_eq!(parse_wt_protocol_list(invalid_char), None);
    assert_eq!(parse_wt_protocol_list(no_quotes), None);
}

#[test]
fn test_parse_wt_protocol_list_invalid_escape_target() {
    let bad_escape_target = b"\"h3\\n\"";

    assert_eq!(parse_wt_protocol_list(bad_escape_target), None);
}

#[rstest]
#[case::boolean_invalid(b"\"h3\";a=?2")]
#[case::byte_sequence_excess_padding(b"\"h3\";a=:YQ===:")]
#[case::byte_sequence_inner_padding(b"\"h3\";a=:Y=I=:")]
#[case::byte_sequence_invalid_length(b"\"h3\";a=:Y:")]
#[case::byte_sequence_misaligned_padding(b"\"h3\";a=:YW=:")]
#[case::byte_sequence_unclosed(b"\"h3\";a=:YWI")]
#[case::date_decimal(b"\"h3\";a=@1.5")]
#[case::date_invalid(b"\"h3\";a=@x")]
#[case::decimal_fraction_too_long(b"\"h3\";a=1.1234")]
#[case::decimal_integer_too_long(b"\"h3\";a=1234567890123.1")]
#[case::decimal_without_fraction(b"\"h3\";a=1.")]
#[case::display_string_invalid_character(b"\"h3\";a=%\"\x01\"")]
#[case::display_string_invalid_utf8(b"\"h3\";a=%\"%c3\"")]
#[case::display_string_truncated_escape(b"\"h3\";a=%\"%c")]
#[case::display_string_unclosed(b"\"h3\";a=%\"abc")]
#[case::display_string_unquoted(b"\"h3\";a=%abc")]
#[case::display_string_uppercase_hex(b"\"h3\";a=%\"%C3%A9\"")]
#[case::integer_too_long(b"\"h3\";a=1234567890123456")]
#[case::key_invalid(b"\"h3\";A=1")]
#[case::number_without_digits(b"\"h3\";a=-")]
#[case::string_unclosed(b"\"h3\";a=\"v")]
#[case::value_missing(b"\"h3\";a=")]
#[case::value_unknown(b"\"h3\";a=(")]
fn test_parse_wt_protocol_list_invalid_parameters(#[case] header: &[u8]) {
    let result = parse_wt_protocol_list(header);

    assert_eq!(result, None);
}

#[rstest]
#[case::empty(b"")]
#[case::leading_tab(b"\t\"h3\"")]
#[case::missing_comma(b"\"h3\" \"p1\"")]
#[case::token_member(b"\"h3\", p1")]
#[case::trailing_comma(b"\"h3\", ")]
fn test_parse_wt_protocol_list_invalid_structure(#[case] header: &[u8]) {
    let result = parse_wt_protocol_list(header);

    assert_eq!(result, None);
}

#[test]
fn test_parse_wt_protocol_list_valid() {
    let single = b"\"h3\"";
    let multiple = b"\"h3\", \"p1\"";
    let multiple_spaces = b"  \"h3\"  , \t \"p1\"  ";
    let escaped = b"\"my\\\\proto\\\"\"";

    assert_eq!(parse_wt_protocol_list(single), Some(vec!["h3".to_owned()]));
    assert_eq!(
        parse_wt_protocol_list(multiple),
        Some(vec!["h3".to_owned(), "p1".to_owned()])
    );
    assert_eq!(
        parse_wt_protocol_list(multiple_spaces),
        Some(vec!["h3".to_owned(), "p1".to_owned()])
    );
    assert_eq!(
        parse_wt_protocol_list(escaped),
        Some(vec!["my\\proto\"".to_owned()])
    );
}

#[test]
fn test_parse_wt_protocol_string_logic() {
    assert_eq!(parse_wt_protocol_string(b"\"h3\""), Some("h3".to_owned()));
    assert_eq!(parse_wt_protocol_string(b"\"h3\", \"p1\""), None);
    assert_eq!(parse_wt_protocol_string(b"invalid"), None);
    assert_eq!(
        parse_wt_protocol_string(b"  \"h3\";q=1  "),
        Some("h3".to_owned())
    );
    assert_eq!(parse_wt_protocol_string(b"\"h3\"\t"), None);
}

#[test]
fn test_read_varint_eof_errors() {
    let empty = &[];
    let partial = &[0x40];

    let result_empty = read_varint(&mut Cursor::new(empty));
    let result_partial = read_varint(&mut Cursor::new(partial));

    assert_eq!(result_empty, None);
    assert_eq!(result_partial, None);
}

#[rstest]
#[case(&[0x00], 0)]
#[case(&[0x40, 0x25], 37)]
#[case(&[0x9D, 0x7F, 0x3E, 0x7D], 494_878_333)]
#[case(&[0xC2, 0x19, 0x7C, 0x5E, 0xFF, 0x14, 0xE8, 0x8C], 151_288_809_941_952_652)]
fn test_read_varint_valid_decoding(#[case] input: &[u8], #[case] expected: u64) {
    let mut cursor = Cursor::new(input);

    let result = read_varint(&mut cursor);

    assert_eq!(result, Some(expected));
    assert_eq!(cursor.remaining(), 0);
}

#[rstest]
#[case(0, 1)]
#[case(63, 1)]
#[case(64, 2)]
#[case(16383, 2)]
#[case(16384, 4)]
#[case(1_073_741_823, 4)]
#[case(1_073_741_824, 8)]
#[case(4_611_686_018_427_387_903, 8)]
#[case(u64::MAX, 8)]
fn test_varint_length_calculation(#[case] value: u64, #[case] expected: usize) {
    let result = varint_length(value);

    assert_eq!(result, expected);
}

#[rstest]
#[case(63, 1)]
#[case(16383, 2)]
#[case(1_073_741_823, 4)]
#[case(4_611_686_018_427_387_903, 8)]
fn test_write_varint_valid_encoding(#[case] value: u64, #[case] expected_length: usize) {
    let mut buffer = BytesMut::new();

    write_varint(&mut buffer, value);
    let mut cursor = Cursor::new(buffer.as_ref());
    let decoded = read_varint(&mut cursor);

    assert_eq!(buffer.len(), expected_length);
    assert_eq!(decoded, Some(value));
}

//! Unit tests for the `crate::protocol::qpack` module.

use std::io::Cursor;

use bytes::{Bytes, BytesMut};
use rstest::rstest;

use super::*;

#[rstest]
#[case::delta_base(&[0x00, 0x7F])]
#[case::indexed(&[0x00, 0x00, 0xFF])]
#[case::name_reference(&[0x00, 0x00, 0x5F])]
#[case::string_length(&[0x00, 0x00, 0x50, 0x7F])]
fn test_decode_field_section_integer_too_large_failure(#[case] data: &[u8]) {
    let field_section = [data, &[0x80; 9]].concat();

    let result = decode_field_section(&field_section, u64::MAX);

    assert!(matches!(result, Err(QpackError::IntegerTooLarge)));
}

#[rstest]
#[case::delta_base_incomplete(&[0x00, 0x7F])]
#[case::empty(&[])]
#[case::huffman_end_of_string(&[0x00, 0x00, 0x50, 0x84, 0xFF, 0xFF, 0xFF, 0xFF])]
#[case::huffman_padding_not_ones(&[0x00, 0x00, 0x50, 0x81, 0x00])]
#[case::huffman_padding_too_long(&[0x00, 0x00, 0x50, 0x81, 0xFF])]
#[case::indexed_dynamic(&[0x00, 0x00, 0x80])]
#[case::indexed_incomplete(&[0x00, 0x00, 0xFF])]
#[case::indexed_out_of_range(&[0x00, 0x00, 0xFF, 0x24])]
#[case::indexed_post_base(&[0x00, 0x00, 0x10, 0x00])]
#[case::literal_name_incomplete(&[0x00, 0x00, 0x21])]
#[case::literal_name_without_value(&[0x00, 0x00, 0x21, b'a'])]
#[case::name_reference_dynamic(&[0x00, 0x00, 0x40, 0x00])]
#[case::name_reference_dynamic_never_indexed(&[0x00, 0x00, 0x60, 0x00])]
#[case::name_reference_incomplete(&[0x00, 0x00, 0x5F])]
#[case::name_reference_out_of_range(&[0x00, 0x00, 0x5F, 0x54, 0x00])]
#[case::name_reference_post_base(&[0x00, 0x00, 0x00, 0x00])]
#[case::required_insert_count(&[0x01, 0x00])]
#[case::sign_bit(&[0x00, 0x80])]
fn test_decode_field_section_invalid_failure(#[case] data: &[u8]) {
    let result = decode_field_section(data, u64::MAX);

    assert!(matches!(result, Err(QpackError::Invalid)));
}

#[test]
fn test_decode_field_section_size_limit() {
    let headers = vec![
        (Bytes::from(":method"), Bytes::from("CONNECT")),
        (Bytes::from(":path"), Bytes::from("/")),
    ];
    let field_section = encode_field_section(&headers);

    let result_at_limit = decode_field_section(&field_section, 84);
    let result_exceeded = decode_field_section(&field_section, 83);

    assert!(matches!(result_at_limit, Ok(decoded_headers) if decoded_headers == headers));
    assert!(matches!(
        result_exceeded,
        Err(QpackError::FieldSectionTooLarge)
    ));
}

#[rstest]
#[case::delta_base(&[0x00, 0x01, 0xC1], ":path", "/")]
#[case::literal_name_never_indexed(&[0x00, 0x00, 0x33, b'd', b'n', b't', 0x01, b'1'], "dnt", "1")]
#[case::name_reference_never_indexed(&[0x00, 0x00, 0x75, 0x03, b'a', b'=', b'1'], "cookie", "a=1")]
fn test_decode_field_section_success(
    #[case] data: &[u8],
    #[case] expected_key: &str,
    #[case] expected_value: &str,
) {
    let result = decode_field_section(data, u64::MAX);

    assert!(matches!(
        result.as_deref(),
        Ok([(key, value)]) if key == expected_key && value == expected_value
    ));
}

#[test]
fn test_discard_decoder_instructions_integer_too_large_failure() {
    let mut buffer =
        BytesMut::from(&[0x7F, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80][..]);

    let result = discard_decoder_instructions(&mut buffer);

    assert!(matches!(result, Err(QpackError::IntegerTooLarge)));
}

#[rstest]
#[case::insert_count_increment(&[0x01])]
#[case::section_acknowledgment(&[0x80])]
fn test_discard_decoder_instructions_invalid_failure(#[case] data: &[u8]) {
    let mut buffer = BytesMut::from(data);

    let result = discard_decoder_instructions(&mut buffer);

    assert!(matches!(result, Err(QpackError::Invalid)));
}

#[rstest]
#[case::complete(&[0x4A, 0x7F, 0x00], &[])]
#[case::incomplete(&[0x4A, 0x7F], &[0x7F])]
fn test_discard_decoder_instructions_success(#[case] data: &[u8], #[case] expected: &[u8]) {
    let mut buffer = BytesMut::from(data);

    let result = discard_decoder_instructions(&mut buffer);

    assert!(matches!(result, Ok(())));
    assert_eq!(buffer.as_ref(), expected);
}

#[test]
fn test_discard_encoder_instructions_invalid_failure() {
    let mut buffer = BytesMut::from(&[0x20, 0x21][..]);

    let result = discard_encoder_instructions(&mut buffer);

    assert!(matches!(result, Err(QpackError::Invalid)));
}

#[test]
fn test_discard_encoder_instructions_success() {
    let mut buffer = BytesMut::from(&[0x20, 0x20][..]);

    let result = discard_encoder_instructions(&mut buffer);

    assert!(matches!(result, Ok(())));
    assert!(buffer.is_empty());
}

#[rstest]
#[case::indexed_first_entry(":method", "CONNECT", &[0x00, 0x00, 0xCF])]
#[case::indexed_later_entry(":status", "403", &[0x00, 0x00, 0xFF, 0x05])]
#[case::literal_name(
    "custom-key",
    "custom-value",
    &[
        0x00, 0x00, 0x2F, 0x01, 0x25, 0xA8, 0x49, 0xE9, 0x5B, 0xA9, 0x7D, 0x7F, 0x89, 0x25, 0xA8,
        0x49, 0xE9, 0x5B, 0xB8, 0xE8, 0xB4, 0xBF,
    ],
)]
#[case::literal_name_without_huffman("dnt", "1", &[0x00, 0x00, 0x23, b'd', b'n', b't', 0x01, b'1'])]
#[case::name_reference(
    ":authority",
    "localhost",
    &[0x00, 0x00, 0x50, 0x86, 0xA0, 0xE4, 0x1D, 0x13, 0x9D, 0x09],
)]
#[case::name_reference_without_huffman(
    ":status",
    "429",
    &[0x00, 0x00, 0x5F, 0x09, 0x03, b'4', b'2', b'9'],
)]
fn test_encode_field_section_success(
    #[case] key: &'static str,
    #[case] value: &'static str,
    #[case] expected: &[u8],
) {
    let headers = vec![(Bytes::from(key), Bytes::from(value))];

    let field_section = encode_field_section(&headers);
    let result = decode_field_section(&field_section, u64::MAX);

    assert_eq!(field_section.as_ref(), expected);
    assert!(matches!(result, Ok(decoded_headers) if decoded_headers == headers));
}

#[test]
fn test_encode_huffman_all_symbols_success() {
    let string: Vec<u8> = (0..=u8::MAX).collect();

    let data = encode_huffman(&string);
    let decoded = decode_huffman(&data);

    assert_eq!(decoded.as_deref(), Some(string.as_slice()));
}

#[rstest]
#[case(31, &[0x1F, 0x00])]
#[case(159, &[0x1F, 0x80, 0x01])]
#[case(4_611_686_018_427_387_903, &[0x1F, 0xE0, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x3F])]
fn test_write_integer_valid_encoding(#[case] value: u64, #[case] expected: &[u8]) {
    let mut buffer = BytesMut::new();

    write_integer(&mut buffer, value, 0x00, 5);
    let mut cursor = Cursor::new(buffer.as_ref());
    let decoded = read_integer(&mut cursor, 5);

    assert_eq!(buffer.as_ref(), expected);
    assert!(matches!(decoded, Ok(Some(decoded_value)) if decoded_value == value));
}

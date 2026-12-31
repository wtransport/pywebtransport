//! Protocol utilities.

use std::borrow::Cow;
use std::io::Cursor;
use std::net::Ipv6Addr;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::common::constants::{
    ERR_H3_CLOSED_CRITICAL_STREAM, ERR_H3_CONNECT_ERROR, ERR_H3_DATAGRAM_ERROR,
    ERR_H3_EXCESSIVE_LOAD, ERR_H3_FRAME_ERROR, ERR_H3_FRAME_UNEXPECTED,
    ERR_H3_GENERAL_PROTOCOL_ERROR, ERR_H3_ID_ERROR, ERR_H3_INTERNAL_ERROR, ERR_H3_MESSAGE_ERROR,
    ERR_H3_MISSING_SETTINGS, ERR_H3_REQUEST_CANCELLED, ERR_H3_REQUEST_INCOMPLETE,
    ERR_H3_REQUEST_REJECTED, ERR_H3_SETTINGS_ERROR, ERR_H3_STREAM_CREATION_ERROR,
    ERR_H3_VERSION_FALLBACK, ERR_QPACK_DECODER_STREAM_ERROR, ERR_QPACK_DECOMPRESSION_FAILED,
    ERR_QPACK_ENCODER_STREAM_ERROR, ERR_WT_ALPN_ERROR, ERR_WT_APPLICATION_ERROR_FIRST,
    ERR_WT_APPLICATION_ERROR_LAST, ERR_WT_BUFFERED_STREAM_REJECTED, ERR_WT_FLOW_CONTROL_ERROR,
    ERR_WT_REQUIREMENTS_NOT_MET, ERR_WT_SESSION_GONE, QUIC_STREAM_DIRECTION_MASK,
    QUIC_STREAM_INITIATOR_MASK,
};
use crate::common::types::{ApplicationErrorCode, H3ErrorCode, Headers, SessionId, StreamId};

const H3_ERROR_RESERVED_MODULO: u64 = 0x1F;
const H3_ERROR_RESERVED_OFFSET: u64 = 0x21;
const H3_FIELD_OVERHEAD_SIZE: u64 = 32;
const WT_ERROR_MAP_DIVISOR: u64 = 0x1E;

pub(super) fn application_error_code(error_code: H3ErrorCode) -> Option<ApplicationErrorCode> {
    if !(ERR_WT_APPLICATION_ERROR_FIRST..=ERR_WT_APPLICATION_ERROR_LAST).contains(&error_code) {
        return None;
    }

    if (error_code - H3_ERROR_RESERVED_OFFSET).is_multiple_of(H3_ERROR_RESERVED_MODULO) {
        return None;
    }

    let shifted = error_code - ERR_WT_APPLICATION_ERROR_FIRST;
    let result = shifted - (shifted / H3_ERROR_RESERVED_MODULO);

    u32::try_from(result).ok()
}

pub(super) fn combine_header<'a>(headers: &'a Headers, key: &[u8]) -> Option<Cow<'a, [u8]>> {
    let values: Vec<&[u8]> = headers
        .iter()
        .filter(|(header_key, _)| header_key == key)
        .map(|(_, header_value)| header_value.as_ref())
        .collect();

    match values.as_slice() {
        [] => None,
        [value] => Some(Cow::Borrowed(*value)),
        _ => Some(Cow::Owned(values.join(b", ".as_slice()))),
    }
}

pub(super) fn encode_wt_protocol_list(protocols: &[String]) -> Option<Bytes> {
    let mut buffer = BytesMut::new();
    for (index, protocol) in protocols.iter().enumerate() {
        if index > 0 {
            buffer.put_slice(b", ");
        }
        buffer.put_u8(b'"');
        for &byte in protocol.as_bytes() {
            if byte == b'\\' || byte == b'"' {
                buffer.put_u8(b'\\');
            }
            if (0x20..=0x7E).contains(&byte) {
                buffer.put_u8(byte);
            } else {
                return None;
            }
        }
        buffer.put_u8(b'"');
    }

    Some(buffer.freeze())
}

pub(super) fn field_size(key: &[u8], value: &[u8]) -> u64 {
    key.len() as u64 + value.len() as u64 + H3_FIELD_OVERHEAD_SIZE
}

pub(super) fn h3_error_code(error_code: ApplicationErrorCode) -> H3ErrorCode {
    let error_code = u64::from(error_code);
    let base = ERR_WT_APPLICATION_ERROR_FIRST;
    let divisor = WT_ERROR_MAP_DIVISOR;

    let shifted = base + error_code;
    let offset = error_code / divisor;

    shifted + offset
}

pub(super) fn is_connection_specific_header(key: &[u8], value: &[u8], is_request: bool) -> bool {
    if key == b"te" {
        return !(is_request && value.eq_ignore_ascii_case(b"trailers"));
    }

    matches!(
        key,
        b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade"
    )
}

pub(super) fn is_h3_no_error(error_code: H3ErrorCode) -> bool {
    !matches!(
        error_code,
        ERR_H3_CLOSED_CRITICAL_STREAM
            | ERR_H3_CONNECT_ERROR
            | ERR_H3_DATAGRAM_ERROR
            | ERR_H3_EXCESSIVE_LOAD
            | ERR_H3_FRAME_ERROR
            | ERR_H3_FRAME_UNEXPECTED
            | ERR_H3_GENERAL_PROTOCOL_ERROR
            | ERR_H3_ID_ERROR
            | ERR_H3_INTERNAL_ERROR
            | ERR_H3_MESSAGE_ERROR
            | ERR_H3_MISSING_SETTINGS
            | ERR_H3_REQUEST_CANCELLED
            | ERR_H3_REQUEST_INCOMPLETE
            | ERR_H3_REQUEST_REJECTED
            | ERR_H3_SETTINGS_ERROR
            | ERR_H3_STREAM_CREATION_ERROR
            | ERR_H3_VERSION_FALLBACK
            | ERR_QPACK_DECODER_STREAM_ERROR
            | ERR_QPACK_DECOMPRESSION_FAILED
            | ERR_QPACK_ENCODER_STREAM_ERROR
            | ERR_WT_ALPN_ERROR
            | ERR_WT_BUFFERED_STREAM_REJECTED
            | ERR_WT_FLOW_CONTROL_ERROR
            | ERR_WT_REQUIREMENTS_NOT_MET
            | ERR_WT_SESSION_GONE
    )
}

pub(super) fn is_peer_initiated_stream(stream_id: StreamId, is_client: bool) -> bool {
    let is_client_initiated = (stream_id & QUIC_STREAM_INITIATOR_MASK) == 0;

    is_client_initiated != is_client
}

pub(super) fn is_unidirectional_stream(stream_id: StreamId) -> bool {
    (stream_id & QUIC_STREAM_DIRECTION_MASK) != 0
}

pub(super) fn is_valid_authority(authority: &[u8]) -> bool {
    let host_port = match authority.iter().position(|&byte| byte == b'@') {
        None => authority,
        Some(index) => match authority.split_at(index) {
            (userinfo, [_, host_port @ ..]) if is_valid_uri_component(userinfo, b":") => host_port,
            _ => return false,
        },
    };

    parse_host_port(host_port).is_some()
}

pub(super) fn is_valid_header(key: &[u8], value: &[u8]) -> bool {
    let name = key.strip_prefix(b":").unwrap_or(key);

    is_valid_token(name)
        && !name.iter().any(u8::is_ascii_uppercase)
        && !matches!(value, [.., b'\t' | b' '] | [b'\t' | b' ', ..])
        && value
            .iter()
            .all(|&byte| matches!(byte, b'\t' | b' '..=b'~' | 0x80..=0xFF))
}

pub(super) fn is_valid_path(path: &[u8]) -> bool {
    path.starts_with(b"/") && is_valid_uri_component(path, b"/:?@")
}

pub(super) fn is_valid_scheme(scheme: &[u8]) -> bool {
    matches!(
        scheme,
        [first, rest @ ..] if first.is_ascii_alphabetic()
            && rest
                .iter()
                .all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'))
    )
}

pub(super) fn is_valid_session_id(session_id: SessionId) -> bool {
    (session_id & (QUIC_STREAM_DIRECTION_MASK | QUIC_STREAM_INITIATOR_MASK)) == 0
}

pub(super) fn is_valid_token(token: &[u8]) -> bool {
    !token.is_empty()
        && token.iter().all(|&byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

pub(super) fn parse_host_port(host_port: &[u8]) -> Option<(&[u8], Option<&[u8]>)> {
    let host_length = match host_port {
        [b'[', ..] => host_port.iter().position(|&byte| byte == b']')? + 1,
        _ => host_port
            .iter()
            .position(|&byte| byte == b':')
            .unwrap_or(host_port.len()),
    };
    let (host, port) = match host_port.split_at(host_length) {
        (host, []) => (host, None),
        (host, [b':', port @ ..]) => (host, Some(port)),
        _ => return None,
    };

    (is_valid_host(host) && port.is_none_or(|port| port.iter().all(u8::is_ascii_digit)))
        .then_some((host, port))
}

pub(super) fn parse_wt_protocol_list(header: &[u8]) -> Option<Vec<String>> {
    let mut cursor = Cursor::new(header);
    let mut protocols = Vec::new();

    let spaces_length = cursor
        .chunk()
        .iter()
        .take_while(|&&byte| byte == b' ')
        .count();
    cursor.advance(spaces_length);

    while cursor.has_remaining() {
        protocols.push(parse_string(&mut cursor)?);
        discard_parameters(&mut cursor)?;

        let whitespace_length = cursor
            .chunk()
            .iter()
            .take_while(|&&byte| matches!(byte, b'\t' | b' '))
            .count();
        cursor.advance(whitespace_length);
        if !cursor.has_remaining() {
            break;
        }
        if cursor.get_u8() != b',' {
            return None;
        }

        let whitespace_length = cursor
            .chunk()
            .iter()
            .take_while(|&&byte| matches!(byte, b'\t' | b' '))
            .count();
        cursor.advance(whitespace_length);
        if !cursor.has_remaining() {
            return None;
        }
    }

    (!protocols.is_empty()).then_some(protocols)
}

pub(super) fn parse_wt_protocol_string(header: &[u8]) -> Option<String> {
    let mut cursor = Cursor::new(header);

    let spaces_length = cursor
        .chunk()
        .iter()
        .take_while(|&&byte| byte == b' ')
        .count();
    cursor.advance(spaces_length);
    let protocol = parse_string(&mut cursor)?;
    discard_parameters(&mut cursor)?;
    let spaces_length = cursor
        .chunk()
        .iter()
        .take_while(|&&byte| byte == b' ')
        .count();
    cursor.advance(spaces_length);

    (!cursor.has_remaining()).then_some(protocol)
}

pub(super) fn read_varint(buffer: &mut Cursor<&[u8]>) -> Option<u64> {
    let length = 1 << (buffer.chunk().first()? >> 6);

    if buffer.remaining() < length {
        return None;
    }

    Some(match length {
        1 => u64::from(buffer.get_u8() & 0x3F),
        2 => u64::from(buffer.get_u16() & 0x3FFF),
        4 => u64::from(buffer.get_u32() & 0x3FFF_FFFF),
        _ => buffer.get_u64() & 0x3FFF_FFFF_FFFF_FFFF,
    })
}

pub(super) fn varint_length(value: u64) -> usize {
    if value <= 63 {
        1
    } else if value <= 16383 {
        2
    } else if value <= 1_073_741_823 {
        4
    } else {
        8
    }
}

pub(super) fn write_varint(buffer: &mut BytesMut, value: u64) {
    match varint_length(value) {
        1 => buffer.put_slice(&value.to_be_bytes()[7..]),
        2 => buffer.put_slice(&(value | 0x4000).to_be_bytes()[6..]),
        4 => buffer.put_slice(&(value | 0x8000_0000).to_be_bytes()[4..]),
        _ => buffer.put_slice(&(value | 0xC000_0000_0000_0000).to_be_bytes()),
    }
}

fn discard_byte_sequence(cursor: &mut Cursor<&[u8]>) -> Option<()> {
    cursor.advance(1);

    let content_length = cursor.chunk().iter().position(|&byte| byte == b':')?;
    let content = cursor.chunk().get(..content_length).unwrap_or_default();
    let data_length = content
        .iter()
        .rposition(|&byte| byte != b'=')
        .map_or(0, |index| index + 1);
    let padding_length = content_length - data_length;

    let is_valid = content
        .get(..data_length)
        .unwrap_or_default()
        .iter()
        .all(|&byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
        && padding_length <= 2
        && data_length % 4 != 1
        && (padding_length == 0 || content_length % 4 == 0);
    if !is_valid {
        return None;
    }
    cursor.advance(content_length + 1);

    Some(())
}

fn discard_display_string(cursor: &mut Cursor<&[u8]>) -> Option<()> {
    cursor.advance(1);
    if cursor.chunk().first() != Some(&b'"') {
        return None;
    }
    cursor.advance(1);

    let mut value = Vec::new();

    loop {
        if !cursor.has_remaining() {
            return None;
        }
        match cursor.get_u8() {
            b'"' => break,
            b'%' => {
                let mut octet = 0;
                for _ in 0..2 {
                    if !cursor.has_remaining() {
                        return None;
                    }
                    let digit = match cursor.get_u8() {
                        byte @ b'0'..=b'9' => byte - b'0',
                        byte @ b'a'..=b'f' => byte - b'a' + 10,
                        _ => return None,
                    };
                    octet = octet * 16 + digit;
                }
                value.push(octet);
            }
            byte @ 0x20..=0x7E => value.push(byte),
            _ => return None,
        }
    }

    str::from_utf8(&value).is_ok().then_some(())
}

fn discard_number(cursor: &mut Cursor<&[u8]>) -> Option<bool> {
    if cursor.chunk().first() == Some(&b'-') {
        cursor.advance(1);
    }

    let integer_length = cursor
        .chunk()
        .iter()
        .take_while(|&&byte| byte.is_ascii_digit())
        .count();
    if integer_length == 0 {
        return None;
    }
    cursor.advance(integer_length);

    if cursor.chunk().first() != Some(&b'.') {
        return (integer_length <= 15).then_some(false);
    }
    cursor.advance(1);

    let fraction_length = cursor
        .chunk()
        .iter()
        .take_while(|&&byte| byte.is_ascii_digit())
        .count();
    cursor.advance(fraction_length);

    (integer_length <= 12 && (1..=3).contains(&fraction_length)).then_some(true)
}

fn discard_parameters(cursor: &mut Cursor<&[u8]>) -> Option<()> {
    while cursor.chunk().first() == Some(&b';') {
        cursor.advance(1);
        let spaces_length = cursor
            .chunk()
            .iter()
            .take_while(|&&byte| byte == b' ')
            .count();
        cursor.advance(spaces_length);

        if !cursor
            .chunk()
            .first()
            .is_some_and(|&byte| byte.is_ascii_lowercase() || byte == b'*')
        {
            return None;
        }
        let key_length = cursor
            .chunk()
            .iter()
            .take_while(
                |&&byte| matches!(byte, b'*' | b'-' | b'.' | b'0'..=b'9' | b'_' | b'a'..=b'z'),
            )
            .count();
        cursor.advance(key_length);

        if cursor.chunk().first() != Some(&b'=') {
            continue;
        }
        cursor.advance(1);

        match cursor.chunk().first().copied()? {
            b'"' => {
                parse_string(cursor)?;
            }
            b'%' => {
                discard_display_string(cursor)?;
            }
            b'*' | b'A'..=b'Z' | b'a'..=b'z' => {
                let token_length = cursor
                    .chunk()
                    .iter()
                    .take_while(|&&byte| {
                        byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~:/".contains(&byte)
                    })
                    .count();
                cursor.advance(token_length);
            }
            b'-' | b'0'..=b'9' => {
                discard_number(cursor)?;
            }
            b':' => {
                discard_byte_sequence(cursor)?;
            }
            b'?' => {
                cursor.advance(1);
                if !matches!(cursor.chunk().first(), Some(b'0' | b'1')) {
                    return None;
                }
                cursor.advance(1);
            }
            b'@' => {
                cursor.advance(1);
                let is_decimal = discard_number(cursor)?;
                if is_decimal {
                    return None;
                }
            }
            _ => return None,
        }
    }

    Some(())
}

fn is_valid_host(host: &[u8]) -> bool {
    match host {
        [b'[', b'V' | b'v', rest @ .., b']'] => {
            let version_length = rest
                .iter()
                .take_while(|byte| byte.is_ascii_hexdigit())
                .count();

            matches!(
                rest.split_at(version_length),
                ([_, ..], [b'.', address @ ..])
                    if !address.is_empty()
                        && !address.contains(&b'%')
                        && is_valid_uri_component(address, b":")
            )
        }
        [b'[', address @ .., b']'] => {
            str::from_utf8(address).is_ok_and(|address| address.parse::<Ipv6Addr>().is_ok())
        }
        _ => is_valid_uri_component(host, b""),
    }
}

fn is_valid_uri_component(component: &[u8], delimiters: &[u8]) -> bool {
    let mut bytes = component.iter();

    while let Some(&byte) = bytes.next() {
        let is_valid = match byte {
            b'%' => {
                bytes.next().is_some_and(u8::is_ascii_hexdigit)
                    && bytes.next().is_some_and(u8::is_ascii_hexdigit)
            }
            _ => {
                byte.is_ascii_alphanumeric()
                    || matches!(
                        byte,
                        b'!' | b'$'
                            | b'&'
                            | b'\''
                            | b'('
                            | b')'
                            | b'*'
                            | b'+'
                            | b','
                            | b'-'
                            | b'.'
                            | b';'
                            | b'='
                            | b'_'
                            | b'~'
                    )
                    || delimiters.contains(&byte)
            }
        };

        if !is_valid {
            return false;
        }
    }

    true
}

fn parse_string(cursor: &mut Cursor<&[u8]>) -> Option<String> {
    if cursor.chunk().first() != Some(&b'"') {
        return None;
    }
    cursor.advance(1);

    let mut value = String::new();

    while cursor.has_remaining() {
        match cursor.get_u8() {
            b'"' => return Some(value),
            b'\\' if cursor.has_remaining() => match cursor.get_u8() {
                byte @ (b'"' | b'\\') => value.push(char::from(byte)),
                _ => return None,
            },
            byte @ 0x20..=0x7E => value.push(char::from(byte)),
            _ => return None,
        }
    }

    None
}

#[cfg(test)]
mod tests;

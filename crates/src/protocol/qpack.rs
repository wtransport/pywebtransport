//! QPACK codec.

use std::io::Cursor;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::common::types::Headers;
use crate::protocol::utilities;

const QPACK_HUFFMAN_DECODE_TABLE: [(u32, u64, &[u8]); 21] = [
    (5, 0x0, b"012aceiost"),
    (6, 0x14, b" %-./3456789=A_bdfghlmnpru"),
    (7, 0x5C, b":BCDEFGHIJKLMNOPQRSTUVWYjkqvwxyz"),
    (8, 0xF8, b"&*,;XZ"),
    (10, 0x3F8, b"!\"()?"),
    (11, 0x7FA, b"'+|"),
    (12, 0xFFA, b"#>"),
    (13, 0x1FF8, b"\0$@[]~"),
    (14, 0x3FFC, b"^}"),
    (15, 0x7FFC, b"<`{"),
    (19, 0x7_FFF0, b"\\\xC3\xD0"),
    (20, 0xF_FFE6, b"\x80\x82\x83\xA2\xB8\xC2\xE0\xE2"),
    (21, 0x1F_FFDC, b"\x99\xA1\xA7\xAC\xB0\xB1\xB3\xD1\xD8\xD9\xE3\xE5\xE6"),
    (22, 0x3F_FFD2, b"\x81\x84\x85\x86\x88\x92\x9A\x9C\xA0\xA3\xA4\xA9\xAA\xAD\xB2\xB5\xB9\xBA\xBB\xBD\xBE\xC4\xC6\xE4\xE8\xE9"),
    (23, 0x7F_FFD8, b"\x01\x87\x89\x8A\x8B\x8C\x8D\x8F\x93\x95\x96\x97\x98\x9B\x9D\x9E\xA5\xA6\xA8\xAE\xAF\xB4\xB6\xB7\xBC\xBF\xC5\xE7\xEF"),
    (24, 0xFF_FFEA, b"\t\x8E\x90\x91\x94\x9F\xAB\xCE\xD7\xE1\xEC\xED"),
    (25, 0x1FF_FFEC, b"\xC7\xCF\xEA\xEB"),
    (26, 0x3FF_FFE0, b"\xC0\xC1\xC8\xC9\xCA\xCD\xD2\xD5\xDA\xDB\xEE\xF0\xF2\xF3\xFF"),
    (27, 0x7FF_FFDE, b"\xCB\xCC\xD3\xD4\xD6\xDD\xDE\xDF\xF1\xF4\xF5\xF6\xF7\xF8\xFA\xFB\xFC\xFD\xFE"),
    (28, 0xFFF_FFE2, b"\x02\x03\x04\x05\x06\x07\x08\x0B\x0C\x0E\x0F\x10\x11\x12\x13\x14\x15\x17\x18\x19\x1A\x1B\x1C\x1D\x1E\x1F\x7F\xDC\xF9"),
    (30, 0x3FFF_FFFC, b"\n\r\x16"),
];
const QPACK_HUFFMAN_ENCODE_TABLE: [(u32, u64); 256] = {
    let mut table = [(0, 0); 256];
    let mut rows = QPACK_HUFFMAN_DECODE_TABLE.as_slice();

    while let [(code_bits, first_code, symbols), remaining_rows @ ..] = rows {
        let mut code = *first_code;
        let mut symbols = *symbols;

        while let [symbol, remaining_symbols @ ..] = symbols {
            if let (_, [entry, ..]) = table.split_at_mut(*symbol as usize) {
                *entry = (*code_bits, code);
            }
            code += 1;
            symbols = remaining_symbols;
        }

        rows = remaining_rows;
    }

    table
};
const QPACK_STATIC_TABLE: [(&[u8], &[u8]); 99] = [
    (b":authority", b""),
    (b":path", b"/"),
    (b"age", b"0"),
    (b"content-disposition", b""),
    (b"content-length", b"0"),
    (b"cookie", b""),
    (b"date", b""),
    (b"etag", b""),
    (b"if-modified-since", b""),
    (b"if-none-match", b""),
    (b"last-modified", b""),
    (b"link", b""),
    (b"location", b""),
    (b"referer", b""),
    (b"set-cookie", b""),
    (b":method", b"CONNECT"),
    (b":method", b"DELETE"),
    (b":method", b"GET"),
    (b":method", b"HEAD"),
    (b":method", b"OPTIONS"),
    (b":method", b"POST"),
    (b":method", b"PUT"),
    (b":scheme", b"http"),
    (b":scheme", b"https"),
    (b":status", b"103"),
    (b":status", b"200"),
    (b":status", b"304"),
    (b":status", b"404"),
    (b":status", b"503"),
    (b"accept", b"*/*"),
    (b"accept", b"application/dns-message"),
    (b"accept-encoding", b"gzip, deflate, br"),
    (b"accept-ranges", b"bytes"),
    (b"access-control-allow-headers", b"cache-control"),
    (b"access-control-allow-headers", b"content-type"),
    (b"access-control-allow-origin", b"*"),
    (b"cache-control", b"max-age=0"),
    (b"cache-control", b"max-age=2592000"),
    (b"cache-control", b"max-age=604800"),
    (b"cache-control", b"no-cache"),
    (b"cache-control", b"no-store"),
    (b"cache-control", b"public, max-age=31536000"),
    (b"content-encoding", b"br"),
    (b"content-encoding", b"gzip"),
    (b"content-type", b"application/dns-message"),
    (b"content-type", b"application/javascript"),
    (b"content-type", b"application/json"),
    (b"content-type", b"application/x-www-form-urlencoded"),
    (b"content-type", b"image/gif"),
    (b"content-type", b"image/jpeg"),
    (b"content-type", b"image/png"),
    (b"content-type", b"text/css"),
    (b"content-type", b"text/html; charset=utf-8"),
    (b"content-type", b"text/plain"),
    (b"content-type", b"text/plain;charset=utf-8"),
    (b"range", b"bytes=0-"),
    (b"strict-transport-security", b"max-age=31536000"),
    (
        b"strict-transport-security",
        b"max-age=31536000; includesubdomains",
    ),
    (
        b"strict-transport-security",
        b"max-age=31536000; includesubdomains; preload",
    ),
    (b"vary", b"accept-encoding"),
    (b"vary", b"origin"),
    (b"x-content-type-options", b"nosniff"),
    (b"x-xss-protection", b"1; mode=block"),
    (b":status", b"100"),
    (b":status", b"204"),
    (b":status", b"206"),
    (b":status", b"302"),
    (b":status", b"400"),
    (b":status", b"403"),
    (b":status", b"421"),
    (b":status", b"425"),
    (b":status", b"500"),
    (b"accept-language", b""),
    (b"access-control-allow-credentials", b"FALSE"),
    (b"access-control-allow-credentials", b"TRUE"),
    (b"access-control-allow-headers", b"*"),
    (b"access-control-allow-methods", b"get"),
    (b"access-control-allow-methods", b"get, post, options"),
    (b"access-control-allow-methods", b"options"),
    (b"access-control-expose-headers", b"content-length"),
    (b"access-control-request-headers", b"content-type"),
    (b"access-control-request-method", b"get"),
    (b"access-control-request-method", b"post"),
    (b"alt-svc", b"clear"),
    (b"authorization", b""),
    (
        b"content-security-policy",
        b"script-src 'none'; object-src 'none'; base-uri 'none'",
    ),
    (b"early-data", b"1"),
    (b"expect-ct", b""),
    (b"forwarded", b""),
    (b"if-range", b""),
    (b"origin", b""),
    (b"purpose", b"prefetch"),
    (b"server", b""),
    (b"timing-allow-origin", b"*"),
    (b"upgrade-insecure-requests", b"1"),
    (b"user-agent", b""),
    (b"x-forwarded-for", b""),
    (b"x-frame-options", b"deny"),
    (b"x-frame-options", b"sameorigin"),
];

#[derive(Debug)]
pub(super) enum QpackError {
    FieldSectionTooLarge,
    IntegerTooLarge,
    Invalid,
}

pub(super) fn decode_field_section(
    data: &[u8],
    max_field_section_size: u64,
) -> Result<Headers, QpackError> {
    if !matches!(data, [0x00, 0x00..=0x7F, ..]) {
        return Err(QpackError::Invalid);
    }

    let mut cursor = Cursor::new(data);
    let mut field_section_size = 0;
    let mut headers = Headers::new();

    cursor.advance(1);
    read_integer(&mut cursor, 7)?.ok_or(QpackError::Invalid)?;

    while let Some(&byte) = cursor.chunk().first() {
        let (key, value) = match byte {
            0x20..=0x3F => (read_string(&mut cursor, 4)?, read_string(&mut cursor, 8)?),
            0x50..=0x5F | 0x70..=0x7F => {
                let index = read_integer(&mut cursor, 4)?.ok_or(QpackError::Invalid)?;
                let &(key, _) = QPACK_STATIC_TABLE
                    .get(usize::try_from(index).unwrap_or(usize::MAX))
                    .ok_or(QpackError::Invalid)?;

                (Bytes::from_static(key), read_string(&mut cursor, 8)?)
            }
            0xC0..=0xFF => {
                let index = read_integer(&mut cursor, 6)?.ok_or(QpackError::Invalid)?;
                let &(key, value) = QPACK_STATIC_TABLE
                    .get(usize::try_from(index).unwrap_or(usize::MAX))
                    .ok_or(QpackError::Invalid)?;

                (Bytes::from_static(key), Bytes::from_static(value))
            }
            _ => return Err(QpackError::Invalid),
        };

        field_section_size += utilities::field_size(&key, &value);
        if field_section_size > max_field_section_size {
            return Err(QpackError::FieldSectionTooLarge);
        }

        headers.push((key, value));
    }

    Ok(headers)
}

pub(super) fn discard_decoder_instructions(buffer: &mut BytesMut) -> Result<(), QpackError> {
    while let Some(&byte) = buffer.first() {
        if !matches!(byte, 0x40..=0x7F) {
            return Err(QpackError::Invalid);
        }

        let mut cursor = Cursor::new(&buffer[..]);
        if read_integer(&mut cursor, 6)?.is_none() {
            break;
        }

        let instruction_length = buffer.len() - cursor.remaining();
        buffer.advance(instruction_length);
    }

    Ok(())
}

pub(super) fn discard_encoder_instructions(buffer: &mut BytesMut) -> Result<(), QpackError> {
    if buffer.iter().any(|&byte| byte != 0x20) {
        return Err(QpackError::Invalid);
    }

    buffer.clear();

    Ok(())
}

pub(super) fn encode_field_section(headers: &Headers) -> Bytes {
    let mut buffer = BytesMut::from(&[0x00, 0x00][..]);

    for (key, value) in headers {
        let mut entries = QPACK_STATIC_TABLE
            .iter()
            .zip(0..)
            .filter(|((static_key, _), _)| key == static_key)
            .peekable();
        let name_index = entries.peek().map(|&(_, index)| index);
        let entry_index = entries
            .find(|((_, static_value), _)| value == static_value)
            .map(|(_, index)| index);

        if let Some(index) = entry_index {
            write_integer(&mut buffer, index, 0xC0, 6);
        } else if let Some(index) = name_index {
            write_integer(&mut buffer, index, 0x50, 4);
            write_string(&mut buffer, value, 0x00, 8);
        } else {
            write_string(&mut buffer, key, 0x20, 4);
            write_string(&mut buffer, value, 0x00, 8);
        }
    }

    buffer.freeze()
}

fn decode_huffman(data: &[u8]) -> Option<Bytes> {
    let mut string = BytesMut::with_capacity(data.len());
    let mut bytes = data.iter();
    let mut bit_buffer = 0;
    let mut buffered_bits = 0;

    loop {
        while buffered_bits + 8 < u64::BITS
            && let Some(&byte) = bytes.next()
        {
            buffered_bits += 8;
            bit_buffer |= u64::from(byte) << (u64::BITS - buffered_bits);
        }

        let padded_buffer = bit_buffer | (u64::MAX >> buffered_bits);
        let mut rows = QPACK_HUFFMAN_DECODE_TABLE.iter();
        let code = rows.find_map(|&(code_bits, first_code, symbols)| {
            let offset = (padded_buffer >> (u64::BITS - code_bits)) - first_code;
            let &symbol = symbols.get(usize::try_from(offset).unwrap_or(usize::MAX))?;

            Some((code_bits, symbol))
        });

        match code {
            None if buffered_bits < 8 => return Some(string.freeze()),
            Some((code_bits, symbol)) if code_bits <= buffered_bits => {
                string.put_u8(symbol);
                bit_buffer <<= code_bits;
                buffered_bits -= code_bits;
            }
            _ => return None,
        }
    }
}

fn encode_huffman(string: &[u8]) -> BytesMut {
    let mut data = BytesMut::with_capacity(string.len());
    let mut bit_buffer = 0;
    let mut buffered_bits = 0;

    let codes = string
        .iter()
        .filter_map(|&symbol| QPACK_HUFFMAN_ENCODE_TABLE.get(usize::from(symbol)));

    for &(code_bits, code) in codes {
        bit_buffer = (bit_buffer << code_bits) | code;
        buffered_bits += code_bits;

        if buffered_bits >= u32::BITS {
            buffered_bits -= u32::BITS;
            data.put_uint(bit_buffer >> buffered_bits, size_of::<u32>());
        }
    }

    let padding_bits = buffered_bits.next_multiple_of(8) - buffered_bits;
    data.put_uint(
        (bit_buffer << padding_bits) | ((1 << padding_bits) - 1),
        buffered_bits.div_ceil(8) as usize,
    );

    data
}

fn read_integer(cursor: &mut Cursor<&[u8]>, prefix_bits: u32) -> Result<Option<u64>, QpackError> {
    let mask = (1 << prefix_bits) - 1;
    let Ok(byte) = cursor.try_get_u8() else {
        return Ok(None);
    };
    let mut value = u64::from(byte) & mask;

    if value < mask {
        return Ok(Some(value));
    }

    for shift in (0..62).step_by(7) {
        let Ok(byte) = cursor.try_get_u8() else {
            return Ok(None);
        };

        value += u64::from(byte & 0x7F) << shift;
        if byte < 0x80 {
            return Ok(Some(value));
        }
    }

    Err(QpackError::IntegerTooLarge)
}

fn read_string(cursor: &mut Cursor<&[u8]>, prefix_bits: u32) -> Result<Bytes, QpackError> {
    let is_huffman = cursor
        .chunk()
        .first()
        .is_some_and(|byte| byte & (1 << (prefix_bits - 1)) != 0);
    let length = read_integer(cursor, prefix_bits - 1)?.ok_or(QpackError::Invalid)?;
    let length = usize::try_from(length).unwrap_or(usize::MAX);
    let data = cursor.chunk().get(..length).ok_or(QpackError::Invalid)?;

    let string = if is_huffman {
        decode_huffman(data).ok_or(QpackError::Invalid)?
    } else {
        Bytes::copy_from_slice(data)
    };
    cursor.advance(length);

    Ok(string)
}

fn write_integer(buffer: &mut BytesMut, value: u64, pattern: u64, prefix_bits: u32) {
    let mask = (1 << prefix_bits) - 1;

    if value < mask {
        buffer.put_uint(pattern | value, 1);
        return;
    }

    buffer.put_uint(pattern | mask, 1);

    let mut remaining = value - mask;
    while remaining >= 0x80 {
        buffer.put_uint(remaining | 0x80, 1);
        remaining >>= 7;
    }
    buffer.put_uint(remaining, 1);
}

fn write_string(buffer: &mut BytesMut, string: &[u8], pattern: u64, prefix_bits: u32) {
    let encoded = encode_huffman(string);
    let length_bits = prefix_bits - 1;

    if encoded.len() < string.len() {
        write_integer(
            buffer,
            encoded.len() as u64,
            pattern | (1 << length_bits),
            length_bits,
        );
        buffer.put(encoded);
    } else {
        write_integer(buffer, string.len() as u64, pattern, length_bits);
        buffer.put_slice(string);
    }
}

#[cfg(test)]
mod tests;

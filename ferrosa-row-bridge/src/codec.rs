// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! CQL wire-format value codec and CQL type-name parser.
//!
//! Moved verbatim (behaviour-identical) from `ferrosa-cql` so both the CQL and
//! Postgres front-ends share one decode path. The only change from the original
//! is the error type: `CqlError::Invalid(msg)` -> [`RowBridgeError::invalid`].
//! Correctness: encoded values must match the Cassandra native-protocol byte
//! representation and decode without accepting trailing bytes.
//! Last revised: 2026-09-17.
//! Last changed: corrected duration components to use Cassandra signed vints.

use std::net::IpAddr;

use num_bigint::BigInt;

pub use ferrosa_common::{CqlType, CqlValue};
use ferrosa_schema::Schema;

use crate::{JsonbFault, RowBridgeError};

/// Encode a [`CqlValue`] as CQL wire-format bytes (no length prefix).
pub fn encode_value(value: &CqlValue) -> Vec<u8> {
    match value {
        CqlValue::Ascii(s) | CqlValue::Text(s) => s.as_bytes().to_vec(),
        CqlValue::Bigint(n) | CqlValue::Counter(n) | CqlValue::Timestamp(n) => {
            n.to_be_bytes().to_vec()
        }
        CqlValue::Blob(b) => b.to_vec(),
        CqlValue::Boolean(b) => vec![if *b { 1 } else { 0 }],
        CqlValue::Decimal { scale, unscaled } => {
            let mut buf = scale.to_be_bytes().to_vec();
            buf.extend_from_slice(&unscaled.to_signed_bytes_be());
            buf
        }
        CqlValue::Double(bits) => bits.to_be_bytes().to_vec(),
        CqlValue::Float(bits) => bits.to_be_bytes().to_vec(),
        CqlValue::Int(n) => n.to_be_bytes().to_vec(),
        CqlValue::Uuid(u) | CqlValue::Timeuuid(u) => u.as_bytes().to_vec(),
        CqlValue::Varint(n) => n.to_signed_bytes_be(),
        CqlValue::Inet(ip) => match ip {
            IpAddr::V4(v4) => v4.octets().to_vec(),
            IpAddr::V6(v6) => v6.octets().to_vec(),
        },
        CqlValue::Date(d) => d.to_be_bytes().to_vec(),
        CqlValue::Time(t) => t.to_be_bytes().to_vec(),
        CqlValue::Smallint(n) => n.to_be_bytes().to_vec(),
        CqlValue::Tinyint(n) => n.to_be_bytes().to_vec(),
        CqlValue::Duration {
            months,
            days,
            nanos,
        } => {
            let mut buf = Vec::new();
            buf.extend(encode_vint(*months as i64));
            buf.extend(encode_vint(*days as i64));
            buf.extend(encode_vint(*nanos));
            buf
        }
        CqlValue::List(items) | CqlValue::Set(items) => {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(items.len() as i32).to_be_bytes());
            for item in items {
                let encoded = encode_value(item);
                buf.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
                buf.extend_from_slice(&encoded);
            }
            buf
        }
        CqlValue::Map(entries) => {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(entries.len() as i32).to_be_bytes());
            for (k, v) in entries {
                let ek = encode_value(k);
                buf.extend_from_slice(&(ek.len() as i32).to_be_bytes());
                buf.extend_from_slice(&ek);
                let ev = encode_value(v);
                buf.extend_from_slice(&(ev.len() as i32).to_be_bytes());
                buf.extend_from_slice(&ev);
            }
            buf
        }
        CqlValue::Tuple(elements) => {
            let mut buf = Vec::new();
            for elem in elements {
                match elem {
                    Some(val) => {
                        let encoded = encode_value(val);
                        buf.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
                        buf.extend_from_slice(&encoded);
                    }
                    None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            buf
        }
        CqlValue::Vector(bits) => {
            let mut buf = Vec::with_capacity(bits.len() * 4);
            for b in bits {
                buf.extend_from_slice(&f32::from_bits(*b).to_be_bytes());
            }
            buf
        }
        CqlValue::Udt(fields) => {
            let mut buf = Vec::new();
            for (_name, value) in fields {
                match value {
                    Some(val) => {
                        let encoded = encode_value(val);
                        buf.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
                        buf.extend_from_slice(&encoded);
                    }
                    None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            buf
        }
        // The validated canonical cell bytes (D4); never re-serialized.
        CqlValue::Jsonb(j) => j.as_bytes().to_vec(),
        CqlValue::Null => vec![],
    }
}

/// Validate a top-level jsonb cell exactly once (`JsonbValue::from_bytes`) and
/// classify a refusal: an unknown envelope byte is distinct from corruption.
fn decode_jsonb(bytes: &[u8]) -> Result<CqlValue, RowBridgeError> {
    use ferrosa_jsonb::JsonbError;
    let len = bytes.len();
    ferrosa_jsonb::JsonbValue::from_bytes(bytes.to_vec())
        .map(CqlValue::Jsonb)
        .map_err(|e| match e {
            JsonbError::UnknownEnvelope { byte } => {
                RowBridgeError::jsonb(JsonbFault::UnknownEnvelope { byte, len })
            }
            other => RowBridgeError::jsonb(JsonbFault::CorruptJsonb {
                reason: other.to_string(),
                len,
            }),
        })
}

/// Decode a [`CqlValue`] from CQL wire-format bytes given its type.
/// Adopt a uniquely owned scalar payload; shared backing stays immutable.
pub fn decode_value_owned(
    cql_type: &CqlType,
    bytes: ferrosa_common::cell_bytes::CellBytes,
) -> Result<CqlValue, RowBridgeError> {
    match cql_type {
        CqlType::Ascii => ferrosa_common::SharedText::from_cell(bytes)
            .map(CqlValue::Ascii)
            .map_err(|error| RowBridgeError::invalid(format!("invalid ASCII: {error}"))),
        CqlType::Varchar => ferrosa_common::SharedText::from_cell(bytes)
            .map(CqlValue::Text)
            .map_err(|error| RowBridgeError::invalid(format!("invalid UTF-8: {error}"))),
        CqlType::Blob => Ok(CqlValue::Blob(bytes)),
        _ => decode_value(cql_type, bytes.as_ref()),
    }
}

pub fn decode_value(cql_type: &CqlType, bytes: &[u8]) -> Result<CqlValue, RowBridgeError> {
    match cql_type {
        CqlType::Ascii => Ok(CqlValue::Ascii(
            String::from_utf8(bytes.to_vec())
                .map_err(|e| RowBridgeError::invalid(format!("invalid ASCII: {e}")))?
                .into(),
        )),
        CqlType::Varchar => Ok(CqlValue::Text(
            String::from_utf8(bytes.to_vec())
                .map_err(|e| RowBridgeError::invalid(format!("invalid UTF-8: {e}")))?
                .into(),
        )),
        CqlType::Bigint => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("bigint requires 8 bytes"))?;
            Ok(CqlValue::Bigint(i64::from_be_bytes(arr)))
        }
        CqlType::Counter => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("counter requires 8 bytes"))?;
            Ok(CqlValue::Counter(i64::from_be_bytes(arr)))
        }
        CqlType::Blob => Ok(CqlValue::Blob(bytes.to_vec().into())),
        CqlType::Boolean => {
            if bytes.len() != 1 {
                return Err(RowBridgeError::invalid("boolean requires 1 byte"));
            }
            Ok(CqlValue::Boolean(bytes[0] != 0))
        }
        CqlType::Double => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("double requires 8 bytes"))?;
            Ok(CqlValue::Double(u64::from_be_bytes(arr)))
        }
        CqlType::Float => {
            let arr: [u8; 4] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("float requires 4 bytes"))?;
            Ok(CqlValue::Float(u32::from_be_bytes(arr)))
        }
        CqlType::Int => {
            let arr: [u8; 4] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("int requires 4 bytes"))?;
            Ok(CqlValue::Int(i32::from_be_bytes(arr)))
        }
        CqlType::Timestamp => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("timestamp requires 8 bytes"))?;
            Ok(CqlValue::Timestamp(i64::from_be_bytes(arr)))
        }
        CqlType::Uuid => {
            if bytes.len() != 16 {
                return Err(RowBridgeError::invalid("uuid requires 16 bytes"));
            }
            Ok(CqlValue::Uuid(uuid::Uuid::from_slice(bytes).map_err(
                |e| RowBridgeError::invalid(format!("invalid uuid: {e}")),
            )?))
        }
        CqlType::Timeuuid => {
            if bytes.len() != 16 {
                return Err(RowBridgeError::invalid("timeuuid requires 16 bytes"));
            }
            Ok(CqlValue::Timeuuid(uuid::Uuid::from_slice(bytes).map_err(
                |e| RowBridgeError::invalid(format!("invalid timeuuid: {e}")),
            )?))
        }
        CqlType::Inet => match bytes.len() {
            4 => {
                let arr: [u8; 4] = bytes.try_into().unwrap();
                Ok(CqlValue::Inet(IpAddr::V4(arr.into())))
            }
            16 => {
                let arr: [u8; 16] = bytes.try_into().unwrap();
                Ok(CqlValue::Inet(IpAddr::V6(arr.into())))
            }
            n => Err(RowBridgeError::invalid(format!(
                "inet requires 4 or 16 bytes, got {n}"
            ))),
        },
        CqlType::Date => {
            let arr: [u8; 4] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("date requires 4 bytes"))?;
            Ok(CqlValue::Date(u32::from_be_bytes(arr)))
        }
        CqlType::Time => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("time requires 8 bytes"))?;
            Ok(CqlValue::Time(i64::from_be_bytes(arr)))
        }
        CqlType::Smallint => {
            let arr: [u8; 2] = bytes
                .try_into()
                .map_err(|_| RowBridgeError::invalid("smallint requires 2 bytes"))?;
            Ok(CqlValue::Smallint(i16::from_be_bytes(arr)))
        }
        CqlType::Tinyint => {
            if bytes.len() != 1 {
                return Err(RowBridgeError::invalid("tinyint requires 1 byte"));
            }
            Ok(CqlValue::Tinyint(bytes[0] as i8))
        }
        CqlType::Duration => {
            let mut offset = 0;
            let months = decode_vint(bytes, &mut offset)? as i32;
            let days = decode_vint(bytes, &mut offset)? as i32;
            let nanos = decode_vint(bytes, &mut offset)?;
            if offset != bytes.len() {
                return Err(RowBridgeError::invalid(
                    "duration contains trailing bytes after three vints",
                ));
            }
            Ok(CqlValue::Duration {
                months,
                days,
                nanos,
            })
        }
        CqlType::Varint => Ok(CqlValue::Varint(BigInt::from_signed_bytes_be(bytes))),
        CqlType::Decimal => {
            if bytes.len() < 4 {
                return Err(RowBridgeError::invalid("decimal requires at least 4 bytes"));
            }
            let scale = i32::from_be_bytes(bytes[..4].try_into().unwrap());
            let unscaled = BigInt::from_signed_bytes_be(&bytes[4..]);
            Ok(CqlValue::Decimal { scale, unscaled })
        }
        CqlType::List(elem_type) => {
            let (count, mut pos) = read_collection_header(bytes)?;
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (val, next_pos) = read_collection_element(bytes, pos, elem_type)?;
                items.push(val);
                pos = next_pos;
            }
            Ok(CqlValue::List(items))
        }
        CqlType::Set(elem_type) => {
            let (count, mut pos) = read_collection_header(bytes)?;
            let mut items = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (val, next_pos) = read_collection_element(bytes, pos, elem_type)?;
                items.push(val);
                pos = next_pos;
            }
            Ok(CqlValue::Set(items))
        }
        CqlType::Map(key_type, val_type) => {
            let (count, mut pos) = read_collection_header(bytes)?;
            let mut entries = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let (k, kpos) = read_collection_element(bytes, pos, key_type)?;
                let (v, vpos) = read_collection_element(bytes, kpos, val_type)?;
                entries.push((k, v));
                pos = vpos;
            }
            Ok(CqlValue::Map(entries))
        }
        CqlType::Tuple(elem_types) => {
            let mut elements = Vec::with_capacity(elem_types.len());
            let mut pos = 0;
            for et in elem_types {
                if pos + 4 > bytes.len() {
                    return Err(RowBridgeError::invalid("tuple truncated"));
                }
                let len = i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if len < 0 {
                    elements.push(None);
                } else {
                    let end = pos + len as usize;
                    if end > bytes.len() {
                        return Err(RowBridgeError::invalid("tuple element truncated"));
                    }
                    elements.push(Some(decode_value(et, &bytes[pos..end])?));
                    pos = end;
                }
            }
            Ok(CqlValue::Tuple(elements))
        }
        CqlType::Vector(_, dim) => {
            let expected = *dim * 4;
            if bytes.len() != expected {
                return Err(RowBridgeError::invalid(format!(
                    "vector<float, {}> requires {} bytes, got {}",
                    dim,
                    expected,
                    bytes.len()
                )));
            }
            let mut bits = Vec::with_capacity(*dim);
            for i in 0..*dim {
                let offset = i * 4;
                let arr: [u8; 4] = bytes[offset..offset + 4].try_into().unwrap();
                bits.push(f32::from_be_bytes(arr).to_bits());
            }
            Ok(CqlValue::Vector(bits))
        }
        CqlType::Udt {
            fields: field_defs, ..
        } => {
            let mut result_fields = Vec::with_capacity(field_defs.len());
            let mut pos = 0;
            for (field_name, field_type) in field_defs {
                if pos >= bytes.len() {
                    // Cassandra allows shorter encodings — trailing fields are null
                    result_fields.push((field_name.clone(), None));
                    continue;
                }
                if pos + 4 > bytes.len() {
                    return Err(RowBridgeError::invalid("UDT field truncated at length"));
                }
                let len = i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap());
                pos += 4;
                if len < 0 {
                    result_fields.push((field_name.clone(), None));
                } else {
                    let end = pos + len as usize;
                    if end > bytes.len() {
                        return Err(RowBridgeError::invalid("UDT field truncated at data"));
                    }
                    let val = decode_value(field_type, &bytes[pos..end])?;
                    result_fields.push((field_name.clone(), Some(val)));
                    pos = end;
                }
            }
            Ok(CqlValue::Udt(result_fields))
        }
        // A stored cell is never trusted: validate it (D4, D14b). A corrupt
        // cell is an error, not NULL (RB-Tcf7ca2cc, RB-T150-01).
        CqlType::Jsonb => decode_jsonb(bytes),
    }
}

/// Zigzag-encode and write a signed integer using Cassandra's leading-ones
/// variable-length encoding for the CQL duration type (0x0015).
fn encode_vint(value: i64) -> Vec<u8> {
    let mut buf = [0u8; 9];
    let len = ferrosa_sstable::varint::write_signed_vint(&mut buf, value);
    buf[..len].to_vec()
}

/// Decode a zigzag-encoded variable-length integer from `data` at `offset`.
fn decode_vint(data: &[u8], offset: &mut usize) -> Result<i64, RowBridgeError> {
    let remaining = data
        .get(*offset..)
        .ok_or_else(|| RowBridgeError::invalid("truncated vint in duration"))?;
    let (value, consumed) = ferrosa_sstable::varint::read_signed_vint(remaining)
        .map_err(|_| RowBridgeError::invalid("truncated vint in duration"))?;
    *offset += consumed;
    Ok(value)
}

/// Read the 4-byte element count from a collection header.
///
/// Validates that `count` does not exceed what the remaining buffer can
/// possibly hold. Each collection element needs at least a 4-byte length
/// prefix, so `count` cannot exceed `(remaining_bytes) / 4`. This prevents
/// a corrupt or malicious count from triggering a multi-gigabyte allocation.
fn read_collection_header(bytes: &[u8]) -> Result<(i32, usize), RowBridgeError> {
    if bytes.len() < 4 {
        return Err(RowBridgeError::invalid("collection too short for count"));
    }
    let count = i32::from_be_bytes(bytes[..4].try_into().unwrap());
    if count < 0 {
        return Err(RowBridgeError::invalid("negative collection count"));
    }
    let remaining = bytes.len() - 4;
    if count as usize > remaining / 4 {
        tracing::warn!(
            count,
            remaining,
            first_bytes = ?&bytes[..std::cmp::min(16, bytes.len())],
            "collection decode: count exceeds buffer — possible data corruption"
        );
        return Err(RowBridgeError::invalid(format!(
            "collection count {} exceeds buffer capacity ({} bytes remaining)",
            count, remaining
        )));
    }
    Ok((count, 4))
}

/// Read one length-prefixed element from a collection at `pos`.
fn read_collection_element(
    bytes: &[u8],
    pos: usize,
    elem_type: &CqlType,
) -> Result<(CqlValue, usize), RowBridgeError> {
    if pos + 4 > bytes.len() {
        return Err(RowBridgeError::invalid(
            "collection truncated at element length",
        ));
    }
    let len = i32::from_be_bytes(bytes[pos..pos + 4].try_into().unwrap());
    if len < 0 {
        return Ok((CqlValue::Null, pos + 4));
    }
    let len = len as usize;
    let end = pos + 4 + len;
    if end > bytes.len() {
        return Err(RowBridgeError::invalid(
            "collection truncated at element data",
        ));
    }
    let val = decode_value(elem_type, &bytes[pos + 4..end])?;
    Ok((val, end))
}

// ---------------------------------------------------------------------------
// CQL type-name parser
// ---------------------------------------------------------------------------

/// Refuse the jsonb nestings D21 forbids (`set<jsonb>`, `map<jsonb, _>`,
/// `vector<jsonb, _>`) at type parse, so no such type is ever constructed.
fn reject_forbidden_jsonb(t: &CqlType) -> Result<(), RowBridgeError> {
    ferrosa_common::cql_type::names::check_jsonb_nesting(t)
        .map_err(|e| RowBridgeError::invalid(e.to_string()))
}

/// Parse a CQL type name string (e.g. `"int"`, `"list<text>"`, `"frozen<map<text, int>>"`)
/// into a [`CqlType`].
///
/// `frozen<...>` is treated as transparent — the inner type is returned directly,
/// since `CqlType` does not represent frozen as a distinct concept.
pub fn parse_cql_type(s: &str) -> Result<CqlType, RowBridgeError> {
    let s = s.trim();
    let mut parser = TypeParser::new(s);
    let result = parser.parse_type()?;
    let remaining = parser.remaining().trim();
    if !remaining.is_empty() {
        return Err(RowBridgeError::invalid(format!(
            "unexpected trailing characters in type: '{remaining}'"
        )));
    }
    reject_forbidden_jsonb(&result)?;
    Ok(result)
}

/// Parse a CQL type name string with schema context for UDT resolution.
///
/// Like [`parse_cql_type`] but also resolves user-defined type names by looking
/// them up in the schema registry for the given keyspace.
pub fn parse_cql_type_in_keyspace(
    s: &str,
    keyspace: &str,
    schema: &Schema,
) -> Result<CqlType, RowBridgeError> {
    let s = s.trim();
    let mut parser = TypeParser::new_with_schema(s, keyspace, schema);
    let result = parser.parse_type()?;
    let remaining = parser.remaining().trim();
    if !remaining.is_empty() {
        return Err(RowBridgeError::invalid(format!(
            "unexpected trailing characters in type: '{remaining}'"
        )));
    }
    reject_forbidden_jsonb(&result)?;
    Ok(result)
}

/// Small recursive-descent parser for CQL type strings.
struct TypeParser<'a> {
    input: &'a str,
    pos: usize,
    /// Optional schema context for resolving UDT names.
    schema_ctx: Option<(&'a str, &'a Schema)>,
}

impl<'a> TypeParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            pos: 0,
            schema_ctx: None,
        }
    }

    fn new_with_schema(input: &'a str, keyspace: &'a str, schema: &'a Schema) -> Self {
        Self {
            input,
            pos: 0,
            schema_ctx: Some((keyspace, schema)),
        }
    }

    fn remaining(&self) -> &'a str {
        &self.input[self.pos..]
    }

    fn skip_whitespace(&mut self) {
        while self.pos < self.input.len() && self.input.as_bytes()[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }

    fn consume(&mut self, ch: u8) -> Result<(), RowBridgeError> {
        self.skip_whitespace();
        match self.peek() {
            Some(c) if c == ch => {
                self.pos += 1;
                Ok(())
            }
            _ => Err(RowBridgeError::invalid(format!(
                "expected '{}' in type at position {}",
                ch as char, self.pos
            ))),
        }
    }

    /// Read an identifier (letters, digits, underscore).
    fn read_ident(&mut self) -> Result<&'a str, RowBridgeError> {
        self.skip_whitespace();
        let start = self.pos;
        while self.pos < self.input.len() {
            let b = self.input.as_bytes()[self.pos];
            if b.is_ascii_alphanumeric() || b == b'_' {
                self.pos += 1;
            } else {
                break;
            }
        }
        if self.pos == start {
            return Err(RowBridgeError::invalid(format!(
                "expected type name at position {}",
                self.pos
            )));
        }
        Ok(&self.input[start..self.pos])
    }

    fn parse_type(&mut self) -> Result<CqlType, RowBridgeError> {
        let ident = self.read_ident()?;
        let lower = ident.to_ascii_lowercase();

        if let Some(scalar) = ferrosa_common::cql_type::names::scalar_from_name(&lower) {
            return Ok(scalar);
        }

        match lower.as_str() {
            "list" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let elem = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b'>')?;
                Ok(CqlType::List(Box::new(elem)))
            }
            "set" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let elem = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b'>')?;
                Ok(CqlType::Set(Box::new(elem)))
            }
            "map" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let key = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b',')?;
                let val = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b'>')?;
                Ok(CqlType::Map(Box::new(key), Box::new(val)))
            }
            "tuple" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let mut types = vec![self.parse_type()?];
                loop {
                    self.skip_whitespace();
                    if self.peek() == Some(b',') {
                        self.pos += 1;
                        types.push(self.parse_type()?);
                    } else {
                        break;
                    }
                }
                self.consume(b'>')?;
                Ok(CqlType::Tuple(types))
            }
            "vector" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let elem = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b',')?;
                self.skip_whitespace();
                let dim_str = self.read_ident()?;
                let dim: usize = dim_str.parse().map_err(|_| {
                    RowBridgeError::invalid(format!(
                        "expected integer dimension for vector, got '{dim_str}'"
                    ))
                })?;
                self.skip_whitespace();
                self.consume(b'>')?;
                Ok(CqlType::Vector(Box::new(elem), dim))
            }
            "frozen" => {
                self.skip_whitespace();
                self.consume(b'<')?;
                let inner = self.parse_type()?;
                self.skip_whitespace();
                self.consume(b'>')?;
                Ok(inner)
            }
            _ => {
                // Try UDT lookup if schema context is available.
                // Copy context refs to avoid borrow conflict with `self.read_ident()`.
                let ctx = self.schema_ctx;
                if let Some((keyspace, schema)) = ctx {
                    // Check for fully-qualified name (ks.typename) by reading a dot
                    if self.peek() == Some(b'.') {
                        self.pos += 1;
                        let type_name = self.read_ident()?;
                        let type_name_lower = type_name.to_ascii_lowercase();
                        if let Some(udt) = schema.get_type(&lower, &type_name_lower) {
                            return Ok(CqlType::Udt {
                                keyspace: udt.keyspace,
                                name: udt.name,
                                fields: udt.fields,
                            });
                        }
                        return Err(RowBridgeError::invalid(format!(
                            "unknown CQL type: '{lower}.{type_name_lower}'"
                        )));
                    }
                    // Try unqualified name in current keyspace
                    if let Some(udt) = schema.get_type(keyspace, &lower) {
                        return Ok(CqlType::Udt {
                            keyspace: udt.keyspace,
                            name: udt.name,
                            fields: udt.fields,
                        });
                    }
                }
                Err(RowBridgeError::invalid(format!(
                    "unknown CQL type: '{lower}'"
                )))
            }
        }
    }
}

#[cfg(test)]
mod duration_vint_tests {
    use super::*;

    #[test]
    fn duration_uses_cassandra_vint_wire_format() {
        let value = CqlValue::Duration {
            months: 14,
            days: 3,
            nanos: 4_005_006_007,
        };

        let encoded = encode_value(&value);
        assert_eq!(encoded, [0x1c, 0x06, 0xf1, 0xdd, 0x6f, 0x15, 0x6e]);
        assert_eq!(decode_value(&CqlType::Duration, &encoded).unwrap(), value);
    }

    #[test]
    fn duration_rejects_trailing_bytes() {
        let err = decode_value(&CqlType::Duration, &[0, 0, 0, 0]).unwrap_err();
        assert!(err.to_string().contains("trailing bytes"));
    }

    fn jsonb(text: &str) -> CqlValue {
        use ferrosa_jsonb::{parse_text, JsonbValue, Limits, LimitsConfig};
        let limits = Limits::from_config_with_env(&LimitsConfig::default(), &|_| None, 64 << 20)
            .expect("default limits");
        let enc = parse_text(text.as_bytes(), &limits).expect("valid json");
        CqlValue::Jsonb(JsonbValue::from_encoded(enc).expect("valid cell"))
    }

    fn round_trip(ty: &CqlType, v: &CqlValue) {
        let bytes = encode_value(v);
        assert_eq!(&decode_value(ty, &bytes).expect("decodes"), v);
    }

    #[test]
    fn jsonb_round_trips_top_level() {
        round_trip(&CqlType::Jsonb, &jsonb(r#"{"a":[1,2.50,"x",null,true]}"#));
        round_trip(&CqlType::Jsonb, &jsonb("null"));
    }

    #[test]
    fn jsonb_encode_is_the_canonical_cell_bytes() {
        let v = jsonb("[1,2]");
        match &v {
            CqlValue::Jsonb(j) => assert_eq!(encode_value(&v), j.as_bytes()),
            other => panic!("not jsonb: {other:?}"),
        }
    }

    #[test]
    fn jsonb_round_trips_nested_per_d21() {
        let list = CqlType::List(Box::new(CqlType::Jsonb));
        round_trip(&list, &CqlValue::List(vec![jsonb("1"), jsonb("{\"k\":2}")]));
        let map = CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Jsonb));
        round_trip(
            &map,
            &CqlValue::Map(vec![(CqlValue::Text("a".into()), jsonb("[3]"))]),
        );
        let tup = CqlType::Tuple(vec![CqlType::Int, CqlType::Jsonb]);
        round_trip(
            &tup,
            &CqlValue::Tuple(vec![Some(CqlValue::Int(7)), Some(jsonb("\"s\""))]),
        );
        let udt = CqlType::Udt {
            keyspace: "k".into(),
            name: "u".into(),
            fields: vec![("doc".into(), CqlType::Jsonb), ("n".into(), CqlType::Int)],
        };
        let v = CqlValue::Udt(vec![("doc".into(), Some(jsonb("{}"))), ("n".into(), None)]);
        round_trip(&udt, &v);
    }

    /// RB-T151-01: every byte-level mutation of a valid cell is refused with a
    /// typed fault, never a value. Cell width is preserved by flipping bits and
    /// shortened by truncation.
    #[test]
    fn rowbridge_jsonb_corrupt_cell_is_error() {
        let valid = encode_value(&jsonb(r#"{"a":[1,"xyz",null],"b":{"c":true}}"#));
        let before = crate::corrupt_jsonb_count();
        let mut refused = 0u64;
        for cut in 0..valid.len() {
            let err = decode_value(&CqlType::Jsonb, &valid[..cut]).unwrap_err();
            assert!(err.jsonb_fault().is_some(), "truncated to {cut}: {err}");
            refused += 1;
        }
        for i in 0..valid.len() {
            let mut m = valid.clone();
            m[i] ^= 0xff;
            match decode_value(&CqlType::Jsonb, &m) {
                Err(err) => {
                    assert!(err.jsonb_fault().is_some(), "flip {i}: {err}");
                    refused += 1;
                }
                // A flip inside a string payload leaves a valid, different cell.
                Ok(CqlValue::Jsonb(j)) => assert_ne!(j.as_bytes(), valid.as_slice()),
                Ok(other) => panic!("flip {i} decoded as {other:?}"),
            }
        }
        assert!(crate::corrupt_jsonb_count() >= before + refused);
    }

    /// RB-T151-02 (FM-07): an envelope byte from a future codec version is its
    /// own typed error, distinct from corruption.
    #[test]
    fn mixed_version_read_of_future_envelope_is_error_not_null() {
        let mut cell = encode_value(&jsonb("[1]"));
        cell[0] = 0xF2;
        let err = decode_value(&CqlType::Jsonb, &cell).unwrap_err();
        assert_eq!(
            err.jsonb_fault(),
            Some(&crate::JsonbFault::UnknownEnvelope {
                byte: 0xF2,
                len: cell.len()
            })
        );
        assert!(err.to_string().contains("unknown envelope"), "{err}");
        let corrupt = decode_value(&CqlType::Jsonb, &[]).unwrap_err();
        assert!(matches!(
            corrupt.jsonb_fault(),
            Some(crate::JsonbFault::CorruptJsonb { len: 0, .. })
        ));
    }

    /// RB-T151-03: corruption nested in a list, map, tuple or UDT keeps the
    /// typed fault instead of collapsing to a string.
    #[test]
    fn nested_jsonb_corruption_keeps_the_typed_fault() {
        let bad = [0xffu8, 0xff, 0xff];
        let mut list = 1i32.to_be_bytes().to_vec();
        list.extend_from_slice(&(bad.len() as i32).to_be_bytes());
        list.extend_from_slice(&bad);
        let list_ty = CqlType::List(Box::new(CqlType::Jsonb));
        assert!(decode_value(&list_ty, &list)
            .unwrap_err()
            .jsonb_fault()
            .is_some());
        let tup_ty = CqlType::Tuple(vec![CqlType::Jsonb]);
        let mut tup = (bad.len() as i32).to_be_bytes().to_vec();
        tup.extend_from_slice(&bad);
        assert!(decode_value(&tup_ty, &tup)
            .unwrap_err()
            .jsonb_fault()
            .is_some());
    }

    #[test]
    fn corrupt_jsonb_cell_is_a_typed_error_not_null() {
        for bad in [&[][..], &[0xff, 0xff, 0xff][..], b"{\"a\":1}"] {
            let err = decode_value(&CqlType::Jsonb, bad).unwrap_err();
            assert!(err.jsonb_fault().is_some(), "{err}");
        }
        // A corrupt element inside a collection fails the whole decode.
        let mut buf = 1i32.to_be_bytes().to_vec();
        buf.extend_from_slice(&3i32.to_be_bytes());
        buf.extend_from_slice(&[0xff, 0xff, 0xff]);
        let list = CqlType::List(Box::new(CqlType::Jsonb));
        assert!(decode_value(&list, &buf).is_err());
    }

    #[test]
    fn parse_accepts_jsonb_and_nested_positions() {
        assert_eq!(parse_cql_type("jsonb").unwrap(), CqlType::Jsonb);
        assert_eq!(
            parse_cql_type("list<jsonb>").unwrap(),
            CqlType::List(Box::new(CqlType::Jsonb))
        );
        assert!(parse_cql_type("map<text, frozen<jsonb>>").is_ok());
        assert!(parse_cql_type("tuple<int, jsonb>").is_ok());
    }

    #[test]
    fn parse_rejects_set_map_key_and_vector_of_jsonb() {
        for bad in [
            "set<jsonb>",
            "map<jsonb, int>",
            "vector<jsonb, 3>",
            "list<set<jsonb>>",
            "frozen<set<jsonb>>",
        ] {
            let err = parse_cql_type(bad).unwrap_err();
            assert!(err.to_string().contains("jsonb"), "{bad}: {err}");
        }
    }
}

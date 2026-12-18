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

//! Bridge between CQL protocol types and storage types.
//!
//! Stateless pure functions for converting between parser-level `Term`,
//! wire-level `CqlValue`, and storage-level `CellValue`/`DecoratedKey`/`Row`.
//!
//! All narrowing conversions are range-checked (security mitigation M5).
//! No `unwrap()` on user data (M4) — the only exception is system clock
//! in `build_delete_row`.

use std::net::IpAddr;

use num_bigint::BigInt;

use crate::ast::{CqlTypeName, Term};
use crate::error::CqlError;
use crate::types::{decode_value, CqlType, CqlValue};
use ferrosa_common::temporal::{self, parse::formats};
use ferrosa_schema::Schema;

// ---------------------------------------------------------------------------
// Server-side function evaluation
// ---------------------------------------------------------------------------

/// 100-nanosecond intervals between the UUID epoch (1582-10-15) and the
/// Unix epoch (1970-01-01). Shared between `eval_now` (mints v1 TimeUUIDs)
/// and `eval_to_timestamp` (extracts unix-millis from a v1 TimeUUID).
pub(crate) const UUID_EPOCH_OFFSET: u64 = 0x01B2_1DD2_1381_4000;

/// Minimum representable CQL `timestamp` value, in Unix-epoch milliseconds.
///
/// CQL `timestamp` is a signed 64-bit millisecond count, but a value must
/// still round-trip through a calendar date on both the server and every
/// client driver. We bound it to the calendar range of
/// [`ferrosa_common::temporal`] (years -262143..=262142, the range client
/// drivers built on chrono decode) so a scan can never emit millis that crash
/// a driver's date decode.
/// Forensic corruption (Bug C) stored a value near `i64` extremes that decodes
/// to `days=-1917935064` — this bound rejects exactly that class of value at
/// the write boundary.
pub(crate) const TIMESTAMP_MIN_MS: i64 = -8_334_601_228_800_000; // -262143-01-01T00:00:00Z
/// Maximum representable CQL `timestamp` value, in Unix-epoch milliseconds.
pub(crate) const TIMESTAMP_MAX_MS: i64 = 8_210_266_876_799_999; // +262142-12-31T23:59:59.999Z

/// Validate a millisecond `timestamp` value at the write boundary.
///
/// Fail-loud: a value outside `[TIMESTAMP_MIN_MS, TIMESTAMP_MAX_MS]` is
/// rejected with a clear error rather than persisted, so it can never become
/// undecodable on-disk data. Returns the value unchanged when valid.
pub(crate) fn validate_timestamp_ms(ms: i64) -> Result<i64, CqlError> {
    if (TIMESTAMP_MIN_MS..=TIMESTAMP_MAX_MS).contains(&ms) {
        Ok(ms)
    } else {
        Err(CqlError::Invalid(format!(
            "timestamp value {ms} ms is out of the representable range \
             [{TIMESTAMP_MIN_MS}, {TIMESTAMP_MAX_MS}] (Unix-epoch milliseconds); \
             refusing to write a timestamp cell that would decode to an \
             out-of-range date"
        )))
    }
}

/// Generate a v1 TimeUUID containing the current timestamp.
///
/// Returns `CqlValue::Timeuuid` with a version-1 UUID built from the
/// current system clock. Uses a v4 UUID as entropy source for the clock
/// sequence and node fields (avoids pulling in `rand` directly).
///
/// **Correctness invariant:** the returned `Uuid` is exactly 16 bytes when
/// encoded — anything shorter wedges TimeUUID-clustered tables at flush
/// time. See specs/in-process/bug-memtable-flush-wedge-truncated-timeuuid-
/// from-now-function.md for the bug this guards against.
pub(crate) fn eval_now() -> CqlValue {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let uuid_ts = now.as_nanos() as u64 / 100 + UUID_EPOCH_OFFSET;
    let time_low = (uuid_ts & 0xFFFF_FFFF) as u32;
    let time_mid = ((uuid_ts >> 32) & 0xFFFF) as u16;
    let time_hi = ((uuid_ts >> 48) & 0x0FFF) as u16 | 0x1000; // version 1

    let entropy = uuid::Uuid::new_v4();
    let ebytes = entropy.as_bytes();
    let clock_seq: u16 = u16::from_be_bytes([ebytes[0], ebytes[1]]) & 0x3FFF | 0x8000; // variant 1
    let node: [u8; 6] = [
        ebytes[2], ebytes[3], ebytes[4], ebytes[5], ebytes[6], ebytes[7],
    ];

    let mut bytes = [0u8; 16];
    bytes[0..4].copy_from_slice(&time_low.to_be_bytes());
    bytes[4..6].copy_from_slice(&time_mid.to_be_bytes());
    bytes[6..8].copy_from_slice(&time_hi.to_be_bytes());
    bytes[8..10].copy_from_slice(&clock_seq.to_be_bytes());
    bytes[10..16].copy_from_slice(&node);

    CqlValue::Timeuuid(uuid::Uuid::from_bytes(bytes))
}

/// jsonb has no CQL literal, wire or `toJson` binding until T-170/T-171; every
/// CQL path that reaches one refuses loudly with this error (T-150).
pub(crate) fn jsonb_unsupported(what: &str) -> CqlError {
    CqlError::Invalid(format!(
        "jsonb is not yet supported in CQL {what} (planned: T-170/T-171)"
    ))
}

// ---------------------------------------------------------------------------
// Function 1: term_to_cql_value
// ---------------------------------------------------------------------------

/// [`term_to_cql_value`] for a term the caller may own. An owned blob term
/// bound to a blob column moves its buffer into the value instead of copying
/// it: a prepared EXECUTE's bind values are owned, and for a partition key
/// that buffer becomes the key (t_7a1e2cc3). Every other shape converts
/// exactly as [`term_to_cql_value`] does.
pub fn term_into_cql_value(
    term: std::borrow::Cow<'_, Term>,
    target: &CqlType,
) -> Result<CqlValue, CqlError> {
    match (term, target) {
        (std::borrow::Cow::Owned(Term::BlobLiteral(b)), CqlType::Blob) => {
            Ok(CqlValue::Blob(b.into()))
        }
        (term, target) => term_to_cql_value(&term, target),
    }
}

/// Keep the signed mantissa and decimal scale separate. An exponent never
/// expands into a power of ten or an exponent-sized allocation.
fn exact_decimal(text: &str) -> Result<CqlValue, CqlError> {
    let invalid = || CqlError::Invalid("invalid decimal or scale out of range".into());
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().map_err(|_| invalid())?),
        None => (text, 0),
    };
    let fractional = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let scale = i64::try_from(fractional)
        .ok()
        .and_then(|n| n.checked_sub(exponent))
        .and_then(|n| i32::try_from(n).ok())
        .ok_or_else(invalid)?;
    let unscaled = mantissa
        .replace('.', "")
        .parse::<BigInt>()
        .map_err(|_| invalid())?;
    Ok(CqlValue::Decimal { scale, unscaled })
}

/// Convert a parser-level [`Term`] to a wire-level [`CqlValue`], coercing
/// according to the target column's [`CqlType`].
///
/// Narrowing integer conversions are range-checked (M5). Bind markers are
/// rejected in non-prepared queries.
pub fn term_to_cql_value(term: &Term, target: &CqlType) -> Result<CqlValue, CqlError> {
    // jsonb has no CQL literal form yet (T-170/T-171). Refuse with a designed
    // error before any per-literal arm can misreport it as a type mismatch.
    if matches!(target, CqlType::Jsonb) && !matches!(term, Term::Null | Term::BindMarker(_)) {
        return Err(jsonb_unsupported("literals"));
    }
    match term {
        Term::Null => Ok(CqlValue::Null),

        Term::IntegerLiteral(n) => match target {
            CqlType::Int => {
                let v = i32::try_from(*n)
                    .map_err(|_| CqlError::Invalid("value out of range for int".into()))?;
                Ok(CqlValue::Int(v))
            }
            CqlType::Bigint => Ok(CqlValue::Bigint(*n)),
            CqlType::Smallint => {
                let v = i16::try_from(*n)
                    .map_err(|_| CqlError::Invalid("value out of range for smallint".into()))?;
                Ok(CqlValue::Smallint(v))
            }
            CqlType::Tinyint => {
                let v = i8::try_from(*n)
                    .map_err(|_| CqlError::Invalid("value out of range for tinyint".into()))?;
                Ok(CqlValue::Tinyint(v))
            }
            CqlType::Timestamp => Ok(CqlValue::Timestamp(validate_timestamp_ms(*n)?)),
            CqlType::Counter => Ok(CqlValue::Counter(*n)),
            CqlType::Float => {
                // CQL allows integer literals for float columns (e.g. INSERT ... VALUES (42))
                Ok(CqlValue::Float((*n as f32).to_bits()))
            }
            CqlType::Double => {
                // CQL allows integer literals for double columns (e.g. INSERT ... VALUES (42))
                Ok(CqlValue::Double((*n as f64).to_bits()))
            }
            CqlType::Varint => Ok(CqlValue::Varint(BigInt::from(*n))),
            CqlType::Decimal => {
                // Integer literal as decimal: scale 0, unscaled = the integer value
                Ok(CqlValue::Decimal {
                    scale: 0,
                    unscaled: BigInt::from(*n),
                })
            }
            CqlType::Ascii
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got integer literal",
                cql_type_name(target)
            ))),
        },

        Term::LargeInteger(text) => match target {
            CqlType::Varint => text
                .parse()
                .map(CqlValue::Varint)
                .map_err(|_| CqlError::Invalid("invalid varint".into())),
            CqlType::Decimal => text
                .parse()
                .map(|unscaled| CqlValue::Decimal { unscaled, scale: 0 })
                .map_err(|_| CqlError::Invalid("invalid decimal".into())),
            CqlType::Float | CqlType::Double => {
                let n = text
                    .parse()
                    .map_err(|_| CqlError::Invalid("invalid floating-point number".into()))?;
                term_to_cql_value(&Term::FloatLiteral(n), target)
            }
            CqlType::Bigint if text == "-9223372036854775808" => Ok(CqlValue::Bigint(i64::MIN)),
            _ => Err(CqlError::Invalid(format!(
                "integer out of range for {target:?}"
            ))),
        },
        Term::ExactFloat(text) => {
            if matches!(target, CqlType::Decimal) {
                return exact_decimal(text);
            }
            let f = text
                .parse()
                .map_err(|_| CqlError::Invalid("invalid float".into()))?;
            term_to_cql_value(&Term::FloatLiteral(f), target)
        }
        Term::FloatLiteral(f) => match target {
            CqlType::Float => {
                let f32_val = *f as f32;
                if f.is_finite() && !f32_val.is_finite() {
                    return Err(CqlError::Invalid("value out of range for float".into()));
                }
                Ok(CqlValue::Float(f32_val.to_bits()))
            }
            CqlType::Double => Ok(CqlValue::Double(f.to_bits())),
            CqlType::Decimal => exact_decimal(&f.to_string()),
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got float literal",
                cql_type_name(target)
            ))),
        },

        Term::StringLiteral(s) => match target {
            CqlType::Varchar => Ok(CqlValue::Text(s.clone().into())),
            CqlType::Ascii => Ok(CqlValue::Ascii(s.clone().into())),
            CqlType::Inet => {
                let addr: IpAddr = s
                    .parse()
                    .map_err(|e| CqlError::Invalid(format!("invalid inet address: {e}")))?;
                Ok(CqlValue::Inet(addr))
            }
            CqlType::Timestamp => {
                // Parse timestamps in all common CQL/ISO formats
                let ms = parse_timestamp_text_ms(s).ok_or_else(|| {
                    CqlError::Invalid(format!("cannot parse timestamp from string: {s}"))
                })?;
                Ok(CqlValue::Timestamp(validate_timestamp_ms(ms)?))
            }
            CqlType::Date => {
                // Parse ISO date: "2024-01-15"
                // CQL date is days since epoch (1970-01-01), stored as u32 with 2^31 offset
                let days = temporal::parse::date(s, formats::YMD)
                    .map_err(|e| CqlError::Invalid(format!("cannot parse date: {e}")))?
                    .days_since_epoch();
                // CQL date encoding: days since epoch + 2^31 (to make it unsigned/sortable)
                let encoded = (days + (1i64 << 31)) as u32;
                Ok(CqlValue::Date(encoded))
            }
            CqlType::Time => {
                // Parse time: "10:30:00" or "10:30:00.123456789"
                // CQL time is nanoseconds since midnight
                let nanos = temporal::parse::time(s, formats::HMS_FRAC)
                    .or_else(|_| temporal::parse::time(s, formats::HMS))
                    .map_err(|e| CqlError::Invalid(format!("cannot parse time: {e}")))?
                    .nanos_since_midnight();
                Ok(CqlValue::Time(nanos))
            }
            CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Uuid
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got string literal",
                cql_type_name(target)
            ))),
        },

        Term::BoolLiteral(b) => match target {
            CqlType::Boolean => Ok(CqlValue::Boolean(*b)),
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got boolean literal",
                cql_type_name(target)
            ))),
        },

        Term::UuidLiteral(u) => match target {
            CqlType::Uuid => Ok(CqlValue::Uuid(*u)),
            CqlType::Timeuuid => Ok(CqlValue::Timeuuid(*u)),
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got uuid literal",
                cql_type_name(target)
            ))),
        },

        Term::BlobLiteral(b) => match target {
            // Guarded above; explicit so a new arm cannot fall through.
            CqlType::Jsonb => Err(jsonb_unsupported("literals")),
            CqlType::Blob => Ok(CqlValue::Blob(b.clone().into())),
            // EXECUTE bind values may arrive as raw bytes (BlobLiteral) when
            // the prepared statement's bound_columns couldn't be resolved.
            // Decode them based on the target type rather than rejecting.
            CqlType::Uuid | CqlType::Timeuuid if b.len() == 16 => {
                let uuid = uuid::Uuid::from_bytes(b.as_slice().try_into().unwrap());
                Ok(CqlValue::Uuid(uuid))
            }
            CqlType::Int if b.len() == 4 => Ok(CqlValue::Int(i32::from_be_bytes(
                b.as_slice().try_into().unwrap(),
            ))),
            CqlType::Bigint if b.len() == 8 => Ok(CqlValue::Bigint(i64::from_be_bytes(
                b.as_slice().try_into().unwrap(),
            ))),
            CqlType::Timestamp if b.len() == 8 => {
                let ms = i64::from_be_bytes(b.as_slice().try_into().unwrap());
                Ok(CqlValue::Timestamp(validate_timestamp_ms(ms)?))
            }
            CqlType::Varchar | CqlType::Ascii => Ok(CqlValue::Text(
                String::from_utf8_lossy(b).to_string().into(),
            )),
            CqlType::Boolean if b.len() == 1 => Ok(CqlValue::Boolean(b[0] != 0)),
            CqlType::Float if b.len() == 4 => Ok(CqlValue::Float(u32::from_be_bytes(
                b.as_slice().try_into().unwrap(),
            ))),
            CqlType::Double if b.len() == 8 => Ok(CqlValue::Double(u64::from_be_bytes(
                b.as_slice().try_into().unwrap(),
            ))),
            CqlType::Vector(_, dim) if b.len() == *dim * 4 => {
                // Raw vector bytes: N big-endian f32 values
                // `as_chunks::<4>()` yields `&[[u8; 4]]`, so `from_be_bytes`
                // takes the array directly — no `try_into().unwrap()` on a
                // slice whose length the compiler cannot see.
                let floats: Vec<u32> = b
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|chunk| u32::from_be_bytes(*chunk))
                    .collect();
                Ok(CqlValue::Vector(floats))
            }
            // Bound (`?`) values for collections, tuples, UDTs, and the
            // remaining scalar types arrive as raw CQL-serialized bytes. Decode
            // them against the target type rather than rejecting them as an
            // opaque blob — this is what lets drivers bind list/set/map values.
            // The first line lists the variants whose guarded arms above did
            // not match (wrong byte length).
            CqlType::Bigint
            | CqlType::Boolean
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Timeuuid
            | CqlType::Vector(_, _)
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Varint
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. } => crate::types::decode_value(target, b),
        },

        Term::ListLiteral(items) => match target {
            // Guarded above; explicit so a new arm cannot fall through.
            CqlType::Jsonb => Err(jsonb_unsupported("literals")),
            CqlType::List(elem_type) => {
                let converted: Result<Vec<CqlValue>, _> = items
                    .iter()
                    .map(|item| term_to_cql_value(item, elem_type))
                    .collect();
                Ok(CqlValue::List(converted?))
            }
            CqlType::Vector(_, dimension) => {
                if items.len() != *dimension {
                    return Err(CqlError::Invalid(format!(
                        "vector dimension mismatch: expected {}, got {}",
                        dimension,
                        items.len()
                    )));
                }
                let mut bits = Vec::with_capacity(*dimension);
                for item in items {
                    let f: f32 = match item {
                        Term::FloatLiteral(f) => *f as f32,
                        Term::ExactFloat(text) => text
                            .parse::<f32>()
                            .map_err(|_| CqlError::Invalid("invalid vector element".into()))?,
                        Term::IntegerLiteral(n) => *n as f32,
                        _ => {
                            return Err(CqlError::Invalid(
                                "vector elements must be numeric literals".into(),
                            ));
                        }
                    };
                    bits.push(f.to_bits());
                }
                Ok(CqlValue::Vector(bits))
            }
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. } => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got list literal",
                cql_type_name(target)
            ))),
        },

        Term::SetLiteral(items) => match target {
            CqlType::Set(elem_type) => {
                let converted: Result<Vec<CqlValue>, _> = items
                    .iter()
                    .map(|item| term_to_cql_value(item, elem_type))
                    .collect();
                // Frozen sets are encoded inline (including UDT fields).
                // Their wire order follows the element comparator.
                let mut values = converted?;
                values.sort_unstable();
                values.dedup();
                Ok(CqlValue::Set(values))
            }
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got set literal",
                cql_type_name(target)
            ))),
        },

        Term::MapLiteral(pairs) => match target {
            CqlType::Map(key_type, val_type) => {
                let mut converted = Vec::with_capacity(pairs.len());
                for (k, v) in pairs {
                    let ck = term_to_cql_value(k, key_type)?;
                    let cv = term_to_cql_value(v, val_type)?;
                    converted.push((ck, cv));
                }
                Ok(CqlValue::Map(converted))
            }
            CqlType::Udt {
                fields: field_defs, ..
            } => {
                // UDT literal: {field_name: value, ...}
                // Keys are bare identifiers (parsed as FunctionCall with no args)
                // or string literals matching field names.
                let mut result = Vec::with_capacity(field_defs.len());
                for (field_name, field_type) in field_defs {
                    let value = pairs
                        .iter()
                        .find(|(k, _)| match k {
                            Term::StringLiteral(s) => s.eq_ignore_ascii_case(field_name),
                            // Bare identifiers are parsed as FunctionCall { name, args: [] }
                            Term::FunctionCall { name, args, .. } if args.is_empty() => {
                                name.eq_ignore_ascii_case(field_name)
                            }
                            _ => false,
                        })
                        .map(|(_, v)| term_to_cql_value(v, field_type))
                        .transpose()?;
                    result.push((field_name.clone(), value));
                }
                Ok(CqlValue::Udt(result))
            }
            // CQL ambiguity: `{}` parses as an empty map literal but is also a valid
            // empty set literal. Cassandra disambiguates at execution time based on the
            // target column type. We do the same: an empty MapLiteral coerces to an
            // empty set when the target is a set type.
            CqlType::Set(_) if pairs.is_empty() => Ok(CqlValue::Set(Vec::new())),
            CqlType::Set(_)
            | CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Tuple(_)
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got map literal",
                cql_type_name(target)
            ))),
        },

        Term::TupleLiteral(items) => match target {
            CqlType::Tuple(types) => {
                let mut elements = Vec::with_capacity(types.len());
                for (i, ty) in types.iter().enumerate() {
                    if i < items.len() {
                        elements.push(Some(term_to_cql_value(&items[i], ty)?));
                    } else {
                        elements.push(None);
                    }
                }
                Ok(CqlValue::Tuple(elements))
            }
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::Duration
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got tuple literal",
                cql_type_name(target)
            ))),
        },

        Term::TupleRestriction { .. } => Err(CqlError::Invalid(
            "tuple WHERE restriction is not a scalar value".into(),
        )),

        Term::BindMarker(_) => Err(CqlError::Invalid(
            "bind markers not supported in non-prepared queries".into(),
        )),

        // `connection::apply_unset_values` drops or refuses every unset value
        // before routing (t_55203bf0). Reaching here means a path skipped it:
        // refuse rather than write a null the client never sent.
        Term::Unset => Err(CqlError::Invalid(
            "an unset value reached a write path that cannot leave the column untouched".into(),
        )),

        Term::InList(_) => Err(CqlError::Invalid(
            "IN list not supported in this context".into(),
        )),

        Term::FunctionCall { name, args, .. } => {
            match name.to_lowercase().as_str() {
                "uuid" if args.is_empty() => Ok(CqlValue::Uuid(uuid::Uuid::new_v4())),
                "now" if args.is_empty() => match target {
                    // CQL spec: `now()` always produces a v1 TimeUUID. Before
                    // the fix this arm returned `CqlValue::Timestamp(i64)` —
                    // an 8-byte millisecond timestamp — which would land in a
                    // TimeUUID column slot as 8 raw bytes. The SSTable writer
                    // rejects 8-byte cells in TimeUUID columns at flush time,
                    // wedging every subsequent flush. See
                    // specs/in-process/bug-memtable-flush-wedge-truncated-
                    // timeuuid-from-now-function.md.
                    CqlType::Timeuuid => Ok(eval_now()),
                    CqlType::Ascii | CqlType::Bigint | CqlType::Blob | CqlType::Boolean | CqlType::Counter | CqlType::Decimal | CqlType::Double | CqlType::Float | CqlType::Int | CqlType::Timestamp | CqlType::Uuid | CqlType::Varchar | CqlType::Varint | CqlType::Inet | CqlType::Date | CqlType::Time | CqlType::Smallint | CqlType::Tinyint | CqlType::Duration | CqlType::List(_) | CqlType::Map(_, _) | CqlType::Set(_) | CqlType::Tuple(_) | CqlType::Udt { .. } | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                        "type mismatch: now() returns timeuuid, but column expects {}",
                        cql_type_name(target)
                    ))),
                },
                "currenttimestamp" if args.is_empty() => match target {
                    CqlType::Timestamp => {
                        Ok(CqlValue::Timestamp(temporal::now().timestamp_millis()))
                    }
                    CqlType::Ascii | CqlType::Bigint | CqlType::Blob | CqlType::Boolean | CqlType::Counter | CqlType::Decimal | CqlType::Double | CqlType::Float | CqlType::Int | CqlType::Uuid | CqlType::Varchar | CqlType::Varint | CqlType::Timeuuid | CqlType::Inet | CqlType::Date | CqlType::Time | CqlType::Smallint | CqlType::Tinyint | CqlType::Duration | CqlType::List(_) | CqlType::Map(_, _) | CqlType::Set(_) | CqlType::Tuple(_) | CqlType::Udt { .. } | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                        "type mismatch: currenttimestamp() returns timestamp, but column expects {}",
                        cql_type_name(target)
                    ))),
                },
                "totimestamp" if args.len() == 1 => {
                    // CQL `toTimestamp(timeuuid) -> timestamp`. The argument
                    // must produce a TimeUUID — most commonly `now()`, which
                    // only types as Timeuuid. Evaluating the inner term with
                    // target=Timestamp would fail at the `now()` arm above
                    // ("now() returns timeuuid, but column expects timestamp").
                    // So evaluate the inner with target=Timeuuid, then convert.
                    let inner = term_to_cql_value(&args[0], &CqlType::Timeuuid)?;
                    match inner {
                        CqlValue::Timeuuid(uuid) => {
                            let bytes = uuid.as_bytes();
                            let time_low =
                                u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64;
                            let time_mid = u16::from_be_bytes([bytes[4], bytes[5]]) as u64;
                            let time_hi =
                                (u16::from_be_bytes([bytes[6], bytes[7]]) & 0x0FFF) as u64;
                            let uuid_ts = time_low | (time_mid << 32) | (time_hi << 48);
                            let millis = (uuid_ts - UUID_EPOCH_OFFSET) / 10_000;
                            Ok(CqlValue::Timestamp(millis as i64))
                        }
                        CqlValue::Null | CqlValue::Ascii(_) | CqlValue::Bigint(_) | CqlValue::Blob(_) | CqlValue::Boolean(_) | CqlValue::Counter(_) | CqlValue::Decimal { .. } | CqlValue::Double(_) | CqlValue::Float(_) | CqlValue::Int(_) | CqlValue::Timestamp(_) | CqlValue::Uuid(_) | CqlValue::Text(_) | CqlValue::Varint(_) | CqlValue::Inet(_) | CqlValue::Date(_) | CqlValue::Time(_) | CqlValue::Smallint(_) | CqlValue::Tinyint(_) | CqlValue::Duration { .. } | CqlValue::List(_) | CqlValue::Set(_) | CqlValue::Map(_) | CqlValue::Tuple(_) | CqlValue::Vector(_) | CqlValue::Udt(_)
            | CqlValue::Jsonb(_) => Err(CqlError::Invalid(
                            "toTimestamp requires a timeuuid argument".into(),
                        )),
                    }
                }
                "todate" if args.len() == 1 => {
                    let inner = term_to_cql_value(&args[0], &CqlType::Date)?;
                    Ok(inner)
                }
                "currentdate" | "current_date" if args.is_empty() => match target {
                    CqlType::Date => Ok(CqlValue::Date(today_cql_date())),
                    CqlType::Ascii | CqlType::Bigint | CqlType::Blob | CqlType::Boolean | CqlType::Counter | CqlType::Decimal | CqlType::Double | CqlType::Float | CqlType::Int | CqlType::Timestamp | CqlType::Uuid | CqlType::Varchar | CqlType::Varint | CqlType::Timeuuid | CqlType::Inet | CqlType::Time | CqlType::Smallint | CqlType::Tinyint | CqlType::Duration | CqlType::List(_) | CqlType::Map(_, _) | CqlType::Set(_) | CqlType::Tuple(_) | CqlType::Udt { .. } | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                        "type mismatch: currentDate() returns date, but column expects {}",
                        cql_type_name(target)
                    ))),
                },
                _ => Err(CqlError::Invalid(format!(
                    "unknown function: {name}. If this is a UDF used in WHERE, \
                     the query requires ALLOW FILTERING"
                ))),
            }
        }

        Term::Duration {
            months,
            days,
            nanos,
        } => match target {
            CqlType::Duration => Ok(CqlValue::Duration {
                months: *months,
                days: *days,
                nanos: *nanos,
            }),
            CqlType::Ascii
            | CqlType::Bigint
            | CqlType::Blob
            | CqlType::Boolean
            | CqlType::Counter
            | CqlType::Decimal
            | CqlType::Double
            | CqlType::Float
            | CqlType::Int
            | CqlType::Timestamp
            | CqlType::Uuid
            | CqlType::Varchar
            | CqlType::Varint
            | CqlType::Timeuuid
            | CqlType::Inet
            | CqlType::Date
            | CqlType::Time
            | CqlType::Smallint
            | CqlType::Tinyint
            | CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
            | CqlType::Jsonb => Err(CqlError::Invalid(format!(
                "type mismatch: expected {}, got a duration literal",
                cql_type_name(target)
            ))),
        },

        Term::TemporalArithmetic {
            base,
            subtract,
            offset,
        } => {
            // The base resolves to the column's temporal type; the offset is a
            // duration regardless of the column type.
            let base_val = term_to_cql_value(base, target)?;
            let dur = match term_to_cql_value(offset, &CqlType::Duration)? {
                CqlValue::Duration {
                    months,
                    days,
                    nanos,
                } => crate::duration::DurationComponents {
                    months,
                    days,
                    nanos,
                },
                CqlValue::Null
                | CqlValue::Ascii(_)
                | CqlValue::Bigint(_)
                | CqlValue::Blob(_)
                | CqlValue::Boolean(_)
                | CqlValue::Counter(_)
                | CqlValue::Decimal { .. }
                | CqlValue::Double(_)
                | CqlValue::Float(_)
                | CqlValue::Int(_)
                | CqlValue::Timestamp(_)
                | CqlValue::Uuid(_)
                | CqlValue::Text(_)
                | CqlValue::Varint(_)
                | CqlValue::Timeuuid(_)
                | CqlValue::Inet(_)
                | CqlValue::Date(_)
                | CqlValue::Time(_)
                | CqlValue::Smallint(_)
                | CqlValue::Tinyint(_)
                | CqlValue::List(_)
                | CqlValue::Set(_)
                | CqlValue::Map(_)
                | CqlValue::Tuple(_)
                | CqlValue::Vector(_)
                | CqlValue::Udt(_)
                | CqlValue::Jsonb(_) => {
                    return Err(CqlError::Invalid("expected a duration offset".into()))
                }
            };
            match base_val {
                CqlValue::Timestamp(ms) => {
                    crate::duration::apply_to_timestamp_millis(ms, dur, *subtract)
                        .map(CqlValue::Timestamp)
                        .ok_or_else(|| CqlError::Invalid("timestamp arithmetic overflow".into()))
                }
                CqlValue::Date(d) => crate::duration::apply_to_date_days(d, dur, *subtract)
                    .map(CqlValue::Date)
                    .ok_or_else(|| CqlError::Invalid("date arithmetic overflow".into())),
                CqlValue::Null
                | CqlValue::Ascii(_)
                | CqlValue::Bigint(_)
                | CqlValue::Blob(_)
                | CqlValue::Boolean(_)
                | CqlValue::Counter(_)
                | CqlValue::Decimal { .. }
                | CqlValue::Double(_)
                | CqlValue::Float(_)
                | CqlValue::Int(_)
                | CqlValue::Uuid(_)
                | CqlValue::Text(_)
                | CqlValue::Varint(_)
                | CqlValue::Timeuuid(_)
                | CqlValue::Inet(_)
                | CqlValue::Time(_)
                | CqlValue::Smallint(_)
                | CqlValue::Tinyint(_)
                | CqlValue::Duration { .. }
                | CqlValue::List(_)
                | CqlValue::Set(_)
                | CqlValue::Map(_)
                | CqlValue::Tuple(_)
                | CqlValue::Vector(_)
                | CqlValue::Udt(_)
                | CqlValue::Jsonb(_) => Err(CqlError::Invalid(
                    "temporal arithmetic requires a date or timestamp base".into(),
                )),
            }
        }
    }
}

/// Milliseconds since the epoch named by CQL timestamp text, trying each
/// accepted form in turn: RFC 3339, `yyyy-mm-dd hh:mm:ss[.f]` with an offset,
/// the same without one (UTC), the `T`-separated forms, then a bare date
/// (midnight UTC). `None` when no form matches.
fn parse_timestamp_text_ms(s: &str) -> Option<i64> {
    use temporal::parse::{datetime_with_offset, naive_datetime, rfc3339};
    let with_offset = [formats::YMD_HMS_OFFSET, formats::YMD_HMS_FRAC_OFFSET];
    let naive = [
        formats::YMD_HMS_FRAC,
        formats::YMD_HMS,
        formats::YMD_T_HMS_FRAC,
        formats::YMD_T_HMS,
    ];
    let instant = rfc3339(s)
        .ok()
        .or_else(|| {
            with_offset
                .iter()
                .find_map(|f| datetime_with_offset(s, f).ok())
        })
        .or_else(|| naive.iter().find_map(|f| naive_datetime(s, f).ok()));
    if let Some(instant) = instant {
        return Some(instant.timestamp_millis());
    }
    let date = temporal::parse::date(s, formats::YMD).ok()?;
    Some(date.days_since_epoch() * 86_400_000)
}

/// Today's date as a Cassandra `date` value (days from the Unix epoch, offset by
/// `2^31`).
fn today_cql_date() -> u32 {
    let days = temporal::now().date().days_since_epoch();
    (days + (1i64 << 31)) as u32
}

/// Human-readable name for a CqlType (for error messages).
fn cql_type_name(t: &CqlType) -> &'static str {
    ferrosa_common::cql_type::names::kind_name(t)
}

/// CQL type display name suitable for `system_schema.types` `field_types`.
///
/// Produces lowercase CQL type names (e.g. `"text"`, `"int"`, `"list<text>"`,
/// `"map<text, int>"`, `"ks.typename"`).
pub fn cql_type_display_name(t: &CqlType) -> String {
    ferrosa_common::cql_type::names::display_name(t)
}

/// A UDT field's type as Cassandra writes it in `system_schema.types`
/// `field_types` (t_cdc02e9c).
///
/// Every field of a user type is frozen, so each collection, tuple and user
/// type is written `frozen<...>`, nested ones included:
/// `frozen<set<text>>`, `frozen<map<text, frozen<list<int>>>>`. A user type in
/// `owner_keyspace` is named without its keyspace (`frozen<address>`), one in
/// another keyspace with it. Scalars and vectors are written as they are.
pub fn udt_field_type_name(t: &CqlType, owner_keyspace: &str) -> String {
    let inner = |t: &CqlType| udt_field_type_name(t, owner_keyspace);
    match t {
        CqlType::List(e) => format!("frozen<list<{}>>", inner(e)),
        CqlType::Set(e) => format!("frozen<set<{}>>", inner(e)),
        CqlType::Map(k, v) => format!("frozen<map<{}, {}>>", inner(k), inner(v)),
        CqlType::Tuple(es) => {
            let es: Vec<String> = es.iter().map(inner).collect();
            format!("frozen<tuple<{}>>", es.join(", "))
        }
        CqlType::Udt { keyspace, name, .. } if keyspace == owner_keyspace => {
            format!("frozen<{name}>")
        }
        CqlType::Udt { keyspace, name, .. } => format!("frozen<{keyspace}.{name}>"),
        CqlType::Vector(e, dim) => format!("vector<{}, {dim}>", inner(e)),
        other => cql_type_display_name(other),
    }
}

// ---------------------------------------------------------------------------
// Function 2: parse_cql_type  (moved to ferrosa-row-bridge — D10 decoupling)
// ---------------------------------------------------------------------------
//
// The CQL type-name parser was extracted to the neutral `ferrosa-row-bridge`
// crate so `ferrosa-postgres` can reuse it without depending on `ferrosa-cql`.
// These thin wrappers preserve the original public paths
// (`ferrosa_cql::bridge::parse_cql_type[_in_keyspace]`) and map the bridge's
// `RowBridgeError` back to `CqlError::Invalid` — identical behaviour for the
// in-crate callers and the existing test suite.

/// Parse a CQL type name string (e.g. `"int"`, `"list<text>"`, `"frozen<map<text, int>>"`)
/// into a [`CqlType`].
///
/// `frozen<...>` is treated as transparent — the inner type is returned directly,
/// since `CqlType` does not represent frozen as a distinct concept.
pub fn parse_cql_type(s: &str) -> Result<CqlType, CqlError> {
    ferrosa_row_bridge::parse_cql_type(s).map_err(CqlError::from)
}

/// Parse a CQL type name string with schema context for UDT resolution.
///
/// Like [`parse_cql_type`] but also resolves user-defined type names by looking
/// them up in the schema registry for the given keyspace.
pub fn parse_cql_type_in_keyspace(
    s: &str,
    keyspace: &str,
    schema: &Schema,
) -> Result<CqlType, CqlError> {
    #[cfg(any(test, feature = "test-util"))]
    TYPE_NAME_PARSES.with(|n| n.set(n.get() + 1));
    ferrosa_row_bridge::parse_cql_type_in_keyspace(s, keyspace, schema).map_err(CqlError::from)
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    /// Test-only: schema type names parsed on this thread through
    /// [`parse_cql_type_in_keyspace`], the request path's only route to
    /// `ferrosa_common::cql_type::names::scalar_from_name`.
    static TYPE_NAME_PARSES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test-only: how many schema type names this thread has parsed through
/// [`parse_cql_type_in_keyspace`]. A prepared EXECUTE should parse none: its
/// column types are resolved once per prepared statement and schema version.
#[cfg(any(test, feature = "test-util"))]
pub fn type_name_parses_on_this_thread() -> u64 {
    TYPE_NAME_PARSES.with(std::cell::Cell::get)
}

// ---------------------------------------------------------------------------
// Function 2b: resolve_type_name
// ---------------------------------------------------------------------------

/// Resolve a [`CqlTypeName`] (from the parser AST) to a [`CqlType`], looking up
/// user-defined types in the schema registry.
///
/// Built-in types (text, int, etc.) are resolved directly. If a `Simple` name
/// doesn't match any built-in, the schema is checked for a UDT in the current
/// keyspace (or a fully-qualified `ks.typename`).
///
/// `frozen<...>` is treated as transparent — the inner type is returned directly.
pub fn resolve_type_name(
    type_name: &CqlTypeName,
    keyspace: &str,
    schema: &Schema,
) -> Result<CqlType, CqlError> {
    match type_name {
        CqlTypeName::Simple(name) => {
            // Try built-in types first via the existing TypeParser
            let lower = name.to_ascii_lowercase();
            if let Some(builtin) = resolve_builtin_type(&lower) {
                return Ok(builtin);
            }
            // Try UDT lookup — could be "other_ks.typename"
            if let Some(dot_pos) = name.find('.') {
                let ks = &name[..dot_pos];
                let tn = &name[dot_pos + 1..];
                if let Some(udt) = schema.get_type(ks, tn) {
                    return Ok(CqlType::Udt {
                        keyspace: udt.keyspace,
                        name: udt.name,
                        fields: udt.fields,
                    });
                }
            } else if let Some(udt) = schema.get_type(keyspace, name) {
                return Ok(CqlType::Udt {
                    keyspace: udt.keyspace,
                    name: udt.name,
                    fields: udt.fields,
                });
            }
            // Cassandra's wording, with the keyspace the name resolved in.
            let qualified = if name.contains('.') {
                name.clone()
            } else {
                format!("{keyspace}.{name}")
            };
            Err(CqlError::Invalid(format!("Unknown type {qualified}")))
        }
        CqlTypeName::Frozen(inner) => {
            // frozen is a storage hint, not a separate type
            resolve_type_name(inner, keyspace, schema)
        }
        CqlTypeName::List(inner) => Ok(CqlType::List(Box::new(resolve_type_name(
            inner, keyspace, schema,
        )?))),
        CqlTypeName::Set(inner) => Ok(CqlType::Set(Box::new(resolve_type_name(
            inner, keyspace, schema,
        )?))),
        CqlTypeName::Map(k, v) => Ok(CqlType::Map(
            Box::new(resolve_type_name(k, keyspace, schema)?),
            Box::new(resolve_type_name(v, keyspace, schema)?),
        )),
        CqlTypeName::Tuple(elems) => {
            let resolved: Result<Vec<_>, _> = elems
                .iter()
                .map(|e| resolve_type_name(e, keyspace, schema))
                .collect();
            Ok(CqlType::Tuple(resolved?))
        }
        CqlTypeName::Vector(elem, dim) => Ok(CqlType::Vector(
            Box::new(resolve_type_name(elem, keyspace, schema)?),
            *dim,
        )),
    }
}

/// Try to resolve a lowercase type name to a built-in CQL type.
fn resolve_builtin_type(name: &str) -> Option<CqlType> {
    ferrosa_common::cql_type::names::scalar_from_name(name)
}

// ---------------------------------------------------------------------------
// Function 6: partition_to_rows  (moved to ferrosa-row-bridge — D10 decoupling)
// ---------------------------------------------------------------------------
//
// The `Partition` -> row decomposition (column ordering + tombstone/TTL
// skipping) was extracted to the neutral `ferrosa-row-bridge` crate so the
// Postgres front-end reuses the *exact same* path (no risk of divergent row
// ordering). Re-exported here at the original public paths
// (`ferrosa_cql::bridge::partition_to_rows[_with_storage_mapping|_with_clustering]`,
// the visitor variant, and `write_partition_raw_rows_with_storage_mapping`) so
// in-crate callers, `router.rs`, and the existing test suite need no changes.
// `decode_value` (used internally below) maps RowBridgeError back to CqlError
// via the `crate::types::decode_value` wrapper.
pub use ferrosa_row_bridge::{
    build_decorated_key, build_decorated_key_owned, build_delete_row, build_row, column_projection,
    consume_partition_rows_with_clustering, decode_clustering, decode_pk, encode_clustering,
    partition_to_rows, partition_to_rows_with_clustering, partition_to_rows_with_storage_mapping,
    projected_column_raw_encodable, visit_partition_rows_with_clustering,
    write_partition_raw_rows_projected, write_partition_raw_rows_with_storage_mapping,
    RowDecodeError, RowKey,
};

// ---------------------------------------------------------------------------
// Function 7: CellMeta and partition_to_rows_with_metadata
// ---------------------------------------------------------------------------

/// Cell metadata for `writetime()` and `TTL()` CQL functions.
///
/// Each entry corresponds to a column in the output row:
/// - `timestamp`: cell timestamp in microseconds since epoch (`i64::MIN` for PK/CK/missing).
/// - `ttl`: TTL in seconds as originally set (0 = no TTL).
#[derive(Debug, Clone)]
pub struct CellMeta {
    pub timestamp: i64,
    pub ttl: i32,
}

impl CellMeta {
    /// Sentinel: no metadata available (PK/CK columns, missing cells).
    pub const NONE: CellMeta = CellMeta {
        timestamp: i64::MIN,
        ttl: 0,
    };
}

/// Decoded rows plus per-cell metadata parallel to them.
pub type RowsWithMeta = (Vec<Vec<Option<CqlValue>>>, Vec<Vec<CellMeta>>);

/// Like [`partition_to_rows`], but also returns per-cell metadata (timestamp, TTL)
/// needed by `writetime()` and `TTL()` CQL functions.
///
/// Returns `(rows, metadata)` where each entry in `metadata` is a
/// `Vec<CellMeta>` parallel to the corresponding row.
pub fn partition_to_rows_with_metadata(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
) -> Result<RowsWithMeta, RowDecodeError> {
    let pk_set: std::collections::HashSet<usize> = pk_columns.iter().copied().collect();
    let ck_set: std::collections::HashSet<usize> = ck_columns.iter().copied().collect();
    let storage_to_table: Vec<usize> = (0..column_names.len())
        .filter(|i| !pk_set.contains(i) && !ck_set.contains(i))
        .collect();

    partition_to_rows_with_metadata_storage_mapping(
        partition,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        &storage_to_table,
    )
}

pub fn partition_to_rows_with_metadata_storage_mapping(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
) -> Result<RowsWithMeta, RowDecodeError> {
    let mut result = Vec::new();
    let mut meta_result = Vec::new();

    let pk_values = decode_pk(&partition.key, pk_columns.len());
    let now_secs = i32::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    )
    .unwrap_or(i32::MAX);

    for row in &partition.rows {
        if !row.deletion.is_live() {
            let del_ts = row.deletion.marked_for_delete_at;
            let liveness_supersedes = row.primary_key_liveness.timestamp > del_ts;
            let any_cell_supersedes = row.cells.iter().any(|(_, cell)| cell.timestamp > del_ts);
            if !liveness_supersedes && !any_cell_supersedes {
                continue;
            }
        }

        let mut output_row: Vec<Option<CqlValue>> = vec![None; column_names.len()];
        let mut meta_row: Vec<CellMeta> = vec![CellMeta::NONE; column_names.len()];

        for (i, &col_idx) in pk_columns.iter().enumerate() {
            if col_idx < column_types.len() {
                if let Some(bytes) = pk_values.get(i) {
                    let val = decode_value(&column_types[col_idx], bytes)
                        .map_err(|e| corrupt_cell(column_names, col_idx, &partition.key, e))?;
                    output_row[col_idx] = Some(val);
                }
            }
        }

        let ck_values = decode_clustering(&row.clustering, ck_columns.len());
        for (i, &col_idx) in ck_columns.iter().enumerate() {
            if col_idx < column_types.len() {
                if let Some(bytes) = ck_values.get(i) {
                    let val = decode_value(&column_types[col_idx], bytes)
                        .map_err(|e| corrupt_cell(column_names, col_idx, &partition.key, e))?;
                    output_row[col_idx] = Some(val);
                }
            }
        }

        // Group cells by their table column index. A simple (scalar) column has
        // exactly one cell (path = None). A complex (collection) column has many
        // cells sharing one column index, each distinguished by a per-element
        // path (set element / map key / list TimeUUID) — the CRDT encoding from
        // t_83c4f093. Those must be ASSEMBLED into a single collection value, not
        // decoded cell-by-cell as if each were the whole column.
        let mut cells_by_col: std::collections::BTreeMap<usize, Vec<&ferrosa_common::CellValue>> =
            std::collections::BTreeMap::new();
        // The partition's static cells are part of every row, as in the
        // primary SELECT decoder (`ferrosa_row_bridge::overlay_static_cells`).
        let overlaid;
        let row_cells: &mut dyn Iterator<Item = (&u16, &ferrosa_common::CellValue)> =
            match partition.static_row.as_ref() {
                Some(static_row) if !static_row.cells.is_empty() => {
                    overlaid = ferrosa_row_bridge::overlay_static_cells(static_row, row);
                    &mut overlaid.iter().map(|((idx, _), cell)| (idx, *cell))
                }
                _ => &mut row.cells.iter().map(|(idx, cell)| (idx, cell)),
            };
        for (col_index, cell) in row_cells {
            let storage_idx = *col_index as usize;
            let table_idx = match storage_to_table.get(storage_idx) {
                Some(&idx) => idx,
                None => continue,
            };
            if table_idx < column_types.len() {
                cells_by_col.entry(table_idx).or_default().push(cell);
            }
        }

        for (table_idx, cells) in cells_by_col {
            // Column metadata carries the newest cell's timestamp/ttl.
            let newest = cells
                .iter()
                .copied()
                .max_by_key(|c| c.timestamp)
                .expect("grouped column has at least one cell");
            meta_row[table_idx] = CellMeta {
                timestamp: newest.timestamp,
                ttl: newest.ttl,
            };

            // Value assembly is shared with the primary SELECT read path so the
            // two cannot diverge (complex → reconcile-by-path + assemble; simple
            // → newest live cell; legacy whole-value collection decodes whole).
            output_row[table_idx] = crate::collection_cells::assemble_column_cells(
                &column_types[table_idx],
                &cells,
                now_secs,
            )
            .map_err(|e| corrupt_cell(column_names, table_idx, &partition.key, e))?;
        }

        result.push(output_row);
        meta_result.push(meta_row);
    }

    Ok((result, meta_result))
}

/// A corrupt cell fails the read (CQL-Tcf7ca2cc); it is never returned as NULL.
fn corrupt_cell(
    column_names: &[String],
    table_idx: usize,
    key: &ferrosa_common::DecoratedKey,
    reason: impl std::fmt::Display + ferrosa_row_bridge::HasJsonbFault,
) -> RowDecodeError {
    let column = column_names
        .get(table_idx)
        .map(String::as_str)
        .unwrap_or("?");
    tracing::error!(column, error = %reason, "corrupt cell: failing the read");
    RowDecodeError::new(column, key.key.as_bytes(), reason.to_string())
        .with_jsonb_fault(reason.fault().cloned())
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

pub(crate) fn build_clustering_key(values: &[CqlValue]) -> Vec<u8> {
    encode_clustering(values)
}

// ---------------------------------------------------------------------------
// toJson() — CQL value to Cassandra-compatible JSON string
// ---------------------------------------------------------------------------

/// Convert a [`CqlValue`] to its Cassandra-compatible JSON string representation.
///
/// This implements the CQL `toJson()` built-in function. The output format matches
/// Apache Cassandra's `toJson()` behaviour:
///
/// - Integers, floats, booleans -> JSON scalars
/// - Strings, UUIDs, timestamps, IPs -> quoted JSON strings
/// - Collections (list, set, map) -> JSON arrays/objects
/// - Null -> `"null"`
pub fn cql_value_to_json(value: &CqlValue) -> String {
    match value {
        CqlValue::Null => "null".to_string(),

        // Numeric scalars — unquoted
        CqlValue::Int(n) => n.to_string(),
        CqlValue::Bigint(n) | CqlValue::Counter(n) | CqlValue::Timestamp(n) => n.to_string(),
        CqlValue::Smallint(n) => n.to_string(),
        CqlValue::Tinyint(n) => n.to_string(),
        CqlValue::Float(bits) => {
            let f = f32::from_bits(*bits);
            format_json_float_f32(f)
        }
        CqlValue::Double(bits) => {
            let f = f64::from_bits(*bits);
            format_json_float_f64(f)
        }
        CqlValue::Varint(n) => n.to_string(),
        CqlValue::Decimal { scale, unscaled } => {
            if *scale <= 0 {
                let factor = BigInt::from(10).pow((-*scale) as u32);
                (unscaled * factor).to_string()
            } else {
                let s = unscaled.to_string();
                let is_negative = s.starts_with('-');
                let digits = if is_negative { &s[1..] } else { &s };
                let scale_usize = *scale as usize;
                if digits.len() <= scale_usize {
                    let zeros = scale_usize - digits.len();
                    let prefix = if is_negative { "-0." } else { "0." };
                    format!("{}{}{}", prefix, "0".repeat(zeros), digits)
                } else {
                    let split_at = digits.len() - scale_usize;
                    let prefix = if is_negative { "-" } else { "" };
                    format!(
                        "{}{}{}{}",
                        prefix,
                        &digits[..split_at],
                        if scale_usize > 0 { "." } else { "" },
                        &digits[split_at..],
                    )
                }
            }
        }
        CqlValue::Date(d) => {
            // CQL Date is days since epoch (0x80000000 = 1970-01-01)
            let days_from_epoch = (*d as i64) - 0x8000_0000_i64;
            format!("\"1970-01-01+{}days\"", days_from_epoch)
        }
        CqlValue::Time(nanos) => {
            let total_secs = *nanos / 1_000_000_000;
            let h = total_secs / 3600;
            let m = (total_secs % 3600) / 60;
            let s = total_secs % 60;
            let ns = *nanos % 1_000_000_000;
            if ns == 0 {
                format!("\"{:02}:{:02}:{:02}\"", h, m, s)
            } else {
                format!("\"{:02}:{:02}:{:02}.{:09}\"", h, m, s, ns)
            }
        }
        CqlValue::Duration {
            months,
            days,
            nanos,
        } => {
            format!("\"{}mo{}d{}ns\"", months, days, nanos)
        }

        // Boolean — unquoted
        CqlValue::Boolean(b) => {
            if *b {
                "true".to_string()
            } else {
                "false".to_string()
            }
        }

        // Strings — JSON-escaped and quoted
        CqlValue::Ascii(s) | CqlValue::Text(s) => json_escape_string(s),

        // UUID/Timeuuid — quoted
        CqlValue::Uuid(u) | CqlValue::Timeuuid(u) => format!("\"{}\"", u),

        // Inet — quoted
        CqlValue::Inet(ip) => format!("\"{}\"", ip),

        // Blob — quoted hex
        CqlValue::Blob(b) => {
            let mut out = String::with_capacity(b.len() * 2 + 4);
            out.push_str("\"0x");
            crate::hex::push_lower(&mut out, b);
            out.push('"');
            out
        }

        // List and Set — JSON array
        CqlValue::List(items) | CqlValue::Set(items) => {
            let elements: Vec<String> = items.iter().map(cql_value_to_json).collect();
            format!("[{}]", elements.join(", "))
        }

        // Map — JSON object
        CqlValue::Map(entries) => {
            let pairs: Vec<String> = entries
                .iter()
                .map(|(k, v)| {
                    let key_str = cql_value_to_json_key(k);
                    let val_str = cql_value_to_json(v);
                    format!("{}: {}", key_str, val_str)
                })
                .collect();
            format!("{{{}}}", pairs.join(", "))
        }

        // Tuple — JSON array
        CqlValue::Tuple(elements) => {
            let items: Vec<String> = elements
                .iter()
                .map(|opt| match opt {
                    Some(v) => cql_value_to_json(v),
                    None => "null".to_string(),
                })
                .collect();
            format!("[{}]", items.join(", "))
        }

        // Vector — JSON array of floats
        CqlValue::Vector(bits) => {
            let elements: Vec<String> = bits
                .iter()
                .map(|b| format_json_float_f32(f32::from_bits(*b)))
                .collect();
            format!("[{}]", elements.join(", "))
        }

        // jsonb — the document itself (already JSON text). A print failure
        // means the validated cell is corrupt in memory; it is logged and the
        // output is visibly not JSON rather than a plausible value.
        CqlValue::Jsonb(j) => ferrosa_common::jsonb_canonical_text(j).unwrap_or_else(|e| {
            tracing::error!(error = %e, "toJson: jsonb cell failed to print");
            format!("\"<jsonb print error: {e}>\"")
        }),

        // UDT — JSON object
        CqlValue::Udt(fields) => {
            let pairs: Vec<String> = fields
                .iter()
                .map(|(name, opt)| {
                    let val_str = match opt {
                        Some(v) => cql_value_to_json(v),
                        None => "null".to_string(),
                    };
                    format!("{}: {}", json_escape_string(name), val_str)
                })
                .collect();
            format!("{{{}}}", pairs.join(", "))
        }
    }
}

/// Format a map key as a JSON string key. All keys are quoted strings.
fn cql_value_to_json_key(value: &CqlValue) -> String {
    match value {
        CqlValue::Ascii(s) | CqlValue::Text(s) => json_escape_string(s),
        // Unreachable for valid schemas (D21 bans jsonb map keys); quoted and
        // escaped so a stray one still yields valid JSON.
        CqlValue::Jsonb(_) => json_escape_string(&cql_value_to_json(value)),
        other @ (CqlValue::Null
        | CqlValue::Bigint(_)
        | CqlValue::Blob(_)
        | CqlValue::Boolean(_)
        | CqlValue::Counter(_)
        | CqlValue::Decimal { .. }
        | CqlValue::Double(_)
        | CqlValue::Float(_)
        | CqlValue::Int(_)
        | CqlValue::Timestamp(_)
        | CqlValue::Uuid(_)
        | CqlValue::Varint(_)
        | CqlValue::Timeuuid(_)
        | CqlValue::Inet(_)
        | CqlValue::Date(_)
        | CqlValue::Time(_)
        | CqlValue::Smallint(_)
        | CqlValue::Tinyint(_)
        | CqlValue::Duration { .. }
        | CqlValue::List(_)
        | CqlValue::Set(_)
        | CqlValue::Map(_)
        | CqlValue::Tuple(_)
        | CqlValue::Vector(_)
        | CqlValue::Udt(_)) => {
            let rendered = cql_value_to_json(other);
            if rendered.starts_with('"') && rendered.ends_with('"') {
                rendered
            } else {
                format!("\"{}\"", rendered)
            }
        }
    }
}

/// JSON-escape a string and wrap it in double quotes.
fn json_escape_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Format f32 for JSON output.
fn format_json_float_f32(f: f32) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        };
    }
    let s = format!("{}", f);
    if s.contains('.') || s.contains('E') || s.contains('e') {
        s
    } else {
        format!("{}.0", s)
    }
}

/// Format f64 for JSON output.
fn format_json_float_f64(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        };
    }
    let s = format!("{}", f);
    if s.contains('.') || s.contains('E') || s.contains('e') {
        s
    } else {
        format!("{}.0", s)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    // Encoders moved to ferrosa-row-bridge (re-exported above); the tests below
    // still reference these directly.
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_row_bridge::encode_value;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    #[test]
    fn term_int_to_cql_int() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Int).unwrap();
        assert_eq!(val, CqlValue::Int(42));
    }

    #[test]
    fn term_int_overflow_rejected() {
        let result = term_to_cql_value(&Term::IntegerLiteral(i64::MAX), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_int_to_cql_bigint() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Bigint).unwrap();
        assert_eq!(val, CqlValue::Bigint(42));
    }

    #[test]
    fn term_string_to_text() {
        let val =
            term_to_cql_value(&Term::StringLiteral("hello".into()), &CqlType::Varchar).unwrap();
        assert_eq!(val, CqlValue::Text("hello".into()));
    }

    #[test]
    fn term_type_mismatch() {
        let result = term_to_cql_value(&Term::StringLiteral("hello".into()), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_null_any_type() {
        assert_eq!(
            term_to_cql_value(&Term::Null, &CqlType::Int).unwrap(),
            CqlValue::Null
        );
    }

    #[test]
    fn term_list_literal() {
        let term = Term::ListLiteral(vec![Term::IntegerLiteral(1), Term::IntegerLiteral(2)]);
        let val = term_to_cql_value(&term, &CqlType::List(Box::new(CqlType::Int))).unwrap();
        assert_eq!(
            val,
            CqlValue::List(vec![CqlValue::Int(1), CqlValue::Int(2)])
        );
    }

    #[test]
    fn term_smallint_overflow() {
        let result = term_to_cql_value(&Term::IntegerLiteral(40000), &CqlType::Smallint);
        assert!(result.is_err());
    }

    #[test]
    fn term_tinyint_overflow() {
        let result = term_to_cql_value(&Term::IntegerLiteral(200), &CqlType::Tinyint);
        assert!(result.is_err());
    }

    #[test]
    fn term_float_overflow() {
        // f64 value that is finite but out of f32 range
        let result = term_to_cql_value(&Term::FloatLiteral(f64::MAX), &CqlType::Float);
        assert!(result.is_err());
    }

    #[test]
    fn term_float_ok() {
        let val = term_to_cql_value(&Term::FloatLiteral(3.125), &CqlType::Float).unwrap();
        if let CqlValue::Float(bits) = val {
            let f = f32::from_bits(bits);
            assert!((f - 3.125f32).abs() < 1e-6);
        } else {
            panic!("expected Float");
        }
    }

    #[test]
    fn term_double_ok() {
        let val = term_to_cql_value(&Term::FloatLiteral(3.125), &CqlType::Double).unwrap();
        assert_eq!(val, CqlValue::Double(3.125f64.to_bits()));
    }

    #[test]
    fn term_bool_ok() {
        let val = term_to_cql_value(&Term::BoolLiteral(true), &CqlType::Boolean).unwrap();
        assert_eq!(val, CqlValue::Boolean(true));
    }

    #[test]
    fn term_uuid_ok() {
        let u = uuid::Uuid::new_v4();
        let val = term_to_cql_value(&Term::UuidLiteral(u), &CqlType::Uuid).unwrap();
        assert_eq!(val, CqlValue::Uuid(u));
    }

    #[test]
    fn term_timeuuid_ok() {
        let u = uuid::Uuid::new_v4();
        let val = term_to_cql_value(&Term::UuidLiteral(u), &CqlType::Timeuuid).unwrap();
        assert_eq!(val, CqlValue::Timeuuid(u));
    }

    /// Regression for the memtable-flush wedge: `now()` bound into a
    /// `timeuuid` column slot must produce a 16-byte v1 TimeUUID, not an
    /// 8-byte millisecond Timestamp. Before the fix, the function returned
    /// `CqlValue::Timestamp(i64)` regardless of the target type, and the
    /// 8-byte cell would land in the memtable and wedge every subsequent
    /// flush. See specs/in-process/bug-memtable-flush-wedge-truncated-
    /// timeuuid-from-now-function.md.
    #[test]
    fn now_into_timeuuid_column_produces_v1_timeuuid() {
        let term = Term::FunctionCall {
            keyspace: None,
            name: "now".into(),
            args: vec![],
        };
        let val = term_to_cql_value(&term, &CqlType::Timeuuid).unwrap();
        match val {
            CqlValue::Timeuuid(u) => {
                let bytes = u.as_bytes();
                assert_eq!(bytes.len(), 16, "TimeUUID must be 16 raw bytes");
                // Version-1 UUID: high 4 bits of byte 6 == 0x10.
                assert_eq!(
                    bytes[6] & 0xF0,
                    0x10,
                    "now() must produce a version-1 UUID, got version {}",
                    bytes[6] >> 4
                );
            }
            other => panic!("expected CqlValue::Timeuuid, got {other:?}"),
        }
    }

    #[test]
    fn duration_literal_and_temporal_arithmetic_eval() {
        // A duration literal resolves to CqlValue::Duration.
        let d = Term::Duration {
            months: 1,
            days: 2,
            nanos: 3,
        };
        assert_eq!(
            term_to_cql_value(&d, &CqlType::Duration).unwrap(),
            CqlValue::Duration {
                months: 1,
                days: 2,
                nanos: 3
            }
        );

        // timestamp − 2 days: 2017-01-03 → 2017-01-01.
        let base_ms = 1_483_401_600_000i64; // 2017-01-03T00:00:00Z
        let arith = Term::TemporalArithmetic {
            base: Box::new(Term::IntegerLiteral(base_ms)),
            subtract: true,
            offset: Box::new(Term::Duration {
                months: 0,
                days: 2,
                nanos: 0,
            }),
        };
        match term_to_cql_value(&arith, &CqlType::Timestamp).unwrap() {
            CqlValue::Timestamp(ms) => assert_eq!(ms, base_ms - 2 * 86_400_000),
            other => panic!("expected Timestamp, got {other:?}"),
        }

        // date − 2 days: '2017-01-03' → '2017-01-01'.
        let arith = Term::TemporalArithmetic {
            base: Box::new(Term::StringLiteral("2017-01-03".into())),
            subtract: true,
            offset: Box::new(Term::Duration {
                months: 0,
                days: 2,
                nanos: 0,
            }),
        };
        let expected =
            term_to_cql_value(&Term::StringLiteral("2017-01-01".into()), &CqlType::Date).unwrap();
        assert_eq!(term_to_cql_value(&arith, &CqlType::Date).unwrap(), expected);
    }

    /// `now()` encodes to exactly 16 bytes when bound into a TimeUUID
    /// column. This is the byte-for-byte invariant the memtable+SSTable
    /// writer relies on (TimeUUIDType is fixed-width 16).
    #[test]
    fn now_into_timeuuid_encodes_to_16_bytes() {
        let term = Term::FunctionCall {
            keyspace: None,
            name: "now".into(),
            args: vec![],
        };
        let val = term_to_cql_value(&term, &CqlType::Timeuuid).unwrap();
        let bytes = encode_value(&val);
        assert_eq!(
            bytes.len(),
            16,
            "now() into a timeuuid column must encode to 16 bytes, \
             got {} bytes (this is the memtable-flush wedge)",
            bytes.len()
        );
    }

    #[test]
    fn term_blob_ok() {
        let val = term_to_cql_value(&Term::BlobLiteral(vec![0xDE, 0xAD]), &CqlType::Blob).unwrap();
        assert_eq!(val, CqlValue::Blob(vec![0xDE, 0xAD].into()));
    }

    #[test]
    fn term_inet_ok() {
        let val =
            term_to_cql_value(&Term::StringLiteral("127.0.0.1".into()), &CqlType::Inet).unwrap();
        assert_eq!(val, CqlValue::Inet("127.0.0.1".parse::<IpAddr>().unwrap()));
    }

    #[test]
    fn term_inet_invalid() {
        let result = term_to_cql_value(&Term::StringLiteral("not-an-ip".into()), &CqlType::Inet);
        assert!(result.is_err());
    }

    #[test]
    fn term_set_literal() {
        let term = Term::SetLiteral(vec![Term::IntegerLiteral(1), Term::IntegerLiteral(2)]);
        let val = term_to_cql_value(&term, &CqlType::Set(Box::new(CqlType::Int))).unwrap();
        assert_eq!(val, CqlValue::Set(vec![CqlValue::Int(1), CqlValue::Int(2)]));
    }

    #[test]
    fn term_map_literal() {
        let term = Term::MapLiteral(vec![(
            Term::StringLiteral("key".into()),
            Term::IntegerLiteral(42),
        )]);
        let val = term_to_cql_value(
            &term,
            &CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int)),
        )
        .unwrap();
        assert_eq!(
            val,
            CqlValue::Map(vec![(CqlValue::Text("key".into()), CqlValue::Int(42))])
        );
    }

    #[test]
    fn term_tuple_literal() {
        let term = Term::TupleLiteral(vec![Term::IntegerLiteral(1)]);
        let val = term_to_cql_value(&term, &CqlType::Tuple(vec![CqlType::Int, CqlType::Varchar]))
            .unwrap();
        // Second element should be None since the tuple literal only has one item
        assert_eq!(val, CqlValue::Tuple(vec![Some(CqlValue::Int(1)), None]));
    }

    #[test]
    fn term_bind_marker_rejected() {
        let result = term_to_cql_value(&Term::BindMarker(None), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_int_to_timestamp() {
        let val =
            term_to_cql_value(&Term::IntegerLiteral(1710000000), &CqlType::Timestamp).unwrap();
        assert_eq!(val, CqlValue::Timestamp(1710000000));
    }

    /// Bug C regression: an out-of-range integer literal written into a
    /// `timestamp` column must be rejected at the write boundary. Before the
    /// fix, `INSERT ... VALUES (<huge i64>)` was accepted verbatim, producing an
    /// on-disk cell whose millis decode to a date far outside the representable
    /// range (observed forensically as days=-1917935064), crashing client
    /// `SELECT *` decode. A timestamp column must never hold such a value.
    #[test]
    fn term_out_of_range_integer_timestamp_is_rejected() {
        // Value whose /86_400_000 == -1917935064 days — the exact corruption
        // signature seen on disk. Far outside the representable calendar range.
        let corrupt_ms: i64 = -1917935064i64 * 86_400_000;
        let err = term_to_cql_value(&Term::IntegerLiteral(corrupt_ms), &CqlType::Timestamp)
            .expect_err("out-of-range timestamp integer literal must be rejected");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("timestamp") && msg.contains("range"),
            "error should name the timestamp range violation, got: {msg}"
        );

        // i64::MAX and i64::MIN are the extreme corruption cases.
        assert!(
            term_to_cql_value(&Term::IntegerLiteral(i64::MAX), &CqlType::Timestamp).is_err(),
            "i64::MAX must be rejected as a timestamp"
        );
        assert!(
            term_to_cql_value(&Term::IntegerLiteral(i64::MIN), &CqlType::Timestamp).is_err(),
            "i64::MIN must be rejected as a timestamp"
        );
    }

    /// In-range timestamps (including epoch boundaries and a plausible modern
    /// millisecond value) must still be accepted after the fix.
    #[test]
    fn term_in_range_integer_timestamp_is_accepted() {
        for ms in [
            0i64,
            1_710_000_000_000,
            -1_000,
            TIMESTAMP_MIN_MS,
            TIMESTAMP_MAX_MS,
        ] {
            let val = term_to_cql_value(&Term::IntegerLiteral(ms), &CqlType::Timestamp)
                .unwrap_or_else(|e| panic!("in-range timestamp {ms} rejected: {e:?}"));
            assert_eq!(val, CqlValue::Timestamp(ms));
        }
    }

    /// Bug C regression on the bind-marker path: a prepared-statement bound
    /// value carrying 8 raw bytes for a `timestamp` column must also be
    /// range-validated, not decoded verbatim into an unrepresentable value.
    #[test]
    fn bound_out_of_range_timestamp_blob_is_rejected() {
        let corrupt_ms: i64 = -1917935064i64 * 86_400_000;
        let bytes = corrupt_ms.to_be_bytes().to_vec();
        let err = term_to_cql_value(&Term::BlobLiteral(bytes), &CqlType::Timestamp)
            .expect_err("out-of-range bound timestamp blob must be rejected");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("timestamp") && msg.contains("range"),
            "error should name the timestamp range violation, got: {msg}"
        );
    }

    /// The hardcoded representable-range bounds must track the calendar's
    /// millisecond limits so validation never rejects a value a client could
    /// legitimately decode, nor accepts one it cannot.
    #[test]
    fn timestamp_bounds_match_the_calendar_range() {
        use ferrosa_common::temporal::{Date, DateTime, MAX_YEAR, MIN_YEAR};
        let first = Date::from_ymd(i64::from(MIN_YEAR), 1, 1).unwrap();
        let last = Date::from_ymd(i64::from(MAX_YEAR), 12, 31).unwrap();
        assert_eq!(TIMESTAMP_MIN_MS, first.days_since_epoch() * 86_400_000);
        assert_eq!(
            TIMESTAMP_MAX_MS,
            (last.days_since_epoch() + 1) * 86_400_000 - 1
        );
        assert!(DateTime::from_timestamp_millis(TIMESTAMP_MIN_MS).is_some());
        assert!(DateTime::from_timestamp_millis(TIMESTAMP_MAX_MS).is_some());
        assert!(DateTime::from_timestamp_millis(TIMESTAMP_MIN_MS - 1).is_none());
        assert!(DateTime::from_timestamp_millis(TIMESTAMP_MAX_MS + 1).is_none());
    }

    /// A well-formed bound timestamp blob still decodes.
    #[test]
    fn bound_in_range_timestamp_blob_is_accepted() {
        let ms: i64 = 1_710_000_000_000;
        let val = term_to_cql_value(
            &Term::BlobLiteral(ms.to_be_bytes().to_vec()),
            &CqlType::Timestamp,
        )
        .expect("in-range bound timestamp blob must be accepted");
        assert_eq!(val, CqlValue::Timestamp(ms));
    }

    #[test]
    fn term_to_timestamp_of_now_evaluates_to_timestamp() {
        // Regression: INSERT ... VALUES (toTimestamp(now())) into a `timestamp`
        // column previously failed with "type mismatch: now() returns timeuuid,
        // but column expects timestamp" because the inner `now()` was evaluated
        // with target=Timestamp instead of Timeuuid.
        let term = Term::FunctionCall {
            name: "toTimestamp".into(),
            args: vec![Term::FunctionCall {
                name: "now".into(),
                args: vec![],
                keyspace: None,
            }],
            keyspace: None,
        };
        let val = term_to_cql_value(&term, &CqlType::Timestamp).unwrap();
        let CqlValue::Timestamp(millis) = val else {
            panic!("expected Timestamp, got {val:?}");
        };
        let now_ms = ferrosa_common::temporal::now().timestamp_millis();
        let diff = (millis - now_ms).abs();
        assert!(
            diff < 5_000,
            "toTimestamp(now()) should be within 5s of now, diff={diff}ms"
        );
    }

    #[test]
    fn term_int_to_counter() {
        let val = term_to_cql_value(&Term::IntegerLiteral(99), &CqlType::Counter).unwrap();
        assert_eq!(val, CqlValue::Counter(99));
    }

    #[test]
    fn term_string_to_ascii() {
        let val = term_to_cql_value(&Term::StringLiteral("hello".into()), &CqlType::Ascii).unwrap();
        assert_eq!(val, CqlValue::Ascii("hello".into()));
    }

    #[test]
    fn empty_map_literal_coerces_to_empty_set() {
        // CQL `{}` is parsed as MapLiteral([]) but should coerce to an empty set
        // when the target column type is set<T>.
        let term = Term::MapLiteral(vec![]);
        let val = term_to_cql_value(&term, &CqlType::Set(Box::new(CqlType::Varchar))).unwrap();
        assert_eq!(val, CqlValue::Set(vec![]));
    }

    #[test]
    fn nonempty_map_literal_rejected_for_set() {
        // A non-empty map literal cannot be coerced to a set — the ambiguity only
        // applies to the empty `{}` form.
        let term = Term::MapLiteral(vec![(
            Term::StringLiteral("k".into()),
            Term::StringLiteral("v".into()),
        )]);
        let result = term_to_cql_value(&term, &CqlType::Set(Box::new(CqlType::Varchar)));
        assert!(result.is_err());
    }

    // --- parse_cql_type tests ---

    #[test]
    fn parse_simple_type() {
        assert_eq!(parse_cql_type("text").unwrap(), CqlType::Varchar);
        assert_eq!(parse_cql_type("int").unwrap(), CqlType::Int);
    }

    #[test]
    fn parse_all_simple_types() {
        assert_eq!(parse_cql_type("varchar").unwrap(), CqlType::Varchar);
        assert_eq!(parse_cql_type("bigint").unwrap(), CqlType::Bigint);
        assert_eq!(parse_cql_type("smallint").unwrap(), CqlType::Smallint);
        assert_eq!(parse_cql_type("tinyint").unwrap(), CqlType::Tinyint);
        assert_eq!(parse_cql_type("float").unwrap(), CqlType::Float);
        assert_eq!(parse_cql_type("double").unwrap(), CqlType::Double);
        assert_eq!(parse_cql_type("boolean").unwrap(), CqlType::Boolean);
        assert_eq!(parse_cql_type("blob").unwrap(), CqlType::Blob);
        assert_eq!(parse_cql_type("uuid").unwrap(), CqlType::Uuid);
        assert_eq!(parse_cql_type("timeuuid").unwrap(), CqlType::Timeuuid);
        assert_eq!(parse_cql_type("timestamp").unwrap(), CqlType::Timestamp);
        assert_eq!(parse_cql_type("inet").unwrap(), CqlType::Inet);
        assert_eq!(parse_cql_type("ascii").unwrap(), CqlType::Ascii);
        assert_eq!(parse_cql_type("counter").unwrap(), CqlType::Counter);
        assert_eq!(parse_cql_type("varint").unwrap(), CqlType::Varint);
        assert_eq!(parse_cql_type("decimal").unwrap(), CqlType::Decimal);
        assert_eq!(parse_cql_type("date").unwrap(), CqlType::Date);
        assert_eq!(parse_cql_type("time").unwrap(), CqlType::Time);
    }

    #[test]
    fn parse_collection_type() {
        assert_eq!(
            parse_cql_type("list<int>").unwrap(),
            CqlType::List(Box::new(CqlType::Int))
        );
    }

    #[test]
    fn parse_set_type() {
        assert_eq!(
            parse_cql_type("set<text>").unwrap(),
            CqlType::Set(Box::new(CqlType::Varchar))
        );
    }

    #[test]
    fn parse_map_type() {
        assert_eq!(
            parse_cql_type("map<text, int>").unwrap(),
            CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int))
        );
    }

    #[test]
    fn parse_nested_type() {
        assert_eq!(
            parse_cql_type("map<text, list<int>>").unwrap(),
            CqlType::Map(
                Box::new(CqlType::Varchar),
                Box::new(CqlType::List(Box::new(CqlType::Int)))
            )
        );
    }

    #[test]
    fn parse_tuple_type() {
        assert_eq!(
            parse_cql_type("tuple<int, text>").unwrap(),
            CqlType::Tuple(vec![CqlType::Int, CqlType::Varchar])
        );
    }

    #[test]
    fn parse_frozen_type() {
        assert_eq!(
            parse_cql_type("frozen<map<text, int>>").unwrap(),
            CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int))
        );
    }

    #[test]
    fn parse_frozen_list() {
        assert_eq!(
            parse_cql_type("frozen<list<int>>").unwrap(),
            CqlType::List(Box::new(CqlType::Int))
        );
    }

    #[test]
    fn parse_unknown_type_rejected() {
        assert!(parse_cql_type("nosuchtype").is_err());
    }

    #[test]
    fn parse_type_with_whitespace() {
        assert_eq!(
            parse_cql_type("  map < text , int > ").unwrap(),
            CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int))
        );
    }

    // --- build_decorated_key tests ---

    #[test]
    fn oracle_large_integer_has_no_float_round_trip() {
        for raw in [
            "123456789012345678901234567890",
            "-123456789012345678901234567890",
        ] {
            let term = crate::parser::parse_term(raw).unwrap();
            assert_eq!(
                term_to_cql_value(&term, &CqlType::Varint).unwrap(),
                CqlValue::Varint(raw.parse().unwrap())
            );
            assert_eq!(
                term_to_cql_value(&term, &CqlType::Double).unwrap(),
                CqlValue::Double(raw.parse::<f64>().unwrap().to_bits())
            );
        }
    }

    #[test]
    fn build_decorated_key_single() {
        let key = build_decorated_key(&[CqlValue::Int(42)], &[CqlType::Int]).unwrap();
        assert_eq!(key.key.as_bytes(), &42i32.to_be_bytes());
    }

    #[test]
    fn build_decorated_key_composite() {
        let key = build_decorated_key(
            &[CqlValue::Text("hello".into()), CqlValue::Int(1)],
            &[CqlType::Varchar, CqlType::Int],
        )
        .unwrap();
        let bytes = key.key.as_bytes();
        // First component: [2-byte len=5][hello][0x00]
        assert_eq!(&bytes[0..2], &5u16.to_be_bytes());
        assert_eq!(&bytes[2..7], b"hello");
        assert_eq!(bytes[7], 0x00);
    }

    #[test]
    fn build_decorated_key_composite_second_component() {
        let key = build_decorated_key(
            &[CqlValue::Text("hello".into()), CqlValue::Int(1)],
            &[CqlType::Varchar, CqlType::Int],
        )
        .unwrap();
        let bytes = key.key.as_bytes();
        // Second component starts after "hello" (5 bytes) + 2-byte len + 0x00 = offset 8
        // [2-byte len=4][00 00 00 01][0x00]
        assert_eq!(&bytes[8..10], &4u16.to_be_bytes());
        assert_eq!(&bytes[10..14], &1i32.to_be_bytes());
        assert_eq!(bytes[14], 0x00);
    }

    #[test]
    fn build_decorated_key_empty_rejected() {
        let result = build_decorated_key(&[], &[]);
        assert!(result.is_err());
    }

    // --- build_row tests ---

    fn row_key(names: &[&str], values: &[CqlValue]) -> RowKey {
        RowKey::row(names.iter().copied(), values).unwrap()
    }

    #[test]
    fn build_row_simple() {
        let row = build_row(
            &[(0, CqlValue::Text("alice".into()))],
            RowKey::partition(),
            1000,
            None,
        );
        assert_eq!(row.cells.len(), 1);
        assert!(row.cells[0].1.is_live());
        assert!(row.clustering.is_empty());
    }

    #[test]
    fn build_row_null_value_is_a_tombstone_not_an_empty_live_cell() {
        // An explicit NULL in INSERT/UPDATE deletes the column (Cassandra
        // semantics). It must become a cell tombstone so reads return null —
        // not a live empty-bytes cell, which reads back as "" for text.
        let row = build_row(&[(0, CqlValue::Null)], RowKey::partition(), 1000, None);
        assert_eq!(row.cells.len(), 1);
        assert!(
            row.cells[0].1.is_tombstone(),
            "null insert should produce a tombstone cell"
        );
        assert!(!row.cells[0].1.is_live());
        assert_eq!(row.cells[0].1.timestamp, 1000);
    }

    #[test]
    fn build_row_with_clustering() {
        let row = build_row(
            &[(0, CqlValue::Int(42))],
            row_key(&["a"], &[CqlValue::Text("ck1".into())]),
            2000,
            None,
        );
        assert_eq!(row.clustering, encode_value(&CqlValue::Text("ck1".into())));
        assert!(row.primary_key_liveness.has_timestamp());
        assert!(!row.primary_key_liveness.has_ttl());
    }

    #[test]
    fn build_row_with_ttl() {
        let row = build_row(
            &[(0, CqlValue::Int(42))],
            RowKey::partition(),
            3000,
            Some(3600),
        );
        assert!(row.cells[0].1.is_expiring());
        assert!(row.primary_key_liveness.has_ttl());
        assert_eq!(row.primary_key_liveness.ttl, 3600);
    }

    #[test]
    fn build_row_multi_clustering() {
        let row = build_row(
            &[(0, CqlValue::Int(1))],
            row_key(
                &["a", "b"],
                &[CqlValue::Text("a".into()), CqlValue::Int(42)],
            ),
            1000,
            None,
        );
        // Multi-column clustering: length-prefixed concatenation
        let expected = {
            let mut buf = Vec::new();
            let a_bytes = encode_value(&CqlValue::Text("a".into()));
            buf.extend_from_slice(&(a_bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(&a_bytes);
            let i_bytes = encode_value(&CqlValue::Int(42));
            buf.extend_from_slice(&(i_bytes.len() as u16).to_be_bytes());
            buf.extend_from_slice(&i_bytes);
            buf
        };
        assert_eq!(row.clustering, expected);
    }

    /// Cells passed out of column-index order must be sorted in the output.
    ///
    /// The SSTable writer serializes cells in Vec order, but the reader
    /// reads in column-index order (from the bitmap). Without sorting,
    /// different-sized values cause parse drift → 100% data loss on
    /// restart. This is the P0 entity_store corruption root cause.
    #[test]
    fn build_row_sorts_cells_by_column_index() {
        // Pass cells out of order: col 3, col 0, col 1
        let row = build_row(
            &[
                (3, CqlValue::Text("big_value_here".into())),
                (0, CqlValue::Float(0.95f32.to_bits())),
                (1, CqlValue::Text("concept".into())),
            ],
            RowKey::partition(),
            5000,
            None,
        );
        // After fix: cells must be sorted by index
        assert_eq!(row.cells[0].0, 0, "first cell must be col 0");
        assert_eq!(row.cells[1].0, 1, "second cell must be col 1");
        assert_eq!(row.cells[2].0, 3, "third cell must be col 3");
    }

    // --- build_delete_row tests ---

    #[test]
    fn build_delete_row_row_level() {
        let row = build_delete_row(&[], row_key(&["a"], &[CqlValue::Int(1)]), 5000);
        assert!(!row.deletion.is_live());
        assert_eq!(row.deletion.marked_for_delete_at, 5000);
        assert!(row.cells.is_empty());
    }

    #[test]
    fn build_delete_row_column_level() {
        let row = build_delete_row(&[0, 1], row_key(&["a"], &[CqlValue::Int(1)]), 6000);
        assert!(row.deletion.is_live());
        assert_eq!(row.cells.len(), 2);
        assert!(row.cells[0].1.is_tombstone());
        assert!(row.cells[1].1.is_tombstone());
    }

    // --- partition_to_rows tests ---

    #[test]
    fn partition_to_rows_basic() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(42));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        let cell_bytes = encode_value(&CqlValue::Text("alice".into()));
        // Cell index 0 = first storage column (static+regular, 0-based).
        // For this table: id (PK) is excluded, so "name" is storage index 0.
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(cell_bytes, 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };

        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let column_names = vec!["id".into(), "name".into()];
        let column_types = vec![CqlType::Int, CqlType::Varchar];
        let pk_columns = vec![0usize];
        let ck_columns: Vec<usize> = vec![];

        let rows = partition_to_rows(
            &partition,
            &column_names,
            &column_types,
            &pk_columns,
            &ck_columns,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Some(CqlValue::Int(42)));
        assert_eq!(rows[0][1], Some(CqlValue::Text("alice".into())));
    }

    #[test]
    fn partition_to_rows_skips_tombstone() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(1));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        let tombstone_row = Row {
            clustering: vec![],
            cells: vec![],
            deletion: DeletionTime::new(1000, 1700000000),
            primary_key_liveness: LivenessInfo::NONE,
        };

        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(tombstone_row)],
        };

        let rows =
            partition_to_rows(&partition, &["id".into()], &[CqlType::Int], &[0], &[]).unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn partition_to_rows_tombstone_cell() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(1));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        // Cell index 0 = first storage column ("name", since "id" is PK).
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::tombstone(1000, 1700000000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };

        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let rows = partition_to_rows(
            &partition,
            &["id".into(), "name".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Some(CqlValue::Int(1)));
        // Tombstone cell -> None
        assert_eq!(rows[0][1], None);
    }

    #[test]
    fn partition_to_rows_expired_cell_reads_as_null() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(1));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        // An expiring "name" cell whose local_deletion_time is in the past
        // (Nov 2023) — always expired relative to any real test-run clock.
        let expired = CellValue::expiring(b"alice".to_vec(), 1000, 1, 1_700_000_000);
        let row = Row {
            clustering: vec![],
            cells: vec![(0, expired)],
            deletion: DeletionTime::LIVE,
            // Live primary-key liveness keeps the row present (only the cell
            // expired), so we still see the row with a null name.
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let rows = partition_to_rows(
            &partition,
            &["id".into(), "name".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Some(CqlValue::Int(1)));
        assert_eq!(rows[0][1], None, "expired cell must read as null");
    }

    #[test]
    fn partition_to_rows_skips_fully_expired_ttl_row() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(1));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        // INSERT ... USING TTL n: both the cell and the primary-key liveness
        // carry an expiry. Past local_deletion_time => fully expired => the
        // whole row is gone (Cassandra TTL semantics).
        let expired_cell = CellValue::expiring(b"alice".to_vec(), 1000, 1, 1_700_000_000);
        let row = Row {
            clustering: vec![],
            cells: vec![(0, expired_cell)],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_ttl(1000, 1, 1_700_000_000),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let rows = partition_to_rows(
            &partition,
            &["id".into(), "name".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
        )
        .unwrap();
        assert!(
            rows.is_empty(),
            "fully expired TTL row must not be returned"
        );
    }

    #[test]
    fn partition_to_rows_keeps_unexpired_ttl_row() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(1));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        // local_deletion_time far in the future (but not the i32::MAX no-expiry
        // sentinel) — not yet expired, so the row stays.
        let future = i32::MAX - 1;
        let cell = CellValue::expiring(b"alice".to_vec(), 1000, 100, future);
        let row = Row {
            clustering: vec![],
            cells: vec![(0, cell)],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_ttl(1000, 100, future),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let rows = partition_to_rows(
            &partition,
            &["id".into(), "name".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], Some(CqlValue::Text("alice".into())));
    }

    // --- resolve_type_name tests ---

    fn test_schema_with_keyspace(ks: &str) -> Schema {
        use ferrosa_schema::{
            AuthMethod, DeploymentMode, EnvSecretsProvider, KeyspaceMetadata, PasswordHasher,
            PasswordPolicy, RateLimitConfig, ReplicationParams, SchemaConfig, TestAuditSink,
        };
        use std::collections::HashMap;

        let schema = Schema::new(SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap();
        schema
            .create_keyspace_internal(KeyspaceMetadata {
                name: ks.to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            })
            .unwrap();
        schema
    }

    /// T-022 / FM-20: every former call site resolves a scalar through the one
    /// registry, so a name added there is recognised by all of them.
    #[test]
    fn type_names_consumers_agree() {
        use ferrosa_common::cql_type::names;
        let schema = test_schema_with_keyspace("ks");
        for ty in names::SCALAR_TYPES.iter() {
            let canonical = names::scalar_name(ty).unwrap();
            let class = names::scalar_marshal_class(ty).unwrap();
            let spellings =
                std::iter::once(canonical).chain(names::scalar_aliases(ty).iter().copied());
            for name in spellings {
                let ast = CqlTypeName::Simple(name.to_string());
                assert_eq!(
                    resolve_type_name(&ast, "ks", &schema).unwrap(),
                    *ty,
                    "{name}"
                );
                assert_eq!(parse_cql_type(name).unwrap(), *ty, "{name}");
                assert_eq!(
                    parse_cql_type(&name.to_ascii_uppercase()).unwrap(),
                    *ty,
                    "{name} upper"
                );
                assert_eq!(
                    ferrosa_schema::convert::cql_to_marshal_type(name),
                    class,
                    "{name}"
                );
            }
            assert_eq!(cql_type_display_name(ty), canonical);
            assert_eq!(cql_type_name(ty), canonical);
        }
        let probe = "not_a_registered_type";
        assert!(resolve_type_name(&CqlTypeName::Simple(probe.into()), "ks", &schema).is_err());
        assert!(parse_cql_type(probe).is_err());
        assert_eq!(ferrosa_schema::convert::cql_to_marshal_type(probe), probe);
    }

    #[test]
    fn resolve_builtin_type_still_works() {
        let schema = test_schema_with_keyspace("ks");
        let resolved =
            resolve_type_name(&CqlTypeName::Simple("text".to_string()), "ks", &schema).unwrap();
        assert_eq!(resolved, CqlType::Varchar);
    }

    #[test]
    fn resolve_builtin_int() {
        let schema = test_schema_with_keyspace("ks");
        let resolved =
            resolve_type_name(&CqlTypeName::Simple("int".to_string()), "ks", &schema).unwrap();
        assert_eq!(resolved, CqlType::Int);
    }

    #[test]
    fn resolve_udt_type_name() {
        use ferrosa_schema::metadata::UserTypeMetadata;

        let schema = test_schema_with_keyspace("ks");
        schema
            .create_type_internal(&UserTypeMetadata {
                keyspace: "ks".to_string(),
                name: "address".to_string(),
                fields: vec![
                    ("street".to_string(), CqlType::Varchar),
                    ("zip".to_string(), CqlType::Int),
                ],
            })
            .unwrap();

        let resolved =
            resolve_type_name(&CqlTypeName::Simple("address".to_string()), "ks", &schema).unwrap();
        match resolved {
            CqlType::Udt {
                keyspace,
                name,
                fields,
            } => {
                assert_eq!(keyspace, "ks");
                assert_eq!(name, "address");
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].0, "street");
                assert_eq!(fields[1].0, "zip");
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn resolve_frozen_udt() {
        use ferrosa_schema::metadata::UserTypeMetadata;

        let schema = test_schema_with_keyspace("ks");
        schema
            .create_type_internal(&UserTypeMetadata {
                keyspace: "ks".to_string(),
                name: "address".to_string(),
                fields: vec![("street".to_string(), CqlType::Varchar)],
            })
            .unwrap();

        // frozen<address> should resolve to CqlType::Udt
        let resolved = resolve_type_name(
            &CqlTypeName::Frozen(Box::new(CqlTypeName::Simple("address".to_string()))),
            "ks",
            &schema,
        )
        .unwrap();
        match resolved {
            CqlType::Udt { name, .. } => assert_eq!(name, "address"),
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn resolve_qualified_udt() {
        use ferrosa_schema::metadata::UserTypeMetadata;
        use ferrosa_schema::{KeyspaceMetadata, ReplicationParams};
        use std::collections::HashMap;

        let schema = test_schema_with_keyspace("ks1");
        schema
            .create_keyspace_internal(KeyspaceMetadata {
                name: "ks2".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            })
            .unwrap();
        schema
            .create_type_internal(&UserTypeMetadata {
                keyspace: "ks2".to_string(),
                name: "phone".to_string(),
                fields: vec![("number".to_string(), CqlType::Varchar)],
            })
            .unwrap();

        // From ks1 context, resolve "ks2.phone"
        let resolved = resolve_type_name(
            &CqlTypeName::Simple("ks2.phone".to_string()),
            "ks1",
            &schema,
        )
        .unwrap();
        match resolved {
            CqlType::Udt { keyspace, name, .. } => {
                assert_eq!(keyspace, "ks2");
                assert_eq!(name, "phone");
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn resolve_unknown_type_rejected() {
        let schema = test_schema_with_keyspace("ks");
        let result = resolve_type_name(
            &CqlTypeName::Simple("nosuchtype".to_string()),
            "ks",
            &schema,
        );
        assert!(result.is_err());
    }

    #[test]
    fn resolve_list_of_udt() {
        use ferrosa_schema::metadata::UserTypeMetadata;

        let schema = test_schema_with_keyspace("ks");
        schema
            .create_type_internal(&UserTypeMetadata {
                keyspace: "ks".to_string(),
                name: "tag".to_string(),
                fields: vec![("label".to_string(), CqlType::Varchar)],
            })
            .unwrap();

        let resolved = resolve_type_name(
            &CqlTypeName::List(Box::new(CqlTypeName::Frozen(Box::new(
                CqlTypeName::Simple("tag".to_string()),
            )))),
            "ks",
            &schema,
        )
        .unwrap();
        match resolved {
            CqlType::List(inner) => match *inner {
                CqlType::Udt { name, .. } => assert_eq!(name, "tag"),
                other => panic!("expected Udt inside List, got {:?}", other),
            },
            other => panic!("expected List, got {:?}", other),
        }
    }

    // --- UDT literal coercion tests ---

    #[test]
    fn udt_literal_coercion() {
        let udt_type = CqlType::Udt {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![
                ("street".to_string(), CqlType::Varchar),
                ("city".to_string(), CqlType::Varchar),
            ],
        };
        let term = Term::MapLiteral(vec![
            (
                Term::StringLiteral("street".to_string()),
                Term::StringLiteral("123 Main".to_string()),
            ),
            (
                Term::StringLiteral("city".to_string()),
                Term::StringLiteral("Springfield".to_string()),
            ),
        ]);
        let val = term_to_cql_value(&term, &udt_type).unwrap();
        match val {
            CqlValue::Udt(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].0, "street");
                assert_eq!(
                    fields[0].1,
                    Some(CqlValue::Text("123 Main".to_string().into()))
                );
                assert_eq!(fields[1].0, "city");
                assert_eq!(
                    fields[1].1,
                    Some(CqlValue::Text("Springfield".to_string().into()))
                );
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn udt_literal_missing_field_is_none() {
        let udt_type = CqlType::Udt {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![
                ("street".to_string(), CqlType::Varchar),
                ("city".to_string(), CqlType::Varchar),
            ],
        };
        // Only provide 'street', leave 'city' missing
        let term = Term::MapLiteral(vec![(
            Term::StringLiteral("street".to_string()),
            Term::StringLiteral("123 Main".to_string()),
        )]);
        let val = term_to_cql_value(&term, &udt_type).unwrap();
        match val {
            CqlValue::Udt(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(
                    fields[0].1,
                    Some(CqlValue::Text("123 Main".to_string().into()))
                );
                // Missing field should be None
                assert_eq!(fields[1].0, "city");
                assert_eq!(fields[1].1, None);
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn udt_literal_case_insensitive_keys() {
        let udt_type = CqlType::Udt {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        // Key uses different case
        let term = Term::MapLiteral(vec![(
            Term::StringLiteral("STREET".to_string()),
            Term::StringLiteral("123 Main".to_string()),
        )]);
        let val = term_to_cql_value(&term, &udt_type).unwrap();
        match val {
            CqlValue::Udt(fields) => {
                assert_eq!(fields[0].0, "street");
                assert_eq!(
                    fields[0].1,
                    Some(CqlValue::Text("123 Main".to_string().into()))
                );
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    #[test]
    fn udt_literal_nested_types() {
        let udt_type = CqlType::Udt {
            keyspace: "ks".to_string(),
            name: "person".to_string(),
            fields: vec![
                ("name".to_string(), CqlType::Varchar),
                ("age".to_string(), CqlType::Int),
            ],
        };
        let term = Term::MapLiteral(vec![
            (
                Term::StringLiteral("name".to_string()),
                Term::StringLiteral("Alice".to_string()),
            ),
            (
                Term::StringLiteral("age".to_string()),
                Term::IntegerLiteral(30),
            ),
        ]);
        let val = term_to_cql_value(&term, &udt_type).unwrap();
        match val {
            CqlValue::Udt(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(
                    fields[0].1,
                    Some(CqlValue::Text("Alice".to_string().into()))
                );
                assert_eq!(fields[1].1, Some(CqlValue::Int(30)));
            }
            other => panic!("expected Udt, got {:?}", other),
        }
    }

    // ── toJson tests ──────────────────────────────────────────────────────

    #[test]
    fn tojson_null() {
        assert_eq!(cql_value_to_json(&CqlValue::Null), "null");
    }

    #[test]
    fn tojson_int() {
        assert_eq!(cql_value_to_json(&CqlValue::Int(42)), "42");
    }

    #[test]
    fn tojson_bigint() {
        assert_eq!(cql_value_to_json(&CqlValue::Bigint(123456789)), "123456789");
    }

    #[test]
    fn tojson_boolean() {
        assert_eq!(cql_value_to_json(&CqlValue::Boolean(true)), "true");
        assert_eq!(cql_value_to_json(&CqlValue::Boolean(false)), "false");
    }

    #[test]
    fn tojson_text() {
        assert_eq!(
            cql_value_to_json(&CqlValue::Text("hello".into())),
            "\"hello\""
        );
    }

    #[test]
    fn tojson_text_with_special_chars() {
        assert_eq!(
            cql_value_to_json(&CqlValue::Text("he said \"hi\"".into())),
            "\"he said \\\"hi\\\"\""
        );
    }

    #[test]
    fn tojson_uuid() {
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(
            cql_value_to_json(&CqlValue::Uuid(u)),
            "\"550e8400-e29b-41d4-a716-446655440000\""
        );
    }

    #[test]
    fn tojson_map_text_text() {
        let map = CqlValue::Map(vec![
            (
                CqlValue::Text("class".into()),
                CqlValue::Text("SimpleStrategy".into()),
            ),
            (
                CqlValue::Text("replication_factor".into()),
                CqlValue::Text("1".into()),
            ),
        ]);
        let json = cql_value_to_json(&map);
        // Map order is preserved from the Vec
        assert!(json.contains("\"class\": \"SimpleStrategy\""));
        assert!(json.contains("\"replication_factor\": \"1\""));
        assert!(json.starts_with('{'));
        assert!(json.ends_with('}'));
    }

    #[test]
    fn tojson_list() {
        let list = CqlValue::List(vec![CqlValue::Int(1), CqlValue::Int(2), CqlValue::Int(3)]);
        assert_eq!(cql_value_to_json(&list), "[1, 2, 3]");
    }

    #[test]
    fn tojson_set() {
        let set = CqlValue::Set(vec![CqlValue::Text("a".into()), CqlValue::Text("b".into())]);
        assert_eq!(cql_value_to_json(&set), "[\"a\", \"b\"]");
    }

    #[test]
    fn tojson_float() {
        let f = CqlValue::Float(1.5_f32.to_bits());
        let json = cql_value_to_json(&f);
        assert_eq!(json, "1.5");
    }

    #[test]
    fn tojson_double() {
        let d = CqlValue::Double(1.25_f64.to_bits());
        let json = cql_value_to_json(&d);
        assert_eq!(json, "1.25");
    }

    #[test]
    fn tojson_inet() {
        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        assert_eq!(cql_value_to_json(&CqlValue::Inet(ip)), "\"127.0.0.1\"");
    }

    // ── Additional coverage tests ────────────────────────────────────

    #[test]
    fn term_int_to_varint() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Varint).unwrap();
        assert_eq!(val, CqlValue::Varint(BigInt::from(42)));
    }

    #[test]
    fn term_int_to_decimal() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Decimal).unwrap();
        match val {
            CqlValue::Decimal { scale, unscaled } => {
                assert_eq!(scale, 0);
                assert_eq!(unscaled, BigInt::from(42));
            }
            other => panic!("expected Decimal, got {:?}", other),
        }
    }

    #[test]
    fn term_int_to_float() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Float).unwrap();
        if let CqlValue::Float(bits) = val {
            let f = f32::from_bits(bits);
            assert!((f - 42.0f32).abs() < 1e-3);
        } else {
            panic!("expected Float");
        }
    }

    #[test]
    fn term_int_to_double() {
        let val = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Double).unwrap();
        assert_eq!(val, CqlValue::Double(42.0f64.to_bits()));
    }

    #[test]
    fn decimal_text_retains_digits_scale_and_exponent_in_parser_and_cache() {
        use crate::param_cache::{Literal, LiteralKind};
        for (text, digits, scale) in [
            ("12345.678901234567890", "12345678901234567890", 15),
            ("-0.012300", "-12300", 6),
            ("1.200e+6", "1200", -3),
            ("0.0000", "0", 4),
            (
                "1234567890123456789012345678901234567890123.45",
                "123456789012345678901234567890123456789012345",
                2,
            ),
            ("4.50e-300", "450", 302),
        ] {
            let expected = CqlValue::Decimal {
                unscaled: digits.parse().unwrap(),
                scale,
            };
            let term = crate::parser::parse_term(text).unwrap();
            assert_eq!(
                term_to_cql_value(&term, &CqlType::Decimal).unwrap(),
                expected,
                "{text}"
            );
            if !text.starts_with('-') {
                let span = Literal {
                    start: 0,
                    end: text.len(),
                    kind: LiteralKind::Numeric,
                };
                assert_eq!(span.to_term(text).unwrap(), term);
            }
        }
        assert!(crate::parser::parse_term("1.0e-2147483648")
            .and_then(|term| term_to_cql_value(&term, &CqlType::Decimal))
            .is_err());
    }

    #[test]
    fn term_float_to_decimal() {
        let val = term_to_cql_value(&Term::FloatLiteral(1.25), &CqlType::Decimal).unwrap();
        match val {
            CqlValue::Decimal { scale, unscaled } => {
                assert_eq!(scale, 2);
                assert_eq!(unscaled, BigInt::from(125));
            }
            other => panic!("expected Decimal, got {:?}", other),
        }
    }

    #[test]
    fn term_float_type_mismatch() {
        let result = term_to_cql_value(&Term::FloatLiteral(1.0), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_int_type_mismatch() {
        let result = term_to_cql_value(&Term::IntegerLiteral(42), &CqlType::Varchar);
        assert!(result.is_err());
    }

    #[test]
    fn term_string_to_timestamp() {
        let val = term_to_cql_value(
            &Term::StringLiteral("2024-01-15".into()),
            &CqlType::Timestamp,
        )
        .unwrap();
        match val {
            CqlValue::Timestamp(ms) => assert!(ms > 0, "timestamp should be positive"),
            other => panic!("expected Timestamp, got {:?}", other),
        }
    }

    #[test]
    fn term_string_to_date() {
        let val =
            term_to_cql_value(&Term::StringLiteral("2024-01-15".into()), &CqlType::Date).unwrap();
        match val {
            CqlValue::Date(encoded) => {
                // Days since epoch + 2^31 offset. 2024-01-15 is day 19737.
                let days = encoded as i64 - (1i64 << 31);
                assert!(days > 0, "days since epoch should be positive, got {days}");
            }
            other => panic!("expected Date, got {:?}", other),
        }
    }

    #[test]
    fn term_string_to_time() {
        let val =
            term_to_cql_value(&Term::StringLiteral("10:30:00".into()), &CqlType::Time).unwrap();
        match val {
            CqlValue::Time(nanos) => {
                assert!(nanos > 0, "nanoseconds should be positive");
            }
            other => panic!("expected Time, got {:?}", other),
        }
    }

    #[test]
    fn term_string_type_mismatch() {
        let result = term_to_cql_value(&Term::StringLiteral("hello".into()), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_bool_type_mismatch() {
        let result = term_to_cql_value(&Term::BoolLiteral(true), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_uuid_type_mismatch() {
        let u = uuid::Uuid::new_v4();
        let result = term_to_cql_value(&Term::UuidLiteral(u), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_blob_to_uuid() {
        let u = uuid::Uuid::new_v4();
        let val =
            term_to_cql_value(&Term::BlobLiteral(u.as_bytes().to_vec()), &CqlType::Uuid).unwrap();
        assert_eq!(val, CqlValue::Uuid(u));
    }

    #[test]
    fn term_blob_to_int() {
        let val = term_to_cql_value(
            &Term::BlobLiteral(42i32.to_be_bytes().to_vec()),
            &CqlType::Int,
        )
        .unwrap();
        assert_eq!(val, CqlValue::Int(42));
    }

    #[test]
    fn term_blob_to_bigint() {
        let val = term_to_cql_value(
            &Term::BlobLiteral(123456789i64.to_be_bytes().to_vec()),
            &CqlType::Bigint,
        )
        .unwrap();
        assert_eq!(val, CqlValue::Bigint(123456789));
    }

    #[test]
    fn term_blob_to_varchar() {
        let val =
            term_to_cql_value(&Term::BlobLiteral(b"hello".to_vec()), &CqlType::Varchar).unwrap();
        assert_eq!(val, CqlValue::Text("hello".to_string().into()));
    }

    #[test]
    fn term_blob_to_list_decodes_collection_wire_format() {
        // A bound (`?`) list<int> [1, 2, 3] arrives as CQL-serialized bytes:
        // an i32 count followed by length-prefixed elements.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&3i32.to_be_bytes());
        for v in [1i32, 2, 3] {
            bytes.extend_from_slice(&4i32.to_be_bytes());
            bytes.extend_from_slice(&v.to_be_bytes());
        }
        let val = term_to_cql_value(
            &Term::BlobLiteral(bytes),
            &CqlType::List(Box::new(CqlType::Int)),
        )
        .unwrap();
        assert_eq!(
            val,
            CqlValue::List(vec![CqlValue::Int(1), CqlValue::Int(2), CqlValue::Int(3)])
        );
    }

    #[test]
    fn term_blob_to_boolean() {
        let val = term_to_cql_value(&Term::BlobLiteral(vec![1]), &CqlType::Boolean).unwrap();
        assert_eq!(val, CqlValue::Boolean(true));

        let val = term_to_cql_value(&Term::BlobLiteral(vec![0]), &CqlType::Boolean).unwrap();
        assert_eq!(val, CqlValue::Boolean(false));
    }

    #[test]
    fn term_blob_to_float() {
        let bits = 1.5f32.to_bits();
        let val = term_to_cql_value(
            &Term::BlobLiteral(bits.to_be_bytes().to_vec()),
            &CqlType::Float,
        )
        .unwrap();
        assert_eq!(val, CqlValue::Float(bits));
    }

    #[test]
    fn term_blob_to_double() {
        let bits = 2.5f64.to_bits();
        let val = term_to_cql_value(
            &Term::BlobLiteral(bits.to_be_bytes().to_vec()),
            &CqlType::Double,
        )
        .unwrap();
        assert_eq!(val, CqlValue::Double(bits));
    }

    #[test]
    fn term_blob_type_mismatch() {
        // Wrong size for int (needs 4 bytes)
        let result = term_to_cql_value(&Term::BlobLiteral(vec![1, 2]), &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_list_type_mismatch() {
        let term = Term::ListLiteral(vec![Term::IntegerLiteral(1)]);
        let result = term_to_cql_value(&term, &CqlType::Int);
        assert!(result.is_err());
    }

    #[test]
    fn term_set_type_mismatch() {
        let term = Term::SetLiteral(vec![Term::IntegerLiteral(1)]);
        let result = term_to_cql_value(&term, &CqlType::Int);
        assert!(result.is_err());
    }

    // ── toJson coverage for remaining types ──────────────────────────

    #[test]
    fn tojson_smallint() {
        assert_eq!(cql_value_to_json(&CqlValue::Smallint(42)), "42");
    }

    #[test]
    fn tojson_tinyint() {
        assert_eq!(cql_value_to_json(&CqlValue::Tinyint(7)), "7");
    }

    #[test]
    fn tojson_timestamp() {
        assert_eq!(
            cql_value_to_json(&CqlValue::Timestamp(1710000000)),
            "1710000000"
        );
    }

    #[test]
    fn tojson_counter() {
        assert_eq!(cql_value_to_json(&CqlValue::Counter(99)), "99");
    }

    #[test]
    fn tojson_blob() {
        let json = cql_value_to_json(&CqlValue::Blob(vec![0xDE, 0xAD].into()));
        assert_eq!(json, "\"0xdead\"");
        // Lowercase, two digits per byte, `0x`-prefixed (T6 replaced the
        // per-byte `format!` with a table-driven encoder).
        assert_eq!(cql_value_to_json(&CqlValue::Blob(vec![].into())), "\"0x\"");
        assert_eq!(
            cql_value_to_json(&CqlValue::Blob(vec![0x00].into())),
            "\"0x00\""
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Blob(vec![0xff].into())),
            "\"0xff\""
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Blob(vec![0xFF, 0x0F, 0x80, 0x7f].into())),
            "\"0xff0f807f\""
        );
        let key: Vec<u8> = (0u8..32).collect();
        assert_eq!(
            cql_value_to_json(&CqlValue::Blob(key.into())),
            "\"0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\"",
            "32-byte key hex must stay lowercase and zero-padded"
        );
        // One allocation for the whole JSON value, however many bytes.
        let json = cql_value_to_json(&CqlValue::Blob(vec![0xAB; 1024].into()));
        assert_eq!(json.len(), 1024 * 2 + 4);
        assert_eq!(json.capacity(), json.len());
    }

    #[test]
    fn tojson_ascii() {
        assert_eq!(cql_value_to_json(&CqlValue::Ascii("hi".into())), "\"hi\"");
    }

    #[test]
    fn tojson_tuple() {
        let tuple = CqlValue::Tuple(vec![
            Some(CqlValue::Int(1)),
            None,
            Some(CqlValue::Text("a".into())),
        ]);
        let json = cql_value_to_json(&tuple);
        assert!(json.starts_with('['));
        assert!(json.contains("1"));
        assert!(json.contains("null"));
        assert!(json.contains("\"a\""));
    }

    // ── cql_type_display_name coverage ───────────────────────────────

    #[test]
    fn cql_type_display_name_simple() {
        assert_eq!(cql_type_display_name(&CqlType::Int), "int");
        assert_eq!(cql_type_display_name(&CqlType::Varchar), "text");
    }

    #[test]
    fn cql_type_display_name_collection() {
        assert_eq!(
            cql_type_display_name(&CqlType::List(Box::new(CqlType::Int))),
            "list<int>"
        );
        assert_eq!(
            cql_type_display_name(&CqlType::Set(Box::new(CqlType::Varchar))),
            "set<text>"
        );
        assert_eq!(
            cql_type_display_name(&CqlType::Map(
                Box::new(CqlType::Varchar),
                Box::new(CqlType::Int)
            )),
            "map<text, int>"
        );
    }

    #[test]
    fn cql_type_display_name_tuple() {
        assert_eq!(
            cql_type_display_name(&CqlType::Tuple(vec![CqlType::Int, CqlType::Varchar])),
            "tuple<int, text>"
        );
    }

    // ── partition_to_rows_with_metadata coverage ─────────────────────

    #[test]
    fn partition_to_rows_with_metadata_basic() {
        use ferrosa_sstable::types::Partition;

        let pk_bytes = encode_value(&CqlValue::Int(42));
        let dk = DecoratedKey::new(PartitionKey::new(pk_bytes));

        let cell_bytes = encode_value(&CqlValue::Text("alice".into()));
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(cell_bytes, 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };

        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let column_names = vec!["id".into(), "name".into()];
        let column_types = vec![CqlType::Int, CqlType::Varchar];
        let pk_columns = vec![0usize];
        let ck_columns: Vec<usize> = vec![];

        let (rows, metas) = partition_to_rows_with_metadata(
            &partition,
            &column_names,
            &column_types,
            &pk_columns,
            &ck_columns,
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(metas.len(), 1);
        assert_eq!(rows[0][0], Some(CqlValue::Int(42)));
        assert_eq!(rows[0][1], Some(CqlValue::Text("alice".into())));
        // Metadata should have timestamp for the data cell
        assert_eq!(metas[0][1].timestamp, 1000);
    }

    /// A complex (collection) column stored as per-element cells — many cells
    /// sharing one column index, each with a path — must be ASSEMBLED back into
    /// a single collection value, not overwritten cell-by-cell as a scalar. Two
    /// appends `[10]` then `[20]` (later timestamp) assemble in append order.
    #[test]
    fn partition_to_rows_assembles_complex_list_column_in_append_order() {
        use crate::collection_cells::{build_collection_cells, CollectionOp};
        use ferrosa_sstable::types::Partition;

        let dk = DecoratedKey::new(PartitionKey::new(encode_value(&CqlValue::Int(1))));

        let mut cells: Vec<(u16, CellValue)> = Vec::new();
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::List(vec![CqlValue::Int(10)]),
            100,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::List(vec![CqlValue::Int(20)]),
            200,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        let row = Row {
            clustering: vec![],
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(200),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let column_names = vec!["id".into(), "v".into()];
        let column_types = vec![CqlType::Int, CqlType::List(Box::new(CqlType::Int))];
        let (rows, metas) = partition_to_rows_with_metadata(
            &partition,
            &column_names,
            &column_types,
            &[0usize],
            &[],
        )
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0][1],
            Some(CqlValue::List(vec![CqlValue::Int(10), CqlValue::Int(20)])),
            "per-element cells assemble into the whole list in append order"
        );
        // Column metadata reports the newest element's timestamp.
        assert_eq!(metas[0][1].timestamp, 200);
    }

    /// A `set<T>` stored as per-element cells with a removal tombstone: the
    /// removed element is excluded from the assembled value.
    #[test]
    fn partition_to_rows_assembles_complex_set_excluding_tombstoned_element() {
        use crate::collection_cells::{build_collection_cells, CollectionOp};
        use ferrosa_sstable::types::Partition;

        let dk = DecoratedKey::new(PartitionKey::new(encode_value(&CqlValue::Int(1))));
        // Cells reaching the read path are already one-per-path (the merge folded
        // "a"'s live+tombstone into a tombstone): "b" live + "a" tombstoned.
        let mut cells: Vec<(u16, CellValue)> = Vec::new();
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::Set(vec![CqlValue::Text("b".into())]),
            100,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        // Remove "a" at a later timestamp — tombstone at "a"'s path.
        for c in build_collection_cells(
            CollectionOp::Sub,
            &CqlValue::Set(vec![CqlValue::Text("a".into())]),
            200,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        let row = Row {
            clustering: vec![],
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(200),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let column_names = vec!["id".into(), "v".into()];
        let column_types = vec![CqlType::Int, CqlType::Set(Box::new(CqlType::Varchar))];
        let (rows, _metas) = partition_to_rows_with_metadata(
            &partition,
            &column_names,
            &column_types,
            &[0usize],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows[0][1],
            Some(CqlValue::Set(vec![CqlValue::Text("b".into())])),
            "tombstoned set element is excluded from assembly"
        );
    }

    /// Backward compatibility: a collection written the LEGACY way — a single
    /// scalar cell (path = None) holding the whole encoded collection — must
    /// still decode as the whole value. This is the lazy dual-read guarantee:
    /// old on-disk collections keep reading correctly after the per-element
    /// encoding lands.
    #[test]
    fn partition_to_rows_legacy_whole_value_collection_still_decodes() {
        use ferrosa_sstable::types::Partition;

        let dk = DecoratedKey::new(PartitionKey::new(encode_value(&CqlValue::Int(1))));
        // One cell, no path, value = the whole encoded list.
        let whole = encode_value(&CqlValue::List(vec![CqlValue::Int(7), CqlValue::Int(8)]));
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(whole, 100))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(100),
        };
        let partition = Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        };

        let column_names = vec!["id".into(), "v".into()];
        let column_types = vec![CqlType::Int, CqlType::List(Box::new(CqlType::Int))];
        let (rows, _metas) = partition_to_rows_with_metadata(
            &partition,
            &column_names,
            &column_types,
            &[0usize],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows[0][1],
            Some(CqlValue::List(vec![CqlValue::Int(7), CqlValue::Int(8)])),
            "legacy single-cell whole-value collection still decodes"
        );
    }

    // ── parse_cql_type_in_keyspace coverage ──────────────────────────

    #[test]
    fn parse_cql_type_in_keyspace_builtin() {
        let schema = test_schema_with_keyspace("ks");
        let result = parse_cql_type_in_keyspace("int", "ks", &schema).unwrap();
        assert_eq!(result, CqlType::Int);
    }

    // ── build_delete_row partition-level ─────────────────────────────

    #[test]
    fn build_delete_row_no_clustering_is_partition_delete() {
        let row = build_delete_row(&[], RowKey::partition(), 7000);
        assert!(!row.deletion.is_live());
        assert_eq!(row.deletion.marked_for_delete_at, 7000);
        assert!(row.cells.is_empty());
        assert!(row.clustering.is_empty());
    }

    fn jsonb_cell(text: &str) -> CqlValue {
        use ferrosa_jsonb::{parse_text, Limits, LimitsConfig};
        let limits = Limits::from_config_with_env(&LimitsConfig::default(), &|_| None, 64 << 20)
            .expect("default limits");
        let enc = parse_text(text.as_bytes(), &limits).expect("valid json");
        CqlValue::Jsonb(ferrosa_common::JsonbValue::from_encoded(enc).expect("valid cell"))
    }

    #[test]
    fn jsonb_literals_are_a_typed_refusal_not_a_type_mismatch() {
        for term in [
            Term::StringLiteral("{}".into()),
            Term::IntegerLiteral(1),
            Term::BlobLiteral(vec![1, 2, 3]),
            Term::ListLiteral(vec![]),
        ] {
            let err = term_to_cql_value(&term, &CqlType::Jsonb).unwrap_err();
            assert!(err.to_string().contains("T-170"), "{term:?}: {err}");
        }
        // NULL into a jsonb column stays valid.
        assert_eq!(
            term_to_cql_value(&Term::Null, &CqlType::Jsonb).unwrap(),
            CqlValue::Null
        );
    }

    #[test]
    fn to_json_prints_a_jsonb_cell_as_its_document() {
        let v = jsonb_cell("{\"a\": [1, 2.50]}");
        assert_eq!(cql_value_to_json(&v), "{\"a\":[1,2.50]}");
        let list = CqlValue::List(vec![v]);
        assert_eq!(cql_value_to_json(&list), "[{\"a\":[1,2.50]}]");
    }
}

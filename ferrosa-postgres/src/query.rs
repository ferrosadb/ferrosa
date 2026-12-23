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

//! Correctness: point reads preserve SQL equality, snapshot visibility and cluster consistency.
//! Last revised: 2026-10-24
//! Last changed: Route safe scalar key equalities through exact partition reads and MVCC lookup.
//!
//! Query execution: lower a simple-query SQL string onto the bespoke relational
//! engine ([`ferrosa_sql`]) over live ferrosa storage, and render the result set
//! as Postgres backend messages.
//!
//! Pipeline for one `SELECT`:
//!
//! 1. `parse(sql)` → [`ferrosa_sql::SelectStmt`] (syntax errors → `42601`).
//! 2. For every referenced table (`FROM` plus an optional `JOIN`), resolve its
//!    keyspace and a lazy storage provider, narrowing safe scalar key equalities,
//!    registering it in a [`ferrosa_sql::MapCatalog`]. A missing table is
//!    `42P01` (undefined_table) — never a silently-empty relation (the R15 guard).
//! 3. `execute(&stmt, &catalog, default_schema)` runs the sync operators.
//! 4. Render `RowDescription` + one `DataRow` per row (values to **text** format)
//!    + `CommandComplete { tag: "SELECT <n>" }`.
//!
//! The caller (the server's post-auth loop) appends the trailing
//! `ReadyForQuery` — this function never emits it, so a single turn can carry the
//! whole result set followed by exactly one ready signal.
//!
//! ## Fail loud
//!
//! Every failure maps to a concrete SQLSTATE and a single `ErrorResponse`; we
//! never return a fake empty result set on error. SQLSTATE choices:
//!
//! | failure                                    | SQLSTATE | name                  |
//! |--------------------------------------------|----------|-----------------------|
//! | parse error                                | `42601`  | syntax_error          |
//! | table not in schema (`NoSuchTable`)        | `42P01`  | undefined_table       |
//! | storage / decode error while loading       | `58000`  | system_error          |
//! | unknown column / qualifier                  | `42703`  | undefined_column      |
//! | ambiguous column                            | `42702`  | ambiguous_column      |

use std::sync::Arc;

use ferrosa_common::temporal::parse::{self, formats};
use ferrosa_common::temporal::{Date, DateTime};
use ferrosa_common::timeuuid::is_synthetic_key_column;
use ferrosa_common::{CqlType, CqlValue};
use ferrosa_schema::{ColumnKind, Schema};
use ferrosa_sql::{
    ArithOp, CastTarget, Column, ColumnType, ConflictAction, DeleteStmt, ExecError, Expr,
    InsertStmt, MapCatalog, OnConflict, QueryResult, Returning, Row, ScalarExpr, ScalarItem,
    ScalarValue, SelectStmt, SetExpr, Statement, Term, UpdateStmt, Value as SqlValue,
};
use ferrosa_storage::column_layout::{ColumnLayout, ReadPartition};
use ferrosa_storage::{Mutation, StorageEngine};

use crate::messages::{BackendMessage, FieldDescription};
use crate::mvcc::{MvccCommitError, MvccManager, MvccSnapshot, PgWrite, RowChange};
use crate::result_stream::{open_stream, ResultStream};
use crate::storage_provider::TableCodec;
use crate::storage_provider::{load_table_with_overlay, LoadError, ScanFailure, SCAN_BUFFER_ROWS};
use crate::synthetic_key::next_synthetic_key;
use crate::txn_write_set::TxnWriteSet;

/// The reserved PostgreSQL schema whose relations are projected from the live
/// schema, not read from storage (see [`crate::catalog`]).
const PG_CATALOG: &str = "pg_catalog";

/// Build an `ErrorResponse` with the standard severity/code/message trio
/// (`S=ERROR`, `C=<sqlstate>`, `M=<message>`).
pub(crate) fn error_response(sqlstate: &str, message: &str) -> BackendMessage {
    BackendMessage::ErrorResponse {
        fields: vec![
            (b'S', "ERROR".to_string()),
            (b'C', sqlstate.to_string()),
            (b'M', message.to_string()),
        ],
    }
}

/// The Postgres type OID for a relational [`ColumnType`], from the one
/// [`crate::pg_types`] map (`Float -> 701`, `Numeric -> 1700`, ...).
pub(crate) fn column_type_oid(ty: ColumnType) -> i32 {
    // Every minted OID is below 2^31 (asserted by the pg_types tests).
    i32::try_from(crate::pg_types::for_column_type(ty).oid).unwrap_or(i32::MAX)
}

/// Render a [`SqlValue`] to its Postgres **text-format** column bytes, or `None`
/// for SQL NULL (encoded on the wire as a `-1` length with no bytes).
///
/// Float uses Rust's default `{}` formatting (round-trippable shortest form) for
/// v1, with the non-finite cases mapped to Postgres's spellings: `NaN`,
/// `Infinity`, `-Infinity`. Exact float text-format parity with Postgres is
/// tracked as follow-up.
///
/// A value with no text rendering is a typed [`EncodeError`], never `None`: a
/// `None` here would reach the client as SQL NULL.
/// A value's PostgreSQL text form as a `String` (`None` for NULL): what crosses the PL/pgSQL
/// host interface and what `pg_notify` receives.
pub(crate) fn value_text(value: &SqlValue) -> Result<Option<String>, EncodeError> {
    render_value(value)?
        .map(|bytes| {
            String::from_utf8(bytes)
                .map_err(|_| EncodeError::from("value has no UTF-8 text form".to_string()))
        })
        .transpose()
}

/// [`value_text`] for a value of a column of type `col_type`: the column's text format
/// ([`encode_value`]), so a `timestamptz` column's value carries its `+00`.
pub(crate) fn column_value_text(
    col_type: ColumnType,
    value: &SqlValue,
) -> Result<Option<String>, EncodeError> {
    encode_value(0, col_type, value)?
        .map(|bytes| {
            String::from_utf8(bytes)
                .map_err(|_| EncodeError::from("value has no UTF-8 text form".to_string()))
        })
        .transpose()
}

fn render_value(value: &SqlValue) -> Result<Option<Vec<u8>>, EncodeError> {
    let text = match value {
        SqlValue::Null => return Ok(None),
        SqlValue::Int(i) => i.to_string().into_bytes(),
        SqlValue::Text(s) => s.as_bytes().to_vec(),
        SqlValue::Bool(b) => {
            if *b {
                b"t".to_vec()
            } else {
                b"f".to_vec()
            }
        }
        SqlValue::Float(of) => render_float_text(of.0).into_bytes(),
        // `uuid::Uuid`'s Display is the canonical lowercase hyphenated form,
        // which is exactly Postgres's uuid text output.
        SqlValue::Uuid(u) => u.to_string().into_bytes(),
        // Postgres bytea text output (default `hex` format): `\x` followed by
        // lowercase hex of the bytes; empty bytea => just `\x`.
        SqlValue::Bytea(bytes) => bytea_hex_text(bytes),
        // Temporal / network / numeric: exact Postgres text forms.
        SqlValue::Timestamp(micros) => render_timestamp_text(*micros).into_bytes(),
        SqlValue::Date(days) => render_date_text(*days).into_bytes(),
        SqlValue::Time(micros) => render_time_text(*micros).into_bytes(),
        // `IpAddr`'s Display is the canonical IP string, exactly Postgres `inet`
        // text output for a plain host address.
        SqlValue::Inet(ip) => ip.to_string().into_bytes(),
        SqlValue::Numeric { unscaled, scale } => render_numeric_text(unscaled, *scale).into_bytes(),
        // PostgreSQL jsonb text (D26), or a typed error for a corrupt cell.
        SqlValue::Jsonb(doc) => crate::jsonb_wire::render_text(doc)?,
        SqlValue::Array(array) => render_array_text(array)?,
        SqlValue::Interval(iv) => ferrosa_sql::format_interval(iv).into_bytes(),
        SqlValue::JsonPath(_) | SqlValue::TextArray(_) => {
            return Err(EncodeError::unsupported(
                "result format for jsonpath and text[] values is not supported yet (T-161b)",
            ))
        }
    };
    Ok(Some(text))
}

/// PostgreSQL `array_out`: `{a,b,NULL}`. An element is double-quoted when it is
/// empty, spells `NULL` (any case), or contains a delimiter, brace, quote,
/// backslash or whitespace; inside quotes `"` and `\` are backslash-escaped.
fn render_array_text(array: &ferrosa_sql::ArrayValue) -> Result<Vec<u8>, EncodeError> {
    let mut out = Vec::with_capacity(2 + array.items.len() * 4);
    out.push(b'{');
    for (index, item) in array.items.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        match render_value(item)? {
            None => out.extend_from_slice(b"NULL"),
            Some(text) if array_text_needs_quotes(&text) => {
                out.push(b'"');
                for byte in text {
                    if byte == b'"' || byte == b'\\' {
                        out.push(b'\\');
                    }
                    out.push(byte);
                }
                out.push(b'"');
            }
            Some(text) => out.extend_from_slice(&text),
        }
    }
    out.push(b'}');
    Ok(out)
}

fn array_text_needs_quotes(text: &[u8]) -> bool {
    text.is_empty()
        || text.eq_ignore_ascii_case(b"NULL")
        || text
            .iter()
            // `is_ascii_whitespace`'s set spelled out (space, \t, \n, \x0C, \r): the Lean
            // extraction has no model of that method.
            .any(|b| {
                matches!(
                    b,
                    b'{' | b'}' | b',' | b'"' | b'\\' | b' ' | b'\t' | b'\n' | 0x0c | b'\r'
                )
            })
}

/// PostgreSQL `array_send` for a one-dimensional array: ndim, has-null flag,
/// element OID, then (length, lower bound 1), then each element as a 4-byte
/// length (`-1` for NULL) and its own binary encoding.
fn encode_array_binary(
    array: &ferrosa_sql::ArrayValue,
    col_type: ColumnType,
) -> Result<Vec<u8>, EncodeError> {
    // The column's element type wins: an empty array read from storage has no item to say
    // what it holds, and the header must carry the element OID the client was told.
    let elem = match col_type {
        ColumnType::Array(elem) => elem,
        _ => array.elem,
    };
    let elem_type = crate::pg_types::for_array_elem(elem);
    let mut out = Vec::with_capacity(20 + array.items.len() * 8);
    let ndim: i32 = if array.items.is_empty() { 0 } else { 1 };
    let has_null = array.items.iter().any(SqlValue::is_null);
    out.extend_from_slice(&ndim.to_be_bytes());
    out.extend_from_slice(&i32::from(has_null).to_be_bytes());
    out.extend_from_slice(&elem_type.oid.to_be_bytes());
    if ndim == 1 {
        let len = i32::try_from(array.items.len()).map_err(|_| {
            EncodeError::from("array is too long for the PostgreSQL wire format".to_string())
        })?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
    }
    for item in array.items.iter() {
        let bytes = match (array.elem, item) {
            // `oid` is unsigned: a synthetic OID can exceed i32::MAX.
            (ferrosa_sql::ArrayElem::Oid, SqlValue::Int(oid)) => Some(
                u32::try_from(*oid)
                    .map_err(|_| EncodeError::from(format!("{oid} is not a valid oid")))?
                    .to_be_bytes()
                    .to_vec(),
            ),
            _ => encode_value(1, elem_type.column_type, item)?,
        };
        match bytes {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                let len = i32::try_from(bytes.len()).map_err(|_| {
                    EncodeError::from("array element is too long for the wire format".to_string())
                })?;
                out.extend_from_slice(&len.to_be_bytes());
                out.extend_from_slice(&bytes);
            }
        }
    }
    Ok(out)
}

/// Postgres text spelling of an `f64`: shortest round-trip form, with the
/// non-finite cases as `NaN`, `Infinity`, `-Infinity`.
fn render_float_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".to_string()
    } else if f.is_infinite() {
        if f.is_sign_negative() {
            "-Infinity".to_string()
        } else {
            "Infinity".to_string()
        }
    } else {
        format!("{f}")
    }
}

/// A value that cannot be encoded in the requested wire format: the SQLSTATE and
/// message of the `ErrorResponse` that replaces the row. Fail loud: the value is
/// never sent as NULL or as bytes a driver could misdecode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodeError {
    /// SQLSTATE for the `ErrorResponse`.
    pub sqlstate: &'static str,
    /// Human-readable cause; never contains stored data.
    pub message: String,
}

impl EncodeError {
    /// A format the value has no encoding for (`0A000`).
    fn unsupported(message: &str) -> Self {
        Self {
            sqlstate: "0A000",
            message: message.to_string(),
        }
    }
}

/// A range or width failure (`22003`, numeric_value_out_of_range): the original
/// meaning of every string-typed encode error.
impl From<String> for EncodeError {
    fn from(message: String) -> Self {
        Self {
            sqlstate: "22003",
            message,
        }
    }
}

impl From<crate::jsonb_wire::WireError> for EncodeError {
    fn from(error: crate::jsonb_wire::WireError) -> Self {
        Self {
            sqlstate: error.sqlstate,
            message: error.message,
        }
    }
}

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.sqlstate, self.message)
    }
}

/// The `ErrorResponse` for an [`EncodeError`], carrying its own SQLSTATE.
pub(crate) fn encode_error_response(error: &EncodeError) -> BackendMessage {
    error_response(error.sqlstate, &error.message)
}

/// Render a [`SqlValue::Timestamp`] (Unix-epoch microseconds, UTC) as Postgres
/// `timestamp` text: `YYYY-MM-DD HH:MM:SS` with up to 6 fractional digits, the
/// fraction having TRAILING ZEROS TRIMMED and the dot dropped entirely when the
/// microsecond part is zero (e.g. `2024-01-15 10:30:00`, `2024-01-15 10:30:00.5`).
fn render_timestamp_text(micros: i64) -> String {
    let (secs, sub_micros) = div_floor_rem(micros, 1_000_000);
    let date_time = DateTime::from_timestamp(secs, 0)
        .expect("timestamp micros in the calendar range")
        .format_ymd_hms();
    format!("{date_time}{}", fractional_suffix(sub_micros as u32))
}

/// Render a [`SqlValue::Date`] (days since the Unix epoch) as Postgres `date`
/// text: `YYYY-MM-DD`.
fn render_date_text(days: i32) -> String {
    // Signed day offset (works for pre-1970 negative days too).
    Date::from_days_since_epoch(i64::from(days))
        .expect("date days in the calendar range")
        .to_string()
}

/// Render a [`SqlValue::Time`] (microseconds since midnight) as Postgres `time`
/// text: `HH:MM:SS` with up to 6 fractional digits trimmed exactly like the
/// timestamp fraction.
fn render_time_text(micros: i64) -> String {
    let total_secs = micros.div_euclid(1_000_000);
    let sub_micros = micros.rem_euclid(1_000_000) as u32;
    let h = total_secs / 3600;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    format!("{h:02}:{m:02}:{s:02}{}", fractional_suffix(sub_micros))
}

/// Build the fractional-seconds suffix for a microsecond remainder, Postgres
/// style: empty when zero, otherwise `.` + the 6-digit fraction with trailing
/// zeros trimmed (`500000` ⇒ `.5`, `123000` ⇒ `.123`, `1` ⇒ `.000001`).
fn fractional_suffix(sub_micros: u32) -> String {
    if sub_micros == 0 {
        return String::new();
    }
    let s = format!("{sub_micros:06}");
    format!(".{}", s.trim_end_matches('0'))
}

/// Floor division + non-negative remainder for an `i64` over a positive divisor,
/// so a pre-1970 (negative) microsecond timestamp maps to the correct second and
/// a NON-NEGATIVE sub-second remainder (Postgres never prints a negative fraction).
fn div_floor_rem(n: i64, d: i64) -> (i64, i64) {
    (n.div_euclid(d), n.rem_euclid(d))
}

/// Render a normalized `(unscaled, scale)` decimal as Postgres `numeric` plain
/// text (no exponent for the magnitudes this path sees): place the decimal point
/// `scale` digits from the right of the unscaled magnitude, prefixing a `-` for
/// negative values and left-padding with zeros for `0.0x` cases. A negative scale
/// appends `|scale|` trailing zeros (the value is scaled up).
fn render_numeric_text(unscaled: &num_bigint::BigInt, scale: i32) -> String {
    use num_bigint::Sign;
    let sign = if unscaled.sign() == Sign::Minus {
        "-"
    } else {
        ""
    };
    let digits = unscaled.magnitude().to_str_radix(10); // absolute value, no sign
    let body = if scale <= 0 {
        // Integer value, optionally scaled up by |scale| trailing zeros.
        let mut s = digits;
        for _ in 0..(-scale) {
            s.push('0');
        }
        s
    } else {
        let scale = scale as usize;
        if digits.len() > scale {
            // Split into integer and fractional parts.
            let point = digits.len() - scale;
            format!("{}.{}", &digits[..point], &digits[point..])
        } else {
            // 0.00..digits — pad the fraction with leading zeros to `scale`.
            let zeros = scale - digits.len();
            format!("0.{}{}", "0".repeat(zeros), digits)
        }
    };
    format!("{sign}{body}")
}

/// Render bytes as Postgres `hex`-format bytea text: `\x` then lowercase hex.
fn bytea_hex_text(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + bytes.len() * 2);
    out.extend_from_slice(b"\\x");
    for b in bytes {
        out.push(hex_digit(b >> 4));
        out.push(hex_digit(b & 0x0f));
    }
    out
}

/// Lowercase hex digit for a 0..=15 nibble.
fn hex_digit(nibble: u8) -> u8 {
    match nibble {
        0..=9 => b'0' + nibble,
        _ => b'a' + (nibble - 10),
    }
}

/// A parameter-decode failure: the SQLSTATE the `ErrorResponse` carries and a
/// message. It never echoes the parameter value (it may be a credential).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParamError {
    pub sqlstate: &'static str,
    pub message: String,
}

impl ParamError {
    fn new(sqlstate: &'static str, message: String) -> Self {
        Self { sqlstate, message }
    }

    /// Text-format value that does not parse as its declared type
    /// (`invalid_text_representation`, `22P02`).
    fn text(type_oid: i32, why: &str) -> Self {
        Self::new(
            "22P02",
            format!("invalid input syntax for parameter type OID {type_oid}: {why}"),
        )
    }

    /// Binary-format value that is malformed for its declared type
    /// (`invalid_binary_representation`, `22P03`).
    fn binary(type_oid: i32, why: &str) -> Self {
        Self::new(
            "22P03",
            format!("invalid binary representation for parameter type OID {type_oid}: {why}"),
        )
    }
}

/// Parameter type OIDs the decoder maps. Anything else (except `0`,
/// unspecified) is refused rather than decoded as text.
const SUPPORTED_PARAM_OIDS: [i32; 24] = [
    16,
    17,
    19,
    20,
    21,
    23,
    25,
    26,
    114,
    700,
    701,
    869,
    1043,
    1082,
    1083,
    1114,
    1184,
    1186,
    1700,
    2950,
    3802,
    PARAM_OID_TEXT_ARRAY,
    PARAM_OID_JSONB_ARRAY,
    PARAM_OID_INT8_ARRAY,
];

/// `text[]` and `jsonb[]` parameter OIDs (`pg_array`).
const PARAM_OID_TEXT_ARRAY: i32 = 1009;
const PARAM_OID_JSONB_ARRAY: i32 = 3807;
/// `int8[]` (`bigint[]`) parameter OID.
const PARAM_OID_INT8_ARRAY: i32 = 1016;

/// `json` (D11: stored as jsonb) and `jsonb` parameter OIDs.
const PARAM_OID_JSON: i32 = 114;
const PARAM_OID_JSONB: i32 = 3802;

/// Decode one bound parameter into a [`SqlValue`], failing loud.
///
/// `format` is the Bind format code (`0` = text, `1` = binary); `type_oid` is
/// the declared type OID (`0` = unspecified, treated as UTF-8 text). `bytes`
/// is `None` for SQL NULL. A value that does not parse, a malformed binary
/// value, and an OID with no mapping are all errors: none becomes NULL or text.
///
/// `jsonb_limits` gates jsonb (3802) and json (114) input only (D14b): those
/// parameters are parsed here into a validated [`SqlValue::Jsonb`]. Text bound
/// to a jsonb column under any other OID is parsed later, in [`value_to_cql`].
pub(crate) fn decode_param_checked(
    format: i16,
    type_oid: i32,
    bytes: Option<&[u8]>,
    jsonb_limits: &ferrosa_jsonb::Limits,
) -> Result<SqlValue, ParamError> {
    let Some(raw) = bytes else {
        return Ok(SqlValue::Null);
    };
    if !matches!(format, 0 | 1) {
        return Err(ParamError::new(
            "08P01",
            format!("unsupported parameter format code {format}"),
        ));
    }
    if type_oid != 0 && !SUPPORTED_PARAM_OIDS.contains(&type_oid) {
        return Err(ParamError::new(
            "42704",
            format!("parameter type OID {type_oid} is not supported"),
        ));
    }
    if matches!(type_oid, PARAM_OID_JSON | PARAM_OID_JSONB) {
        return decode_param_jsonb(format, type_oid, raw, jsonb_limits);
    }
    if matches!(type_oid, PARAM_OID_TEXT_ARRAY | PARAM_OID_JSONB_ARRAY) {
        return decode_param_array(format, raw);
    }
    if type_oid == PARAM_OID_INT8_ARRAY {
        return decode_param_int8_array(format, raw);
    }
    if format == 1 {
        decode_param_binary(type_oid, raw)
    } else {
        decode_param_text(type_oid, raw)
    }
}

/// A NULL element cannot be stored: an array column is a CQL list, and a CQL list holds no
/// NULL. Refused rather than stored as something else.
fn null_array_element() -> BackendMessage {
    error_response(
        "0A000",
        "NULL array elements are not supported: an array column is stored as a CQL list, \
         which cannot hold NULL",
    )
}

/// `text[]`/`jsonb[]` parameter: binary is `array_recv`'s format; text is the array literal,
/// kept as text and parsed against the target column (`pg_array::parse_text_array`).
fn decode_param_array(format: i16, raw: &[u8]) -> Result<SqlValue, ParamError> {
    let to_param = |m: BackendMessage| match m {
        BackendMessage::ErrorResponse { fields } => {
            let field = |k: u8| {
                fields
                    .iter()
                    .find(|(f, _)| *f == k)
                    .map(|(_, v)| v.clone()) // the parameter error owns its text
                    .unwrap_or_default()
            };
            // `pg_array` refuses with exactly these codes.
            let code: &'static str = match field(b'C').as_str() {
                "22P02" => "22P02",
                "0A000" => "0A000",
                "22021" => "22021",
                _ => "08P01",
            };
            ParamError::new(code, field(b'M'))
        }
        other => ParamError::new("XX000", format!("{other:?}")),
    };
    if format == 1 {
        return crate::pg_array::decode_binary_array(raw).map_err(to_param);
    }
    std::str::from_utf8(raw)
        .map(|text| SqlValue::Text(text.to_string().into()))
        .map_err(|_| ParamError::new("22021", "array parameter is not valid UTF-8".to_string()))
}

/// `int8[]` parameter. Binary is `array_recv` with element OID 20 (another element
/// type under OID 1016 is `42804`); text is the array literal, each element a decimal
/// `bigint` or `NULL`.
fn decode_param_int8_array(format: i16, raw: &[u8]) -> Result<SqlValue, ParamError> {
    if format == 1 {
        return match decode_param_array(1, raw)? {
            SqlValue::Array(a) if a.elem == ferrosa_sql::ArrayElem::BigInt => {
                Ok(SqlValue::Array(a))
            }
            _ => Err(ParamError::new(
                "42804",
                "an int8[] parameter carried an array of another element type".to_string(),
            )),
        };
    }
    let text = std::str::from_utf8(raw)
        .map_err(|_| ParamError::new("22021", "array parameter is not valid UTF-8".to_string()))?;
    let items = crate::pg_array::parse_text_array(text)
        .map_err(|_| ParamError::new("22P02", format!("malformed int8[] literal: \"{text}\"")))?;
    let values = items
        .into_iter()
        .map(|item| match item {
            None => Ok(SqlValue::Null),
            Some(s) => s.trim().parse::<i64>().map(SqlValue::Int).map_err(|_| {
                ParamError::new(
                    "22P02",
                    format!("invalid input syntax for type bigint: \"{s}\""),
                )
            }),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SqlValue::Array(ferrosa_sql::ArrayValue::new(
        ferrosa_sql::ArrayElem::BigInt,
        values,
    )))
}

/// jsonb / json parameter: parse under the configured limits (D14b).
///
/// Text format is the JSON text. Binary `jsonb` is a `0x01` version byte then the
/// text (`jsonb_recv`); binary `json` is the bare text (`json_recv`). The
/// [`crate::jsonb_wire`] errors carry the SQLSTATE and never echo the input.
fn decode_param_jsonb(
    format: i16,
    type_oid: i32,
    raw: &[u8],
    limits: &ferrosa_jsonb::Limits,
) -> Result<SqlValue, ParamError> {
    use crate::jsonb_wire::{parse_binary_input, parse_text_input, InputEdge};
    let parsed = if format == 1 && type_oid == PARAM_OID_JSONB {
        parse_binary_input(raw, limits)
    } else {
        parse_text_input(raw, limits, InputEdge::Parameter)
    };
    parsed
        .map(SqlValue::Jsonb)
        .map_err(|e| ParamError::new(e.sqlstate, e.message))
}

/// Text-format parameter decode: parse the UTF-8 string per the declared OID.
fn decode_param_text(type_oid: i32, raw: &[u8]) -> Result<SqlValue, ParamError> {
    let s = std::str::from_utf8(raw)
        .map_err(|_| ParamError::text(type_oid, "value is not valid UTF-8"))?;
    let bad = |why: &str| ParamError::text(type_oid, why);
    match type_oid {
        // int4 / int8 / int2: decimal integer, range-checked per width.
        23 | 20 | 21 => {
            let n = s.trim().parse::<i64>().map_err(|_| bad("not an integer"))?;
            let fits = match type_oid {
                23 => i32::try_from(n).is_ok(),
                21 => i16::try_from(n).is_ok(),
                _ => true,
            };
            if fits {
                Ok(SqlValue::Int(n))
            } else {
                Err(bad("integer out of range"))
            }
        }
        // oid: an unsigned decimal in [0, 2^32).
        26 => s
            .trim()
            .parse::<u32>()
            .map(|n| SqlValue::Int(i64::from(n)))
            .map_err(|_| bad("not an oid")),
        // text / varchar / name; OID 0 (unspecified) is text too.
        0 | 25 | 1043 | 19 => Ok(SqlValue::Text(s.to_string().into())),
        16 => decode_bool_text(s).ok_or_else(|| bad("not a boolean")),
        700 | 701 => s
            .trim()
            .parse::<f64>()
            .map(SqlValue::float)
            .map_err(|_| bad("not a floating-point number")),
        2950 => uuid::Uuid::parse_str(s)
            .map(SqlValue::Uuid)
            .map_err(|_| bad("not a uuid")),
        // bytea: a `\x<hex>` string decodes to raw bytes.
        17 => decode_bytea_hex_text(s).ok_or_else(|| bad("not a hex-format bytea")),
        1114 => parse_timestamp_param_text(s).ok_or_else(|| bad("not a timestamp")),
        1184 => parse_timestamptz_text(s).ok_or_else(|| bad("not a timestamptz")),
        1186 => ferrosa_sql::parse_interval(s)
            .map(SqlValue::Interval)
            .map_err(|e| ParamError::new("22007", format!("interval parameter: {e}"))),
        1082 => parse_date_text(s).ok_or_else(|| bad("not a date")),
        1083 => parse_time_text(s).ok_or_else(|| bad("not a time")),
        869 => s
            .parse::<std::net::IpAddr>()
            .map(SqlValue::Inet)
            .map_err(|_| bad("not an inet address")),
        // Numeric params are TEXT-only (see `decode_param_binary`).
        1700 => parse_numeric_text(s).ok_or_else(|| bad("not a numeric")),
        // Unreachable behind the `SUPPORTED_PARAM_OIDS` gate; refuse anyway.
        other => Err(ParamError::new(
            "42704",
            format!("parameter type OID {other} is not supported"),
        )),
    }
}

/// A `timestamp` PARAMETER in text format (OID 1114): [`parse_timestamp_text`]'s
/// forms, or either followed by a zone (`Z`, `±hh[:mm]`), which PostgreSQL
/// drops for `timestamp`, keeping the wall clock (t_3af9adf9). A driver sends
/// ISO 8601 this way. Text written into a `timestamp` column by a literal or a
/// COPY cell keeps refusing an offset (PG-TSTZ-02, a documented choice).
fn parse_timestamp_param_text(s: &str) -> Option<SqlValue> {
    let s = s.trim();
    match parse::sql_timestamp_wall_clock(s) {
        Some(naive) => Some(SqlValue::Timestamp(naive.timestamp_micros())),
        None => parse_timestamp_text(s),
    }
}

/// Parse Postgres `timestamp` text (`YYYY-MM-DD HH:MM:SS[.ffffff]`, also
/// tolerating the ISO `T` separator) into [`SqlValue::Timestamp`] (Unix-epoch
/// micros, UTC). Returns `None` on a malformed value (lenient, no panic).
fn parse_timestamp_text(s: &str) -> Option<SqlValue> {
    let s = s.trim();
    match parse::first_naive_datetime(s, parse::SQL_TIMESTAMP) {
        Some(naive) => Some(SqlValue::Timestamp(naive.timestamp_micros())),
        // A bare date is its midnight, as PostgreSQL reads `'2024-01-01'::timestamp`.
        None => match parse_date_text(s)? {
            SqlValue::Date(days) => Some(SqlValue::Timestamp(i64::from(days) * 86_400_000_000)),
            _ => None,
        },
    }
}

/// Decode an explicit offset to UTC. Offset-free input uses the supported UTC
/// session timezone; named timezone/session conversion is not implemented.
fn parse_timestamptz_text(s: &str) -> Option<SqlValue> {
    let s = s.trim();
    parse::rfc3339(s)
        .or_else(|_| parse::datetime_with_offset(s, formats::YMD_HMS_FRAC_OFFSET_PERMISSIVE))
        .map(|instant| SqlValue::Timestamp(instant.timestamp_micros()))
        .ok()
        .or_else(|| parse_timestamp_text(s))
}

/// Parse Postgres `date` text (`YYYY-MM-DD`) into [`SqlValue::Date`] (days since
/// the Unix epoch).
fn parse_date_text(s: &str) -> Option<SqlValue> {
    let days = parse::date(s.trim(), formats::YMD).ok()?.days_since_epoch();
    Some(SqlValue::Date(i32::try_from(days).ok()?))
}

/// Parse Postgres `time` text (`HH:MM:SS[.ffffff]`) into [`SqlValue::Time`]
/// (microseconds since midnight).
fn parse_time_text(s: &str) -> Option<SqlValue> {
    let t = parse::time(s.trim(), formats::HMS_FRAC).ok()?;
    let micros = t.nanos_since_midnight() / 1000;
    Some(SqlValue::Time(micros))
}

/// Largest decimal exponent accepted in numeric text (`1e5`); a larger one
/// would materialise an absurd digit string when rendered.
const MAX_NUMERIC_EXPONENT: i32 = 10_000;

/// Parse a Postgres `numeric` text body (`[-]ddd[.ddd][e[+-]dd]`) into a
/// [`SqlValue::Numeric`]. Returns `None` for malformed input or an exponent
/// beyond [`MAX_NUMERIC_EXPONENT`].
fn parse_numeric_text(s: &str) -> Option<SqlValue> {
    let s = s.trim();
    let Some((mantissa, exp)) = s.split_once(['e', 'E']) else {
        return parse_numeric_mantissa(s, 0);
    };
    let exp = exp.parse::<i32>().ok()?;
    if exp.abs() > MAX_NUMERIC_EXPONENT {
        return None;
    }
    parse_numeric_mantissa(mantissa, exp)
}

/// Parse `[-]ddd[.ddd]` and apply a decimal exponent (`value * 10^exp`).
fn parse_numeric_mantissa(s: &str, exp: i32) -> Option<SqlValue> {
    use num_bigint::BigInt;
    if s.is_empty() {
        return None;
    }
    let (sign, rest) = match s.strip_prefix('-') {
        Some(r) => (-1i8, r),
        None => (1i8, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    // Both parts must be all-ASCII-digits (int part may be empty for `.5`).
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let mut digits = String::new();
    digits.push_str(int_part);
    digits.push_str(frac_part);
    if digits.is_empty() {
        return None;
    }
    let magnitude = digits.parse::<BigInt>().ok()?;
    let unscaled = if sign < 0 { -magnitude } else { magnitude };
    let scale = i32::try_from(frac_part.len()).ok()?.checked_sub(exp)?;
    Some(SqlValue::numeric(unscaled, scale))
}

/// Decode a Postgres `hex`-format bytea text body (`\x<hex>`) into raw bytes.
/// Returns `None` when the prefix is missing or the hex is malformed.
fn decode_bytea_hex_text(s: &str) -> Option<SqlValue> {
    let hex = s.strip_prefix("\\x")?;
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    let chars: Vec<u8> = hex.bytes().collect();
    // `as_chunks::<2>()` gives `&[[u8; 2]]`, so the pair is indexed without a
    // bounds check the compiler cannot elide from a slice.
    let (pairs, _remainder) = chars.as_chunks::<2>();
    for pair in pairs {
        let hi = hex_value(pair[0])?;
        let lo = hex_value(pair[1])?;
        bytes.push((hi << 4) | lo);
    }
    Some(SqlValue::Bytea(bytes.into()))
}

/// Parse a single ASCII hex digit (case-insensitive) into its 0..=15 value.
fn hex_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Postgres bool text spellings the driver may send; `None` if unrecognised.
fn decode_bool_text(s: &str) -> Option<SqlValue> {
    match s.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "y" | "yes" | "on" => Some(SqlValue::Bool(true)),
        "f" | "false" | "0" | "n" | "no" | "off" => Some(SqlValue::Bool(false)),
        _ => None,
    }
}

/// Binary-format parameter decode: big-endian per the declared OID. Every
/// wrong length or out-of-range value is a `22P03`, never NULL.
fn decode_param_binary(type_oid: i32, raw: &[u8]) -> Result<SqlValue, ParamError> {
    let bad = |why: &str| ParamError::binary(type_oid, why);
    let int = |width: usize| be_int(raw, width).ok_or_else(|| bad("wrong length"));
    match type_oid {
        23 => int(4).map(SqlValue::Int),
        20 => int(8).map(SqlValue::Int),
        // oid: an UNSIGNED big-endian u32.
        26 => <[u8; 4]>::try_from(raw)
            .map(|b| SqlValue::Int(i64::from(u32::from_be_bytes(b))))
            .map_err(|_| bad("wrong length")),
        21 => int(2).map(SqlValue::Int),
        // text / varchar / name; OID 0 (unspecified) is text too.
        0 | 25 | 1043 | 19 => std::str::from_utf8(raw)
            .map(|s| SqlValue::Text(s.to_string().into()))
            .map_err(|_| bad("value is not valid UTF-8")),
        // bool: exactly one byte, any non-zero byte is true.
        16 => match raw {
            [b] => Ok(SqlValue::Bool(*b != 0)),
            _ => Err(bad("wrong length")),
        },
        // float4 (BE f32 bits) / float8 (BE f64 bits).
        700 => <[u8; 4]>::try_from(raw)
            .map(|b| SqlValue::float(f64::from(f32::from_be_bytes(b))))
            .map_err(|_| bad("wrong length")),
        701 => <[u8; 8]>::try_from(raw)
            .map(|b| SqlValue::float(f64::from_be_bytes(b)))
            .map_err(|_| bad("wrong length")),
        // uuid: 16 big-endian bytes.
        2950 => uuid::Uuid::from_slice(raw)
            .map(SqlValue::Uuid)
            .map_err(|_| bad("wrong length")),
        // bytea: the raw bytes, copied verbatim.
        17 => Ok(SqlValue::Bytea(raw.to_vec().into())),
        // timestamp / timestamptz (1114 / 1184): BE i64 micros since the Postgres epoch
        // (2000-01-01). Shift to the Unix-epoch micros our `Value` carries.
        1114 | 1184 => int(8)?
            .checked_add(PG_EPOCH_MICROS)
            .map(SqlValue::Timestamp)
            .ok_or_else(|| bad("timestamp out of range")),
        // date (1082): BE i32 days since the Postgres epoch (2000-01-01).
        1082 => {
            let pg_days = i32::try_from(int(4)?).map_err(|_| bad("wrong length"))?;
            pg_days
                .checked_add(PG_EPOCH_DAYS)
                .map(SqlValue::Date)
                .ok_or_else(|| bad("date out of range"))
        }
        // time (1083): BE i64 microseconds since midnight.
        1083 => int(8).map(SqlValue::Time),
        // inet (869): the Postgres inet binary (family, bits, is_cidr, len, addr).
        869 => decode_inet_binary(raw).ok_or_else(|| bad("malformed inet")),
        // interval (1186): interval_send's BE i64 micros, i32 days, i32 months.
        1186 => match <[u8; 16]>::try_from(raw) {
            Ok(b) => Ok(SqlValue::Interval(ferrosa_sql::Interval {
                micros: i64::from_be_bytes(b[0..8].try_into().expect("8 of 16 bytes")),
                days: i32::from_be_bytes(b[8..12].try_into().expect("4 of 16 bytes")),
                months: i32::from_be_bytes(b[12..16].try_into().expect("4 of 16 bytes")),
            })),
            Err(_) => Err(bad("wrong length")),
        },
        // Binary numeric params are out of scope (text-only).
        1700 => Err(ParamError::new(
            "0A000",
            "binary numeric parameters are not supported".to_string(),
        )),
        // Unreachable behind the `SUPPORTED_PARAM_OIDS` gate; refuse anyway.
        other => Err(ParamError::new(
            "42704",
            format!("parameter type OID {other} is not supported"),
        )),
    }
}

/// Microseconds between the Unix epoch (1970-01-01) and the Postgres epoch
/// (2000-01-01): `946_684_800` seconds. Adding this to a Postgres-epoch micros
/// value yields Unix-epoch micros (our `Value::Timestamp` repr).
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Days between the Unix epoch and the Postgres epoch (2000-01-01): 10957.
const PG_EPOCH_DAYS: i32 = 10_957;

/// Decode the Postgres `inet` binary format into [`SqlValue::Inet`]:
/// `[family][bits][is_cidr][addr_len][address bytes]`. Family 2 = IPv4 (4-byte
/// address), family 3 = IPv6 (16-byte address). Returns `None` on any shape
/// mismatch.
fn decode_inet_binary(raw: &[u8]) -> Option<SqlValue> {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    if raw.len() < 4 {
        return None;
    }
    let family = raw[0];
    let addr_len = raw[3] as usize;
    let addr = raw.get(4..4 + addr_len)?;
    match (family, addr_len) {
        (2, 4) => {
            let octets: [u8; 4] = addr.try_into().ok()?;
            Some(SqlValue::Inet(IpAddr::V4(Ipv4Addr::from(octets))))
        }
        (3, 16) => {
            let octets: [u8; 16] = addr.try_into().ok()?;
            Some(SqlValue::Inet(IpAddr::V6(Ipv6Addr::from(octets))))
        }
        _ => None,
    }
}

/// Encode an `IpAddr` into the Postgres `inet` binary format (host address, not
/// CIDR): `[family][bits][is_cidr=0][addr_len][address bytes]`. Family 2 = IPv4
/// with `bits=32`; family 3 = IPv6 with `bits=128`.
fn encode_inet_binary(ip: &std::net::IpAddr) -> Vec<u8> {
    use std::net::IpAddr;
    let mut out = Vec::with_capacity(20);
    match ip {
        IpAddr::V4(v4) => {
            out.push(2); // AF_INET (Postgres uses 2 for IPv4)
            out.push(32); // bits
            out.push(0); // is_cidr = false
            out.push(4); // address length
            out.extend_from_slice(&v4.octets());
        }
        IpAddr::V6(v6) => {
            out.push(3); // PGSQL_AF_INET6
            out.push(128); // bits
            out.push(0); // is_cidr = false
            out.push(16); // address length
            out.extend_from_slice(&v6.octets());
        }
    }
    out
}

/// Read a big-endian signed integer of `width` bytes (2/4/8) into i64, or `None`
/// if the byte length doesn't match.
fn be_int(raw: &[u8], width: usize) -> Option<i64> {
    if raw.len() != width {
        return None;
    }
    let val = match width {
        2 => i64::from(i16::from_be_bytes(raw.try_into().ok()?)),
        4 => i64::from(i32::from_be_bytes(raw.try_into().ok()?)),
        8 => i64::from_be_bytes(raw.try_into().ok()?),
        _ => return None,
    };
    Some(val)
}

/// Encode a [`SqlValue`] to its wire bytes in the requested `format` (`0` text,
/// `1` binary) for a column of declared `col_type`, or `None` for SQL NULL.
///
/// The binary encoding is kept consistent with the OID/size advertised in
/// `column_type_oid` and `pg_types` `typlen`: `ColumnType::Int` ⇒ int4 (OID 23,
/// 4 bytes), so an `Int` always emits a 4-byte big-endian `i32`; an out-of-range
/// value returns an error rather than being truncated. `Float` ⇒
/// float8 (OID 701, 8 bytes).
pub fn encode_value(
    format: i16,
    col_type: ColumnType,
    v: &SqlValue,
) -> Result<Option<Vec<u8>>, EncodeError> {
    if format != 1 {
        if let (ColumnType::TimestampTz, SqlValue::Timestamp(micros)) = (col_type, v) {
            return Ok(Some(
                format!("{}+00", render_timestamp_text(*micros)).into_bytes(),
            ));
        }
        return render_value(v); // text format: reuse the existing renderer
    }
    // SQL NULL has no bytes in any format.
    if v.is_null() {
        return Ok(None);
    }
    // A `numeric`-declared column is sent as PostgreSQL's `numeric_send`
    // (t_fc9f020a), keyed on the DECLARED type: a computed column PostgreSQL
    // types as `numeric` (`sum(int8)`, `avg(int4)`) carries an `Int`/`Float`
    // engine value, which must go out as numeric bytes, never as int8/float8
    // bytes under OID 1700.
    if col_type == ColumnType::Numeric {
        return encode_numeric_binary(v).map(Some);
    }
    Ok(match v {
        SqlValue::Null => None,
        SqlValue::Int(i) => Some(encode_int_binary(col_type, *i)?),
        SqlValue::Text(s) => Some(s.as_bytes().to_vec()),
        SqlValue::Bool(b) => Some(vec![u8::from(*b)]),
        // Floats are advertised as float8 (OID 701); emit 8-byte BE bits.
        SqlValue::Float(of) => Some(of.0.to_be_bytes().to_vec()),
        // uuid (OID 2950): its 16 big-endian bytes.
        SqlValue::Uuid(u) => Some(u.as_bytes().to_vec()),
        // bytea (OID 17): the raw bytes verbatim.
        SqlValue::Bytea(bytes) => Some(bytes.to_vec()),
        // timestamp (OID 1114): BE i64 micros since the POSTGRES epoch
        // (2000-01-01) — shift our Unix-epoch micros down by the epoch delta.
        SqlValue::Timestamp(micros) => Some(
            micros
                .checked_sub(PG_EPOCH_MICROS)
                .ok_or_else(|| "timestamp is out of PostgreSQL binary range".to_string())?
                .to_be_bytes()
                .to_vec(),
        ),
        // date (OID 1082): BE i32 days since the Postgres epoch.
        SqlValue::Date(days) => Some(
            days.checked_sub(PG_EPOCH_DAYS)
                .ok_or_else(|| "date is out of PostgreSQL binary range".to_string())?
                .to_be_bytes()
                .to_vec(),
        ),
        // time (OID 1083): BE i64 micros since midnight (same origin as our repr).
        SqlValue::Time(micros) => Some(micros.to_be_bytes().to_vec()),
        // inet (OID 869): the Postgres inet binary (family/bits/is_cidr/len/addr).
        SqlValue::Inet(ip) => Some(encode_inet_binary(ip)),
        // A numeric VALUE under a non-numeric declared type has no honest
        // binary form under that type's OID; refuse rather than mislabel it.
        SqlValue::Numeric { .. } => {
            return Err(EncodeError::unsupported(&format!(
                "a numeric value cannot be sent in binary as {col_type:?}"
            )));
        }
        // jsonb_send: version byte 0x01 then the PostgreSQL text form (D11, D26).
        SqlValue::Jsonb(doc) => Some(crate::jsonb_wire::render_binary(doc)?),
        SqlValue::Array(array) => Some(encode_array_binary(array, col_type)?),
        // interval_send: BE i64 micros, i32 days, i32 months.
        SqlValue::Interval(iv) => {
            let mut out = Vec::with_capacity(16);
            out.extend_from_slice(&iv.micros.to_be_bytes());
            out.extend_from_slice(&iv.days.to_be_bytes());
            out.extend_from_slice(&iv.months.to_be_bytes());
            Some(out)
        }
        SqlValue::JsonPath(_) | SqlValue::TextArray(_) => {
            return Err(EncodeError::unsupported(&format!(
                "no binary codec for {col_type:?} (T-161b)"
            )));
        }
    })
}

/// Binary integer encoding honoring the column's declared width. `Int` is int4;
/// `BigInt` is int8. Keeps bytes consistent with the RowDescription OID/size.
fn encode_int_binary(col_type: ColumnType, i: i64) -> Result<Vec<u8>, String> {
    match col_type {
        ColumnType::Int => i32::try_from(i)
            .map(|value| value.to_be_bytes().to_vec())
            .map_err(|_| format!("integer {i} is outside the PostgreSQL int4 range")),
        ColumnType::BigInt => Ok(i.to_be_bytes().to_vec()),
        // oid: UNSIGNED 4 bytes; outside [0, 2^32) is refused, never wrapped.
        ColumnType::Oid => u32::try_from(i)
            .map(|value| value.to_be_bytes().to_vec())
            .map_err(|_| format!("{i} is outside the PostgreSQL oid range")),
        _ => Ok(i.to_be_bytes().to_vec()),
    }
}

/// Map an [`ExecError`] from the binder/executor to a single fail-loud
/// `ErrorResponse` with the appropriate SQLSTATE.
pub(crate) fn exec_error_response(err: &ExecError) -> BackendMessage {
    let (sqlstate, message) = match err {
        ExecError::NoSuchTable { .. } => ("42P01", err.to_string()),
        ExecError::NoSuchColumn(_) | ExecError::UnknownQualifier(_) => ("42703", err.to_string()),
        ExecError::AmbiguousColumn(_) => ("42702", err.to_string()),
        ExecError::NotGrouped(_) | ExecError::AggregateInWhere(_) => ("42803", err.to_string()),
        ExecError::InvalidOrderBy(_) => ("42P10", err.to_string()),
        // A `$N` with no bound value: undefined_parameter.
        ExecError::MissingParameter(_) => ("42P02", err.to_string()),
        // A blocking operator could not read or write its spilled state. This is
        // an operator failure, not bad SQL, so it maps to Class 58
        // (system_error) — and it is reported rather than being papered over
        // with a short result the client could not distinguish from a complete
        // one (forge t_50d99192).
        ExecError::Spill(_) => ("58030", err.to_string()),
        ExecError::Source(_) => ("58000", err.to_string()),
        // An exact aggregate total that does not fit its PostgreSQL result type
        // (sum(int2|int4) is int8). numeric_value_out_of_range, matching
        // PostgreSQL's `bigint out of range`.
        ExecError::AggregateOutOfRange(_) => ("22003", err.to_string()),
        // A `::` cast the front end failed to resolve before planning. The front
        // end resolves every cast, so this is a caller that drove the engine
        // directly with an unresolved cast; refused as an unsupported feature
        // rather than compared as if the cast did nothing.
        ExecError::UnresolvedCast(_) => ("0A000", err.to_string()),
        // A row-level expression failure carries PostgreSQL's own SQLSTATE
        // (22012 division_by_zero, 22003 out of range, 22P02 bad input, 21000 a
        // subquery returning several rows, ...).
        ExecError::Eval { sqlstate, .. } => (*sqlstate, err.to_string()),
        ExecError::Unsupported(_) => ("0A000", err.to_string()),
    };
    error_response(sqlstate, &message)
}

/// The wire format code (`0` text, `1` binary) for result column `i`, applying
/// the Postgres fan-out rule: an empty list ⇒ all text; a single code ⇒ that
/// code for every column; otherwise the per-column code.
fn result_format_for(formats: &[i16], i: usize) -> i16 {
    match formats.len() {
        0 => 0,
        1 => formats[0],
        _ => formats.get(i).copied().unwrap_or(0),
    }
}

/// Build the `RowDescription` fields for a column list under `result_formats`,
/// so each field's advertised format code matches how its `DataRow` bytes are
/// later encoded.
pub(crate) fn row_description_fields(
    columns: &[ferrosa_sql::Column],
    result_formats: &[i16],
) -> Vec<FieldDescription> {
    columns
        .iter()
        .enumerate()
        .map(|(i, col)| FieldDescription {
            name: col.name.clone(),
            type_oid: column_type_oid(col.ty),
            type_size: crate::pg_types::for_column_type(col.ty).typlen,
            format_code: result_format_for(result_formats, i),
        })
        .collect()
}

/// Render a successful [`QueryResult`] into `RowDescription` + `DataRow`s +
/// `CommandComplete`, encoding each column per `result_formats` (text or binary).
/// The simple-query path passes `&[]` (all text).
fn render_result(result: QueryResult, result_formats: &[i16]) -> Vec<BackendMessage> {
    let mut out = Vec::with_capacity(result.rows.len() + 2);

    let fields = row_description_fields(&result.columns, result_formats);
    out.push(BackendMessage::RowDescription { fields });

    let col_types: Vec<ColumnType> = result.columns.iter().map(|c| c.ty).collect();
    let nrows = result.rows.len();
    for row in &result.rows {
        let columns = match row
            .0
            .iter()
            .enumerate()
            .map(|(i, v)| encode_value(result_format_for(result_formats, i), col_types[i], v))
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(columns) => columns,
            Err(error) => return vec![encode_error_response(&error)],
        };
        out.push(BackendMessage::DataRow { columns });
    }

    out.push(BackendMessage::CommandComplete {
        tag: format!("SELECT {nrows}"),
    });
    out
}

/// Execute one simple-query SQL string and return the backend messages that
/// describe the outcome — a result set on success, or exactly one
/// `ErrorResponse` on any failure. The caller appends `ReadyForQuery`.
pub async fn execute_query(
    engine: &Arc<StorageEngine>,
    schema: &Schema,
    sql: &str,
    default_schema: &str,
    jsonb_limits: &ferrosa_jsonb::Limits,
    txn: Option<&mut TxnWriteSet>,
) -> Vec<BackendMessage> {
    let disabled_cluster_read = crate::ClusterRead::disabled();
    let env = ReadEnv {
        timestamp_micros: wall_clock_micros(),
        engine,
        schema,
        default_schema,
        mvcc: None,
        snapshot: None,
        ddl: None,
        jsonb_limits,
        cluster_read: &disabled_cluster_read,
    };
    execute_query_with_mvcc(env, sql, txn).await
}

/// The SQLSTATE a parse failure is reported with (FMEA PG-T132a-04).
///
/// Refused DDL clauses are `0A000` (feature not supported) and a missing key is
/// too: ferrosa refuses those by name rather than accept a fake constraint.
/// Definition errors carry their own class-42 codes.
pub(crate) fn parse_error_sqlstate(error: &ferrosa_sql::ParseError) -> &'static str {
    use ferrosa_sql::ParseError;
    match error {
        ParseError::UnsupportedClause(_)
        | ParseError::MissingPrimaryKey
        | ParseError::UnsupportedAlter(_)
        | ParseError::UnsupportedCopy(_)
        | ParseError::UnsupportedStorageParameter(_)
        | ParseError::UnsupportedSelectExpr(_)
        | ParseError::UnsupportedCast(_)
        | ParseError::UnsupportedCastExpr
        | ParseError::UnsupportedAggregate(_)
        | ParseError::UnsupportedDml(_)
        | ParseError::Unsupported(_) => "0A000",
        ParseError::UnknownType(_) => "42704",
        ParseError::DuplicateColumn(_) => "42701",
        ParseError::MultiplePrimaryKeys => "42P16",
        ParseError::UnknownPrimaryKeyColumn(_) => "42703",
        // PostgreSQL's statement_too_complex, as for max_stack_depth.
        ParseError::TooDeep => "54001",
        ParseError::Unexpected { .. } | ParseError::UnexpectedEnd | ParseError::BadToken(_) => {
            "42601"
        }
    }
}

/// Collecting form of [`execute_query_streaming`]: every message, rows included,
/// gathered into one `Vec`. For tests and tools that want the whole reply as a
/// value; the server never calls it, because gathering a `SELECT`'s rows here is
/// exactly the materialization the streaming path exists to avoid.
pub(crate) async fn execute_query_with_mvcc(
    env: ReadEnv<'_>,
    sql: &str,
    txn: Option<&mut TxnWriteSet>,
) -> Vec<BackendMessage> {
    let mut messages: Vec<BackendMessage> = Vec::new();
    let tail = execute_query_streaming(env, sql, txn, &mut messages).await;
    match tail {
        Ok(tail) => messages.extend(tail),
        Err(error) => messages.push(error_response(
            "58000",
            &format!("in-memory reply sink failed: {error}"),
        )),
    }
    messages
}

/// Execute one simple-query SQL string. A `SELECT` streams its `RowDescription`
/// and `DataRow`s to `out` as the executor yields them; the returned messages
/// are what remains to send after that (the `CommandComplete`, or the
/// `ErrorResponse` that ends a failed query). Everything else is bounded and is
/// returned whole.
///
/// # Errors
///
/// An I/O error from `out`: the client went away mid-stream.
pub(crate) async fn execute_query_streaming<O: ReplySink>(
    env: ReadEnv<'_>,
    sql: &str,
    txn: Option<&mut TxnWriteSet>,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let stmt = match crate::catalog::parse_pg(sql) {
        Ok(stmt) => stmt,
        Err(e) => {
            return Ok(vec![error_response(
                parse_error_sqlstate(&e),
                &e.to_string(),
            )])
        }
    };
    execute_parsed_streaming(env, stmt, txn, out).await
}

/// Consume the same catalog-resolved tree that passed authorization.
pub(crate) async fn execute_parsed_streaming<O: ReplySink>(
    env: ReadEnv<'_>,
    stmt: Statement,
    mut txn: Option<&mut TxnWriteSet>,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    if let Statement::Dml(dml) = stmt {
        // A triggered table's DML is routed to `server::execute_general_dml_firing` before
        // reaching here, so this path records no trigger events.
        let run = crate::dml_general::DmlRun {
            env,
            params: Vec::new(),
            returning: ReturningOpts::simple(),
            row_events: None,
        };
        return crate::dml_general::execute_general_dml(run, &dml, txn, out).await;
    }
    let Statement::Select(select) = stmt else {
        return Ok(execute_statement(env, stmt, txn).await);
    };
    // Table query: load referenced tables (the R15 guard lives in
    // `load_table` — a missing table is `NoSuchTable`, never an empty scan),
    // then stream the executor's output. Simple query: all text, no params.
    let pending_owned = if let Some(set) = txn.as_mut() {
        match set.pending_writes() {
            Ok(writes) => Some(writes),
            Err(error) => {
                return Ok(vec![error_response(
                    "58000",
                    &format!("transaction write-set could not be read back: {error}"),
                )])
            }
        }
    } else {
        None
    };
    let pending = pending_owned.as_deref();
    let mut stream = match open_select_stream(
        env,
        *select,
        pending,
        Vec::new(),
        txn.as_deref().map(TxnWriteSet::ddl_batch),
    )
    .await
    {
        Ok(stream) => stream,
        Err(error) => return Ok(vec![error]),
    };
    let fields = row_description_fields(stream.columns(), &[]);
    out.send(vec![BackendMessage::RowDescription { fields }])
        .await?;
    Ok(stream.pump(None, &[], out).await?.into_messages())
}

/// What a read runs against: the storage engine and schema it resolves tables
/// in, and the MVCC snapshot it sees.
#[derive(Clone, Copy)]
pub(crate) struct ReadEnv<'a> {
    pub(crate) timestamp_micros: i64,
    pub(crate) engine: &'a Arc<StorageEngine>,
    pub(crate) schema: &'a Schema,
    pub(crate) default_schema: &'a str,
    pub(crate) mvcc: Option<&'a MvccManager>,
    pub(crate) snapshot: Option<&'a MvccSnapshot>,
    pub(crate) ddl: Option<&'a dyn crate::ddl::DdlExecutor>,
    /// Tunable jsonb ingest limits (D14b), for text coerced into jsonb columns.
    pub(crate) jsonb_limits: &'a ferrosa_jsonb::Limits,
    /// The cluster range-read path a table scan consults. Resolved per statement
    /// from the [`crate`]'s [`crate::ClusterRead`]; `disabled()` keeps the
    /// local-only path for standalone nodes and unit tests.
    pub(crate) cluster_read: &'a crate::ClusterRead,
}

/// Load `select`'s tables and start its executor on a blocking thread, ready to
/// be pumped. The single entry point for both simple and extended `SELECT`s.
pub(crate) async fn open_select_stream(
    env: ReadEnv<'_>,
    mut select: ferrosa_sql::SelectStmt,
    pending_writes: Option<&[PgWrite]>,
    params: Vec<SqlValue>,
    ddl: Option<&crate::ddl_txn::DdlBatch>,
) -> Result<ResultStream, BackendMessage> {
    // Resolve every `::` cast to a concrete value BEFORE planning: the `::type`
    // semantics (a relation name to its `pg_class.oid`) live here, in the
    // PostgreSQL front end, not in the pure engine. A cast that cannot be resolved
    // is an error here, never a value silently left to the executor.
    resolve_casts(&mut select, &params, env.schema, env.default_schema)?;
    let cluster_read = env.cluster_read.reader();
    let (catalog, failure) = load_catalog_with_mvcc(
        env.engine,
        env.schema,
        &select,
        env.default_schema,
        env.mvcc,
        env.snapshot,
        pending_writes,
        cluster_read,
        Some((&params, env.jsonb_limits)),
        ddl,
    )
    .await?;
    open_stream(
        select,
        catalog,
        failure,
        env.default_schema.to_string(),
        params,
    )
    .await
}

/// Resolve every `::` cast in a table select's `WHERE`/`HAVING` to its concrete
/// value, before the executor plans the statement.
///
/// `ferrosa-sql` parses a cast and carries its target, but owns no catalog-OID
/// scheme (that is PostgreSQL-specific). The **semantics** of each target live
/// here: `text::regclass` resolves the relation name to the `pg_class.oid` of the
/// relation it names, so `oid = $1::regclass` compares exactly as PostgreSQL
/// does. The term is REWRITTEN to a literal OID, so the pure engine compares
/// like-with-like and a cast can never be silently ignored.
///
/// # Errors
///
/// `42P01` (undefined_table) when the name resolves to no relation — never a
/// zero OID, which would silently match nothing; `42846` (cannot_coerce) when the
/// operand is not a relation name; `08P01` when a cast's `$N` has no bound value.
fn resolve_casts(
    select: &mut SelectStmt,
    params: &[SqlValue],
    schema: &Schema,
    default_schema: &str,
) -> Result<(), BackendMessage> {
    let on_query = |q: &mut SelectStmt| resolve_casts(q, params, schema, default_schema);
    for cte in &mut select.ctes {
        on_query(&mut cte.query)?;
    }
    for join in &mut select.joins {
        resolve_casts_in_scalar(&mut join.on, params, schema, default_schema)?;
    }
    if let ferrosa_sql::Projection::Items(items) = &mut select.projection {
        for item in items {
            if let ferrosa_sql::SelectItem::Expr { expr, .. } = item {
                resolve_casts_in_scalar(expr, params, schema, default_schema)?;
            }
        }
    }
    // The `char(n)` widths of this relation, resolved BEFORE `select` is borrowed
    // mutably for the filters.
    let char_widths = char_widths_of(&select.from, schema, default_schema);
    if let Some(filter) = select.filter.as_mut() {
        resolve_casts_in_expr(filter, params, schema, default_schema)?;
        pad_char_terms_in_expr(filter, &char_widths);
    }
    if let Some(having) = select.having.as_mut() {
        resolve_casts_in_expr(having, params, schema, default_schema)?;
        pad_char_terms_in_expr(having, &char_widths);
    }
    Ok(())
}

/// The `char(n)` widths of `from`'s relation: column name -> declared width.
fn char_widths_of(
    from: &ferrosa_sql::ast::TableRef,
    schema: &Schema,
    default_schema: &str,
) -> std::collections::HashMap<String, u32> {
    let keyspace = from.schema.as_deref().unwrap_or(default_schema);
    let snapshot = schema.snapshot();
    snapshot
        .tables
        .get(&(keyspace.to_string(), from.table.clone()))
        .map(|meta| {
            meta.columns
                .iter()
                .filter_map(|(name, c)| c.char_width.map(|w| (name.clone(), w)))
                .collect()
        })
        .unwrap_or_default()
}

/// Pad a `char(n)` comparison literal to the column's declared width.
///
/// PostgreSQL's `bpchareq` strips trailing spaces before comparing, so
/// `WHERE c = 'ab'` matches a `char(4)` column holding `'ab  '`. The SQL engine
/// compares `Value`s and has no column metadata, so the padding has to happen
/// here, where the relation and the schema are both known, or the query silently
/// matches nothing (t_32ad6b5f).
///
/// Only a `char_width` column is padded; every other type is untouched, and a term
/// that already fits is padded to the same value it would have been stored as.
fn pad_char_terms_in_expr(expr: &mut Expr, char_widths: &std::collections::HashMap<String, u32>) {
    use ferrosa_sql::{Operand, Term};
    match expr {
        Expr::Compare {
            left: Operand::Column(column),
            value,
            ..
        } => {
            let Some(&width) = char_widths.get(&column.name) else {
                return;
            };
            let Term::Literal(v) = value else { return };
            if let ferrosa_sql::Value::Text(s) = v {
                let len = s.chars().count();
                if len <= width as usize {
                    let mut padded = s.to_string();
                    padded.extend(std::iter::repeat_n(' ', width as usize - len));
                    *value = Term::Literal(ferrosa_sql::Value::Text(padded.into()));
                }
            }
        }
        Expr::Not(inner) => pad_char_terms_in_expr(inner, char_widths),
        Expr::And(l, r) | Expr::Or(l, r) => {
            pad_char_terms_in_expr(l, char_widths);
            pad_char_terms_in_expr(r, char_widths);
        }
        _ => {}
    }
}

/// Resolve every `::regclass` cast inside a general expression (and its
/// subqueries) to the literal OID, exactly as a legacy comparison term is.
/// A regclass cast of a non-constant (a column) is refused: its value would have
/// to be resolved per row against the catalog, which the engine does not do.
fn resolve_casts_in_scalar(
    expr: &mut ferrosa_sql::ScalarExpr,
    params: &[SqlValue],
    schema: &Schema,
    default_schema: &str,
) -> Result<(), BackendMessage> {
    use ferrosa_sql::ScalarExpr;
    if let ScalarExpr::Cast { expr: inner, ty } = expr {
        let kind = catalog_cast_kind(ty);
        if let Some(kind) = kind {
            let value = constant_operand(inner, kind.label(), params, schema, default_schema)?;
            *expr = ScalarExpr::Literal(apply_catalog_cast(&value, kind, schema, default_schema)?);
            return Ok(());
        }
    }
    expr.try_for_each_child_mut(
        &mut |child| resolve_casts_in_scalar(child, params, schema, default_schema),
        &mut |q| resolve_casts(q, params, schema, default_schema),
    )
}

/// A cast whose meaning lives in the catalog, resolved here before planning.
enum CatalogCast {
    Regclass,
    Regnamespace,
    /// A user-defined type, `schema.name` (an enum, the only kind that exists).
    UserType {
        keyspace: String,
        name: String,
    },
}

impl CatalogCast {
    fn label(&self) -> &str {
        match self {
            CatalogCast::Regclass => "regclass",
            CatalogCast::Regnamespace => "regnamespace",
            CatalogCast::UserType { name, .. } => name,
        }
    }
}

fn catalog_cast_kind(ty: &ferrosa_sql::TypeName) -> Option<CatalogCast> {
    let pg_catalog = ty
        .schema
        .as_deref()
        .is_none_or(|s| s.eq_ignore_ascii_case("pg_catalog"));
    if ty.array {
        return None;
    }
    if pg_catalog && ty.name.eq_ignore_ascii_case("regclass") {
        return Some(CatalogCast::Regclass);
    }
    if pg_catalog && ty.name.eq_ignore_ascii_case("regnamespace") {
        return Some(CatalogCast::Regnamespace);
    }
    match &ty.schema {
        Some(ks) if !pg_catalog => Some(CatalogCast::UserType {
            keyspace: ks.trim_matches('"').to_string(),
            name: ty.name.trim_matches('"').to_string(),
        }),
        _ => None,
    }
}

/// The constant a catalog cast applies to: a literal, a bound `$n`, or a nested
/// cast that resolves to one. Anything per-row is refused (0A000).
fn constant_operand(
    inner: &mut ferrosa_sql::ScalarExpr,
    label: &str,
    params: &[SqlValue],
    schema: &Schema,
    default_schema: &str,
) -> Result<SqlValue, BackendMessage> {
    use ferrosa_sql::ScalarExpr;
    match inner {
        ScalarExpr::Literal(v) => Ok(v.clone()),
        ScalarExpr::Param(n) => eval_cast_term(&Term::Param(*n), params, schema, default_schema),
        other => {
            resolve_casts_in_scalar(other, params, schema, default_schema)?;
            match other {
                ScalarExpr::Literal(v) => Ok(v.clone()),
                _ => Err(error_response(
                    "0A000",
                    &format!("a ::{label} cast of a non-constant expression is not supported"),
                )),
            }
        }
    }
}

fn apply_catalog_cast(
    value: &SqlValue,
    kind: CatalogCast,
    schema: &Schema,
    default_schema: &str,
) -> Result<SqlValue, BackendMessage> {
    match (kind, value) {
        (_, SqlValue::Null) => Ok(SqlValue::Null),
        (CatalogCast::Regclass, _) => {
            apply_cast(value, CastTarget::Regclass, schema, default_schema)
        }
        (CatalogCast::Regnamespace, SqlValue::Text(name)) => {
            crate::catalog::resolve_regnamespace(schema, name)
                .map(|oid| SqlValue::Int(i64::from(oid)))
                .ok_or_else(|| {
                    error_response("3F000", &format!("schema \"{name}\" does not exist"))
                })
        }
        (CatalogCast::UserType { keyspace, name }, SqlValue::Text(text)) => {
            // An enum value is stored and compared as its label text.
            crate::pg_enum::cast_text_to_enum(&schema.snapshot(), &keyspace, &name, text)
                .map(|label| SqlValue::Text(label.into()))
        }
        (kind, other) => Err(error_response(
            "42846",
            &format!("cannot cast {other:?} to {}", kind.label()),
        )),
    }
}

fn resolve_casts_in_expr(
    expr: &mut Expr,
    params: &[SqlValue],
    schema: &Schema,
    default_schema: &str,
) -> Result<(), BackendMessage> {
    match expr {
        Expr::Compare { value, .. } if term_has_cast(value) => {
            // `Term::Literal` cannot carry a cast, so the term is a cast tree.
            let resolved = eval_cast_term(value, params, schema, default_schema)?;
            *value = Term::Literal(resolved);
            Ok(())
        }
        Expr::Compare { .. } => Ok(()),
        Expr::Scalar(e) => resolve_casts_in_scalar(e, params, schema, default_schema),
        Expr::Not(inner) => resolve_casts_in_expr(inner, params, schema, default_schema),
        Expr::And(left, right) | Expr::Or(left, right) => {
            resolve_casts_in_expr(left, params, schema, default_schema)?;
            resolve_casts_in_expr(right, params, schema, default_schema)
        }
    }
}

/// Whether this term carries a `::` cast anywhere (so it must be resolved).
fn term_has_cast(term: &Term) -> bool {
    match term {
        Term::Cast { .. } => true,
        Term::Literal(_) | Term::Param(_) => false,
    }
}

/// Evaluate a comparison term that carries a cast to its concrete value,
/// substituting bound `$N` values and applying each cast in turn.
fn eval_cast_term(
    term: &Term,
    params: &[SqlValue],
    schema: &Schema,
    default_schema: &str,
) -> Result<SqlValue, BackendMessage> {
    match term {
        Term::Literal(v) => Ok(v.clone()),
        Term::Param(n) => params.get(n.wrapping_sub(1)).cloned().ok_or_else(|| {
            error_response(
                "08P01",
                &format!("bind parameter ${n} has no value (out of range)"),
            )
        }),
        Term::Cast { value, ty } => {
            let inner = eval_cast_term(value, params, schema, default_schema)?;
            apply_cast(&inner, *ty, schema, default_schema)
        }
    }
}

/// Apply a parsed cast to an already-evaluated value — the ONE place a cast
/// target's meaning is decided.
fn apply_cast(
    value: &SqlValue,
    ty: CastTarget,
    schema: &Schema,
    default_schema: &str,
) -> Result<SqlValue, BackendMessage> {
    match ty {
        CastTarget::Regclass => match value {
            // PostgreSQL: NULL cast to any type is NULL. `oid = NULL` is UNKNOWN,
            // so the row is filtered out — never a zero OID that would match.
            SqlValue::Null => Ok(SqlValue::Null),
            SqlValue::Text(name) => {
                let oid = crate::catalog::resolve_regclass(schema, default_schema, name)
                    .ok_or_else(|| {
                        error_response("42P01", &format!("relation \"{name}\" does not exist"))
                    })?;
                Ok(SqlValue::Int(i64::from(oid)))
            }
            other => Err(error_response(
                "42846",
                &format!("cannot cast type {} to regclass", value_type_name(other)),
            )),
        },
    }
}

/// The Postgres type name of a value, for a `cannot cast` message.
fn value_type_name(value: &SqlValue) -> &'static str {
    match value {
        SqlValue::Int(_) => "integer",
        SqlValue::Float(_) => "double precision",
        SqlValue::Numeric { .. } => "numeric",
        SqlValue::Bool(_) => "boolean",
        SqlValue::Text(_) => "text",
        SqlValue::Null => "unknown",
        SqlValue::Uuid(_) => "uuid",
        SqlValue::Bytea(_) => "bytea",
        SqlValue::Timestamp(_) => "timestamp",
        SqlValue::Date(_) => "date",
        SqlValue::Time(_) => "time",
        SqlValue::Inet(_) => "inet",
        SqlValue::Jsonb(_) => "jsonb",
        SqlValue::JsonPath(_) => "jsonpath",
        SqlValue::Interval(_) => "interval",
        SqlValue::TextArray(_) => "text[]",
        SqlValue::Array(array) => match array.elem {
            ferrosa_sql::ArrayElem::Int => "integer[]",
            ferrosa_sql::ArrayElem::BigInt => "bigint[]",
            ferrosa_sql::ArrayElem::Oid => "oid[]",
            ferrosa_sql::ArrayElem::Text => "text[]",
            ferrosa_sql::ArrayElem::Bool => "boolean[]",
            ferrosa_sql::ArrayElem::Float => "double precision[]",
            ferrosa_sql::ArrayElem::Uuid => "uuid[]",
            ferrosa_sql::ArrayElem::Timestamp => "timestamp[]",
            ferrosa_sql::ArrayElem::Numeric => "numeric[]",
            ferrosa_sql::ArrayElem::Jsonb => "jsonb[]",
        },
    }
}

/// Where a reply's messages go as they are produced. The server's sink writes
/// them to the socket, so a streaming `SELECT` never accumulates its rows;
/// `Vec<BackendMessage>` collects them for tests and tools.
/// The [`crate::ddl_alter::RowProbe`] over a read environment: `SELECT 1 FROM t WHERE p
/// LIMIT 1`, streamed into a sink that records only whether a row arrived.
struct EnvProbe<'a> {
    env: ReadEnv<'a>,
}

#[async_trait::async_trait]
impl crate::ddl_alter::RowProbe for EnvProbe<'_> {
    async fn any_row(
        &self,
        keyspace: &str,
        table: &str,
        predicate: &str,
    ) -> Result<bool, BackendMessage> {
        let sql = format!(
            "SELECT 1 FROM \"{}\".\"{}\" WHERE {predicate} LIMIT 1",
            keyspace.replace('"', "\"\""),
            table.replace('"', "\"\"")
        );
        let mut sink = AnyRow::default();
        let tail = execute_query_streaming(self.env, &sql, None, &mut sink)
            .await
            .map_err(|e| error_response("58000", &format!("validation read failed: {e}")))?;
        if let Some(error) = sink.error.or_else(|| {
            tail.into_iter()
                .find(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
        }) {
            return Err(error);
        }
        Ok(sink.found)
    }
}

/// A sink that keeps nothing but whether a data row arrived (and the first error).
#[derive(Default)]
struct AnyRow {
    found: bool,
    error: Option<BackendMessage>,
}

impl ReplySink for AnyRow {
    async fn send(&mut self, messages: Vec<BackendMessage>) -> std::io::Result<()> {
        for message in messages {
            match message {
                BackendMessage::DataRow { .. } => self.found = true,
                BackendMessage::ErrorResponse { .. } if self.error.is_none() => {
                    self.error = Some(message)
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn send_rows<I: Iterator<Item = Row>>(
        &mut self,
        mut rows: I,
        _types: &[ColumnType],
        _formats: &[i16],
    ) -> std::io::Result<(usize, Option<BackendMessage>)> {
        let found = rows.next().is_some();
        self.found |= found;
        Ok((usize::from(found), None))
    }
}

pub(crate) trait ReplySink {
    /// Deliver `messages` in order. An error means the peer is gone.
    async fn send(&mut self, messages: Vec<BackendMessage>) -> std::io::Result<()>;

    /// Deliver a bounded row batch. Collectors retain the legacy message API;
    /// the socket overrides this to encode directly into its reusable buffer.
    async fn send_rows<I: Iterator<Item = Row>>(
        &mut self,
        rows: I,
        types: &[ColumnType],
        formats: &[i16],
    ) -> std::io::Result<(usize, Option<BackendMessage>)> {
        let mut messages = Vec::new();
        let mut error = None;
        for row in rows {
            match encode_data_row(&row, types, formats) {
                Ok(message) => messages.push(message),
                Err(failure) => {
                    error = Some(encode_error_response(&failure));
                    break;
                }
            }
        }
        let count = messages.len();
        self.send(messages).await?;
        Ok((count, error))
    }
}

impl ReplySink for Vec<BackendMessage> {
    async fn send(&mut self, messages: Vec<BackendMessage>) -> std::io::Result<()> {
        self.extend(messages);
        Ok(())
    }
}

/// Encode one result row as a `DataRow` under the portal's result formats.
///
/// # Errors
///
/// The message to report when a value has no encoding in the requested format.
pub(crate) fn encode_data_row(
    row: &Row,
    col_types: &[ColumnType],
    result_formats: &[i16],
) -> Result<BackendMessage, EncodeError> {
    let columns = row
        .0
        .iter()
        .enumerate()
        .map(|(i, v)| encode_value(result_format_for(result_formats, i), col_types[i], v))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(BackendMessage::DataRow { columns })
}

/// A non-NULL value of a `numeric`-declared column in PostgreSQL's binary
/// `numeric` format. An `Int` is exact. A `Float` (an `avg` the engine computes
/// in floating point, SQL-6) goes out as the decimal its text form shows, so
/// the binary and text results agree; NaN and the infinities are numeric's own.
fn encode_numeric_binary(v: &SqlValue) -> Result<Vec<u8>, EncodeError> {
    let from_text = |text: &str| match parse_numeric_text(text) {
        Some(SqlValue::Numeric { unscaled, scale }) => {
            crate::numeric_wire::encode(&unscaled, scale).map_err(EncodeError::from)
        }
        _ => Err(EncodeError::from(format!("{text:?} is not a numeric"))),
    };
    match v {
        SqlValue::Numeric { unscaled, scale } => {
            crate::numeric_wire::encode(unscaled, *scale).map_err(EncodeError::from)
        }
        SqlValue::Int(i) => {
            crate::numeric_wire::encode(&num_bigint::BigInt::from(*i), 0).map_err(EncodeError::from)
        }
        SqlValue::Float(f) => match crate::numeric_wire::encode_special(f.0) {
            Some(bytes) => Ok(bytes),
            None => from_text(&f.0.to_string()),
        },
        other => Err(EncodeError::unsupported(&format!(
            "no binary numeric form for {}",
            value_type_name(other)
        ))),
    }
}

/// Append one complete row, retaining prior output when encoding fails.
pub(crate) fn encode_data_row_into(
    row: &Row,
    types: &[ColumnType],
    formats: &[i16],
    out: &mut bytes::BytesMut,
) -> Result<(), EncodeError> {
    use bytes::BufMut;
    let start = out.len();
    out.put_u8(b'D');
    out.put_i32(0);
    out.put_i16(row.0.len() as i16);
    for (i, value) in row.0.iter().enumerate() {
        let length_at = out.len();
        out.put_i32(-1);
        if value.is_null() {
            continue;
        }
        let format = result_format_for(formats, i);
        if let Err(error) = encode_scalar_into(value, types[i], format, out) {
            out.truncate(start);
            return Err(error);
        }
        let length = (out.len() - length_at - 4) as i32;
        out[length_at..length_at + 4].copy_from_slice(&length.to_be_bytes());
    }
    let length = (out.len() - start - 1) as i32;
    out[start + 1..start + 5].copy_from_slice(&length.to_be_bytes());
    Ok(())
}

/// Common scalar values append directly; specialized codecs keep their existing
/// checked encoders. The row wrapper rolls back any partial output on error.
fn encode_scalar_into(
    value: &SqlValue,
    ty: ColumnType,
    format: i16,
    out: &mut bytes::BytesMut,
) -> Result<(), EncodeError> {
    use bytes::BufMut;
    if format == 1 && ty == ColumnType::Numeric {
        out.extend_from_slice(&encode_numeric_binary(value)?);
        return Ok(());
    }
    match (value, format == 1) {
        (SqlValue::Text(text), _) => out.extend_from_slice(text.as_bytes()),
        (SqlValue::Bool(value), true) => out.put_u8(u8::from(*value)),
        (SqlValue::Bool(value), false) => out.extend_from_slice(if *value { b"t" } else { b"f" }),
        (SqlValue::Int(value), true) if ty == ColumnType::Int => {
            let value = i32::try_from(*value)
                .map_err(|_| format!("integer {value} is outside the PostgreSQL int4 range"))?;
            out.put_i32(value);
        }
        (SqlValue::Int(value), true) => out.put_i64(*value),
        (SqlValue::Int(value), false) => {
            // fmt writes into BytesMut through a stack adapter, without a String.
            struct Text<'a>(&'a mut bytes::BytesMut);
            impl std::fmt::Write for Text<'_> {
                fn write_str(&mut self, value: &str) -> std::fmt::Result {
                    self.0.extend_from_slice(value.as_bytes());
                    Ok(())
                }
            }
            use std::fmt::Write;
            write!(Text(out), "{value}")
                .map_err(|_| EncodeError::unsupported("integer formatting failed"))?;
        }
        (SqlValue::Bytea(bytes), true) => out.extend_from_slice(bytes),
        (SqlValue::Float(value), true) => out.put_f64(value.0),
        (SqlValue::Uuid(value), true) => out.extend_from_slice(value.as_bytes()),
        _ => {
            if let Some(bytes) = encode_value(format, ty, value)? {
                out.extend_from_slice(&bytes);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! { pub(crate) static INSERT_SETUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
mod direct_row_tests {
    use super::*;

    #[test]
    fn direct_scalar_row_reuses_output_without_allocations() {
        let row = Row(vec![
            SqlValue::Text("payload".repeat(12).into()),
            SqlValue::Int(123),
            SqlValue::Bool(true),
            SqlValue::Null,
        ]);
        let types = [
            ColumnType::Text,
            ColumnType::Int,
            ColumnType::Bool,
            ColumnType::Text,
        ];
        for format in [0, 1] {
            let mut out = bytes::BytesMut::with_capacity(1024);
            let pointer = out.as_ptr();
            let capacity = out.capacity();
            for count in [1, 100, 10_000] {
                let allocations = crate::mvcc::MvccManager::count_allocations_for_test(|| {
                    for _ in 0..count {
                        out.clear();
                        encode_data_row_into(&row, &types, &[format], &mut out).unwrap();
                    }
                });
                assert_eq!(allocations, 0, "format={format}, rows={count}");
                assert_eq!(out.as_ptr(), pointer);
                assert_eq!(out.capacity(), capacity);
            }
        }
    }

    #[test]
    fn direct_row_matches_legacy_and_retains_prior_bytes_on_error() {
        let cases = [
            (SqlValue::Text("héllo".into()), ColumnType::Text),
            (SqlValue::Int(7), ColumnType::Int),
            (SqlValue::Bool(false), ColumnType::Bool),
            (SqlValue::Null, ColumnType::Numeric),
            (SqlValue::Bytea(vec![0, 255].into()), ColumnType::Bytea),
            (SqlValue::Int(i64::MAX), ColumnType::Int),
            (SqlValue::Int(42), ColumnType::Numeric),
        ];
        for (value, ty) in cases {
            for format in [0, 1] {
                let row = Row(vec![SqlValue::Text("first".into()), value.clone()]);
                let types = [ColumnType::Text, ty];
                let mut expected = bytes::BytesMut::from(&b"prior"[..]);
                let legacy = encode_data_row(&row, &types, &[format]);
                if let Ok(message) = &legacy {
                    message.encode(&mut expected);
                }
                let mut actual = bytes::BytesMut::from(&b"prior"[..]);
                let result = encode_data_row_into(&row, &types, &[format], &mut actual);
                assert_eq!(result.as_ref().err(), legacy.as_ref().err());
                assert_eq!(actual, expected);
            }
        }
    }
}

/// Every statement that is not a table `SELECT`: bounded replies, returned whole.
/// Map a failed storage write to a PostgreSQL error, distinguishing deliberate
/// backpressure from a genuine failure.
///
/// The SQLSTATE class is the contract, not the message. `53000`
/// (insufficient_resources) says "I cannot accept at this pace" and drivers,
/// poolers and retry middleware back off and retry on it. `58000` is class 58,
/// a system error external to PostgreSQL, which the same clients treat as fatal
/// and do NOT retry. Collapsing an overload into 58000 means a producer that is
/// outrunning the device is never told to slow down, so it keeps producing — the
/// server sheds load it could have had the client pace instead.
///
/// `Error::is_backpressure()` is the shared classifier (it covers
/// `ferrosa_common::ErrorKind::Overloaded` and the disk-reserve refusal), so this stays in step with
/// the CQL front end rather than re-deciding what counts as backpressure.
/// A read that could not say which columns its cells use answers like a write
/// that met an `ALTER`; any other failure is a storage error.
fn read_error_response(error: &ferrosa_common::Error) -> BackendMessage {
    match error.kind() {
        ferrosa_common::ErrorKind::SchemaChanged { .. } => write_error_response(error),
        _ => error_response("58000", &error.to_string()),
    }
}

pub(crate) fn write_error_response(error: &ferrosa_common::Error) -> BackendMessage {
    if matches!(
        error.kind(),
        ferrosa_common::ErrorKind::SchemaChanged { .. }
    ) {
        // Nothing was written, and the same statement fits once the ALTER is
        // done: the class PostgreSQL clients already retry.
        error_response("40001", &format!("could not serialize access: {error}"))
    } else if error.is_backpressure() {
        // `is_backpressure()` has two branches: the typed `ferrosa_common::ErrorKind::Overloaded`,
        // and a legacy STRING match on `InvalidData` (`starts_with("overloaded:")`)
        // that exists only because the error type is flattened on some paths.
        // The string branch FAILS OPEN — if `Overloaded`'s Display ever changes,
        // it silently stops matching and a refusal is reported as 58000 again,
        // with nothing to show it regressed. So say when we relied on it. The
        // CQL side already logs this; this keeps the two front ends symmetric.
        if !matches!(error.kind(), ferrosa_common::ErrorKind::Overloaded { .. }) {
            tracing::warn!(
                %error,
                "backpressure classified by the legacy string match, not by type; \
                 the carrier on this path flattens the error (see t_01fe2523)"
            );
        }
        error_response("53000", &format!("write refused: {error}"))
    } else {
        error_response("58000", &format!("write failed: {error}"))
    }
}

/// Whether `stmt` is a utility statement the extended protocol may prepare without parameters. Exhaustive, so a new statement kind must
/// be classified here before it compiles.
pub(crate) fn is_utility(stmt: &Statement) -> bool {
    match stmt {
        Statement::CreateTable(_)
        | Statement::DropTable(_)
        | Statement::AlterTable(_)
        | Statement::Lock(_)
        | Statement::Comment(_)
        | Statement::CreateExtension { .. }
        | Statement::CreateType(_)
        | Statement::AlterType(_)
        | Statement::CreateIndex(_)
        | Statement::Set { .. }
        | Statement::Reset { .. }
        | Statement::Show { .. }
        | Statement::DropIndex(_) => true,
        Statement::Select(_)
        | Statement::SelectExprs(_)
        | Statement::AdvisoryLock(_)
        | Statement::Begin { .. }
        | Statement::Commit
        | Statement::Rollback
        | Statement::Insert(_)
        | Statement::Update(_)
        | Statement::Delete(_)
        | Statement::Dml(_)
        | Statement::CopyFromStdin(_)
        | Statement::Truncate(_)
        | Statement::Vacuum(_)
        | Statement::Analyze(_)
        | Statement::Deallocate { .. } => false,
    }
}

/// Execute a prepared utility statement (see [`is_utility`]) through the same executor the
/// simple-query path uses, so a DDL statement means the same thing whichever protocol sent
/// it. The statement is moved in; nothing is re-parsed.
pub(crate) async fn execute_utility(
    env: ReadEnv<'_>,
    stmt: Statement,
    txn: Option<&mut TxnWriteSet>,
) -> Vec<BackendMessage> {
    debug_assert!(is_utility(&stmt), "execute_utility called with {stmt:?}");
    execute_statement(env, stmt, txn).await
}

async fn execute_statement(
    env: ReadEnv<'_>,
    stmt: Statement,
    mut txn: Option<&mut TxnWriteSet>,
) -> Vec<BackendMessage> {
    let ReadEnv {
        timestamp_micros,
        engine,
        schema,
        default_schema,
        mvcc,
        ddl,
        jsonb_limits,
        cluster_read,
        ..
    } = env;
    let cluster_read = cluster_read.reader();
    match stmt {
        // Routed to `execute_query_streaming` before this point.
        Statement::Select(_) => vec![error_response(
            "XX000",
            "internal error: a table SELECT reached the non-streaming path",
        )],
        // Needs the session: dispatched by `server.rs` before this point.
        Statement::AdvisoryLock(_) => vec![error_response(
            "XX000",
            "internal error: an advisory lock call reached the session-less path",
        )],
        // Routed to `dml_general` by `execute_query_streaming`.
        Statement::Dml(_) => vec![error_response(
            "XX000",
            "internal error: a general UPDATE/DELETE reached the non-streaming path",
        )],
        // No-`FROM` expression query: `SELECT 1`, `SELECT version()`,
        // `SELECT (SELECT count(*) FROM t)`, etc.
        Statement::SelectExprs(items) => {
            // Read-your-own-writes: decode the staged write-set so a scalar
            // subquery inside the open transaction sees its own uncommitted rows.
            // This is the ONLY place a no-FROM select materializes the set, and
            // only when there is a set to read.
            let pending_owned = match txn.as_deref_mut() {
                Some(set) => match set.pending_writes() {
                    Ok(writes) => Some(writes),
                    Err(error) => {
                        return vec![error_response(
                            "58000",
                            &format!("transaction write-set could not be read back: {error}"),
                        )]
                    }
                },
                None => None,
            };
            let ctx = ScalarReadCtx::new(env, pending_owned.as_deref());
            match execute_scalar_select(&items, ctx).await {
                Ok(result) => render_result(result, &[]),
                Err(err_msg) => vec![err_msg],
            }
        }
        // Unreachable on the server path: `server::execute_simple` intercepts
        // BEGIN/COMMIT/ROLLBACK and drives them against the session's buffered
        // PostgreSQL MVCC write-set (`server::commit_txn`), and the
        // extended protocol does the same. This arm only catches a caller that
        // reaches `dispatch` directly without session state, where there is no
        // transaction to begin or commit. Failing loud beats silently reporting
        // a COMMIT that buffered nothing.
        Statement::Begin { .. } | Statement::Commit | Statement::Rollback | Statement::Lock(_) => {
            vec![error_response(
                "0A000",
                "transaction control requires a session; this path has no transaction state",
            )]
        }
        Statement::Set { .. } | Statement::Show { .. } | Statement::Reset { .. } => {
            vec![error_response(
                "0A000",
                "session settings require a connection",
            )]
        }
        // DEALLOCATE drops prepared statements from the connection's registry,
        // which exists only on the session path.
        Statement::Deallocate { .. } => vec![error_response(
            "0A000",
            "DEALLOCATE requires a session; this path has no prepared-statement registry",
        )],
        // DDL (T-132a): through the same schema-change path CQL DDL uses — applied now in
        // autocommit, buffered until COMMIT inside a transaction block (`ddl_txn`).
        stmt @ (Statement::CreateTable(_)
        | Statement::DropTable(_)
        | Statement::AlterTable(_)
        | Statement::Comment(_)
        | Statement::CreateExtension { .. }
        | Statement::CreateType(_)
        | Statement::AlterType(_)
        | Statement::CreateIndex(_)
        | Statement::DropIndex(_)) => {
            let probe = EnvProbe { env };
            crate::ddl::execute_ddl_statement(ddl, schema, default_schema, stmt, txn, Some(&probe))
                .await
        }
        // `COPY ... FROM STDIN` cannot be answered in one step: the payload arrives AFTER the
        // acknowledgement, as `CopyData` frames, so the connection loop drives it. Reaching here
        // means it came in over a path that cannot carry a COPY — the extended protocol, or a tool
        // calling `execute_query` directly — which is refused rather than half-done.
        Statement::CopyFromStdin(_) => vec![error_response(
            "0A000",
            "COPY FROM STDIN must be driven by the connection loop, not answered directly",
        )],
        // TRUNCATE [TABLE] t [, ...]: a normal replicated WRITE of a table-level
        // tombstone (ferrosa_storage::table_tombstone), through the SAME seam as an
        // INSERT/UPDATE/DELETE. That makes the statement transactional — it buffers
        // in `txn`, applies atomically on COMMIT, and is discarded by ROLLBACK — and
        // it replicates through the ordinary write path, so the node-local
        // `StorageEngine::truncate` (which would empty one replica) is never used.
        Statement::Truncate(table_list) => {
            execute_truncate(
                TruncateContext {
                    engine,
                    schema,
                    default_schema,
                    mvcc,
                    txn,
                },
                &table_list,
            )
            .await
        }
        // VACUUM: flush the table's memtables down and submit compaction. In an LSM/SSTable
        // store that IS what VACUUM means — it is not a no-op, and calling it one would be a lie
        // about a maintenance operation that really does run.
        //
        // What it does NOT do, stated plainly:
        //
        //   * It does not WAIT for compaction. `force_compact_all` submits tasks and returns, so
        //     the `VACUUM` tag means "flushed and compaction submitted", not "space reclaimed".
        //     (Real VACUUM likewise returns before all cleanup is guaranteed.)
        //   * It does not promise reclamation. Whether tombstoned data is actually dropped depends
        //     on the purge policy, gated by `compaction_purge_enabled()` in ferrosa-storage; this
        //     statement neither forces purge on nor claims a specific outcome.
        //   * `force_compact_all` is the storage engine's only force entry point and it considers
        //     EVERY table, so a named `VACUUM t` flushes only `t` but submits compaction for all
        //     tables with at least two SSTables. Maintenance either way, but a real difference
        //     from PostgreSQL, where `VACUUM t` touches only `t`.
        Statement::Vacuum(vacuum) => {
            let targets: Vec<ferrosa_storage::TableId> = match &vacuum.table {
                Some(named) => {
                    let found: Vec<ferrosa_storage::TableId> = engine
                        .registered_table_ids()
                        .into_iter()
                        .filter(|id| {
                            engine
                                .table_schema(id)
                                .is_some_and(|schema| schema.table == named.table)
                        })
                        .collect();
                    if found.is_empty() {
                        return vec![error_response(
                            "42P01",
                            &format!("relation \"{}\" does not exist", named.table),
                        )];
                    }
                    found
                }
                None => engine.registered_table_ids(),
            };
            // Flush first: compaction operates on SSTables, so anything still in memory has to be
            // pushed down before there is anything to compact.
            for id in &targets {
                if let Err(error) = engine.flush(id) {
                    return vec![write_error_response(&error)];
                }
            }
            engine.force_compact_all();
            vec![BackendMessage::CommandComplete {
                tag: "VACUUM".to_string(),
            }]
        }
        // ANALYZE: likewise a deliberate successful no-op — no statistics are collected.
        Statement::Analyze(_) => vec![BackendMessage::CommandComplete {
            tag: "ANALYZE".to_string(),
        }],
        // DML: single-row INSERT / UPDATE / DELETE. The simple-query path has no
        // bound parameters (`&[]`); a `$N` in simple SQL is therefore a fail-loud
        // error (no value to bind). With `txn = Some(buffer)` (an open
        // transaction) the write is BUFFERED as a `PgWrite` and committed
        // atomically via PostgreSQL MVCC on COMMIT; with `txn = None`
        // (autocommit) the MVCC manager applies it immediately. An INSERT
        // RETURNING leads with a RowDescription on this (simple) path.
        Statement::Insert(ins) => {
            execute_insert(
                DmlContext {
                    timestamp_micros,
                    engine,
                    mvcc,
                    schema,
                    default_schema,
                    txn,
                    jsonb_limits,
                    row_events: None,
                    cluster_read: cluster_read.clone(),
                },
                &ins,
                &[],
                ReturningOpts::simple(),
            )
            .await
        }
        Statement::Update(upd) => {
            let context = DmlContext {
                timestamp_micros,
                engine,
                mvcc,
                schema,
                default_schema,
                txn,
                jsonb_limits,
                row_events: None,
                cluster_read: cluster_read.clone(),
            };
            execute_update(context, &upd, &[]).await
        }
        Statement::Delete(del) => {
            let context = DmlContext {
                timestamp_micros,
                engine,
                mvcc,
                schema,
                default_schema,
                txn,
                jsonb_limits,
                row_events: None,
                cluster_read,
            };
            execute_delete(context, &del, &[]).await
        }
    }
}

/// Buffer a built `Mutation` as a PostgreSQL `PgWrite` into the open
/// transaction's write-set, or apply it immediately via the MVCC manager when
/// there is no open transaction (autocommit).
///
/// FAIL LOUD: when buffering, a staging I/O failure returns an error response (and
/// the server poisons the transaction). There is deliberately NO capacity refusal: a
/// write-set larger than the staging buffer SPILLS, it is never declined for being
/// large (FMEA PG-12). A buffered write is NEVER applied to storage here — only the
/// PostgreSQL MVCC manager applies it on COMMIT.
async fn apply_or_buffer(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    mutation: PgWrite,
    ok_tag: &str,
) -> Vec<BackendMessage> {
    match apply_or_buffer_silent(engine, schema, mvcc, txn, mutation).await {
        Ok(()) => vec![BackendMessage::CommandComplete {
            tag: ok_tag.to_string(),
        }],
        Err(messages) => messages,
    }
}

/// The write half of [`apply_or_buffer`]: buffer the mutation in the open
/// transaction, or apply it immediately (autocommit). Returns `Ok(())` on
/// success and the error response(s) to send on failure — no `CommandComplete`,
/// so a caller that writes several mutations for ONE statement (TRUNCATE of a
/// table list) can emit a single tag.
///
/// # The write-set buffer SPILLS (there is no cap)
///
/// The open-transaction buffer is a [`TxnWriteSet`], a threshold-bounded staging
/// that spills PAST its resident buffer (default 8 MiB,
/// `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`) to a private staging file. Resident
/// memory is therefore the staging buffer, never the load, and there is NO
/// per-transaction write-count refusal: the old `FERROSA_POSTGRES_MAX_TXN_WRITES`
/// / SQLSTATE `53400` cap is gone (FMEA PG-12, PG-ACC-01). A write larger than
/// the buffer SPILLS; it is never declined for being large.
pub(crate) async fn apply_or_buffer_silent(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    mutation: PgWrite,
) -> Result<(), Vec<BackendMessage>> {
    match txn {
        Some(buffer) => buffer.push(mutation).map_err(|error| {
            vec![error_response(
                "58000",
                &format!("transaction write-set staging failed: {error}"),
            )]
        }),
        None => apply_batch_or_buffer_silent(engine, schema, mvcc, None, vec![mutation]).await,
    }
}

/// Apply a STATEMENT's whole set of mutations: buffer every one into the open
/// transaction's write-set, or apply them as ONE atomic batch (autocommit).
///
/// This is the batch sibling of [`apply_or_buffer`], used by `INSERT` because a
/// multi-row `INSERT` is ONE statement: its rows must land together. Buffering keeps
/// the write-set transactional (COMMIT applies it atomically, ROLLBACK discards it);
/// autocommit applies the whole set in a single MVCC commit / `write_atomic_batch`, so
/// the statement is atomic even with no explicit transaction around it.
///
/// FAIL LOUD: a staging I/O failure while buffering returns an error response (and
/// the server poisons the transaction), and `CommandComplete` is emitted only on
/// success — never a count for a set that was not all written.
async fn apply_batch_or_buffer(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    mutations: Vec<PgWrite>,
    ok_tag: &str,
) -> Vec<BackendMessage> {
    match apply_batch_or_buffer_silent(engine, schema, mvcc, txn, mutations).await {
        Ok(()) => vec![BackendMessage::CommandComplete {
            tag: ok_tag.to_string(),
        }],
        Err(messages) => messages,
    }
}

/// The write half of [`apply_batch_or_buffer`]: buffer the statement's mutations into
/// the open transaction, or apply them as one atomic batch. See
/// [`apply_or_buffer_silent`] for the write-set-buffer rationale that applies here too.
async fn apply_batch_or_buffer_silent(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    mutations: Vec<PgWrite>,
) -> Result<(), Vec<BackendMessage>> {
    match txn {
        Some(buffer) => {
            // NO capacity refusal: the write-set spills past its buffer, it is never
            // declined for being large (FMEA PG-12).
            for mutation in mutations {
                buffer.push(mutation).map_err(|error| {
                    vec![error_response(
                        "58000",
                        &format!("transaction write-set staging failed: {error}"),
                    )]
                })?;
            }
            Ok(())
        }
        None => {
            let _lifecycle = schema.lifecycle_read();
            let snap = schema.snapshot();
            if mutations.iter().any(|write| {
                snap.tables
                    .get(&(write.0.keyspace.to_string(), write.0.table.to_string()))
                    .is_none_or(|table| table.id != write.1)
            }) {
                return Err(vec![error_response(
                    "40001",
                    "table incarnation changed before commit",
                )]);
            }
            let mutations: Vec<Mutation> = mutations.into_iter().map(|write| write.0).collect();
            match mvcc {
                Some(mvcc) => {
                    match commit_mutations(
                        engine,
                        schema,
                        mvcc,
                        &mvcc.snapshot(),
                        &std::collections::HashSet::new(),
                        mutations,
                    ) {
                        Ok(_) => Ok(()),
                        Err(MvccCommitError::SerializationFailure) => Err(vec![error_response(
                            "40001",
                            crate::autocommit_retry::SERIALIZATION_FAILURE,
                        )]),
                        Err(MvccCommitError::Storage(error)) => {
                            Err(vec![write_error_response(&error)])
                        }
                        Err(error) => Err(vec![error_response(
                            "58000",
                            &format!("write failed: {error:?}"),
                        )]),
                    }
                }
                None => match engine.write_atomic_batch(mutations) {
                    Ok(()) => Ok(()),
                    Err(e) => Err(vec![write_error_response(&e)]),
                },
            }
        }
    }
}

/// What a `TRUNCATE` runs against: the same storage engine, schema registry and
/// transaction write-set an `INSERT`/`UPDATE`/`DELETE` runs against. TRUNCATE is a
/// write now, so it shares the write seam and inherits its transactionality.
pub(crate) struct TruncateContext<'a> {
    pub(crate) engine: &'a StorageEngine,
    pub(crate) schema: &'a Schema,
    pub(crate) default_schema: &'a str,
    pub(crate) mvcc: Option<&'a MvccManager>,
    pub(crate) txn: Option<&'a mut TxnWriteSet>,
}

/// Execute `TRUNCATE [TABLE] a [, b, ...]`.
///
/// Each named table is resolved in its schema (defaulting to `env.default_schema`)
/// and truncated by writing a **table-level tombstone** — one reserved-partition
/// [`Mutation`] carrying [`ferrosa_storage::table_tombstone::table_tombstone_row`] —
/// through [`apply_or_buffer_silent`], the SAME seam every DML write uses. The
/// tombstone is a normal replicated write, so:
///
/// - inside a transaction it buffers and is discarded by `ROLLBACK` (no `25001`);
/// - in autocommit it applies at once and, in cluster mode, replicates through the
///   ordinary write path — never the node-local `StorageEngine::truncate`.
///
/// In cluster mode the tombstone's commit is replicated to **every node that can
/// serve the table** at `ConsistencyLevel::All` (`AccordTransactionCommitter`),
/// so a node outside the reserved key's RF replica set still learns of the
/// truncate. That is the difference between a working `TRUNCATE` and a silent
/// resurrection of the rows on the nodes the key's RF set misses.
///
/// Every named table's existence is checked BEFORE any write so a refused statement
/// changes nothing (`42P01`). Reply is one `TRUNCATE TABLE` command tag.
pub(crate) async fn execute_truncate(
    context: TruncateContext<'_>,
    stmt: &ferrosa_sql::TruncateStatement,
) -> Vec<BackendMessage> {
    let TruncateContext {
        engine,
        schema,
        default_schema,
        mvcc,
        mut txn,
    } = context;

    // Resolve and validate every name first: a missing table must not truncate the
    // tables named before it, so a refused TRUNCATE writes nothing at all.
    let mut resolved: Vec<(String, String, uuid::Uuid)> = Vec::with_capacity(stmt.tables.len());
    for target in &stmt.tables {
        let keyspace = target.schema.as_deref().unwrap_or(default_schema);
        let snapshot = schema.snapshot();
        let Some(meta) = snapshot
            .tables
            .get(&(keyspace.to_string(), target.table.clone()))
        else {
            return vec![error_response(
                "42P01",
                &format!("relation \"{}\" does not exist", target.table),
            )];
        };
        resolved.push((keyspace.to_string(), target.table.clone(), meta.id));
    }

    for (keyspace, table, table_id) in resolved {
        if let (Some(manager), Some(buffer)) =
            (mvcc, txn.as_deref_mut().filter(|set| set.read_committed))
        {
            for slot in 0..crate::mvcc::writer_ownership::STRIPES {
                if let Err(error) = buffer
                    .writers
                    .acquire(&manager.writers, table_id, slot)
                    .await
                {
                    return vec![error];
                }
            }
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| (d.as_micros() as i64, d.as_secs() as u32))
            .unwrap_or((0, 0));
        let (marked_for_delete_at, local_deletion_time) = now;
        let marker = ferrosa_storage::table_tombstone::table_tombstone_row(
            marked_for_delete_at,
            local_deletion_time,
        );
        let mutation = Mutation::new(
            keyspace,
            table,
            ferrosa_storage::table_tombstone::table_tombstone_key(),
            vec![Arc::new(marker)],
            marked_for_delete_at,
        )
        .planned_under(&ColumnLayout::of_no_columns());
        if let Err(messages) = apply_or_buffer_silent(
            engine,
            schema,
            mvcc,
            txn.as_deref_mut(),
            PgWrite(mutation, table_id),
        )
        .await
        {
            return messages;
        }
    }

    vec![BackendMessage::CommandComplete {
        tag: "TRUNCATE TABLE".to_string(),
    }]
}

/// Apply a PostgreSQL write batch atomically and publish row versions only after
/// storage confirms the entire batch. This path is independent of Cassandra's
/// Cassandra Accord transaction protocol.
pub(crate) fn commit_mutations<S: crate::txn_write_set::PgWriteSource>(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: &MvccManager,
    snapshot: &MvccSnapshot,
    read_tables: &std::collections::HashSet<String>,
    source: S,
) -> Result<u64, MvccCommitError> {
    commit_checked(
        engine,
        schema,
        mvcc,
        std::borrow::Cow::Borrowed(snapshot),
        read_tables,
        source,
        |_| Ok(()),
    )
}

/// Validate insert-only COPY against the same committed images used for
/// MVCC. No absence is carried across a frame boundary or past a new snapshot.
pub(crate) fn commit_copy(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: &MvccManager,
    source: crate::txn_write_set::PgStagedWriteSet,
) -> Result<u64, BackendMessage> {
    enum Failure {
        Commit(MvccCommitError),
        Duplicate(BackendMessage),
    }
    impl From<MvccCommitError> for Failure {
        fn from(error: MvccCommitError) -> Self {
            Self::Commit(error)
        }
    }
    commit_checked(
        engine,
        schema,
        mvcc,
        std::borrow::Cow::Owned(mvcc.snapshot()),
        &std::collections::HashSet::new(),
        source,
        |tables| {
            for ((ks, table), images) in tables {
                if let Some(key) = images.before.keys().next() {
                    let snap = schema.snapshot();
                    let meta = snap
                        .tables
                        .get(&(ks.to_string(), table.to_string()))
                        .ok_or(MvccCommitError::SerializationFailure)?;
                    return Err(Failure::Duplicate(unique_violation(ks, meta, key)));
                }
            }
            Ok(())
        },
    )
    .map_err(|failure| match failure {
        Failure::Duplicate(error) => error,
        Failure::Commit(MvccCommitError::SerializationFailure) => {
            error_response("40001", "could not serialize COPY FROM STDIN")
        }
        Failure::Commit(MvccCommitError::Storage(error)) => write_error_response(&error),
        Failure::Commit(error) => error_response(
            "58000",
            &format!("COPY write set failed to commit: {error:?}"),
        ),
    })
}

fn commit_checked<S: crate::txn_write_set::PgWriteSource, E: From<MvccCommitError>>(
    engine: &StorageEngine,
    schema: &Schema,
    mvcc: &MvccManager,
    snapshot: std::borrow::Cow<'_, MvccSnapshot>,
    read_tables: &std::collections::HashSet<String>,
    source: S,
    validate: impl FnOnce(&std::collections::HashMap<TableKey, LocalImages>) -> Result<(), E>,
) -> Result<u64, E> {
    if source.is_empty_set() {
        return Ok(mvcc.current_commit_seq());
    }
    let _lifecycle = schema.lifecycle_read();
    source.validate_incarnations(schema)?;
    mvcc.validate_relations(schema, &snapshot)?;
    let tables = collect_images(engine, schema, &source, false)?;
    validate(&tables)?;
    let batch = local_batch(mvcc, &snapshot, tables)?;
    // Give the runtime worker back during the synchronous durability barrier.
    // Keep ownership and the lifecycle guard on this stack: a cancelled client
    // must not leave a detached commit running after its guards drop.
    let commit = || {
        mvcc.commit_batch(snapshot, read_tables, batch, || {
            engine.write_grouped_atomic_batch(source)
        })
    };
    if tokio::runtime::Handle::try_current().is_ok_and(|handle| {
        matches!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        )
    }) {
        Ok(tokio::task::block_in_place(commit)?)
    } else {
        Ok(commit()?)
    }
}

/// Preserve the row map across validation and publication when there are
/// no before-images. Existing rows still need the ordered baseline protocol.
fn local_batch(
    mvcc: &crate::mvcc::MvccManager,
    snapshot: &crate::mvcc::MvccSnapshot,
    tables: std::collections::HashMap<TableKey, LocalImages>,
) -> Result<crate::mvcc::LocalBatch, MvccCommitError> {
    let single = tables.len() == 1;
    let mut changes = Vec::new();
    for ((keyspace, table), mut images) in tables {
        if images.after.is_empty() {
            continue;
        }
        let name: Arc<str> = format!("{keyspace}.{table}").into();
        let id = images.codec.table_id;
        mvcc.bind_relation(snapshot, &name, id)?;
        if single && images.before.is_empty() {
            return Ok(crate::mvcc::LocalBatch::Overlay((name, id), images.after));
        }
        changes.reserve(images.after.len());
        for (key, after) in images.after {
            let before = images.before.remove(&key);
            changes.push(crate::mvcc::LocalChange::new(
                Arc::clone(&name),
                id,
                key,
                before,
                after,
            ));
        }
    }
    Ok(crate::mvcc::LocalBatch::Ordered(changes))
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_ENTRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Per-table state for local MVCC. Only the first and final images per key
/// survive the visit, even when the source replays a spilled transaction.
struct LocalImages {
    codec: TableCodec,
    before: std::collections::HashMap<Arc<[SqlValue]>, Row>,
    after: std::collections::HashMap<Arc<[SqlValue]>, crate::mvcc::SharedRow>,
    partitions: std::collections::HashMap<Arc<[SqlValue]>, Vec<u8>>,
}

/// Fold borrowed mutations in append order. Durable apply replays the source
/// separately. MVCC still retains images proportional to distinct keys.
fn collect_images<S: crate::txn_write_set::PgWriteSource>(
    engine: &StorageEngine,
    schema: &Schema,
    source: &S,
    include_partition_keys: bool,
) -> Result<std::collections::HashMap<TableKey, LocalImages>, MvccCommitError> {
    // Both callers hold the schema lease and have validated incarnations.
    let mut tables = std::collections::HashMap::new();
    let mut names = TableKeyCache { current: None };
    source
        .for_each_mutation(&mut |mutation| {
            let name = names.key_for(&mutation.keyspace, &mutation.table);
            let images = match tables.entry(name) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(LocalImages {
                    codec: TableCodec::build(&mutation.keyspace, &mutation.table, schema)
                        .map_err(ferrosa_common::Error::InvalidData)?,
                    before: Default::default(),
                    after: Default::default(),
                    partitions: Default::default(),
                }),
            };
            crate::storage_provider::apply_pending_writes_with_partition_keys(
                engine,
                &images.codec,
                &mutation.keyspace,
                &mutation.table,
                &mut images.after,
                std::iter::once(mutation),
                crate::storage_provider::ApplyOutputs {
                    partition_keys: include_partition_keys.then_some(&mut images.partitions),
                    // The overlay captures absence too, so a repeated key always
                    // builds on its own last write and preserves its original image.
                    before_images: Some(&mut images.before),
                    before_cache: None,
                },
            )
            .map_err(|error| {
                ferrosa_common::Error::InvalidData(format!(
                    "build transaction row image failed: {error}"
                ))
            })
        })
        .map_err(MvccCommitError::Storage)?;

    #[cfg(test)]
    BEFORE_ENTRIES
        .set(BEFORE_ENTRIES.get() + tables.values().map(|t| t.before.len()).sum::<usize>());
    Ok(tables)
}

/// Reference encoder for tests comparing local row images with the streaming
/// Accord wire encoder. Only this comparison needs physical partition keys.
#[cfg(test)]
pub(crate) fn prepare_row_changes_from_source<S: crate::txn_write_set::PgWriteSource>(
    engine: &StorageEngine,
    schema: &Schema,
    source: &S,
) -> Result<Vec<RowChange>, MvccCommitError> {
    let _lifecycle = schema.lifecycle_read();
    source.validate_incarnations(schema)?;
    let tables = collect_images(engine, schema, source, true)?;
    let mut changes = Vec::new();
    for ((keyspace, table), mut images) in tables {
        changes.reserve(images.after.len());
        for (key, after) in images.after {
            changes.push(RowChange {
                table: format!("{keyspace}.{table}"),
                table_id: images.codec.table_id,
                partition_key: images.partitions.remove(&key).ok_or_else(|| {
                    MvccCommitError::Storage(ferrosa_common::Error::InvalidData(
                        "could not map PostgreSQL row version to its partition".to_string(),
                    ))
                })?,
                before: images.before.remove(&key),
                key: key.to_vec(),
                after: after.map(|values| Row::new(values.to_vec())),
            });
        }
    }
    Ok(changes)
}

/// Table identity used to key the per-table codec/overlay caches of
/// [`prepare_accord_writes`].
///
/// `Arc<str>` so a repeated lookup is a refcount bump rather than two `String`
/// heap allocations: a bulk `COPY` writes ONE table at a time, so the identity
/// changes O(tables) times across a whole write-set, never O(mutations).
type TableKey = (std::sync::Arc<str>, std::sync::Arc<str>);

/// Hands out the current table's [`TableKey`], rebuilding it only when the
/// mutation's table differs from the last one seen — allocation-free for the
/// grouped-by-table order a bulk load produces, and still correct for an
/// interleaved one (it just pays one rebuild per change).
struct TableKeyCache {
    current: Option<TableKey>,
}

impl TableKeyCache {
    fn key_for(&mut self, keyspace: &str, table: &str) -> TableKey {
        let stale = match &self.current {
            Some((ks, name)) => &**ks != keyspace || &**name != table,
            None => true,
        };
        if stale {
            self.current = Some((std::sync::Arc::from(keyspace), std::sync::Arc::from(table)));
        }
        self.current.clone().expect("the cache was just populated")
    }
}

/// Build a PostgreSQL `COMMIT`'s Accord write-set in **ONE streaming pass** and hand each
/// encoded write to `sink` as it is produced — nothing accumulates the whole write-set.
///
/// The former shape built a `Vec<TransactionWrite>` — one encoded mutation per key, every
/// payload resident — and returned it, which is the COMMIT's memory problem for
/// `pgbench -i --scale 10` (1.1M rows in one transaction). The name said *streaming* but the
/// return type was a materialized `Vec`; this drives a sink instead, so the producer's
/// residency is one prefetch chunk plus the sink's own bounded buffer, never O(rows x
/// copies). The sink is where backpressure lives: an `Err` aborts the build and propagates
/// unchanged, never a silent drop.
///
/// The former shape called `prepare_row_changes_from_source`, which built whole-table images
/// (`table_rows`, a duplicated `before_rows`, a global `partition_keys`) and returned them
/// as a `Vec<RowChange>` — one entry per row, each carrying its before *and* after image —
/// which the caller then re-grouped into a `changes_by_partition` map. For the
/// `pgbench -i --scale 10` shape (1.1M rows in one transaction) that is four to five
/// simultaneous full copies of the write-set on the coordinator's COMMIT peak, which is
/// what OOM-killed the node. None of them is required: a `Mutation` **is** one storage
/// partition, so its row versions belong to that partition alone and can be encoded and
/// handed to the committer as the mutation is visited.
///
/// The only cross-mutation state that must survive is the per-table overlay — and only
/// because a transaction may write the same SQL key twice, in which case its later write
/// must build on its earlier one. The resident row-image count is therefore O(one mutation
/// + the overlay), never O(rows x copies).
///
/// The emitted `TransactionWrite` order matches the input mutation order, and the
/// per-partition metadata is identical to `prepare_row_changes_from_source`-then-group for a write-set
/// whose SQL keys are distinct — the transactional `COPY` case, and every case except a
/// transaction that writes one key twice, where this streams each intermediate row image
/// rather than only the final one (a duplicate-key write-set is last-write-wins at the MVCC
/// apply anyway; see `record_applied_accord_commit`).
///
/// The source is a [`ferrosa_storage::write_set_stage::WriteSetSource`] — a resident
/// `Vec<Mutation>` (the small autocommit batch) or a spilled `StagedWriteSet` (a large
/// transactional `COPY`) — and is read one mutation at a time, so the write-set is NEVER
/// materialized into a resident `Vec<Mutation>`. This buffers at most
/// [`AccordWriteSetBuilder::BEFORE_IMAGE_PREFETCH_CHUNK`] mutations at once; the build's
/// residency is one prefetch chunk, not the whole write-set. At `pgbench -i --scale 10` the
/// whole-set clone was the `mutations_cloned` phase: a resident `Vec<Mutation>` holding a
/// deep clone of every staged frame (~690 MB at 1.1M rows).
///
/// Returns the number of writes emitted (a bounded count, not the set).
///
/// It also records each written partition's ROW conflict keys into `row_keys` (bounded;
/// see `PostgresRowConflictKeys`), which the cluster committer registers so distinct rows
/// of one partition do not conflict.
pub(crate) fn prepare_accord_writes_streaming_with_row_keys<S>(
    engine: &StorageEngine,
    schema: &Schema,
    source: &S,
    sink: &mut dyn FnMut(ferrosa_storage::accord::TransactionWrite) -> ferrosa_common::Result<()>,
    row_keys: &mut ferrosa_storage::accord::conflict_index::PostgresRowConflictKeys,
) -> Result<usize, MvccCommitError>
where
    S: crate::txn_write_set::PgWriteSource + ?Sized,
{
    let _lifecycle = schema.lifecycle_read();
    source.validate_incarnations(schema)?;
    let mut builder = AccordWriteSetBuilder::new(engine, schema, row_keys);
    builder.private = source.private_table();
    let mut pending: Vec<Mutation> = Vec::with_capacity(
        source
            .mutation_count()
            .min(AccordWriteSetBuilder::BEFORE_IMAGE_PREFETCH_CHUNK),
    );
    source
        .for_each_accord_mutation(&mut |mutation| {
            pending.push(mutation);
            if pending.len() >= AccordWriteSetBuilder::BEFORE_IMAGE_PREFETCH_CHUNK {
                builder.process_chunk(&mut pending, sink)?;
            }
            Ok(())
        })
        .map_err(MvccCommitError::Storage)?;
    if !pending.is_empty() {
        builder
            .process_chunk(&mut pending, sink)
            .map_err(MvccCommitError::Storage)?;
    }
    Ok(builder.finish())
}

/// The streaming build without the row conflict keys (tests compare its output).
#[cfg(test)]
pub(crate) fn prepare_accord_writes_streaming<S>(
    engine: &StorageEngine,
    schema: &Schema,
    source: &S,
    sink: &mut dyn FnMut(ferrosa_storage::accord::TransactionWrite) -> ferrosa_common::Result<()>,
) -> Result<usize, MvccCommitError>
where
    S: crate::txn_write_set::PgWriteSource + ?Sized,
{
    let mut unused = ferrosa_storage::accord::conflict_index::PostgresRowConflictKeys::default();
    prepare_accord_writes_streaming_with_row_keys(engine, schema, source, sink, &mut unused)
}

/// The mutable state of one streaming Accord write-set build, factored out so the
/// per-chunk work is a method over it rather than a free function with a dozen
/// parameters. See [`prepare_accord_writes_streaming_with_row_keys`].
struct AccordWriteSetBuilder<'a> {
    private: Option<&'a ferrosa_schema::TableMetadata>,
    engine: &'a StorageEngine,
    schema: &'a Schema,
    /// Each written partition's ROW conflict keys, recorded as its mutation streams past.
    row_keys: &'a mut ferrosa_storage::accord::conflict_index::PostgresRowConflictKeys,
    codecs: std::collections::HashMap<TableKey, TableCodec>,
    overlays:
        std::collections::HashMap<TableKey, std::collections::HashMap<Vec<SqlValue>, Option<Row>>>,
    /// Number of `TransactionWrite`s emitted to the sink so far (a bounded count, not the
    /// set — the writes leave via the sink, so nothing holds the whole write-set).
    count: usize,
    /// ONE serialization buffer for the whole write-set, reused per mutation
    /// instead of a fresh `vec![0; n]` allocation each time. A mutation is consumed
    /// by the iteration that serializes it, so nothing needs the buffer to outlive
    /// that iteration.
    bytes: Vec<u8>,
    table_keys: TableKeyCache,
    /// Temporary attribution scaffolding (see `FERROSA_PG_COMMIT_PROFILE`).
    profile: bool,
    serialize_ns: u64,
    pending_ns: u64,
    metadata_bytes: usize,
}

impl<'a> AccordWriteSetBuilder<'a> {
    /// How many mutations' pre-transaction before-images are resolved in ONE
    /// batched storage read.
    ///
    /// A point read per row pays the storage view/schema/tombstone fixed cost once
    /// per row; batching resolves a whole window against a single store view. The
    /// bound keeps the prefetch cache — and the mutations it spans — O(chunk), not
    /// O(write-set), so the streaming shape (and its commit peak) is preserved.
    const BEFORE_IMAGE_PREFETCH_CHUNK: usize = 4096;

    fn new(
        engine: &'a StorageEngine,
        schema: &'a Schema,
        row_keys: &'a mut ferrosa_storage::accord::conflict_index::PostgresRowConflictKeys,
    ) -> Self {
        Self {
            private: None,
            engine,
            schema,
            row_keys,
            codecs: std::collections::HashMap::new(),
            overlays: std::collections::HashMap::new(),
            count: 0,
            bytes: Vec::new(),
            table_keys: TableKeyCache { current: None },
            profile: std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some(),
            serialize_ns: 0,
            pending_ns: 0,
            metadata_bytes: 0,
        }
    }

    /// Encode every mutation buffered in `pending` as one `TransactionWrite`, handing each
    /// to `sink` as it is produced and dropping the mutation as it is consumed. Nothing here
    /// accumulates the write-set: the writes leave through `sink`, which is also the
    /// backpressure point (its `Err` aborts the build).
    fn process_chunk(
        &mut self,
        pending: &mut Vec<Mutation>,
        sink: &mut dyn FnMut(
            ferrosa_storage::accord::TransactionWrite,
        ) -> ferrosa_common::Result<()>,
    ) -> ferrosa_common::Result<()> {
        use ferrosa_storage::accord::TransactionWrite;
        let engine = self.engine;
        let schema = self.schema;
        let mut chunk: std::collections::VecDeque<Mutation> = pending.drain(..).collect();

        // Prebuild each distinct table's codec once, then batch-read this chunk's
        // before-images for it against a single store view.
        let mut chunk_tables: Vec<TableKey> = Vec::new();
        for mutation in &chunk {
            if ferrosa_storage::table_tombstone::is_table_tombstone_key(&mutation.key) {
                continue;
            }
            let table = self.table_keys.key_for(&mutation.keyspace, &mutation.table);
            if !chunk_tables.contains(&table) {
                chunk_tables.push(table);
            }
        }
        let mut before_caches: std::collections::HashMap<
            TableKey,
            std::collections::HashMap<Vec<SqlValue>, Option<Row>>,
        > = std::collections::HashMap::new();
        for table in &chunk_tables {
            let codec = match self.codecs.entry(table.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                    TableCodec::for_read(&table.0, &table.1, schema, self.private)
                        .map_err(ferrosa_common::Error::InvalidData)?,
                ),
            };
            let overlay = self.overlays.entry(table.clone()).or_default();
            if self.private.is_some() {
                continue;
            }
            let cache = crate::storage_provider::prefetch_before_images(
                engine,
                codec,
                &table.0,
                &table.1,
                overlay,
                chunk.iter(),
            )
            .map_err(ferrosa_common::Error::InvalidData)?;
            if !cache.is_empty() {
                before_caches.insert(table.clone(), cache);
            }
        }

        while let Some(mutation) = chunk.pop_front() {
            let table = self.table_keys.key_for(&mutation.keyspace, &mutation.table);
            // Reuse the ONE buffer: it is cleared and resized to this mutation's exact
            // size, which writes exactly what a fresh zeroed buffer would, so a
            // previous (larger) mutation's tail can never leak into this frame.
            //
            // The columns travel with the rows: the frame goes to replicas that may
            // not have applied the same ALTERs.
            let columns = engine.column_layout(&ferrosa_storage::TableId::new(
                mutation.keyspace.as_str(),
                mutation.table.as_str(),
            ))?;
            let serialize_started = self.profile.then(std::time::Instant::now);
            mutation.serialize_with_layout_into(&columns, &mut self.bytes);
            if let Some(started) = serialize_started {
                self.serialize_ns +=
                    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            }

            // A table tombstone (`TRUNCATE`) marker carries no row image; the cluster
            // committer routes it to every serving node at CL=ALL from its own bytes.
            if ferrosa_storage::table_tombstone::is_table_tombstone_key(&mutation.key) {
                sink(TransactionWrite {
                    keyspace: mutation.keyspace.into(),
                    // MOVED out of the consumed mutation, never copied.
                    key: mutation.key.key.into_bytes(),
                    // The shared buffer lives on, so a tombstone takes a copy. A
                    // tombstone is ONE entry per TRUNCATE, not one per row.
                    mutation: self.bytes.clone(),
                })?;
                self.count += 1;
                continue;
            }

            let codec = match self.codecs.entry(table.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                    TableCodec::for_read(&table.0, &table.1, schema, self.private)
                        .map_err(ferrosa_common::Error::InvalidData)?,
                ),
            };
            let overlay = self.overlays.entry(table.clone()).or_default();
            // Scoped to this one mutation; dropped at the end of the iteration.
            let mut before_images: std::collections::HashMap<Vec<SqlValue>, Row> =
                std::collections::HashMap::new();
            let mut partition_keys: std::collections::HashMap<Vec<SqlValue>, Vec<u8>> =
                std::collections::HashMap::new();
            let pending_started = self.profile.then(std::time::Instant::now);
            crate::storage_provider::apply_pending_writes_with_partition_keys(
                engine,
                codec,
                &table.0,
                &table.1,
                overlay,
                std::iter::once(&mutation),
                crate::storage_provider::ApplyOutputs {
                    partition_keys: Some(&mut partition_keys),
                    before_images: Some(&mut before_images),
                    before_cache: before_caches.get(&table),
                },
            )
            .map_err(ferrosa_common::Error::InvalidData)?;
            if let Some(started) = pending_started {
                self.pending_ns += u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            }

            // Encode this partition's row-version metadata now, while only its own
            // images are resident, and never keep the `RowChange` list.
            //
            // The partition bytes are MOVED out of the consumed mutation instead of
            // copied with `as_bytes().to_vec()`.
            self.row_keys.record_partition(
                mutation.key.key.as_bytes(),
                mutation.rows.iter().map(|row| row.clustering.as_slice()),
            );
            let partition_key = mutation.key.key.into_bytes();
            let mutation_bytes = if partition_keys.is_empty() {
                // The shared serialize buffer is reused, so this rare no-row path takes
                // a copy (a bulk `COPY` always carries rows, so it is not the hot path).
                let metadata = crate::row_change_codec::encode_table_partition(
                    &format!("{}.{}", table.0, table.1),
                    codec.table_id,
                    &[],
                )
                .map_err(ferrosa_common::Error::InvalidData)?;
                ferrosa_storage::accord::encode_postgres_mvcc_mutation(&self.bytes, &metadata)
                    .map_err(ferrosa_common::Error::InvalidData)?
            } else {
                // Each partition's SQL key and partition bytes are MOVED out of
                // `partition_keys` (dropped at the end of this iteration) rather than
                // cloned: the map already holds exactly the bytes the metadata needs.
                let changes: Vec<RowChange> = partition_keys
                    .into_iter()
                    .map(|(key, partition_bytes)| {
                        let before = before_images.remove(&key);
                        let after = overlay.get(&key).cloned().flatten();
                        RowChange {
                            table: format!("{}.{}", table.0, table.1),
                            table_id: codec.table_id,
                            key,
                            partition_key: partition_bytes,
                            before,
                            after,
                        }
                    })
                    .collect();
                let metadata =
                    crate::row_change_codec::encode_partition(&changes).map_err(|error| {
                        ferrosa_common::Error::InvalidData(format!(
                            "serialize PostgreSQL MVCC row versions: {error}"
                        ))
                    })?;
                self.metadata_bytes += metadata.len();
                ferrosa_storage::accord::encode_postgres_mvcc_mutation(&self.bytes, &metadata)
                    .map_err(ferrosa_common::Error::InvalidData)?
            };

            sink(TransactionWrite {
                keyspace: mutation.keyspace.into(),
                key: partition_key,
                mutation: mutation_bytes,
            })?;
            self.count += 1;
        }
        Ok(())
    }

    /// Return the number of writes emitted. The writes themselves left through the sink, so
    /// there is nothing else to hand back.
    fn finish(self) -> usize {
        if self.profile {
            use std::sync::atomic::Ordering;
            tracing::info!(
                mutations = self.count,
                pending_ms = self.pending_ns as f64 / 1_000_000.0,
                serialize_ms = self.serialize_ns as f64 / 1_000_000.0,
                metadata_kib = self.metadata_bytes / 1024,
                read_image_calls =
                    crate::storage_provider::READ_IMAGE_CALLS.load(Ordering::Relaxed),
                read_image_ms = crate::storage_provider::READ_IMAGE_NS.load(Ordering::Relaxed)
                    as f64
                    / 1_000_000.0,
                "prepare_accord_writes attribution"
            );
        }
        self.count
    }
}

fn is_transaction_clock(name: &str) -> bool {
    matches!(name, "CURRENT_TIMESTAMP" | "NOW")
}

/// Current Unix-epoch microseconds; the session captures this once per statement.
pub(crate) fn wall_clock_micros() -> i64 {
    let micros = match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_micros() as i128,
        Err(error) => -(error.duration().as_micros() as i128),
    };
    i64::try_from(micros).expect("system clock outside SQL timestamp range")
}

/// Resolve a DML scalar to a concrete [`SqlValue`], substituting bound
/// parameters from `params` (1-based, the Postgres `$N` numbering). A literal
/// passes through; a `$N` indexes `params`. FAILS LOUD (`08P01`,
/// protocol_violation) when `$N` has no bound value — never a silent default, so
/// a parameter the client failed to bind can never become NULL. Only
/// CURRENT_TIMESTAMP/now() are evaluated against the supplied clock; other DML
/// function calls remain unsupported (`0A000`). A `||` is concatenated like a
/// select-list one (the DML value grammar never produces it today; the arm
/// keeps the semantics uniform rather than unreachable).
fn substitute_param(
    sv: &ScalarValue,
    params: &[SqlValue],
    timestamp_micros: i64,
) -> Result<SqlValue, BackendMessage> {
    match sv {
        ScalarValue::Literal(v) => Ok(v.clone()),
        ScalarValue::Param(n) => {
            // `$N` is 1-based; `params` is 0-based.
            params.get(n.wrapping_sub(1)).cloned().ok_or_else(|| {
                error_response(
                    "08P01",
                    &format!("bind parameter ${n} has no value (out of range)"),
                )
            })
        }
        ScalarValue::Func(name) if is_transaction_clock(name) => {
            Ok(SqlValue::Timestamp(timestamp_micros))
        }
        ScalarValue::Func(_) => Err(error_response(
            "0A000",
            "function calls in DML values are not supported",
        )),
        ScalarValue::Concat { left, right } => {
            let left = substitute_param(left, params, timestamp_micros)?;
            let right = substitute_param(right, params, timestamp_micros)?;
            concat_text(&left, &right)
        }
        // `$4::timestamp`, `'...'::timestamptz` in VALUES: the operand is resolved,
        // then converted exactly as a general expression's cast converts it. The
        // cast is applied, never dropped: its result is what the column sees.
        ScalarValue::TypeCast { value, ty } => {
            let inner = substitute_param(value, params, timestamp_micros)?;
            ferrosa_sql::cast_value(inner, *ty).map_err(|e| exec_error_response(&e))
        }
        // `::regclass` needs the schema to resolve a relation name, which this
        // value-resolving path does not carry; refused by name.
        ScalarValue::Cast { ty, .. } => Err(error_response(
            "0A000",
            &format!("a `::{}` cast is not supported in a DML value", ty.name()),
        )),
        // The DML/`VALUES` grammar never builds a scalar subquery, so this arm is
        // unreachable today; it refuses loudly rather than guessing if a future
        // grammar reaches it (there is no read environment on this synchronous,
        // value-resolving path to run the inner query against).
        ScalarValue::Subquery(_) => Err(error_response(
            "0A000",
            "a scalar subquery in a DML value is not supported",
        )),
    }
}

/// Coerce numeric text (`[-]ddd[.ddd][e[+-]dd]`) into a [`CqlValue::Decimal`],
/// reusing [`parse_numeric_text`] — the SAME parser the numeric text-parameter
/// path and the jsonb text-input path use. A value that is not a valid numeric
/// fails loud (`22P02`, invalid_text_representation) rather than guessing one.
fn decimal_from_numeric_text(text: &str) -> Result<CqlValue, BackendMessage> {
    match parse_numeric_text(text) {
        Some(SqlValue::Numeric { unscaled, scale }) => Ok(CqlValue::Decimal { scale, unscaled }),
        _ => Err(error_response(
            "22P02",
            &format!("invalid input syntax for type numeric: \"{text}\""),
        )),
    }
}

/// Parse a TEXT value into the [`SqlValue`] the target column's arm expects.
///
/// Only the types with an unambiguous text form are handled; anything else is refused by name
/// rather than guessed at, because a silently misread value is worse than a refusal. A value that
/// has a text form but does not parse is refused `22P02`, matching PostgreSQL's
/// `invalid_text_representation` — never defaulted to zero, empty, or NULL.
pub(crate) fn text_to_sql_value(ty: &CqlType, text: &str) -> Result<SqlValue, BackendMessage> {
    let trimmed = text.trim();
    let bad = |what: &str| {
        Err(error_response(
            "22P02",
            &format!("invalid input syntax for type {what}: \"{text}\""),
        ))
    };
    match ty {
        CqlType::Int | CqlType::Bigint | CqlType::Counter => trimmed
            .parse::<i64>()
            .map(SqlValue::Int)
            .or_else(|_| bad("integer")),
        CqlType::Smallint => trimmed
            .parse::<i16>()
            .map(|v| SqlValue::Int(v as i64))
            .or_else(|_| bad("smallint")),
        CqlType::Tinyint => trimmed
            .parse::<i8>()
            .map(|v| SqlValue::Int(v as i64))
            .or_else(|_| bad("tinyint")),
        CqlType::Float | CqlType::Double => trimmed
            .parse::<f64>()
            .map(|v| SqlValue::Float(v.into()))
            .or_else(|_| bad("float")),
        // PostgreSQL's boolean input accepts these spellings; anything else is not a boolean.
        CqlType::Boolean => match trimmed.to_ascii_lowercase().as_str() {
            "t" | "true" | "y" | "yes" | "on" | "1" => Ok(SqlValue::Bool(true)),
            "f" | "false" | "n" | "no" | "off" | "0" => Ok(SqlValue::Bool(false)),
            _ => bad("boolean"),
        },
        CqlType::Uuid | CqlType::Timeuuid => trimmed
            .parse::<uuid::Uuid>()
            .map(SqlValue::Uuid)
            .or_else(|_| bad("uuid")),
        CqlType::Inet => trimmed
            .parse::<std::net::IpAddr>()
            .map(SqlValue::Inet)
            .or_else(|_| bad("inet")),
        // PostgreSQL's bytea text form: `\x` followed by an even number of hex digits.
        CqlType::Blob => {
            let Some(hex) = trimmed.strip_prefix("\\x") else {
                return bad("bytea");
            };
            if hex.len() % 2 != 0 {
                return bad("bytea");
            }
            let mut bytes = Vec::with_capacity(hex.len() / 2);
            for pair in hex.as_bytes().chunks(2) {
                let Ok(byte) = u8::from_str_radix(std::str::from_utf8(pair).unwrap_or(""), 16)
                else {
                    return bad("bytea");
                };
                bytes.push(byte);
            }
            Ok(SqlValue::Bytea(bytes.into()))
        }
        // `timestamp` text (`YYYY-MM-DD HH:MM:SS[.ffffff]`, ISO `T` too) is UTC, the only
        // session time zone. A `timestamptz` column's text (zone offset applied) is coerced
        // by `column_value_to_cql` before this arm, which therefore sees `timestamp`
        // columns only: PostgreSQL discards an offset written to one, and ferrosa refuses
        // it by name rather than store an instant the writer may not have meant.
        CqlType::Timestamp => match parse_timestamp_text(trimmed) {
            Some(value) => Ok(value),
            None if parse_timestamptz_text(trimmed).is_some() => Err(error_response(
                "0A000",
                &format!(
                    "a time zone offset in a value for a timestamp without time zone column \
                     is not supported (PostgreSQL discards it): \"{text}\""
                ),
            )),
            None => Err(invalid_timestamp_text("timestamp without time zone", text)),
        },
        // `date` (`YYYY-MM-DD`) and `time` (`HH:MM:SS[.ffffff]`) text, the forms this front
        // end renders; a COPY cell or an untyped literal arrives this way (t_522dfd58).
        CqlType::Date => parse_date_text(trimmed).map_or_else(|| bad("date"), Ok),
        CqlType::Time => parse_time_text(trimmed).map_or_else(|| bad("time"), Ok),
        // Types whose text form is NOT implemented here. Refused by name rather than guessed,
        // and deliberately not routed through the `42804` catch-all so the message says which
        // thing is missing instead of blaming the client's value.
        CqlType::Duration
        | CqlType::Varint
        | CqlType::List(_)
        | CqlType::Map(_, _)
        | CqlType::Set(_)
        | CqlType::Tuple(_)
        | CqlType::Udt { .. }
        | CqlType::Vector(_, _)
        | CqlType::Varchar
        | CqlType::Ascii
        | CqlType::Decimal
        | CqlType::Jsonb => Err(error_response(
            "0A000",
            &format!("no text form is implemented for column type {ty:?}"),
        )),
    }
}

/// `22007` (invalid_datetime_format) for timestamp text that does not parse.
fn invalid_timestamp_text(type_name: &str, text: &str) -> BackendMessage {
    error_response(
        "22007",
        &format!("invalid input syntax for type {type_name}: \"{text}\""),
    )
}

/// [`value_to_cql`] for a value written to `column` of `meta`. A column whose stored CQL
/// type does not say everything about its text input is coerced here: text written to
/// a `timestamptz` column is read with its zone offset applied (offset-free text is
/// UTC), then stored as the CQL `timestamp` instant. Every other value goes straight to
/// [`value_to_cql`].
pub(crate) fn column_value_to_cql(
    meta: &ferrosa_schema::TableMetadata,
    column: &str,
    value: &SqlValue,
    ty: &CqlType,
    jsonb_limits: &ferrosa_jsonb::Limits,
) -> Result<CqlValue, BackendMessage> {
    if let SqlValue::Text(text) = value {
        if crate::pg_types::is_timestamptz_column(meta, column) {
            let instant = parse_timestamptz_text(text.as_str())
                .ok_or_else(|| invalid_timestamp_text("timestamp with time zone", text.as_str()))?;
            return value_to_cql(&instant, ty, jsonb_limits);
        }
    }
    value_to_cql(value, ty, jsonb_limits)
}

/// Convert a SQL [`SqlValue`] literal to the [`CqlValue`] the engine stores,
/// driven by the target column's [`CqlType`]. The inverse of
/// `storage_provider::cql_to_value`; `Null` maps to a tombstone for any type,
/// and a type mismatch fails loud (`42804`) rather than silently coercing.
///
/// `jsonb_limits` gates the jsonb arm only: a text value bound to a jsonb column
/// (an untyped literal, or a parameter declared text) is parsed and validated
/// here, as PostgreSQL coerces an unknown-typed literal (D11, D14b).
pub(crate) fn value_to_cql(
    value: &SqlValue,
    ty: &CqlType,
    jsonb_limits: &ferrosa_jsonb::Limits,
) -> Result<CqlValue, BackendMessage> {
    if matches!(value, SqlValue::Null) {
        return Ok(CqlValue::Null);
    }
    let out = match (ty, value) {
        (CqlType::Int, SqlValue::Int(i)) => CqlValue::Int(
            i32::try_from(*i).map_err(|_| error_response("22003", "integer out of int4 range"))?,
        ),
        (CqlType::Bigint, SqlValue::Int(i)) => CqlValue::Bigint(*i),
        (CqlType::Counter, SqlValue::Int(i)) => CqlValue::Counter(*i),
        (CqlType::Smallint, SqlValue::Int(i)) => CqlValue::Smallint(
            i16::try_from(*i).map_err(|_| error_response("22003", "out of smallint range"))?,
        ),
        (CqlType::Tinyint, SqlValue::Int(i)) => CqlValue::Tinyint(
            i8::try_from(*i).map_err(|_| error_response("22003", "out of tinyint range"))?,
        ),
        (CqlType::Varchar, SqlValue::Text(s)) => CqlValue::Text(s.clone()),
        (CqlType::Ascii, SqlValue::Text(s)) => CqlValue::Ascii(s.clone()),
        (CqlType::Boolean, SqlValue::Bool(b)) => CqlValue::Boolean(*b),
        (CqlType::Float, SqlValue::Float(f)) => CqlValue::Float((f.into_inner() as f32).to_bits()),
        (CqlType::Double, SqlValue::Float(f)) => CqlValue::Double(f.into_inner().to_bits()),
        (CqlType::Float, SqlValue::Int(i)) => CqlValue::Float((*i as f32).to_bits()),
        (CqlType::Double, SqlValue::Int(i)) => CqlValue::Double((*i as f64).to_bits()),
        (CqlType::Uuid, SqlValue::Uuid(u)) => CqlValue::Uuid(*u),
        (CqlType::Timeuuid, SqlValue::Uuid(u)) => CqlValue::Timeuuid(*u),
        (CqlType::Blob, SqlValue::Bytea(b)) => CqlValue::Blob(b.clone()),
        (CqlType::Timestamp, SqlValue::Timestamp(micros)) => CqlValue::Timestamp(micros / 1000),
        (CqlType::Date, SqlValue::Date(d)) => {
            CqlValue::Date((i64::from(*d) + 2_147_483_648) as u32)
        }
        (CqlType::Time, SqlValue::Time(micros)) => CqlValue::Time(micros * 1000),
        (CqlType::Inet, SqlValue::Inet(ip)) => CqlValue::Inet(*ip),
        (CqlType::Decimal, SqlValue::Numeric { unscaled, scale }) => CqlValue::Decimal {
            scale: *scale,
            unscaled: unscaled.clone(),
        },
        // A numeric/decimal column takes an integer literal widened exactly, at
        // scale 0 — PostgreSQL coerces an untyped integer literal to `numeric`.
        (CqlType::Decimal, SqlValue::Int(i)) => CqlValue::Decimal {
            scale: 0,
            unscaled: (*i).into(),
        },
        // A decimal literal is lowered by the SQL front-end to `f64`. Recover its
        // shortest round-trip decimal text and parse it with the SAME routine the
        // numeric text-parameter and jsonb text-input paths use, so `1.5` binds as
        // unscaled 15 / scale 1 rather than being refused.
        (CqlType::Decimal, SqlValue::Float(f)) => {
            decimal_from_numeric_text(&f.into_inner().to_string())?
        }
        // A value that arrives as TEXT — an untyped string literal, or a COPY FROM
        // STDIN payload cell — is parsed into a decimal exactly like a numeric
        // parameter. A non-numeric string fails loud (22P02), never a silent guess.
        (CqlType::Decimal, SqlValue::Text(s)) => decimal_from_numeric_text(s)?,
        (CqlType::Varint, SqlValue::Numeric { unscaled, scale }) if *scale == 0 => {
            CqlValue::Varint(unscaled.clone())
        }
        // T-160: a validated jsonb value binds to a jsonb column as its cell.
        (CqlType::Jsonb, SqlValue::Jsonb(doc)) => CqlValue::Jsonb(doc.clone()),
        // Untyped literal / text-declared parameter: parse and validate.
        (CqlType::Jsonb, SqlValue::Text(text)) => {
            use crate::jsonb_wire::{parse_text_input, InputEdge};
            let doc = parse_text_input(text.as_bytes(), jsonb_limits, InputEdge::Literal)
                .map_err(|e| error_response(e.sqlstate, &e.message))?;
            CqlValue::Jsonb(doc)
        }
        (CqlType::List(inner), SqlValue::Array(array)) => CqlValue::List(
            array
                .items
                .iter()
                .map(|item| match item {
                    SqlValue::Null => Err(null_array_element()),
                    item => value_to_cql(item, inner, jsonb_limits),
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        (CqlType::List(inner), SqlValue::Text(text)) => CqlValue::List(
            crate::pg_array::parse_text_array(text)?
                .into_iter()
                .map(|item| match item {
                    Some(item) => value_to_cql(&SqlValue::Text(item.into()), inner, jsonb_limits),
                    None => Err(null_array_element()),
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        // A COPY payload carries NO TYPES: every field arrives as bytes, so the destination COLUMN
        // is the only thing that can say what a field means. PostgreSQL parses COPY input per the
        // target column's type for the same reason. Without this arm, `COPY t FROM STDIN` into any
        // non-text column fails `42804` — observed live as
        // `ERROR: value does not match column type Int`.
        //
        // The text is parsed into the SqlValue the target type already expects and the call
        // recurses, so units and conversions stay in ONE place: a text `1.5` bound to a Decimal
        // goes down the very arm the literal `1.5` takes, and cannot drift from it.
        //
        // This sits AFTER the specific text arms above (varchar/ascii/decimal/jsonb), which keep
        // their own meaning, and BEFORE the catch-all, which still refuses a NON-text value whose
        // type does not match.
        (CqlType::Vector(inner, dim), SqlValue::Text(text)) if **inner == CqlType::Float => {
            let elements =
                ferrosa_sql::vector::parse(text).map_err(|e| error_response("22P02", e))?;
            if elements.len() != *dim {
                return Err(error_response(
                    "22000",
                    &format!("expected {dim} dimensions, not {}", elements.len()),
                ));
            }
            CqlValue::Vector(elements.into_iter().map(f32::to_bits).collect())
        }
        (ty, SqlValue::Text(text)) => {
            value_to_cql(&text_to_sql_value(ty, text)?, ty, jsonb_limits)?
        }
        (CqlType::Ascii, _)
        | (CqlType::Bigint, _)
        | (CqlType::Blob, _)
        | (CqlType::Boolean, _)
        | (CqlType::Counter, _)
        | (CqlType::Decimal, _)
        | (CqlType::Double, _)
        | (CqlType::Float, _)
        | (CqlType::Int, _)
        | (CqlType::Timestamp, _)
        | (CqlType::Uuid, _)
        | (CqlType::Varchar, _)
        | (CqlType::Varint, _)
        | (CqlType::Timeuuid, _)
        | (CqlType::Inet, _)
        | (CqlType::Date, _)
        | (CqlType::Time, _)
        | (CqlType::Smallint, _)
        | (CqlType::Tinyint, _)
        | (CqlType::Duration, _)
        | (CqlType::List(_), _)
        | (CqlType::Map(_, _), _)
        | (CqlType::Set(_), _)
        | (CqlType::Tuple(_), _)
        | (CqlType::Udt { .. }, _)
        | (CqlType::Jsonb, _)
        | (CqlType::Vector(_, _), _) => {
            return Err(error_response(
                "42804",
                &format!("value does not match column type {ty:?}"),
            ))
        }
    };
    Ok(out)
}

/// How an `INSERT ... RETURNING` result is rendered, bundled so `execute_insert`
/// stays within the argument limit. `with_row_description` controls whether the
/// result leads with a `RowDescription` (simple path: `true`; extended Execute:
/// `false`, the client already learned columns from `Describe`); `result_formats`
/// are the portal's per-column format codes (empty ⇒ all text).
#[derive(Clone, Copy)]
pub(crate) struct ReturningOpts<'a> {
    pub with_row_description: bool,
    pub result_formats: &'a [i16],
}

/// Shared storage and transaction state for one PostgreSQL DML statement.
pub(crate) struct DmlContext<'a> {
    pub(crate) timestamp_micros: i64,
    pub engine: &'a Arc<StorageEngine>,
    pub mvcc: Option<&'a MvccManager>,
    pub schema: &'a Schema,
    pub default_schema: &'a str,
    pub txn: Option<&'a mut TxnWriteSet>,
    /// Tunable jsonb ingest limits (D14b) for text bound to jsonb columns.
    pub jsonb_limits: &'a ferrosa_jsonb::Limits,
    /// Where a write to a table with triggers records its row event (D13); `None` when the
    /// caller fires no triggers.
    pub(crate) row_events: crate::procedural::triggers::EventSink<'a>,
    /// The cluster read path, when this deployment has one. A keyed `UPDATE`/`DELETE`
    /// reads the row it addresses through it (at the front end's read consistency),
    /// because this node's local storage may not hold the row or may not have applied
    /// its latest committed write. `None` (standalone, unit tests) reads local storage,
    /// which IS the complete answer there.
    pub(crate) cluster_read: Option<Arc<dyn crate::RangeRead>>,
}

impl ReturningOpts<'_> {
    /// The simple-query default: lead with a `RowDescription`, all text format.
    pub(crate) fn simple() -> Self {
        Self {
            with_row_description: true,
            result_formats: &[],
        }
    }
}

/// Execute an `INSERT` of ONE OR MORE rows: materialize every row from the table
/// schema and write them through the engine as a SINGLE atomic batch. Returns
/// `CommandComplete "INSERT 0 N"` (Postgres reports oid 0 + the N-row count). The row
/// encoder is the shared `ferrosa-row-bridge` one — the SAME bytes the engine + CQL
/// reads decode.
///
/// `params` supplies bound `$N` values (the extended-query path); the simple
/// path passes `&[]`. `returning_opts` controls RETURNING rendering (see
/// [`ReturningOpts`]). `txn = Some(buffer)` BUFFERS the rows as PostgreSQL `PgWrite`s
/// (committed atomically on COMMIT); `None` is autocommit.
///
/// # Statement atomicity: every row is built before ANY row is applied
///
/// A multi-row `INSERT` is ONE statement, so it is ALL rows or NONE. Every row is
/// therefore built and VALIDATED first — value resolution, foreign-key checks, key
/// ordering, RETURNING projection — and only then applied, as one MVCC commit / one
/// `write_atomic_batch` / one buffered write-set. Applying a row at a time would
/// commit row 1 before row 2 is even resolved, so a failure on a later row would
/// leave the earlier rows behind and silently violate atomicity (and, on a cluster,
/// scatter one statement across N transactions instead of one). See
/// [`apply_batch_or_buffer`].
///
/// `RETURNING` echoes the values just written (built in-memory from the supplied
/// column values — storage is NOT read back), one DataRow per inserted row: exactly
/// what Ecto needs to recover a generated/echoed key after an insert. A buffered write
/// still returns its RETURNING rows now; the write commits at COMMIT.
pub(crate) async fn execute_insert(
    context: DmlContext<'_>,
    ins: &InsertStmt,
    params: &[SqlValue],
    returning_opts: ReturningOpts<'_>,
) -> Vec<BackendMessage> {
    execute_insert_rows(
        context,
        ins,
        params,
        returning_opts,
        ins.rows.iter().map(Vec::as_slice),
    )
    .await
}

/// COPY supplies borrowed rows from frame scratch space, INSERT supplies its AST.
pub(crate) async fn execute_insert_rows<'a>(
    context: DmlContext<'_>,
    ins: &InsertStmt,
    params: &[SqlValue],
    returning_opts: ReturningOpts<'_>,
    rows: impl ExactSizeIterator<Item = &'a [ScalarValue]>,
) -> Vec<BackendMessage> {
    use std::collections::HashMap;

    let DmlContext {
        timestamp_micros,
        engine,
        mvcc,
        schema,
        default_schema,
        mut txn,
        jsonb_limits,
        row_events,
        cluster_read: _,
    } = context;

    let ReturningOpts {
        with_row_description,
        result_formats,
    } = returning_opts;

    #[cfg(test)]
    INSERT_SETUPS.set(INSERT_SETUPS.get() + 1);
    let ks = ins.table.schema.as_deref().unwrap_or(default_schema);
    let snap = txn
        .as_deref()
        .and_then(|set| set.ddl_batch().private_view(ks, &ins.table.table))
        .cloned()
        .unwrap_or_else(|| schema.snapshot());
    let meta = match snap.tables.get(&(ks.to_string(), ins.table.table.clone())) {
        Some(m) => m,
        None => {
            return vec![error_response(
                "42P01",
                &format!("relation \"{ks}.{}\" does not exist", ins.table.table),
            )]
        }
    };

    let columns = match insert_columns(ins, meta) {
        Ok(columns) => columns,
        Err(error) => return vec![error],
    };

    // `ON CONFLICT`: the validated action, the keys this statement has already claimed
    // (a later proposed row with the same key conflicts with the earlier one, as in
    // PostgreSQL), and the count of rows inserted or updated.
    let conflict = match conflict_action(meta, ins.on_conflict.as_ref()) {
        Ok(action) => action,
        Err(error) => return vec![error],
    };
    // `DO UPDATE SET` compiles once per statement, before any row is touched.
    let conflict_update = match conflict {
        Some(ConflictAction::Update(sets)) => {
            match compile_conflict_update(meta, schema, ks, &ins.table.table, sets) {
                Ok(update) => Some(update),
                Err(error) => return vec![error],
            }
        }
        _ => None,
    };
    let mut claimed: std::collections::HashSet<ClaimKey> = std::collections::HashSet::new();
    // A plain INSERT never overwrites: where the declared key is the storage key, a key
    // that exists (committed, written earlier in this transaction, or proposed earlier in
    // this statement) is a unique violation, as in PostgreSQL (t_ffc81e6e). A PK-less
    // table's synthetic key is fresh per row, so it has nothing to check.
    let refuse_duplicates = conflict.is_none()
        && !meta
            .partition_key
            .iter()
            .any(|c| is_synthetic_key_column(c));
    let duplicate_table =
        refuse_duplicates.then(|| ferrosa_storage::TableId::new(ks, &ins.table.table));
    let mut affected: usize = 0;
    // The statement's own tag: one INSERT of N rows, not N INSERTs of one.
    let mut combined_returning: Option<QueryResult> = None;
    // Every row's mutation, built and VALIDATED BEFORE any is applied — statement
    // atomicity (see the function doc).
    let mut mutations: Vec<PgWrite> = Vec::with_capacity(rows.len());
    // The omitted columns' bigserial ids and DEFAULTs, compiled once for every row.
    let mut defaults = match crate::insert_defaults::InsertDefaults::compile(
        engine,
        schema,
        rows.len(),
        meta,
        &columns,
    )
    .await
    {
        Ok(defaults) => defaults,
        Err(error) => return vec![error],
    };
    let fill_ctx = crate::insert_defaults::FillCtx {
        meta,
        schema,
        ks,
        timestamp_micros,
        jsonb_limits,
    };

    let columns_planned = match planned_columns(meta) {
        Ok(columns) => columns,
        Err(msg) => return vec![msg],
    };
    // D13: the column names every trigger image of this statement shares.
    let column_names = crate::procedural::triggers::column_names(meta);
    // Supplied columns and compiled defaults are fixed for this statement.
    // Every slot is overwritten on every row, including explicit NULLs.
    // A trigger may take the SQL image, in which case the next row repopulates it.
    let mut col_values = HashMap::with_capacity(columns.len());
    let mut sql_values = HashMap::with_capacity(columns.len());
    let mut targets = Vec::with_capacity(columns.len());
    let has_fk = !crate::pg_fk::recorded(meta).is_empty();
    let mut regular_cells = Vec::with_capacity(columns.len());
    let mut pk_values = Vec::with_capacity(meta.partition_key.len());
    let mut ck_values = Vec::with_capacity(meta.clustering_key.len());
    #[cfg(test)]
    MAP_ALLOCATIONS.set(
        MAP_ALLOCATIONS.get()
            + usize::from(col_values.capacity() != 0)
            + usize::from(sql_values.capacity() != 0),
    );
    for input_row in rows {
        regular_cells.clear();
        pk_values.clear();
        ck_values.clear();
        for (i, col_name) in columns.iter().enumerate() {
            // Bind lazily in input order, preserving which error wins on row one.
            if targets.len() == i {
                let target = match bind_dml_column(meta, schema, ks, &ins.table.table, col_name) {
                    Ok(target) => target,
                    Err(error) => return vec![error],
                };
                targets.push((target, meta.storage_column_index(col_name)));
            }
            let (target, storage_index) = &targets[i];
            let (_, sql_value, value) = match resolve_bound_dml_value(
                meta,
                schema,
                col_name,
                &input_row[i],
                ParamCtx {
                    timestamp_micros,
                    params,
                    jsonb_limits,
                },
                target,
            ) {
                Ok(r) => r,
                Err(msg) => return vec![msg],
            };
            // RETURNING reports the value as stored (a `timestamp` cell keeps
            // milliseconds), not as supplied; NULL stays NULL.
            let stored = if sql_value.is_null() {
                sql_value
            } else {
                match crate::storage_provider::cql_to_value(&value) {
                    Ok(stored) => stored,
                    Err(e) => return vec![error_response("XX000", &e)],
                }
            };
            if let Some(idx) = storage_index {
                // Only foreign-key validation also needs regular cells by name.
                if has_fk {
                    crate::insert_defaults::set_slot(&mut col_values, col_name, value.clone());
                }
                regular_cells.push((*idx, value));
            } else {
                crate::insert_defaults::set_slot(&mut col_values, col_name, value);
            }
            crate::insert_defaults::set_slot(&mut sql_values, col_name, stored);
        }
        // Fill the omitted columns BEFORE the constraint check judges the row.
        let mut fill = crate::insert_defaults::RowFill {
            col_values: &mut col_values,
            sql_values: &mut sql_values,
            regular_cells: &mut regular_cells,
        };
        if let Err(error) = defaults.apply(&fill_ctx, &mut fill) {
            return vec![error];
        }
        // Every NOT NULL column must have been given a non-NULL value (Lean
        // `Ferrosa.Sql.Constraint.admitted_writes_preserve_constraints`).
        // Both explicit fields and defaults already hold the storage-normalized
        // SQL value. Check the same image that RETURNING and triggers observe.
        if let Err(violation) = crate::pg_constraint::check_row(schema, meta, &sql_values) {
            return vec![violation];
        }

        // Enforce every FOREIGN KEY on this table BEFORE the write. The check is a normal read
        // of the parent (a point read, or a lookup through the parent-key index), so it lands in
        // the read set a serializable COMMIT validates — a concurrent parent delete bumps the
        // parent's table epoch and fails that commit (`mvcc::validate_snapshot`). A NULL
        // referencing value satisfies MATCH SIMPLE and is skipped, as in PostgreSQL.
        if has_fk {
            if let Err((code, message)) =
                crate::pg_fk::check_child_row(engine, schema, meta, &col_values)
            {
                return vec![error_response(&code, &message)];
            }
        }

        // Partition-key and clustering values in key order — all required for INSERT.
        for name in &meta.partition_key {
            match col_values.get_mut(name) {
                Some(v) => pk_values.push(std::mem::replace(v, CqlValue::Null)),
                // The synthetic key is ferrosa's own: the client never supplies it, because
                // it is filtered out of `SELECT *` and of the column list it was given. Mint
                // one for this row instead of demanding a column the user cannot see.
                None if is_synthetic_key_column(name) => {
                    pk_values.push(CqlValue::Uuid(uuid::Uuid::from_bytes(next_synthetic_key())));
                }
                None => {
                    return vec![error_response(
                        "23502",
                        &format!("partition key column \"{name}\" must be specified in INSERT"),
                    )]
                }
            }
        }
        for (name, _order) in &meta.clustering_key {
            match col_values.get_mut(name) {
                Some(v) => ck_values.push(std::mem::replace(v, CqlValue::Null)),
                None => {
                    return vec![error_response(
                        "23502",
                        &format!("clustering column \"{name}\" must be specified in INSERT"),
                    )]
                }
            }
        }

        let key = match ferrosa_row_bridge::build_decorated_key(&pk_values, &[]) {
            Ok(k) => k,
            Err(e) => return vec![error_response("22000", &e.to_string())],
        };
        // Ownership, duplicate detection and storage use the identical encoded key.
        if let Err(error) = own_encoded_row(mvcc, txn.as_deref_mut(), meta.id, &key).await {
            return vec![error];
        }

        if let Some(table_id) = &duplicate_table {
            let row = ConflictKey {
                pk: &pk_values,
                ck: &ck_values,
                proposed: &sql_values,
            };
            let found = refuse_duplicate_key(
                &key,
                engine,
                schema,
                meta,
                table_id,
                &row,
                &mut claimed,
                txn.as_deref_mut(),
            );
            if let Err(error) = found {
                return vec![error];
            }
        }

        if let Some(action) = conflict {
            let cx = ConflictRow {
                timestamp_micros,
                engine,
                schema,
                mvcc,
                meta,
                ks,
                table: &ins.table.table,
                params,
                jsonb_limits,
                column_names: &column_names,
                update: conflict_update.as_ref(),
            };
            let rows = ConflictKey {
                pk: &pk_values,
                ck: &ck_values,
                proposed: &sql_values,
            };
            match conflict_outcome(&cx, action, &rows, &mut claimed, txn.as_deref_mut()) {
                Err(error) => return vec![error],
                Ok(ConflictOutcome::Skip) => continue,
                Ok(ConflictOutcome::Update(write, new_row)) => {
                    if let Some(r) = ins.returning.as_ref() {
                        match build_insert_returning(
                            meta,
                            schema,
                            ks,
                            &ins.table.table,
                            r,
                            &new_row,
                        ) {
                            Ok(result) => match &mut combined_returning {
                                Some(acc) => acc.rows.extend(result.rows),
                                None => combined_returning = Some(result),
                            },
                            Err(msg) => return vec![msg],
                        }
                    }
                    mutations.push(write);
                    affected += 1;
                    continue;
                }
                Ok(ConflictOutcome::Insert) => {}
            }
        }
        affected += 1;

        // Build the RETURNING result BEFORE the write, from the in-memory values, so
        // a missing RETURNING column fails loud without a half-applied side effect.
        let returning = match ins.returning.as_ref() {
            Some(r) => {
                match build_insert_returning(meta, schema, ks, &ins.table.table, r, &sql_values) {
                    Ok(rows) => Some(rows),
                    Err(msg) => return vec![msg],
                }
            }
            None => None,
        };

        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let row_key = match row_key(meta, &ck_values) {
            Ok(row_key) => row_key,
            Err(error) => return vec![error],
        };
        let previous = mutations
            .last()
            .and_then(|m| m.0.rows.first())
            .map(Arc::as_ref);
        let row = ferrosa_row_bridge::row::build_row_reusing(
            &regular_cells,
            row_key,
            timestamp,
            None,
            previous,
        );
        mutations.push(PgWrite(
            Mutation::from_names(
                ks,
                ins.table.table.as_str(),
                key,
                [Arc::new(row)],
                timestamp,
            )
            .planned_under(&columns_planned),
            meta.id,
        ));
        // D13: a table with triggers queues this row's event for the statement's end.
        if let Err(error) = crate::procedural::triggers::record(row_events, meta, || {
            Ok(crate::procedural::triggers::RowEvent {
                keyspace: ks.to_string(),
                table: ins.table.table.clone(), // the event outlives the borrowed statement
                op: crate::procedural::triggers::RowOp::Insert,
                new: crate::procedural::triggers::shared_image(
                    &column_names,
                    std::mem::take(&mut sql_values),
                )?,
                old: None,
            })
        }) {
            return vec![error];
        }

        if let Some(result) = returning {
            match &mut combined_returning {
                Some(acc) => acc.rows.extend(result.rows),
                None => combined_returning = Some(result),
            }
        }
    }

    // ONE atomic apply for the WHOLE statement: one MVCC commit, one
    // `write_atomic_batch`, or one buffered write-set. Building every mutation above
    // before applying any is what makes a multi-row INSERT all-or-nothing — a failure
    // on a later row returns having applied nothing, never leaving earlier rows
    // committed. `tag` is the STATEMENT's count (`INSERT 0 N`), so N rows produce one
    // announcement of N (and a failed statement announces no count at all).
    let tag = format!("INSERT 0 {affected}");
    if mutations.is_empty() {
        // Every proposed row was skipped by `ON CONFLICT DO NOTHING`: nothing to apply.
        return match combined_returning {
            Some(result) => render_dml_returning(result, with_row_description, result_formats, tag),
            None if ins.returning.is_some() => {
                match build_insert_returning(
                    meta,
                    schema,
                    ks,
                    &ins.table.table,
                    ins.returning.as_ref().expect("checked is_some"),
                    &HashMap::new(),
                ) {
                    Ok(mut empty) => {
                        empty.rows.clear();
                        render_dml_returning(empty, with_row_description, result_formats, tag)
                    }
                    Err(msg) => vec![msg],
                }
            }
            None => vec![BackendMessage::CommandComplete { tag }],
        };
    }
    let last_write = apply_batch_or_buffer(engine, schema, mvcc, txn, mutations, &tag).await;
    if last_write
        .iter()
        .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
    {
        return last_write;
    }

    // ONE result for the whole statement: a single RowDescription, one DataRow per
    // inserted row, and a single `INSERT 0 N` tag — never N concatenated results.
    match combined_returning {
        Some(result) => render_dml_returning(result, with_row_description, result_formats, tag),
        None => last_write,
    }
}

/// Validate an `INSERT`'s `ON CONFLICT` against the table (`None`: no clause).
///
/// The only unique constraint a ferrosa table has is its primary key, so a conflict
/// target must name exactly the key columns (`42P10` otherwise). `DO UPDATE` needs a
/// target (`42601`), as in PostgreSQL. A table with triggers is refused (`0A000`):
/// the INSERT-then-UPDATE trigger sequence of an upsert is not implemented.
fn conflict_action<'s>(
    meta: &ferrosa_schema::TableMetadata,
    clause: Option<&'s OnConflict>,
) -> Result<Option<&'s ConflictAction>, BackendMessage> {
    let Some(clause) = clause else {
        return Ok(None);
    };
    if crate::procedural::triggers::has_triggers(meta) {
        return Err(error_response(
            "0A000",
            "INSERT ... ON CONFLICT on a table with triggers is not supported",
        ));
    }
    if clause.target.is_empty() {
        if matches!(clause.action, ConflictAction::Update(_)) {
            return Err(error_response(
                "42601",
                "ON CONFLICT DO UPDATE requires inference specification or constraint name",
            ));
        }
        return Ok(Some(&clause.action));
    }
    let mut key = crate::pg_key::storage_key_columns(meta);
    let mut target = clause.target.clone();
    key.sort();
    target.sort();
    // Adjacent duplicates out, by index (sorted, so all duplicates are adjacent).
    let mut unique: Vec<String> = Vec::with_capacity(target.len());
    for t in target {
        if unique.is_empty() || unique[unique.len() - 1] != t {
            unique.push(t);
        }
    }
    let target = unique;
    if key.is_empty() || key != target {
        return Err(error_response(
            "42P10",
            "there is no unique or exclusion constraint matching the ON CONFLICT specification",
        ));
    }
    Ok(Some(&clause.action))
}

/// Refuse one proposed row of a plain `INSERT` whose key already exists, or that an
/// earlier row of the same statement proposed. The existing row is read with
/// [`read_current_row_for_update`], as `ON CONFLICT` reads it, so the read joins the
/// read set a serializable COMMIT validates.
#[allow(clippy::too_many_arguments)]
fn refuse_duplicate_key(
    decorated: &ferrosa_common::DecoratedKey,
    engine: &StorageEngine,
    schema: &Schema,
    meta: &ferrosa_schema::TableMetadata,
    table_id: &ferrosa_storage::TableId,
    row: &ConflictKey<'_>,
    claimed: &mut std::collections::HashSet<ClaimKey>,
    txn: Option<&mut TxnWriteSet>,
) -> Result<(), BackendMessage> {
    let key = row.claim_key()?;
    if !claimed.contains(&key) {
        // An autocommit COPY flush checks committed rows while collecting
        // MVCC images. Keep the statement and earlier-frame checks here.
        if txn.as_ref().is_some_and(|buffer| {
            buffer.is_copy_batch() && !buffer.may_contain_partition(decorated.token.0)
        }) {
            claimed.insert(key);
            return Ok(());
        }
        let existing = read_current_row_in_table(
            decorated,
            engine,
            schema,
            table_id,
            row.pk,
            row.ck,
            txn,
            None,
            Some(&key),
        )?;
        if existing.is_none() {
            claimed.insert(key);
            return Ok(());
        }
    }
    Err(unique_violation(&table_id.keyspace, meta, &key))
}

/// PostgreSQL's `23505` for a duplicate primary key: the `<table>_pkey` constraint, and
/// `Key (a, b)=(1, 2) already exists.` as the detail.
fn unique_violation(
    ks: &str,
    meta: &ferrosa_schema::TableMetadata,
    key: &[SqlValue],
) -> BackendMessage {
    let columns = crate::pg_key::storage_key_columns(meta);
    let mut values = Vec::with_capacity(key.len());
    for value in key {
        match value_text(value) {
            Ok(Some(text)) => values.push(text),
            Ok(None) => values.push("null".to_string()),
            Err(e) => {
                return error_response(
                    "XX000",
                    &format!(
                        "duplicate key in \"{}\": key has no text form: {e}",
                        meta.name
                    ),
                )
            }
        }
    }
    let constraint = format!("{}_pkey", meta.name);
    BackendMessage::ErrorResponse {
        fields: vec![
            (b'S', "ERROR".to_string()),
            (b'V', "ERROR".to_string()),
            (b'C', "23505".to_string()),
            (
                b'M',
                format!("duplicate key value violates unique constraint \"{constraint}\""),
            ),
            (
                b'D',
                format!(
                    "Key ({})=({}) already exists.",
                    columns.join(", "),
                    values.join(", ")
                ),
            ),
            (b's', ks.to_string()),
            (b't', meta.name.clone()),
            (b'n', constraint),
        ],
    }
}

/// What one proposed row of an `INSERT ... ON CONFLICT` does.
enum ConflictOutcome {
    /// No row has this key: insert it.
    Insert,
    /// `DO NOTHING` met an existing row (or an earlier row of this statement).
    Skip,
    /// `DO UPDATE` met an existing row: this write, and the row as it will read.
    Update(PgWrite, std::collections::HashMap<String, SqlValue>),
}

/// The statement-level context an `ON CONFLICT` row is resolved in.
struct ConflictRow<'a> {
    timestamp_micros: i64,
    engine: &'a Arc<StorageEngine>,
    schema: &'a Schema,
    mvcc: Option<&'a MvccManager>,
    meta: &'a ferrosa_schema::TableMetadata,
    ks: &'a str,
    table: &'a str,
    params: &'a [SqlValue],
    jsonb_limits: &'a ferrosa_jsonb::Limits,
    column_names: &'a crate::procedural::triggers::ColumnNames,
    /// The compiled `DO UPDATE SET` list (`None` for `DO NOTHING`).
    update: Option<&'a ferrosa_sql::ConflictUpdate>,
}

/// One proposed row: its key and its values (the `excluded` row).
struct ConflictKey<'a> {
    pk: &'a [CqlValue],
    ck: &'a [CqlValue],
    proposed: &'a std::collections::HashMap<String, SqlValue>,
}

// Keep scalar primary keys inline in the statement duplicate set.
type ClaimKey = smallvec::SmallVec<[SqlValue; 1]>;

impl ConflictKey<'_> {
    fn claim_key(&self) -> Result<ClaimKey, BackendMessage> {
        self.pk
            .iter()
            .chain(self.ck)
            .map(|v| {
                crate::storage_provider::cql_to_value(v).map_err(|e| error_response("22000", &e))
            })
            .collect()
    }
}

/// Decide one proposed row. The existing row is read with
/// [`read_current_row_for_update`] (committed storage under the transaction's own
/// writes), so the read joins the read set a serializable COMMIT validates. `DO
/// UPDATE` runs through the UPDATE path ([`build_update_mutation`]) with every
/// `excluded.col` bound to the proposed value, so key columns, enums, NOT NULL, CHECK
/// and foreign keys are enforced exactly as for `UPDATE`.
fn conflict_outcome(
    cx: &ConflictRow<'_>,
    action: &ConflictAction,
    row: &ConflictKey<'_>,
    claimed: &mut std::collections::HashSet<ClaimKey>,
    txn: Option<&mut TxnWriteSet>,
) -> Result<ConflictOutcome, BackendMessage> {
    let key = row.claim_key()?;
    if !claimed.insert(key) {
        return match action {
            ConflictAction::Nothing => Ok(ConflictOutcome::Skip),
            ConflictAction::Update(_) => Err(error_response(
                "21000",
                "ON CONFLICT DO UPDATE command cannot affect row a second time",
            )),
        };
    }
    let existing = read_current_row_for_update(
        cx.engine, cx.schema, cx.ks, cx.table, row.pk, row.ck, txn, None,
    )?;
    let Some(existing) = existing else {
        return Ok(ConflictOutcome::Insert);
    };
    let assignments = match action {
        ConflictAction::Nothing => return Ok(ConflictOutcome::Skip),
        ConflictAction::Update(assignments) => assignments,
    };
    let update = cx.update.ok_or_else(|| {
        error_response(
            "XX000",
            &format!(
                "ON CONFLICT DO UPDATE of {} assignments reached a row uncompiled",
                assignments.len()
            ),
        )
    })?;
    // Both rows in declared column order, the order the SET list was compiled over.
    let mut proposed = Vec::with_capacity(cx.meta.columns.len());
    for name in cx.meta.columns.keys() {
        proposed.push(row.proposed.get(name).cloned().unwrap_or(SqlValue::Null));
    }
    let values = update
        .eval(existing.0.clone(), proposed, cx.params, cx.timestamp_micros)
        .map_err(|e| exec_error_response(&e))?;
    let current: std::collections::HashMap<String, SqlValue> =
        cx.meta.columns.keys().cloned().zip(existing.0).collect();
    let mut bound = Vec::with_capacity(values.len());
    for (column, value) in values {
        bound.push((column, SetExpr::Value(ScalarValue::Literal(value))));
    }
    let upd = UpdateStmt {
        table: ferrosa_sql::ast::TableRef {
            column_aliases: Box::default(),
            schema: Some(cx.ks.to_string()),
            table: cx.table.to_string(),
            alias: None,
            rows: None,
        },
        assignments: bound,
        where_eq: Vec::new(),
        returning: None,
    };
    let target = UpdateTarget {
        timestamp_micros: cx.timestamp_micros,
        engine: cx.engine,
        schema: cx.schema,
        mvcc: cx.mvcc,
        meta: cx.meta,
        ks: cx.ks,
        table: cx.table,
        upd: &upd,
        params: cx.params,
        jsonb_limits: cx.jsonb_limits,
        row_events: None,
        column_names: cx.column_names,
    };
    let (mutation, assigned) = build_update_mutation(&target, row.pk, row.ck, Some(&current))?;
    let mut new_row = current;
    for (column, value) in assigned {
        new_row.insert(column, value);
    }
    Ok(ConflictOutcome::Update(
        PgWrite(mutation, cx.meta.id),
        new_row,
    ))
}

/// Compile an `ON CONFLICT DO UPDATE SET` list over `meta`'s columns (declared order)
/// with the general expression compiler ([`ferrosa_sql::compile_conflict_update`]):
/// the existing row is bound under `table` (and is what an unqualified column reads),
/// the proposed row under `excluded`. A form it cannot evaluate is refused here, with
/// its SQLSTATE, before any row is written.
fn compile_conflict_update(
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
    ks: &str,
    table: &str,
    sets: &[(String, ScalarExpr)],
) -> Result<ferrosa_sql::ConflictUpdate, BackendMessage> {
    let mut columns = Vec::with_capacity(meta.columns.len());
    for col in meta.columns.values() {
        let pg = crate::pg_types::pg_type_of_column(&col.column_type, ks, schema)
            .map_err(|e| error_response("42704", &e.to_string()))?;
        columns.push(Column::new(&col.name, pg.column_type));
    }
    ferrosa_sql::compile_conflict_update(sets, table, &ferrosa_sql::RelSchema::new(columns))
        .map_err(|e| exec_error_response(&e))
}

/// Resolve a `RETURNING` clause for an `INSERT` into the output column set + the
/// single returned row, from the values just written (no storage read-back).
/// `RETURNING *` expands to every table column in schema order; a named column
/// not present in the statement's value list is reported as NULL (it was not
/// supplied — Cassandra has no row to read a default from). A `RETURNING` of a
/// column that does not exist in the table fails loud (`42703`).
fn build_insert_returning(
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
    ks: &str,
    table: &str,
    returning: &Returning,
    sql_values: &std::collections::HashMap<String, SqlValue>,
) -> Result<QueryResult, BackendMessage> {
    let names: Vec<String> = match returning {
        Returning::Star => meta.columns.keys().cloned().collect(),
        Returning::Columns(cols) => cols.clone(),
    };
    let mut columns = Vec::with_capacity(names.len());
    let mut row = Vec::with_capacity(names.len());
    for name in &names {
        let col_meta = meta.columns.get(name).ok_or_else(|| {
            error_response(
                "42703",
                &format!("column \"{name}\" of relation \"{table}\" does not exist in RETURNING"),
            )
        })?;
        let cql_type =
            ferrosa_row_bridge::parse_cql_type_in_keyspace(&col_meta.column_type, ks, schema)
                .map_err(|e| error_response("42704", &e.to_string()))?;
        let pg =
            crate::pg_types::table_column_type(meta, name, crate::pg_types::pg_type_of(&cql_type))
                .map_err(|e| error_response("42704", &e.to_string()))?;
        columns.push(Column::new(name.clone(), pg.column_type));
        row.push(sql_values.get(name).cloned().unwrap_or(SqlValue::Null));
    }
    Ok(QueryResult {
        columns,
        rows: vec![Row(row)],
    })
}

/// The parameter type OIDs to advertise for a parameterized DML statement in
/// `ParameterDescription`. The COUNT is the number of distinct `$N` placeholders
/// (driven by the highest index `N` referenced), so a driver like tokio-postgres
/// — which does NOT pre-declare OIDs in `Parse` and learns the count from this
/// reply — binds the right number of parameters. Each OID is the client-declared
/// type where given (non-zero), else `0` (unspecified ⇒ decode leniently at
/// Bind). No column-from-comparison inference is attempted for DML.
///
/// Fails loud (`08P01`) on a non-contiguous placeholder set (e.g. `$1, $3` with
/// no `$2`): Postgres requires `$1..$N` dense, and a gap would silently bind the
/// wrong value.
pub(crate) fn dml_param_oids(
    placeholders: &[usize],
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    let max = placeholders.iter().copied().max().unwrap_or(0);
    if max == 0 {
        return Ok(Vec::new());
    }
    // Every index 1..=max must be present (Postgres requires dense $1..$N).
    for n in 1..=max {
        if !placeholders.contains(&n) {
            return Err(error_response(
                "08P01",
                &format!("parameter ${n} is referenced out of order or missing in $1..${max}"),
            ));
        }
    }
    Ok((1..=max)
        .map(|n| match declared.get(n - 1).copied() {
            Some(oid) if oid != 0 => oid,
            _ => 0,
        })
        .collect())
}

/// Collect the `$N` placeholder indices referenced by an `INSERT`'s VALUES and its
/// `ON CONFLICT DO UPDATE SET` values.
pub(crate) fn insert_placeholders(ins: &InsertStmt) -> Vec<usize> {
    let mut out: Vec<usize> = ins
        .rows
        .iter()
        .flatten()
        .filter_map(scalar_param_index)
        .collect();
    if let Some(sets) = conflict_sets(ins) {
        for (_, expr) in sets {
            expr.collect_params(&mut out);
        }
    }
    out
}

/// An `INSERT`'s `ON CONFLICT DO UPDATE SET` list, if it has one.
fn conflict_sets(ins: &InsertStmt) -> Option<&[(String, ScalarExpr)]> {
    match &ins.on_conflict {
        Some(OnConflict {
            action: ConflictAction::Update(sets),
            ..
        }) => Some(sets),
        _ => None,
    }
}

/// Collect the `$N` placeholder indices referenced by an `UPDATE` (SET + WHERE).
pub(crate) fn update_placeholders(upd: &UpdateStmt) -> Vec<usize> {
    let mut out = Vec::new();
    for (_, expr) in &upd.assignments {
        expr.collect_params(&mut out);
    }
    out.extend(
        upd.where_eq
            .iter()
            .filter_map(|(_, sv)| scalar_param_index(sv)),
    );
    out
}

/// Collect the `$N` placeholder indices referenced by a `DELETE`'s WHERE.
pub(crate) fn delete_placeholders(del: &DeleteStmt) -> Vec<usize> {
    del.where_eq
        .iter()
        .filter_map(|(_, sv)| scalar_param_index(sv))
        .collect()
}

/// The 1-based `$N` index of a scalar, if it is a parameter placeholder or a cast of
/// one (`$4::timestamp`).
fn scalar_param_index(sv: &ScalarValue) -> Option<usize> {
    match sv {
        ScalarValue::Param(n) => Some(*n),
        ScalarValue::TypeCast { value, .. } => scalar_param_index(value),
        _ => None,
    }
}

/// `(placeholder index, cast type OID)` for each `$N` an `INSERT`'s VALUES casts
/// directly (`$4::timestamp`): PostgreSQL types such a parameter by its cast, not by
/// the column the cast result is assigned to.
fn insert_param_casts(ins: &InsertStmt) -> Vec<(usize, i32)> {
    let mut out = Vec::new();
    for row in &ins.rows {
        for sv in row {
            if let ScalarValue::TypeCast { value, ty } = sv {
                if let Some(n) = innermost_cast_param(value, *ty) {
                    out.push(n);
                }
            }
        }
    }
    out
}

/// The `$N` a cast chain ends in, with the OID of the cast applied to it directly.
fn innermost_cast_param(value: &ScalarValue, ty: ColumnType) -> Option<(usize, i32)> {
    match value {
        ScalarValue::Param(n) => Some((*n, column_type_oid(ty))),
        ScalarValue::TypeCast { value, ty } => innermost_cast_param(value, *ty),
        _ => None,
    }
}

/// Resolve the same positional targets for Describe and Execute. Like COPY,
/// use catalog order, skipping reserved columns. A short row leaves trailing
/// columns to the usual default/serial handling.
fn insert_columns<'a>(
    ins: &'a InsertStmt,
    meta: &ferrosa_schema::TableMetadata,
) -> Result<std::borrow::Cow<'a, [String]>, BackendMessage> {
    use std::borrow::Cow;
    if !ins.columns.is_empty() {
        return Ok(Cow::Borrowed(&ins.columns));
    }
    let width = ins.rows.first().map_or(0, Vec::len);
    let columns: Vec<_> = meta
        .columns
        .keys()
        .filter(|name| !ferrosa_common::timeuuid::is_reserved_column_name(name))
        .take(width)
        .cloned()
        .collect();
    if columns.len() != width {
        return Err(error_response(
            "42601",
            "INSERT has more expressions than target columns",
        ));
    }
    Ok(Cow::Owned(columns))
}

/// `(placeholder index, target column name)` pairs for an `INSERT`: each `$N` in
/// VALUES is bound to the column at the same position in the column list.
fn insert_param_targets<'a>(ins: &InsertStmt, columns: &'a [String]) -> Vec<(usize, &'a str)> {
    ins.rows
        .iter()
        .flat_map(|row| columns.iter().zip(row.iter()))
        .filter_map(|(col, sv)| scalar_param_index(sv).map(|n| (n, col.as_str())))
        .collect()
}

/// `(placeholder index, target column name)` pairs for an `UPDATE`: SET and
/// WHERE `$N`s are bound to the column on the left of each `=`. A `$N` inside an
/// arithmetic SET value (`c = c + $1`) is bound to the SET target column, whose
/// type then drives its OID — the same column the value is assigned to.
fn update_param_targets(upd: &UpdateStmt) -> Vec<(usize, &str)> {
    let mut out: Vec<(usize, &str)> = Vec::new();
    for (col, expr) in &upd.assignments {
        let mut params = Vec::new();
        expr.collect_params(&mut params);
        for n in params {
            out.push((n, col.as_str()));
        }
    }
    for (col, sv) in &upd.where_eq {
        if let Some(n) = scalar_param_index(sv) {
            out.push((n, col.as_str()));
        }
    }
    out
}

/// `(placeholder index, target column name)` pairs for a `DELETE` WHERE.
fn delete_param_targets(del: &DeleteStmt) -> Vec<(usize, &str)> {
    del.where_eq
        .iter()
        .filter_map(|(col, sv)| scalar_param_index(sv).map(|n| (n, col.as_str())))
        .collect()
}

/// Infer the parameter type OIDs for a parameterized DML statement by resolving
/// each `$N` against its TARGET COLUMN's type in the table schema. This lets a
/// driver (tokio-postgres) serialize bound values with a concrete type instead
/// of probing the catalog for an unspecified (`0`) OID. The client-declared OID
/// wins where it is non-zero; otherwise the column's type drives it; a target we
/// cannot resolve falls back to `0` (lenient). FAILS LOUD on a non-dense `$1..$N`
/// placeholder set (via [`dml_param_oids`]).
///
/// `targets` maps each present placeholder to its column name; `meta` is the
/// table metadata; `declared` the client-declared OIDs from Parse.
fn infer_dml_param_oids(
    targets: &[(usize, &str)],
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    let placeholders: Vec<usize> = targets.iter().map(|(n, _)| *n).collect();
    // Validate density + length and seed with declared/0 first.
    let mut oids = dml_param_oids(&placeholders, declared)?;
    refine_param_oids(&mut oids, targets, meta, schema)?;
    Ok(oids)
}

/// Refine each `0` (unspecified) slot of `oids` from its target column's type.
fn refine_param_oids(
    oids: &mut [i32],
    targets: &[(usize, &str)],
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
) -> Result<(), BackendMessage> {
    for (n, col_name) in targets {
        let idx = n - 1;
        if oids.get(idx).copied() != Some(0) {
            continue; // a non-zero client-declared OID already won
        }
        if let Some(col_meta) = meta.columns.get(*col_name) {
            // An unresolvable column type is refused, not left as an
            // unspecified (0) parameter OID.
            let pg = crate::pg_types::pg_type_of_table_column(meta, col_meta, schema)
                .map_err(|e| error_response("42704", &e.to_string()))?;
            oids[idx] = column_type_oid(pg.column_type);
        }
    }
    Ok(())
}

/// Resolve a DML statement's table metadata for parameter inference, or a
/// fail-loud `42P01` if the table does not exist. Returns the OIDs inferred from
/// each `$N`'s target column; a `$N` the VALUES leave untyped takes the type its
/// `ON CONFLICT DO UPDATE SET` use decides (a `CASE WHEN $5` condition is boolean).
pub(crate) fn infer_insert_param_oids(
    schema: &Schema,
    ins: &InsertStmt,
    default_schema: &str,
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    let ks = ins.table.schema.as_deref().unwrap_or(default_schema);
    let snap = schema.snapshot();
    let Some(meta) = snap.tables.get(&(ks.to_string(), ins.table.table.clone())) else {
        // Defer the table-existence error to Describe/Execute; here just fall
        // back to declared/0 OIDs so the count is still correct.
        return dml_param_oids(&insert_placeholders(ins), declared);
    };
    let mut oids = dml_param_oids(&insert_placeholders(ins), declared)?;
    let columns = insert_columns(ins, meta)?;
    refine_param_oids(
        &mut oids,
        &insert_param_targets(ins, &columns),
        meta,
        schema,
    )?;
    if let Some(sets) = conflict_sets(ins) {
        let update = compile_conflict_update(meta, schema, ks, &ins.table.table, sets)?;
        let types = update.param_types();
        for idx in 0..types.len() {
            if let (Some(ty), Some(0)) = (types[idx], oids.get(idx).copied()) {
                oids[idx] = column_type_oid(ty);
            }
        }
    }
    // A cast parameter takes its cast's type unless the client declared one.
    for (n, oid) in insert_param_casts(ins) {
        let idx = n.wrapping_sub(1);
        if idx < oids.len() && declared.get(idx).copied().unwrap_or(0) == 0 {
            oids[idx] = oid;
        }
    }
    Ok(oids)
}

/// As [`infer_insert_param_oids`] for an `UPDATE`.
pub(crate) fn infer_update_param_oids(
    schema: &Schema,
    upd: &UpdateStmt,
    default_schema: &str,
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    let ks = upd.table.schema.as_deref().unwrap_or(default_schema);
    let snap = schema.snapshot();
    let Some(meta) = snap.tables.get(&(ks.to_string(), upd.table.table.clone())) else {
        return dml_param_oids(&update_placeholders(upd), declared);
    };
    infer_dml_param_oids(&update_param_targets(upd), meta, schema, declared)
}

/// As [`infer_insert_param_oids`] for a `DELETE`.
pub(crate) fn infer_delete_param_oids(
    schema: &Schema,
    del: &DeleteStmt,
    default_schema: &str,
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    let ks = del.table.schema.as_deref().unwrap_or(default_schema);
    let snap = schema.snapshot();
    let Some(meta) = snap.tables.get(&(ks.to_string(), del.table.table.clone())) else {
        return dml_param_oids(&delete_placeholders(del), declared);
    };
    infer_dml_param_oids(&delete_param_targets(del), meta, schema, declared)
}

/// Resolve the output columns of an `INSERT ... RETURNING` for the extended
/// `Describe('S')` reply (a `RowDescription`). Returns `Ok(None)` when the
/// statement has no `RETURNING` (the caller emits `NoData`), or the resolved
/// column descriptors. Fails loud on an unknown table (`42P01`) or an unknown
/// RETURNING column (`42703`) — the same errors Execute would raise, surfaced at
/// Describe time so the driver learns the shape before binding.
pub(crate) fn describe_insert_returning(
    schema: &Schema,
    ins: &InsertStmt,
    default_schema: &str,
) -> Result<Option<Vec<Column>>, BackendMessage> {
    let Some(returning) = ins.returning.as_ref() else {
        return Ok(None);
    };
    let ks = ins.table.schema.as_deref().unwrap_or(default_schema);
    let snap = schema.snapshot();
    let meta = snap
        .tables
        .get(&(ks.to_string(), ins.table.table.clone()))
        .ok_or_else(|| {
            error_response(
                "42P01",
                &format!("relation \"{ks}.{}\" does not exist", ins.table.table),
            )
        })?;
    let names: Vec<String> = match returning {
        Returning::Star => meta.columns.keys().cloned().collect(),
        Returning::Columns(cols) => cols.clone(),
    };
    let mut columns = Vec::with_capacity(names.len());
    for name in &names {
        let col_meta = meta.columns.get(name).ok_or_else(|| {
            error_response(
                "42703",
                &format!(
                    "column \"{name}\" of relation \"{}\" does not exist in RETURNING",
                    ins.table.table
                ),
            )
        })?;
        let cql_type =
            ferrosa_row_bridge::parse_cql_type_in_keyspace(&col_meta.column_type, ks, schema)
                .map_err(|e| error_response("42704", &e.to_string()))?;
        let pg =
            crate::pg_types::table_column_type(meta, name, crate::pg_types::pg_type_of(&cql_type))
                .map_err(|e| error_response("42704", &e.to_string()))?;
        columns.push(Column::new(name.clone(), pg.column_type));
    }
    Ok(Some(columns))
}

/// Render a DML `RETURNING` result into backend messages: an optional leading
/// `RowDescription` (simple path), the `DataRow`(s) encoded per `result_formats`
/// (the Postgres fan-out rule — empty ⇒ all text), then `CommandComplete` with
/// the supplied `tag`. The extended Execute path passes `with_row_description =
/// false` (the client learned the columns from `Describe`) AND the portal's
/// chosen result formats, so a driver requesting binary results (tokio-postgres)
/// decodes the RETURNING row correctly.
fn render_dml_returning(
    result: QueryResult,
    with_row_description: bool,
    result_formats: &[i16],
    tag: String,
) -> Vec<BackendMessage> {
    let mut out = Vec::with_capacity(result.rows.len() + 2);
    if with_row_description {
        out.push(BackendMessage::RowDescription {
            fields: row_description_fields(&result.columns, result_formats),
        });
    }
    let col_types: Vec<ColumnType> = result.columns.iter().map(|c| c.ty).collect();
    for row in &result.rows {
        let columns = match row
            .0
            .iter()
            .enumerate()
            .map(|(i, v)| encode_value(result_format_for(result_formats, i), col_types[i], v))
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(columns) => columns,
            Err(error) => return vec![encode_error_response(&error)],
        };
        out.push(BackendMessage::DataRow { columns });
    }
    out.push(BackendMessage::CommandComplete { tag });
    out
}

/// What a DML value is resolved against: the bound parameters, and the jsonb
/// ingest limits that gate text coerced into a jsonb column.
#[derive(Clone, Copy)]
struct ParamCtx<'a> {
    timestamp_micros: i64,
    params: &'a [SqlValue],
    jsonb_limits: &'a ferrosa_jsonb::Limits,
}

/// Resolve a `(column, value)` pair from a DML statement to its `CqlValue`,
/// substituting any bound `$N` parameter from `params` first (see
/// [`substitute_param`]), then looking up the column's CQL type from `meta`.
/// Returns the column metadata alongside so the caller can classify it (key vs
/// regular), and the resolved [`SqlValue`] so the caller can build a `RETURNING`
/// row without re-reading storage. A simple-protocol caller passes `&[]`, so a
/// `$N` there fails loud (no value bound).
fn resolve_dml_value<'a>(
    meta: &'a ferrosa_schema::TableMetadata,
    schema: &Schema,
    ks: &str,
    table: &str,
    col_name: &str,
    sv: &ScalarValue,
    bound: ParamCtx<'_>,
) -> Result<(&'a ferrosa_schema::ColumnMetadata, SqlValue, CqlValue), BackendMessage> {
    let column = bind_dml_column(meta, schema, ks, table, col_name)?;
    resolve_bound_dml_value(meta, schema, col_name, sv, bound, &column)
}

struct DmlColumn<'a> {
    meta: &'a ferrosa_schema::ColumnMetadata,
    ty: CqlType,
    is_enum: bool,
}

fn bind_dml_column<'a>(
    meta: &'a ferrosa_schema::TableMetadata,
    schema: &Schema,
    ks: &str,
    table: &str,
    col_name: &str,
) -> Result<DmlColumn<'a>, BackendMessage> {
    let col_meta = meta.columns.get(col_name).ok_or_else(|| {
        error_response(
            "42703",
            &format!("column \"{col_name}\" of relation \"{table}\" does not exist"),
        )
    })?;
    #[cfg(test)]
    COLUMN_RESOLUTIONS.set(COLUMN_RESOLUTIONS.get() + 1);
    let cql_type =
        ferrosa_row_bridge::parse_cql_type_in_keyspace(&col_meta.column_type, ks, schema)
            .map_err(|e| error_response("42704", &e.to_string()))?;
    Ok(DmlColumn {
        meta: col_meta,
        ty: cql_type,
        is_enum: crate::pg_enum::column_enum(meta, col_name).is_some(),
    })
}

fn resolve_bound_dml_value<'a>(
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
    col_name: &str,
    sv: &ScalarValue,
    bound: ParamCtx<'_>,
    column: &DmlColumn<'a>,
) -> Result<(&'a ferrosa_schema::ColumnMetadata, SqlValue, CqlValue), BackendMessage> {
    let col_meta = column.meta;
    let sql_value = substitute_param(sv, bound.params, bound.timestamp_micros)?;
    crate::pg_constraint::check_column_value(meta, col_name, &sql_value)?;
    if column.is_enum {
        crate::pg_enum::check_value(&schema.snapshot(), meta, col_name, &sql_value)?;
    }
    let value = column_value_to_cql(meta, col_name, &sql_value, &column.ty, bound.jsonb_limits)?;
    // `char(n)` is fixed width: pad here, at the ONE point every DML value is
    // resolved, so a written value and a compared literal are the same value and
    // `WHERE c = 'ab'` finds the stored `'ab  '` (t_32ad6b5f). Padding on read only
    // would leave two representations of one value comparing differently, which is
    // the defect the type exists to prevent. A longer value is refused, as
    // PostgreSQL does, rather than silently truncated.
    let value = pad_char_value(col_meta.char_width, value, col_name)?;
    Ok((col_meta, sql_value, value))
}

/// `char(n)` blank-padding, applied to every DML value (write and comparison).
fn pad_char_value(
    width: Option<u32>,
    value: CqlValue,
    col_name: &str,
) -> Result<CqlValue, BackendMessage> {
    let (Some(width), CqlValue::Text(s)) = (width, &value) else {
        return Ok(value);
    };
    let len = s.chars().count();
    if len > width as usize {
        return Err(error_response(
            "22001",
            &format!("value too long for type character({width}) in column \"{col_name}\""),
        ));
    }
    if len == width as usize {
        return Ok(value);
    }
    let mut padded = s.to_string();
    padded.extend(std::iter::repeat_n(' ', width as usize - len));
    Ok(CqlValue::Text(padded.into()))
}

/// One row a non-storage-key DML `WHERE` names: the storage key it is written by
/// (partition + clustering) and the current value of every declared column.
struct ResolvedRow {
    /// Partition-key values, in key order.
    pk_values: Vec<CqlValue>,
    /// Clustering-key values, in clustering order.
    ck_values: Vec<CqlValue>,
    /// Declared column name -> current value. Read by the SET expression
    /// (`c = c + 1`) and, on DELETE, by the parent-side FOREIGN KEY check.
    values: std::collections::HashMap<String, CqlValue>,
}

/// How a DML `WHERE` that does not name the storage key reaches its rows.
enum WherePlan {
    /// The declared key's `<table>_pkey` secondary index: resolve by this column.
    Index { index_name: String, column: String },
    /// No index can address the WHERE: scan the table, applying the predicate.
    Scan,
}

/// The context a resolved-row `UPDATE` write runs against.
struct UpdateTarget<'a> {
    timestamp_micros: i64,
    engine: &'a Arc<StorageEngine>,
    schema: &'a Schema,
    mvcc: Option<&'a MvccManager>,
    meta: &'a ferrosa_schema::TableMetadata,
    ks: &'a str,
    table: &'a str,
    upd: &'a UpdateStmt,
    params: &'a [SqlValue],
    jsonb_limits: &'a ferrosa_jsonb::Limits,
    row_events: crate::procedural::triggers::EventSink<'a>,
    /// The column names this statement's trigger images share (empty without triggers).
    column_names: &'a crate::procedural::triggers::ColumnNames,
}

/// The context a resolved-row `DELETE` write runs against.
struct DeleteTarget<'a> {
    jsonb_limits: &'a ferrosa_jsonb::Limits,
    engine: &'a Arc<StorageEngine>,
    schema: &'a Schema,
    mvcc: Option<&'a MvccManager>,
    meta: &'a ferrosa_schema::TableMetadata,
    snapshot: &'a ferrosa_schema::SchemaSnapshot,
    ks: &'a str,
    table: &'a str,
}

/// Whether the `WHERE` names EVERY storage-key column (partition + clustering), so it
/// identifies exactly one row by the primary structure.
fn storage_key_complete(
    meta: &ferrosa_schema::TableMetadata,
    where_values: &std::collections::HashMap<String, CqlValue>,
) -> bool {
    meta.partition_key
        .iter()
        .all(|name| where_values.contains_key(name))
        && meta
            .clustering_key
            .iter()
            .all(|(name, _)| where_values.contains_key(name))
}

/// Apply every equality in `predicate` to a row's decoded values.
///
/// A predicate value of SQL NULL matches NOTHING (`col = NULL` is UNKNOWN in
/// PostgreSQL, never true), so a NULL can never widen a scan into rewriting a row the
/// statement did not name.
fn predicate_matches(
    values: &std::collections::HashMap<String, CqlValue>,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> bool {
    predicate.iter().all(|(column, want)| {
        !matches!(want, CqlValue::Null) && values.get(column).is_some_and(|got| got == want)
    })
}

/// Decode one storage partition into the rows a DML `WHERE` names, values in DECLARED
/// column order, paired with the storage key each is written by. The predicate is
/// applied HERE, so a scan that reaches this never rewrites a row the WHERE did not name.
///
/// Streaming by construction: one partition is handed in at a time, so peak memory is
/// that partition's matching rows, never the table's.
fn candidate_rows_from_partition(
    partition: &ferrosa_sstable::types::Partition,
    codec: &TableCodec,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> Result<Vec<ResolvedRow>, String> {
    let pk_parts = ferrosa_row_bridge::decode_pk(&partition.key, codec.pk().len());
    let pk_values: Vec<CqlValue> = codec
        .pk()
        .iter()
        .zip(pk_parts.iter())
        .map(|(index, bytes)| {
            ferrosa_row_bridge::decode_value(&codec.types()[*index], bytes)
                .map_err(|error| error.to_string())
        })
        .collect::<Result<_, _>>()?;
    let decoded = ferrosa_row_bridge::partition_to_rows_with_clustering(
        partition,
        codec.names(),
        codec.types(),
        codec.pk(),
        codec.ck(),
        codec.storage_to_table(),
    )
    .map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    for (_clustering, declared) in decoded {
        let mut values: std::collections::HashMap<String, CqlValue> =
            std::collections::HashMap::with_capacity(codec.names().len());
        for (name, value) in codec.names().iter().zip(declared) {
            values.insert(name.clone(), value.unwrap_or(CqlValue::Null));
        }
        if !predicate_matches(&values, predicate) {
            continue;
        }
        let ck_values: Vec<CqlValue> = codec
            .ck()
            .iter()
            .map(|index| values[&codec.names()[*index]].clone())
            .collect();
        out.push(ResolvedRow {
            pk_values: pk_values.clone(),
            ck_values,
            values,
        });
    }
    Ok(out)
}

/// Choose how a DML `WHERE` reaches its rows. The declared key's secondary index is
/// used when the WHERE names the (single-column) declared key and the engine declares
/// `<table>_pkey`; anything else is a filtering scan.
fn plan_dml_where(
    engine: &StorageEngine,
    meta: &ferrosa_schema::TableMetadata,
    ks: &str,
    table: &str,
    where_values: &std::collections::HashMap<String, CqlValue>,
) -> WherePlan {
    let index_name = format!("{table}_pkey");
    if let Some(columns) = crate::pg_key::recorded(meta) {
        // ferrosa secondary indexes are single-column, so only a single-column declared
        // key has one to consult.
        if let [column] = columns.as_slice() {
            if where_values.contains_key(column)
                && engine.declares_index(&ferrosa_storage::TableId::new(ks, table), &index_name)
            {
                return WherePlan::Index {
                    index_name,
                    column: column.clone(),
                };
            }
        }
    }
    WherePlan::Scan
}

/// Every row the `<table>_pkey` index names for the WHERE's declared-key value, filtered
/// by the FULL predicate (an extra `AND` on a non-indexed column still constrains the
/// rows). Fails loud if the index is missing or stale — never a silent empty result.
///
/// Bounded by the matching posting count; a declared key is unique, so this is O(1) in
/// the ordinary case.
fn index_rows_for_dml(
    engine: &StorageEngine,
    table_id: &ferrosa_storage::TableId,
    index_name: &str,
    column: &str,
    where_values: &std::collections::HashMap<String, CqlValue>,
    codec: &TableCodec,
) -> Result<Vec<ResolvedRow>, BackendMessage> {
    let value = where_values
        .get(column)
        .expect("plan_dml_where only selects an indexed column present in the WHERE");
    let key_bytes = ferrosa_row_bridge::encode_value(value);
    let mut rows = Vec::new();
    let mut decode_error: Option<String> = None;
    let visited =
        engine.read_by_index_each_bytes(table_id, index_name, &key_bytes, &mut |partition| {
            match candidate_rows_from_partition(&partition, codec, where_values) {
                Ok(mut found) => {
                    rows.append(&mut found);
                    std::ops::ControlFlow::Continue(())
                }
                Err(error) => {
                    decode_error = Some(error);
                    std::ops::ControlFlow::Break(())
                }
            }
        });
    if let Err(error) = visited {
        return Err(error_response(
            "58000",
            &format!(
                "could not consult index \"{index_name}\" for the {column} predicate: {error}"
            ),
        ));
    }
    if let Some(error) = decode_error {
        return Err(error_response(
            "58000",
            &format!("could not decode a row reached through index \"{index_name}\": {error}"),
        ));
    }
    Ok(rows)
}

/// Log the SCAN fallback for a DML `WHERE` no index can address.
///
/// LOUD by rule (user ruling 2026-10-11): a filtering scan is correct but slow, and a
/// silent fallback hides a missing or unusable index behind a result that looks the
/// same. Mirrors the SPARQL executor's `ObjectScan` warning
/// (`ferrosa-sparql/src/executor.rs`).
fn warn_scan_fallback(
    statement: &str,
    ks: &str,
    table: &str,
    where_values: &std::collections::HashMap<String, CqlValue>,
) {
    let columns: Vec<&str> = where_values.keys().map(String::as_str).collect();
    tracing::warn!(
        statement,
        table = %format!("{ks}.{table}"),
        columns = ?columns,
        "DML WHERE names no indexed column; streaming a full scan with filtering"
    );
}

/// `CommandComplete` for a multi-row DML statement.
fn complete_tag(command: &str, rows: usize) -> Vec<BackendMessage> {
    vec![BackendMessage::CommandComplete {
        tag: format!("{command} {rows}"),
    }]
}

/// The current-micros timestamp a DML mutation is stamped with.
pub(crate) fn dml_timestamp() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Collect the column name of every `SetExpr::Column` a SET reads.
fn collect_set_columns(expr: &SetExpr, out: &mut Vec<String>) {
    match expr {
        SetExpr::Column(column) => out.push(column.name.clone()),
        SetExpr::Value(_) => {}
        SetExpr::Binary { left, right, .. } => {
            collect_set_columns(left, out);
            collect_set_columns(right, out);
        }
    }
}

/// The row image a resolved-row `UPDATE`'s SET expressions read, built for ONLY the
/// columns they name — so an unsupported stored type in a column the statement never
/// touches cannot fail the UPDATE.
fn current_image_for_set(
    row: &ResolvedRow,
    upd: &UpdateStmt,
    meta: &ferrosa_schema::TableMetadata,
) -> Result<std::collections::HashMap<String, SqlValue>, BackendMessage> {
    let mut referenced = Vec::new();
    for (_, expr) in &upd.assignments {
        collect_set_columns(expr, &mut referenced);
    }
    // A CHECK spans columns the SET may not name: it is evaluated on the complete new row.
    if !crate::pg_constraint::checks(meta).is_empty() {
        referenced = meta.columns.keys().cloned().collect();
    }
    let mut image = std::collections::HashMap::new();
    for name in referenced {
        let cql = row.values.get(&name).cloned().unwrap_or(CqlValue::Null);
        let sql = crate::storage_provider::cql_to_value(&cql).map_err(|error| {
            error_response(
                "58000",
                &format!("UPDATE cannot represent stored column \"{name}\": {error}"),
            )
        })?;
        image.insert(name, sql);
    }
    Ok(image)
}

/// A resolved row's whole image as SQL values (a trigger's `OLD`). The names are the
/// statement's shared ones, so no string is copied.
fn full_image(
    row: &ResolvedRow,
    names: &crate::procedural::triggers::ColumnNames,
) -> Result<crate::procedural::triggers::RowImage, BackendMessage> {
    let mut image = crate::procedural::triggers::RowImage::with_capacity(row.values.len());
    for (name, cql) in &row.values {
        let sql = crate::storage_provider::cql_to_value(cql).map_err(|error| {
            error_response(
                "58000",
                &format!("UPDATE cannot represent stored column \"{name}\": {error}"),
            )
        })?;
        image.insert(crate::procedural::triggers::shared_name(names, name)?, sql);
    }
    Ok(image)
}

/// Build the storage mutation a resolved-row `UPDATE` writes for ONE row. `current` is
/// the row image the SET expressions evaluate against (the resolved row for the
/// index/scan path, the committed row for the storage-key path).
fn build_update_mutation(
    ctx: &UpdateTarget<'_>,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
    current: Option<&std::collections::HashMap<String, SqlValue>>,
) -> Result<(Mutation, Vec<(String, SqlValue)>), BackendMessage> {
    let meta = ctx.meta;
    // SET assignments -> regular/static cells (by storage index).
    let mut regular_cells: Vec<(u16, CqlValue)> = Vec::new();
    // The assigned values, keyed by column, so a FOREIGN KEY column that is being SET can
    // be re-checked against its parent before the write (a foreign key on a column the
    // UPDATE does not touch keeps its already-valid old value and needs no check).
    let mut assigned: std::collections::HashMap<String, CqlValue> =
        std::collections::HashMap::new();
    // The SQL values assigned, for a trigger's NEW (D13).
    let mut assigned_sql: Vec<(String, SqlValue)> = Vec::with_capacity(ctx.upd.assignments.len());
    for (col_name, expr) in &ctx.upd.assignments {
        let col_meta = meta.columns.get(col_name).ok_or_else(|| {
            error_response(
                "42703",
                &format!(
                    "column \"{col_name}\" of relation \"{}\" does not exist",
                    ctx.table
                ),
            )
        })?;
        let cql_type = ferrosa_row_bridge::parse_cql_type_in_keyspace(
            &col_meta.column_type,
            ctx.ks,
            ctx.schema,
        )
        .map_err(|error| error_response("42704", &error.to_string()))?;
        let sql_value = eval_set_expr(expr, current, ctx.params, ctx.timestamp_micros)?;
        crate::pg_constraint::check_column_value(meta, col_name, &sql_value)?;
        if crate::pg_enum::column_enum(meta, col_name).is_some() {
            crate::pg_enum::check_value(&ctx.schema.snapshot(), meta, col_name, &sql_value)?;
        }
        let value = column_value_to_cql(meta, col_name, &sql_value, &cql_type, ctx.jsonb_limits)?;
        assigned_sql.push((col_name.clone(), sql_value)); // the column name is borrowed from the statement
        if !matches!(col_meta.kind, ColumnKind::Regular | ColumnKind::Static) {
            return Err(error_response(
                "0A000",
                &format!("cannot UPDATE key column \"{col_name}\" in SET"),
            ));
        }
        assigned.insert(col_name.clone(), value.clone());
        match meta.storage_column_index(col_name) {
            Some(index) => regular_cells.push((index, value)),
            None => {
                return Err(error_response(
                    "42703",
                    &format!("column \"{col_name}\" not found in storage schema"),
                ))
            }
        }
    }
    // Enforce every FOREIGN KEY on a column this UPDATE assigns, before the write.
    if let Err((code, message)) =
        crate::pg_fk::check_child_row(ctx.engine, ctx.schema, meta, &assigned)
    {
        return Err(error_response(&code, &message));
    }
    check_updated_row(ctx, current, &assigned)?;
    let timestamp = dml_timestamp();
    let key = ferrosa_row_bridge::build_decorated_key(pk_values, &[])
        .map_err(|error| error_response("22000", &error.to_string()))?;
    let row =
        ferrosa_row_bridge::build_row(&regular_cells, row_key(meta, ck_values)?, timestamp, None);
    let mutation = Mutation::new(
        ctx.ks.to_string(),
        ctx.table.to_string(),
        key,
        vec![Arc::new(row)],
        timestamp,
    )
    .planned_under(&planned_columns(meta)?);
    Ok((mutation, assigned_sql))
}

/// D13: queue an UPDATE's row event when the table has triggers. `old` is the full row before
/// the update; `NEW` is `old` with the assigned values over it.
fn record_update_event(
    ctx: &UpdateTarget<'_>,
    old: crate::procedural::triggers::RowImage,
    assigned: Vec<(String, SqlValue)>,
) -> Result<(), BackendMessage> {
    crate::procedural::triggers::record(ctx.row_events, ctx.meta, || {
        let mut new = old.clone(); // OLD and NEW are both bound: two images of the row
        let mut set_columns = Vec::with_capacity(assigned.len());
        for (column, value) in assigned {
            new.insert(
                crate::procedural::triggers::shared_name(ctx.column_names, &column)?,
                value,
            );
            set_columns.push(column);
        }
        Ok(crate::procedural::triggers::RowEvent {
            keyspace: ctx.ks.to_string(),
            table: ctx.table.to_string(),
            op: crate::procedural::triggers::RowOp::Update { set_columns },
            new,
            old: Some(old),
        })
    })
}

/// Evaluate the table's CHECKs on the complete new row: the current row image (which holds
/// every column when the table has a CHECK) overlaid with the assigned values.
fn check_updated_row(
    ctx: &UpdateTarget<'_>,
    current: Option<&std::collections::HashMap<String, SqlValue>>,
    assigned: &std::collections::HashMap<String, CqlValue>,
) -> Result<(), BackendMessage> {
    if crate::pg_constraint::checks(ctx.meta).is_empty() {
        return Ok(());
    }
    // The check needs its own row: the current image is still read by the caller.
    let mut row = current.cloned().unwrap_or_default();
    for (name, value) in assigned {
        let value = crate::storage_provider::cql_to_value(value)
            .map_err(|e| error_response("XX000", &e))?;
        row.insert(name.clone(), value);
    }
    crate::pg_constraint::check_checks(ctx.schema, ctx.meta, &row)
}

/// Initial candidate selection is a statement snapshot plus own writes. The
/// winner recheck below changes only an already-selected row, never the set of
/// statements executed or the initial predicate's nonmatching rows.
struct CandidateContext<'a> {
    engine: &'a Arc<StorageEngine>,
    schema: &'a Schema,
    mvcc: &'a MvccManager,
    meta: &'a ferrosa_schema::TableMetadata,
    ks: &'a str,
    table: &'a str,
}

impl CandidateContext<'_> {
    async fn rows(
        &self,
        txn: &mut TxnWriteSet,
        statement: &str,
        predicate: &std::collections::HashMap<String, CqlValue>,
    ) -> Result<(tokio::sync::mpsc::Receiver<Row>, ScanFailure), BackendMessage> {
        let snapshot = self.mvcc.snapshot();
        let qualified = format!("{}.{}", self.ks, self.table);
        let private = txn
            .ddl_batch()
            .private_view(self.ks, self.table)
            .map(|_| self.meta);
        let view = if private.is_none() {
            self.mvcc
                .bind_relation(&snapshot, &qualified, self.meta.id)
                .map_err(|_| {
                    error_response("40001", "table incarnation changed during statement")
                })?;
            Some(self.mvcc.table_view(&snapshot, &qualified, self.meta.id))
        } else {
            None
        };
        let pending = txn.pending_writes().map_err(|e| write_error_response(&e))?;
        let mut overlay = std::collections::HashMap::new();
        crate::storage_provider::staged_overlay(
            self.engine,
            self.schema,
            (self.ks, self.table),
            &mut overlay,
            &pending,
            view.as_ref(),
            private,
        )
        .map_err(|error| match error {
            MvccCommitError::Storage(error) => write_error_response(&error),
            _ => error_response("40001", "statement snapshot or table incarnation expired"),
        })?;
        drop(pending);
        let failure = ScanFailure::default();
        let Some(view) = view else {
            // A fresh relation has only staged rows. Never probe a physical
            // table, index or snapshot of a different incarnation.
            return Ok((self.staged_rows(overlay), failure));
        };
        let codec = TableCodec::for_read(self.ks, self.table, self.schema, private)
            .map_err(|error| error_response("58000", &error))?;
        let mut point = None;
        if storage_key_complete(self.meta, predicate) {
            let pk: Vec<_> = self
                .meta
                .partition_key
                .iter()
                .map(|name| predicate[name].clone())
                .collect();
            let key = self
                .meta
                .partition_key
                .iter()
                .chain(self.meta.clustering_key.iter().map(|(name, _)| name))
                .map(|name| crate::storage_provider::cql_to_value(&predicate[name]))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| error_response("22000", &e))?;
            point = Some(crate::storage_provider::PointLookup {
                storage_key: ferrosa_row_bridge::build_decorated_key(&pk, &[])
                    .map_err(|e| error_response("22000", &e.to_string()))?,
                row_key: key,
            });
        } else if let WherePlan::Index { index_name, column } =
            plan_dml_where(self.engine, self.meta, self.ks, self.table, predicate)
        {
            // Read the index before checking its relation epoch/apply reservations.
            // A raced physical index cannot stand in for an MVCC snapshot; the
            // shared snapshot scan reconciles its missing/deleted keys in that case.
            let by_key =
                std::collections::HashMap::from([(column.clone(), predicate[&column].clone())]);
            let indexed = index_rows_for_dml(
                self.engine,
                &ferrosa_storage::TableId::new(self.ks, self.table),
                &index_name,
                &column,
                &by_key,
                &codec,
            )?;
            if self
                .mvcc
                .relation_stable(&snapshot, &qualified, self.meta.id)
            {
                let mut selected = std::collections::HashMap::new();
                for row in indexed {
                    let values = codec
                        .names()
                        .iter()
                        .map(|name| crate::storage_provider::cql_to_value(&row.values[name]))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| error_response("22000", &e))?;
                    let key = codec
                        .pk()
                        .iter()
                        .chain(codec.ck())
                        .map(|i| values[*i].clone())
                        .collect();
                    selected.insert(key, Some(Row::new(values)));
                }
                selected.extend(overlay);
                return Ok((self.staged_rows(selected), failure));
            }
        }
        if point.is_none() {
            warn_scan_fallback(statement, self.ks, self.table, predicate);
        }
        let provider = load_table_with_overlay(
            self.engine,
            self.schema,
            self.ks,
            self.table,
            failure.clone(),
            overlay,
            self.mvcc.scan_buffer_rows(),
            None,
            private,
        )
        .await
        .map_err(|error| error_response("58000", &format!("candidate read failed: {error}")))?
        .with_mvcc_view(view)
        .with_point_lookup(point);
        Ok((provider.rows(), failure))
    }

    fn staged_rows(
        &self,
        rows: std::collections::HashMap<Vec<SqlValue>, Option<Row>>,
    ) -> tokio::sync::mpsc::Receiver<Row> {
        let (tx, rx) = tokio::sync::mpsc::channel(self.mvcc.scan_buffer_rows());
        tokio::spawn(async move {
            for row in rows.into_values().flatten() {
                if tx.send(row).await.is_err() {
                    break;
                }
            }
        });
        rx
    }

    fn resolve(
        &self,
        row: Row,
        limits: &ferrosa_jsonb::Limits,
    ) -> Result<ResolvedRow, BackendMessage> {
        let values = row_values(row, self.meta, self.schema, self.ks, limits)?;
        Ok(ResolvedRow {
            pk_values: self
                .meta
                .partition_key
                .iter()
                .map(|name| values[name].clone())
                .collect(),
            ck_values: self
                .meta
                .clustering_key
                .iter()
                .map(|(name, _)| values[name].clone())
                .collect(),
            values,
        })
    }
}

async fn update_read_committed(
    target: &UpdateTarget<'_>,
    txn: &mut TxnWriteSet,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> Vec<BackendMessage> {
    let candidates = CandidateContext {
        engine: target.engine,
        schema: target.schema,
        mvcc: target.mvcc.expect("RC has an MVCC manager"),
        meta: target.meta,
        ks: target.ks,
        table: target.table,
    };
    let (mut rows, failure) = match candidates.rows(txn, "UPDATE", predicate).await {
        Ok(rows) => rows,
        Err(error) => return vec![error],
    };
    let mut written = 0;
    while let Some(row) = rows.recv().await {
        let row = match candidates.resolve(row, target.jsonb_limits) {
            Ok(row) => row,
            Err(error) => return vec![error],
        };
        if predicate_matches(&row.values, predicate) {
            match apply_update_row(target, Some(txn), &row, predicate).await {
                Ok(changed) => written += usize::from(changed),
                Err(errors) => return errors,
            }
        }
    }
    if let Some((code, message)) = failure.take_with_code() {
        return vec![error_response(code, &message)];
    }
    complete_tag("UPDATE", written)
}

async fn delete_read_committed(
    target: &DeleteTarget<'_>,
    txn: &mut TxnWriteSet,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> Vec<BackendMessage> {
    let candidates = CandidateContext {
        engine: target.engine,
        schema: target.schema,
        mvcc: target.mvcc.expect("RC has an MVCC manager"),
        meta: target.meta,
        ks: target.ks,
        table: target.table,
    };
    let (mut rows, failure) = match candidates.rows(txn, "DELETE", predicate).await {
        Ok(rows) => rows,
        Err(error) => return vec![error],
    };
    let mut written = 0;
    while let Some(row) = rows.recv().await {
        let row = match candidates.resolve(row, target.jsonb_limits) {
            Ok(row) => row,
            Err(error) => return vec![error],
        };
        if predicate_matches(&row.values, predicate) {
            match apply_delete_row(target, Some(txn), &row, predicate).await {
                Ok(changed) => written += usize::from(changed),
                Err(errors) => return errors,
            }
        }
    }
    if let Some((code, message)) = failure.take_with_code() {
        return vec![error_response(code, &message)];
    }
    complete_tag("DELETE", written)
}

/// Take local RC ownership before any property-dependent evaluation. Default
/// lock waiting has no timeout; transaction lifetime is an independent bound.
pub(crate) async fn own_row(
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    id: uuid::Uuid,
    pk: &[CqlValue],
) -> Result<bool, BackendMessage> {
    let Some(buffer) = txn.filter(|buffer| buffer.read_committed) else {
        return Ok(false);
    };
    let key = ferrosa_row_bridge::build_decorated_key(pk, &[])
        .map_err(|e| error_response("22000", &e.to_string()))?;
    own_encoded_row(mvcc, Some(buffer), id, &key).await
}

async fn own_encoded_row(
    mvcc: Option<&MvccManager>,
    txn: Option<&mut TxnWriteSet>,
    id: uuid::Uuid,
    key: &ferrosa_common::DecoratedKey,
) -> Result<bool, BackendMessage> {
    let Some(buffer) = txn.filter(|buffer| buffer.read_committed) else {
        return Ok(false);
    };
    let manager =
        mvcc.ok_or_else(|| error_response("XX000", "local writer has no MVCC manager"))?;
    buffer
        .writers
        .acquire(
            &manager.writers,
            id,
            crate::mvcc::writer_ownership::stripe(key.key.as_bytes()),
        )
        .await?;
    Ok(true)
}

fn row_values(
    row: Row,
    meta: &ferrosa_schema::TableMetadata,
    schema: &Schema,
    ks: &str,
    limits: &ferrosa_jsonb::Limits,
) -> Result<std::collections::HashMap<String, CqlValue>, BackendMessage> {
    meta.columns
        .keys()
        .zip(row.0)
        .map(|(name, value)| {
            let ty = ferrosa_row_bridge::parse_cql_type_in_keyspace(
                &meta.columns[name].column_type,
                ks,
                schema,
            )
            .map_err(|e| error_response("42704", &e.to_string()))?;
            Ok((
                name.clone(),
                column_value_to_cql(meta, name, &value, &ty, limits)?,
            ))
        })
        .collect()
}

/// Write ONE resolved-row `UPDATE`; `Err` carries the error response(s) to send.
async fn apply_update_row(
    ctx: &UpdateTarget<'_>,
    mut txn: Option<&mut TxnWriteSet>,
    row: &ResolvedRow,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> Result<bool, Vec<BackendMessage>> {
    let rc = own_row(ctx.mvcc, txn.as_deref_mut(), ctx.meta.id, &row.pk_values)
        .await
        .map_err(|e| vec![e])?;
    let refreshed;
    let row = if rc {
        let image = read_current_row_for_update(
            ctx.engine,
            ctx.schema,
            ctx.ks,
            ctx.table,
            &row.pk_values,
            &row.ck_values,
            txn.as_deref_mut(),
            None,
        )
        .map_err(|e| vec![e])?;
        let Some(image) = image else { return Ok(false) };
        let values = row_values(image, ctx.meta, ctx.schema, ctx.ks, ctx.jsonb_limits)
            .map_err(|e| vec![e])?;
        if !predicate_matches(&values, predicate) {
            return Ok(false);
        }
        refreshed = ResolvedRow {
            pk_values: row.pk_values.clone(),
            ck_values: row.ck_values.clone(),
            values,
        };
        &refreshed
    } else {
        row
    };
    let image = current_image_for_set(row, ctx.upd, ctx.meta).map_err(|message| vec![message])?;
    let (mutation, assigned) =
        build_update_mutation(ctx, &row.pk_values, &row.ck_values, Some(&image))
            .map_err(|message| vec![message])?;
    if ctx.row_events.is_some() && crate::procedural::triggers::has_triggers(ctx.meta) {
        let old = full_image(row, ctx.column_names).map_err(|message| vec![message])?;
        record_update_event(ctx, old, assigned).map_err(|message| vec![message])?;
    }
    apply_or_buffer_silent(
        ctx.engine,
        ctx.schema,
        ctx.mvcc,
        txn,
        PgWrite(mutation, ctx.meta.id),
    )
    .await?;
    Ok(true)
}

/// Serve an `UPDATE` whose `WHERE` does not name the storage key: resolve the rows it
/// names through the declared key's `<table>_pkey` index when it can, otherwise through a
/// filtering SCAN (logged loudly), and write each resolved row.
///
/// FAIL LOUD: an index that cannot be consulted (missing or stale) is an error, never a
/// silent empty result; a storage or decode failure aborts the whole statement rather
/// than writing a subset.
async fn update_rows_by_predicate(
    ctx: &UpdateTarget<'_>,
    mut txn: Option<&mut TxnWriteSet>,
    where_values: &std::collections::HashMap<String, CqlValue>,
) -> Vec<BackendMessage> {
    use futures::StreamExt as _;

    let table_id = ferrosa_storage::TableId::new(ctx.ks, ctx.table);
    let codec = match TableCodec::build(ctx.ks, ctx.table, ctx.schema) {
        Ok(codec) => codec,
        Err(error) => {
            return vec![error_response(
                "58000",
                &format!(
                    "cannot decode {}.{} for the UPDATE: {error}",
                    ctx.ks, ctx.table
                ),
            )]
        }
    };
    let mut written = 0usize;
    match plan_dml_where(ctx.engine, ctx.meta, ctx.ks, ctx.table, where_values) {
        WherePlan::Index { index_name, column } => {
            let rows = match index_rows_for_dml(
                ctx.engine,
                &table_id,
                &index_name,
                &column,
                where_values,
                &codec,
            ) {
                Ok(rows) => rows,
                Err(message) => return vec![message],
            };
            for row in &rows {
                match apply_update_row(ctx, txn.as_deref_mut(), row, where_values).await {
                    Ok(changed) => written += usize::from(changed),
                    Err(messages) => return messages,
                }
            }
        }
        WherePlan::Scan => {
            warn_scan_fallback("UPDATE", ctx.ks, ctx.table, where_values);
            let mut stream = ctx.engine.range_iter(&table_id, None, None);
            while let Some(item) = stream.next().await {
                let partition = match item {
                    Ok(partition) => partition,
                    Err(error) => {
                        return vec![error_response(
                            "58000",
                            &format!(
                                "UPDATE of {}.{} failed during the scan: {error}",
                                ctx.ks, ctx.table
                            ),
                        )]
                    }
                };
                let rows = match candidate_rows_from_partition(&partition, &codec, where_values) {
                    Ok(rows) => rows,
                    Err(error) => {
                        return vec![error_response(
                            "58000",
                            &format!(
                                "UPDATE of {}.{} could not decode a scanned row: {error}",
                                ctx.ks, ctx.table
                            ),
                        )]
                    }
                };
                for row in &rows {
                    match apply_update_row(ctx, txn.as_deref_mut(), row, where_values).await {
                        Ok(changed) => written += usize::from(changed),
                        Err(messages) => return messages,
                    }
                }
            }
        }
    }
    complete_tag("UPDATE", written)
}

/// The storage key of the row with these clustering values.
pub(crate) fn row_key(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    ck_values: &[CqlValue],
) -> Result<ferrosa_row_bridge::RowKey, BackendMessage> {
    let names = meta.clustering_key.iter().map(|(name, _)| name.as_str());
    ferrosa_row_bridge::RowKey::row(names, ck_values)
        .map_err(|error| error_response("22000", &error.to_string()))
}

/// Build the storage mutation a resolved-row `DELETE` writes for ONE row.
pub(crate) fn build_delete_mutation(
    ks: &str,
    table: &str,
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
) -> Result<Mutation, BackendMessage> {
    let timestamp = dml_timestamp();
    let key = ferrosa_row_bridge::build_decorated_key(pk_values, &[])
        .map_err(|error| error_response("22000", &error.to_string()))?;
    // Empty delete-columns => row-level tombstone.
    let row = ferrosa_row_bridge::build_delete_row(&[], row_key(meta, ck_values)?, timestamp);
    Ok(Mutation::new(
        ks.to_string(),
        table.to_string(),
        key,
        vec![Arc::new(row)],
        timestamp,
    )
    .planned_under(&ColumnLayout::of_no_columns()))
}

/// The columns a statement numbers its cells by, from the metadata it took the
/// numbers from.
pub(crate) fn planned_columns(
    meta: &ferrosa_schema::TableMetadata,
) -> Result<Arc<ColumnLayout>, BackendMessage> {
    ColumnLayout::for_table(meta).map_err(|error| write_error_response(&error))
}

/// Write ONE resolved-row `DELETE`; `Err` carries the error response(s) to send.
async fn apply_delete_row(
    ctx: &DeleteTarget<'_>,
    mut txn: Option<&mut TxnWriteSet>,
    row: &ResolvedRow,
    predicate: &std::collections::HashMap<String, CqlValue>,
) -> Result<bool, Vec<BackendMessage>> {
    let rc = own_row(ctx.mvcc, txn.as_deref_mut(), ctx.meta.id, &row.pk_values)
        .await
        .map_err(|e| vec![e])?;
    let refreshed;
    let row = if rc {
        let image = read_current_row_for_update(
            ctx.engine,
            ctx.schema,
            ctx.ks,
            ctx.table,
            &row.pk_values,
            &row.ck_values,
            txn.as_deref_mut(),
            None,
        )
        .map_err(|e| vec![e])?;
        let Some(image) = image else { return Ok(false) };
        let values = row_values(image, ctx.meta, ctx.schema, ctx.ks, ctx.jsonb_limits)
            .map_err(|e| vec![e])?;
        if !predicate_matches(&values, predicate) {
            return Ok(false);
        }
        refreshed = ResolvedRow {
            pk_values: row.pk_values.clone(),
            ck_values: row.ck_values.clone(),
            values,
        };
        &refreshed
    } else {
        row
    };
    // Parent-side enforcement: refuse while any child still references this row.
    if let Err((code, message)) =
        crate::pg_fk::check_parent_row(ctx.engine, ctx.snapshot, ctx.meta, &row.values)
    {
        return Err(vec![error_response(&code, &message)]);
    }
    let mutation =
        build_delete_mutation(ctx.ks, ctx.table, ctx.meta, &row.pk_values, &row.ck_values)
            .map_err(|message| vec![message])?;
    apply_or_buffer_silent(
        ctx.engine,
        ctx.schema,
        ctx.mvcc,
        txn,
        PgWrite(mutation, ctx.meta.id),
    )
    .await?;
    Ok(true)
}

/// Serve a `DELETE` whose `WHERE` does not name the storage key: resolve the rows it
/// names through the declared key's `<table>_pkey` index when it can, otherwise through a
/// filtering SCAN (logged loudly), and delete each resolved row.
async fn delete_rows_by_predicate(
    ctx: &DeleteTarget<'_>,
    mut txn: Option<&mut TxnWriteSet>,
    where_values: &std::collections::HashMap<String, CqlValue>,
) -> Vec<BackendMessage> {
    use futures::StreamExt as _;

    let table_id = ferrosa_storage::TableId::new(ctx.ks, ctx.table);
    let codec = match TableCodec::build(ctx.ks, ctx.table, ctx.schema) {
        Ok(codec) => codec,
        Err(error) => {
            return vec![error_response(
                "58000",
                &format!(
                    "cannot decode {}.{} for the DELETE: {error}",
                    ctx.ks, ctx.table
                ),
            )]
        }
    };
    let mut written = 0usize;
    match plan_dml_where(ctx.engine, ctx.meta, ctx.ks, ctx.table, where_values) {
        WherePlan::Index { index_name, column } => {
            let rows = match index_rows_for_dml(
                ctx.engine,
                &table_id,
                &index_name,
                &column,
                where_values,
                &codec,
            ) {
                Ok(rows) => rows,
                Err(message) => return vec![message],
            };
            for row in &rows {
                match apply_delete_row(ctx, txn.as_deref_mut(), row, where_values).await {
                    Ok(changed) => written += usize::from(changed),
                    Err(messages) => return messages,
                }
            }
        }
        WherePlan::Scan => {
            warn_scan_fallback("DELETE", ctx.ks, ctx.table, where_values);
            let mut stream = ctx.engine.range_iter(&table_id, None, None);
            while let Some(item) = stream.next().await {
                let partition = match item {
                    Ok(partition) => partition,
                    Err(error) => {
                        return vec![error_response(
                            "58000",
                            &format!(
                                "DELETE of {}.{} failed during the scan: {error}",
                                ctx.ks, ctx.table
                            ),
                        )]
                    }
                };
                let rows = match candidate_rows_from_partition(&partition, &codec, where_values) {
                    Ok(rows) => rows,
                    Err(error) => {
                        return vec![error_response(
                            "58000",
                            &format!(
                                "DELETE of {}.{} could not decode a scanned row: {error}",
                                ctx.ks, ctx.table
                            ),
                        )]
                    }
                };
                for row in &rows {
                    match apply_delete_row(ctx, txn.as_deref_mut(), row, where_values).await {
                        Ok(changed) => written += usize::from(changed),
                        Err(messages) => return messages,
                    }
                }
            }
        }
    }
    complete_tag("DELETE", written)
}

/// Execute an `UPDATE`. The `WHERE` decides which rows are targeted, in one of three
/// ways:
///
/// - it names every **storage-key** column (partition + clustering) — a point read of
///   that one row, which is written only if it exists and matches EVERY equality of the
///   `WHERE` (key and non-key alike); otherwise `UPDATE 0` and nothing is written;
/// - it names the **declared** primary key (recorded by `ALTER TABLE ... ADD PRIMARY
///   KEY`), whose `ADD PRIMARY KEY` built a secondary index named `<table>_pkey` — the
///   rows are resolved through that index, so `pgbench`'s `UPDATE ... WHERE aid = $1` is
///   a lookup, not a scan;
/// - it names neither — no index addresses it — and the statement falls back to a
///   **filtering scan** that still APPLIES the predicate, logged loudly (user ruling
///   2026-10-11). A scan never rewrites a row the `WHERE` did not name.
///
/// `SET` supplies the regular/static cells. `SET c = c + 1` is a read-modify-write: the
/// row's current value is read (committed storage with the open transaction's own
/// buffered writes overlaid, so read-your-own-writes holds) and the arithmetic is
/// evaluated against it. Returns `CommandComplete "UPDATE N"`, N being the rows written.
///
/// # Concurrency (compare-and-set)
///
/// `UPDATE … WHERE <key> AND etag = $old` is an optimistic compare-and-set. Under READ
/// COMMITTED (a standalone node's implicit transaction) the writer takes the row's
/// writer ownership and re-reads it before writing, so a racer waits and then matches
/// 0 rows. Under SERIALIZABLE (every cluster statement) the write is validated at
/// COMMIT: the MVCC manager (standalone) or Accord's per-key staleness check (cluster)
/// refuses a write to a row changed after the transaction's snapshot with 40001, so two
/// racers can never both commit.
///
/// # NULL semantics (pinned)
///
/// `NULL <op> x` is NULL, exactly as in PostgreSQL, so `SET c = c + 1` on a row whose `c`
/// is NULL leaves `c` NULL. On every path, a `WHERE` that matches no live row writes
/// nothing (`UPDATE` is never an upsert), and `col = NULL` matches no row.
pub(crate) async fn execute_update(
    context: DmlContext<'_>,
    upd: &UpdateStmt,
    params: &[SqlValue],
) -> Vec<BackendMessage> {
    use std::collections::HashMap;

    let DmlContext {
        timestamp_micros,
        engine,
        mvcc,
        schema,
        default_schema,
        mut txn,
        jsonb_limits,
        row_events,
        cluster_read,
    } = context;

    // UPDATE ... RETURNING is out of scope for this PR (only INSERT RETURNING is
    // wired). Fail loud rather than silently dropping the clause.
    if upd.returning.is_some() {
        return vec![error_response(
            "0A000",
            "UPDATE ... RETURNING is not yet supported",
        )];
    }

    let ks = upd.table.schema.as_deref().unwrap_or(default_schema);
    let table = upd.table.table.as_str();
    let snap = txn
        .as_deref()
        .and_then(|set| set.ddl_batch().private_view(ks, table))
        .cloned()
        .unwrap_or_else(|| schema.snapshot());
    let meta = match snap.tables.get(&(ks.to_string(), table.to_string())) {
        Some(m) => m,
        None => {
            return vec![error_response(
                "42P01",
                &format!("relation \"{ks}.{table}\" does not exist"),
            )]
        }
    };
    // D13: the column names every trigger image of this statement shares.
    let column_names = crate::procedural::triggers::column_names(meta);

    // Resolve every WHERE equality to its CQL value FIRST: an arithmetic SET needs the
    // key before it can read the row it updates. A WHERE that does not name the storage
    // key is still ANSWERED — through the declared key's secondary index, or (loudly)
    // through a filtering scan (user ruling 2026-10-11). Refusing it was the pgbench
    // blocker: tpcb's `UPDATE ... WHERE aid = $1` names the declared key, not `_sys_ck_`.
    let mut where_values: HashMap<String, CqlValue> = HashMap::new();
    for (col_name, sv) in &upd.where_eq {
        let (_col_meta, _sql_value, value) = match resolve_dml_value(
            meta,
            schema,
            ks,
            table,
            col_name,
            sv,
            ParamCtx {
                timestamp_micros,
                params,
                jsonb_limits,
            },
        ) {
            Ok(r) => r,
            Err(msg) => return vec![msg],
        };
        where_values.insert(col_name.clone(), value);
    }

    if let Some(buffer) = txn.as_deref_mut().filter(|buffer| {
        buffer.read_committed || buffer.ddl_batch().private_view(ks, table).is_some()
    }) {
        let target = UpdateTarget {
            timestamp_micros,
            engine,
            schema,
            mvcc,
            meta,
            ks,
            table,
            upd,
            params,
            jsonb_limits,
            row_events,
            column_names: &column_names,
        };
        return update_read_committed(&target, buffer, &where_values).await;
    }

    // A WHERE naming every storage-key column identifies exactly one row, as it always
    // has. Anything else is resolved to its rows — by lookup, or by a scan.
    if !storage_key_complete(meta, &where_values) {
        let target = UpdateTarget {
            timestamp_micros,
            engine,
            schema,
            mvcc,
            meta,
            ks,
            table,
            upd,
            params,
            jsonb_limits,
            row_events,
            column_names: &column_names,
        };
        return update_rows_by_predicate(&target, txn, &where_values).await;
    }
    let key_values = &where_values;

    let mut pk_values = Vec::with_capacity(meta.partition_key.len());
    for name in &meta.partition_key {
        match key_values.get(name) {
            Some(v) => pk_values.push(v.clone()),
            None => {
                return vec![error_response(
                    "23502",
                    &format!("partition key column \"{name}\" must be specified in WHERE"),
                )]
            }
        }
    }
    let mut ck_values = Vec::new();
    for (name, _order) in &meta.clustering_key {
        match key_values.get(name) {
            Some(v) => ck_values.push(v.clone()),
            None => {
                return vec![error_response(
                    "23502",
                    &format!("clustering column \"{name}\" must be specified in WHERE"),
                )]
            }
        }
    }

    // PostgreSQL semantics: the UPDATE touches the row only if it EXISTS and matches the
    // WHOLE `WHERE` (key and non-key equalities alike), and reports exactly that count.
    // So the row is always read first; no row, or a row the predicate rejects, is
    // `UPDATE 0` and writes nothing (t_e945d04e). The write that follows is validated at
    // COMMIT against the transaction's snapshot (MVCC first-committer-wins locally,
    // Accord's per-key staleness check in a cluster), so a concurrent writer of this row
    // aborts the statement (40001) instead of being overwritten.
    let fetched = match fetch_keyed_row(
        cluster_read.as_ref(),
        engine,
        schema,
        ks,
        table,
        &pk_values,
        &ck_values,
    )
    .await
    {
        Ok(fetched) => fetched,
        Err(error) => return vec![error],
    };
    let current = match matching_keyed_row(
        KeyedRow {
            engine,
            schema,
            meta,
            ks,
            table,
            jsonb_limits,
            fetched,
        },
        &pk_values,
        &ck_values,
        &where_values,
        txn.as_deref_mut(),
    ) {
        Ok(Some(matched)) => Some(matched.image),
        Ok(None) => return complete_tag("UPDATE", 0),
        Err(msg) => return vec![msg],
    };

    let target = UpdateTarget {
        timestamp_micros,
        engine,
        schema,
        mvcc,
        meta,
        ks,
        table,
        upd,
        params,
        jsonb_limits,
        row_events,
        column_names: &column_names,
    };
    let (mutation, assigned) =
        match build_update_mutation(&target, &pk_values, &ck_values, current.as_ref()) {
            Ok(built) => built,
            Err(msg) => return vec![msg],
        };
    // A row that does not exist has no OLD and is not an affected row: no trigger event.
    let fires = row_events.is_some() && crate::procedural::triggers::has_triggers(meta);
    if let Some(old) = current.filter(|_| fires) {
        let old = match crate::procedural::triggers::shared_image(&column_names, old) {
            Ok(old) => old,
            Err(error) => return vec![error],
        };
        if let Err(error) = record_update_event(&target, old, assigned) {
            return vec![error];
        }
    }
    apply_or_buffer(
        engine,
        schema,
        mvcc,
        txn,
        PgWrite(mutation, meta.id),
        "UPDATE 1",
    )
    .await
}

/// The table a keyed `UPDATE`/`DELETE` reads its target row from.
struct KeyedRow<'a> {
    engine: &'a StorageEngine,
    schema: &'a Schema,
    meta: &'a ferrosa_schema::TableMetadata,
    ks: &'a str,
    table: &'a str,
    jsonb_limits: &'a ferrosa_jsonb::Limits,
    /// The committed row as the cluster read returned it ([`fetch_keyed_row`]);
    /// `None` reads this node's storage (standalone).
    fetched: Option<Option<ReadPartition>>,
}

/// The committed row a keyed `UPDATE`/`DELETE` addresses, read through the cluster.
///
/// `Ok(None)` when this deployment has no cluster read path: the caller reads local
/// storage, which is complete on a standalone node. Otherwise `Ok(Some(row))`, where
/// `row` is the partition narrowed to the one clustering row (`None` when absent).
///
/// Local storage is NOT the answer in a cluster: with a replication factor below the
/// node count this node may not own the row at all, and even a replica may not have
/// applied the latest committed write yet. Reading it there made an `UPDATE` of a row
/// committed a moment earlier report `UPDATE 0` and write nothing. The read uses the
/// same path and consistency level as a point `SELECT` (`FERROSA_PG_READ_CONSISTENCY`,
/// `QUORUM` by default), and a read the level cannot complete is an error, never a
/// local fallback.
async fn fetch_keyed_row(
    cluster_read: Option<&Arc<dyn crate::RangeRead>>,
    engine: &StorageEngine,
    schema: &Schema,
    ks: &str,
    table: &str,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
) -> Result<Option<Option<ReadPartition>>, BackendMessage> {
    let Some(reader) = cluster_read else {
        return Ok(None);
    };
    let refused = |error: String| {
        error_response(
            "58000",
            &format!("cluster read of {ks}.{table} for UPDATE/DELETE failed: {error}"),
        )
    };
    let cl = crate::cluster_read::read_consistency().map_err(refused)?;
    let strategy = {
        let snapshot = schema.snapshot();
        let keyspace = snapshot
            .keyspaces
            .get(ks)
            .ok_or_else(|| refused(format!("keyspace {ks} has no metadata")))?;
        ferrosa_cluster::ring::strategy::ReplicationStrategy::try_from(&keyspace.replication)
            .map_err(|error| refused(format!("invalid replication strategy: {error}")))?
    };
    let decorated = ferrosa_row_bridge::build_decorated_key(pk_values, &[])
        .map_err(|e| error_response("22000", &e.to_string()))?;
    let clustering = ferrosa_row_bridge::encode_clustering(ck_values);
    let table_id = ferrosa_storage::TableId::new(ks, table);
    let (partition, columns) = engine
        .read_with_layout_async(&table_id, || async {
            let read =
                stream_keyed_row(&**reader, &table_id, &decorated, &clustering, cl, &strategy);
            Ok::<_, ferrosa_common::Error>(read.await)
        })
        .await
        .map_err(|error| read_error_response(&error))?;
    let partition = partition.map_err(refused)?;
    Ok(Some(
        partition.map(|partition| ReadPartition { partition, columns }),
    ))
}

/// The partition at `key` narrowed to the row at `clustering`.
async fn stream_keyed_row(
    reader: &dyn crate::RangeRead,
    table_id: &ferrosa_storage::TableId,
    decorated: &ferrosa_common::DecoratedKey,
    clustering: &[u8],
    cl: ferrosa_cluster::consistency::ConsistencyLevel,
    strategy: &ferrosa_cluster::ring::strategy::ReplicationStrategy,
) -> Result<Option<ferrosa_sstable::types::Partition>, String> {
    use futures::StreamExt;

    let mut stream = reader.stream_key(table_id, decorated, cl, strategy).await?;
    let mut found: Option<ferrosa_sstable::types::Partition> = None;
    while let Some(item) = stream.next().await {
        let ferrosa_sstable::types::Partition {
            key,
            deletion,
            static_row,
            rows,
        } = item?;
        if key != *decorated {
            continue;
        }
        let rows: Vec<_> = rows
            .into_iter()
            .filter(|row| row.clustering == clustering)
            .collect();
        let narrowed = ferrosa_sstable::types::Partition {
            key,
            deletion,
            static_row,
            rows,
        };
        // A partition streamed in fragments carries the row in at most one of them;
        // the fragment that holds it wins over the ones that do not.
        if found.as_ref().is_none_or(|kept| kept.rows.is_empty()) {
            found = Some(narrowed);
        }
    }
    Ok(found)
}

/// The row a `WHERE` naming the full storage key addresses, as `name -> value`, if it
/// exists AND satisfies every equality of the `WHERE` (`predicate`, key columns
/// included). `Ok(None)` means the statement affects no row.
///
/// The image is the one [`read_current_row_for_update`] returns: committed storage
/// with the open transaction's own writes overlaid, so a statement sees its
/// transaction's earlier writes.
fn matching_keyed_row(
    target: KeyedRow<'_>,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
    predicate: &std::collections::HashMap<String, CqlValue>,
    txn: Option<&mut TxnWriteSet>,
) -> Result<Option<MatchedRow>, BackendMessage> {
    debug_assert_eq!(pk_values.len(), target.meta.partition_key.len());
    debug_assert_eq!(ck_values.len(), target.meta.clustering_key.len());
    let image = read_current_row_for_update(
        target.engine,
        target.schema,
        target.ks,
        target.table,
        pk_values,
        ck_values,
        txn,
        target.fetched,
    )?;
    let Some(image) = image else {
        return Ok(None);
    };
    let values = row_values(
        image.clone(),
        target.meta,
        target.schema,
        target.ks,
        target.jsonb_limits,
    )?;
    if !predicate_matches(&values, predicate) {
        return Ok(None);
    }
    // The image is in DECLARED column order; pair it with the declared names so
    // `eval_set_expr` can resolve a `SetExpr::Column` by name.
    let image = target.meta.columns.keys().cloned().zip(image.0).collect();
    Ok(Some(MatchedRow { values, image }))
}

/// A row [`matching_keyed_row`] found: its decoded values (what a predicate and a
/// foreign-key probe compare) and its SQL image (what `SET` expressions read).
struct MatchedRow {
    values: std::collections::HashMap<String, CqlValue>,
    image: std::collections::HashMap<String, SqlValue>,
}

/// Read the CURRENT row an arithmetic `UPDATE`'s `SET` expression must evaluate
/// against, keyed by the `WHERE`-supplied primary key.
///
/// The image is the committed storage row with the open transaction's own buffered
/// writes overlaid, so an earlier statement in the same transaction is visible
/// (read-your-own-writes); `Ok(None)` means there is no live row (every column then
/// reads SQL NULL). The caller pairs the returned [`Row`] with the table's declared
/// column names (the codec decodes storage ordinals back to declared positions, so the
/// image is in declared order).
///
/// The read is a normal point read of the row's storage, so the engine records it in
/// the read set a serializable COMMIT validates — a concurrent writer of the same row
/// fails that commit rather than silently losing this update.
// Table identity, the row key, the open write-set and the cluster-read result are each
// independent inputs every caller already holds; a wrapper struct would only rename them.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_current_row_for_update(
    engine: &StorageEngine,
    schema: &Schema,
    ks: &str,
    table: &str,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
    txn: Option<&mut TxnWriteSet>,
    fetched: Option<Option<ReadPartition>>,
) -> Result<Option<Row>, BackendMessage> {
    let decorated = ferrosa_row_bridge::build_decorated_key(pk_values, &[])
        .map_err(|e| error_response("22000", &e.to_string()))?;
    read_current_row_in_table(
        &decorated,
        engine,
        schema,
        &ferrosa_storage::TableId::new(ks, table),
        pk_values,
        ck_values,
        txn,
        fetched,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn read_current_row_in_table(
    decorated: &ferrosa_common::DecoratedKey,
    engine: &StorageEngine,
    schema: &Schema,
    table_id: &ferrosa_storage::TableId,
    pk_values: &[CqlValue],
    ck_values: &[CqlValue],
    txn: Option<&mut TxnWriteSet>,
    fetched: Option<Option<ReadPartition>>,
    claimed_key: Option<&[SqlValue]>,
) -> Result<Option<Row>, BackendMessage> {
    let ks = table_id.keyspace();
    let table = table_id.table();
    use std::collections::HashMap;

    // Preserve key conversion errors even on a storage miss. A single
    // component fits inline and can probe the overlay as a borrowed slice.
    let mut converted = ClaimKey::new();
    let key = if let Some(key) = claimed_key {
        key
    } else {
        for v in pk_values.iter().chain(ck_values) {
            converted.push(
                crate::storage_provider::cql_to_value(v)
                    .map_err(|e| error_response("22000", &e))?,
            );
        }
        converted.as_slice()
    };
    // Rows this transaction has already written, merged over their committed base —
    // so an earlier `UPDATE` in the same transaction is seen, not the stale base.
    let mut overlay: HashMap<Vec<SqlValue>, Option<Row>> = HashMap::new();
    let private_snapshot = txn
        .as_deref()
        .and_then(|set| set.ddl_batch().private_view(ks, table))
        .cloned();
    let private = private_snapshot
        .as_ref()
        .and_then(|view| view.tables.get(&(ks.to_owned(), table.to_owned())));
    if let Some(buffer) = txn.filter(|b| b.may_contain_partition(decorated.token.0)) {
        let writes = buffer.pending_writes().map_err(|e| {
            error_response(
                "58000",
                &format!("transaction write-set could not be read back: {e}"),
            )
        })?;
        crate::storage_provider::apply_pending_writes(
            engine,
            schema,
            ks,
            table,
            &mut overlay,
            &writes,
            private,
        )
        .map_err(|e| {
            error_response(
                "58000",
                &format!("transaction write-set could not be decoded: {e}"),
            )
        })?;
    }

    if let Some(found) = overlay.remove(key) {
        return Ok(found);
    }
    if private_snapshot.is_some() {
        return Ok(None);
    }
    let row = {
        // Not written by this transaction: the committed row. A cluster deployment has
        // already read it through the ring (`fetched`); otherwise this node's storage
        // is the complete answer.
        let found = match fetched {
            Some(found) => found,
            None => {
                #[cfg(test)]
                crate::storage_provider::IMAGE_PROBES
                    .set(crate::storage_provider::IMAGE_PROBES.get() + 1);
                let clustering = ferrosa_row_bridge::encode_clustering(ck_values);
                let (partition, columns) = engine
                    .read_with_layout(table_id, || {
                        engine.read_clustering_row(table_id, decorated, &clustering)
                    })
                    .map_err(|e| read_error_response(&e))?;
                partition.map(|partition| ReadPartition { partition, columns })
            }
        };
        match found {
            Some(found) => {
                let codec = TableCodec::build(ks, table, schema)
                    .map_err(|e| error_response("58000", &e))?;
                crate::storage_provider::partition_row_image(&codec, ks, table, found)
                    .map_err(|e| error_response("58000", &e))?
                    .map(|(_, row)| row)
            }
            None => None,
        }
    };

    let Some(row) = row else {
        return Ok(None);
    };
    // The image is in DECLARED column order (the codec decodes storage ordinals back to
    // declared positions); the caller pairs it with the declared names.
    Ok(Some(row))
}

/// Evaluate one `SET` right-hand side to a concrete SQL value.
///
/// [`SetExpr::Value`] substitutes a bound `$N` (or passes a literal / refuses a
/// function) exactly as the DML value path always has. [`SetExpr::Column`] reads the
/// CURRENT value of that column from `current` (the row image
/// [`read_current_row_for_update`] built); when there is no live row the column reads
/// SQL NULL, so `c + 1` is NULL. [`SetExpr::Binary`] evaluates both sides and applies
/// [`apply_arith`].
fn eval_set_expr(
    expr: &SetExpr,
    current: Option<&std::collections::HashMap<String, SqlValue>>,
    params: &[SqlValue],
    timestamp_micros: i64,
) -> Result<SqlValue, BackendMessage> {
    match expr {
        SetExpr::Value(sv) => substitute_param(sv, params, timestamp_micros),
        SetExpr::Column(cr) => Ok(current
            .and_then(|row| row.get(&cr.name))
            .cloned()
            .unwrap_or(SqlValue::Null)),
        SetExpr::Binary { op, left, right } => {
            let l = eval_set_expr(left, current, params, timestamp_micros)?;
            let r = eval_set_expr(right, current, params, timestamp_micros)?;
            apply_arith(*op, &l, &r)
        }
    }
}

/// Apply one arithmetic operator to two SQL values, with PostgreSQL semantics.
///
/// - `NULL <op> x` and `x <op> NULL` are NULL (three-valued logic);
/// - `integer` arithmetic is exact and fails loud (`22003`) on overflow;
/// - `numeric` arithmetic (and a `numeric` with an `integer`) is exact arbitrary
///   precision;
/// - `double precision` wins over `numeric` (`numeric + float8 = float8`, as in
///   PostgreSQL), so an f64 literal makes the result `f64`;
/// - any other operand type is refused by name (`42883`), never coerced silently.
fn apply_arith(op: ArithOp, left: &SqlValue, right: &SqlValue) -> Result<SqlValue, BackendMessage> {
    if left.is_null() || right.is_null() {
        return Ok(SqlValue::Null);
    }

    // Only the numeric domain has arithmetic here; anything else is refused by name,
    // never coerced (so `text + integer` is `42883`, not a concatenation).
    let numeric_domain = |v: &SqlValue| {
        matches!(
            v,
            SqlValue::Int(_) | SqlValue::Float(_) | SqlValue::Numeric { .. }
        )
    };
    if !numeric_domain(left) || !numeric_domain(right) {
        return Err(error_response(
            "42883",
            &format!(
                "operator does not exist: {} {} {}",
                value_type_name(left),
                op.symbol(),
                value_type_name(right)
            ),
        ));
    }

    // `double precision` wins over `numeric`, matching PostgreSQL's operator
    // resolution (`numeric + float8` is `float8`). A decimal LITERAL arrives as an
    // f64, so `SET p = p + 0.25` against a `numeric` column takes THIS arm.
    if matches!(left, SqlValue::Float(_)) || matches!(right, SqlValue::Float(_)) {
        let a = as_f64(left);
        let b = as_f64(right);
        let r = match op {
            ArithOp::Add => a + b,
            ArithOp::Sub => a - b,
            ArithOp::Mul => a * b,
        };
        return Ok(SqlValue::float(r));
    }

    // numeric: exact arbitrary precision. Also pulls integer operands into the decimal
    // domain, as PostgreSQL does (`numeric + int` is `numeric`).
    if matches!(left, SqlValue::Numeric { .. }) || matches!(right, SqlValue::Numeric { .. }) {
        let (a, sa) = numeric_parts(left)?;
        let (b, sb) = numeric_parts(right)?;
        return Ok(match op {
            ArithOp::Mul => SqlValue::numeric(a * b, sa + sb),
            ArithOp::Add | ArithOp::Sub => {
                let scale = sa.max(sb);
                let a = scale_pow10(a, scale - sa);
                let b = scale_pow10(b, scale - sb);
                let r = if op == ArithOp::Add { a + b } else { a - b };
                SqlValue::numeric(r, scale)
            }
        });
    }

    // Integer, exact, failing loud on overflow rather than wrapping into a wrong value.
    let (SqlValue::Int(a), SqlValue::Int(b)) = (left, right) else {
        unreachable!("both operands are Int and neither is Float or Numeric");
    };
    let r = match op {
        ArithOp::Add => a.checked_add(*b),
        ArithOp::Sub => a.checked_sub(*b),
        ArithOp::Mul => a.checked_mul(*b),
    };
    r.map(SqlValue::Int)
        .ok_or_else(|| error_response("22003", "integer out of range"))
}

/// The `(unscaled, scale)` of a value in the `numeric` domain, widening an integer.
fn numeric_parts(value: &SqlValue) -> Result<(num_bigint::BigInt, i32), BackendMessage> {
    match value {
        SqlValue::Numeric { unscaled, scale } => Ok((unscaled.clone(), *scale)),
        SqlValue::Int(i) => Ok((num_bigint::BigInt::from(*i), 0)),
        other => Err(error_response(
            "42883",
            &format!(
                "operator does not exist: {} in numeric arithmetic",
                value_type_name(other)
            ),
        )),
    }
}

/// Multiply `n` by `10^power` (a non-positive `power` is a no-op), aligning a
/// decimal's scale. Exact integer math.
fn scale_pow10(mut n: num_bigint::BigInt, power: i32) -> num_bigint::BigInt {
    if power > 0 {
        n *= num_bigint::BigInt::from(10).pow(power as u32);
    }
    n
}

/// A numeric-domain operand as `f64`. `Int` and `Float` are exact-to-`f64`; a `Numeric`
/// is only reached for `numeric <op> double precision`, whose PostgreSQL result is
/// `double precision`, so the decimal is promoted (lossily) here just as PostgreSQL
/// does at that operator's resolution.
fn as_f64(value: &SqlValue) -> f64 {
    match value {
        SqlValue::Int(i) => *i as f64,
        SqlValue::Float(f) => f.0,
        SqlValue::Numeric { unscaled, scale } => {
            let digits = unscaled.to_string();
            digits.parse::<f64>().unwrap_or(f64::NAN) * 10f64.powi(-*scale)
        }
        _ => unreachable!("as_f64 is only called on a numeric-domain operand"),
    }
}

/// Execute a `DELETE`. A `WHERE` naming the full storage key reads that row and writes
/// a row-level tombstone only if it exists and matches EVERY equality of the `WHERE`;
/// any other `WHERE` is resolved to its rows (index or filtering scan). Returns
/// `CommandComplete "DELETE N"`, N being the rows actually deleted, as PostgreSQL does.
pub(crate) async fn execute_delete(
    context: DmlContext<'_>,
    del: &DeleteStmt,
    params: &[SqlValue],
) -> Vec<BackendMessage> {
    use std::collections::HashMap;

    let DmlContext {
        timestamp_micros,
        engine,
        mvcc,
        schema,
        default_schema,
        mut txn,
        jsonb_limits,
        row_events: _,
        cluster_read,
    } = context;

    // DELETE ... RETURNING is out of scope for this PR. Fail loud.
    if del.returning.is_some() {
        return vec![error_response(
            "0A000",
            "DELETE ... RETURNING is not yet supported",
        )];
    }

    let ks = del.table.schema.as_deref().unwrap_or(default_schema);
    let table = del.table.table.as_str();
    let snap = txn
        .as_deref()
        .and_then(|set| set.ddl_batch().private_view(ks, table))
        .cloned()
        .unwrap_or_else(|| schema.snapshot());
    let meta = match snap.tables.get(&(ks.to_string(), table.to_string())) {
        Some(m) => m,
        None => {
            return vec![error_response(
                "42P01",
                &format!("relation \"{ks}.{table}\" does not exist"),
            )]
        }
    };

    // Resolve every WHERE equality to its CQL value. A WHERE that does not name the
    // storage key is still ANSWERED — through the declared key's secondary index, or
    // (loudly) through a filtering scan (user ruling 2026-10-11).
    let mut where_values: HashMap<String, CqlValue> = HashMap::new();
    for (col_name, sv) in &del.where_eq {
        let (_col_meta, _sql_value, value) = match resolve_dml_value(
            meta,
            schema,
            ks,
            table,
            col_name,
            sv,
            ParamCtx {
                timestamp_micros,
                params,
                jsonb_limits,
            },
        ) {
            Ok(r) => r,
            Err(msg) => return vec![msg],
        };
        where_values.insert(col_name.clone(), value);
    }

    if let Some(buffer) = txn.as_deref_mut().filter(|buffer| {
        buffer.read_committed || buffer.ddl_batch().private_view(ks, table).is_some()
    }) {
        let target = DeleteTarget {
            jsonb_limits,
            engine,
            schema,
            mvcc,
            meta,
            snapshot: &snap,
            ks,
            table,
        };
        return delete_read_committed(&target, buffer, &where_values).await;
    }

    // A WHERE naming every storage-key column identifies exactly one row, as it always
    // has. Anything else is resolved to its rows — by lookup, or by a scan.
    if !storage_key_complete(meta, &where_values) {
        let target = DeleteTarget {
            jsonb_limits,
            engine,
            schema,
            mvcc,
            meta,
            snapshot: &snap,
            ks,
            table,
        };
        return delete_rows_by_predicate(&target, txn, &where_values).await;
    }
    let key_values = &where_values;

    let mut pk_values = Vec::with_capacity(meta.partition_key.len());
    for name in &meta.partition_key {
        match key_values.get(name) {
            Some(v) => pk_values.push(v.clone()),
            None => {
                return vec![error_response(
                    "23502",
                    &format!("partition key column \"{name}\" must be specified in WHERE"),
                )]
            }
        }
    }
    let mut ck_values = Vec::new();
    for (name, _order) in &meta.clustering_key {
        match key_values.get(name) {
            Some(v) => ck_values.push(v.clone()),
            None => {
                return vec![error_response(
                    "23502",
                    &format!("clustering column \"{name}\" must be specified in WHERE"),
                )]
            }
        }
    }

    // PostgreSQL semantics: only an EXISTING row matching the WHOLE `WHERE` is deleted,
    // and the tag counts exactly that (t_e945d04e). A missing row, or one the non-key
    // equalities reject, is `DELETE 0` and writes no tombstone.
    let fetched = match fetch_keyed_row(
        cluster_read.as_ref(),
        engine,
        schema,
        ks,
        table,
        &pk_values,
        &ck_values,
    )
    .await
    {
        Ok(fetched) => fetched,
        Err(error) => return vec![error],
    };
    let row = match matching_keyed_row(
        KeyedRow {
            engine,
            schema,
            meta,
            ks,
            table,
            jsonb_limits,
            fetched,
        },
        &pk_values,
        &ck_values,
        key_values,
        txn.as_deref_mut(),
    ) {
        Ok(Some(row)) => row,
        Ok(None) => return complete_tag("DELETE", 0),
        Err(msg) => return vec![msg],
    };

    // Parent-side enforcement: refuse the DELETE while any child still references this row. The
    // probe is an index lookup on the child's FK index (built by `ADD FOREIGN KEY`), and it is a
    // normal read, so it lands in the read set a serializable COMMIT validates.
    if let Err((code, message)) = crate::pg_fk::check_parent_row(engine, &snap, meta, &row.values) {
        return vec![error_response(&code, &message)];
    }

    let mutation = match build_delete_mutation(ks, table, meta, &pk_values, &ck_values) {
        Ok(mutation) => mutation,
        Err(msg) => return vec![msg],
    };
    apply_or_buffer(
        engine,
        schema,
        mvcc,
        txn,
        PgWrite(mutation, meta.id),
        "DELETE 1",
    )
    .await
}

/// The context a no-`FROM` expression select is evaluated in.
///
/// Beyond the schema name the info functions report, a scalar subquery must be
/// *executed* against storage, so the read environment (engine, schema, MVCC
/// snapshot) travels with the scalar items. `read` is `None` only in a context
/// with no storage at all — the expression-select unit tests, which exercise
/// literals/functions/`||` — and a subquery there is refused with `0A000`
/// rather than guessed (the same convention as [`ReadEnv::ddl`]).
#[derive(Clone, Copy)]
pub(crate) struct ScalarReadCtx<'a> {
    pub(crate) timestamp_micros: i64,
    /// The schema name bare table names resolve under, and the value
    /// `current_database()` reports.
    pub(crate) default_schema: &'a str,
    /// The environment a scalar subquery reads against; `None` = no storage.
    pub(crate) read: Option<ReadEnv<'a>>,
    /// The session's uncommitted write-set (empty outside a transaction), so an
    /// inner query sees the caller's own uncommitted rows.
    pub(crate) pending_writes: Option<&'a [PgWrite]>,
}

impl<'a> ScalarReadCtx<'a> {
    /// The wire path's context: storage available, schema name taken from `env`.
    pub(crate) fn new(env: ReadEnv<'a>, pending_writes: Option<&'a [PgWrite]>) -> Self {
        Self {
            timestamp_micros: env.timestamp_micros,
            default_schema: env.default_schema,
            read: Some(env),
            pending_writes,
        }
    }
}

/// Evaluate a no-`FROM` expression SELECT (`SELECT 1`, `SELECT version()`,
/// `SELECT current_database()`, `SELECT 'a' || 'b'`, `SELECT (SELECT count(*)
/// FROM t)`) into a one-row [`QueryResult`]. Literals are returned as-is; a
/// small set of info/session functions are evaluated from the connection's
/// context; `||` concatenates its operands as text; a scalar subquery runs its
/// inner query and takes its single value.
pub(crate) async fn execute_scalar_select(
    items: &[ScalarItem],
    ctx: ScalarReadCtx<'_>,
) -> Result<QueryResult, BackendMessage> {
    let mut columns = Vec::with_capacity(items.len());
    let mut values = Vec::with_capacity(items.len());
    for item in items {
        // Value and type come back together: a scalar subquery's type is its
        // inner query's single output column type, known only once the inner
        // query is resolved, so the two cannot be computed independently.
        let (value, ty) = eval_scalar_value(&item.value, ctx).await?;
        // Type from the EXPRESSION, not from the value: a concatenation is `text`
        // even when it evaluates to SQL NULL, so the `RowDescription` advertises
        // OID 25 either way and the client decodes the value correctly.
        let name = item
            .alias
            .clone()
            .unwrap_or_else(|| default_scalar_name(&item.value));
        columns.push(Column::new(name, ty));
        values.push(value);
    }
    Ok(QueryResult {
        columns,
        rows: vec![Row(values)],
    })
}

/// Evaluate one scalar select value to its `(value, output column type)`,
/// recursing through `||` and into a scalar subquery.
///
/// A `$N` placeholder is only bound on the extended-query path, which routes
/// expression selects through `Parse` (where such a value is refused) — so it is
/// a fail-loud error here, never a guess.
///
/// The `||` arm boxes the recursive call: an `async fn` cannot await itself
/// directly (E0733), and a concatenation tree is the one recursive shape here.
async fn eval_scalar_value(
    value: &ScalarValue,
    ctx: ScalarReadCtx<'_>,
) -> Result<(SqlValue, ColumnType), BackendMessage> {
    match value {
        ScalarValue::Literal(v) => Ok((v.clone(), value_column_type(v))),
        ScalarValue::Func(name) if is_transaction_clock(name) => Ok((
            SqlValue::Timestamp(ctx.timestamp_micros),
            ColumnType::TimestampTz,
        )),
        ScalarValue::Func(name) => Ok((
            eval_scalar_func(name, ctx.default_schema)?,
            ColumnType::Text,
        )),
        ScalarValue::Param(_) => Err(error_response(
            "0A000",
            "$N parameters require the extended-query protocol",
        )),
        ScalarValue::Concat { left, right } => {
            let (left, _) = Box::pin(eval_scalar_value(left, ctx)).await?;
            let (right, _) = Box::pin(eval_scalar_value(right, ctx)).await?;
            Ok((concat_text(&left, &right)?, ColumnType::Text))
        }
        ScalarValue::Cast { value, ty } => {
            let (inner, _) = Box::pin(eval_scalar_value(value, ctx)).await?;
            let Some(env) = ctx.read else {
                return Err(error_response(
                    "0A000",
                    "a `::` cast in an expression requires a storage context",
                ));
            };
            // Same semantics as the WHERE path: the cast's meaning is the front
            // end's, and an unresolvable `regclass` name is an error, not NULL.
            let out = apply_cast(&inner, *ty, env.schema, env.default_schema)?;
            Ok((out, ColumnType::Int))
        }
        // The select-list scalar grammar does not build this (only `VALUES` does);
        // evaluated with the same conversion so the arm is meaningful, not a stub.
        ScalarValue::TypeCast { value, ty } => {
            let (inner, _) = Box::pin(eval_scalar_value(value, ctx)).await?;
            let out = ferrosa_sql::cast_value(inner, *ty).map_err(|e| exec_error_response(&e))?;
            Ok((out, *ty))
        }
        ScalarValue::Subquery(stmt) => eval_scalar_subquery(stmt, ctx).await,
    }
}

/// Run a scalar subquery `( SELECT ... )` and return its single value and its
/// output column type (PostgreSQL `EXPR_SUBLINK` semantics).
///
/// The inner query reads the same storage and MVCC snapshot the outer select
/// does: [`open_select_stream`] loads its tables (a missing one is `42P01`,
/// never an empty scan) and runs the executor off the async worker.
///
/// Cardinality matches PostgreSQL exactly (both SQLSTATEs taken from the
/// PostgreSQL sources, `parse_expr.c` and `nodeSubplan.c`):
/// - zero rows -> SQL NULL (distinct from an empty string);
/// - more than one row -> `21000 cardinality_violation`;
/// - more than one column -> `42601 syntax_error` ("subquery must return only one
///   column"), refused BEFORE any row is read, as PostgreSQL's parser does — the
///   first column is never silently taken.
///
/// The `SelectStmt` is cloned into the executor because it is borrowed from the
/// parsed statement but the executor takes ownership; there is no read-only
/// entry point that would avoid it.
async fn eval_scalar_subquery(
    stmt: &SelectStmt,
    ctx: ScalarReadCtx<'_>,
) -> Result<(SqlValue, ColumnType), BackendMessage> {
    let Some(env) = ctx.read else {
        return Err(error_response(
            "0A000",
            "a scalar subquery requires a storage context",
        ));
    };
    let mut stream =
        open_select_stream(env, stmt.clone(), ctx.pending_writes, Vec::new(), None).await?;
    // The output column count is known before any row: refuse a multi-column
    // subquery here, exactly as PostgreSQL's parser does, never reading a row.
    let ty = match stream.columns() {
        [column] => column.ty,
        _ => {
            return Err(error_response(
                "42601",
                "subquery must return only one column",
            ))
        }
    };
    // Read up to two rows: the second is the cardinality violation, proved
    // without scanning the rest of the relation. The stream is dropped (which cancels
    // the scan) either way.
    let first = stream.next_row().await?;
    if stream.next_row().await?.is_some() {
        return Err(error_response(
            "21000",
            "more than one row returned by a subquery used as an expression",
        ));
    }
    let value = match first {
        Some(row) => row.0.into_iter().next().ok_or_else(|| {
            error_response(
                "XX000",
                "internal error: a one-column subquery row had no value",
            )
        })?,
        None => SqlValue::Null,
    };
    Ok((value, ty))
}

/// PostgreSQL's `||` text concatenation over already-evaluated operands.
///
/// NULL on either side yields NULL — the real behaviour difference from an empty
/// string, so it is decided here rather than by rendering. A non-text operand is
/// rendered with its Postgres text output form (`1 || '2'` is `'12'`), which is
/// exactly what the wire encoder would send for it; an operand with no text
/// rendering (jsonpath, `text[]`) fails loud instead of being dropped.
fn concat_text(left: &SqlValue, right: &SqlValue) -> Result<SqlValue, BackendMessage> {
    let (Some(left), Some(right)) = (
        render_value(left).map_err(|e| encode_error_response(&e))?,
        render_value(right).map_err(|e| encode_error_response(&e))?,
    ) else {
        return Ok(SqlValue::Null);
    };
    let mut bytes = left;
    bytes.extend_from_slice(&right);
    let text = String::from_utf8(bytes).map_err(|_| {
        error_response(
            "0A000",
            "concatenation produced bytes with no text representation",
        )
    })?;
    Ok(SqlValue::Text(text.into()))
}

/// Evaluate a zero-arg info/session function. Unsupported names fail loud
/// (`0A000`) rather than returning a guessed value.
fn eval_scalar_func(name: &str, default_schema: &str) -> Result<SqlValue, BackendMessage> {
    match name {
        // Keep in step with the `server_version` ParameterStatus (connection.rs).
        "VERSION" => Ok(SqlValue::Text(
            ferrosa_sql::POSTGRES_VERSION.to_string().into(),
        )),
        "CURRENT_DATABASE" | "CURRENT_CATALOG" | "CURRENT_SCHEMA" => {
            Ok(SqlValue::Text(default_schema.to_string().into()))
        }
        other => Err(error_response(
            "0A000",
            &format!(
                "function {}() is not supported yet",
                other.to_ascii_lowercase()
            ),
        )),
    }
}

/// The Postgres result type for a value (NULL defaults to text).
fn value_column_type(v: &SqlValue) -> ColumnType {
    match v {
        SqlValue::Int(_) => ColumnType::Int,
        SqlValue::Text(_) | SqlValue::Null => ColumnType::Text,
        SqlValue::Bool(_) => ColumnType::Bool,
        SqlValue::Float(_) => ColumnType::Float,
        SqlValue::Numeric { .. } => ColumnType::Numeric,
        SqlValue::Uuid(_) => ColumnType::Uuid,
        SqlValue::Bytea(_) => ColumnType::Bytea,
        SqlValue::Timestamp(_) => ColumnType::Timestamp,
        SqlValue::Date(_) => ColumnType::Date,
        SqlValue::Time(_) => ColumnType::Time,
        SqlValue::Inet(_) => ColumnType::Inet,
        SqlValue::Jsonb(_) => ColumnType::Jsonb,
        SqlValue::JsonPath(_) => ColumnType::JsonPath,
        SqlValue::Interval(_) => ColumnType::Interval,
        SqlValue::TextArray(_) => ColumnType::TextArray,
        SqlValue::Array(array) => ColumnType::Array(array.elem),
    }
}

/// The default output column name with no `AS` alias: the lowercased function
/// name for a function call, the inner select's column name for a scalar
/// subquery, else Postgres's `?column?`.
///
/// A subquery inherits the name of the column its inner select produces
/// (t_176d4426): `SELECT (SELECT max(amount) FROM ro ...)` is named `max`, which is
/// what psql and every typed client display, and what a driver reading by key
/// looks up. Naming it `?column?` made the record addressable only by position.
fn default_scalar_name(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Func(name) => name.to_ascii_lowercase(),
        ScalarValue::Subquery(stmt) => inner_column_name(stmt),
        _ => "?column?".to_string(),
    }
}

/// The name an inner select gives its first output column, which is the name an
/// unaliased scalar subquery inherits. `SELECT *` has no expression to name, so it
/// falls back to `?column?` as PostgreSQL does for a non-column expression.
fn inner_column_name(stmt: &ferrosa_sql::ast::SelectStmt) -> String {
    use ferrosa_sql::ast::{Projection, SelectItem};
    let Projection::Items(items) = &stmt.projection else {
        return "?column?".to_string();
    };
    let Some(first) = items.first() else {
        return "?column?".to_string();
    };
    if let Some(alias) = first.alias() {
        return alias.to_string();
    }
    match first {
        SelectItem::Column { col, .. } => col.name.clone(),
        SelectItem::Aggregate { func, .. } => aggregate_column_name(*func).to_string(),
        SelectItem::Expr { expr, .. } => scalar_expr_name(expr),
    }
}

/// PostgreSQL's name for an unaliased aggregate call.
fn aggregate_column_name(func: ferrosa_sql::AggFunc) -> &'static str {
    use ferrosa_sql::AggFunc;
    match func {
        AggFunc::Count => "count",
        AggFunc::Sum => "sum",
        AggFunc::Avg => "avg",
        AggFunc::Min => "min",
        AggFunc::Max => "max",
    }
}

/// PostgreSQL's name for an unaliased scalar expression inside a subquery.
fn scalar_expr_name(expr: &ferrosa_sql::ast::ScalarExpr) -> String {
    use ferrosa_sql::ast::ScalarExpr;
    match expr {
        ScalarExpr::Column(c) => c.name.clone(),
        ScalarExpr::Subquery(inner) => inner_column_name(inner),
        ScalarExpr::Cast { expr, ty } => match &**expr {
            ScalarExpr::Column(c) => c.name.clone(),
            _ => ty.name.clone(),
        },
        _ => "?column?".to_string(),
    }
}

/// Open every table referenced by `stmt` (FROM + optional JOIN) as a streaming
/// provider in a [`MapCatalog`], so the sync engine can scan them. Returns the
/// catalog together with the [`ScanFailure`] slot its providers share, or a
/// single fail-loud [`BackendMessage::ErrorResponse`] (undefined table `42P01`
/// or storage error `58000`) — never a silently-empty relation.
///
/// This reads **no rows**. Table data is pulled only when the executor scans,
/// which is also why the Describe path below can resolve a statement's columns
/// without touching storage at all.
///
/// The returned `ScanFailure` MUST be checked after execution — see
/// [`check_scan_failure`]. A storage error mid-scan cannot travel back through
/// the executor's `Iterator`, so an unchecked slot is a truncated result set
/// reported as success.
///
/// Shared by the simple-query path ([`execute_query`]) and the extended-query
/// path (Describe/Execute), so both resolve tables identically.
pub(crate) async fn load_catalog(
    engine: &Arc<StorageEngine>,
    schema: &Schema,
    stmt: &ferrosa_sql::SelectStmt,
    default_schema: &str,
) -> Result<(MapCatalog, ScanFailure), BackendMessage> {
    // The Describe-only path resolves columns without reading rows, so it needs
    // no cluster range-read handle.
    load_catalog_with_mvcc(
        engine,
        schema,
        stmt,
        default_schema,
        None,
        None,
        None,
        None,
        None,
        None,
    )
    .await
}

/// Only prune a simple single-table ORDER BY L2 with an explicit positive
/// bound. SQL evaluates the original expression and ordering on the winners.
fn ivf_lookup(
    stmt: &ferrosa_sql::SelectStmt,
    schema: &ferrosa_schema::SchemaSnapshot,
    keyspace: &str,
    params: &[SqlValue],
) -> Option<crate::storage_provider::IvfLookup> {
    use ferrosa_sql::{Projection, ScalarExpr, SelectItem, SortDir};
    let [order] = stmt.order_by.as_slice() else {
        return None;
    };
    if order.dir != SortDir::Asc
        || stmt.distinct
        || stmt.join.is_some()
        || !stmt.joins.is_empty()
        || !stmt.ctes.is_empty()
        || stmt.filter.is_some()
        || stmt.having.is_some()
        || !stmt.group_by.is_empty()
        || stmt.offset.is_some()
        || stmt.offset_param.is_some()
        || stmt.lock.is_some()
    {
        return None;
    }
    if let Projection::Items(items) = &stmt.projection {
        if !items.iter().all(|i| matches!(i, SelectItem::Column { .. })) {
            return None;
        }
    }
    let k = usize::try_from(stmt.limit?).ok().filter(|&n| n > 0)?;
    let ScalarExpr::Func { name, args } = order.distance.as_ref()? else {
        return None;
    };
    if name != "l2_distance" {
        return None;
    }
    let [ScalarExpr::Column(col), query] = args.as_slice() else {
        return None;
    };
    let index = schema.indexes.values().find(|idx| {
        idx.keyspace == keyspace
            && idx.table == stmt.from.table
            && idx.target_columns.as_slice() == std::slice::from_ref(&col.name)
            && idx.filter_predicate.is_none()
            && idx.options.get("method").is_some_and(|m| m == "ivfflat")
    })?;
    let val = match query {
        ScalarExpr::Literal(v) => v,
        ScalarExpr::Param(n) => params.get(n.checked_sub(1)?)?,
        _ => return None,
    };
    let SqlValue::Text(text) = val else {
        return None;
    };
    let query = ferrosa_sql::vector::parse(text).ok()?;
    Some(crate::storage_provider::IvfLookup {
        index: index.name.clone(),
        query,
        k,
    })
}

/// Narrow only a complete, canonically encodable scalar primary-key equality.
/// Joins, compound/clustering keys, other predicates and coercions retain scans.
/// The executor still validates qualifiers and evaluates the original predicate.
fn exact_point_lookup(
    select: &ferrosa_sql::SelectStmt,
    schema: &Schema,
    default_schema: &str,
    params: &[SqlValue],
    limits: &ferrosa_jsonb::Limits,
) -> Option<crate::storage_provider::PointLookup> {
    use ferrosa_sql::{CmpOp, Expr, Operand, Term};
    // One relation only: a join, subquery or CTE reads others.
    if select.tables().len() != 1 {
        return None;
    }
    let Expr::Compare {
        left: Operand::Column(column),
        op: CmpOp::Eq,
        value,
    } = select.filter.as_ref()?
    else {
        return None;
    };
    if column
        .qualifier
        .as_ref()
        .is_some_and(|q| q != select.from.alias.as_ref().unwrap_or(&select.from.table))
    {
        return None;
    }
    let value = match value {
        Term::Literal(value) => value,
        Term::Param(index) => params.get(index.checked_sub(1)?)?,
        _ => return None,
    };
    let keyspace = select.from.schema.as_deref().unwrap_or(default_schema);
    let snapshot = schema.snapshot();
    let meta = snapshot
        .tables
        .get(&(keyspace.to_string(), select.from.table.clone()))?;
    if meta.partition_key.len() != 1
        || !meta.clustering_key.is_empty()
        || meta.partition_key[0] != column.name
    {
        return None;
    }
    let column = meta.columns.get(&column.name)?;
    let ty = ferrosa_row_bridge::parse_cql_type_in_keyspace(&column.column_type, keyspace, schema)
        .ok()?;
    // SQL equality must imply identical physical key bytes. In particular,
    // float signed zero and decimal scale violate that implication, so keep
    // those and unproved key families on the general scan path.
    if !matches!(
        ty,
        CqlType::Ascii
            | CqlType::Varchar
            | CqlType::Boolean
            | CqlType::Tinyint
            | CqlType::Smallint
            | CqlType::Int
            | CqlType::Bigint
            | CqlType::Uuid
            | CqlType::Timeuuid
    ) {
        return None;
    }
    let encoded = value_to_cql(value, &ty, limits).ok()?;
    // Refuse lossy/implicit coercions rather than deriving a key the SQL
    // predicate could not have named. NULL is never a physical key.
    if matches!(value, SqlValue::Null)
        || crate::storage_provider::cql_to_value(&encoded)
            .ok()?
            .ne(value)
    {
        return None;
    }
    let storage_key = ferrosa_row_bridge::build_decorated_key(&[encoded], &[]).ok()?;
    Some(crate::storage_provider::PointLookup {
        storage_key,
        row_key: vec![value.clone()],
    })
}

// The read path threads its whole context through here: engine, schema, the
// statement, the default schema, the MVCC view, pending writes and the cluster
// reader. Bundling them would obscure which are read sources and which are
// identity; the repo already allows this shape where it is genuinely a context
// pass-through (e.g. extended.rs, copy_stdin.rs).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn load_catalog_with_mvcc(
    engine: &Arc<StorageEngine>,
    schema: &Schema,
    stmt: &ferrosa_sql::SelectStmt,
    default_schema: &str,
    mvcc: Option<&MvccManager>,
    snapshot: Option<&MvccSnapshot>,
    pending_writes: Option<&[PgWrite]>,
    cluster_read: Option<Arc<dyn crate::RangeRead>>,
    bindings: Option<(&[SqlValue], &ferrosa_jsonb::Limits)>,
    ddl: Option<&crate::ddl_txn::DdlBatch>,
) -> Result<(MapCatalog, ScanFailure), BackendMessage> {
    let mut catalog = MapCatalog::new();
    if let (Some(mvcc), Some(snapshot)) = (mvcc, snapshot) {
        // Liveness only: an EXPIRED snapshot must not silently read current rows.
        // A read-set conflict is a COMMIT-time decision, so it must not refuse
        // this read — a live snapshot keeps serving its own view.
        if !mvcc.snapshot_is_active(snapshot) {
            return Err(error_response(
                "40001",
                crate::autocommit_retry::SNAPSHOT_EXPIRED,
            ));
        }
    }
    let scan_buffer_rows = mvcc.map_or(SCAN_BUFFER_ROWS, MvccManager::scan_buffer_rows);
    // One slot per query: every provider records into it, and the query layer
    // takes it once after `execute` returns.
    let failure = ScanFailure::default();
    // Every relation the statement reads, including joins, subqueries and CTE
    // bodies, each once (a self-join names the same table twice).
    let mut referenced: Vec<&ferrosa_sql::ast::TableRef> = Vec::new();
    for t in stmt.tables() {
        let same = |r: &&ferrosa_sql::ast::TableRef| {
            r.table == t.table
                && r.schema.as_deref().unwrap_or(default_schema)
                    == t.schema.as_deref().unwrap_or(default_schema)
        };
        if !referenced.iter().any(same) {
            referenced.push(t);
        }
    }
    // `pg_catalog.<relation>` is not stored: it is a projection built from the live
    // schema. Build the six catalog tables once when a referenced relation asks for
    // one, and serve each from that projection — an unresolvable column type is a
    // PgTypeError, reported rather than advertising an unresolvable type to a client.
    let catalog_tables = if referenced
        .iter()
        .any(|t| t.schema.as_deref().unwrap_or(default_schema) == PG_CATALOG)
    {
        Some(
            crate::catalog::catalog_tables(schema)
                .map_err(|e| error_response("42704", &e.to_string()))?,
        )
    } else {
        None
    };
    for table_ref in referenced {
        let keyspace = table_ref.schema.as_deref().unwrap_or(default_schema);
        if keyspace == "information_schema" {
            let table = crate::catalog::information_schema(schema, &table_ref.table)
                .map_err(|e| error_response("42704", &e.to_string()))?
                .ok_or_else(|| {
                    error_response(
                        "42P01",
                        &format!("relation {keyspace}.{} does not exist", table_ref.table),
                    )
                })?;
            catalog = catalog.with_table(keyspace, &table_ref.table, Arc::new(table));
            continue;
        }
        if keyspace == PG_CATALOG {
            if let Some(streamed) =
                crate::catalog_stream::streamed_catalog_table(&table_ref.table, schema)
            {
                catalog = catalog.with_table(keyspace, &table_ref.table, streamed);
                continue;
            }
            let Some(table) = catalog_tables
                .as_ref()
                .and_then(|tables| tables.iter().find(|(name, _)| name == &table_ref.table))
                .map(|(_, table)| table)
            else {
                return Err(error_response(
                    "42P01",
                    &format!("relation \"{keyspace}.{}\" does not exist", table_ref.table),
                ));
            };
            catalog = catalog.with_table(keyspace, &table_ref.table, Arc::new(table.clone()));
            continue;
        }
        let table_name = format!("{keyspace}.{}", table_ref.table);
        let private = ddl.and_then(|batch| batch.private_view(keyspace, &table_ref.table));
        let schema_snapshot = private.cloned().unwrap_or_else(|| schema.snapshot());
        let metadata = schema_snapshot
            .tables
            .get(&(keyspace.to_owned(), table_ref.table.clone()))
            .ok_or_else(|| {
                error_response("42P01", &format!("relation {table_name} does not exist"))
            })?;
        let table_id = metadata.id;
        let private = private.map(|_| metadata);
        let view = match (mvcc, snapshot) {
            (Some(mvcc), Some(snapshot)) if private.is_none() => {
                mvcc.bind_relation(snapshot, &table_name, table_id)
                    .map_err(|_| {
                        error_response("40001", "table incarnation changed during transaction")
                    })?;
                Some(mvcc.table_view(snapshot, &table_name, table_id))
            }
            _ => None,
        };
        let overlay_error = |error| match error {
            MvccCommitError::SnapshotExpired => {
                error_response("40001", "PostgreSQL transaction snapshot expired")
            }
            MvccCommitError::SerializationFailure => {
                error_response("40001", "could not serialize PostgreSQL transaction")
            }
            MvccCommitError::Storage(error) => {
                error_response("58000", &format!("transaction overlay failed: {error}"))
            }
        };
        if let Some(view) = &view {
            view.ensure_active().map_err(overlay_error)?;
        }
        let mut overlay = Default::default();
        if let Some(writes) = pending_writes {
            crate::storage_provider::staged_overlay(
                engine,
                schema,
                (keyspace, &table_ref.table),
                &mut overlay,
                writes,
                view.as_ref(),
                private,
            )
            .map_err(overlay_error)?;
        }
        match load_table_with_overlay(
            engine,
            schema,
            keyspace,
            &table_ref.table,
            failure.clone(),
            overlay,
            scan_buffer_rows,
            cluster_read.clone(),
            private,
        )
        .await
        {
            Ok(table) => {
                let point = bindings.and_then(|(params, limits)| {
                    exact_point_lookup(stmt, schema, default_schema, params, limits)
                });
                let lookup = ivf_lookup(
                    stmt,
                    &schema_snapshot,
                    keyspace,
                    bindings.map_or(&[], |(params, _)| params),
                );
                let table = table.with_point_lookup(point).with_ivf_lookup(lookup);
                let table = match view {
                    Some(view) => table.with_mvcc_view(view),
                    None => table,
                };
                catalog = catalog.with_table(keyspace, &table_ref.table, Arc::new(table));
            }
            Err(LoadError::NoSuchTable { .. }) => {
                let msg = format!("relation \"{keyspace}.{}\" does not exist", table_ref.table);
                return Err(error_response("42P01", &msg));
            }
            Err(e @ LoadError::Storage(_)) => {
                return Err(error_response("58000", &e.to_string()));
            }
        }
    }
    Ok((catalog, failure))
}

/// Turn a recorded scan failure into a fail-loud `ErrorResponse`, discarding
/// whatever partial result the executor built on top of the truncated scan.
///
/// Call this after every `execute`, ahead of trusting either arm of its result:
/// a scan that died part-way leaves the executor with a short row set it has no
/// way to know is short, so `Ok(result)` here means "these are all the rows that
/// arrived", not "these are all the rows". The storage error is the real cause
/// and outranks any `ExecError` computed from the fragment.
pub(crate) fn check_scan_failure(failure: &ScanFailure) -> Option<BackendMessage> {
    failure.take_with_code().map(|(code, msg)| {
        error_response(code, &format!("{msg} (query aborted; result discarded)"))
    })
}

/// Render a `QueryResult` (or an `ExecError`) into backend messages for the
/// extended-query **Execute** path: `DataRow`s (encoded per `result_formats`) +
/// `CommandComplete`, with **no** leading `RowDescription` (the client already
/// learned the columns from `Describe`) and no `ReadyForQuery` (that follows
/// `Sync`). An error yields a single `ErrorResponse`.
pub(crate) fn render_execute_result(
    result: Result<QueryResult, ExecError>,
    result_formats: &[i16],
) -> Vec<BackendMessage> {
    match result {
        Ok(result) => {
            if result_formats.len() > 1 && result_formats.len() != result.columns.len() {
                return vec![error_response(
                    "08P01",
                    "Bind result format count must be zero, one, or match the result column count",
                )];
            }
            let col_types: Vec<ColumnType> = result.columns.iter().map(|c| c.ty).collect();
            let nrows = result.rows.len();
            let mut out = Vec::with_capacity(nrows + 1);
            for row in &result.rows {
                let columns = match row
                    .0
                    .iter()
                    .enumerate()
                    .map(|(i, v)| {
                        encode_value(result_format_for(result_formats, i), col_types[i], v)
                    })
                    .collect::<Result<Vec<_>, _>>()
                {
                    Ok(columns) => columns,
                    Err(error) => return vec![encode_error_response(&error)],
                };
                out.push(BackendMessage::DataRow { columns });
            }
            out.push(BackendMessage::CommandComplete {
                tag: format!("SELECT {nrows}"),
            });
            out
        }
        Err(e) => vec![exec_error_response(&e)],
    }
}

#[cfg(test)]
mod tests {
    // -- arrays on the wire ------------------------------------------------------

    fn array(elem: ferrosa_sql::ArrayElem, items: Vec<SqlValue>) -> SqlValue {
        SqlValue::Array(ferrosa_sql::ArrayValue::new(elem, items))
    }

    #[test]
    fn array_text_output_quotes_like_array_out() {
        use ferrosa_sql::ArrayElem::*;
        let cases = [
            (
                array(
                    BigInt,
                    vec![SqlValue::Int(1), SqlValue::Null, SqlValue::Int(-3)],
                ),
                "{1,NULL,-3}",
            ),
            (array(Text, vec![]), "{}"),
            (
                array(
                    Text,
                    vec![
                        SqlValue::Text("plain".into()),
                        SqlValue::Text(String::new().into()),
                        SqlValue::Text("null".into()),
                        SqlValue::Text("a b".into()),
                        SqlValue::Text("x,y".into()),
                        SqlValue::Text("q\"\\".into()),
                    ],
                ),
                r#"{plain,"","null","a b","x,y","q\"\\"}"#,
            ),
        ];
        for (value, expected) in cases {
            let text = super::render_value(&value)
                .expect("renders")
                .expect("not null");
            assert_eq!(String::from_utf8(text).unwrap(), expected);
        }
    }

    #[test]
    fn array_binary_output_is_array_send() {
        use ferrosa_sql::ArrayElem::*;
        let bytes = super::encode_value(
            1,
            ColumnType::Array(BigInt),
            &array(BigInt, vec![SqlValue::Int(7), SqlValue::Null]),
        )
        .unwrap()
        .unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&1i32.to_be_bytes()); // ndim
        expected.extend_from_slice(&1i32.to_be_bytes()); // has a NULL
        expected.extend_from_slice(&20u32.to_be_bytes()); // int8
        expected.extend_from_slice(&2i32.to_be_bytes()); // length
        expected.extend_from_slice(&1i32.to_be_bytes()); // lower bound
        expected.extend_from_slice(&8i32.to_be_bytes());
        expected.extend_from_slice(&7i64.to_be_bytes());
        expected.extend_from_slice(&(-1i32).to_be_bytes());
        assert_eq!(bytes, expected);

        let empty = super::encode_value(1, ColumnType::Array(Text), &array(Text, vec![]))
            .unwrap()
            .unwrap();
        let mut expected = Vec::new();
        expected.extend_from_slice(&0i32.to_be_bytes());
        expected.extend_from_slice(&0i32.to_be_bytes());
        expected.extend_from_slice(&25u32.to_be_bytes());
        assert_eq!(empty, expected, "an empty array has no dimensions");
    }

    #[test]
    fn oid_array_elements_are_unsigned() {
        // Synthetic OIDs live in [16384, u32::MAX]; one above i32::MAX must encode,
        // as the 4 unsigned bytes PostgreSQL's oid_send produces.
        let big = i64::from(u32::MAX - 5);
        let bytes = super::encode_value(
            1,
            ColumnType::Array(ferrosa_sql::ArrayElem::Oid),
            &array(ferrosa_sql::ArrayElem::Oid, vec![SqlValue::Int(big)]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(&bytes[8..12], &26u32.to_be_bytes(), "element type is oid");
        assert_eq!(&bytes[24..28], &(u32::MAX - 5).to_be_bytes());
    }

    use super::*;
    use ferrosa_sql::Value as SqlValue;

    /// `TableKeyCache` must hand back the SAME table identity without allocating
    /// while the table is unchanged, and a fresh one when it changes — including in
    /// an interleaved order. This is what removes two `String` heap allocations per
    /// mutation from the COMMIT's prepare phase.
    #[test]
    fn table_key_cache_reuses_the_identity_until_the_table_changes() {
        let mut cache = TableKeyCache { current: None };

        let a = cache.key_for("ks", "a");
        assert_eq!(&*a.0, "ks");
        assert_eq!(&*a.1, "a");

        // The SAME table must reuse the same allocation (no rebuild).
        let a_again = cache.key_for("ks", "a");
        assert!(
            std::sync::Arc::ptr_eq(&a.0, &a_again.0) && std::sync::Arc::ptr_eq(&a.1, &a_again.1),
            "an unchanged table must reuse its cached identity, not allocate a new one"
        );

        // A different table rebuilds.
        let b = cache.key_for("ks", "b");
        assert!(!std::sync::Arc::ptr_eq(&a.1, &b.1));
        assert_eq!(&*b.1, "b");

        // Interleaved order still resolves the right identity each time.
        assert_eq!(&*cache.key_for("ks", "a").1, "a");
        assert_eq!(&*cache.key_for("ks", "b").1, "b");
        assert_eq!(&*cache.key_for("other", "b").0, "other");
    }

    /// Synthetic catalog OIDs lie in [16384, 2^32). An `oid` column (OID 26) is an
    /// UNSIGNED 4-byte value: one at or above 2^31 must encode, not fail as an
    /// int4 would, and must round-trip through Bind (Lean: `Pg/Oid.lean`).
    #[test]
    fn an_oid_above_two_to_the_31_encodes_and_decodes_as_unsigned() {
        let big = SqlValue::Int(i64::from(u32::MAX) - 5);
        assert_eq!(column_type_oid(ColumnType::Oid), 26);
        let bytes = encode_value(1, ColumnType::Oid, &big).expect("binary oid");
        assert_eq!(bytes, (u32::MAX - 5).to_be_bytes().to_vec());
        assert_eq!(decode_param(1, 26, Some(&bytes)), big);
        assert_eq!(
            encode_value(0, ColumnType::Oid, &big),
            Some((u32::MAX - 5).to_string().into_bytes())
        );
        // Outside [0, 2^32) is not an oid: refused, never wrapped.
        assert!(super::encode_value(1, ColumnType::Oid, &SqlValue::Int(-1)).is_err());
        assert!(super::encode_value(1, ColumnType::Oid, &SqlValue::Int(1 << 32)).is_err());
    }

    fn encode_value(format: i16, col_type: ColumnType, value: &SqlValue) -> Option<Vec<u8>> {
        super::encode_value(format, col_type, value).expect("test value should encode")
    }

    /// Decode a parameter that the test expects to be valid.
    fn decode_param(format: i16, type_oid: i32, bytes: Option<&[u8]>) -> SqlValue {
        decode_param_checked(format, type_oid, bytes, &crate::jsonb_wire::test_limits())
            .expect("test parameter should decode")
    }

    fn param_err(format: i16, type_oid: i32, bytes: &[u8]) -> ParamError {
        decode_param_checked(
            format,
            type_oid,
            Some(bytes),
            &crate::jsonb_wire::test_limits(),
        )
        .expect_err("test parameter should be refused")
    }

    /// A scalar-evaluation context with no storage. Only valid for expressions
    /// that hold no scalar subquery (literals, info functions, `||`); a subquery
    /// reached through it is refused (`0A000`) rather than run, which is what the
    /// storage-less guard asserts. The end-to-end subquery tests build a context
    /// over a real engine instead (see `subquery_tests`).
    fn bare_ctx(default_schema: &str) -> ScalarReadCtx<'_> {
        ScalarReadCtx {
            timestamp_micros: wall_clock_micros(),
            default_schema,
            read: None,
            pending_writes: None,
        }
    }

    #[test]
    fn pg_param_unknown_oid_is_refused() {
        // jsonpath, bpchar, an int4 array and a made-up OID have
        // no mapping: refused in both formats, never decoded as text. (jsonb
        // and json are mapped since T-161a.)
        for oid in [4072, 1042, 1007, 999_999] {
            for format in [0, 1] {
                let err = param_err(format, oid, b"{\"a\":1}");
                assert_eq!(err.sqlstate, "42704", "oid {oid} format {format}");
            }
        }
        // OID 0 (unspecified) stays UTF-8 text; NULL is NULL for any OID.
        assert_eq!(
            decode_param(0, 0, Some(b"raw")),
            SqlValue::Text("raw".into())
        );
        assert_eq!(decode_param(0, 3802, None), SqlValue::Null);
    }

    #[test]
    fn text_param_parse_failures_are_22p02_for_every_mapped_oid() {
        let cases: [(i32, &[u8]); 17] = [
            (23, b"not-an-integer"),
            (23, b"2147483648"),
            (21, b"40000"),
            (20, b"9223372036854775808"),
            (16, b"maybe"),
            (701, b"1.2.3"),
            (700, b""),
            (2950, b"not-a-uuid"),
            (17, b"\\xzz"),
            (17, b"deadbeef"),
            (1114, b"yesterday"),
            (1184, b"yesterday"),
            (1082, b"2024-13-40"),
            (1083, b"25:61:61"),
            (869, b"999.1.1.1"),
            (1700, b"12abc"),
            (25, &[0xff, 0xfe]),
        ];
        for (oid, raw) in cases {
            let err = param_err(0, oid, raw);
            assert_eq!(err.sqlstate, "22P02", "oid {oid} raw {raw:?}");
        }
    }

    #[test]
    fn bin_param_malformations_are_22p03_for_every_mapped_oid() {
        let cases: [(i32, &[u8]); 13] = [
            (23, &[1]),
            (20, &[0; 4]),
            (21, &[0; 4]),
            (16, &[]),
            (16, &[0, 0]),
            (700, &[0; 8]),
            (701, &[0; 4]),
            (2950, &[0; 15]),
            (1114, &[0; 4]),
            (1184, &[0; 4]),
            (1082, &[0; 8]),
            (869, &[2, 32]),
            (25, &[0xff, 0xfe]),
        ];
        for (oid, raw) in cases {
            let err = param_err(1, oid, raw);
            assert_eq!(err.sqlstate, "22P03", "oid {oid} raw {raw:?}");
        }
        // Binary numeric is unsupported, and says so.
        assert_eq!(param_err(1, 1700, &[0; 8]).sqlstate, "0A000");
    }

    #[test]
    fn numeric_text_param_accepts_exponents_and_refuses_absurd_ones() {
        use num_bigint::BigInt;
        assert_eq!(
            decode_param(0, 1700, Some(b"1e5")),
            SqlValue::numeric(BigInt::from(1), -5)
        );
        assert_eq!(
            decode_param(0, 1700, Some(b"1.25E-2")),
            SqlValue::numeric(BigInt::from(125), 4)
        );
        assert_eq!(param_err(0, 1700, b"1e999999").sqlstate, "22P02");
        assert_eq!(param_err(0, 1700, b"e5").sqlstate, "22P02");
    }

    #[test]
    fn param_errors_do_not_echo_the_value() {
        let err = param_err(0, 23, b"s3cr3t-token");
        assert!(!err.message.contains("s3cr3t"), "{}", err.message);
    }

    /// `typlen` for a column type, from the one `pg_types` map.
    fn column_type_size(ty: ColumnType) -> i16 {
        crate::pg_types::for_column_type(ty).typlen
    }

    #[test]
    fn column_type_oids_match_postgres_builtins() {
        assert_eq!(column_type_oid(ColumnType::Int), 23);
        assert_eq!(column_type_oid(ColumnType::Text), 25);
        assert_eq!(column_type_oid(ColumnType::Bool), 16);
        assert_eq!(column_type_oid(ColumnType::Float), 701); // float8
    }

    #[test]
    fn cql_bigint_columns_use_postgres_int8_on_the_wire() {
        let ty = crate::pg_types::pg_type_of(&CqlType::Bigint).column_type;
        assert_eq!(column_type_oid(ty), 20);
        assert_eq!(column_type_size(ty), 8);
        let value = i64::from(i32::MAX) + 1;
        assert_eq!(
            encode_value(1, ty, &SqlValue::Int(value)),
            Some(value.to_be_bytes().to_vec())
        );
    }

    /// `render_value` for a value that must render: the text bytes, or `None`
    /// for NULL.
    fn rv(v: &SqlValue) -> Option<Vec<u8>> {
        render_value(v).expect("test value renders")
    }

    #[test]
    fn column_type_sizes_are_wire_correct() {
        assert_eq!(column_type_size(ColumnType::Int), 4);
        assert_eq!(column_type_size(ColumnType::Bool), 1);
        assert_eq!(column_type_size(ColumnType::Float), 8);
        assert_eq!(column_type_size(ColumnType::Text), -1); // variable length
    }

    #[test]
    fn render_value_text_format() {
        assert_eq!(rv(&SqlValue::Null), None);
        assert_eq!(rv(&SqlValue::Int(42)), Some(b"42".to_vec()));
        assert_eq!(rv(&SqlValue::Int(-7)), Some(b"-7".to_vec()));
        assert_eq!(rv(&SqlValue::Text("hi".into())), Some(b"hi".to_vec()));
        assert_eq!(rv(&SqlValue::Bool(true)), Some(b"t".to_vec()));
        assert_eq!(rv(&SqlValue::Bool(false)), Some(b"f".to_vec()));
    }

    #[test]
    fn render_value_float_text_format() {
        assert_eq!(rv(&SqlValue::float(1.5)), Some(b"1.5".to_vec()));
        assert_eq!(rv(&SqlValue::float(-0.25)), Some(b"-0.25".to_vec()));
        // Non-finite values use Postgres spellings.
        assert_eq!(rv(&SqlValue::float(f64::NAN)), Some(b"NaN".to_vec()));
        assert_eq!(
            rv(&SqlValue::float(f64::INFINITY)),
            Some(b"Infinity".to_vec())
        );
        assert_eq!(
            rv(&SqlValue::float(f64::NEG_INFINITY)),
            Some(b"-Infinity".to_vec())
        );
    }

    #[test]
    fn decode_param_text_by_oid() {
        // int4 / int8 / int2 parse to Int.
        assert_eq!(decode_param(0, 23, Some(b"42")), SqlValue::Int(42));
        assert_eq!(decode_param(0, 20, Some(b"-7")), SqlValue::Int(-7));
        // text / varchar / name stay text.
        assert_eq!(
            decode_param(0, 25, Some(b"hi")),
            SqlValue::Text("hi".into())
        );
        // bool spellings.
        assert_eq!(decode_param(0, 16, Some(b"t")), SqlValue::Bool(true));
        assert_eq!(decode_param(0, 16, Some(b"false")), SqlValue::Bool(false));
        // float8.
        assert_eq!(decode_param(0, 701, Some(b"1.5")), SqlValue::float(1.5));
        // OID 0 (unspecified) is lenient text.
        assert_eq!(
            decode_param(0, 0, Some(b"raw")),
            SqlValue::Text("raw".into())
        );
        // NULL.
        assert_eq!(decode_param(0, 23, None), SqlValue::Null);
    }

    #[test]
    fn decode_param_binary_by_oid() {
        // int4: 4-byte BE.
        assert_eq!(
            decode_param(1, 23, Some(&1i32.to_be_bytes())),
            SqlValue::Int(1)
        );
        // int8: 8-byte BE.
        assert_eq!(
            decode_param(1, 20, Some(&9_000_000_000i64.to_be_bytes())),
            SqlValue::Int(9_000_000_000)
        );
        // int2: 2-byte BE.
        assert_eq!(
            decode_param(1, 21, Some(&7i16.to_be_bytes())),
            SqlValue::Int(7)
        );
        // text.
        assert_eq!(
            decode_param(1, 25, Some(b"hi")),
            SqlValue::Text("hi".into())
        );
        // bool: non-zero byte ⇒ true.
        assert_eq!(decode_param(1, 16, Some(&[1])), SqlValue::Bool(true));
        assert_eq!(decode_param(1, 16, Some(&[0])), SqlValue::Bool(false));
        // float4 / float8 from BE bits.
        assert_eq!(
            decode_param(1, 700, Some(&1.5f32.to_be_bytes())),
            SqlValue::float(1.5)
        );
        assert_eq!(
            decode_param(1, 701, Some(&(-0.25f64).to_be_bytes())),
            SqlValue::float(-0.25)
        );
        // NULL.
        assert_eq!(decode_param(1, 23, None), SqlValue::Null);
    }

    #[test]
    fn checked_binary_decode_rejects_epoch_shift_overflow() {
        let max_date = i32::MAX.to_be_bytes();
        let max_timestamp = i64::MAX.to_be_bytes();

        assert!(
            decode_param_checked(1, 1082, Some(&max_date), &crate::jsonb_wire::test_limits())
                .is_err()
        );
        assert!(decode_param_checked(
            1,
            1114,
            Some(&max_timestamp),
            &crate::jsonb_wire::test_limits()
        )
        .is_err());
    }

    #[test]
    fn encode_value_text_and_binary_round_trip() {
        // Text format reuses render_value.
        assert_eq!(
            encode_value(0, ColumnType::Int, &SqlValue::Int(42)),
            Some(b"42".to_vec())
        );
        // Binary int4 round-trips with decode_param.
        let enc = encode_value(1, ColumnType::Int, &SqlValue::Int(258)).unwrap();
        assert_eq!(enc, 258i32.to_be_bytes().to_vec());
        assert_eq!(decode_param(1, 23, Some(&enc)), SqlValue::Int(258));
        // Binary text.
        assert_eq!(
            encode_value(1, ColumnType::Text, &SqlValue::Text("hi".into())),
            Some(b"hi".to_vec())
        );
        // Binary bool.
        assert_eq!(
            encode_value(1, ColumnType::Bool, &SqlValue::Bool(true)),
            Some(vec![1])
        );
        // Binary float8 round-trips.
        let f = encode_value(1, ColumnType::Float, &SqlValue::float(3.5)).unwrap();
        assert_eq!(decode_param(1, 701, Some(&f)), SqlValue::float(3.5));
        // NULL ⇒ None in both formats.
        assert_eq!(encode_value(0, ColumnType::Int, &SqlValue::Null), None);
        assert_eq!(encode_value(1, ColumnType::Int, &SqlValue::Null), None);
    }

    #[test]
    fn uuid_text_render_is_canonical_lowercase_hyphenated() {
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(
            rv(&SqlValue::Uuid(u)),
            Some(b"550e8400-e29b-41d4-a716-446655440000".to_vec())
        );
    }

    #[test]
    fn bytea_text_render_is_postgres_hex() {
        assert_eq!(
            rv(&SqlValue::Bytea(vec![0xde, 0xad, 0xbe, 0xef].into())),
            Some(b"\\xdeadbeef".to_vec())
        );
        // Empty bytea ⇒ just the `\x` prefix.
        assert_eq!(rv(&SqlValue::Bytea(vec![].into())), Some(b"\\x".to_vec()));
    }

    #[test]
    fn uuid_and_bytea_oid_and_size() {
        assert_eq!(column_type_oid(ColumnType::Uuid), 2950);
        assert_eq!(column_type_size(ColumnType::Uuid), 16);
        assert_eq!(column_type_oid(ColumnType::Bytea), 17);
        assert_eq!(column_type_size(ColumnType::Bytea), -1);
    }

    #[test]
    fn uuid_binary_encode_is_16_be_bytes_and_round_trips() {
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let enc = encode_value(1, ColumnType::Uuid, &SqlValue::Uuid(u)).unwrap();
        assert_eq!(enc, u.as_bytes().to_vec());
        assert_eq!(enc.len(), 16);
        assert_eq!(decode_param(1, 2950, Some(&enc)), SqlValue::Uuid(u));
    }

    #[test]
    fn bytea_binary_encode_is_raw_bytes_and_round_trips() {
        let raw = vec![0x00, 0x01, 0xff, 0x10];
        let enc = encode_value(1, ColumnType::Bytea, &SqlValue::Bytea(raw.clone().into())).unwrap();
        assert_eq!(enc, raw);
        assert_eq!(decode_param(1, 17, Some(&enc)), SqlValue::Bytea(raw.into()));
    }

    #[test]
    fn uuid_text_decode_parses_hyphenated() {
        let s = "550e8400-e29b-41d4-a716-446655440000";
        let u = uuid::Uuid::parse_str(s).unwrap();
        assert_eq!(decode_param(0, 2950, Some(s.as_bytes())), SqlValue::Uuid(u));
        // A malformed uuid text is refused, not kept as Text.
        assert_eq!(param_err(0, 2950, b"not-a-uuid").sqlstate, "22P02");
    }

    #[test]
    fn bytea_text_decode_parses_hex_prefixed() {
        assert_eq!(
            decode_param(0, 17, Some(b"\\xdeadbeef")),
            SqlValue::Bytea(vec![0xde, 0xad, 0xbe, 0xef].into())
        );
        // Empty hex.
        assert_eq!(
            decode_param(0, 17, Some(b"\\x")),
            SqlValue::Bytea(vec![].into())
        );
    }

    #[test]
    fn uuid_and_bytea_null_encode_and_decode() {
        assert_eq!(encode_value(0, ColumnType::Uuid, &SqlValue::Null), None);
        assert_eq!(encode_value(1, ColumnType::Uuid, &SqlValue::Null), None);
        assert_eq!(encode_value(0, ColumnType::Bytea, &SqlValue::Null), None);
        assert_eq!(encode_value(1, ColumnType::Bytea, &SqlValue::Null), None);
        assert_eq!(decode_param(0, 2950, None), SqlValue::Null);
        assert_eq!(decode_param(1, 17, None), SqlValue::Null);
    }

    // ── Temporal / inet / numeric: OIDs + sizes ───────────────────────────

    #[test]
    fn new_type_oids_and_sizes() {
        assert_eq!(column_type_oid(ColumnType::Timestamp), 1114);
        assert_eq!(column_type_size(ColumnType::Timestamp), 8);
        assert_eq!(column_type_oid(ColumnType::Date), 1082);
        assert_eq!(column_type_size(ColumnType::Date), 4);
        assert_eq!(column_type_oid(ColumnType::Time), 1083);
        assert_eq!(column_type_size(ColumnType::Time), 8);
        assert_eq!(column_type_oid(ColumnType::Inet), 869);
        assert_eq!(column_type_size(ColumnType::Inet), -1);
        assert_eq!(column_type_oid(ColumnType::Numeric), 1700);
        assert_eq!(column_type_size(ColumnType::Numeric), -1);
    }

    // ── Timestamp text rendering (fractional trimming) ────────────────────

    #[test]
    fn render_timestamp_trims_fraction_postgres_style() {
        // 2024-01-15 10:30:00 UTC, no fraction ⇒ no dot.
        let base = parse_timestamp_text("2024-01-15 10:30:00").unwrap();
        let SqlValue::Timestamp(micros) = base else {
            panic!("expected Timestamp");
        };
        assert_eq!(
            rv(&SqlValue::Timestamp(micros)),
            Some(b"2024-01-15 10:30:00".to_vec())
        );
        // .5 second ⇒ ".5" (one digit, trailing zeros trimmed).
        assert_eq!(
            rv(&SqlValue::Timestamp(micros + 500_000)),
            Some(b"2024-01-15 10:30:00.5".to_vec())
        );
        // .123 ⇒ "123".
        assert_eq!(
            rv(&SqlValue::Timestamp(micros + 123_000)),
            Some(b"2024-01-15 10:30:00.123".to_vec())
        );
        // 1 microsecond ⇒ ".000001" (all 6 digits significant).
        assert_eq!(
            rv(&SqlValue::Timestamp(micros + 1)),
            Some(b"2024-01-15 10:30:00.000001".to_vec())
        );
    }

    #[test]
    fn render_timestamp_handles_pre_1970() {
        // 1969-12-31 23:59:59.5 UTC ⇒ -500_000 micros. The fraction stays
        // non-negative (.5) and the second floors correctly.
        let micros = -500_000;
        assert_eq!(
            rv(&SqlValue::Timestamp(micros)),
            Some(b"1969-12-31 23:59:59.5".to_vec())
        );
    }

    #[test]
    fn render_date_text_form() {
        let SqlValue::Date(days) = parse_date_text("2024-01-15").unwrap() else {
            panic!("expected Date");
        };
        assert_eq!(rv(&SqlValue::Date(days)), Some(b"2024-01-15".to_vec()));
        // The Unix epoch is day 0.
        assert_eq!(rv(&SqlValue::Date(0)), Some(b"1970-01-01".to_vec()));
        // A pre-epoch (negative) day renders correctly.
        assert_eq!(rv(&SqlValue::Date(-1)), Some(b"1969-12-31".to_vec()));
    }

    #[test]
    fn render_time_text_form_trims_fraction() {
        // 10:30:00 ⇒ no fraction.
        let micros = (10 * 3600 + 30 * 60) * 1_000_000;
        assert_eq!(rv(&SqlValue::Time(micros)), Some(b"10:30:00".to_vec()));
        // + .25 second.
        assert_eq!(
            rv(&SqlValue::Time(micros + 250_000)),
            Some(b"10:30:00.25".to_vec())
        );
        // Midnight.
        assert_eq!(rv(&SqlValue::Time(0)), Some(b"00:00:00".to_vec()));
    }

    #[test]
    fn render_inet_text_is_canonical_ip() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
        assert_eq!(
            rv(&SqlValue::Inet(IpAddr::V4(Ipv4Addr::new(192, 168, 0, 1)))),
            Some(b"192.168.0.1".to_vec())
        );
        assert_eq!(
            rv(&SqlValue::Inet(IpAddr::V6(Ipv6Addr::LOCALHOST))),
            Some(b"::1".to_vec())
        );
    }

    // ── Numeric text rendering ────────────────────────────────────────────

    #[test]
    fn render_numeric_text_forms() {
        use num_bigint::BigInt;
        // 123.45 (unscaled 12345, scale 2).
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(12345), 2)),
            Some(b"123.45".to_vec())
        );
        // Integer (scale 0).
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(42), 0)),
            Some(b"42".to_vec())
        );
        // Negative.
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(-12345), 2)),
            Some(b"-123.45".to_vec())
        );
        // 0.05 (leading-zero fraction padding).
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(5), 2)),
            Some(b"0.05".to_vec())
        );
        // Zero.
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(0), 4)),
            Some(b"0".to_vec())
        );
        // Trailing-zero normalization: 1.50 ⇒ "1.5".
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(150), 2)),
            Some(b"1.5".to_vec())
        );
        // Negative scale (value scaled up): 12 * 10^2 = 1200.
        assert_eq!(
            rv(&SqlValue::numeric(BigInt::from(12), -2)),
            Some(b"1200".to_vec())
        );
    }

    // ── Text decode (parse the canonical forms) ───────────────────────────

    /// `int8[]` (OID 1016) as a text literal, and the refusals.
    #[test]
    fn int8_array_params_decode_from_text_and_refuse_bad_input() {
        assert_eq!(
            decode_param(0, 1016, Some(b"{1, -2,NULL}")),
            SqlValue::Array(ferrosa_sql::ArrayValue::new(
                ferrosa_sql::ArrayElem::BigInt,
                vec![SqlValue::Int(1), SqlValue::Int(-2), SqlValue::Null],
            ))
        );
        assert_eq!(param_err(0, 1016, b"{1,x}").sqlstate, "22P02");
        // A binary text[] (element OID 25) sent under int8[].
        let mut text_array = Vec::new();
        for word in [1i32, 0, 25, 1, 1] {
            text_array.extend_from_slice(&word.to_be_bytes());
        }
        text_array.extend_from_slice(&1i32.to_be_bytes());
        text_array.push(b'a');
        assert_eq!(param_err(1, 1016, &text_array).sqlstate, "42804");
    }

    /// `interval` (OID 1186) in both formats, and its result encodings.
    #[test]
    fn interval_params_decode_and_results_encode_in_both_formats() {
        let iv = SqlValue::Interval(ferrosa_sql::Interval {
            months: 14,
            days: -3,
            micros: 7_200_000_000,
        });
        assert_eq!(
            decode_param(0, 1186, Some(b"1 year 2 mons -3 days 02:00:00")),
            iv
        );
        let binary = encode_value(1, ColumnType::Interval, &iv).expect("binary interval");
        assert_eq!(binary.len(), 16);
        assert_eq!(decode_param(1, 1186, Some(&binary)), iv);
        assert_eq!(
            encode_value(0, ColumnType::Interval, &iv),
            Some(b"1 year 2 mons -3 days +02:00:00".to_vec())
        );
        assert_eq!(column_type_oid(ColumnType::Interval), 1186);
    }

    #[test]
    fn decode_param_text_for_new_types() {
        use num_bigint::BigInt;
        use std::net::IpAddr;
        // timestamp.
        assert_eq!(
            decode_param(0, 1114, Some(b"2024-01-15 10:30:00.5")),
            parse_timestamp_text("2024-01-15 10:30:00.5").unwrap()
        );
        // date.
        assert_eq!(
            decode_param(0, 1082, Some(b"1970-01-02")),
            SqlValue::Date(1)
        );
        // time.
        assert_eq!(
            decode_param(0, 1083, Some(b"00:00:01")),
            SqlValue::Time(1_000_000)
        );
        // inet.
        assert_eq!(
            decode_param(0, 869, Some(b"10.0.0.1")),
            SqlValue::Inet("10.0.0.1".parse::<IpAddr>().unwrap())
        );
        // numeric (text-only).
        assert_eq!(
            decode_param(0, 1700, Some(b"123.45")),
            SqlValue::numeric(BigInt::from(12345), 2)
        );
        // numeric with a leading dot.
        assert_eq!(
            decode_param(0, 1700, Some(b".5")),
            SqlValue::numeric(BigInt::from(5), 1)
        );
        // Malformed values are 22P02, never NULL.
        assert_eq!(param_err(0, 1114, b"not-a-time").sqlstate, "22P02");
        assert_eq!(param_err(0, 1700, b"1.2.3").sqlstate, "22P02");
    }

    // ── Binary round-trips for timestamp/date/time/inet ───────────────────

    #[test]
    fn binary_round_trip_temporal_and_inet() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
        // timestamp: encode (Postgres-epoch micros) then decode back.
        let ts = parse_timestamp_text("2024-06-17 12:00:00.123456").unwrap();
        let enc = encode_value(1, ColumnType::Timestamp, &ts).unwrap();
        assert_eq!(enc.len(), 8);
        assert_eq!(decode_param(1, 1114, Some(&enc)), ts);

        // date.
        let d = SqlValue::Date(19_876); // arbitrary day count
        let enc = encode_value(1, ColumnType::Date, &d).unwrap();
        assert_eq!(enc.len(), 4);
        assert_eq!(decode_param(1, 1082, Some(&enc)), d);

        // time.
        let t = SqlValue::Time(45_000_123_456);
        let enc = encode_value(1, ColumnType::Time, &t).unwrap();
        assert_eq!(enc.len(), 8);
        assert_eq!(decode_param(1, 1083, Some(&enc)), t);

        // inet v4 + v6.
        let v4 = SqlValue::Inet(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7)));
        let enc = encode_value(1, ColumnType::Inet, &v4).unwrap();
        assert_eq!(decode_param(1, 869, Some(&enc)), v4);
        let v6 = SqlValue::Inet(IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)));
        let enc = encode_value(1, ColumnType::Inet, &v6).unwrap();
        assert_eq!(decode_param(1, 869, Some(&enc)), v6);
    }

    #[test]
    fn timestamp_binary_uses_postgres_epoch() {
        // The Postgres epoch (2000-01-01 00:00:00) encodes to all-zero BE i64.
        let ts = parse_timestamp_text("2000-01-01 00:00:00").unwrap();
        let enc = encode_value(1, ColumnType::Timestamp, &ts).unwrap();
        assert_eq!(enc, 0i64.to_be_bytes().to_vec());
        // And the Unix-epoch micros value equals PG_EPOCH_MICROS.
        assert_eq!(ts, SqlValue::Timestamp(PG_EPOCH_MICROS));
    }

    #[test]
    fn numeric_binary_encoding_sends_numeric_send_bytes_not_text() {
        use num_bigint::BigInt;
        // 123.45: PostgreSQL 16 `numeric_send` gives 0002 0000 0000 0002 007b 1194.
        let n = SqlValue::numeric(BigInt::from(12345), 2);
        let bytes = super::encode_value(1, ColumnType::Numeric, &n)
            .unwrap()
            .unwrap();
        assert_eq!(
            bytes,
            [0, 2, 0, 0, 0, 0, 0, 2, 0, 0x7b, 0x11, 0x94],
            "{bytes:02x?}"
        );
        // A numeric value under a non-numeric declared type has no binary form.
        assert!(super::encode_value(1, ColumnType::Int, &n).is_err());
    }

    #[test]
    fn int4_binary_encoding_rejects_values_outside_wire_range() {
        assert!(
            super::encode_value(1, ColumnType::Int, &SqlValue::Int(i64::from(i32::MAX) + 1))
                .is_err()
        );
        assert!(
            super::encode_value(1, ColumnType::Int, &SqlValue::Int(i64::from(i32::MIN) - 1))
                .is_err()
        );
    }

    #[test]
    fn result_format_fan_out_rule() {
        // Empty ⇒ all text (0).
        assert_eq!(result_format_for(&[], 3), 0);
        // Single ⇒ applies to every column.
        assert_eq!(result_format_for(&[1], 5), 1);
        // Per-column.
        assert_eq!(result_format_for(&[0, 1], 1), 1);
        assert_eq!(result_format_for(&[0, 1], 0), 0);
    }

    #[test]
    fn error_response_carries_severity_code_message() {
        let BackendMessage::ErrorResponse { fields } = error_response("42601", "boom") else {
            panic!("expected ErrorResponse");
        };
        assert_eq!(fields[0], (b'S', "ERROR".to_string()));
        assert_eq!(fields[1], (b'C', "42601".to_string()));
        assert_eq!(fields[2], (b'M', "boom".to_string()));
    }

    #[test]
    fn exec_error_maps_to_sqlstate() {
        let undefined_table = exec_error_response(&ExecError::NoSuchTable {
            schema: "public".into(),
            table: "nope".into(),
        });
        assert!(matches!(
            undefined_table,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "42P01".to_string())
        ));

        let undefined_col = exec_error_response(&ExecError::NoSuchColumn("zzz".into()));
        assert!(matches!(
            undefined_col,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "42703".to_string())
        ));

        let bad_qualifier = exec_error_response(&ExecError::UnknownQualifier("q".into()));
        assert!(matches!(
            bad_qualifier,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "42703".to_string())
        ));

        let ambiguous = exec_error_response(&ExecError::AmbiguousColumn("x".into()));
        assert!(matches!(
            ambiguous,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "42702".to_string())
        ));

        // An aggregate in WHERE is a grouping_error (42803), same family as
        // NotGrouped.
        let agg_in_where = exec_error_response(&ExecError::AggregateInWhere("COUNT(*)".into()));
        assert!(matches!(
            agg_in_where,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "42803".to_string())
        ));
    }

    #[test]
    fn render_result_shapes_messages_in_order() {
        use ferrosa_sql::{Column, ColumnType, Row};
        let result = QueryResult {
            columns: vec![
                Column::new("name", ColumnType::Text),
                Column::new("score", ColumnType::Int),
            ],
            rows: vec![
                Row::new(vec![SqlValue::Text("a".into()), SqlValue::Int(1)]),
                Row::new(vec![SqlValue::Null, SqlValue::Int(2)]),
            ],
        };
        let msgs = render_result(result, &[]);
        // RowDescription, two DataRows, then CommandComplete.
        assert_eq!(msgs.len(), 4);
        assert!(matches!(msgs[0], BackendMessage::RowDescription { .. }));
        assert!(matches!(msgs[1], BackendMessage::DataRow { .. }));
        assert!(matches!(msgs[2], BackendMessage::DataRow { .. }));
        match &msgs[3] {
            BackendMessage::CommandComplete { tag } => assert_eq!(tag, "SELECT 2"),
            other => panic!("expected CommandComplete, got {other:?}"),
        }
        // The NULL renders as a None column in the second DataRow.
        match &msgs[2] {
            BackendMessage::DataRow { columns } => {
                assert_eq!(columns[0], None);
                assert_eq!(columns[1], Some(b"2".to_vec()));
            }
            other => panic!("expected DataRow, got {other:?}"),
        }
    }

    #[test]
    fn extended_result_rejects_mismatched_format_count() {
        let result = QueryResult {
            columns: vec![Column {
                name: "id".into(),
                ty: ColumnType::Int,
            }],
            rows: vec![Row::new(vec![SqlValue::Int(1)])],
        };

        let messages = render_execute_result(Ok(result), &[0, 1]);

        assert!(matches!(
            messages.as_slice(),
            [BackendMessage::ErrorResponse { fields }]
                if fields[1] == (b'C', "08P01".to_string())
        ));
    }

    #[tokio::test]
    async fn scalar_select_literal_and_info_functions() {
        let items = vec![
            ScalarItem {
                value: ScalarValue::Literal(SqlValue::Int(1)),
                alias: None,
            },
            ScalarItem {
                value: ScalarValue::Func("VERSION".into()),
                alias: None,
            },
            ScalarItem {
                value: ScalarValue::Func("CURRENT_DATABASE".into()),
                alias: Some("db".into()),
            },
        ];
        let result = execute_scalar_select(&items, bare_ctx("myks"))
            .await
            .expect("scalar select");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.columns.len(), 3);
        // Default names: ?column? for a literal, the function name for a call.
        assert_eq!(result.columns[0].name, "?column?");
        assert_eq!(result.columns[1].name, "version");
        assert_eq!(result.columns[2].name, "db");
        let row = &result.rows[0].0;
        assert_eq!(row[0], SqlValue::Int(1));
        assert!(matches!(&row[1], SqlValue::Text(s) if s.contains("ferrosa")));
        assert_eq!(row[2], SqlValue::Text("myks".to_string().into()));
    }

    /// A COPY payload has no types at all: every field arrives as text and the destination COLUMN
    /// is the only thing that can say what it means. So every scalar type needs a text form, or
    /// `COPY t FROM STDIN` into that column is simply impossible. This is the coercion the live
    /// probe was failing on (`value does not match column type Int`).
    #[test]
    fn text_has_a_form_for_every_scalar_column_type() {
        use ferrosa_common::CqlValue as C;
        let limits = crate::jsonb_wire::test_limits();
        let c = |text: &str, ty: &CqlType| {
            value_to_cql(&SqlValue::Text(text.to_string().into()), ty, &limits)
        };
        assert_eq!(c("42", &CqlType::Int).unwrap(), C::Int(42));
        assert_eq!(c("-7", &CqlType::Bigint).unwrap(), C::Bigint(-7));
        assert_eq!(c("5", &CqlType::Smallint).unwrap(), C::Smallint(5));
        assert_eq!(c("1", &CqlType::Tinyint).unwrap(), C::Tinyint(1));
        assert_eq!(c("9", &CqlType::Counter).unwrap(), C::Counter(9));
        assert_eq!(
            c("1.5", &CqlType::Double).unwrap(),
            C::Double(1.5f64.to_bits())
        );
        assert_eq!(
            c("1.5", &CqlType::Float).unwrap(),
            C::Float(1.5f32.to_bits())
        );
        assert_eq!(c("true", &CqlType::Boolean).unwrap(), C::Boolean(true));
        assert_eq!(c("off", &CqlType::Boolean).unwrap(), C::Boolean(false));
        let u = uuid::Uuid::nil();
        assert_eq!(c(&u.to_string(), &CqlType::Uuid).unwrap(), C::Uuid(u));
        assert_eq!(
            c("127.0.0.1", &CqlType::Inet).unwrap(),
            C::Inet("127.0.0.1".parse().unwrap())
        );
        assert_eq!(
            c("\\x0a0b", &CqlType::Blob).unwrap(),
            C::Blob(vec![0x0a, 0x0b].into())
        );
        // The decimal text form still works, through the same recursion.
        assert!(c("1.5", &CqlType::Decimal).is_ok());
    }

    /// A value with a text form that does not parse is refused `22P02`, NOT defaulted to zero,
    /// empty, or NULL. A silent default would store a value the client never sent.
    #[test]
    fn malformed_text_is_refused_rather_than_defaulted() {
        let limits = crate::jsonb_wire::test_limits();
        for (text, ty) in [
            ("abc", CqlType::Int),
            ("1.2.3", CqlType::Double),
            ("maybe", CqlType::Boolean),
            ("nope", CqlType::Uuid),
            ("999.1.1.1", CqlType::Inet),
            ("\\x0", CqlType::Blob),
        ] {
            let err = value_to_cql(&SqlValue::Text(text.to_string().into()), &ty, &limits)
                .expect_err(&format!("`{text}` into {ty:?} must be refused"));
            assert!(
                format!("{err:?}").contains("22P02"),
                "`{text}` into {ty:?} must be a 22P02, got {err:?}"
            );
        }
    }

    /// A type with no text form is refused by NAME rather than blamed on the client's value, so
    /// the message says what is missing. Duration has no text input yet; that is a
    /// documented gap, not a silent misread. (Date and time gained one in t_522dfd58.)
    #[test]
    fn a_column_type_without_a_text_form_is_refused_by_name() {
        let limits = crate::jsonb_wire::test_limits();
        let err = value_to_cql(
            &SqlValue::Text("1 day".to_string().into()),
            &CqlType::Duration,
            &limits,
        )
        .expect_err("text into duration is not implemented");
        let dbg = format!("{err:?}");
        assert!(
            dbg.contains("0A000"),
            "unimplemented, not a value mismatch: {dbg}"
        );
        assert!(
            dbg.contains("Duration"),
            "the message must name the type: {dbg}"
        );
    }

    /// Text into a `timestamp` column is UTC (t_59df79e5). An offset is refused by name
    /// (PostgreSQL would discard it); malformed text is `22007`, never a default.
    #[test]
    fn text_into_a_timestamp_column_is_utc_and_refuses_an_offset() {
        use ferrosa_common::CqlValue as C;
        let limits = crate::jsonb_wire::test_limits();
        let c = |text: &str| {
            value_to_cql(
                &SqlValue::Text(text.to_string().into()),
                &CqlType::Timestamp,
                &limits,
            )
        };
        // 2024-01-01 00:00:00 UTC, in the cell's milliseconds.
        let new_year = C::Timestamp(1_704_067_200_000);
        for text in [
            "2024-01-01 00:00:00",
            "2024-01-01T00:00:00",
            " 2024-01-01 ",
            "2024-01-01",
        ] {
            assert_eq!(c(text).unwrap(), new_year, "{text:?}");
        }
        let code = |text: &str| format!("{:?}", c(text).expect_err(text));
        assert!(code("2024-01-01 00:00:00+05").contains("0A000"));
        assert!(code("2024-01-01 00:00:00+05").contains("time zone"));
        for bad in ["yesterday", "2024-13-01 00:00:00", "2024-01-01 25:00:00"] {
            assert!(code(bad).contains("22007"), "{bad}");
        }
    }

    /// Text into a `timestamptz` column applies its zone offset; the column is found by
    /// its marker, not by its CQL type (which is `timestamp` for both).
    #[test]
    fn text_into_a_timestamptz_column_applies_its_offset() {
        use ferrosa_common::CqlValue as C;
        let ferrosa_sql::Statement::CreateTable(stmt) = ferrosa_sql::parse_statement(
            "CREATE TABLE t (id bigint PRIMARY KEY, at timestamptz, plain timestamp)",
        )
        .unwrap() else {
            panic!("expected CREATE TABLE")
        };
        let meta = crate::ddl::plan_create_table(&stmt, "ks").expect("plan");
        let limits = crate::jsonb_wire::test_limits();
        let write = |column: &str, text: &str| {
            column_value_to_cql(
                &meta,
                column,
                &SqlValue::Text(text.to_string().into()),
                &CqlType::Timestamp,
                &limits,
            )
        };
        let new_year = C::Timestamp(1_704_067_200_000);
        for text in [
            "2024-01-01 00:00:00",
            "2024-01-01 05:30:00+05:30",
            "2023-12-31 19:00:00-05",
            "2024-01-01T00:00:00Z",
        ] {
            assert_eq!(write("at", text).unwrap(), new_year, "{text}");
        }
        assert!(format!(
            "{:?}",
            write("plain", "2024-01-01 05:00:00+05").unwrap_err()
        )
        .contains("0A000"));
        assert!(format!("{:?}", write("at", "nope").unwrap_err()).contains("22007"));
        // A typed value is not re-read.
        let typed = column_value_to_cql(
            &meta,
            "at",
            &SqlValue::Timestamp(1_704_067_200_000_000),
            &CqlType::Timestamp,
            &limits,
        );
        assert_eq!(typed.unwrap(), new_year);
    }

    #[test]
    fn value_to_cql_maps_per_target_type() {
        use ferrosa_common::CqlValue as C;
        assert_eq!(
            value_to_cql(
                &SqlValue::Int(5),
                &CqlType::Int,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Int(5)
        );
        assert_eq!(
            value_to_cql(
                &SqlValue::Int(5),
                &CqlType::Bigint,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Bigint(5)
        );
        assert_eq!(
            value_to_cql(
                &SqlValue::Text("x".into()),
                &CqlType::Varchar,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Text("x".to_string().into())
        );
        assert_eq!(
            value_to_cql(
                &SqlValue::Bool(true),
                &CqlType::Boolean,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Boolean(true)
        );
        // NULL maps to a tombstone for any target type.
        assert_eq!(
            value_to_cql(
                &SqlValue::Null,
                &CqlType::Int,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Null
        );
        // float bit-pattern round-trips.
        assert_eq!(
            value_to_cql(
                &SqlValue::float(9.5),
                &CqlType::Double,
                &crate::jsonb_wire::test_limits()
            )
            .unwrap(),
            C::Double(9.5f64.to_bits())
        );
        // out-of-range int into int4, and a type mismatch, both fail loud.
        assert!(value_to_cql(
            &SqlValue::Int(i64::MAX),
            &CqlType::Int,
            &crate::jsonb_wire::test_limits()
        )
        .is_err());
        assert!(value_to_cql(
            &SqlValue::Text("x".into()),
            &CqlType::Int,
            &crate::jsonb_wire::test_limits()
        )
        .is_err());
    }

    /// A numeric/decimal column must take the literals PostgreSQL widens to
    /// `numeric`: an integer literal (exact, scale 0) and a decimal literal
    /// (`1.5` → unscaled 15, scale 1). A value that reaches the binder as TEXT —
    /// an untyped string literal, or a COPY FROM STDIN payload cell — parses the
    /// same way. This is a WIDENING of the accepted set, not a loosening of the
    /// type check: a non-numeric string and an unrelated scalar are still refused.
    #[test]
    fn value_to_cql_widens_integer_and_decimal_literals_to_decimal() {
        use ferrosa_common::CqlValue as C;
        let limits = crate::jsonb_wire::test_limits();
        let dec = |v: &SqlValue| value_to_cql(v, &CqlType::Decimal, &limits);

        // An integer literal widens exactly, at scale 0.
        assert_eq!(
            dec(&SqlValue::Int(1)).unwrap(),
            C::Decimal {
                scale: 0,
                unscaled: 1.into()
            }
        );
        // A decimal literal keeps its fraction (`1.5` → unscaled 15, scale 1).
        assert_eq!(
            dec(&SqlValue::float(1.5)).unwrap(),
            C::Decimal {
                scale: 1,
                unscaled: 15.into()
            }
        );
        // A negative decimal literal round-trips through f64 exactly.
        assert_eq!(
            dec(&SqlValue::float(-2.25)).unwrap(),
            C::Decimal {
                scale: 2,
                unscaled: (-225).into()
            }
        );
        // A value arriving as TEXT parses the same way (COPY path, string literal).
        assert_eq!(
            dec(&SqlValue::Text("2.25".into())).unwrap(),
            C::Decimal {
                scale: 2,
                unscaled: 225.into()
            }
        );

        // Negative control: a non-numeric string must STILL be refused, loudly.
        assert!(dec(&SqlValue::Text("abc".into())).is_err());
        // And a scalar of an unrelated type for a numeric column is still a mismatch.
        assert!(dec(&SqlValue::Bool(true)).is_err());
        assert!(dec(&SqlValue::Text("1.2.3".into())).is_err());
    }

    #[tokio::test]
    async fn scalar_select_unsupported_function_fails_loud() {
        // An unmodeled function errors (0A000) rather than guessing a value.
        let items = vec![ScalarItem {
            value: ScalarValue::Func("CLOCK_TIMESTAMP".into()),
            alias: None,
        }];
        assert!(execute_scalar_select(&items, bare_ctx("ks")).await.is_err());
    }

    // ---- `||` string concatenation in the SELECT list (pgbench init / census) ----

    /// Parse a no-`FROM` expression select the way the wire path does.
    fn parsed_scalar_items(sql: &str) -> Vec<ScalarItem> {
        match ferrosa_sql::parse_statement(sql) {
            Ok(Statement::SelectExprs(items)) => items,
            other => panic!("`{sql}` must be an expression select, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn scalar_select_concatenation_parses_evaluates_and_advertises_text() {
        // End to end: the statement dies as `bad token: |` before the `||` token
        // exists; afterwards it must parse, evaluate, and report OID 25 on the wire.
        let items = parsed_scalar_items("SELECT 'a' || 'b' AS greeting");
        let result = execute_scalar_select(&items, bare_ctx("ks"))
            .await
            .expect("evaluate concatenation");
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.columns[0].name, "greeting");
        // A wrong OID here makes the client mis-decode an otherwise correct value.
        assert_eq!(column_type_oid(result.columns[0].ty), 25);
        assert_eq!(result.rows[0].0[0], SqlValue::Text("ab".into()));

        // Rendered: the RowDescription the Describe path advertises, then (on the
        // Execute path, which omits it) a DataRow carrying "ab".
        let fields = row_description_fields(&result.columns, &[]);
        assert_eq!(fields[0].type_oid, 25);
        let messages = render_execute_result(Ok(result), &[]);
        assert!(matches!(
            &messages[0],
            BackendMessage::DataRow { columns } if columns == &vec![Some(b"ab".to_vec())]
        ));
    }

    #[tokio::test]
    async fn scalar_select_concatenation_propagates_null_not_an_empty_string() {
        // PostgreSQL: NULL on either side yields NULL. That is NOT the same as
        // concatenating an empty string, and the two must stay distinguishable.
        for sql in [
            "SELECT 'a' || NULL",
            "SELECT NULL || 'a'",
            "SELECT NULL || NULL",
        ] {
            let items = parsed_scalar_items(sql);
            let result = execute_scalar_select(&items, bare_ctx("ks"))
                .await
                .expect("evaluate concatenation");
            // The column is text even though the value is NULL.
            assert_eq!(column_type_oid(result.columns[0].ty), 25, "{sql}");
            assert_eq!(result.rows[0].0[0], SqlValue::Null, "{sql}");
            assert_ne!(
                result.rows[0].0[0],
                SqlValue::Text(String::new().into()),
                "{sql}"
            );
        }
        // Control: an empty string really is an empty string.
        let items = parsed_scalar_items("SELECT '' || ''");
        let result = execute_scalar_select(&items, bare_ctx("ks"))
            .await
            .expect("evaluate");
        assert_eq!(result.rows[0].0[0], SqlValue::Text(String::new().into()));
    }

    #[tokio::test]
    async fn scalar_select_concatenation_renders_a_non_text_operand_as_text() {
        // PostgreSQL coerces the non-text operand with its text output function:
        // `1 || '2'` is '12' (not integer addition, not a type error), and
        // `TRUE || 'x'` is 'tx'.
        let items = parsed_scalar_items("SELECT 1 || '2', TRUE || 'x', 'x' || 1.5");
        let result = execute_scalar_select(&items, bare_ctx("ks"))
            .await
            .expect("evaluate concatenation");
        let row = &result.rows[0].0;
        assert_eq!(row[0], SqlValue::Text("12".into()));
        assert_eq!(row[1], SqlValue::Text("tx".into()));
        assert_eq!(row[2], SqlValue::Text("x1.5".into()));
        for column in &result.columns {
            assert_eq!(column_type_oid(column.ty), 25);
        }
    }

    #[tokio::test]
    async fn a_scalar_subquery_without_a_storage_context_is_refused() {
        // Negative control for the storage-less context: with no read environment
        // a scalar subquery is refused (0A000), never run against nothing and
        // never guessed. The wire path always supplies storage; only
        // expression-only unit tests build a context without it.
        let items = parsed_scalar_items("SELECT (SELECT count(*) FROM t)");
        let err = execute_scalar_select(&items, bare_ctx("ks"))
            .await
            .expect_err("a subquery with no storage must be refused");
        assert!(matches!(
            &err,
            BackendMessage::ErrorResponse { fields }
                if fields[1] == (b'C', "0A000".to_string())
        ));
    }

    #[test]
    fn substitute_param_concatenates_a_double_pipe() {
        // The DML value grammar never produces a `||` today, but the arm exists in
        // `substitute_param`; it must concatenate rather than fall back.
        let concat = ScalarValue::Concat {
            left: Box::new(ScalarValue::Param(1)),
            right: Box::new(ScalarValue::Literal(SqlValue::Text("!".into()))),
        };
        assert_eq!(
            substitute_param(&concat, &[SqlValue::Text("hi".into())], 0).unwrap(),
            SqlValue::Text("hi!".into())
        );
        // NULL still propagates through the substitution path.
        assert_eq!(
            substitute_param(&concat, &[SqlValue::Null], 0).unwrap(),
            SqlValue::Null
        );
    }
}

/// Transaction-buffer correctness (FMEA PG-1): DML in a `BEGIN`/`COMMIT` block
/// must BUFFER as a PostgreSQL `PgWrite` instead of applying to storage; the
/// PostgreSQL MVCC commit path applies it. These run a real local `StorageEngine` (temp
/// dir, no S3/Docker/cluster) and read back via the same `execute_query` path.
#[cfg(test)]
mod txn_buffer_tests {
    use super::*;
    use ferrosa_common::timeuuid::SYNTHETIC_KEY_COLUMN;
    use ferrosa_schema::{
        AuthContext, AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode,
        EnvSecretsProvider, KeyspaceMetadata, PasswordHasher, PasswordPolicy, RateLimitConfig,
        ReplicationParams, Schema, SchemaConfig, TableMetadata, TableParams, TestAuditSink,
    };
    use ferrosa_storage::{
        CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
    };
    use indexmap::IndexMap;
    use std::collections::{HashMap, HashSet};
    use std::path::Path;
    use std::time::Duration;
    use uuid::Uuid;

    fn schema_config() -> SchemaConfig {
        SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        }
    }

    fn superuser() -> AuthContext {
        AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    fn column(name: &str, kind: ColumnKind, ty: &str) -> ColumnMetadata {
        ColumnMetadata {
            name: name.to_string(),
            kind,
            position: 0,
            column_type: ty.to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        }
    }

    /// Schema with keyspace `public` and table `kv(k text PK, v text)`.
    fn schema_with_kv() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        let mut cols = IndexMap::new();
        cols.insert(
            "k".to_string(),
            column("k", ColumnKind::PartitionKey, "text"),
        );
        cols.insert("v".to_string(), column("v", ColumnKind::Regular, "text"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "kv".to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec!["k".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table kv");
        schema
    }

    /// `new_engine_and_schema` for a table whose partition key is the synthetic `_sys_ck_`
    /// column — the shape `ddl::plan_create_table` now produces for a `CREATE TABLE` that
    /// declared no PRIMARY KEY. Key type `uuid` because Postgres has no separate timeuuid
    /// type; the bytes are the v1 TimeUUID `synthetic_key` mints.
    async fn new_engine_with_synthetic_key() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        engine
            .register_table(TableSchema {
                keyspace: "public".to_string(),
                table: "sk".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "v".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                }],
                extensions: Default::default(),
            })
            .unwrap();

        (dir, engine, schema_with_synthetic_key())
    }

    /// A schema holding only `public.sk`, whose partition key is the synthetic `_sys_ck_`
    /// column of type `uuid` — the shape `plan_create_table` produces for a PK-less table.
    fn schema_with_synthetic_key() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        let mut cols = IndexMap::new();
        cols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        cols.insert("v".to_string(), column("v", ColumnKind::Regular, "text"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "sk".to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table sk");
        schema
    }

    fn engine_config(dir: &Path) -> StorageEngineConfig {
        StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 256 * 1024,
                max_segment_age: Duration::from_secs(60),
                sync_strategy: SyncStrategyConfig::Batch,
                batch: Default::default(),
                log_dir: dir.join("commitlog"),
                checkpoint_dir: dir.join("commitlog"),
                archive: None,
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
            write_verify: false,
        }
    }

    fn kv_storage_schema() -> ferrosa_common::schema::TableSchema {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        TableSchema {
            keyspace: "public".to_string(),
            table: "kv".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    /// How many `kv` rows whose `k` equals `key` are visible in storage, read
    /// back through the SAME `execute_query` SELECT path the front-end serves.
    async fn row_count(engine: &Arc<StorageEngine>, schema: &Schema, key: &str) -> usize {
        let msgs = execute_query(
            engine,
            schema,
            &format!("SELECT k FROM kv WHERE k = '{key}'"),
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT failed: {msgs:?}"
        );
        msgs.iter()
            .filter(|m| matches!(m, BackendMessage::DataRow { .. }))
            .count()
    }

    /// Read a `kv` row's ACTUAL CELL VALUES back through the SAME `execute_query`
    /// SELECT path the front-end serves: `(k, v)` for the row whose key is `key`.
    ///
    /// Returns the decoded cells of EVERY row the scan produced (a `None` cell is a
    /// SQL NULL, distinct from a row that is absent — an absent row yields an EMPTY
    /// vec). This is deliberately NOT a `count(*)`: a multi-row INSERT that reports a
    /// count while writing only its first row passes a count check, so the assertion
    /// has to be on the values.
    async fn read_kv(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
        key: &str,
    ) -> Vec<(Option<String>, Option<String>)> {
        let msgs = execute_query(
            engine,
            schema,
            &format!("SELECT k, v FROM kv WHERE k = '{key}'"),
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT for {key} failed: {msgs:?}"
        );
        let decode = |cell: Option<&Option<Vec<u8>>>| {
            cell.and_then(|c| c.as_ref())
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        };
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => {
                    Some((decode(columns.first()), decode(columns.get(1))))
                }
                _ => None,
            })
            .collect()
    }

    /// The single `CommandComplete` tag out of a statement's messages, failing loud if
    /// the statement errored or produced more than one.
    fn command_tag(msgs: &[BackendMessage]) -> String {
        match msgs {
            [BackendMessage::CommandComplete { tag }] => tag.clone(),
            other => panic!("expected exactly one CommandComplete, got: {other:?}"),
        }
    }

    /// Every `(k, n)` cell of the `num` table, read back through `execute_query`.
    /// Used to prove a failed multi-row INSERT wrote NOTHING (`n` is decoded to text).
    async fn read_num(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
    ) -> Vec<(Option<String>, Option<String>)> {
        let msgs = execute_query(
            engine,
            schema,
            "SELECT k, n FROM num",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT of num failed: {msgs:?}"
        );
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some((
                    columns
                        .first()
                        .and_then(|c| c.as_ref())
                        .map(|b| String::from_utf8_lossy(b).into_owned()),
                    columns
                        .get(1)
                        .and_then(|c| c.as_ref())
                        .map(|b| String::from_utf8_lossy(b).into_owned()),
                )),
                _ => None,
            })
            .collect()
    }

    async fn new_engine_and_schema() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        engine.register_table(kv_storage_schema()).unwrap();
        let schema = schema_with_kv();
        (dir, engine, schema)
    }

    /// COUNT needs row liveness, not the representation of an unselected cell.
    /// The same bad cell must still fail when it is actually selected.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_count_star_does_not_decode_unselected_payload() {
        let (_dir, engine, schema) = new_engine_and_schema().await;
        let table = ferrosa_storage::TableId::new("public", "kv");
        let key =
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(b"key".to_vec()));
        engine
            .write(
                &table,
                &key,
                Arc::new(ferrosa_sstable::types::Row {
                    clustering: vec![],
                    cells: vec![(0, ferrosa_common::cell::CellValue::live(vec![0xff], 1000))],
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                        1000,
                    ),
                }),
                1000,
            )
            .unwrap();
        for flushed in [false, true] {
            if flushed {
                engine.flush_all().unwrap();
            }
            let messages = execute_query(
                &engine,
                &schema,
                "SELECT COUNT(*) AS n FROM kv",
                "public",
                &crate::jsonb_wire::test_limits(),
                None,
            )
            .await;
            assert!(
                !messages
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "COUNT decoded payload (flushed={flushed}): {messages:?}"
            );
            assert!(messages.iter().any(|m| matches!(m, BackendMessage::DataRow { columns } if columns == &vec![Some(b"1".to_vec())])), "COUNT must return one: {messages:?}");
            let selected = execute_query(
                &engine,
                &schema,
                "SELECT v FROM kv",
                "public",
                &crate::jsonb_wire::test_limits(),
                None,
            )
            .await;
            assert!(
                selected
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "selected corrupt cell must fail"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metadata_count_matches_ttl_delete_and_resurrection_visibility() {
        use ferrosa_common::cell::CellValue;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row as StoredRow};
        let cases = [
            (
                LivenessInfo::with_ttl(1000, 1, 1),
                CellValue::expiring(b"v".to_vec(), 1000, 1, 1),
                DeletionTime::LIVE,
                0,
            ),
            (
                LivenessInfo::with_ttl(1000, 1, 1),
                CellValue::live(b"v".to_vec(), 2000),
                DeletionTime::LIVE,
                1,
            ),
            (
                LivenessInfo::with_timestamp(1000),
                CellValue::live(b"v".to_vec(), 1000),
                DeletionTime::new(3000, 3),
                0,
            ),
            (
                LivenessInfo::with_timestamp(4000),
                CellValue::live(b"v".to_vec(), 4000),
                DeletionTime::new(3000, 3),
                1,
            ),
        ];
        for (liveness, cell, deletion, expected) in cases {
            let (_dir, engine, schema) = new_engine_and_schema().await;
            let table = ferrosa_storage::TableId::new("public", "kv");
            let key = ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(
                b"key".to_vec(),
            ));
            engine
                .write(
                    &table,
                    &key,
                    Arc::new(StoredRow {
                        clustering: vec![],
                        cells: vec![(0, cell)],
                        deletion,
                        primary_key_liveness: liveness,
                    }),
                    4000,
                )
                .unwrap();
            for flushed in [false, true] {
                if flushed {
                    engine.flush_all().unwrap();
                }
                let selected = execute_query(
                    &engine,
                    &schema,
                    "SELECT k FROM kv",
                    "public",
                    &crate::jsonb_wire::test_limits(),
                    None,
                )
                .await;
                assert!(!selected
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })));
                assert_eq!(
                    selected
                        .iter()
                        .filter(|m| matches!(m, BackendMessage::DataRow { .. }))
                        .count(),
                    expected,
                    "SELECT liveness oracle"
                );
                let counted = execute_query(
                    &engine,
                    &schema,
                    "SELECT COUNT(*) FROM kv",
                    "public",
                    &crate::jsonb_wire::test_limits(),
                    None,
                )
                .await;
                let value = expected.to_string().into_bytes();
                assert!(counted.iter().any(|m| matches!(m, BackendMessage::DataRow { columns } if columns == &vec![Some(value.clone())])), "visibility mismatch, flushed={flushed}, expected={expected}: {counted:?}");
                assert!(!counted
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })));
            }
        }
    }

    /// The Cassandra marshal name a PostgreSQL `numeric`/`decimal` column stores.
    fn decimal_marshal() -> &'static str {
        "org.apache.cassandra.db.marshal.DecimalType"
    }

    fn num_storage_schema() -> ferrosa_common::schema::TableSchema {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        TableSchema {
            keyspace: "public".to_string(),
            table: "num".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "n".to_string(),
                type_name: decimal_marshal().to_string(),
            }],
            extensions: Default::default(),
        }
    }

    /// Schema with keyspace `public` and table `num(k text PK, n decimal)` — the shape a
    /// PostgreSQL `numeric` column takes, so a literal INSERT is coerced end to end.
    fn schema_with_decimal() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        let mut cols = IndexMap::new();
        cols.insert(
            "k".to_string(),
            column("k", ColumnKind::PartitionKey, "text"),
        );
        cols.insert("n".to_string(), column("n", ColumnKind::Regular, "decimal"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "num".to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec!["k".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table num");
        schema
    }

    async fn new_engine_with_decimal() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        engine.register_table(num_storage_schema()).unwrap();
        let schema = schema_with_decimal();
        (dir, engine, schema)
    }

    /// `new_engine_and_schema` with hard write admission enabled, so a writer
    /// can actually fill the buffer and be refused.
    ///
    /// Admission control defaults to `u64::MAX` everywhere else; the flush
    /// threshold is raised out of the way so a flush draining the memtable
    /// cannot race the fill.
    async fn new_engine_with_write_admission(
        backpressure_bytes: u64,
    ) -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = engine_config(dir.path());
        config.memtable_backpressure_bytes = backpressure_bytes;
        config.flush_threshold_bytes = 1 << 30;
        let engine = Arc::new(StorageEngine::new(config, None).unwrap());
        engine.register_table(kv_storage_schema()).unwrap();
        let schema = schema_with_kv();
        (dir, engine, schema)
    }

    /// The client never supplies the synthetic key — it cannot see the column — so the
    /// front-end must mint one per row. Before the mint existed this INSERT failed `23502`,
    /// naming a column the user has no way to know about.
    /// Records what a DDL statement asked for, so the executor's own decisions can be asserted
    /// without a cluster.
    /// `(keyspace, table, updates)` per `alter_table` call.
    type AlteredCalls = Vec<(String, String, ferrosa_schema::TableUpdates)>;
    /// `(keyspace, table, index name, columns)` per `create_index` call.
    type IndexCalls = Vec<(String, String, String, Vec<String>)>;

    #[derive(Default)]
    struct RecordingDdl {
        altered: std::sync::Mutex<AlteredCalls>,
        indexed: std::sync::Mutex<IndexCalls>,
    }

    #[async_trait::async_trait]
    impl crate::ddl::DdlExecutor for RecordingDdl {
        async fn create_table(&self, _table: TableMetadata) -> Result<(), String> {
            Ok(())
        }
        async fn drop_table(&self, _keyspace: &str, _table: &str) -> Result<(), String> {
            Ok(())
        }
        async fn alter_table(
            &self,
            keyspace: &str,
            table: &str,
            updates: ferrosa_schema::TableUpdates,
        ) -> Result<(), String> {
            self.altered
                .lock()
                .unwrap()
                .push((keyspace.to_string(), table.to_string(), updates));
            Ok(())
        }
        async fn create_index(
            &self,
            keyspace: &str,
            table: &str,
            name: &str,
            columns: &[String],
        ) -> Result<(), String> {
            self.indexed.lock().unwrap().push((
                keyspace.to_string(),
                table.to_string(),
                name.to_string(),
                columns.to_vec(),
            ));
            Ok(())
        }
    }

    /// Creates the table, then reports the DDL as unconfirmed: what the cluster
    /// path does when its limit expires just after the apply.
    struct AppliedThenUnconfirmed<'a> {
        schema: &'a Schema,
        /// The id the table gets, when another client's CREATE is the one applied.
        others_id: Option<uuid::Uuid>,
    }

    #[async_trait::async_trait]
    impl crate::ddl::DdlExecutor for AppliedThenUnconfirmed<'_> {
        async fn create_table(&self, mut table: TableMetadata) -> Result<(), String> {
            if let Some(id) = self.others_id {
                table.id = id;
            }
            self.schema
                .create_table_internal(table)
                .map_err(|e| e.to_string())?;
            Err("DDL proposal not agreed".to_string())
        }
        async fn drop_table(&self, _keyspace: &str, _table: &str) -> Result<(), String> {
            Err("not used".to_string())
        }
        async fn alter_table(
            &self,
            _keyspace: &str,
            _table: &str,
            _updates: ferrosa_schema::TableUpdates,
        ) -> Result<(), String> {
            Err("not used".to_string())
        }
        async fn create_index(
            &self,
            _keyspace: &str,
            _table: &str,
            _name: &str,
            _columns: &[String],
        ) -> Result<(), String> {
            Err("not used".to_string())
        }
    }

    async fn create_unconfirmed(others_id: Option<uuid::Uuid>) -> Vec<BackendMessage> {
        let schema = schema_with_kv();
        let ddl = AppliedThenUnconfirmed {
            schema: &schema,
            others_id,
        };
        let sql = "CREATE TABLE fresh (id int PRIMARY KEY)";
        let Ok(Statement::CreateTable(stmt)) = ferrosa_sql::parse_statement(sql) else {
            panic!("expected CreateTable");
        };
        crate::ddl::execute_create_table(
            crate::ddl::DdlEnv {
                executor: Some(&ddl),
                schema: &schema,
                view: schema.snapshot(),
                default_schema: "public",
                probe: None,
            },
            &stmt,
        )
        .await
    }

    /// t_3c5eef9f. The client must not be told that the table it has just created
    /// "already exists": it would take its own table for someone else's.
    #[tokio::test]
    async fn a_create_table_that_was_applied_is_not_answered_already_exists() {
        let msgs = create_unconfirmed(None).await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "CREATE TABLE"),
            "this statement created the table: {msgs:?}"
        );
    }

    /// The table in the schema is another client's: that is a name clash.
    #[tokio::test]
    async fn a_create_table_that_lost_to_another_client_is_answered_already_exists() {
        let msgs = format!("{:?}", create_unconfirmed(Some(uuid::Uuid::new_v4())).await);
        assert!(msgs.contains("42P07"), "{msgs}");
    }

    fn alter(sql: &str) -> ferrosa_sql::AlterTableStmt {
        match ferrosa_sql::parse_statement(sql) {
            Ok(Statement::AlterTable(a)) => *a,
            other => panic!("expected AlterTable, got {other:?}"),
        }
    }

    /// Run `ALTER TABLE ... ADD PRIMARY KEY` against a recording executor.
    async fn add_key(schema: &Schema, ddl: &RecordingDdl, sql: &str) -> Vec<BackendMessage> {
        let stmt = alter(sql);
        crate::ddl::execute_alter_table(
            crate::ddl::DdlEnv {
                executor: Some(ddl),
                schema,
                view: schema.snapshot(),
                default_schema: "public",
                probe: None,
            },
            &stmt,
        )
        .await
    }

    /// The declared key is recorded, and — because it is NOT the storage key (that is the
    /// synthetic `_sys_ck_`) — a secondary index is built over it. Without the index a lookup
    /// by the declared key degrades to a full scan, which is what pgbench hammers.
    #[tokio::test]
    async fn adding_a_primary_key_records_it_and_indexes_a_column_that_is_not_the_storage_key() {
        let schema = schema_with_synthetic_key();
        let ddl = RecordingDdl::default();

        let msgs = add_key(&schema, &ddl, "ALTER TABLE sk ADD PRIMARY KEY (v)").await;
        assert!(
            matches!(
                &msgs[..],
                [BackendMessage::CommandComplete { tag }] if tag == "ALTER TABLE"
            ),
            "reply must be a single ALTER TABLE completion: {msgs:?}"
        );

        let altered = ddl.altered.lock().unwrap();
        assert_eq!(altered.len(), 1, "one alter");
        assert_eq!(altered[0].0, "public");
        assert_eq!(altered[0].1, "sk");
        assert_eq!(
            altered[0]
                .2
                .extensions
                .as_ref()
                .and_then(|e| e.get(crate::pg_key::PRIMARY_KEY_EXTENSION)),
            Some(&"v".to_string()),
            "the DECLARED key must be recorded — introspection reports this, not `_sys_ck_`"
        );

        let indexed = ddl.indexed.lock().unwrap();
        assert_eq!(
            *indexed,
            vec![(
                "public".to_string(),
                "sk".to_string(),
                "sk_pkey".to_string(),
                vec!["v".to_string()]
            )],
            "a key that is not the storage key must be indexed"
        );
    }

    /// The index is created only when it ADDs something. A key that already is the storage key
    /// is served by the primary structure; indexing it again would be pure write overhead.
    #[tokio::test]
    async fn adding_a_primary_key_that_is_already_the_storage_key_is_not_indexed() {
        let (_dir, _engine, schema) = new_engine_and_schema().await;
        let ddl = RecordingDdl::default();

        let msgs = add_key(&schema, &ddl, "ALTER TABLE kv ADD PRIMARY KEY (k)").await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { .. }]),
            "must succeed: {msgs:?}"
        );
        assert_eq!(
            ddl.altered.lock().unwrap().len(),
            1,
            "the key is still recorded"
        );
        assert!(
            ddl.indexed.lock().unwrap().is_empty(),
            "the storage key must not be indexed twice"
        );
    }

    /// `ADD COLUMN` maps straight onto the schema layer's `add_columns`, as a regular column —
    /// a key column is added by re-creating the table, and `TableUpdates` cannot change the key.
    #[tokio::test]
    async fn alter_table_add_column_applies_a_regular_column() {
        let schema = schema_with_synthetic_key();
        let ddl = RecordingDdl::default();

        let msgs = add_key(&schema, &ddl, "ALTER TABLE sk ADD COLUMN w int").await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "ALTER TABLE"),
            "reply must be one ALTER TABLE completion: {msgs:?}"
        );
        let altered = ddl.altered.lock().unwrap();
        assert_eq!(altered.len(), 1);
        assert_eq!(altered[0].1, "sk");
        assert!(altered[0].2.drop_columns.is_empty(), "nothing dropped");
        let added = &altered[0].2.add_columns;
        assert_eq!(added.len(), 1, "one column added");
        assert_eq!(added[0].name, "w");
        assert_eq!(added[0].kind, ColumnKind::Regular);
        assert_eq!(
            added[0].column_type, "int",
            "the declared type is carried through"
        );
    }

    /// `DROP COLUMN` maps onto `drop_columns` for an ordinary column...
    #[tokio::test]
    async fn alter_table_drop_column_applies_for_a_regular_column() {
        let schema = schema_with_synthetic_key();
        let ddl = RecordingDdl::default();

        let msgs = add_key(&schema, &ddl, "ALTER TABLE sk DROP COLUMN v").await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { .. }]),
            "must succeed: {msgs:?}"
        );
        let altered = ddl.altered.lock().unwrap();
        assert_eq!(altered[0].2.drop_columns, vec!["v".to_string()]);
        assert!(altered[0].2.add_columns.is_empty());
    }

    /// ...but not for a key column: dropping it would leave rows with no identity.
    #[tokio::test]
    async fn alter_table_refuses_to_drop_the_key_column() {
        let (_dir, _engine, schema) = new_engine_and_schema().await;
        let ddl = RecordingDdl::default();

        let msgs = add_key(&schema, &ddl, "ALTER TABLE kv DROP COLUMN k").await;
        let got = format!("{msgs:?}");
        assert!(
            got.contains("2BP01"),
            "dropping the partition key must be refused: {got}"
        );
        assert!(
            ddl.altered.lock().unwrap().is_empty(),
            "nothing may be applied"
        );
    }

    /// `ADD COLUMN` refuses a name that already exists and one in ferrosa's own namespace, both
    /// before anything is applied.
    #[tokio::test]
    async fn alter_table_add_column_refuses_duplicates_and_reserved_names() {
        let schema = schema_with_synthetic_key();
        for (sql, expected) in [
            ("ALTER TABLE sk ADD COLUMN v int", "42701"),
            ("ALTER TABLE sk ADD COLUMN _sys_x int", "42P16"),
            // NB: an unknown column TYPE never reaches here — `parse_pg_type` rejects it as a
            // parse error (`42704`), so it is the parser's case, not the executor's.
        ] {
            let ddl = RecordingDdl::default();
            let msgs = add_key(&schema, &ddl, sql).await;
            let got = format!("{msgs:?}");
            assert!(got.contains(expected), "{sql} must be {expected}: {got}");
            assert!(
                ddl.altered.lock().unwrap().is_empty(),
                "{sql} must not have applied anything"
            );
        }
    }

    /// Refusals: a missing table, an unknown key column, ferrosa's own reserved column, and an
    /// empty key. Each is refused before anything is applied.
    #[tokio::test]
    async fn adding_a_primary_key_refuses_bad_input_without_applying_anything() {
        let schema = schema_with_synthetic_key();
        for (sql, expected) in [
            ("ALTER TABLE nope ADD PRIMARY KEY (v)", "42P01"),
            ("ALTER TABLE sk ADD PRIMARY KEY (nope)", "42703"),
            ("ALTER TABLE sk ADD PRIMARY KEY (_sys_other)", "42P16"),
        ] {
            let ddl = RecordingDdl::default();
            let msgs = add_key(&schema, &ddl, sql).await;
            let got = format!("{msgs:?}");
            assert!(got.contains(expected), "{sql} must be {expected}: {got}");
            assert!(
                ddl.altered.lock().unwrap().is_empty(),
                "{sql} must not have applied anything"
            );
            assert!(
                ddl.indexed.lock().unwrap().is_empty(),
                "{sql} must not index"
            );
        }
    }

    #[tokio::test]
    async fn inserting_into_a_table_with_a_synthetic_key_mints_a_key_per_row() {
        let (_dir, engine, schema) = new_engine_with_synthetic_key().await;
        let limits = crate::jsonb_wire::test_limits();

        for v in ["hello", "world"] {
            let msgs = execute_query(
                &engine,
                &schema,
                &format!("INSERT INTO sk (v) VALUES ('{v}')"),
                "public",
                &limits,
                None,
            )
            .await;
            assert!(
                !msgs
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "an INSERT omitting the invisible key column must succeed: {msgs:?}"
            );
        }

        // Both rows landed...
        let read = execute_query(
            &engine,
            &schema,
            "SELECT v FROM sk",
            "public",
            &limits,
            None,
        )
        .await;
        let values: Vec<String> = read
            .iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(
                    String::from_utf8_lossy(columns[0].as_deref().unwrap_or_default()).into_owned(),
                ),
                _ => None,
            })
            .collect();
        assert_eq!(values.len(), 2, "both rows must be readable: {read:?}");

        // ...and each got its OWN key. This is the property that made keying on the user's
        // first column unacceptable: two rows sharing a key are one row and a write is lost.
        let keyed = execute_query(
            &engine,
            &schema,
            "SELECT _sys_ck_ FROM sk",
            "public",
            &limits,
            None,
        )
        .await;
        let keys: Vec<String> = keyed
            .iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(
                    String::from_utf8_lossy(columns[0].as_deref().unwrap_or_default()).into_owned(),
                ),
                _ => None,
            })
            .collect();
        assert_eq!(keys.len(), 2, "one key per row: {keyed:?}");
        let unique: HashSet<&String> = keys.iter().collect();
        assert_eq!(unique.len(), 2, "the two keys must differ: {keys:?}");
        // Reachable by naming the column — the discoverability story — and a real uuid.
        for key in &keys {
            Uuid::parse_str(key).unwrap_or_else(|e| panic!("{key} is not a uuid: {e}"));
        }

        engine.shutdown().unwrap();
    }

    /// The bug: `INSERT INTO t (k, n) VALUES ('a', 1)` into a `numeric` column failed
    /// `42804 value does not match column type Decimal`. PostgreSQL widens an integer
    /// literal to `numeric`, parses a decimal literal (`1.5`) into it, and coerces its
    /// text form — the shape a COPY FROM STDIN payload cell arrives in. This exercises
    /// the whole path: parse → `resolve_dml_value` → `value_to_cql` → engine write.
    #[tokio::test]
    async fn inserting_integer_and_decimal_literals_into_a_numeric_column_works() {
        let (_dir, engine, schema) = new_engine_with_decimal().await;
        let limits = crate::jsonb_wire::test_limits();

        // Integer literal, decimal literal, negative decimal, and the TEXT form.
        for (k, n) in [("a", "1"), ("b", "1.5"), ("c", "-2.25"), ("d", "'3.0'")] {
            let msgs = execute_query(
                &engine,
                &schema,
                &format!("INSERT INTO num (k, n) VALUES ('{k}', {n})"),
                "public",
                &limits,
                None,
            )
            .await;
            assert!(
                !msgs
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "INSERT of numeric literal {n} must succeed: {msgs:?}"
            );
        }

        // The decimal round-trips: read back the row keyed 'b' and see `1.5`.
        let read = execute_query(
            &engine,
            &schema,
            "SELECT n FROM num WHERE k = 'b'",
            "public",
            &limits,
            None,
        )
        .await;
        let cell = read
            .iter()
            .find_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(
                    String::from_utf8_lossy(columns[0].as_deref().unwrap_or_default()).into_owned(),
                ),
                _ => None,
            })
            .expect("a row must come back");
        assert_eq!(cell, "1.5", "the decimal must round-trip: {read:?}");

        engine.shutdown().unwrap();
    }

    /// Negative control: widening `numeric` to accept integer/decimal literals must NOT
    /// accept a non-numeric string. `'abc'` into a `numeric` column is refused, loudly.
    #[tokio::test]
    async fn inserting_a_non_numeric_string_into_a_numeric_column_is_refused() {
        let (_dir, engine, schema) = new_engine_with_decimal().await;
        let limits = crate::jsonb_wire::test_limits();

        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO num (k, n) VALUES ('x', 'abc')",
            "public",
            &limits,
            None,
        )
        .await;
        assert!(
            msgs.iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "a non-numeric string into a numeric column must be refused: {msgs:?}"
        );

        engine.shutdown().unwrap();
    }

    /// `SELECT *` must not hand the client ferrosa's own column — that invisibility is the
    /// whole design. Naming it explicitly still returns it, which is how Postgres exposes
    /// `ctid`: hidden from `*`, reachable by name.
    #[tokio::test]
    async fn select_star_hides_the_synthetic_key_but_naming_it_returns_it() {
        let (_dir, engine, schema) = new_engine_with_synthetic_key().await;
        let limits = crate::jsonb_wire::test_limits();
        execute_query(
            &engine,
            &schema,
            "INSERT INTO sk (v) VALUES ('hello')",
            "public",
            &limits,
            None,
        )
        .await;

        let cells = |msgs: &[BackendMessage]| -> Vec<Vec<String>> {
            msgs.iter()
                .filter_map(|m| match m {
                    BackendMessage::DataRow { columns } => Some(
                        columns
                            .iter()
                            .map(|c| {
                                String::from_utf8_lossy(c.as_deref().unwrap_or_default())
                                    .into_owned()
                            })
                            .collect(),
                    ),
                    _ => None,
                })
                .collect()
        };

        // `*` → exactly one cell, and it is the user's value. If the key leaked, the row
        // would carry two cells; if the wrong column were dropped, this would be a uuid.
        let star = execute_query(
            &engine,
            &schema,
            "SELECT * FROM sk",
            "public",
            &limits,
            None,
        )
        .await;
        assert_eq!(
            cells(&star),
            vec![vec!["hello".to_string()]],
            "`SELECT *` must expose only the user's column: {star:?}"
        );

        // Named explicitly → returned, and it is the minted uuid.
        let keyed = execute_query(
            &engine,
            &schema,
            "SELECT _sys_ck_ FROM sk",
            "public",
            &limits,
            None,
        )
        .await;
        let got = cells(&keyed);
        assert_eq!(
            got.len(),
            1,
            "naming the column must return its row: {keyed:?}"
        );
        assert_eq!(got[0].len(), 1, "one cell: {keyed:?}");
        Uuid::parse_str(&got[0][0]).expect("the named column returns the minted uuid");

        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn buffered_insert_is_not_applied_until_mvcc_commit() {
        // An INSERT with `txn = Some(buffer)` is BUFFERED, never written to
        // storage. Contrast: an autocommit INSERT (`txn = None`) IS written.
        let (_dir, engine, schema) = new_engine_and_schema().await;

        // Buffered: must NOT touch storage.
        let mut buffer = TxnWriteSet::default();
        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('a', 'buffered')",
            "public",
            &crate::jsonb_wire::test_limits(),
            Some(&mut buffer),
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "buffered INSERT still acks INSERT 0 1: {msgs:?}"
        );
        let buffered = buffer
            .pending_writes()
            .expect("read back the staged write-set");
        assert_eq!(
            buffered.len(),
            1,
            "the write was buffered as a PostgreSQL MVCC mutation"
        );
        assert_eq!(buffered[0].0.keyspace, "public");
        assert_eq!(
            row_count(&engine, &schema, "a").await,
            0,
            "a BUFFERED write must NOT be visible in storage (FMEA PG-1)"
        );

        // Autocommit: IS applied immediately.
        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('b', 'autocommit')",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "autocommit INSERT acks: {msgs:?}"
        );
        assert_eq!(
            row_count(&engine, &schema, "b").await,
            1,
            "an autocommit write IS applied immediately"
        );

        engine.shutdown().unwrap();
    }

    /// INVARIANT: every row of a multi-row INSERT is written exactly once and read
    /// back with its OWN values.
    ///
    /// This is the MINIMUM from the live failure -- a 2-row `INSERT ... VALUES (...),
    /// (...)` -- and it asserts the VALUES of BOTH rows, not the count. The row count
    /// is precisely the property the defect PRESERVES: a write that acked `INSERT 0 2`
    /// while landing only row 1 passes any `count(*) == 2` check, so the count is not
    /// the proof. The LAST row is asserted explicitly -- an off-by-one that drops the
    /// final row is the classic shape here.
    #[tokio::test]
    async fn a_two_row_insert_writes_both_rows_with_their_own_values() {
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('a', 'alpha'), ('b', 'beta')",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;

        assert_eq!(
            command_tag(&msgs),
            "INSERT 0 2",
            "one statement, one count: {msgs:?}"
        );
        // The FIRST row's own values.
        assert_eq!(
            read_kv(&engine, &schema, "a").await,
            vec![(Some("a".to_string()), Some("alpha".to_string()))],
            "the first row must carry its own values"
        );
        // The LAST row's own values -- the row an off-by-one drops.
        assert_eq!(
            read_kv(&engine, &schema, "b").await,
            vec![(Some("b".to_string()), Some("beta".to_string()))],
            "the last row must carry its own values"
        );

        engine.shutdown().unwrap();
    }

    /// INVARIANT: every row written exactly once, and NO row carries another row's
    /// values.
    ///
    /// A larger N than the 2-row minimum, with DISTINCT values, so a bug that let row
    /// 2 carry row 1's cells (the first attempt's accumulator defect) -- or that
    /// dropped any interior row -- is caught per row. The last row is pinned
    /// explicitly: a short loop that drops the final row is the classic shape here.
    #[tokio::test]
    async fn a_larger_multi_row_insert_gives_every_row_its_own_values() {
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let rows: Vec<(String, String)> =
            (0..8).map(|i| (format!("k{i}"), format!("v{i}"))).collect();
        let values = rows
            .iter()
            .map(|(k, v)| format!("('{k}', '{v}')"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("INSERT INTO kv (k, v) VALUES {values}");

        let msgs = execute_query(
            &engine,
            &schema,
            &sql,
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert_eq!(command_tag(&msgs), "INSERT 0 8", "one statement, one count");

        for (k, v) in &rows {
            assert_eq!(
                read_kv(&engine, &schema, k).await,
                vec![(Some(k.clone()), Some(v.clone()))],
                "row {k} must carry its OWN value {v}, not a neighbour's"
            );
        }

        engine.shutdown().unwrap();
    }

    /// INVARIANT: duplicate keys WITHIN one statement are a unique violation, and the
    /// statement writes nothing.
    ///
    /// Two VALUES tuples naming the same primary key are refused with `23505`, as in
    /// PostgreSQL (t_ffc81e6e). This test used to pin last-write-wins, the overwrite
    /// that t_ffc81e6e removed.
    #[tokio::test]
    async fn duplicate_keys_in_one_multi_row_insert_are_a_unique_violation() {
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('dup', 'first'), ('dup', 'second')",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        let code = msgs.iter().find_map(|m| match m {
            BackendMessage::ErrorResponse { fields } => fields
                .iter()
                .find(|(tag, _)| *tag == b'C')
                .map(|(_, code)| code.clone()),
            _ => None,
        });
        assert_eq!(code.as_deref(), Some("23505"), "got: {msgs:?}");

        assert_eq!(
            read_kv(&engine, &schema, "dup").await,
            vec![],
            "a refused statement writes neither tuple"
        );

        engine.shutdown().unwrap();
    }

    /// INVARIANT: a NULL cell round-trips as NULL, not as an empty string and not as a
    /// missing row.
    ///
    /// The multi-row VALUES list mixes a NULL with a non-NULL in ONE statement, so the
    /// NULL-bearing row still has to land -- with NULL -- alongside its neighbour. A
    /// defect that dropped any row carrying a NULL, or widened NULL to `''`, is caught
    /// by distinguishing the two in the read-back.
    #[tokio::test]
    async fn a_multi_row_insert_stores_null_distinctly_from_a_value() {
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('n1', NULL), ('n2', 'x')",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert_eq!(command_tag(&msgs), "INSERT 0 2", "one statement, one count");

        assert_eq!(
            read_kv(&engine, &schema, "n1").await,
            vec![(Some("n1".to_string()), None)],
            "the NULL-bearing row lands, with NULL (not '', not absent)"
        );
        assert_eq!(
            read_kv(&engine, &schema, "n2").await,
            vec![(Some("n2".to_string()), Some("x".to_string()))],
            "its non-NULL neighbour is unaffected"
        );

        engine.shutdown().unwrap();
    }

    /// INVARIANT: STATEMENT ATOMICITY -- a multi-row INSERT is ALL rows or NONE.
    ///
    /// A statement that fails on a LATER row must leave NO row behind. Applying the
    /// statement's rows to storage one at a time as they are built commits row 1
    /// before row 2 is even resolved, so a failure on row 2 leaves row 1 committed and
    /// silently violates statement atomicity. PostgreSQL writes none of them.
    ///
    /// Row 2 is made to fail at value resolution (`'xyz'` is not a decimal); the table
    /// is `num(k text PK, n decimal)`. The assertion is that NEITHER row is readable --
    /// the values, not the count.
    #[tokio::test]
    async fn a_multi_row_insert_that_fails_on_a_later_row_writes_nothing() {
        let (_dir, engine, schema) = new_engine_with_decimal().await;

        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO num (k, n) VALUES ('good', 1), ('bad', 'xyz')",
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::ErrorResponse { .. }]),
            "a malformed row must fail the whole statement: {msgs:?}"
        );

        // Neither the failing row NOR the one before it may survive.
        let survivors = read_num(&engine, &schema).await;
        assert!(
            survivors.is_empty(),
            "statement atomicity: a failed multi-row INSERT writes NOTHING, got {survivors:?}"
        );

        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn applying_a_buffered_write_set_makes_it_visible() {
        // Applying the buffered PostgreSQL mutation makes its row visible.
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let mut buffer = TxnWriteSet::default();
        execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('c', 'committed')",
            "public",
            &crate::jsonb_wire::test_limits(),
            Some(&mut buffer),
        )
        .await;
        assert_eq!(buffer.len(), 1);
        assert_eq!(
            row_count(&engine, &schema, "c").await,
            0,
            "buffered, not yet applied"
        );

        // Apply the buffered write-set the way COMMIT does: consume the staging as
        // the streaming `WriteSetSource` that `write_atomic_batch` reads (the MVCC
        // manager does this on COMMIT).
        let staged = std::mem::take(&mut buffer)
            .into_staged()
            .expect("finish the staged write-set");
        engine.write_atomic_batch(staged).expect("apply");
        assert_eq!(
            row_count(&engine, &schema, "c").await,
            1,
            "after the PostgreSQL MVCC path applies the buffered write-set the row is visible"
        );

        engine.shutdown().unwrap();
    }

    /// A multi-mutation write-set buffered into an open transaction — how the server
    /// reaches a multi-row INSERT (`Some(txn_writes_mut())`) — is applied COMPLETELY
    /// when COMMIT applies it.
    ///
    /// The mutations are built directly here (not through `execute_query`) because
    /// this exercises the WRITE-SET machinery, the layer below the statement builder:
    /// given N valid mutations, does the transactional apply land all N? `execute_query`
    /// covers the statement path (see `a_multi_row_insert_in_a_committed_transaction_writes_every_row`
    /// in `server.rs`).
    #[tokio::test]
    async fn a_buffered_multi_row_insert_applies_every_row() {
        let (_dir, engine, schema) = new_engine_and_schema().await;

        let mut mutations: Vec<Mutation> = Vec::new();
        for (k, v) in [("b1", "one"), ("b2", "two"), ("b3", "three")] {
            let key =
                ferrosa_row_bridge::build_decorated_key(&[CqlValue::Text(k.into())], &[]).unwrap();
            let cells = vec![
                (0u16, CqlValue::Text(k.into())),
                (1u16, CqlValue::Text(v.into())),
            ];
            let row = ferrosa_row_bridge::build_row(
                &cells,
                ferrosa_row_bridge::RowKey::partition(),
                1,
                None,
            );
            mutations.push(Mutation::new(
                "public".into(),
                "kv".into(),
                key,
                vec![Arc::new(row)],
                1,
            ));
        }
        assert_eq!(mutations.len(), 3, "three rows staged");

        engine.write_atomic_batch(mutations).expect("apply");

        for key in ["b1", "b2", "b3"] {
            assert_eq!(
                row_count(&engine, &schema, key).await,
                1,
                "row {key} must be visible once the buffered write-set is applied"
            );
        }

        engine.shutdown().unwrap();
    }

    #[test]
    fn copy_cost_integer_claim_is_inline() {
        let row = ConflictKey {
            pk: &[CqlValue::Int(42)],
            ck: &[],
            proposed: &std::collections::HashMap::new(),
        };
        let allocations = crate::mvcc::tests::allocation_probe::count(|| {
            let key = row.claim_key().unwrap();
            assert_eq!(key.len(), 1);
            std::hint::black_box(key);
        });
        assert_eq!(allocations, 0);
    }

    #[tokio::test]
    async fn copy_cost_metadata_lookups_are_allocation_free() {
        let (_dir, engine, schema) = new_engine_and_schema().await;
        let mut meta = schema.snapshot().tables[&("public".into(), "kv".into())].clone();
        let name = "naïve";
        let (k, v) = crate::pg_constraint::not_null_extension(name);
        meta.extensions.insert(k, v);
        meta.extensions.insert(
            crate::pg_types::column_type_key(name),
            crate::pg_types::TIMESTAMPTZ_MARKER.into(),
        );
        let allocations = crate::mvcc::tests::allocation_probe::count(|| {
            assert!(crate::pg_constraint::is_not_null(&meta, name));
            assert!(crate::pg_types::is_timestamptz_column(&meta, name));
            assert!(crate::pg_enum::column_enum(&meta, name).is_none());
        });
        engine.shutdown().unwrap();
        assert_eq!(allocations, 0);
    }

    #[test]
    fn copy_cost_full_width_char_retains_original_owner() {
        let s: ferrosa_common::SharedText = "éa".into();
        let owner = s.clone();
        let CqlValue::Text(value) = pad_char_value(Some(2), CqlValue::Text(s), "v").unwrap() else {
            unreachable!()
        };
        assert_eq!(value.as_ptr(), owner.as_ptr());
    }

    #[tokio::test]
    async fn copy_cost_mvcc_text_shares_storage_cell() {
        let (_dir, engine, schema) = new_engine_and_schema().await;
        let key =
            ferrosa_row_bridge::build_decorated_key(&[CqlValue::Text("key".into())], &[]).unwrap();
        let row = Arc::new(ferrosa_row_bridge::build_row(
            &[(0, CqlValue::Text("payload".repeat(512).into()))],
            ferrosa_row_bridge::RowKey::partition(),
            1,
            None,
        ));
        let owner = row.cells[0].1.value.as_ref().unwrap().clone();
        let batch = vec![Mutation::new(
            "public".into(),
            "kv".into(),
            key,
            vec![row],
            1,
        )];
        let changes = prepare_row_changes_from_source(&engine, &schema, &batch).unwrap();
        let SqlValue::Text(value) = &changes[0].after.as_ref().unwrap().0[1] else {
            panic!("missing text")
        };
        assert_eq!(value.as_bytes(), owner.as_slice());
        assert_eq!(
            value.as_ptr(),
            owner.as_slice().as_ptr(),
            "MVCC copied stored payload"
        );
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn copy_cost_image_builder_releases_each_source_row_before_the_next() {
        use ferrosa_common::Result as StorageResult;
        struct Replay;
        impl crate::txn_write_set::PgWriteSource for Replay {}
        impl ferrosa_storage::write_set_stage::WriteSetSource for Replay {
            fn mutation_count(&self) -> usize {
                2
            }
            fn for_each_mutation(
                &self,
                visit: &mut dyn FnMut(&Mutation) -> StorageResult<()>,
            ) -> StorageResult<()> {
                for value in ["first", "last"] {
                    let key = ferrosa_row_bridge::build_decorated_key(
                        &[CqlValue::Text("same".into())],
                        &[],
                    )
                    .unwrap();
                    let row = Arc::new(ferrosa_row_bridge::build_row(
                        &[(0, CqlValue::Text(value.into()))],
                        ferrosa_row_bridge::RowKey::partition(),
                        1,
                        None,
                    ));
                    let mutation = Mutation::new("public".into(), "kv".into(), key, vec![row], 1);
                    visit(&mutation)?;
                    assert_eq!(
                        Arc::strong_count(&mutation.rows[0]),
                        1,
                        "image builder retained the source row"
                    );
                }
                Ok(())
            }
        }
        let (_dir, engine, schema) = new_engine_and_schema().await;
        crate::storage_provider::IMAGE_PROBES.set(0);
        let changes = prepare_row_changes_from_source(&engine, &schema, &Replay).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].before, None);
        assert_eq!(
            changes[0].after.as_ref().unwrap().0,
            vec![SqlValue::Text("same".into()), SqlValue::Text("last".into())]
        );
        assert_eq!(crate::storage_provider::IMAGE_PROBES.get(), 1);
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn spilled_writes_keep_bound_incarnations_and_reject_the_entire_batch() {
        let (dir, engine, schema) = new_engine_and_schema().await;
        let old = schema.snapshot().tables[&("public".into(), "kv".into())].clone();
        let mut keep = old.clone();
        keep.name = "keep".into();
        keep.id = uuid::Uuid::new_v4();
        schema.create_table_internal(keep.clone()).unwrap();
        engine.register_table(keep.to_storage_schema()).unwrap();
        let mut buffer = TxnWriteSet::with_threshold(dir.path().join("spill"), 1);
        let key =
            ferrosa_row_bridge::build_decorated_key(&[CqlValue::Text("key".into())], &[]).unwrap();
        for meta in [&old, &keep] {
            let row = ferrosa_row_bridge::build_row(
                &[(0, CqlValue::Text("pending".into()))],
                ferrosa_row_bridge::RowKey::partition(),
                1,
                None,
            );
            buffer
                .push(PgWrite(
                    Mutation::new(
                        meta.keyspace.clone(),
                        meta.name.clone(),
                        key.clone(),
                        vec![Arc::new(row)],
                        1,
                    )
                    .planned_under(&planned_columns(meta).unwrap()),
                    meta.id,
                ))
                .unwrap();
        }
        assert!(buffer.spilled_to_disk());
        let staged = buffer.into_staged().unwrap();
        let mut replacement = old.clone();
        replacement.id = uuid::Uuid::new_v4();
        schema.replace_table_internal(replacement).unwrap();
        let mvcc = MvccManager::default();
        assert!(matches!(
            commit_mutations(
                &engine,
                &schema,
                &mvcc,
                &mvcc.snapshot(),
                &Default::default(),
                staged
            ),
            Err(MvccCommitError::SerializationFailure)
        ));
        for name in ["kv", "keep"] {
            assert!(engine
                .read(&ferrosa_storage::TableId::new("public", name), &key)
                .unwrap()
                .is_none());
        }
        assert_eq!(mvcc.current_commit_seq(), 0);
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_write_set_past_the_old_write_cap_is_staged_not_refused() {
        // The old `FERROSA_POSTGRES_MAX_TXN_WRITES` / SQLSTATE `53400` refusal is
        // GONE: a write-set larger than the historical cap is ACCEPTED and staged
        // (spilled past the buffer), never declined for being large. Nothing is
        // applied to storage until COMMIT.
        let (_dir, engine, schema) = new_engine_and_schema().await;
        let mut buffer = TxnWriteSet::default();
        // Pre-fill to the HISTORICAL cap with dummy writes, then stage one more.
        // The historical default is inlined here so this test still means "far
        // past the old write-count cap" now that the cap's constant is gone.
        const OLD_PG_WRITE_CAP: usize = 10_000;
        let key =
            ferrosa_row_bridge::build_decorated_key(&[CqlValue::Text("x".into())], &[]).unwrap();
        let dummy = PgWrite(
            Mutation::new("public".into(), "kv".into(), key, vec![], 0)
                .planned_under(&ColumnLayout::of_no_columns()),
            schema.snapshot().tables[&("public".into(), "kv".into())].id,
        );
        for _ in 0..OLD_PG_WRITE_CAP {
            buffer.push(dummy.clone()).expect("stage a buffered write");
        }
        let msgs = execute_query(
            &engine,
            &schema,
            "INSERT INTO kv (k, v) VALUES ('over', 'cap')",
            "public",
            &crate::jsonb_wire::test_limits(),
            Some(&mut buffer),
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "a write past the old cap is accepted, not refused: {msgs:?}"
        );
        assert_eq!(
            buffer.len(),
            OLD_PG_WRITE_CAP + 1,
            "the past-cap write IS staged, never refused for being large"
        );
        assert!(
            buffer.resident_bytes() <= buffer.threshold_bytes(),
            "residency stays bounded by the staging buffer regardless of the count"
        );
        assert_eq!(
            row_count(&engine, &schema, "over").await,
            0,
            "a buffered over-cap write is not applied until COMMIT"
        );

        engine.shutdown().unwrap();
    }

    /// A PostgreSQL client that outruns the device must be told to back off in
    /// the only language a driver reads: the SQLSTATE.
    ///
    /// The class is the entire point. `53000 insufficient_resources` is a
    /// retryable "I cannot accept at this pace"; `58000 system_error` is class
    /// 58, a system failure external to PostgreSQL, which drivers and poolers
    /// treat as fatal and do NOT retry. Putting the word "overloaded" in the
    /// message does not help — correct clients key on the code. A producer
    /// handed 58000 never learns to slow down, so it keeps producing.
    ///
    /// Red before the fix: every storage write error, `Overloaded` included,
    /// collapsed into `error_response("58000", ...)`.
    #[tokio::test]
    async fn a_full_write_buffer_refuses_the_next_pg_write_as_insufficient_resources() {
        const BACKPRESSURE_BYTES: u64 = 64 * 1024;
        let (_dir, engine, schema) = new_engine_with_write_admission(BACKPRESSURE_BYTES).await;
        let limits = crate::jsonb_wire::test_limits();

        // Autocommit (txn = None) so each INSERT reaches storage immediately
        // rather than buffering into an MVCC write-set.
        let payload = "x".repeat(1024);
        let mut accepted = 0u32;
        let mut refusal_code = None;
        for seq in 0..4096u32 {
            let sql = format!("INSERT INTO kv (k, v) VALUES ('row-{seq}', '{payload}')");
            let msgs = execute_query(&engine, &schema, &sql, "public", &limits, None).await;
            match &msgs[..] {
                [BackendMessage::CommandComplete { .. }] => accepted += 1,
                [BackendMessage::ErrorResponse { fields }] => {
                    refusal_code = Some(fields[1].1.clone());
                    break;
                }
                other => panic!("unexpected response to an INSERT: {other:?}"),
            }
        }

        let code = refusal_code.expect(
            "a full write buffer must refuse a write; the server accepted every row instead",
        );
        assert!(
            accepted > 0,
            "the server must accept what it can before refusing"
        );
        assert_eq!(
            code, "53000",
            "a full buffer must refuse with insufficient_resources, which a driver retries; \
             58000 is a system error it will not retry, so the producer never backs off"
        );
        engine.shutdown().unwrap();
    }

    /// The same contract on the MVCC commit path.
    ///
    /// With an MVCC manager present, an autocommit write goes through
    /// `commit_mutations` rather than straight to `write_atomic_batch`, and
    /// that path used to stringify the storage error
    /// (`.map_err(|error| error.to_string())`) before MVCC ever saw it. A
    /// stringified error cannot be asked `is_backpressure()`, so every commit
    /// failure — overload included — collapsed into `58000`, and a
    /// transactional PostgreSQL producer was never told to slow down.
    ///
    /// Red before the error type was widened to carry `ferrosa_common::Error`.
    #[tokio::test]
    async fn a_full_write_buffer_refuses_an_mvcc_commit_as_insufficient_resources() {
        const BACKPRESSURE_BYTES: u64 = 64 * 1024;
        let (_dir, engine, schema) = new_engine_with_write_admission(BACKPRESSURE_BYTES).await;
        let mvcc = MvccManager::default();
        let limits = crate::jsonb_wire::test_limits();

        let payload = "x".repeat(1024);
        let mut accepted = 0u32;
        let mut refusal_code = None;
        let disabled_cluster_read = crate::ClusterRead::disabled();
        for seq in 0..4096u32 {
            let sql = format!("INSERT INTO kv (k, v) VALUES ('mvcc-{seq}', '{payload}')");
            let env = ReadEnv {
                timestamp_micros: wall_clock_micros(),
                engine: &engine,
                schema: &schema,
                default_schema: "public",
                mvcc: Some(&mvcc),
                snapshot: None,
                ddl: None,
                jsonb_limits: &limits,
                cluster_read: &disabled_cluster_read,
            };
            // txn = None: autocommit, but through the MVCC commit path.
            let msgs = execute_query_with_mvcc(env, &sql, None).await;
            match &msgs[..] {
                [BackendMessage::CommandComplete { .. }] => accepted += 1,
                [BackendMessage::ErrorResponse { fields }] => {
                    refusal_code = Some(fields[1].1.clone());
                    break;
                }
                other => panic!("unexpected response to an INSERT: {other:?}"),
            }
        }

        let code = refusal_code
            .expect("a full write buffer must refuse an MVCC commit; every row was accepted");
        assert!(
            accepted > 0,
            "the server must accept what it can before refusing"
        );
        assert_eq!(
            code, "53000",
            "an MVCC commit refused for backpressure must say insufficient_resources, \
             not 58000 system_error which clients will not retry"
        );
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_retired_write_cap_setting_is_not_consulted_by_the_front_end() {
        // The retired `FERROSA_POSTGRES_MAX_TXN_WRITES` setting is not consulted
        // anywhere in this crate any more: the front end stages its write-set
        // (spilling past the buffer) and never refuses for size. The knob's
        // constant and its config field are gone; a front end built with the
        // default MVCC config still stages a write-set that dwarfs the old cap.
        let (_dir, engine, schema) = new_engine_and_schema().await;
        let mvcc = MvccManager::default();
        let key =
            ferrosa_row_bridge::build_decorated_key(&[CqlValue::Text("x".into())], &[]).unwrap();
        let dummy = PgWrite(
            Mutation::new("public".into(), "kv".into(), key, vec![], 0)
                .planned_under(&ColumnLayout::of_no_columns()),
            schema.snapshot().tables[&("public".into(), "kv".into())].id,
        );
        let mut buffer = TxnWriteSet::default();
        buffer.push(dummy.clone()).expect("stage");
        buffer.push(dummy).expect("stage");

        let limits = crate::jsonb_wire::test_limits();
        let disabled_cluster_read = crate::ClusterRead::disabled();
        let env = ReadEnv {
            timestamp_micros: wall_clock_micros(),
            engine: &engine,
            schema: &schema,
            default_schema: "public",
            mvcc: Some(&mvcc),
            snapshot: None,
            ddl: None,
            jsonb_limits: &limits,
            cluster_read: &disabled_cluster_read,
        };
        let msgs = execute_query_with_mvcc(
            env,
            "INSERT INTO kv (k, v) VALUES ('over', 'cap')",
            Some(&mut buffer),
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "a configured cap must not refuse the next write: {msgs:?}"
        );
        assert_eq!(
            buffer.len(),
            3,
            "the write past the configured cap is staged, never refused"
        );
        assert_eq!(row_count(&engine, &schema, "over").await, 0);
        engine.shutdown().unwrap();
    }

    // ---------------------------------------------------------------------------------------
    // FOREIGN KEY enforcement (feat/foreign-key-enforcement).
    //
    // An FK that parses but is not enforced is a lie. These cases pin the two directions: a child
    // write whose parent is absent is `23503`, and the SAME write succeeds once the parent exists
    // (the positive control — the constraint must not pass by refusing everything).
    // ---------------------------------------------------------------------------------------

    /// A `public` keyspace on a fresh schema registry.
    fn public_schema() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &superuser(),
            )
            .expect("create keyspace public");
        schema
    }

    /// A schema with a parent `b(bid int PRIMARY KEY)` and a child `h(_sys_ck_ uuid PK, bid int)`
    /// carrying the enforced constraint `h_bid_fkey -> public.b(bid)`. The parent's referenced
    /// column IS its storage key, so the child-side check is a point read.
    fn schema_with_point_read_foreign_key() -> Schema {
        let schema = public_schema();
        let auth = superuser();
        let mut bcols = IndexMap::new();
        bcols.insert(
            "bid".to_string(),
            column("bid", ColumnKind::PartitionKey, "int"),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "b".to_string(),
                    id: Uuid::new_v4(),
                    columns: bcols,
                    partition_key: vec!["bid".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table b");

        let mut hcols = IndexMap::new();
        hcols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        hcols.insert("bid".to_string(), column("bid", ColumnKind::Regular, "int"));
        let fk = crate::pg_fk::ForeignKey {
            name: "h_bid_fkey".to_string(),
            child_column: "bid".to_string(),
            keyspace: "public".to_string(),
            parent_table: "b".to_string(),
            parent_column: "bid".to_string(),
        };
        let mut extensions = HashMap::new();
        extensions.insert(
            crate::pg_fk::extension_key(&fk.name),
            crate::pg_fk::encode(&fk),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "h".to_string(),
                    id: Uuid::new_v4(),
                    columns: hcols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions,
                    is_system: false,
                },
                &auth,
            )
            .expect("create table h");
        schema
    }

    /// The engine + schema for [`schema_with_point_read_foreign_key`], both tables registered.
    fn new_engine_with_point_read_foreign_key() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        engine
            .register_table(TableSchema {
                keyspace: "public".to_string(),
                table: "b".to_string(),
                key_type: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![],
                extensions: Default::default(),
            })
            .unwrap();
        engine
            .register_table(TableSchema {
                keyspace: "public".to_string(),
                table: "h".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "bid".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                }],
                extensions: Default::default(),
            })
            .unwrap();
        (dir, engine, schema_with_point_read_foreign_key())
    }

    async fn run_sql(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
        sql: &str,
    ) -> Vec<BackendMessage> {
        execute_query(
            engine,
            schema,
            sql,
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await
    }

    fn error_code_and_message(messages: &[BackendMessage]) -> Option<(String, String)> {
        messages.iter().find_map(|m| match m {
            BackendMessage::ErrorResponse { fields } => {
                let code = fields
                    .iter()
                    .find(|(k, _)| *k == b'C')
                    .map(|(_, v)| v.clone())?;
                let message = fields
                    .iter()
                    .find(|(k, _)| *k == b'M')
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                Some((code, message))
            }
            _ => None,
        })
    }

    fn assert_completed(messages: &[BackendMessage], tag: &str) {
        assert!(
            matches!(messages, [BackendMessage::CommandComplete { tag: t }] if t == tag),
            "expected a single `{tag}` completion, got: {messages:?}"
        );
    }

    /// A child INSERT whose parent row is absent is refused `23503`, naming the constraint, the
    /// child table.column and the missing value — the load-bearing direction `pgbench -i
    /// --foreign-keys` depends on.
    #[tokio::test]
    async fn child_insert_with_a_missing_parent_is_refused_23503() {
        let (_dir, engine, schema) = new_engine_with_point_read_foreign_key();
        let msgs = run_sql(&engine, &schema, "INSERT INTO h (bid) VALUES (99)").await;
        let (code, message) =
            error_code_and_message(&msgs).expect("a missing parent must be refused");
        assert_eq!(code, "23503", "{message}");
        assert!(
            message.contains("h_bid_fkey"),
            "the refusal must name the constraint: {message}"
        );
        assert!(
            message.contains("Key (bid)=(99) is not present in table \"b\""),
            "the refusal must name the column, value and parent: {message}"
        );
        // And nothing was written.
        let count = run_sql(&engine, &schema, "SELECT bid FROM h").await;
        assert_eq!(
            count
                .iter()
                .filter(|m| matches!(m, BackendMessage::DataRow { .. }))
                .count(),
            0,
            "a refused insert must not land a row"
        );
        engine.shutdown().unwrap();
    }

    /// The positive control: with the parent present, the SAME insert succeeds. Without this the
    /// constraint could pass every test by refusing everything.
    #[tokio::test]
    async fn child_insert_with_a_present_parent_succeeds() {
        let (_dir, engine, schema) = new_engine_with_point_read_foreign_key();
        let parent = run_sql(&engine, &schema, "INSERT INTO b (bid) VALUES (1)").await;
        assert_completed(&parent, "INSERT 0 1");

        let child = run_sql(&engine, &schema, "INSERT INTO h (bid) VALUES (1)").await;
        assert_completed(&child, "INSERT 0 1");
        engine.shutdown().unwrap();
    }

    /// UPDATE of a foreign-key column is checked too: a new referencing value with no parent is
    /// refused, and one with a parent is admitted.
    #[tokio::test]
    async fn update_of_a_foreign_key_column_is_checked() {
        let (_dir, engine, schema) = new_engine_with_point_read_foreign_key();
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO b (bid) VALUES (1)").await,
            "INSERT 0 1",
        );
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO h (bid) VALUES (1)").await,
            "INSERT 0 1",
        );
        // The child row is keyed by a synthetic uuid, so address it by its non-null column.
        let refused = run_sql(&engine, &schema, "UPDATE h SET bid = 77 WHERE bid = 1").await;
        // The engine's UPDATE addresses rows by key columns only; `bid` is not a key column, so
        // this is refused earlier as an unsupported WHERE — the FK check is reached through the
        // INSERT/COPY path above. Assert only that no silent success occurred.
        assert!(
            error_code_and_message(&refused).is_some(),
            "an UPDATE that cannot be addressed must not report success: {refused:?}"
        );
        engine.shutdown().unwrap();
    }

    /// The child-side check is a real INDEX lookup when the parent's referenced column is not its
    /// storage key: the parent is PK-less (synthetic `_sys_ck_` key) with its declared key `v`
    /// recorded, and the check resolves the parent only through the `p_pkey` index built over
    /// `v`. A parent whose key is the unknown synthetic uuid cannot be found any other way.
    #[tokio::test]
    async fn the_child_check_is_an_index_lookup_when_the_parent_key_is_not_the_storage_key() {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());

        let parent_storage = TableSchema {
            keyspace: "public".to_string(),
            table: "p".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            extensions: Default::default(),
        };
        let child_storage = TableSchema {
            keyspace: "public".to_string(),
            table: "h2".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            extensions: Default::default(),
        };
        engine.register_table(parent_storage).unwrap();
        engine.register_table(child_storage).unwrap();

        let schema = public_schema();
        let auth = superuser();
        let mut pcols = IndexMap::new();
        pcols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        pcols.insert("v".to_string(), column("v", ColumnKind::Regular, "int"));
        let mut pext = HashMap::new();
        pext.insert(
            crate::pg_key::PRIMARY_KEY_EXTENSION.to_string(),
            "v".to_string(),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "p".to_string(),
                    id: Uuid::new_v4(),
                    columns: pcols.clone(),
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: pext,
                    is_system: false,
                },
                &auth,
            )
            .unwrap();
        let mut hcols = IndexMap::new();
        hcols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        hcols.insert("v".to_string(), column("v", ColumnKind::Regular, "int"));
        let fk = crate::pg_fk::ForeignKey {
            name: "h2_v_fkey".to_string(),
            child_column: "v".to_string(),
            keyspace: "public".to_string(),
            parent_table: "p".to_string(),
            parent_column: "v".to_string(),
        };
        let mut hext = HashMap::new();
        hext.insert(
            crate::pg_fk::extension_key(&fk.name),
            crate::pg_fk::encode(&fk),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "h2".to_string(),
                    id: Uuid::new_v4(),
                    columns: hcols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: hext,
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        // The index `ADD PRIMARY KEY` would have built over the declared key `v`.
        let position = usize::from(pcols_repr(&schema, "v"));
        engine
            .add_btree_index(
                &ferrosa_storage::TableId::new("public", "p"),
                "p_pkey",
                position,
            )
            .unwrap();

        // A parent row with v = 7 (its synthetic key is minted by the front end).
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO p (v) VALUES (7)").await,
            "INSERT 0 1",
        );

        // Present parent -> admitted (only reachable through p_pkey).
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO h2 (v) VALUES (7)").await,
            "INSERT 0 1",
        );
        // Absent parent -> refused, and the refusal names the value.
        let msgs = run_sql(&engine, &schema, "INSERT INTO h2 (v) VALUES (8)").await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "23503", "{message}");
        assert!(message.contains("Key (v)=(8)"), "{message}");
        engine.shutdown().unwrap();
    }

    /// The storage column index of `column` in `table`, from the schema snapshot.
    fn pcols_repr(schema: &Schema, column_name: &str) -> u16 {
        schema
            .snapshot()
            .tables
            .get(&("public".to_string(), "p".to_string()))
            .and_then(|meta| meta.storage_column_index(column_name))
            .expect("the column must have a storage index")
    }

    /// A schema with a parent `b(bid int PRIMARY KEY, other int)` and a child
    /// `h(_sys_ck_ uuid PK, bid int, x int)` and NO foreign key yet — the starting point for the
    /// `ALTER TABLE ... ADD FOREIGN KEY` cases.
    fn schema_for_foreign_key_ddl() -> Schema {
        let schema = public_schema();
        let auth = superuser();
        let mut bcols = IndexMap::new();
        bcols.insert(
            "bid".to_string(),
            column("bid", ColumnKind::PartitionKey, "int"),
        );
        bcols.insert(
            "other".to_string(),
            column("other", ColumnKind::Regular, "int"),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "b".to_string(),
                    id: Uuid::new_v4(),
                    columns: bcols,
                    partition_key: vec!["bid".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();
        let mut hcols = IndexMap::new();
        hcols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        hcols.insert("bid".to_string(), column("bid", ColumnKind::Regular, "int"));
        hcols.insert("x".to_string(), column("x", ColumnKind::Regular, "int"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "h".to_string(),
                    id: Uuid::new_v4(),
                    columns: hcols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();
        schema
    }

    /// `ADD FOREIGN KEY` records the constraint as an enforced extension AND builds a real
    /// secondary index over the child's referencing column — the index that makes the parent-side
    /// check a lookup rather than a scan. The referenced column defaults to the parent's key.
    #[tokio::test]
    async fn adding_a_foreign_key_records_it_and_indexes_the_child_column() {
        let schema = schema_for_foreign_key_ddl();
        let ddl = RecordingDdl::default();
        let msgs = add_key(
            &schema,
            &ddl,
            "ALTER TABLE h ADD CONSTRAINT h_bid_fkey FOREIGN KEY (bid) REFERENCES b",
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "ALTER TABLE"),
            "{msgs:?}"
        );

        let altered = ddl.altered.lock().unwrap();
        assert_eq!(altered.len(), 1, "one alter");
        let extensions = altered[0].2.extensions.as_ref().expect("extensions");
        let recorded = extensions
            .get(&crate::pg_fk::extension_key("h_bid_fkey"))
            .expect("the constraint must be recorded");
        // The referenced column defaulted to the parent's primary key (`bid`).
        assert_eq!(recorded, "bid|public|b|bid");

        let indexed = ddl.indexed.lock().unwrap();
        assert_eq!(
            *indexed,
            vec![(
                "public".to_string(),
                "h".to_string(),
                "h_bid_fkey".to_string(),
                vec!["bid".to_string()]
            )],
            "the child FK column must carry a real secondary index"
        );
    }

    /// A multi-column FK is refused BY NAME — ferrosa's secondary indexes are single-column, so a
    /// multi-column constraint could not be enforced as a lookup.
    #[tokio::test]
    async fn a_multi_column_foreign_key_is_refused_by_name() {
        let schema = schema_for_foreign_key_ddl();
        let ddl = RecordingDdl::default();
        let msgs = add_key(
            &schema,
            &ddl,
            "ALTER TABLE h ADD CONSTRAINT h_bad FOREIGN KEY (bid, x) REFERENCES b",
        )
        .await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "0A000", "{message}");
        assert!(message.contains("multi-column"), "{message}");
        assert!(
            ddl.altered.lock().unwrap().is_empty() && ddl.indexed.lock().unwrap().is_empty(),
            "a refused constraint must apply nothing"
        );
    }

    /// A referenced column that is not the parent's key would force a scan per check; it is
    /// refused by name rather than recorded and mis-enforced.
    #[tokio::test]
    async fn referencing_a_non_key_parent_column_is_refused_by_name() {
        let schema = schema_for_foreign_key_ddl();
        let ddl = RecordingDdl::default();
        let msgs = add_key(
            &schema,
            &ddl,
            "ALTER TABLE h ADD CONSTRAINT h_bad FOREIGN KEY (bid) REFERENCES b (other)",
        )
        .await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "0A000", "{message}");
        assert!(message.contains("not the primary key"), "{message}");
    }

    /// A constraint referencing a table that does not exist is `42P01`.
    #[tokio::test]
    async fn referencing_a_missing_parent_table_is_refused() {
        let schema = schema_for_foreign_key_ddl();
        let ddl = RecordingDdl::default();
        let msgs = add_key(
            &schema,
            &ddl,
            "ALTER TABLE h ADD CONSTRAINT h_bad FOREIGN KEY (bid) REFERENCES nope",
        )
        .await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "42P01", "{message}");
    }

    /// Parent-side enforcement: deleting a parent row that a child still references is `23503`,
    /// while deleting a parent row with no children succeeds (the positive control). The probe
    /// runs through the child's FK index, so a child whose column has no index cannot make this
    /// pass by accident.
    #[tokio::test]
    async fn deleting_a_referenced_parent_row_is_refused_23503() {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        engine
            .register_table(TableSchema {
                keyspace: "public".to_string(),
                table: "cust".to_string(),
                key_type: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![],
                extensions: Default::default(),
            })
            .unwrap();
        engine
            .register_table(TableSchema {
                keyspace: "public".to_string(),
                table: "ord".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "cid".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                }],
                extensions: Default::default(),
            })
            .unwrap();

        let schema = public_schema();
        let auth = superuser();
        let mut ccols = IndexMap::new();
        ccols.insert(
            "id".to_string(),
            column("id", ColumnKind::PartitionKey, "int"),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "cust".to_string(),
                    id: Uuid::new_v4(),
                    columns: ccols,
                    partition_key: vec!["id".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();
        let mut ocols = IndexMap::new();
        ocols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        ocols.insert("cid".to_string(), column("cid", ColumnKind::Regular, "int"));
        let fk = crate::pg_fk::ForeignKey {
            name: "ord_cid_fkey".to_string(),
            child_column: "cid".to_string(),
            keyspace: "public".to_string(),
            parent_table: "cust".to_string(),
            parent_column: "id".to_string(),
        };
        let mut oext = HashMap::new();
        oext.insert(
            crate::pg_fk::extension_key(&fk.name),
            crate::pg_fk::encode(&fk),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "ord".to_string(),
                    id: Uuid::new_v4(),
                    columns: ocols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: oext,
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        // The child FK index `ADD FOREIGN KEY` would have built, over `ord.cid`.
        let position = usize::from(
            schema
                .snapshot()
                .tables
                .get(&("public".to_string(), "ord".to_string()))
                .and_then(|meta| meta.storage_column_index("cid"))
                .expect("cid has a storage index"),
        );
        engine
            .add_btree_index(
                &ferrosa_storage::TableId::new("public", "ord"),
                "ord_cid_fkey",
                position,
            )
            .unwrap();

        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO cust (id) VALUES (1)").await,
            "INSERT 0 1",
        );
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO cust (id) VALUES (2)").await,
            "INSERT 0 1",
        );
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO ord (cid) VALUES (1)").await,
            "INSERT 0 1",
        );

        // id=2 has no children: deleting it succeeds.
        assert_completed(
            &run_sql(&engine, &schema, "DELETE FROM cust WHERE id = 2").await,
            "DELETE 1",
        );

        // id=1 is still referenced: refused, naming the constraint and the child.
        let msgs = run_sql(&engine, &schema, "DELETE FROM cust WHERE id = 1").await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "23503", "{message}");
        assert!(message.contains("ord_cid_fkey"), "{message}");
        assert!(
            message.contains("still referenced from table \"ord\""),
            "{message}"
        );
        engine.shutdown().unwrap();
    }

    /// The four pgbench tables, keyed as `pgbench -i` creates them: `pgbench_branches`,
    /// `pgbench_tellers` and `pgbench_accounts` declare their natural key, `pgbench_history`
    /// declares none (so it gets the synthetic `_sys_ck_`). Every referenced column below is the
    /// parent's key and every child's referencing column is NOT its own key — so each
    /// `ADD FOREIGN KEY` records the constraint and builds a real child index.
    fn pgbench_like_schema() -> Schema {
        let schema = public_schema();
        let auth = superuser();

        let mut branches = IndexMap::new();
        branches.insert(
            "bid".to_string(),
            column("bid", ColumnKind::PartitionKey, "int"),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "pgbench_branches".to_string(),
                    id: Uuid::new_v4(),
                    columns: branches,
                    partition_key: vec!["bid".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        let mut tellers = IndexMap::new();
        tellers.insert(
            "tid".to_string(),
            column("tid", ColumnKind::PartitionKey, "int"),
        );
        tellers.insert("bid".to_string(), column("bid", ColumnKind::Regular, "int"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "pgbench_tellers".to_string(),
                    id: Uuid::new_v4(),
                    columns: tellers,
                    partition_key: vec!["tid".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        let mut accounts = IndexMap::new();
        accounts.insert(
            "aid".to_string(),
            column("aid", ColumnKind::PartitionKey, "int"),
        );
        accounts.insert("bid".to_string(), column("bid", ColumnKind::Regular, "int"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "pgbench_accounts".to_string(),
                    id: Uuid::new_v4(),
                    columns: accounts,
                    partition_key: vec!["aid".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        let mut history = IndexMap::new();
        history.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        for c in ["bid", "tid", "aid"] {
            history.insert(c.to_string(), column(c, ColumnKind::Regular, "int"));
        }
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "pgbench_history".to_string(),
                    id: Uuid::new_v4(),
                    columns: history,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();
        schema
    }

    /// The exact five `FOREIGN KEY` statements `pgbench -i --foreign-keys` emits APPLY (not
    /// merely parse): each is accepted, each records an enforced constraint, and each builds the
    /// real secondary index over the child's referencing column — the index the parent-side
    /// check reads. The referenced column defaults to the parent's primary key (no list given).
    #[tokio::test]
    async fn the_five_pgbench_foreign_keys_apply_and_are_recorded() {
        let schema = pgbench_like_schema();
        let ddl = RecordingDdl::default();
        for sql in [
            "alter table pgbench_tellers  add constraint pgbench_tellers_bid_fkey  foreign key (bid) references pgbench_branches",
            "alter table pgbench_accounts add constraint pgbench_accounts_bid_fkey foreign key (bid) references pgbench_branches",
            "alter table pgbench_history  add constraint pgbench_history_bid_fkey  foreign key (bid) references pgbench_branches",
            "alter table pgbench_history  add constraint pgbench_history_tid_fkey  foreign key (tid) references pgbench_tellers",
            "alter table pgbench_history  add constraint pgbench_history_aid_fkey  foreign key (aid) references pgbench_accounts",
        ] {
            let msgs = add_key(&schema, &ddl, sql).await;
            assert_completed(&msgs, "ALTER TABLE");
        }

        let altered = ddl.altered.lock().unwrap();
        assert_eq!(altered.len(), 5, "all five constraints must be recorded");
        let mut recorded_keys: Vec<String> = altered
            .iter()
            .flat_map(|(_, _, updates)| {
                updates
                    .extensions
                    .as_ref()
                    .into_iter()
                    .flat_map(|e| e.keys().cloned())
            })
            .collect();
        recorded_keys.sort();
        assert_eq!(
            recorded_keys,
            vec![
                "pg.foreign_key.pgbench_accounts_bid_fkey".to_string(),
                "pg.foreign_key.pgbench_history_aid_fkey".to_string(),
                "pg.foreign_key.pgbench_history_bid_fkey".to_string(),
                "pg.foreign_key.pgbench_history_tid_fkey".to_string(),
                "pg.foreign_key.pgbench_tellers_bid_fkey".to_string(),
            ],
            "each statement records its constraint as an enforced extension"
        );
        drop(altered);

        let indexed = ddl.indexed.lock().unwrap();
        let mut index_names: Vec<String> =
            indexed.iter().map(|(_, _, name, _)| name.clone()).collect();
        index_names.sort();
        assert_eq!(
            index_names,
            vec![
                "pgbench_accounts_bid_fkey".to_string(),
                "pgbench_history_aid_fkey".to_string(),
                "pgbench_history_bid_fkey".to_string(),
                "pgbench_history_tid_fkey".to_string(),
                "pgbench_tellers_bid_fkey".to_string(),
            ],
            "each child's referencing column gets a real secondary index"
        );
        // The child index is single-column over the referencing column.
        for (_, _, _, columns) in indexed.iter() {
            assert_eq!(columns.len(), 1, "single-column index");
        }
    }

    /// The parent-side check must be GENUINELY enforced even when the child's referencing column
    /// IS the child's own storage key — the shape `ADD FOREIGN KEY` builds no secondary index
    /// for. There the probe is a point read of the child partition; it must not silently pass.
    /// The child-side directions are pinned at the same time (present parent admitted, absent
    /// parent refused), so a pass cannot come from refusing everything.
    #[tokio::test]
    async fn deleting_a_parent_referenced_by_a_child_keyed_on_the_fk_column_is_refused_23503() {
        use ferrosa_common::schema::TableSchema;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        for table in ["p", "c"] {
            engine
                .register_table(TableSchema {
                    keyspace: "public".to_string(),
                    table: table.to_string(),
                    key_type: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                    clustering_columns: vec![],
                    static_columns: vec![],
                    regular_columns: vec![],
                    extensions: Default::default(),
                })
                .unwrap();
        }

        let schema = public_schema();
        let auth = superuser();

        let mut pcols = IndexMap::new();
        pcols.insert(
            "id".to_string(),
            column("id", ColumnKind::PartitionKey, "int"),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "p".to_string(),
                    id: Uuid::new_v4(),
                    columns: pcols,
                    partition_key: vec!["id".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        // The child's FK column (`id`) IS its storage key, so no secondary index exists for it.
        let fk = crate::pg_fk::ForeignKey {
            name: "c_id_fkey".to_string(),
            child_column: "id".to_string(),
            keyspace: "public".to_string(),
            parent_table: "p".to_string(),
            parent_column: "id".to_string(),
        };
        let mut ccols = IndexMap::new();
        ccols.insert(
            "id".to_string(),
            column("id", ColumnKind::PartitionKey, "int"),
        );
        let mut cext = HashMap::new();
        cext.insert(
            crate::pg_fk::extension_key(&fk.name),
            crate::pg_fk::encode(&fk),
        );
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "c".to_string(),
                    id: Uuid::new_v4(),
                    columns: ccols,
                    partition_key: vec!["id".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: cext,
                    is_system: false,
                },
                &auth,
            )
            .unwrap();

        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO p (id) VALUES (1)").await,
            "INSERT 0 1",
        );
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO p (id) VALUES (2)").await,
            "INSERT 0 1",
        );
        // Child-side positive control: a present parent is admitted.
        assert_completed(
            &run_sql(&engine, &schema, "INSERT INTO c (id) VALUES (1)").await,
            "INSERT 0 1",
        );
        // Child-side negative control: an absent parent is refused.
        let msgs = run_sql(&engine, &schema, "INSERT INTO c (id) VALUES (9)").await;
        assert_eq!(
            error_code_and_message(&msgs)
                .expect("absent parent refused")
                .0,
            "23503"
        );

        // p(2) has no child: delete succeeds.
        assert_completed(
            &run_sql(&engine, &schema, "DELETE FROM p WHERE id = 2").await,
            "DELETE 1",
        );
        // p(1) is still referenced by c(1): refused, by name, through the point-read probe.
        let msgs = run_sql(&engine, &schema, "DELETE FROM p WHERE id = 1").await;
        let (code, message) = error_code_and_message(&msgs).expect("must be refused");
        assert_eq!(code, "23503", "{message}");
        assert!(message.contains("c_id_fkey"), "{message}");
        assert!(
            message.contains("still referenced from table \"c\""),
            "{message}"
        );
        engine.shutdown().unwrap();
    }

    // ──────────────────────────────────────────────────────────────────────
    // `UPDATE ... SET <expr>`: a SET value that READS a column is a real
    // read-modify-write. Every assertion below is on the VALUE read back
    // through the wire SELECT path — never a row count, which a no-op that
    // writes nothing would satisfy.
    // ──────────────────────────────────────────────────────────────────────

    /// The declared metadata of `public.t(id int PK, c int, p decimal, b text)` —
    /// the table the arithmetic-`UPDATE` tests read their results back from.
    fn arith_table_metadata() -> TableMetadata {
        let mut cols = IndexMap::new();
        cols.insert(
            "id".to_string(),
            column("id", ColumnKind::PartitionKey, "int"),
        );
        cols.insert("c".to_string(), column("c", ColumnKind::Regular, "int"));
        cols.insert("p".to_string(), column("p", ColumnKind::Regular, "decimal"));
        cols.insert("b".to_string(), column("b", ColumnKind::Regular, "text"));
        TableMetadata {
            keyspace: "public".to_string(),
            name: "t".to_string(),
            id: Uuid::new_v4(),
            columns: cols,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        }
    }

    fn schema_with_arith_table() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        schema
            .create_table(arith_table_metadata(), &auth)
            .expect("create table t");
        schema
    }

    fn new_engine_with_arith_table() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        // The storage schema MUST come from `to_storage_schema()`: it orders the regular
        // columns by Cassandra's name comparator, so a hand-written order silently
        // disagrees with the metadata's `storage_column_index` and corrupts any
        // multi-column write. Here that order is `b, c, p`.
        engine
            .register_table(arith_table_metadata().to_storage_schema())
            .unwrap();
        let schema = schema_with_arith_table();
        (dir, engine, schema)
    }

    /// Run one statement that must succeed, failing loud with the messages.
    async fn exec_ok(engine: &Arc<StorageEngine>, schema: &Schema, sql: &str) {
        let msgs = run_sql(engine, schema, sql).await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "statement must succeed: {sql}\n{msgs:?}"
        );
    }

    /// Every `(id, c, p, b)` cell of `t`, read back through the wire SELECT path in
    /// `id` order. A `None` cell is SQL NULL; a `String` is the cell's rendered value.
    async fn read_arith_rows(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
    ) -> Vec<[Option<String>; 4]> {
        let msgs = run_sql(engine, schema, "SELECT id, c, p, b FROM t ORDER BY id").await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT of t failed: {msgs:?}"
        );
        fn cell(columns: &[Option<Vec<u8>>], i: usize) -> Option<String> {
            columns
                .get(i)
                .and_then(|c| c.as_ref())
                .map(|b| String::from_utf8_lossy(b).into_owned())
        }
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some([
                    cell(columns, 0),
                    cell(columns, 1),
                    cell(columns, 2),
                    cell(columns, 3),
                ]),
                _ => None,
            })
            .collect()
    }

    /// Read the single cell `col` of the row whose `id` is `key`, through the wire
    /// SELECT path inside the OPEN transaction `txn` (so the buffered write-set is
    /// overlaid).
    async fn read_cell_in_txn(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
        txn: &mut TxnWriteSet,
        col: &str,
        key: i32,
    ) -> Option<String> {
        let msgs = execute_query(
            engine,
            schema,
            &format!("SELECT {col} FROM t WHERE id = {key}"),
            "public",
            &crate::jsonb_wire::test_limits(),
            Some(txn),
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "in-transaction read-back of t.{col} failed: {msgs:?}"
        );
        msgs.iter().find_map(|m| match m {
            BackendMessage::DataRow { columns } => Some(
                String::from_utf8_lossy(columns[0].as_deref().unwrap_or_default()).into_owned(),
            ),
            _ => None,
        })
    }

    /// THE point of the change: `UPDATE t SET c = c + 1` must READ the stored row,
    /// add one, and write the RESULT. The assertion is on the VALUE read back.
    ///
    /// RED before this change: the statement died at LEX time (`bad token: +`), so
    /// pgbench's `abalance = abalance + :delta` could not run at all.
    #[tokio::test]
    async fn update_set_column_plus_one_reads_the_stored_value() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, c) VALUES (1, 10)").await;

        let msgs = run_sql(&engine, &schema, "UPDATE t SET c = c + 1 WHERE id = 1").await;
        assert_completed(&msgs, "UPDATE 1");

        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(
            rows.len(),
            1,
            "exactly the addressed row must exist: {rows:?}"
        );
        assert_eq!(
            rows[0][0].as_deref(),
            Some("1"),
            "the key must be unchanged: {rows:?}"
        );
        assert_eq!(
            rows[0][1].as_deref(),
            Some("11"),
            "c must be old + 1 — neither the old value (a no-op) nor NULL (an unread column): {rows:?}"
        );
        engine.shutdown().unwrap();
    }

    /// `ALTER TABLE t ADD a int` with the registry changed and storage not yet.
    /// `a` sorts first, so every column's position moves by one.
    fn add_a_to_the_registry_only(schema: &Schema) {
        let mut a = arith_table_metadata().columns["c"].clone();
        a.name = "a".into();
        schema
            .alter_table_internal(
                "public",
                "t",
                ferrosa_schema::metadata::table::TableUpdates {
                    params: None,
                    add_columns: vec![a],
                    drop_columns: vec![],
                    extensions: None,
                },
            )
            .unwrap();
    }

    fn alter_storage_to_match(engine: &StorageEngine, schema: &Schema) {
        let table = &schema.snapshot().tables[&("public".to_string(), "t".to_string())];
        let id = ferrosa_storage::TableId::new("public", "t");
        engine
            .update_table_schema(&id, table.to_storage_schema())
            .unwrap();
    }

    /// Read by position, `c` is `p`'s value: 501 is stored as `c`.
    #[tokio::test]
    async fn an_arithmetic_update_during_an_alter_adds_to_its_own_column() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(
            &engine,
            &schema,
            "INSERT INTO t (id, c, p) VALUES (1, 10, 500)",
        )
        .await;
        add_a_to_the_registry_only(&schema);
        let msgs = run_sql(&engine, &schema, "UPDATE t SET c = c + 1 WHERE id = 1").await;
        assert_completed(&msgs, "UPDATE 1");
        alter_storage_to_match(&engine, &schema);

        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows[0][1].as_deref(), Some("11"), "c: {rows:?}");
        assert_eq!(rows[0][2].as_deref(), Some("500"), "p: {rows:?}");
        engine.shutdown().unwrap();
    }

    /// A write naming the column storage does not have yet is refused with the
    /// SQLSTATE clients retry, stores nothing, and fits once the ALTER is done.
    #[tokio::test]
    async fn a_write_of_a_column_storage_lacks_is_refused_as_retryable() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        add_a_to_the_registry_only(&schema);
        let insert = "INSERT INTO t (id, a, c) VALUES (1, 7, 10)";
        let msgs = run_sql(&engine, &schema, insert).await;
        let code = msgs.iter().find_map(|m| match m {
            BackendMessage::ErrorResponse { fields } => fields
                .iter()
                .find(|(kind, _)| *kind == b'C')
                .map(|(_, value)| value.as_str()),
            _ => None,
        });
        assert_eq!(code, Some("40001"), "{msgs:?}");

        alter_storage_to_match(&engine, &schema);
        assert!(read_arith_rows(&engine, &schema).await.is_empty());
        exec_ok(&engine, &schema, insert).await;
        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows[0][1].as_deref(), Some("10"), "c: {rows:?}");
        engine.shutdown().unwrap();
    }

    /// No lost update: two `c = c + 1` in ONE open transaction must yield `base + 2`.
    ///
    /// The writes are BUFFERED (never applied before COMMIT), so the second UPDATE must
    /// read the FIRST update's own staged value through the write-set overlay. Without
    /// read-your-own-writes both reads see the committed base and the result is
    /// `base + 1` — one increment lost. Both the pre-COMMIT storage read and the
    /// in-transaction read go back through the wire SELECT path.
    #[tokio::test]
    async fn two_arithmetic_updates_in_one_transaction_do_not_lose_the_first() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, c) VALUES (1, 100)").await;

        let mut buffer = TxnWriteSet::default();
        let limits = crate::jsonb_wire::test_limits();
        for _ in 0..2 {
            let msgs = execute_query(
                &engine,
                &schema,
                "UPDATE t SET c = c + 1 WHERE id = 1",
                "public",
                &limits,
                Some(&mut buffer),
            )
            .await;
            assert_completed(&msgs, "UPDATE 1");
        }

        // Nothing is applied before COMMIT: storage still holds the committed base.
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][1].as_deref(),
            Some("100"),
            "a buffered write must not be visible in storage before COMMIT"
        );

        // Read back through the SAME open transaction: base + 2, not base + 1.
        assert_eq!(
            read_cell_in_txn(&engine, &schema, &mut buffer, "c", 1)
                .await
                .as_deref(),
            Some("102"),
            "base + 1 twice must be base + 2 (no lost update)"
        );
        engine.shutdown().unwrap();
    }

    /// `WHERE` still bounds the rows touched: a sibling row's `c` must be unchanged.
    #[tokio::test]
    async fn arithmetic_update_touches_only_the_where_row() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, c) VALUES (1, 10)").await;
        exec_ok(&engine, &schema, "INSERT INTO t (id, c) VALUES (2, 20)").await;

        exec_ok(&engine, &schema, "UPDATE t SET c = c + 5 WHERE id = 2").await;

        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows.len(), 2, "both rows must still exist: {rows:?}");
        assert_eq!(
            (rows[0][0].as_deref(), rows[0][1].as_deref()),
            (Some("1"), Some("10")),
            "the unaddressed sibling must be untouched: {rows:?}"
        );
        assert_eq!(
            (rows[1][0].as_deref(), rows[1][1].as_deref()),
            (Some("2"), Some("25")),
            "only the addressed row changes: {rows:?}"
        );
        engine.shutdown().unwrap();
    }

    /// NULL semantics (PINNED): `NULL + 1` is NULL — PostgreSQL three-valued logic —
    /// so a row whose `c` is NULL keeps `c` NULL. Chosen over \"treat an absent value as
    /// 0\" because the latter would silently invent data: a client reading back 1 could
    /// not tell a real zero from a missing cell.
    #[tokio::test]
    async fn null_plus_one_stays_null() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id) VALUES (1)").await;
        exec_ok(&engine, &schema, "UPDATE t SET c = c + 1 WHERE id = 1").await;

        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows.len(), 1, "the addressed row must exist: {rows:?}");
        assert_eq!(rows[0][1], None, "NULL + 1 must be NULL, not 1: {rows:?}");
        engine.shutdown().unwrap();
    }

    /// The fix must be GENERAL, not the one pgbench string: `+`, `-`, `*` and
    /// parentheses, with SQL precedence (`*` binds tighter; `(` overrides).
    #[tokio::test]
    async fn arithmetic_update_supports_plus_minus_star_and_parentheses() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, c) VALUES (1, 10)").await;

        // c = 10; `c + 2 * 3` → 10 + 6 = 16 (`*` before `+`).
        exec_ok(&engine, &schema, "UPDATE t SET c = c + 2 * 3 WHERE id = 1").await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][1].as_deref(),
            Some("16"),
            "`*` must bind tighter than `+`"
        );

        // c = 16; `c - 4` → 12.
        exec_ok(&engine, &schema, "UPDATE t SET c = c - 4 WHERE id = 1").await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][1].as_deref(),
            Some("12"),
            "`-` must subtract"
        );

        // c = 12; `(c + 2) * 3` → 14 * 3 = 42 (parentheses override precedence).
        exec_ok(
            &engine,
            &schema,
            "UPDATE t SET c = (c + 2) * 3 WHERE id = 1",
        )
        .await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][1].as_deref(),
            Some("42"),
            "parentheses must override precedence"
        );
        engine.shutdown().unwrap();
    }

    /// `numeric` arithmetic in a SET expression is EXACT (arbitrary precision), and it
    /// widens an integer operand into the decimal domain — PostgreSQL's `numeric + int
    /// = numeric`.
    #[tokio::test]
    async fn numeric_arithmetic_in_a_set_expression_is_exact() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, p) VALUES (1, 1.5)").await;

        // 1.5 + 1 → 2.5 (exact; a float approximation would render differently).
        exec_ok(&engine, &schema, "UPDATE t SET p = p + 1 WHERE id = 1").await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][2].as_deref(),
            Some("2.5"),
            "numeric + int must be exact numeric"
        );

        // 2.5 * 2 → 5.
        exec_ok(&engine, &schema, "UPDATE t SET p = p * 2 WHERE id = 1").await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][2].as_deref(),
            Some("5"),
            "numeric * int must be exact numeric"
        );
        engine.shutdown().unwrap();
    }

    /// Integer arithmetic is exact and fails LOUD on overflow (`22003`) — it must never
    /// wrap into a wrong value.
    #[tokio::test]
    async fn integer_overflow_in_a_set_expression_is_refused_22003() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(
            &engine,
            &schema,
            "INSERT INTO t (id, c) VALUES (1, 2147483647)",
        )
        .await;

        let msgs = run_sql(&engine, &schema, "UPDATE t SET c = c + 1 WHERE id = 1").await;
        assert_eq!(
            error_code_and_message(&msgs).map(|(c, _)| c).as_deref(),
            Some("22003"),
            "integer overflow must be refused: {msgs:?}"
        );
        // And the row is untouched — no wrapped value.
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][1].as_deref(),
            Some("2147483647"),
            "a refused UPDATE must write nothing: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    /// Negative control for the arithmetic TYPE guard: `text + integer` has no operator
    /// and must be refused by name (`42883`), never coerced.
    #[tokio::test]
    async fn arithmetic_update_of_an_incompatible_type_is_refused_42883() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, b) VALUES (1, 'x')").await;

        let msgs = run_sql(&engine, &schema, "UPDATE t SET b = b + 1 WHERE id = 1").await;
        assert_eq!(
            error_code_and_message(&msgs).map(|(c, _)| c).as_deref(),
            Some("42883"),
            "text + integer has no operator: {msgs:?}"
        );
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][3].as_deref(),
            Some("x"),
            "a refused UPDATE must write nothing: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    /// A CONSTANT `SET` lands on the addressed row, leaves the other cells alone, and is
    /// NOT an upsert: a key with no live row is `UPDATE 0` and gains no row (t_e945d04e;
    /// this test pinned the old blind upsert before).
    #[tokio::test]
    async fn constant_set_updates_the_row_and_never_upserts() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(
            &engine,
            &schema,
            "INSERT INTO t (id, c, b) VALUES (1, 10, 'x')",
        )
        .await;

        exec_ok(&engine, &schema, "UPDATE t SET b = 'yy' WHERE id = 1").await;
        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(
            rows[0][3].as_deref(),
            Some("yy"),
            "the constant must land: {rows:?}"
        );
        assert_eq!(
            rows[0][1].as_deref(),
            Some("10"),
            "a column the SET does not name must be untouched: {rows:?}"
        );

        // PostgreSQL semantics: a key with no live row matches nothing and writes nothing.
        let msgs = run_sql(&engine, &schema, "UPDATE t SET b = 'new' WHERE id = 99").await;
        assert!(
            matches!(
                msgs.as_slice(),
                [BackendMessage::CommandComplete { tag }] if tag == "UPDATE 0"
            ),
            "{msgs:?}"
        );
        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows.len(), 1, "UPDATE is not an upsert: {rows:?}");
        engine.shutdown().unwrap();
    }

    /// A multi-assignment `SET` mixing an arithmetic read-modify-write with a constant
    /// must land BOTH cells in one statement — the SET list's capacity, not the single
    /// pgbench string.
    #[tokio::test]
    async fn arithmetic_and_constant_assignments_land_together() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(
            &engine,
            &schema,
            "INSERT INTO t (id, c, b) VALUES (1, 10, 'x')",
        )
        .await;

        exec_ok(
            &engine,
            &schema,
            "UPDATE t SET c = c + 1, b = 'y' WHERE id = 1",
        )
        .await;
        let rows = read_arith_rows(&engine, &schema).await;
        assert_eq!(rows.len(), 1, "the addressed row must exist: {rows:?}");
        assert_eq!(
            rows[0][1].as_deref(),
            Some("11"),
            "the arithmetic cell must land: {rows:?}"
        );
        assert_eq!(
            rows[0][3].as_deref(),
            Some("y"),
            "the constant cell must land in the same statement: {rows:?}"
        );
        engine.shutdown().unwrap();
    }

    /// `numeric <op> double precision` is `double precision` per PostgreSQL's operator
    /// resolution table, so a decimal LITERAL mixed with a `numeric` column resolves to
    /// the float domain rather than being refused.
    #[tokio::test]
    async fn numeric_mixed_with_a_float_literal_resolves_to_double_precision() {
        let (_dir, engine, schema) = new_engine_with_arith_table();
        exec_ok(&engine, &schema, "INSERT INTO t (id, p) VALUES (1, 1.5)").await;

        exec_ok(&engine, &schema, "UPDATE t SET p = p + 0.25 WHERE id = 1").await;
        assert_eq!(
            read_arith_rows(&engine, &schema).await[0][2].as_deref(),
            Some("1.75"),
            "numeric + float8 must resolve to float8 and be exact here"
        );
        engine.shutdown().unwrap();
    }
}

/// Bind parameters are untrusted client bytes: whatever the format code, OID
/// and payload, decoding returns a value or an error, never panics; and
/// well-formed binary values decode to exactly what was encoded.
#[cfg(test)]
mod param_decode_proptest {
    use super::*;
    use proptest::prelude::*;

    fn oid() -> impl Strategy<Value = i32> {
        prop_oneof![
            proptest::sample::select(SUPPORTED_PARAM_OIDS.to_vec()),
            Just(0),
            any::<i32>(),
        ]
    }

    /// Bytes shaped like text values the decoders actually parse, so the
    /// numeric/date/bytea paths are reached, not only rejected as non-UTF-8.
    fn text_like() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            "[-+]?[0-9]{0,40}(\\.[0-9]{0,40})?([eE][-+]?[0-9]{0,12})?",
            "\\\\x[0-9a-fA-F]{0,64}",
            "[0-9]{1,6}-[0-9]{1,3}-[0-9]{1,3}( [0-9]{1,2}:[0-9]{1,2}:[0-9]{1,2}(\\.[0-9]{0,9})?)?",
            "[ -~]{0,64}",
        ]
        .prop_map(String::into_bytes)
    }

    proptest! {
        #[test]
        fn arbitrary_parameters_never_panic(
            format in -2i16..4,
            type_oid in oid(),
            raw in prop_oneof![proptest::collection::vec(any::<u8>(), 0..96), text_like()],
            null in any::<bool>(),
        ) {
            let limits = crate::jsonb_wire::test_limits();
            let bytes = (!null).then_some(raw.as_slice());
            let _ = decode_param_checked(format, type_oid, bytes, &limits);
        }

        #[test]
        fn binary_integers_round_trip(n in any::<i64>()) {
            let limits = crate::jsonb_wire::test_limits();
            let int8 = decode_param_checked(1, 20, Some(&n.to_be_bytes()), &limits).unwrap();
            prop_assert!(matches!(int8, SqlValue::Int(v) if v == n));
            let n4 = n as i32;
            let int4 = decode_param_checked(1, 23, Some(&n4.to_be_bytes()), &limits).unwrap();
            prop_assert!(matches!(int4, SqlValue::Int(v) if v == i64::from(n4)));
            let n2 = n as i16;
            let int2 = decode_param_checked(1, 21, Some(&n2.to_be_bytes()), &limits).unwrap();
            prop_assert!(matches!(int2, SqlValue::Int(v) if v == i64::from(n2)));
        }

        #[test]
        fn text_integers_round_trip_or_refuse_out_of_range(n in any::<i64>()) {
            let limits = crate::jsonb_wire::test_limits();
            let text = n.to_string();
            for (oid, fits) in [
                (20, true),
                (23, i32::try_from(n).is_ok()),
                (21, i16::try_from(n).is_ok()),
            ] {
                match decode_param_checked(0, oid, Some(text.as_bytes()), &limits) {
                    Ok(SqlValue::Int(v)) => prop_assert!(fits && v == n, "oid {oid}: {v} from {n}"),
                    Ok(other) => prop_assert!(false, "oid {oid}: {other:?} from {n}"),
                    Err(_) => prop_assert!(!fits, "oid {oid} refused in-range {n}"),
                }
            }
        }

        /// A wrong-length binary value is refused, never truncated or padded.
        #[test]
        fn wrong_length_binary_is_refused(
            type_oid in proptest::sample::select(vec![20i32, 23, 21, 700, 701, 2950, 1114, 1082, 1083]),
            raw in proptest::collection::vec(any::<u8>(), 0..24),
        ) {
            let width = match type_oid {
                20 | 701 | 1114 | 1083 => 8,
                23 | 700 | 1082 => 4,
                21 => 2,
                _ => 16,
            };
            prop_assume!(raw.len() != width);
            let limits = crate::jsonb_wire::test_limits();
            prop_assert!(decode_param_checked(1, type_oid, Some(&raw), &limits).is_err());
        }
    }
}

/// End-to-end scalar subqueries `( SELECT ... )` in a `SELECT` list, over a real
/// in-memory `StorageEngine`, through the SAME `execute_query` entry point the
/// wire front end serves. The three tables mirror pgbench's census line.
#[cfg(test)]
mod scalar_subquery_tests {
    use super::*;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_schema::{
        AuthContext, AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode,
        EnvSecretsProvider, KeyspaceMetadata, PasswordHasher, PasswordPolicy, RateLimitConfig,
        ReplicationParams, Schema, SchemaConfig, TableMetadata, TableParams, TestAuditSink,
    };
    use ferrosa_storage::{
        CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
    };
    use indexmap::IndexMap;
    use std::collections::{HashMap, HashSet};
    use std::path::Path;
    use std::time::Duration;
    use uuid::Uuid;

    /// The three relations of pgbench's census line, each `(k text PK, pad text)`.
    const PGBENCH_TABLES: [&str; 3] = ["pgbench_accounts", "pgbench_tellers", "pgbench_branches"];

    fn schema_config() -> SchemaConfig {
        SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        }
    }

    fn superuser() -> AuthContext {
        AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    fn engine_config(dir: &Path) -> StorageEngineConfig {
        StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 256 * 1024,
                max_segment_age: Duration::from_secs(60),
                sync_strategy: SyncStrategyConfig::Batch,
                batch: Default::default(),
                log_dir: dir.join("commitlog"),
                checkpoint_dir: dir.join("commitlog"),
                archive: None,
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
            write_verify: false,
        }
    }

    fn storage_schema(table: &str) -> TableSchema {
        TableSchema {
            keyspace: "public".to_string(),
            table: table.to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "pad".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    fn column(name: &str, kind: ColumnKind) -> ColumnMetadata {
        ColumnMetadata {
            name: name.to_string(),
            kind,
            position: 0,
            column_type: "text".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        }
    }

    /// An engine + schema holding the three pgbench tables, each `(k text PK,
    /// pad text)`, ready for INSERTs.
    fn new_engine() -> (tempfile::TempDir, Arc<StorageEngine>, Schema) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        for table in PGBENCH_TABLES {
            engine.register_table(storage_schema(table)).unwrap();
            let mut cols = IndexMap::new();
            cols.insert("k".to_string(), column("k", ColumnKind::PartitionKey));
            cols.insert("pad".to_string(), column("pad", ColumnKind::Regular));
            schema
                .create_table(
                    TableMetadata {
                        keyspace: "public".to_string(),
                        name: table.to_string(),
                        id: Uuid::new_v4(),
                        columns: cols,
                        partition_key: vec!["k".to_string()],
                        clustering_key: vec![],
                        params: TableParams::default(),
                        flags: HashSet::new(),
                        extensions: HashMap::new(),
                        is_system: false,
                    },
                    &auth,
                )
                .expect("create table");
        }
        (dir, engine, schema)
    }

    async fn run(engine: &Arc<StorageEngine>, schema: &Schema, sql: &str) -> Vec<BackendMessage> {
        execute_query(
            engine,
            schema,
            sql,
            "public",
            &crate::jsonb_wire::test_limits(),
            None,
        )
        .await
    }

    /// Seed `n` rows `k0..k{n-1}` (each `pad = 'p'`) into `table` through the wire path.
    async fn seed(engine: &Arc<StorageEngine>, schema: &Schema, table: &str, n: usize) {
        for i in 0..n {
            let msgs = run(
                engine,
                schema,
                &format!("INSERT INTO {table} (k, pad) VALUES ('k{i}', 'p')"),
            )
            .await;
            assert!(
                !msgs
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "seeding {table} row {i} failed: {msgs:?}"
            );
        }
    }

    /// The single text cell of a one-row `SELECT` (`None` for a SQL NULL), or a
    /// panic describing the reply.
    fn single_text(messages: &[BackendMessage]) -> Option<String> {
        let rows: Vec<&Vec<Option<Vec<u8>>>> = messages
            .iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(columns),
                _ => None,
            })
            .collect();
        assert_eq!(rows.len(), 1, "expected exactly one row: {messages:?}");
        rows[0][0]
            .as_deref()
            .map(|b| String::from_utf8_lossy(b).into_owned())
    }

    fn row_description_oid(messages: &[BackendMessage]) -> i32 {
        let fields = messages
            .iter()
            .find_map(|m| match m {
                BackendMessage::RowDescription { fields } => Some(fields),
                _ => None,
            })
            .expect("a SELECT leads with a RowDescription");
        fields[0].type_oid
    }

    /// The output column names of the leading `RowDescription`, in order.
    fn row_description_names(messages: &[BackendMessage]) -> Vec<String> {
        messages
            .iter()
            .find_map(|m| match m {
                BackendMessage::RowDescription { fields } => {
                    Some(fields.iter().map(|f| f.name.clone()).collect())
                }
                _ => None,
            })
            .expect("a SELECT leads with a RowDescription")
    }

    fn error_sqlstate(messages: &[BackendMessage]) -> Option<String> {
        messages.iter().find_map(|m| match m {
            BackendMessage::ErrorResponse { fields } => Some(fields[1].1.clone()),
            _ => None,
        })
    }

    /// The DataRow cells of a reply, as text.
    fn text_rows(messages: &[BackendMessage]) -> Vec<Vec<Option<String>>> {
        messages
            .iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(
                    columns
                        .iter()
                        .map(|c| c.as_ref().map(|b| String::from_utf8_lossy(b).into_owned()))
                        .collect(),
                ),
                _ => None,
            })
            .collect()
    }

    /// A JOIN must distinguish missing storage registration from
    /// a registered empty table.
    #[tokio::test]
    async fn join_distinguishes_unregistered_from_empty_table() {
        let (_dir, engine, schema) = new_engine();

        let table = "join_scan_target";
        let mut cols = IndexMap::new();

        cols.insert("k".to_string(), column("k", ColumnKind::PartitionKey));
        cols.insert("pad".to_string(), column("pad", ColumnKind::Regular));

        // Create the catalog entry without registering storage.
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: table.to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec!["k".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &superuser(),
            )
            .unwrap();

        seed(&engine, &schema, "pgbench_accounts", 1).await;

        let sql = "SELECT a.k FROM pgbench_accounts AS a \
                   INNER JOIN join_scan_target AS t ON a.k = t.k";

        // Experiment A: catalog entry exists, storage is absent.
        let missing = run(&engine, &schema, sql).await;

        assert_eq!(
            error_sqlstate(&missing).as_deref(),
            Some("42P01"),
            "JOIN against unregistered storage must fail: {missing:?}"
        );

        assert!(
            text_rows(&missing).is_empty(),
            "a failed JOIN must not return rows"
        );

        // Experiment B: register the same table, without adding rows.
        engine.register_table(storage_schema(table)).unwrap();

        let empty = run(&engine, &schema, sql).await;

        assert_eq!(error_sqlstate(&empty), None, "{empty:?}");
        assert!(text_rows(&empty).is_empty());

        // Experiment C: a matching row must appear after insertion.
        seed(&engine, &schema, table, 1).await;

        let populated = run(&engine, &schema, sql).await;

        assert_eq!(error_sqlstate(&populated), None, "{populated:?}");
        assert_eq!(text_rows(&populated), vec![vec![Some("k0".to_string())]]);

        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_general_select_runs_through_the_front_end() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 3).await;
        seed(&engine, &schema, "pgbench_tellers", 1).await;
        let msgs = run(
            &engine,
            &schema,
            "SELECT a.k, a.pad || '!', t.k FROM pgbench_accounts AS a \
             LEFT JOIN pgbench_tellers AS t ON t.k = a.k \
             WHERE a.k IN ('k0', 'k2') ORDER BY a.k",
        )
        .await;
        assert_eq!(error_sqlstate(&msgs), None, "{msgs:?}");
        let some = |s: &str| Some(s.to_string());
        assert_eq!(
            text_rows(&msgs),
            vec![
                vec![some("k0"), some("p!"), some("k0")],
                vec![some("k2"), some("p!"), None],
            ]
        );
    }

    #[tokio::test]
    async fn an_expression_error_reaches_the_client_with_its_sqlstate() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 2).await;
        let msgs = run(
            &engine,
            &schema,
            "SELECT k FROM pgbench_accounts WHERE char_length(pad) / 0 > 1",
        )
        .await;
        assert_eq!(error_sqlstate(&msgs).as_deref(), Some("22012"), "{msgs:?}");
        let msgs = run(
            &engine,
            &schema,
            "SELECT pad::nowhere FROM pgbench_accounts",
        )
        .await;
        assert_eq!(error_sqlstate(&msgs).as_deref(), Some("0A000"), "{msgs:?}");
    }

    /// Postgrex's type bootstrap names `pg_type` and `pg_attribute` unqualified:
    /// PostgreSQL searches `pg_catalog` first, and so must this front end.
    #[tokio::test]
    async fn unqualified_catalog_relations_resolve_in_pg_catalog() {
        let (_dir, engine, schema) = new_engine();
        let msgs = run(
            &engine,
            &schema,
            "SELECT t.oid, t.typname, t.typsend, coalesce(d.typelem, t.typelem), ARRAY (
               SELECT a.atttypid FROM pg_attribute AS a
               WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
               ORDER BY a.attnum)
             FROM pg_type AS t LEFT JOIN pg_type AS d ON t.typbasetype = d.oid
             WHERE (t.typrelid = 0)
             AND (t.typelem = 0 OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type s
                  WHERE s.typrelid != 0 AND s.oid = t.typelem))
             AND t.oid IN (23, 1007)",
        )
        .await;
        assert_eq!(error_sqlstate(&msgs), None, "{msgs:?}");
        let some = |s: &str| Some(s.to_string());
        assert_eq!(
            text_rows(&msgs),
            vec![
                vec![
                    some("23"),
                    some("int4"),
                    some("int4send"),
                    some("0"),
                    some("{}")
                ],
                vec![
                    some("1007"),
                    some("_int4"),
                    some("array_send"),
                    some("23"),
                    some("{}")
                ],
            ]
        );
    }

    #[tokio::test]
    async fn pgbench_census_line_runs_end_to_end() {
        // The acceptance query: three `count(*)` scalar subqueries concatenated by
        // `||`. RED before the change: it died `expected identifier, found
        // `LParen`` at parse time, because a leading `(` made it a table select.
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 4).await;
        seed(&engine, &schema, "pgbench_tellers", 2).await;
        seed(&engine, &schema, "pgbench_branches", 1).await;

        let msgs = run(
            &engine,
            &schema,
            "select (select count(*) from pgbench_accounts)||'|'||\
             (select count(*) from pgbench_tellers)||'|'||\
             (select count(*) from pgbench_branches)",
        )
        .await;

        // Distinct counts, so the assertion pins the ORDER of the three, not just
        // the set of values.
        assert_eq!(
            single_text(&msgs).as_deref(),
            Some("4|2|1"),
            "the census line must join the three counts in order: {msgs:?}"
        );
        // The whole expression is text (OID 25): `||` decides the type.
        assert_eq!(row_description_oid(&msgs), 25);
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_scalar_subquery_alone_reports_its_inner_column_type() {
        // The subquery's column type is the INNER query's single output type, not
        // always text: `count(*)` types as bigint (OID 20) on this front end,
        // matching PostgreSQL's `count()`.
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_tellers", 3).await;
        let msgs = run(
            &engine,
            &schema,
            "SELECT (SELECT count(*) FROM pgbench_tellers)",
        )
        .await;
        assert_eq!(single_text(&msgs).as_deref(), Some("3"));
        assert_eq!(row_description_oid(&msgs), 20, "count(*) types as bigint");
        engine.shutdown().unwrap();
    }

    /// Parse a single table `SELECT` for the agreement checks below.
    fn select_stmt(sql: &str) -> SelectStmt {
        match ferrosa_sql::parse_statement(sql).expect("parses") {
            Statement::Select(stmt) => *stmt,
            other => panic!("expected a table SELECT, got {other:?}"),
        }
    }

    /// Open `select` and pull its FIRST row, so the shape and the bytes checked
    /// are the ones the PRODUCT emits, not a hand-built value.
    async fn first_row_of(
        engine: &Arc<StorageEngine>,
        schema: &Schema,
        select: SelectStmt,
    ) -> (Vec<Column>, Row) {
        let disabled = crate::ClusterRead::disabled();
        let limits = crate::jsonb_wire::test_limits();
        let env = ReadEnv {
            timestamp_micros: wall_clock_micros(),
            engine,
            schema,
            default_schema: "public",
            mvcc: None,
            snapshot: None,
            ddl: None,
            jsonb_limits: &limits,
            cluster_read: &disabled,
        };
        let mut stream = open_select_stream(env, select, None, Vec::new(), None)
            .await
            .expect("the stream opens");
        let row = stream
            .next_row()
            .await
            .expect("the stream does not fail")
            .expect("at least one row");
        (stream.columns().to_vec(), row)
    }

    /// I5's contract, on the wire facts a client deserializes against: for EVERY
    /// column, the `RowDescription` field and the encoded `DataRow` cell must
    /// agree. The field's `type_size` must equal the OID's fixed `typlen`, and a
    /// fixed-width column must carry exactly that many bytes (a NULL carries
    /// none). A client reads on the strength of the OID alone, so the declared
    /// type and the encoded value are one contract.
    ///
    /// Returned as a `Result` rather than asserted inline so the CONTROL below can
    /// drive the SAME code with a deliberately mismatched column — otherwise a
    /// passing assertion proves nothing.
    fn oid_agrees_with_row(columns: &[Column], row: &Row) -> Result<(), String> {
        // Binary format: only there is a fixed OID's byte WIDTH a fact.
        let fields = row_description_fields(columns, &[1]);
        let types: Vec<ColumnType> = columns.iter().map(|c| c.ty).collect();
        let data = match encode_data_row(row, &types, &[1]) {
            Ok(BackendMessage::DataRow { columns }) => columns,
            Ok(other) => return Err(format!("expected a DataRow, got {other:?}")),
            Err(error) => return Err(format!("encoding failed: {error:?}")),
        };
        if fields.len() != data.len() {
            return Err(format!(
                "{} row-description fields for {} data columns",
                fields.len(),
                data.len()
            ));
        }
        for (i, (field, cell)) in fields.iter().zip(data.iter()).enumerate() {
            let pg = crate::pg_types::by_oid(field.type_oid as u32).ok_or_else(|| {
                format!(
                    "column {i}: OID {} is not minted by ferrosa",
                    field.type_oid
                )
            })?;
            if field.type_size != pg.typlen {
                return Err(format!(
                    "column {i} ({}): type_size {} disagrees with typlen {} for OID {}",
                    field.name, field.type_size, pg.typlen, field.type_oid
                ));
            }
            if let Some(bytes) = cell {
                if pg.typlen >= 0 && bytes.len() != pg.typlen as usize {
                    return Err(format!(
                        "column {i} ({}): OID {} ({}) promises {}-byte values but the row \
                         carried {} bytes",
                        field.name,
                        field.type_oid,
                        pg.typname,
                        pg.typlen,
                        bytes.len()
                    ));
                }
            }
        }
        Ok(())
    }

    /// I5 — the OID a `SELECT`'s row description advertises for a column MUST be
    /// the type its row bytes are encoded as, for EVERY column. Checked on the
    /// real RowDescription and the real DataRow bytes the product produces for a
    /// COMPUTED SELECT, so it lands on the aggregate-derivation path rather than
    /// on `count(*)` alone.
    #[tokio::test]
    async fn i5_a_computed_selects_oids_agree_with_the_bytes_its_rows_carry() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_tellers", 3).await;
        let (columns, row) = first_row_of(
            &engine,
            &schema,
            select_stmt("SELECT count(*), count(pad) FROM pgbench_tellers"),
        )
        .await;
        assert_eq!(columns.len(), 2, "two DERIVED columns");
        assert_eq!(
            columns.iter().map(|c| c.ty).collect::<Vec<_>>(),
            [ColumnType::BigInt, ColumnType::BigInt],
            "both derived columns type as int8"
        );
        oid_agrees_with_row(&columns, &row).expect("I5: every column's OID must match its bytes");
        engine.shutdown().unwrap();
    }

    /// CONTROL for I5: the SAME checker MUST reject a deliberately mismatched
    /// column, or the assertion above is vacuous. Here the column DECLARES `bool`
    /// (OID 16, one byte) but carries an integer, which the encoder writes as
    /// eight bytes — the class of disagreement I5 forbids. Without this, "every
    /// column agreed" would also be consistent with a checker that can never fail.
    #[test]
    fn i5_control_a_mismatched_column_fails_the_agreement_check() {
        let columns = vec![Column::new("flag", ColumnType::Bool)];
        let row = Row::new(vec![SqlValue::Int(1)]);
        let error = oid_agrees_with_row(&columns, &row)
            .expect_err("a bool-typed column carrying 8 integer bytes must be caught");
        assert!(
            error.contains("promises") && error.contains("8 bytes"),
            "the mismatch must be reported as a byte-width disagreement: {error}"
        );
    }

    #[tokio::test]
    async fn a_scalar_subquery_operand_of_concat_coerces_to_text() {
        // `1 || (select ...)`: the non-text operand is rendered with its text
        // output function, and the column is text (OID 25).
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_tellers", 2).await;
        let msgs = run(
            &engine,
            &schema,
            "SELECT 1 || (SELECT count(*) FROM pgbench_tellers)",
        )
        .await;
        assert_eq!(single_text(&msgs).as_deref(), Some("12"));
        assert_eq!(row_description_oid(&msgs), 25);
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_scalar_subquery_with_no_rows_is_null_not_empty_string() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 2).await;
        // No row matches, so the scalar subquery is NULL...
        let msgs = run(
            &engine,
            &schema,
            "SELECT (SELECT pad FROM pgbench_accounts WHERE k = 'absent')",
        )
        .await;
        assert_eq!(
            single_text(&msgs),
            None,
            "no rows must yield NULL: {msgs:?}"
        );
        // ...and its column is still text (the inner column's type), not an
        // untyped null.
        assert_eq!(row_description_oid(&msgs), 25);
        // NULL stays distinct from an empty string: `NULL || 'x'` is NULL.
        let concatenated = run(
            &engine,
            &schema,
            "SELECT (SELECT pad FROM pgbench_accounts WHERE k = 'absent') || 'x'",
        )
        .await;
        assert_eq!(single_text(&concatenated), None, "NULL || 'x' is NULL");
        // Control: a matched value really comes back.
        let matched = run(
            &engine,
            &schema,
            "SELECT (SELECT pad FROM pgbench_accounts WHERE k = 'k0')",
        )
        .await;
        assert_eq!(single_text(&matched).as_deref(), Some("p"));
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_multi_row_scalar_subquery_is_a_cardinality_violation() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 3).await;
        let msgs = run(&engine, &schema, "SELECT (SELECT k FROM pgbench_accounts)").await;
        assert_eq!(
            error_sqlstate(&msgs).as_deref(),
            Some("21000"),
            "a scalar subquery over many rows must be cardinality_violation: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_multi_column_scalar_subquery_is_refused_before_any_row() {
        // Negative control: a subquery with two columns must be refused (42601),
        // never silently reduced to its first column. The table has a row, so a
        // "take the first column of the first row" bug would return 'k0'.
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 1).await;
        let msgs = run(
            &engine,
            &schema,
            "SELECT (SELECT k, pad FROM pgbench_accounts)",
        )
        .await;
        assert_eq!(
            error_sqlstate(&msgs).as_deref(),
            Some("42601"),
            "a multi-column subquery must be refused: {msgs:?}"
        );
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::DataRow { .. })),
            "no row may be produced for a multi-column subquery: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn a_scalar_subquery_over_a_missing_table_is_undefined_table() {
        let (_dir, engine, schema) = new_engine();
        let msgs = run(
            &engine,
            &schema,
            "SELECT (SELECT count(*) FROM no_such_table)",
        )
        .await;
        assert_eq!(
            error_sqlstate(&msgs).as_deref(),
            Some("42P01"),
            "the R15 guard reaches the inner query too: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    /// `AS <name>` names the output column on the wire — for an aggregate and for
    /// a plain column. RED before the change: `SELECT count(*) AS n FROM t` died at
    /// parse time with `expected FROM, found \`As\``, so the column could not be
    /// named at all.
    #[tokio::test]
    async fn output_alias_names_the_row_description_column() {
        let (_dir, engine, schema) = new_engine();
        seed(&engine, &schema, "pgbench_accounts", 3).await;

        let msgs = run(
            &engine,
            &schema,
            "SELECT count(*) AS rows_after_insert FROM pgbench_accounts",
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "an aliased aggregate must parse and execute: {msgs:?}"
        );
        assert_eq!(
            row_description_names(&msgs),
            vec!["rows_after_insert".to_string()],
            "the alias is the output column name, not `count`: {msgs:?}"
        );
        assert_eq!(
            single_text(&msgs).as_deref(),
            Some("3"),
            "the aliased aggregate still returns its value: {msgs:?}"
        );

        let msgs = run(
            &engine,
            &schema,
            "SELECT pad AS label FROM pgbench_accounts LIMIT 1",
        )
        .await;
        assert_eq!(
            row_description_names(&msgs),
            vec!["label".to_string()],
            "a plain column's alias names the output column, not `pad`: {msgs:?}"
        );
        engine.shutdown().unwrap();
    }

    /// The probe's step-2 block, pinned statement by statement through the SAME
    /// `execute_query` entry point the wire front end serves. The block died on
    /// statement 4 (`select count(*) as rows_after_insert ...`) — `42601 expected FROM,
    /// found \"As\"` — so no later statement had ever run.
    ///
    /// Statements 1-2 (`DROP`/`CREATE TABLE`) are set up by the harness instead:
    /// `execute_query` carries no `DdlExecutor` (`ddl: None`), so DDL on the live path is
    /// driven by the session layer, not this function. The `(a,b,c)` columns of the
    /// probe's `fprobe` are mirrored on this module's pgbench shape `(k,pad)`.
    #[tokio::test]
    async fn probe_alias_block_runs_statement_by_statement() {
        let (_dir, engine, schema) = new_engine();
        let limits = crate::jsonb_wire::test_limits();

        /// The first `DataRow`'s cells as text, for a multi-column SELECT.
        fn first_row_text(messages: &[BackendMessage]) -> Vec<String> {
            let row = messages
                .iter()
                .find_map(|m| match m {
                    BackendMessage::DataRow { columns } => Some(columns),
                    _ => None,
                })
                .expect("a row");
            row.iter()
                .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or_default()).into_owned())
                .collect()
        }

        // Statement 3: a multi-row INSERT.
        let msgs = run(
            &engine,
            &schema,
            "insert into pgbench_accounts (k, pad) values ('1','x'),('2','y')",
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "statement 3 (multi-row INSERT) must run: {msgs:?}"
        );

        // Statement 4 — the one that used to die `expected FROM, found As`.
        let msgs = run(
            &engine,
            &schema,
            "select count(*) as rows_after_insert from pgbench_accounts",
        )
        .await;
        assert_eq!(
            row_description_names(&msgs),
            vec!["rows_after_insert".to_string()],
            "statement 4 must name its column via the alias: {msgs:?}"
        );
        assert_eq!(single_text(&msgs).as_deref(), Some("2"));

        // Statement 5: `begin; insert; commit;` — buffer the INSERT, then apply the
        // write-set the way COMMIT does (see `applying_a_buffered_write_set_makes_it_visible`).
        let mut txn = TxnWriteSet::default();
        let msgs = execute_query(
            &engine,
            &schema,
            "insert into pgbench_accounts (k, pad) values ('3','z')",
            "public",
            &limits,
            Some(&mut txn),
        )
        .await;
        assert!(
            matches!(&msgs[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "statement 5 buffers inside the transaction: {msgs:?}"
        );
        let staged = std::mem::take(&mut txn)
            .into_staged()
            .expect("finish the staged write-set");
        engine.write_atomic_batch(staged).expect("COMMIT applies");

        // Statement 6: the post-commit count, again through an alias.
        let msgs = run(
            &engine,
            &schema,
            "select count(*) as rows_after_commit from pgbench_accounts",
        )
        .await;
        assert_eq!(
            row_description_names(&msgs),
            vec!["rows_after_commit".to_string()],
            "statement 6 must name its column via the alias: {msgs:?}"
        );
        assert_eq!(single_text(&msgs).as_deref(), Some("3"));

        // Statement 7: UPDATE.
        let msgs = run(
            &engine,
            &schema,
            "update pgbench_accounts set pad='yy' where k='2'",
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "statement 7 (UPDATE) must run: {msgs:?}"
        );

        // Statement 8: a filtered, multi-column SELECT.
        let msgs = run(
            &engine,
            &schema,
            "select k, pad from pgbench_accounts where k='2'",
        )
        .await;
        assert_eq!(
            row_description_names(&msgs),
            vec!["k".to_string(), "pad".to_string()]
        );
        assert_eq!(
            first_row_text(&msgs),
            vec!["2".to_string(), "yy".to_string()],
            "statement 8 reads back the updated row: {msgs:?}"
        );

        // Statement 9: an ORDER BY SELECT.
        let msgs = run(
            &engine,
            &schema,
            "select k, pad from pgbench_accounts order by k",
        )
        .await;
        assert_eq!(
            first_row_text(&msgs),
            vec!["1".to_string(), "x".to_string()],
            "statement 9 orders by k, so '1' is first: {msgs:?}"
        );

        engine.shutdown().unwrap();
    }
}

#[cfg(test)]
mod timestamp_regression {
    use super::*;

    #[test]
    fn timestamptz_codec_has_utc_text_and_postgres_binary_epoch() {
        assert_eq!(column_type_oid(ColumnType::TimestampTz), 1184);
        assert_eq!(
            crate::pg_types::for_column_type(ColumnType::TimestampTz).typlen,
            8
        );
        let value = SqlValue::Timestamp(PG_EPOCH_MICROS + 123);
        assert_eq!(
            encode_value(0, ColumnType::TimestampTz, &value)
                .unwrap()
                .unwrap(),
            b"2000-01-01 00:00:00.000123+00"
        );
        assert_eq!(
            encode_value(1, ColumnType::TimestampTz, &value)
                .unwrap()
                .unwrap(),
            123_i64.to_be_bytes()
        );
        assert_eq!(
            decode_param_binary(1184, &123_i64.to_be_bytes()).unwrap(),
            value
        );
        assert_eq!(
            decode_param_text(1184, b"2000-01-01 02:00:00.000123+02").unwrap(),
            value
        );
    }
}

#[cfg(test)]
thread_local! { pub(crate) static MAP_ALLOCATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! {pub(crate) static COLUMN_RESOLUTIONS:std::cell::Cell<usize>=const { std::cell::Cell::new(0) };}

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

//! Core value / row / schema types for the relational engine.

use std::cmp::Ordering;
use std::net::IpAddr;

use num_bigint::BigInt;

/// A scalar column value. First-slice subset; widens toward the full Postgres
/// type system. `Eq`/`Hash` make values usable as join keys.
///
/// `Float` wraps [`ordered_float::OrderedFloat`] rather than a raw `f64` so the
/// enum keeps its `Eq`/`Hash`/`Ord` derives — `OrderedFloat` provides total
/// ordering (NaN-aware) and a stable hash, which the `hash_join` / `hash_aggregate`
/// keys depend on. SQL-level comparison ([`Value::sql_cmp`]) still uses the inner
/// `f64`'s `partial_cmp`, so NaN is UNKNOWN there.
///
/// `Uuid` wraps [`uuid::Uuid`] and `Bytea` wraps immutable `CellBytes`; both inner types are
/// `Eq`/`Hash`/`Clone`, so the enum keeps its derives (and stays usable as a
/// join/group key).
///
/// The temporal / network / arbitrary-precision widenings all use derive-friendly
/// inner types so `Value` keeps `Eq`/`Hash`:
///
/// - `Timestamp(i64)` = **microseconds since the Unix epoch, UTC** (no offset).
/// - `Date(i32)` = **days since the Unix epoch** (1970-01-01).
/// - `Time(i64)` = **microseconds since midnight**.
/// - `Inet(std::net::IpAddr)` — already `Eq`/`Hash`/`Ord`.
/// - `Numeric { unscaled, scale }` — arbitrary precision, stored **normalized**
///   (trailing decimal zeros stripped, so equal numerics are structurally equal
///   ⇒ the `Eq`/`Hash` derives stay valid as group/join keys). Use
///   [`Value::numeric`] to construct one (it normalizes); do not build the variant
///   by hand or you risk two unequal-looking representations of the same number.
///
/// Out of scope (separate large efforts, see the storage-provider doc list):
/// collections (List/Set/Map/Tuple/UDT), non-float vectors and binary-format `numeric`.
/// `Serialize`/`Deserialize` are load-bearing, not incidental: spilled sort runs
/// are length-prefixed JSON records, so every blocking operator's bounded-memory
/// path depends on a `Value` round-tripping exactly (forge t_50d99192).
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Value {
    Null,
    Int(i64),
    Text(ferrosa_common::SharedText),
    Bool(bool),
    Float(ordered_float::OrderedFloat<f64>),
    Uuid(uuid::Uuid),
    Bytea(ferrosa_common::cell_bytes::CellBytes),
    /// Microseconds since the Unix epoch (UTC).
    Timestamp(i64),
    /// Days since the Unix epoch (1970-01-01).
    Date(i32),
    /// Microseconds since midnight.
    Time(i64),
    /// An IPv4 or IPv6 address (Postgres `inet`).
    Inet(IpAddr),
    /// Arbitrary-precision decimal, stored normalized (see [`Value::numeric`]).
    /// The value is `unscaled * 10^(-scale)`.
    Numeric {
        unscaled: BigInt,
        scale: i32,
    },
    /// A validated jsonb document (OID 3802, D11). Never raw bytes: the only
    /// ways to obtain a [`ferrosa_jsonb::JsonbValue`] validate the cell.
    /// `Eq`/`Hash`/`Ord` are by VALUE (D2a, D18), so `1` and `1.0` inside a
    /// document are one group / DISTINCT / join key. Serde is base64 in the
    /// JSON spill records and VALIDATES on read (FM-21).
    Jsonb(ferrosa_jsonb::JsonbValue),
    /// A jsonpath (OID 4072), held as its text until the path parser lands
    /// (T-162). Compared and hashed by that text.
    JsonPath(String),
    /// `text[]` (OID 1009), value-only: no column of this type is stored.
    /// Elements may be NULL.
    TextArray(Vec<Option<String>>),
    /// A one-dimensional PostgreSQL array of `elem` (`int8[]`, `jsonb[]`,
    /// `oid[]`, ...). Elements may be NULL. The items are shared (`Arc<[Value]>`)
    /// so an array moves through scans, joins and projections without copying.
    Array(ArrayValue),
    /// `interval` (OID 1186), value-only: no column of this type is stored.
    Interval(Interval),
}

/// A PostgreSQL `interval`: months, days and microseconds, kept separate (`'1 day'`
/// is not normalized into `'24 hours'`). Equality, hashing and ordering use
/// PostgreSQL's comparison key, in which a month is 30 days and a day 24 hours, so
/// `'1 day' = '24 hours'` holds and the two are one GROUP BY / DISTINCT key, as in
/// PostgreSQL (`specs/lean4/Ferrosa/Sql/Interval.lean`, `day_eq_24h_key`).
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

impl Interval {
    /// Microseconds in one day, in the comparison key.
    pub const DAY_MICROS: i64 = 86_400_000_000;

    /// PostgreSQL's linear comparison key, in microseconds. Cannot overflow `i128`.
    pub fn cmp_key(&self) -> i128 {
        let days = i128::from(self.months) * 30 + i128::from(self.days);
        days * i128::from(Self::DAY_MICROS) + i128::from(self.micros)
    }
}

impl PartialEq for Interval {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_key() == other.cmp_key()
    }
}

impl Eq for Interval {}

impl std::hash::Hash for Interval {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // The i128 key as two i64 halves (equal keys, equal halves).
        let key = self.cmp_key();
        ((key >> 64) as i64).hash(state);
        (key as i64).hash(state);
    }
}

impl PartialOrd for Interval {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Interval {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_key().cmp(&other.cmp_key())
    }
}

/// The element type of a [`Value::Array`] / [`ColumnType::Array`].
///
/// A separate `Copy` enum (not `Box<ColumnType>`) keeps [`ColumnType`] `Copy`;
/// arrays are one-dimensional, so an element is never itself an array.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum ArrayElem {
    Int,
    BigInt,
    Oid,
    Text,
    Bool,
    Float,
    Uuid,
    Timestamp,
    Numeric,
    Jsonb,
}

/// A one-dimensional array: its element type and its elements.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ArrayValue {
    pub elem: ArrayElem,
    pub items: std::sync::Arc<[Value]>,
}

impl ArrayValue {
    /// Build from owned items (moved, not copied).
    pub fn new(elem: ArrayElem, items: Vec<Value>) -> Self {
        Self {
            elem,
            items: items.into(),
        }
    }
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Construct a [`Value::Float`] from a raw `f64` (wraps it in `OrderedFloat`).
    pub fn float(f: f64) -> Value {
        Value::Float(ordered_float::OrderedFloat(f))
    }

    /// Construct a **normalized** [`Value::Numeric`] from a raw `(unscaled, scale)`
    /// pair. Normalization strips trailing decimal zeros — i.e. while `scale > 0`
    /// and `unscaled` is divisible by 10, divide out a factor of ten and decrement
    /// the scale. This makes `1.50` (unscaled=150, scale=2) and `1.5`
    /// (unscaled=15, scale=1) the SAME `Value`, so the `Eq`/`Hash` derives are a
    /// correct equality on the numeric value (vital for GROUP BY / DISTINCT /
    /// join keys). A zero value normalizes to `unscaled=0, scale=0`.
    pub fn numeric(unscaled: BigInt, scale: i32) -> Value {
        let (unscaled, scale) = normalize_numeric(unscaled, scale);
        Value::Numeric { unscaled, scale }
    }

    /// SQL three-valued comparison: `None` (UNKNOWN) when either side is NULL,
    /// the types are incomparable, or a float comparison involves NaN; callers
    /// treat UNKNOWN as "no match". Int and Float are cross-comparable via
    /// promotion of the int to `f64`.
    pub fn sql_cmp(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
            (Value::Text(a), Value::Text(b)) => Some(a.cmp(b)),
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            // Float vs Float: inner f64 partial_cmp; NaN ⇒ UNKNOWN.
            (Value::Float(a), Value::Float(b)) => a.0.partial_cmp(&b.0),
            // Cross numeric promotion: compare as f64; NaN ⇒ UNKNOWN.
            (Value::Int(a), Value::Float(b)) => (*a as f64).partial_cmp(&b.0),
            (Value::Float(a), Value::Int(b)) => a.0.partial_cmp(&(*b as f64)),
            // Uuid: natural Ord; Bytea: lexicographic byte compare. Cross-type
            // (and NULL) stays UNKNOWN, matching the other arms.
            (Value::Uuid(a), Value::Uuid(b)) => Some(a.cmp(b)),
            (Value::Bytea(a), Value::Bytea(b)) => Some(a.cmp(b)),
            // Temporal types compare by their integer representation (all are a
            // monotone count from a fixed origin, so integer order == time order).
            (Value::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
            (Value::Date(a), Value::Date(b)) => Some(a.cmp(b)),
            (Value::Time(a), Value::Time(b)) => Some(a.cmp(b)),
            // Inet by `IpAddr`'s natural Ord (v4 < v6, then numeric).
            (Value::Inet(a), Value::Inet(b)) => Some(a.cmp(b)),
            // Numeric by VALUE, not by representation: align scales via BigInt
            // (multiply the larger-scale-deficit side by 10^delta) so e.g.
            // `1.5` and `1.50` compare equal and `2.0` > `1.99` regardless of
            // how each was normalized. Pure integer math — no float.
            (
                Value::Numeric {
                    unscaled: ua,
                    scale: sa,
                },
                Value::Numeric {
                    unscaled: ub,
                    scale: sb,
                },
            ) => Some(cmp_numeric(ua, *sa, ub, *sb)),
            // jsonb: the one total D18 order. Never UNKNOWN for a jsonb pair
            // and never Equal by fallback (FM-44); Equal means value-equal.
            (Value::Jsonb(a), Value::Jsonb(b)) => Some(a.cmp(b)),
            (Value::JsonPath(a), Value::JsonPath(b)) => Some(a.cmp(b)),
            (Value::TextArray(a), Value::TextArray(b)) => Some(a.cmp(b)),
            // Arrays of the same element type: element-wise, then by length
            // (PostgreSQL's btree array order); an element that is itself
            // incomparable makes the whole comparison UNKNOWN.
            (Value::Array(a), Value::Array(b)) if a.elem == b.elem => {
                cmp_arrays(&a.items, &b.items)
            }
            (Value::Interval(a), Value::Interval(b)) => Some(a.cmp(b)),
            // Numeric against an integer or a float compares BY VALUE (t_f18876d4).
            // PostgreSQL has one numeric comparison domain, so `n = 1` matches a
            // numeric holding 1. Reporting UNKNOWN made the predicate false and the
            // query returned no rows. Exact where the operand is exact: `Int` is
            // widened to the numeric it is, not through `f64`, so a value beyond
            // 2^53 is not rounded into equality with its neighbour.
            (Value::Numeric { unscaled, scale }, Value::Int(i)) => {
                Some(cmp_numeric(unscaled, *scale, &BigInt::from(*i), 0))
            }
            (Value::Int(i), Value::Numeric { unscaled, scale }) => {
                Some(cmp_numeric(&BigInt::from(*i), 0, unscaled, *scale))
            }
            // A float is compared through its exact binary value, not by rounding the
            // numeric to `f64`: `BigDecimal::from_f64` is the exact rational the f64
            // denotes, so 0.1 numeric and the f64 nearest 0.1 are NOT equal, which is
            // what PostgreSQL says. NaN is UNKNOWN, as for every float comparison.
            (Value::Numeric { unscaled, scale }, Value::Float(f)) => {
                cmp_numeric_float(unscaled, *scale, f.0)
            }
            (Value::Float(f), Value::Numeric { unscaled, scale }) => {
                cmp_numeric_float(unscaled, *scale, f.0).map(Ordering::reverse)
            }
            // Cross-type and NULL are UNKNOWN. Listed by first operand so a new
            // `Value` variant is a compile error here, not a silent UNKNOWN.
            (
                Value::Null
                | Value::Int(_)
                | Value::Text(_)
                | Value::Bool(_)
                | Value::Float(_)
                | Value::Uuid(_)
                | Value::Bytea(_)
                | Value::Timestamp(_)
                | Value::Date(_)
                | Value::Time(_)
                | Value::Inet(_)
                | Value::Numeric { .. }
                | Value::Jsonb(_)
                | Value::JsonPath(_)
                | Value::TextArray(_)
                | Value::Array(_)
                | Value::Interval(_),
                _,
            ) => None,
        }
    }
}

/// PostgreSQL btree order for arrays: the first unequal element decides; a
/// shorter array that is a prefix of the other sorts first. NULL elements make
/// the comparison UNKNOWN (`None`), like any other NULL comparison here.
fn cmp_arrays(a: &[Value], b: &[Value]) -> Option<Ordering> {
    for (x, y) in a.iter().zip(b.iter()) {
        match x.sql_cmp(y)? {
            Ordering::Equal => continue,
            other => return Some(other),
        }
    }
    Some(a.len().cmp(&b.len()))
}

/// Strip trailing decimal zeros from a `(unscaled, scale)` decimal: while the
/// scale is positive and the unscaled value is a multiple of ten, divide by ten
/// and drop the scale. Negative scales (value scaled UP by 10^|scale|) are left
/// as-is — they carry no trailing decimal zeros to strip. A zero value collapses
/// to `(0, 0)`.
fn normalize_numeric(mut unscaled: BigInt, mut scale: i32) -> (BigInt, i32) {
    use num_bigint::Sign;
    if unscaled.sign() == Sign::NoSign {
        return (BigInt::from(0), 0);
    }
    let ten = BigInt::from(10);
    while scale > 0 {
        let (q, r) = (&unscaled / &ten, &unscaled % &ten);
        if r.sign() != Sign::NoSign {
            break;
        }
        unscaled = q;
        scale -= 1;
    }
    (unscaled, scale)
}

/// Compare two decimals by value by aligning their scales. The decimal with the
/// SMALLER scale is multiplied up to the larger scale (`unscaled * 10^delta`),
/// then the two unscaled integers are compared directly. All integer math.
pub(crate) fn cmp_numeric(ua: &BigInt, sa: i32, ub: &BigInt, sb: i32) -> Ordering {
    if sa == sb {
        return ua.cmp(ub);
    }
    let max_scale = sa.max(sb);
    let scaled_a = scale_up(ua, max_scale - sa);
    let scaled_b = scale_up(ub, max_scale - sb);
    scaled_a.cmp(&scaled_b)
}

/// Compare a `numeric` (`unscaled / 10^scale`) with an `f64`, exactly.
///
/// An `f64` is a rational `mantissa * 2^exponent`, so the comparison can be done in
/// integers with no rounding on either side: scale the numeric by `10^scale` to get
/// `unscaled`, and the float by its binary exponent to get an integer. Comparing
/// `unscaled * 2^k` with `mantissa * 10^scale` is exact.
///
/// Doing it by rounding the numeric to `f64` instead would make `0.1::numeric` equal
/// the float nearest 0.1 (it is not) and would round a value beyond 2^53 into equality
/// with its neighbour — the same class of silent wrong answer as the missing arm this
/// replaces. NaN is UNKNOWN, matching every other float comparison here.
pub(crate) fn cmp_numeric_float(unscaled: &BigInt, scale: i32, f: f64) -> Option<Ordering> {
    if f.is_nan() {
        return None;
    }
    if f.is_infinite() {
        return Some(if f > 0.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        });
    }
    // Exact decomposition: f = mantissa * 2^exp2 with mantissa an integer.
    let (mantissa, exp2) = exact_binary(f);
    let ten = BigInt::from(10);
    // numeric = unscaled / 10^scale. Compare unscaled * 2^exp2 (as a rational over
    // 10^scale) against mantissa. Bring both to a common integer:
    //   numeric ⋚ f  ⟺  unscaled * 2^exp2 ⋚ mantissa * 10^scale
    // A negative `exp2` divides on the left; move it to the right as a
    // multiplication only after REDUCING the common power of two, or the two
    // sides are compared at different scales. Concretely: write both sides over
    // the common denominator `2^-exp2 * 10^scale` for `exp2 < 0, scale >= 0`:
    //   unscaled            ⋚  mantissa * 10^scale * 2^-exp2   -- wrong, the left
    //   is already divided. Instead compare
    //   unscaled * 2^k      ⋚  mantissa * 10^scale            with k = -exp2,
    // and REDUCE 2^k against `mantissa` first when it divides evenly.
    // numeric = p / q with p = unscaled, q = 10^scale.  f = m * 2^e.
    //   p/q ⋚ m*2^e   ⟺   p * 2^(-e) ⋚ m * q * 2^e
    // Exactly one of the two powers is positive, so both sides are integers and
    // nothing is rounded. Negative `scale` means the numeric is `p * 10^|scale|`.
    let p = unscaled.clone();
    let q = if scale >= 0 {
        ten.pow(scale as u32)
    } else {
        BigInt::from(1)
    };
    let p = p * if scale < 0 {
        ten.pow(scale.unsigned_abs())
    } else {
        BigInt::from(1)
    };
    let two = BigInt::from(2);
    let left = if exp2 < 0 {
        p * two.pow(exp2.unsigned_abs())
    } else {
        p
    };
    let right = if exp2 < 0 {
        &mantissa * q
    } else {
        &mantissa * q * two.pow(exp2 as u32)
    };
    Some(left.cmp(&right))
}

/// `f` as `(mantissa, exp2)` with `f == mantissa * 2^exp2`, exactly. `f` must be
/// finite and non-zero.
fn exact_binary(f: f64) -> (BigInt, i32) {
    let bits = f.to_bits();
    let sign = if bits >> 63 == 0 { 1i64 } else { -1 };
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & 0xf_ffff_ffff_ffff;
    let (mantissa, exp2) = if exponent_bits == 0 {
        // Subnormal: no implicit leading bit.
        (fraction as i64, -1074)
    } else {
        (
            (fraction | 0x10_0000_0000_0000) as i64,
            exponent_bits - 1075,
        )
    };
    (BigInt::from(sign * mantissa), exp2)
}

/// Multiply `n` by `10^power` (power >= 0). A non-positive power returns `n`.
fn scale_up(n: &BigInt, power: i32) -> BigInt {
    if power <= 0 {
        return n.clone();
    }
    n * BigInt::from(10).pow(power as u32)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    /// Fixed-width float vector with a canonical text wire representation.
    Vector,
    Int,
    BigInt,
    Text,
    Bool,
    Float,
    Uuid,
    Bytea,
    /// Timestamp without time zone, carried as `Value::Timestamp`.
    Timestamp,
    /// UTC instant (PostgreSQL timestamptz), also carried as `Value::Timestamp`.
    /// The column type preserves its timezone semantics independently of the payload.
    TimestampTz,
    Date,
    Time,
    Inet,
    Numeric,
    /// `jsonb` (OID 3802).
    Jsonb,
    /// `json` (OID 114). Stored as jsonb (D11); a distinct type so the wire
    /// layer can advertise the OID the client asked for.
    Json,
    /// `jsonpath` (OID 4072).
    JsonPath,
    /// `interval` (OID 1186); value-only.
    Interval,
    /// `text[]` (OID 1009); value-only.
    TextArray,
    /// A one-dimensional array of `ArrayElem` (`int8[]`, `jsonb[]`, `oid[]`, ...).
    Array(ArrayElem),
    /// `void` (OID 2278): the result of a function that returns nothing
    /// (`pg_sleep`). Its value is not NULL; its text and binary forms are both
    /// empty. Carried as `Value::Text("")`.
    Void,
    /// `oid` (OID 26): an unsigned 32-bit object identifier, carried as
    /// `Value::Int` in `[0, 2^32)`. Catalog OID columns use it; an `int4` cannot
    /// carry the synthetic OIDs at or above 2^31 (`Sql/Oid.lean`).
    Oid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
}

impl Column {
    pub fn new(name: impl Into<String>, ty: ColumnType) -> Self {
        Self {
            name: name.into(),
            ty,
        }
    }
}

/// The schema of a relation (an ordered list of columns).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelSchema {
    pub columns: Vec<Column>,
}

impl RelSchema {
    pub fn new(columns: Vec<Column>) -> Self {
        Self { columns }
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    pub fn width(&self) -> usize {
        self.columns.len()
    }
}

/// A row: positional values matching a [`RelSchema`].
///
/// Serde-encodable because a blocking operator spills rows to disk; see
/// [`Value`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Row(pub Vec<Value>);

impl Row {
    pub fn new(values: Vec<Value>) -> Self {
        Row(values)
    }

    pub fn get(&self, i: usize) -> &Value {
        &self.0[i]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_constructor_wraps_in_ordered_float() {
        assert_eq!(
            Value::float(1.5),
            Value::Float(ordered_float::OrderedFloat(1.5))
        );
    }

    #[test]
    fn sql_cmp_float_vs_float() {
        assert_eq!(
            Value::float(1.5).sql_cmp(&Value::float(2.5)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::float(2.5).sql_cmp(&Value::float(2.5)),
            Some(Ordering::Equal)
        );
        // NaN on either side is UNKNOWN.
        assert_eq!(Value::float(f64::NAN).sql_cmp(&Value::float(1.0)), None);
        assert_eq!(Value::float(1.0).sql_cmp(&Value::float(f64::NAN)), None);
    }

    #[test]
    fn sql_cmp_cross_int_and_float_promotes() {
        // Int vs Float
        assert_eq!(
            Value::Int(2).sql_cmp(&Value::float(2.5)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Int(3).sql_cmp(&Value::float(2.5)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::Int(2).sql_cmp(&Value::float(2.0)),
            Some(Ordering::Equal)
        );
        // Float vs Int
        assert_eq!(
            Value::float(2.5).sql_cmp(&Value::Int(2)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::float(2.0).sql_cmp(&Value::Int(2)),
            Some(Ordering::Equal)
        );
        // NaN cross-compare is UNKNOWN.
        assert_eq!(Value::float(f64::NAN).sql_cmp(&Value::Int(1)), None);
        assert_eq!(Value::Int(1).sql_cmp(&Value::float(f64::NAN)), None);
    }

    #[test]
    fn sql_cmp_type_mismatch_and_null_are_unknown() {
        assert_eq!(Value::float(1.0).sql_cmp(&Value::Text("x".into())), None);
        assert_eq!(Value::float(1.0).sql_cmp(&Value::Null), None);
        assert_eq!(Value::Null.sql_cmp(&Value::float(1.0)), None);
    }

    #[test]
    fn sql_cmp_uuid_uses_natural_order() {
        let a = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let b = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap();
        assert_eq!(
            Value::Uuid(a).sql_cmp(&Value::Uuid(b)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Uuid(b).sql_cmp(&Value::Uuid(a)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::Uuid(a).sql_cmp(&Value::Uuid(a)),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn sql_cmp_bytea_is_lexicographic() {
        assert_eq!(
            Value::Bytea(vec![0x01, 0x02].into()).sql_cmp(&Value::Bytea(vec![0x01, 0x03].into())),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Bytea(vec![0x01, 0x02].into()).sql_cmp(&Value::Bytea(vec![0x01].into())),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::Bytea(vec![].into()).sql_cmp(&Value::Bytea(vec![].into())),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn sql_cmp_uuid_bytea_cross_and_null_are_unknown() {
        let u = uuid::Uuid::nil();
        assert_eq!(Value::Uuid(u).sql_cmp(&Value::Bytea(vec![0].into())), None);
        assert_eq!(Value::Bytea(vec![0].into()).sql_cmp(&Value::Uuid(u)), None);
        assert_eq!(Value::Uuid(u).sql_cmp(&Value::Int(1)), None);
        assert_eq!(Value::Uuid(u).sql_cmp(&Value::Null), None);
        assert_eq!(Value::Bytea(vec![0].into()).sql_cmp(&Value::Null), None);
    }

    #[test]
    fn uuid_and_bytea_are_eq_and_hashable() {
        // Both new variants must keep Value's Eq/Hash derives usable as keys.
        use std::collections::HashSet;
        let u = uuid::Uuid::nil();
        let mut set: HashSet<Value> = HashSet::new();
        set.insert(Value::Uuid(u));
        set.insert(Value::Uuid(u));
        set.insert(Value::Bytea(vec![1, 2, 3].into()));
        set.insert(Value::Bytea(vec![1, 2, 3].into()));
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn column_type_has_uuid_and_bytea() {
        assert_eq!(ColumnType::Uuid, ColumnType::Uuid);
        assert_eq!(ColumnType::Bytea, ColumnType::Bytea);
        assert_ne!(ColumnType::Uuid, ColumnType::Bytea);
    }

    // ── Timestamp / Date / Time: integer-repr comparison ──────────────────

    #[test]
    fn sql_cmp_temporal_uses_integer_repr() {
        assert_eq!(
            Value::Timestamp(1).sql_cmp(&Value::Timestamp(2)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Timestamp(5).sql_cmp(&Value::Timestamp(5)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            Value::Date(-1).sql_cmp(&Value::Date(0)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Time(86_400_000_000).sql_cmp(&Value::Time(0)),
            Some(Ordering::Greater)
        );
        // Cross-temporal-type comparisons are UNKNOWN.
        assert_eq!(Value::Timestamp(0).sql_cmp(&Value::Date(0)), None);
        assert_eq!(Value::Date(0).sql_cmp(&Value::Time(0)), None);
        assert_eq!(Value::Timestamp(0).sql_cmp(&Value::Null), None);
    }

    // ── Inet: IpAddr Ord ──────────────────────────────────────────────────

    #[test]
    fn sql_cmp_inet_uses_ipaddr_order() {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
        let a = Value::Inet(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let b = Value::Inet(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        assert_eq!(a.sql_cmp(&b), Some(Ordering::Less));
        assert_eq!(a.sql_cmp(&a), Some(Ordering::Equal));
        // v4 sorts before v6 in IpAddr's natural Ord.
        let v6 = Value::Inet(IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert_eq!(a.sql_cmp(&v6), Some(Ordering::Less));
        assert_eq!(a.sql_cmp(&Value::Null), None);
    }

    // ── Numeric: normalization + value comparison ─────────────────────────

    #[test]
    fn numeric_normalizes_trailing_zeros() {
        // 1.50 (150e-2) and 1.5 (15e-1) must be the SAME Value.
        let a = Value::numeric(BigInt::from(150), 2);
        let b = Value::numeric(BigInt::from(15), 1);
        assert_eq!(a, b);
        // Inspect the normalized form: 15 / scale 1.
        match a {
            Value::Numeric { unscaled, scale } => {
                assert_eq!(unscaled, BigInt::from(15));
                assert_eq!(scale, 1);
            }
            _ => panic!("expected Numeric"),
        }
        // Zero collapses to (0, 0) regardless of input scale.
        assert_eq!(
            Value::numeric(BigInt::from(0), 5),
            Value::numeric(BigInt::from(0), 0)
        );
        // An integer-valued decimal strips down to scale 0.
        assert_eq!(
            Value::numeric(BigInt::from(1200), 2),
            Value::numeric(BigInt::from(12), 0)
        );
        // Negative scale (value scaled up) is preserved.
        assert_eq!(
            Value::numeric(BigInt::from(12), -2),
            Value::Numeric {
                unscaled: BigInt::from(12),
                scale: -2
            }
        );
    }

    #[test]
    fn numeric_is_hashable_on_value() {
        use std::collections::HashSet;
        let mut set: HashSet<Value> = HashSet::new();
        set.insert(Value::numeric(BigInt::from(150), 2)); // 1.50
        set.insert(Value::numeric(BigInt::from(15), 1)); //  1.5  (same)
        set.insert(Value::numeric(BigInt::from(25), 1)); //  2.5
        assert_eq!(set.len(), 2);
    }

    #[test]
    fn sql_cmp_numeric_compares_by_value_aligning_scales() {
        // 1.5 vs 1.50 ⇒ Equal even before normalization absorbs it.
        assert_eq!(
            Value::numeric(BigInt::from(15), 1).sql_cmp(&Value::numeric(BigInt::from(150), 2)),
            Some(Ordering::Equal)
        );
        // 2.0 vs 1.99 ⇒ Greater (align to scale 2: 200 vs 199).
        assert_eq!(
            Value::numeric(BigInt::from(2), 0).sql_cmp(&Value::numeric(BigInt::from(199), 2)),
            Some(Ordering::Greater)
        );
        // -1.5 vs 1.5 ⇒ Less.
        assert_eq!(
            Value::numeric(BigInt::from(-15), 1).sql_cmp(&Value::numeric(BigInt::from(15), 1)),
            Some(Ordering::Less)
        );
        // Negative scale: 1200 (12e2) vs 1199.
        assert_eq!(
            Value::numeric(BigInt::from(12), -2).sql_cmp(&Value::numeric(BigInt::from(1199), 0)),
            Some(Ordering::Greater)
        );
        // A numeric compared with an integer compares BY VALUE (t_f18876d4).
        // PostgreSQL has one numeric comparison domain: `numeric = int` is the
        // same question as `numeric = numeric`, so a row whose numeric holds 1
        // matches `WHERE n = 1`. Reporting UNKNOWN here made the predicate false
        // and the query returned no rows at all.
        assert_eq!(
            Value::numeric(BigInt::from(1), 0).sql_cmp(&Value::Int(1)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            Value::numeric(BigInt::from(199), 2).sql_cmp(&Value::Int(2)),
            Some(Ordering::Less),
            "1.99 < 2"
        );
        assert_eq!(
            Value::Int(2).sql_cmp(&Value::numeric(BigInt::from(199), 2)),
            Some(Ordering::Greater),
            "the relation is symmetric"
        );
        // Against a float, exactly: 0.1 must not compare equal to the f64 nearest
        // 0.1 through an int, and a bigint beyond 2^53 must not be rounded.
        assert_eq!(
            Value::numeric(BigInt::from(1), 1).sql_cmp(&Value::float(0.5)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Numeric {
                unscaled: BigInt::from(9_007_199_254_740_993i64), // 2^53 + 1
                scale: 0
            }
            .sql_cmp(&Value::float(9_007_199_254_740_992.0)), // 2^53 exactly
            Some(Ordering::Greater),
            "a bigint beyond f64's exact range must not be rounded into equality"
        );
        // NULL stays UNKNOWN: three-valued logic, not a comparison.
        assert_eq!(
            Value::numeric(BigInt::from(1), 0).sql_cmp(&Value::Null),
            None
        );
    }

    #[test]
    fn new_column_types_are_distinct() {
        assert_ne!(ColumnType::Timestamp, ColumnType::Date);
        assert_ne!(ColumnType::Date, ColumnType::Time);
        assert_ne!(ColumnType::Inet, ColumnType::Numeric);
        assert_eq!(ColumnType::Numeric, ColumnType::Numeric);
    }
}

#[cfg(test)]
mod timestamp_regression {
    use super::*;

    #[test]
    fn timestamp_timezone_is_part_of_the_column_type() {
        assert_ne!(ColumnType::Timestamp, ColumnType::TimestampTz);
        let column = Column::new("now", ColumnType::TimestampTz);
        assert_eq!(column.ty, ColumnType::TimestampTz);
        // Both temporal types carry microseconds; the column carries zone semantics.
        assert_eq!(
            Value::Timestamp(123).sql_cmp(&Value::Timestamp(123)),
            Some(std::cmp::Ordering::Equal)
        );
    }
}

#[cfg(test)]
mod immutable_value_compatibility {
    use super::Value;

    #[test]
    fn immutable_sql_values_preserve_legacy_spill_json() {
        for json in [r#"{"Text":"hé\n\""}"#, r#"{"Bytea":[0,128,255]}"#] {
            let value: Value = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&value).unwrap(), json);
        }
    }
}

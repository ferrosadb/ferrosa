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

//! Module: the total order ORDER BY sorts by.
//! Correctness: correct when [`Value::sort_cmp`] is a total order (reflexive,
//! antisymmetric, transitive over every pair of values) and agrees with
//! [`Value::sql_cmp`] wherever that is defined, except an integer beyond 2^53
//! against a float, which `sql_cmp` rounds and this compares exactly.
//! Last revised: 2026-12-11
//! Last changed: Created; ORDER BY and MIN/MAX used to fold an UNKNOWN
//! comparison to Equal.
//!
//! # Why
//!
//! `sql_cmp` is three-valued: NaN, a NULL array element and two incomparable
//! types are UNKNOWN. Folding UNKNOWN to `Equal` made NaN "equal" to 1.0 and to
//! 2.0 while 1.0 < 2.0. That is not an order, so a merge sort and a top-N heap
//! picked different rows, and the standard library's sort may panic on it.
//!
//! # The order (ascending)
//!
//! Values rank by kind: booleans, then numbers, then text, bytea, uuid,
//! timestamp, date, time, inet, jsonb, jsonpath, text arrays, arrays,
//! intervals, and NULL last. Within a kind:
//!
//! - numbers (`Int`, `Float`, `Numeric` together) by exact value, with every
//!   NaN equal to every other and greater than every number, `+Infinity`
//!   included, as PostgreSQL sorts them;
//! - arrays by element type, then element-wise under this order (so a NULL
//!   element sorts after any value, as in PostgreSQL), then by length;
//! - everything else by `sql_cmp`, which is total for one kind.
//!
//! PostgreSQL never holds two numeric kinds in one column: type resolution
//! coerces them first (int8 with float8 to float8). Exact comparison refines
//! that order, but breaks float8 ties differently (t_c86e62c4).

use std::cmp::Ordering;

use num_bigint::BigInt;

use crate::types::{cmp_numeric, ArrayValue, Value};

/// Kind rank; numbers share one. NULL is greatest (ASC NULLS LAST).
fn rank(v: &Value) -> u8 {
    match v {
        Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) | Value::Numeric { .. } => 2,
        Value::Text(_) => 5,
        Value::Bytea(_) => 6,
        Value::Uuid(_) => 7,
        Value::Timestamp(_) => 8,
        Value::Date(_) => 9,
        Value::Time(_) => 10,
        Value::Inet(_) => 11,
        Value::Jsonb(_) => 12,
        Value::JsonPath(_) => 13,
        Value::TextArray(_) => 14,
        Value::Array(_) => 15,
        Value::Interval(_) => 16,
        Value::Null => u8::MAX,
    }
}

impl Value {
    /// The ascending ORDER BY comparison: total, NULL greatest. `DESC`
    /// reverses it, which puts NULL first as PostgreSQL does.
    pub fn sort_cmp(&self, other: &Value) -> Ordering {
        let (ra, rb) = (rank(self), rank(other));
        if ra != rb {
            return ra.cmp(&rb);
        }
        match (self, other) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Array(a), Value::Array(b)) => array_cmp(a, b),
            _ if ra == 2 => number_cmp(self, other),
            // One kind other than numbers and arrays: `sql_cmp` is defined
            // for every such pair. Equal rank implies the same variant, so
            // the fallback is unreachable; it keeps the order total anyway.
            _ => self
                .sql_cmp(other)
                .unwrap_or_else(|| crate::spill::canonical_cmp(self, other)),
        }
    }
}

fn array_cmp(a: &ArrayValue, b: &ArrayValue) -> Ordering {
    a.elem
        .cmp(&b.elem)
        .then_with(|| {
            a.items
                .iter()
                .zip(b.items.iter())
                .map(|(x, y)| x.sort_cmp(y))
                .find(|o| *o != Ordering::Equal)
                .unwrap_or(Ordering::Equal)
        })
        .then_with(|| a.items.len().cmp(&b.items.len()))
}

/// Two numbers by exact value; NaN greatest.
fn number_cmp(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => float_cmp(x.0, y.0),
        (
            Value::Numeric {
                unscaled: ux,
                scale: sx,
            },
            Value::Numeric {
                unscaled: uy,
                scale: sy,
            },
        ) => cmp_numeric(ux, *sx, uy, *sy),
        (Value::Int(x), Value::Float(y)) => int_float_cmp(*x, y.0),
        (Value::Float(x), Value::Int(y)) => int_float_cmp(*y, x.0).reverse(),
        (Value::Int(x), Value::Numeric { unscaled, scale }) => {
            cmp_numeric(&BigInt::from(*x), 0, unscaled, *scale)
        }
        (Value::Numeric { unscaled, scale }, Value::Int(y)) => {
            cmp_numeric(unscaled, *scale, &BigInt::from(*y), 0)
        }
        (Value::Float(x), Value::Numeric { unscaled, scale }) => {
            float_numeric_cmp(x.0, unscaled, *scale)
        }
        (Value::Numeric { unscaled, scale }, Value::Float(y)) => {
            float_numeric_cmp(y.0, unscaled, *scale).reverse()
        }
        // Not numbers: `rank` routes only numbers here.
        _ => crate::spill::canonical_cmp(a, b),
    }
}

/// Floats with NaN equal to NaN and greater than everything; -0.0 == 0.0.
fn float_cmp(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        // Two non-NaN floats always compare.
        (false, false) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
    }
}

/// `a` against `f`, exactly. Rounding to the nearest float is monotone, so a
/// rounded `a` on one side of `f` puts `a` on that side; only a tie needs the
/// exact integer, and a tie means `f` is integral (or `2^63`, past any i64).
fn int_float_cmp(a: i64, f: f64) -> Ordering {
    if f.is_nan() {
        return Ordering::Less;
    }
    let rounded = a as f64;
    if rounded != f {
        return rounded.partial_cmp(&f).unwrap_or(Ordering::Equal);
    }
    if f >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    a.cmp(&(f as i64))
}

/// `f` against `unscaled * 10^-scale`, exactly: a finite float is
/// `m * 2^e`, and both sides are scaled to integers before comparing.
fn float_numeric_cmp(f: f64, unscaled: &BigInt, scale: i32) -> Ordering {
    if f.is_nan() {
        return Ordering::Greater;
    }
    if f.is_infinite() {
        return if f > 0.0 {
            Ordering::Greater
        } else {
            Ordering::Less
        };
    }
    let bits = f.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (mantissa, e) = if exp == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), exp - 1075)
    };
    let mut m = BigInt::from(mantissa);
    if bits >> 63 == 1 {
        m = -m;
    }
    let up10 = scale.max(0).unsigned_abs();
    let up2 = (-e).max(0).unsigned_abs();
    let lhs = (m << (e + up2 as i32).unsigned_abs()) * BigInt::from(10).pow(up10);
    let rhs = (unscaled * BigInt::from(10).pow((scale.max(0) - scale).unsigned_abs())) << up2;
    lhs.cmp(&rhs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_and_numerics_compare_exactly() {
        let n = |u: i64, s: i32| Value::numeric(BigInt::from(u), s);
        assert_eq!(Value::float(0.5).sort_cmp(&n(5, 1)), Ordering::Equal);
        assert_eq!(Value::float(0.1).sort_cmp(&n(1, 1)), Ordering::Greater);
        assert_eq!(Value::float(-2.0).sort_cmp(&n(-15, 1)), Ordering::Less);
        assert_eq!(Value::float(1e300).sort_cmp(&n(1, -300)), Ordering::Greater);
        assert_eq!(
            Value::float(f64::NAN).sort_cmp(&n(1, -300)),
            Ordering::Greater
        );
        assert_eq!(Value::Int(3).sort_cmp(&n(25, 1)), Ordering::Greater);
    }

    #[test]
    fn ints_and_floats_compare_exactly_past_2_pow_53() {
        let big = 9_007_199_254_740_993i64;
        let f = Value::float(big as f64);
        assert_eq!(Value::Int(big).sort_cmp(&f), Ordering::Greater);
        assert_eq!(Value::Int(big - 1).sort_cmp(&f), Ordering::Equal);
        assert_eq!(
            Value::Int(i64::MAX).sort_cmp(&Value::float(9.3e18)),
            Ordering::Less
        );
        assert_eq!(
            Value::Int(i64::MAX).sort_cmp(&Value::float(f64::INFINITY)),
            Ordering::Less
        );
    }
}

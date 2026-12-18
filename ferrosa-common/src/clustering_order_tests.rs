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

//! Tests for the one clustering comparator (t_8f93be9a).
//!
//! The differential properties encode random values exactly as the CQL
//! bridge stores them (big-endian, two's complement, IEEE bits, decimal as
//! `[i32 scale][varint]`) and check that the comparator orders the bytes as
//! the decoded values order, and that `encode_sort_key` orders bytewise as
//! the comparator does.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use super::*;
use proptest::prelude::*;

/// A composite key decoded for the oracle: (text, int, is a prefix).
type DecodedKey = (Vec<u8>, i32, bool);

const INT: &str = "org.apache.cassandra.db.marshal.Int32Type";

fn sort_key(c: &ClusteringComparator, v: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    c.encode_sort_key(v, &mut out);
    out
}

/// Minimal two's complement big-endian bytes, as the CQL varint encoder writes.
fn varint_bytes(v: i128) -> Vec<u8> {
    let full = v.to_be_bytes();
    normalize_varint(&full).to_vec()
}

fn decimal_bytes(unscaled: i128, scale: i32) -> Vec<u8> {
    let mut out = scale.to_be_bytes().to_vec();
    out.extend(varint_bytes(unscaled));
    out
}

fn composite(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for p in parts {
        out.extend_from_slice(&(p.len() as u16).to_be_bytes());
        out.extend_from_slice(p);
    }
    out
}

/// Exact decimal comparison by cross-multiplication (reference oracle).
fn decimal_ref_cmp(a: (i64, i32), b: (i64, i32)) -> Ordering {
    // a.0 * 10^-a.1 vs b.0 * 10^-b.1  ⇔  a.0 * 10^(s - a.1) vs b.0 * 10^(s - b.1)
    let s = a.1.max(b.1);
    let lhs = i128::from(a.0) * 10i128.pow((s - a.1) as u32);
    let rhs = i128::from(b.0) * 10i128.pow((s - b.1) as u32);
    lhs.cmp(&rhs)
}

// ---------------------------------------------------------------------------
// Per-type unit tests
// ---------------------------------------------------------------------------

#[test]
fn int_orders_negatives_first() {
    let mut rows: Vec<Vec<u8>> = [0i32, 1, 300, i32::MAX, i32::MIN, -300, -1]
        .iter()
        .map(|v| v.to_be_bytes().to_vec())
        .collect();
    let c = ClusteringComparator::from_types([INT]);
    rows.sort_by(|a, b| c.compare(a, b));
    let got: Vec<i32> = rows
        .iter()
        .map(|r| i32::from_be_bytes(r[..4].try_into().unwrap()))
        .collect();
    assert_eq!(got, vec![i32::MIN, -300, -1, 0, 1, 300, i32::MAX]);
}

#[test]
fn cql_and_marshal_spellings_agree() {
    for (cql, marshal) in [
        ("int", INT),
        ("bigint", "org.apache.cassandra.db.marshal.LongType"),
        ("timestamp", "org.apache.cassandra.db.marshal.TimestampType"),
        ("decimal", "org.apache.cassandra.db.marshal.DecimalType"),
        ("varint", "org.apache.cassandra.db.marshal.IntegerType"),
        ("timeuuid", "org.apache.cassandra.db.marshal.TimeUUIDType"),
        ("text", "org.apache.cassandra.db.marshal.UTF8Type"),
    ] {
        assert_eq!(ColumnKind::parse(cql), ColumnKind::parse(marshal), "{cql}");
    }
    let (kind, reversed) = ColumnKind::parse(
        "org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.Int32Type)",
    );
    assert_eq!(kind, ColumnKind::SignedInt { width: 4 });
    assert!(reversed);
}

#[test]
fn float_follows_java_float_compare() {
    let c = ClusteringComparator::from_types(["float"]);
    let f = |x: f32| x.to_be_bytes().to_vec();
    assert_eq!(c.compare(&f(-1000.5), &f(-0.5)), Ordering::Less);
    assert_eq!(c.compare(&f(-0.0), &f(0.0)), Ordering::Less);
    assert_eq!(c.compare(&f(f32::INFINITY), &f(f32::NAN)), Ordering::Less);
    assert_eq!(c.compare(&f(f32::NEG_INFINITY), &f(-1.0)), Ordering::Less);
    // NaNs with different payloads are distinct rows but adjacent.
    let other_nan = f32::from_bits(0x7fc0_0001).to_be_bytes().to_vec();
    assert_ne!(c.compare(&f(f32::NAN), &other_nan), Ordering::Equal);
    assert_eq!(c.compare(&other_nan, &f(f32::INFINITY)), Ordering::Greater);
}

#[test]
fn decimal_orders_numerically_and_keeps_distinct_encodings_distinct() {
    let c = ClusteringComparator::from_types(["decimal"]);
    let vals = [
        (0i64, 0i32),
        (1, 0),
        (-1, 0),
        (15, 1),
        (125, 1),
        (-125, 1),
        (25, 2),
        (-25, 2),
    ];
    let mut rows: Vec<Vec<u8>> = vals
        .iter()
        .map(|(u, s)| decimal_bytes(i128::from(*u), *s))
        .collect();
    rows.sort_by(|a, b| c.compare(a, b));
    let want: Vec<Vec<u8>> = [
        (-125i64, 1i32),
        (-1, 0),
        (-25, 2),
        (0, 0),
        (25, 2),
        (1, 0),
        (15, 1),
        (125, 1),
    ]
    .iter()
    .map(|(u, s)| decimal_bytes(i128::from(*u), *s))
    .collect();
    assert_eq!(rows, want);
    // 1.0 and 1.00 are numerically equal but stay distinct, adjacent rows.
    let one_0 = decimal_bytes(10, 1);
    let one_00 = decimal_bytes(100, 2);
    assert_ne!(c.compare(&one_0, &one_00), Ordering::Equal);
    assert_eq!(c.compare(&one_0, &decimal_bytes(11, 1)), Ordering::Less);
    assert_eq!(c.compare(&one_00, &decimal_bytes(11, 1)), Ordering::Less);
}

#[test]
fn decimal_beyond_sixteen_bytes_orders_numerically() {
    let c = ClusteringComparator::from_types(["decimal"]);
    // 2^200 and -(2^200) as varints, scale 0, against i128 values.
    let mut big = vec![0x01u8];
    big.extend(std::iter::repeat_n(0u8, 25));
    let mut neg_big = big.clone();
    for b in neg_big.iter_mut() {
        *b = !*b;
    }
    let mut carry = true;
    for b in neg_big.iter_mut().rev() {
        if carry {
            let (s, c2) = b.overflowing_add(1);
            *b = s;
            carry = c2;
        }
    }
    let wrap = |u: &[u8]| {
        let mut out = 0i32.to_be_bytes().to_vec();
        out.extend_from_slice(u);
        out
    };
    let max = decimal_bytes(i128::MAX, 0);
    let min = decimal_bytes(i128::MIN, 0);
    assert_eq!(c.compare(&wrap(&big), &max), Ordering::Greater);
    assert_eq!(c.compare(&wrap(&neg_big), &min), Ordering::Less);
    // 2^200 ≈ 1.607e60, so with scale 60 it is ~1.6: between 1 and 2.
    let mut scaled = 60i32.to_be_bytes().to_vec();
    scaled.extend_from_slice(&big);
    assert_eq!(c.compare(&scaled, &decimal_bytes(1, 0)), Ordering::Greater);
    assert_eq!(c.compare(&scaled, &decimal_bytes(2, 0)), Ordering::Less);
}

#[test]
fn varint_orders_numerically() {
    let c = ClusteringComparator::from_types(["varint"]);
    let vals = [
        0i128,
        128,
        1,
        127,
        i64::MAX as i128,
        i64::MIN as i128,
        -1,
        -256,
        i128::MAX,
        i128::MIN,
    ];
    let mut rows: Vec<Vec<u8>> = vals.iter().map(|v| varint_bytes(*v)).collect();
    rows.sort_by(|a, b| c.compare(a, b));
    let mut sorted = vals.to_vec();
    sorted.sort();
    assert_eq!(
        rows,
        sorted.iter().map(|v| varint_bytes(*v)).collect::<Vec<_>>()
    );
}

#[test]
fn timeuuid_orders_by_time_then_signed_lsb() {
    let c = ClusteringComparator::from_types(["timeuuid"]);
    // v1 UUID with time 0x0000_0000_0000_0001 vs time 0x0001_0000_0000_0000:
    // the second has a larger time_hi, though its time_low bytes are smaller.
    let early = [0, 0, 0, 2, 0, 0, 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let late = [0, 0, 0, 1, 0, 0, 0x10, 1, 0, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(c.compare(&early, &late), Ordering::Less);
    let mut lo = early;
    lo[8] = 0x80; // signed -128
    assert_eq!(c.compare(&lo, &early), Ordering::Less);
}

#[test]
fn text_component_compares_value_not_length_prefix() {
    let c = ClusteringComparator::from_types(["text", "int"]);
    let b = composite(&[b"b", &1i32.to_be_bytes()]);
    let aa = composite(&[b"aa", &1i32.to_be_bytes()]);
    assert_eq!(c.compare(&aa, &b), Ordering::Less);
    // Second component signed.
    let neg = composite(&[b"a", &(-1i32).to_be_bytes()]);
    let pos = composite(&[b"a", &1i32.to_be_bytes()]);
    assert_eq!(c.compare(&neg, &pos), Ordering::Less);
    // A prefix sorts before the keys it prefixes.
    let prefix = composite(&[b"a"]);
    assert_eq!(c.compare(&prefix, &neg), Ordering::Less);
}

#[test]
fn descending_columns_reverse_only_themselves() {
    let c = ClusteringComparator::with_directions(["int", "int"], [false, true]);
    let k = |a: i32, b: i32| composite(&[&a.to_be_bytes(), &b.to_be_bytes()]);
    assert_eq!(c.compare(&k(-1, 5), &k(1, 0)), Ordering::Less);
    assert_eq!(c.compare(&k(1, 5), &k(1, -5)), Ordering::Less);
    assert!(!c.is_ascending());
    assert!(c.ascending().is_ascending());
}

#[test]
fn empty_sorts_first_and_malformed_last() {
    let c = ClusteringComparator::from_types([INT]);
    let before = malformed_components_total();
    assert_eq!(c.compare(&[], &(-5i32).to_be_bytes()), Ordering::Less);
    assert_eq!(
        c.compare(&[1, 2], &i32::MAX.to_be_bytes()),
        Ordering::Greater
    );
    assert!(malformed_components_total() > before);
}

#[test]
fn bytewise_compatibility_matches_the_legacy_order() {
    assert!(ClusteringComparator::from_types(["text"]).is_bytewise_compatible());
    assert!(ClusteringComparator::from_types(["boolean", "date"]).is_bytewise_compatible());
    assert!(ClusteringComparator::from_types(Vec::<&str>::new()).is_bytewise_compatible());
    assert!(!ClusteringComparator::from_types(["text", "text"]).is_bytewise_compatible());
    assert!(!ClusteringComparator::from_types([INT]).is_bytewise_compatible());
    assert!(!ClusteringComparator::from_types(["timeuuid"]).is_bytewise_compatible());
}

#[test]
fn more_than_inline_columns_still_compare() {
    let types = vec!["int"; 10];
    let c = ClusteringComparator::from_types(&types);
    assert_eq!(c.len(), 10);
    let k = |last: i32| {
        let zero = 0i32.to_be_bytes();
        let last = last.to_be_bytes();
        let mut parts: Vec<&[u8]> = vec![&zero; 9];
        parts.push(&last);
        composite(&parts)
    };
    assert_eq!(c.compare(&k(-1), &k(1)), Ordering::Less);
}

// ---------------------------------------------------------------------------
// Differential properties: comparator order == decoded value order, and
// sort-key byte order == comparator order.
// ---------------------------------------------------------------------------

fn check_against<T: PartialOrd + std::fmt::Debug>(
    c: &ClusteringComparator,
    values: &[(T, Vec<u8>)],
    reference: impl Fn(&T, &T) -> Ordering,
) {
    for (x, xb) in values {
        for (y, yb) in values {
            let typed = c.compare(xb, yb);
            let want = reference(x, y);
            if want != Ordering::Equal {
                assert_eq!(typed, want, "{x:?} vs {y:?}");
            } else {
                assert_eq!(typed == Ordering::Equal, xb == yb, "{x:?} vs {y:?}");
            }
            let keys = sort_key(c, xb).cmp(&sort_key(c, yb));
            assert_eq!(keys, typed, "sort key disagrees: {x:?} vs {y:?}");
        }
    }
}

proptest! {
    #[test]
    fn prop_int_types(vals in proptest::collection::vec(any::<i64>(), 1..24)) {
        let c8 = ClusteringComparator::from_types(["bigint"]);
        let c4 = ClusteringComparator::from_types(["int"]);
        let c2 = ClusteringComparator::from_types(["smallint"]);
        let c1 = ClusteringComparator::from_types(["tinyint"]);
        check_against(&c8, &vals.iter().map(|v| (*v, v.to_be_bytes().to_vec())).collect::<Vec<_>>(), |a, b| a.cmp(b));
        check_against(&c4, &vals.iter().map(|v| (*v as i32, (*v as i32).to_be_bytes().to_vec())).collect::<Vec<_>>(), |a, b| a.cmp(b));
        check_against(&c2, &vals.iter().map(|v| (*v as i16, (*v as i16).to_be_bytes().to_vec())).collect::<Vec<_>>(), |a, b| a.cmp(b));
        check_against(&c1, &vals.iter().map(|v| (*v as i8, (*v as i8).to_be_bytes().to_vec())).collect::<Vec<_>>(), |a, b| a.cmp(b));
    }

    #[test]
    fn prop_timestamp(vals in proptest::collection::vec(any::<i64>(), 1..24)) {
        let c = ClusteringComparator::from_types(["org.apache.cassandra.db.marshal.TimestampType"]);
        check_against(&c, &vals.iter().map(|v| (*v, v.to_be_bytes().to_vec())).collect::<Vec<_>>(), |a, b| a.cmp(b));
    }

    #[test]
    fn prop_float_double(bits in proptest::collection::vec(any::<u64>(), 1..24)) {
        let java = |a: &f64, b: &f64| match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ => a.total_cmp(b),
        };
        let d = ClusteringComparator::from_types(["double"]);
        check_against(&d, &bits.iter().map(|b| (f64::from_bits(*b), b.to_be_bytes().to_vec())).collect::<Vec<_>>(), java);
        let f = ClusteringComparator::from_types(["float"]);
        let javaf = |a: &f32, b: &f32| java(&f64::from(*a), &f64::from(*b));
        check_against(&f, &bits.iter().map(|b| { let x = f32::from_bits(*b as u32); (x, x.to_be_bytes().to_vec()) }).collect::<Vec<_>>(), javaf);
    }

    #[test]
    fn prop_varint(vals in proptest::collection::vec(any::<i128>(), 1..24)) {
        let c = ClusteringComparator::from_types(["varint"]);
        check_against(&c, &vals.iter().map(|v| (*v, varint_bytes(*v))).collect::<Vec<_>>(), |a, b| a.cmp(b));
    }

    #[test]
    fn prop_decimal(vals in proptest::collection::vec((-1_000_000_000_000i64..1_000_000_000_000, -6i32..12), 1..24)) {
        let c = ClusteringComparator::from_types(["decimal"]);
        let values: Vec<((i64, i32), Vec<u8>)> = vals.iter().map(|(u, s)| ((*u, *s), decimal_bytes(i128::from(*u), *s))).collect();
        // Reference: exact value order (ties are distinct encodings).
        for (x, xb) in &values {
            for (y, yb) in &values {
                let want = decimal_ref_cmp(*x, *y);
                let typed = c.compare(xb, yb);
                if want != Ordering::Equal {
                    prop_assert_eq!(typed, want, "{:?} vs {:?}", x, y);
                } else {
                    prop_assert_eq!(typed == Ordering::Equal, xb == yb);
                }
                prop_assert_eq!(sort_key(&c, xb).cmp(&sort_key(&c, yb)), typed);
            }
        }
    }

    #[test]
    fn prop_uuid_sort_key_matches_compare(raw in proptest::collection::vec(any::<[u8; 16]>(), 1..24)) {
        for ty in ["uuid", "timeuuid", "org.apache.cassandra.db.marshal.LexicalUUIDType"] {
            let c = ClusteringComparator::from_types([ty]);
            for a in &raw {
                for b in &raw {
                    let typed = c.compare(a, b);
                    prop_assert_eq!(typed == Ordering::Equal, a == b);
                    prop_assert_eq!(sort_key(&c, a).cmp(&sort_key(&c, b)), typed);
                }
            }
        }
    }

    #[test]
    fn prop_composite_text_int_desc(rows in proptest::collection::vec((proptest::collection::vec(any::<u8>(), 0..6), any::<i32>(), any::<bool>()), 1..20), desc in any::<bool>()) {
        let c = ClusteringComparator::with_directions(["text", "int"], [false, desc]);
        let keys: Vec<(DecodedKey, Vec<u8>)> = rows.iter().map(|(t, i, prefix)| {
            let bytes = if *prefix { composite(&[t]) } else { composite(&[t, &i.to_be_bytes()]) };
            ((t.clone(), *i, *prefix), bytes)
        }).collect();
        for (x, xb) in &keys {
            for (y, yb) in &keys {
                let by_text = x.0.cmp(&y.0);
                let want = by_text.then_with(|| match (x.2, y.2) {
                    (true, true) => Ordering::Equal,
                    (true, false) => Ordering::Less,
                    (false, true) => Ordering::Greater,
                    (false, false) => if desc { y.1.cmp(&x.1) } else { x.1.cmp(&y.1) },
                });
                let typed = c.compare(xb, yb);
                prop_assert_eq!(typed, want, "{:?} vs {:?}", x, y);
                prop_assert_eq!(sort_key(&c, xb).cmp(&sort_key(&c, yb)), typed);
            }
        }
    }

    #[test]
    fn prop_arbitrary_bytes_sort_key_matches_compare(a in proptest::collection::vec(any::<u8>(), 0..12), b in proptest::collection::vec(any::<u8>(), 0..12)) {
        // Arbitrary (possibly malformed) keys against every family: the sort
        // key must still order exactly as the comparator, so a corrupt key can
        // never make the row-index trie reject a sorted run.
        for types in [vec!["int"], vec!["decimal"], vec!["text", "int"], vec!["varint", "double"], vec!["timeuuid", "decimal"]] {
            let c = ClusteringComparator::from_types(&types);
            let typed = c.compare(&a, &b);
            prop_assert_eq!(typed == Ordering::Equal, a == b);
            prop_assert_eq!(sort_key(&c, &a).cmp(&sort_key(&c, &b)), typed, "{:?}", types);
        }
    }
}

/// A predicate compares by value; a clustering key by value, then bytes.
#[test]
fn compare_values_treats_equal_decimals_of_different_scale_as_equal() {
    let (short, long) = (decimal_bytes(15, 1), decimal_bytes(150, 2));
    assert_eq!(
        ColumnKind::Decimal.compare_values(&short, &long),
        Ordering::Equal
    );
    assert_ne!(
        ClusteringComparator::from_types(["decimal"]).compare(&short, &long),
        Ordering::Equal,
        "distinct clustering keys stay distinct rows"
    );
    assert_eq!(
        ColumnKind::Decimal.compare_values(&decimal_bytes(-125, 1), &short),
        Ordering::Less
    );
    assert_eq!(
        ColumnKind::Decimal.compare_values(&[], &short),
        Ordering::Less,
        "an empty value sorts first"
    );
}

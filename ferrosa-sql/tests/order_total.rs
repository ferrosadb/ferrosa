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

//! ORDER BY is a total order that matches PostgreSQL.
//!
//! The expected sequences below were taken from PostgreSQL 16 and 17
//! (`SELECT x FROM (VALUES ...) t(x) ORDER BY x [DESC]`). A comparison that is
//! UNKNOWN in SQL (NaN, a NULL array element, two different numeric kinds) used
//! to be folded to "equal", which is not an order: the result then depended on
//! the order the rows arrived in.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use ferrosa_sql::exec::{hash_aggregate, sort, AggFunc, AggSpec, SortDir, SortKey, TryRowStream};
use ferrosa_sql::spill::{DirReserver, SpillCtx};
use ferrosa_sql::types::{ArrayElem, ArrayValue, Row, Value};
use ferrosa_sql::{execute, parse, Column, ColumnType, InMemoryTable, MapCatalog, RelSchema};
use num_bigint::BigInt;
use proptest::prelude::*;

fn in_memory_ctx(dir: &std::path::Path) -> SpillCtx {
    SpillCtx::new(Arc::new(DirReserver::new(dir)), u64::MAX)
}

fn stream(values: Vec<Value>) -> TryRowStream<'static> {
    Box::new(values.into_iter().map(|v| Ok(Row::new(vec![v]))))
}

fn sorted(values: Vec<Value>, dir: SortDir) -> Vec<Value> {
    let tmp = tempfile::tempdir().unwrap();
    let ctx = in_memory_ctx(tmp.path());
    let out = sort(stream(values), &[SortKey { col: 0, dir }], &ctx).unwrap();
    out.map(|r| r.unwrap().get(0).clone()).collect()
}

/// `SELECT x FROM t ORDER BY x <dir>` over a one-column table.
fn order_by(ty: ColumnType, values: &[Value], dir: &str) -> Vec<Value> {
    let table = InMemoryTable::new(
        RelSchema::new(vec![Column::new("x", ty)]),
        values.iter().map(|v| Row::new(vec![v.clone()])).collect(),
    );
    let catalog = MapCatalog::new().with_table("public", "t", Arc::new(table));
    let stmt = parse(&format!("SELECT x FROM t ORDER BY x {dir}")).unwrap();
    let result = execute(&stmt, &catalog, "public", &[]).unwrap();
    result.rows.iter().map(|r| r.get(0).clone()).collect()
}

fn f(x: f64) -> Value {
    Value::float(x)
}

fn int_array(items: &[Option<i64>]) -> Value {
    let items = items
        .iter()
        .map(|i| i.map_or(Value::Null, Value::Int))
        .collect();
    Value::Array(ArrayValue::new(ArrayElem::BigInt, items))
}

/// Debug text, so NaN compares equal to NaN and -0.0 differs from 0.0.
fn shown(values: &[Value]) -> Vec<String> {
    values.iter().map(|v| format!("{v:?}")).collect()
}

#[test]
fn floats_sort_with_nan_above_infinity_and_null_last() {
    let input = [
        f(f64::NAN),
        Value::Null,
        f(1.0),
        f(f64::INFINITY),
        f(0.0),
        f(f64::NEG_INFINITY),
    ];
    // PostgreSQL: -Infinity 0 1 Infinity NaN NULL.
    let asc = [
        f(f64::NEG_INFINITY),
        f(0.0),
        f(1.0),
        f(f64::INFINITY),
        f(f64::NAN),
        Value::Null,
    ];
    assert_eq!(
        shown(&order_by(ColumnType::Float, &input, "ASC")),
        shown(&asc)
    );
    // PostgreSQL: NULL NaN Infinity 1 0 -Infinity.
    let desc: Vec<Value> = asc.iter().rev().cloned().collect();
    assert_eq!(
        shown(&order_by(ColumnType::Float, &input, "DESC")),
        shown(&desc)
    );
}

#[test]
fn booleans_sort_false_true_null() {
    let input = [Value::Null, Value::Bool(true), Value::Bool(false)];
    let asc = [Value::Bool(false), Value::Bool(true), Value::Null];
    assert_eq!(order_by(ColumnType::Bool, &input, "ASC"), asc);
    let desc: Vec<Value> = asc.iter().rev().cloned().collect();
    assert_eq!(order_by(ColumnType::Bool, &input, "DESC"), desc);
}

#[test]
fn arrays_sort_a_null_element_after_every_value() {
    let input = [
        int_array(&[None]),
        Value::Null,
        int_array(&[Some(1), None]),
        int_array(&[Some(1), Some(2)]),
        int_array(&[Some(1)]),
        int_array(&[Some(0), Some(5)]),
    ];
    // PostgreSQL: {0,5} {1} {1,2} {1,NULL} {NULL} NULL.
    let asc = [
        int_array(&[Some(0), Some(5)]),
        int_array(&[Some(1)]),
        int_array(&[Some(1), Some(2)]),
        int_array(&[Some(1), None]),
        int_array(&[None]),
        Value::Null,
    ];
    let ty = ColumnType::Array(ArrayElem::BigInt);
    assert_eq!(order_by(ty, &input, "ASC"), asc);
}

/// `SELECT 2::int8 UNION ALL SELECT 1.5 UNION ALL SELECT 1 ORDER BY 1`: an
/// integer and a numeric in one column order by value (PostgreSQL: 1 1.5 2).
#[test]
fn integers_and_numerics_in_one_column_order_by_value() {
    let one_and_a_half = Value::numeric(BigInt::from(15), 1);
    let input = vec![Value::Int(2), one_and_a_half.clone(), Value::Int(1)];
    assert_eq!(
        sorted(input.clone(), SortDir::Asc),
        [Value::Int(1), one_and_a_half.clone(), Value::Int(2)]
    );
    assert_eq!(
        sorted(input, SortDir::Desc),
        [Value::Int(2), one_and_a_half, Value::Int(1)]
    );
}

/// PostgreSQL: `min` skips a NaN that `max` returns (NaN is the greatest
/// float), and an array with a NULL element is greater than one without.
#[test]
fn min_and_max_use_the_order_by_order() {
    let cases = [
        (vec![f(f64::NAN), f(1.0), f(2.0)], (f(1.0), f(f64::NAN))),
        (
            vec![int_array(&[Some(1), None]), int_array(&[Some(1), Some(2)])],
            (int_array(&[Some(1), Some(2)]), int_array(&[Some(1), None])),
        ),
    ];
    for (values, (min, max)) in cases {
        for input in [values.clone(), values.iter().rev().cloned().collect()] {
            let tmp = tempfile::tempdir().unwrap();
            let ctx = in_memory_ctx(tmp.path());
            let specs = [
                AggSpec::new(AggFunc::Min, Some(0)),
                AggSpec::new(AggFunc::Max, Some(0)),
            ];
            let out: Vec<Row> = hash_aggregate(stream(input.clone()), &[], &specs, &ctx)
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(out.len(), 1);
            assert_eq!(
                shown(&[out[0].get(0).clone(), out[0].get(1).clone()]),
                shown(&[min.clone(), max.clone()]),
                "min/max of {input:?}"
            );
        }
    }
}

/// Values with no two distinct representations of one value, so a total order
/// has exactly one sorted sequence.
fn any_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        Just(f(f64::NAN)),
        Just(f(f64::INFINITY)),
        Just(f(f64::NEG_INFINITY)),
        (-4i32..4).prop_map(|n| f(f64::from(n) + 0.5)),
        (-4i64..4).prop_map(Value::Int),
        (-4i64..4).prop_map(|n| Value::numeric(BigInt::from(n * 10 + 3), 1)),
        proptest::collection::vec(proptest::option::of(0i64..2), 0..3)
            .prop_map(|items| int_array(&items)),
    ]
}

proptest! {
    /// A total order sorts any arrangement of the same values into one
    /// sequence, ascending and descending.
    #[test]
    fn order_by_does_not_depend_on_arrival_order(
        values in proptest::collection::vec(any_value(), 0..24),
        seed in any::<u64>(),
    ) {
        let mut shuffled = values.clone();
        let mut state = seed | 1;
        for i in (1..shuffled.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            shuffled.swap(i, (state % (i as u64 + 1)) as usize);
        }
        for dir in [SortDir::Asc, SortDir::Desc] {
            prop_assert_eq!(
                shown(&sorted(values.clone(), dir)),
                shown(&sorted(shuffled.clone(), dir)),
                "{:?}", dir
            );
        }
    }
}

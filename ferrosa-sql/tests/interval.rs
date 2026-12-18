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

//! `interval`: text input, output, and `timestamp[tz] ± interval`
//! (`specs/in-process/pg-mbx-cache-sql.md` item 3; model
//! `specs/lean4/Ferrosa/Sql/Interval.lean`).
//!
//! Expected values are PostgreSQL 16's (IntervalStyle `postgres`, TimeZone UTC).

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use ferrosa_sql::types::{Column, ColumnType, RelSchema, Row, Value};
use ferrosa_sql::{
    execute, parse_statement, ExecError, InMemoryTable, Interval, MapCatalog, Statement,
};

const DAY: i64 = 86_400_000_000;
/// 2024-01-31 00:00:00 UTC.
const JAN31: i64 = 1_706_659_200_000_000;

fn catalog() -> MapCatalog {
    let schema = RelSchema::new(vec![
        Column::new("id", ColumnType::Int),
        Column::new("ts", ColumnType::TimestampTz),
    ]);
    let rows = vec![
        vec![Value::Int(1), Value::Timestamp(JAN31)],
        vec![Value::Int(2), Value::Timestamp(JAN31 - 40 * DAY)],
        vec![Value::Int(3), Value::Timestamp(JAN31 - 10 * DAY)],
    ];
    MapCatalog::new().with_table(
        "public",
        "t",
        Arc::new(InMemoryTable::new(
            schema,
            rows.into_iter().map(Row).collect(),
        )),
    )
}

fn run(sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>, ExecError> {
    let Statement::Select(stmt) =
        parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
    else {
        panic!("not a select: {sql}")
    };
    Ok(execute(&stmt, &catalog(), "public", params)?
        .rows
        .into_iter()
        .map(|r| r.0)
        .collect())
}

fn one(sql: &str, params: &[Value]) -> Value {
    let mut rows = run(sql, params).unwrap_or_else(|e| panic!("execute {sql}: {e}"));
    assert_eq!(rows.len(), 1, "{sql}");
    rows.remove(0).remove(0)
}

fn iv(months: i32, days: i32, micros: i64) -> Value {
    Value::Interval(Interval {
        months,
        days,
        micros,
    })
}

#[test]
fn text_input_keeps_months_days_and_time_separate() {
    let cases: &[(&str, Value)] = &[
        ("30 days", iv(0, 30, 0)),
        ("1 day", iv(0, 1, 0)),
        ("-1 day", iv(0, -1, 0)),
        ("2 hours", iv(0, 0, 2 * 3_600_000_000)),
        ("90 minutes", iv(0, 0, 90 * 60_000_000)),
        ("1 week", iv(0, 7, 0)),
        ("1 mon", iv(1, 0, 0)),
        ("1 year 2 months", iv(14, 0, 0)),
        ("1 day 02:00:00", iv(0, 1, 2 * 3_600_000_000)),
        ("00:00:01.5", iv(0, 0, 1_500_000)),
        ("  3 DAYS  ", iv(0, 3, 0)),
        ("1 day 1 day", iv(0, 2, 0)),
    ];
    for (text, want) in cases {
        assert_eq!(
            &one("SELECT $1::interval", &[Value::Text((*text).into())]),
            want,
            "{text}"
        );
    }
    assert_eq!(one("SELECT '30 days'::interval", &[]), iv(0, 30, 0));
}

#[test]
fn malformed_text_is_refused_with_22007() {
    for text in [
        "30 dayz",
        "",
        "days",
        "1 day 25:00:00x",
        "9999999999999 days",
    ] {
        match run("SELECT $1::interval", &[Value::Text(text.into())]) {
            Err(ExecError::Eval { sqlstate, .. }) => {
                assert!(
                    sqlstate == "22007" || sqlstate == "22008",
                    "{text}: {sqlstate}"
                )
            }
            other => panic!("{text:?} must be refused, got {other:?}"),
        }
    }
}

#[test]
fn output_text_is_postgresql_style() {
    let cases: &[(&str, &str)] = &[
        ("30 days", "30 days"),
        ("1 day", "1 day"),
        ("-1 day", "-1 days"),
        (
            "1 year 2 months 3 days 04:05:06",
            "1 year 2 mons 3 days 04:05:06",
        ),
        ("1 mon", "1 mon"),
        ("90 minutes", "01:30:00"),
        ("00:00:01.5", "00:00:01.5"),
        ("0 days", "00:00:00"),
    ];
    for (input, want) in cases {
        assert_eq!(
            one(
                "SELECT ($1::interval)::text",
                &[Value::Text((*input).into())]
            ),
            Value::Text((*want).into()),
            "{input}"
        );
    }
}

#[test]
fn timestamp_minus_and_plus_interval() {
    assert_eq!(
        one("SELECT ts - '1 day'::interval FROM t WHERE id = 1", &[]),
        Value::Timestamp(JAN31 - DAY)
    );
    assert_eq!(
        one(
            "SELECT ts + '1 day 02:00:00'::interval FROM t WHERE id = 1",
            &[]
        ),
        Value::Timestamp(JAN31 + DAY + 2 * 3_600_000_000)
    );
    assert_eq!(
        one("SELECT '2 hours'::interval + ts FROM t WHERE id = 1", &[]),
        Value::Timestamp(JAN31 + 2 * 3_600_000_000)
    );
}

#[test]
fn adding_a_month_clamps_to_the_end_of_the_target_month() {
    // 2024-01-31 + 1 month = 2024-02-29 (leap year); then the days and time apply.
    assert_eq!(
        one("SELECT ts + '1 mon'::interval FROM t WHERE id = 1", &[]),
        Value::Timestamp(JAN31 + 29 * DAY)
    );
    assert_eq!(
        one("SELECT ts - '1 year'::interval FROM t WHERE id = 1", &[]),
        Value::Timestamp(JAN31 - 365 * DAY)
    );
}

#[test]
fn mbx_cache_sweep_predicate_selects_rows_older_than_the_cutoff() {
    // `WHERE created_at < now() - $1::interval` with `$1 = '30 days'`, `now()` pinned
    // to the newest row so the test does not depend on the clock.
    let rows = run(
        "SELECT id FROM t WHERE ts < $2 - $1::interval ORDER BY id",
        &[Value::Text("30 days".into()), Value::Timestamp(JAN31)],
    )
    .expect("sweep predicate");
    assert_eq!(rows, vec![vec![Value::Int(2)]]);
}

#[test]
fn intervals_compare_by_postgresql_key() {
    assert_eq!(
        one("SELECT '1 day'::interval = '24 hours'::interval", &[]),
        Value::Bool(true)
    );
    assert_eq!(
        one("SELECT '1 mon'::interval < '31 days'::interval", &[]),
        Value::Bool(true)
    );
}

/// The SQL-standard typed literal `INTERVAL '…'` means `'…'::interval`, in any
/// expression position (t_e945d04e: mbx-cache writes `now() - interval '3 days'`).
#[test]
fn the_interval_typed_literal_is_a_cast_of_its_string() {
    assert_eq!(
        one("SELECT ts - interval '3 days' FROM t WHERE id = 1", &[]),
        Value::Timestamp(JAN31 - 3 * DAY)
    );
    assert_eq!(
        one(
            "SELECT ts + INTERVAL '1 day 02:00:00' FROM t WHERE id = 1",
            &[]
        ),
        Value::Timestamp(JAN31 + DAY + 2 * 3_600_000_000)
    );
    assert_eq!(
        one("SELECT interval '1 day' = '24 hours'::interval", &[]),
        Value::Bool(true)
    );
    assert_eq!(one("SELECT interval '3 days'", &[]), iv(0, 3, 0));
}

#[test]
fn the_interval_typed_literal_filters_rows() {
    let rows = run(
        "SELECT id FROM t WHERE ts < $1 - interval '30 days' ORDER BY id",
        &[Value::Timestamp(JAN31)],
    )
    .expect("typed-literal predicate");
    assert_eq!(rows, vec![vec![Value::Int(2)]]);
}

#[test]
fn a_malformed_interval_typed_literal_is_refused_with_22007() {
    match run("SELECT interval 'three days'", &[]) {
        Err(ExecError::Eval { sqlstate, .. }) => assert_eq!(sqlstate, "22007"),
        other => panic!("a malformed interval literal must be refused, got {other:?}"),
    }
}

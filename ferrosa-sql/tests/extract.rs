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

//! `EXTRACT(field FROM source)` and `date_part(field, source)` over timestamps,
//! dates and intervals. mbx-cache measures a row's age with
//! `EXTRACT(EPOCH FROM (now() - last_accessed_at))::float8`.
//!
//! Expected values are PostgreSQL 16's: `EXTRACT` is `numeric`, `date_part` is
//! `double precision`; an unknown field is 22023.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use ferrosa_sql::types::{Column, ColumnType, RelSchema, Row, Value};
use ferrosa_sql::{execute, parse_statement, ExecError, InMemoryTable, MapCatalog, Statement};
use num_bigint::BigInt;

/// 2024-01-31 13:45:30.25 UTC.
const TS: i64 = 1_706_708_730_250_000;

fn catalog() -> MapCatalog {
    let schema = RelSchema::new(vec![
        Column::new("id", ColumnType::Int),
        Column::new("ts", ColumnType::TimestampTz),
    ]);
    MapCatalog::new().with_table(
        "public",
        "t",
        Arc::new(InMemoryTable::new(
            schema,
            vec![Row(vec![Value::Int(1), Value::Timestamp(TS)])],
        )),
    )
}

fn run(sql: &str) -> Result<Value, ExecError> {
    let Statement::Select(stmt) =
        parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
    else {
        panic!("not a select: {sql}")
    };
    let mut rows = execute(&stmt, &catalog(), "public", &[])?.rows;
    assert_eq!(rows.len(), 1, "{sql}");
    Ok(rows.remove(0).0.remove(0))
}

fn one(sql: &str) -> Value {
    run(sql).unwrap_or_else(|e| panic!("execute {sql}: {e}"))
}

fn num(unscaled: i64, scale: i32) -> Value {
    Value::numeric(BigInt::from(unscaled), scale)
}

#[test]
fn extract_epoch_from_an_interval_is_its_seconds() {
    assert_eq!(
        one("SELECT EXTRACT(EPOCH FROM interval '3 days')"),
        num(259_200, 0)
    );
    assert_eq!(
        one("SELECT extract(epoch from interval '1 day 00:00:01.5')"),
        num(864_015, 1)
    );
    // PostgreSQL counts a month as 30 days and a year as 365.25 days.
    assert_eq!(
        one("SELECT EXTRACT(EPOCH FROM interval '1 mon')"),
        num(2_592_000, 0)
    );
}

#[test]
fn extract_epoch_of_an_age_is_a_float_after_the_cast() {
    assert_eq!(
        one("SELECT EXTRACT(EPOCH FROM (ts - (ts - interval '3 days')))::float8 AS age FROM t"),
        Value::float(259_200.0)
    );
    match one("SELECT EXTRACT(EPOCH FROM (now() - ts))::float8 FROM t") {
        Value::Float(age) => assert!(age.0 > 0.0, "an age in the past is positive"),
        other => panic!("expected a float, got {other:?}"),
    }
}

#[test]
fn extract_fields_of_a_timestamp() {
    assert_eq!(
        one("SELECT EXTRACT(EPOCH FROM ts) FROM t"),
        num(1_706_708_730_250_000, 6)
    );
    assert_eq!(one("SELECT EXTRACT(YEAR FROM ts) FROM t"), num(2024, 0));
    assert_eq!(one("SELECT EXTRACT(MONTH FROM ts) FROM t"), num(1, 0));
    assert_eq!(one("SELECT EXTRACT(DAY FROM ts) FROM t"), num(31, 0));
    assert_eq!(one("SELECT EXTRACT(HOUR FROM ts) FROM t"), num(13, 0));
    assert_eq!(one("SELECT EXTRACT(MINUTE FROM ts) FROM t"), num(45, 0));
    assert_eq!(one("SELECT EXTRACT(SECOND FROM ts) FROM t"), num(3025, 2));
}

#[test]
fn date_part_is_the_double_precision_form() {
    assert_eq!(
        one("SELECT date_part('epoch', interval '2 hours')"),
        Value::float(7200.0)
    );
    assert_eq!(
        one("SELECT date_part('hour', ts) FROM t"),
        Value::float(13.0)
    );
}

#[test]
fn an_unknown_field_is_refused_with_22023() {
    match run("SELECT EXTRACT(FORTNIGHT FROM ts) FROM t") {
        Err(ExecError::Eval { sqlstate, .. }) => assert_eq!(sqlstate, "22023"),
        other => panic!("expected 22023, got {other:?}"),
    }
}

#[test]
fn extract_of_null_is_null() {
    assert_eq!(
        one("SELECT EXTRACT(EPOCH FROM NULL::interval)"),
        Value::Null
    );
}

#[test]
fn a_timestamp_minus_a_timestamp_is_an_interval_of_days_and_time() {
    use ferrosa_sql::Interval;
    assert_eq!(
        one("SELECT ts - (ts - interval '1 day 12:00:00') FROM t"),
        Value::Interval(Interval {
            months: 0,
            days: 1,
            micros: 12 * 3_600_000_000
        })
    );
    assert_eq!(
        one("SELECT (ts - interval '1 day 12:00:00') - ts FROM t"),
        Value::Interval(Interval {
            months: 0,
            days: -1,
            micros: -12 * 3_600_000_000
        })
    );
}

// ── date_trunc ────────────────────────────────────────────────────────────────

/// t_607e9edb — `date_trunc('day', ts)` truncates to the start of the unit.
///
/// The nmbrs smoke reported this as a 42601 parse error. It now parses (an
/// unrecognised function name reaches the engine), and fails there with 42883
/// "function date_trunc is not supported". PostgreSQL answers it.
///
/// `TS` is 2024-01-31 13:45:30.25 UTC, so truncating to 'day' is midnight that day.
///
/// RED as written: `one(...)` panics with 42883, so no value is asserted yet.
#[test]
fn date_trunc_truncates_a_timestamp_to_the_start_of_the_unit() {
    // Truncating to day drops the time of day: 2024-01-31 00:00:00 UTC.
    assert_eq!(
        one("SELECT date_trunc('day', ts) FROM t"),
        Value::Timestamp(1_706_659_200_000_000),
        "date_trunc to day is midnight of the same date"
    );
    // Truncating to 'month' drops the day and the time: 2024-01-01 00:00:00 UTC.
    assert_eq!(
        one("SELECT date_trunc('month', ts) FROM t"),
        Value::Timestamp(1_704_067_200_000_000),
        "date_trunc to month is the first of the month"
    );
    // 'second' keeps whole seconds and drops the fractional part.
    assert_eq!(
        one("SELECT date_trunc('second', ts) FROM t"),
        Value::Timestamp(1_706_708_730_000_000),
        "date_trunc to second drops the microseconds"
    );

    // 'hour' zeroes the minutes and seconds; 'minute' zeroes the seconds.
    assert_eq!(
        one("SELECT date_trunc('hour', ts) FROM t"),
        Value::Timestamp(1_706_706_000_000_000),
        "date_trunc to hour"
    );
    assert_eq!(
        one("SELECT date_trunc('minute', ts) FROM t"),
        Value::Timestamp(1_706_708_700_000_000),
        "date_trunc to minute"
    );

    // 'year' and 'quarter' step back to the start of the larger unit:
    // 2024-01-31 is in Q1, so the quarter starts 2024-01-01 too.
    assert_eq!(
        one("SELECT date_trunc('year', ts) FROM t"),
        Value::Timestamp(1_704_067_200_000_000),
        "date_trunc to year is the first of January"
    );
    assert_eq!(
        one("SELECT date_trunc('quarter', ts) FROM t"),
        Value::Timestamp(1_704_067_200_000_000),
        "January is in Q1, which starts at the same instant as the year"
    );
}

/// A timestamp before 1970 truncates to the start of its OWN day, not the next one.
///
/// The truncation floors (div_euclid/rem_euclid) rather than truncating toward zero.
/// Truncating toward zero would put 1969-12-31 23:59:59 in 1970-01-01 00:00:00 — the
/// wrong day, off by one. This is the case a floor and a truncate disagree on.
#[test]
fn date_trunc_before_1970_stays_in_its_own_day() {
    // 1969-12-31 23:59:59.999999 UTC is -1 microsecond from the epoch.
    let sql = "SELECT date_trunc('day', TIMESTAMP '1969-12-31 23:59:59.999999')";
    assert_eq!(
        one(sql),
        Value::Timestamp(-86_400_000_000),
        "one microsecond before 1970 truncates to 1969-12-31 00:00:00, not to the epoch"
    );
}

/// An unknown unit is refused by name, not guessed.
#[test]
fn date_trunc_refuses_an_unknown_unit() {
    let err = run("SELECT date_trunc('fortnight', ts) FROM t")
        .expect_err("a unit this engine does not know must be refused");
    match err {
        ExecError::Eval { sqlstate, .. } => assert_eq!(sqlstate, "22023", "{err:?}"),
        other => panic!("expected an Eval error, got {other:?}"),
    }
}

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

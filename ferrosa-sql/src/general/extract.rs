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

//! `EXTRACT(field FROM source)` / `date_part('field', source)` over `timestamp[tz]`,
//! `date` and `interval`.
//!
//! Every field is computed EXACTLY as a count of microseconds (or a whole number)
//! and returned as `numeric`, which is what PostgreSQL 14+ `EXTRACT` returns;
//! `date_part` converts that to `double precision`. Timestamps are UTC (the engine
//! stores timestamptz as UTC microseconds and only the UTC zone is supported).
//!
//! An unrecognized field is 22023 ("unit not recognized"); a field PostgreSQL knows
//! but this type does not have (`hour` of a `date`), or one not implemented here,
//! is 0A000. Neither is ever answered with a guess.
//!
//! Last revised: 2026-12-07

use num_bigint::BigInt;

use super::eval::civil_from_days;
use crate::plan::ExecError;
use crate::types::{Interval, Value};

const SECOND: i64 = 1_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;

/// A field value: `unscaled * 10^-scale`.
type Exact = (i128, i32);

/// `EXTRACT(field FROM source)` as `numeric`; NULL in, NULL out.
pub(super) fn extract(field: &Value, source: &Value) -> Result<Value, ExecError> {
    let field = match field {
        Value::Null => return Ok(Value::Null),
        Value::Text(text) => text.as_str().to_ascii_lowercase(),
        other => {
            return Err(ExecError::eval(
                "42883",
                format!("EXTRACT/date_part field must be text, not {other:?}"),
            ))
        }
    };
    let exact = match source {
        Value::Null => return Ok(Value::Null),
        Value::Timestamp(micros) => of_timestamp(&field, *micros)?,
        Value::Date(days) => of_date(&field, *days)?,
        Value::Interval(iv) => of_interval(&field, iv)?,
        other => {
            return Err(ExecError::eval(
                "42883",
                format!("function extract({field}, {other:?}) does not exist"),
            ))
        }
    };
    Ok(Value::numeric(BigInt::from(exact.0), exact.1))
}

/// `date_part('field', source)`: [`extract`] as `double precision`.
pub(super) fn date_part(field: &Value, source: &Value) -> Result<Value, ExecError> {
    match extract(field, source)? {
        Value::Numeric { unscaled, scale } => {
            let text = super::eval::numeric_text(&unscaled, scale);
            let x: f64 = text.parse().map_err(|_| {
                ExecError::eval("22003", format!("date_part result {text} is not a double"))
            })?;
            Ok(Value::float(x))
        }
        other => Ok(other),
    }
}

/// `date_trunc('unit', source)`: the timestamp truncated to the start of that unit.
///
/// PostgreSQL rounds DOWN to the start of the unit: 'day' gives midnight of the same
/// date, 'month' the first of the month, 'hour' zeroes the minutes and seconds. The
/// sign is handled by flooring, not truncating toward zero, so a timestamp before
/// 1970 truncates to the start of its own day rather than the next one.
///
/// The supported units are the ones `EXTRACT` answers for a timestamp, which is what
/// keeps the two functions telling the same story; a unit this engine does not know
/// is 22023 and a known unit it will not do is 0A000, neither ever a guess.
pub(super) fn date_trunc(unit: &Value, source: &Value) -> Result<Value, ExecError> {
    let unit = match unit {
        Value::Null => return Ok(Value::Null),
        Value::Text(text) => text.as_str().to_ascii_lowercase(),
        other => {
            return Err(ExecError::eval(
                "42883",
                format!("date_trunc unit must be text, not {other:?}"),
            ))
        }
    };
    let micros = match source {
        Value::Null => return Ok(Value::Null),
        Value::Timestamp(micros) => *micros,
        Value::Date(days) => i64::from(*days) * DAY,
        other => {
            return Err(ExecError::eval(
                "42883",
                format!("function date_trunc({unit}, {other:?}) does not exist"),
            ))
        }
    };
    Ok(Value::Timestamp(truncated_micros(&unit, micros)?))
}

/// The microsecond instant `unit` truncation produces for `micros`.
fn truncated_micros(unit: &str, micros: i64) -> Result<i64, ExecError> {
    // Floor division, so a pre-1970 instant stays inside its own day/month.
    let days = micros.div_euclid(DAY);
    let (y, m, _) = civil_from_days(days);
    let start_of_day = days * DAY;
    Ok(match unit {
        "microsecond" | "microseconds" | "us" => micros,
        "millisecond" | "milliseconds" | "ms" => micros - micros.rem_euclid(1_000),
        "second" | "seconds" | "sec" => micros - micros.rem_euclid(SECOND),
        "minute" | "minutes" | "min" => micros - micros.rem_euclid(MINUTE),
        "hour" | "hours" => micros - micros.rem_euclid(HOUR),
        "day" | "days" => start_of_day,
        // Day-of-week truncation returns the start of that ISO week (Monday).
        "week" => start_of_day - ((days + 3).rem_euclid(7)) * DAY,
        "month" | "months" | "mon" => super::eval::days_from_civil(y, m, 1) * DAY,
        "quarter" => super::eval::days_from_civil(y, ((m - 1) / 3) * 3 + 1, 1) * DAY,
        "year" | "years" => super::eval::days_from_civil(y, 1, 1) * DAY,
        "decade" | "decades" => super::eval::days_from_civil((y / 10) * 10, 1, 1) * DAY,
        "century" | "centuries" => {
            // PostgreSQL's century numbering: 2001..=2100 is the 21st.
            let start = ((y - 1) / 100) * 100 + 1;
            super::eval::days_from_civil(start, 1, 1) * DAY
        }
        "millennium" | "millennia" => {
            let start = ((y - 1) / 1000) * 1000 + 1;
            super::eval::days_from_civil(start, 1, 1) * DAY
        }
        other => return Err(unknown_or_unsupported(other, "timestamp")),
    })
}

fn of_timestamp(field: &str, micros: i64) -> Result<Exact, ExecError> {
    let days = micros.div_euclid(DAY);
    let of_day = micros.rem_euclid(DAY);
    let (y, m, d) = civil_from_days(days);
    Ok(match field {
        "epoch" => (i128::from(micros), 6),
        "year" | "years" => (i128::from(y), 0),
        "month" | "months" | "mon" => (i128::from(m), 0),
        "day" | "days" => (i128::from(d), 0),
        "hour" | "hours" => (i128::from(of_day / HOUR), 0),
        "minute" | "minutes" | "min" => (i128::from(of_day % HOUR / MINUTE), 0),
        "second" | "seconds" | "sec" => (i128::from(of_day % MINUTE), 6),
        "milliseconds" | "millisecond" | "ms" => (i128::from(of_day % MINUTE), 3),
        "microseconds" | "microsecond" | "us" => (i128::from(of_day % MINUTE), 0),
        "dow" => (i128::from((days + 4).rem_euclid(7)), 0),
        "doy" => (i128::from(day_of_year(days, y)), 0),
        other => return Err(unknown_or_unsupported(other, "timestamp")),
    })
}

fn of_date(field: &str, days: i32) -> Result<Exact, ExecError> {
    let days = i64::from(days);
    let (y, m, d) = civil_from_days(days);
    Ok(match field {
        "epoch" => (i128::from(days) * i128::from(DAY / SECOND), 0),
        "year" | "years" => (i128::from(y), 0),
        "month" | "months" | "mon" => (i128::from(m), 0),
        "day" | "days" => (i128::from(d), 0),
        "dow" => (i128::from((days + 4).rem_euclid(7)), 0),
        "doy" => (i128::from(day_of_year(days, y)), 0),
        other => return Err(unknown_or_unsupported(other, "date")),
    })
}

fn of_interval(field: &str, iv: &Interval) -> Result<Exact, ExecError> {
    let months = i128::from(iv.months);
    Ok(match field {
        // PostgreSQL: a year is 365.25 days, a remaining month 30 days.
        "epoch" => {
            let year_micros = (months / 12) * (36_525 * i128::from(DAY)) / 100;
            let month_micros = (months % 12) * 30 * i128::from(DAY);
            let total = year_micros
                + month_micros
                + i128::from(iv.days) * i128::from(DAY)
                + i128::from(iv.micros);
            (total, 6)
        }
        "year" | "years" => (months / 12, 0),
        "month" | "months" | "mon" => (months % 12, 0),
        "day" | "days" => (i128::from(iv.days), 0),
        "hour" | "hours" => (i128::from(iv.micros / HOUR), 0),
        "minute" | "minutes" | "min" => (i128::from(iv.micros % HOUR / MINUTE), 0),
        "second" | "seconds" | "sec" => (i128::from(iv.micros % MINUTE), 6),
        "milliseconds" | "millisecond" | "ms" => (i128::from(iv.micros % MINUTE), 3),
        "microseconds" | "microsecond" | "us" => (i128::from(iv.micros % MINUTE), 0),
        other => return Err(unknown_or_unsupported(other, "interval")),
    })
}

fn day_of_year(days: i64, year: i64) -> i64 {
    days - super::eval::days_from_civil(year, 1, 1) + 1
}

/// Fields PostgreSQL recognizes that this engine does not answer for some type.
const KNOWN_FIELDS: &[&str] = &[
    "epoch",
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "milliseconds",
    "microseconds",
    "dow",
    "doy",
    "isodow",
    "isoyear",
    "week",
    "quarter",
    "decade",
    "century",
    "millennium",
    "julian",
    "timezone",
    "timezone_hour",
    "timezone_minute",
];

fn unknown_or_unsupported(field: &str, ty: &str) -> ExecError {
    if KNOWN_FIELDS.contains(&field) {
        ExecError::eval(
            "0A000",
            format!("unit \"{field}\" not supported for type {ty}"),
        )
    } else {
        ExecError::eval(
            "22023",
            format!("unit \"{field}\" not recognized for type {ty}"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_year_of_interval_is_365_and_a_quarter_days() {
        let iv = Interval {
            months: 12,
            days: 0,
            micros: 0,
        };
        assert_eq!(
            of_interval("epoch", &iv).unwrap(),
            (31_557_600 * 1_000_000, 6)
        );
    }

    #[test]
    fn a_timestamp_before_1970_has_calendar_fields() {
        // 1969-12-31 23:59:59 UTC.
        let micros = -SECOND;
        assert_eq!(of_timestamp("year", micros).unwrap(), (1969, 0));
        assert_eq!(of_timestamp("hour", micros).unwrap(), (23, 0));
        assert_eq!(of_timestamp("dow", micros).unwrap(), (3, 0));
    }

    #[test]
    fn a_known_field_missing_for_the_type_is_0a000() {
        match of_date("hour", 0) {
            Err(ExecError::Eval { sqlstate, .. }) => assert_eq!(sqlstate, "0A000"),
            other => panic!("{other:?}"),
        }
    }
}

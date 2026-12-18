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

//! Calendar and two-dimensional spatial values. The internal discriminant
//! keeps a typed value distinct from a plain map during Bolt projection.
use crate::error::{GraphError, Result};
use serde_json::{json, Value};
use time::{
    format_description::well_known::Rfc3339, macros::format_description, Date, OffsetDateTime, Time,
};

fn invalid() -> GraphError {
    GraphError::Validation("invalid temporal or spatial value".into())
}
fn date_value(date: Date) -> Value {
    json!({"__ferrosa_value":"date","year":date.year(),"month":date.month() as u8,"day":date.day(),"epochDays":date.to_julian_day()-2_440_588})
}
fn date(v: &Value) -> Result<Date> {
    if v["__ferrosa_value"] != "date" {
        return Err(invalid());
    }
    let day = v["epochDays"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .and_then(|n| n.checked_add(2_440_588))
        .ok_or_else(invalid)?;
    Date::from_julian_day(day).map_err(|_| invalid())
}
fn duration(months: i64, days: i64) -> Value {
    json!({"__ferrosa_value":"duration","months":months,"days":days})
}

pub(super) fn add_days(left: &Value, right: &Value) -> Result<Value> {
    let days = right["days"].as_i64().ok_or_else(invalid)?;
    if right["months"] != 0 || days.unsigned_abs() > u32::MAX as u64 {
        return Err(invalid());
    }
    Ok(date_value(
        date(left)?
            .checked_add(time::Duration::days(days))
            .ok_or_else(invalid)?,
    ))
}

fn between(start: Date, end: Date) -> Result<Value> {
    if start > end {
        let diff = between(end, start)?;
        return Ok(duration(
            -diff["months"].as_i64().ok_or_else(invalid)?,
            -diff["days"].as_i64().ok_or_else(invalid)?,
        ));
    }
    let mut months = i64::from(end.year() - start.year()) * 12 + i64::from(end.month() as u8)
        - i64::from(start.month() as u8);
    let mut cursor = end;
    if start.day() > end.day() {
        months -= 1;
        cursor = end
            .replace_day(1)
            .ok()
            .and_then(|d| d.previous_day())
            .ok_or_else(invalid)?;
    }
    let aligned = cursor
        .replace_day(start.day().min(cursor.month().length(cursor.year())))
        .map_err(|_| invalid())?;
    Ok(duration(months, (end - aligned).whole_days()))
}

pub(super) fn scalar(name: &str, args: &[Value]) -> Result<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    match (name, args) {
        ("date", [Value::String(s)]) => Ok(date_value(
            Date::parse(s, format_description!("[year]-[month]-[day]")).map_err(|_| invalid())?,
        )),
        ("datetime", [Value::String(s)]) => {
            let dt = OffsetDateTime::parse(s, &Rfc3339).map_err(|_| invalid())?;
            Ok(
                json!({"__ferrosa_value":"datetime","year":dt.year(),"month":dt.month() as u8,"day":dt.day(),"hour":dt.hour(),"minute":dt.minute(),"second":dt.second(),"millisecond":dt.millisecond(),"epochSeconds":dt.unix_timestamp(),"nanosecond":dt.nanosecond(),"offsetSeconds":dt.offset().whole_seconds()}),
            )
        }
        ("localtime", [Value::String(s)]) => {
            let t = Time::parse(
                s,
                format_description!("[hour]:[minute]:[second][optional [.[subsecond]]]"),
            )
            .map_err(|_| invalid())?;
            Ok(
                json!({"__ferrosa_value":"localtime","hour":t.hour(),"minute":t.minute(),"second":t.second(),"nanosecond":t.nanosecond(),"nanos":(t-Time::MIDNIGHT).whole_nanoseconds() as i64}),
            )
        }
        ("duration", [Value::Object(map)]) if map.len() == 1 => Ok(duration(
            0,
            map.get("days")
                .and_then(Value::as_i64)
                .ok_or_else(invalid)?,
        )),
        ("duration.between", [a, b]) => between(date(a)?, date(b)?),
        ("point", [Value::Object(map)]) if map.len() == 2 => {
            let geographic = map.contains_key("latitude");
            let (x, y) = if geographic {
                ("longitude", "latitude")
            } else {
                ("x", "y")
            };
            let number = |key: &str| map.get(key).and_then(Value::as_f64).ok_or_else(invalid);
            let (x, y) = (number(x)?, number(y)?);
            if geographic && (!(-90.0..=90.0).contains(&y) || !(-180.0..=180.0).contains(&x)) {
                return Err(invalid());
            }
            let mut value = json!({"__ferrosa_value":"point","x":x,"y":y,"srid":if geographic {4326}else{7203}});
            if geographic {
                value["longitude"] = json!(x);
                value["latitude"] = json!(y);
            }
            Ok(value)
        }
        ("point.distance", [a, b]) if a["srid"] == 7203 && b["srid"] == 7203 => {
            let delta = |key: &str| -> Result<f64> {
                Ok(a[key].as_f64().ok_or_else(invalid)? - b[key].as_f64().ok_or_else(invalid)?)
            };
            Ok(Value::from(delta("x")?.hypot(delta("y")?)))
        }
        _ => Err(invalid()),
    }
}

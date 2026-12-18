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

//! `interval`: text input, PostgreSQL-style output, and `timestamp ± interval`
//! (`specs/in-process/pg-mbx-cache-sql.md` item 3; model
//! `specs/lean4/Ferrosa/Sql/Interval.lean`).
//!
//! Input accepts PostgreSQL's verbose form: `[@] quantity unit [quantity unit ...]
//! [hh:mm[:ss[.frac]]] [ago]`. A bare number is seconds. Fractions spill down the
//! way PostgreSQL's do (`1.5 days` = 1 day 12:00:00, `1.5 mons` = 1 mon 15 days).
//! ISO 8601 (`P1D`) and SQL-standard (`1-2`) forms are refused (22007), never
//! guessed at.

use super::eval::{civil_from_days, days_from_civil};
use crate::plan::ExecError;
use crate::types::Interval;

type R<T> = Result<T, ExecError>;

const DAY: i64 = Interval::DAY_MICROS;
const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;
const SECOND: i64 = 1_000_000;

fn bad(input: &str) -> ExecError {
    ExecError::eval(
        "22007",
        format!("invalid input syntax for type interval: \"{input}\""),
    )
}

fn overflow() -> ExecError {
    ExecError::eval("22008", "interval field value out of range")
}

/// Where a unit's quantity goes.
#[derive(Clone, Copy)]
enum Unit {
    Months(i64),
    Days(i64),
    Micros(i64),
}

fn unit(word: &str) -> Option<Unit> {
    Some(match word {
        "microsecond" | "microseconds" | "us" | "usec" | "usecs" => Unit::Micros(1),
        "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" => Unit::Micros(1_000),
        "second" | "seconds" | "s" | "sec" | "secs" => Unit::Micros(SECOND),
        "minute" | "minutes" | "m" | "min" | "mins" => Unit::Micros(MINUTE),
        "hour" | "hours" | "h" | "hr" | "hrs" => Unit::Micros(HOUR),
        "day" | "days" | "d" => Unit::Days(1),
        "week" | "weeks" | "w" => Unit::Days(7),
        "month" | "months" | "mon" | "mons" => Unit::Months(1),
        "year" | "years" | "y" | "yr" | "yrs" => Unit::Months(12),
        "decade" | "decades" => Unit::Months(120),
        "century" | "centuries" => Unit::Months(1_200),
        "millennium" | "millennia" | "millenniums" => Unit::Months(12_000),
        _ => return None,
    })
}

/// Accumulates the three fields with overflow checks.
#[derive(Default)]
struct Acc {
    months: i64,
    days: i64,
    micros: i64,
}

impl Acc {
    fn months(&mut self, n: i64) -> Option<()> {
        self.months = self.months.checked_add(n)?;
        Some(())
    }
    fn days(&mut self, n: i64) -> Option<()> {
        self.days = self.days.checked_add(n)?;
        Some(())
    }
    fn micros(&mut self, n: i64) -> Option<()> {
        self.micros = self.micros.checked_add(n)?;
        Some(())
    }

    fn finish(self, negate: bool) -> Option<Interval> {
        let sign = if negate { -1 } else { 1 };
        Some(Interval {
            months: i32::try_from(self.months.checked_mul(sign)?).ok()?,
            days: i32::try_from(self.days.checked_mul(sign)?).ok()?,
            micros: self.micros.checked_mul(sign)?,
        })
    }
}

/// A signed decimal quantity: `whole + frac_num / frac_den`, both with `neg`'s sign.
struct Quantity {
    neg: bool,
    whole: i64,
    frac_num: i64,
    frac_den: i64,
}

fn quantity(text: &str) -> Option<Quantity> {
    if text.is_empty() {
        return None;
    }
    let (neg, digits) = match text.as_bytes()[0] {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && frac.is_empty()) || !all_digits(whole) || !all_digits(frac) {
        return None;
    }
    // Nine fractional digits are below a microsecond of any unit up to a millennium's
    // month count; further digits cannot change the result.
    let frac = frac.split_at(frac.len().min(9)).0;
    Some(Quantity {
        neg,
        whole: if whole.is_empty() {
            0
        } else {
            whole.parse().ok()?
        },
        frac_num: if frac.is_empty() {
            0
        } else {
            frac.parse().ok()?
        },
        frac_den: pow10(frac.len()),
    })
}

/// `10^n` for the at most nine fractional digits `quantity` keeps.
fn pow10(n: usize) -> i64 {
    let mut p = 1i64;
    let mut i = 0;
    while i < n {
        p *= 10;
        i += 1;
    }
    p
}

/// `round(num * scale / den)`, half away from zero, in `i128` so it cannot overflow.
fn scaled(num: i64, scale: i64, den: i64) -> Option<i64> {
    let p = num as i128 * scale as i128;
    let d = den as i128;
    let q = (p + d / 2) / d;
    if q < i64::MIN as i128 || q > i64::MAX as i128 {
        return None;
    }
    Some(q as i64)
}

fn apply(acc: &mut Acc, q: &Quantity, u: Unit) -> Option<()> {
    let s = if q.neg { -1 } else { 1 };
    match u {
        Unit::Micros(per) => {
            acc.micros(q.whole.checked_mul(per)?.checked_mul(s)?)?;
            acc.micros(scaled(q.frac_num, per, q.frac_den)? * s)
        }
        Unit::Days(per) => {
            acc.days(q.whole.checked_mul(per)?.checked_mul(s)?)?;
            acc.micros(scaled(q.frac_num, per.checked_mul(DAY)?, q.frac_den)? * s)
        }
        Unit::Months(per) => {
            acc.months(q.whole.checked_mul(per)?.checked_mul(s)?)?;
            if per >= 12 {
                // Fractional years become whole months (PostgreSQL rounds to months).
                return acc.months(scaled(q.frac_num, per, q.frac_den)? * s);
            }
            // A fractional month is 30 days; its fractional day spills into time.
            let frac_micros = scaled(q.frac_num, per.checked_mul(30 * DAY)?, q.frac_den)?;
            acc.days(frac_micros / DAY * s)?;
            acc.micros(frac_micros % DAY * s)
        }
    }
}

/// `[-+]h:mm[:ss[.frac]]`; hours are unbounded, minutes and seconds below 60.
fn clock(token: &str) -> Option<i64> {
    if token.is_empty() {
        return None;
    }
    let (neg, rest) = match token.as_bytes()[0] {
        b'-' => (true, &token[1..]),
        b'+' => (false, &token[1..]),
        _ => (false, token),
    };
    let mut parts = rest.split(':');
    let hours: i64 = digits(parts.next()?)?;
    let minutes: i64 = digits(parts.next()?)?;
    let seconds = match parts.next() {
        None => Quantity {
            neg: false,
            whole: 0,
            frac_num: 0,
            frac_den: 1,
        },
        Some(s) => match quantity(s) {
            Some(q) if !q.neg && !s.starts_with('+') => q,
            _ => return None,
        },
    };
    if parts.next().is_some() || minutes > 59 || seconds.whole > 59 {
        return None;
    }
    let micros = hours
        .checked_mul(HOUR)?
        .checked_add(minutes * MINUTE)?
        .checked_add(seconds.whole * SECOND)?
        .checked_add(scaled(seconds.frac_num, SECOND, seconds.frac_den)?)?;
    Some(if neg { -micros } else { micros })
}

fn digits(s: &str) -> Option<i64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// Split one whitespace-separated chunk into a number and a glued unit (`30days`).
// The byte ranges, not `u8::is_ascii_alphabetic`: the Lean extraction has no model of
// that method, and each unmodeled call is a counted gap (`specs/lean/gaps/`).
#[allow(clippy::manual_is_ascii_check)]
fn split_glued(chunk: &str) -> (&str, &str) {
    let at = chunk
        .bytes()
        .position(|b| matches!(b, b'a'..=b'z' | b'A'..=b'Z'))
        .unwrap_or(chunk.len());
    chunk.split_at(at)
}

/// ASCII whitespace, as PostgreSQL's interval input splits on it.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// The whitespace-separated words of `s`.
fn words(s: &str) -> Vec<&str> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        while i < b.len() && is_space(b[i]) {
            i += 1;
        }
        let start = i;
        while i < b.len() && !is_space(b[i]) {
            i += 1;
        }
        if i > start {
            out.push(s.split_at(i).0.split_at(start).1);
        }
    }
    out
}

/// Parse PostgreSQL's verbose interval input.
pub(crate) fn parse(input: &str) -> R<Interval> {
    let lower = input.trim().to_ascii_lowercase();
    let mut words: Vec<&str> = words(&lower);
    if !words.is_empty() && words[0] == "@" {
        words.remove(0);
    }
    let ago = words.last() == Some(&"ago");
    if ago {
        words.pop();
    }
    if words.is_empty() {
        return Err(bad(input));
    }
    let mut acc = Acc::default();
    let mut i = 0;
    while i < words.len() {
        let chunk = words[i];
        i += 1;
        if chunk.contains(':') {
            let micros = clock(chunk).ok_or_else(|| bad(input))?;
            acc.micros(micros).ok_or_else(overflow)?;
            continue;
        }
        let (number, glued) = split_glued(chunk);
        let q = quantity(number).ok_or_else(|| bad(input))?;
        let word = if !glued.is_empty() {
            glued
        } else if i < words.len() && unit(words[i]).is_some() {
            i += 1;
            words[i - 1]
        } else {
            "seconds"
        };
        let u = unit(word).ok_or_else(|| bad(input))?;
        apply(&mut acc, &q, u).ok_or_else(overflow)?;
    }
    acc.finish(ago).ok_or_else(overflow)
}

fn part(out: &mut String, value: i64, singular: &str, plural: &str, negative_before: &mut bool) {
    if value == 0 {
        return;
    }
    if !out.is_empty() {
        out.push(' ');
    }
    if *negative_before && value > 0 {
        out.push('+');
    }
    let name = if value == 1 { singular } else { plural };
    out.push_str(&format!("{value} {name}"));
    *negative_before |= value < 0;
}

/// PostgreSQL's output with `IntervalStyle = postgres`.
pub(crate) fn format(iv: &Interval) -> String {
    let mut out = String::new();
    let mut negative_before = false;
    let months = i64::from(iv.months);
    part(&mut out, months / 12, "year", "years", &mut negative_before);
    part(&mut out, months % 12, "mon", "mons", &mut negative_before);
    part(
        &mut out,
        i64::from(iv.days),
        "day",
        "days",
        &mut negative_before,
    );
    if iv.micros != 0 || out.is_empty() {
        if !out.is_empty() {
            out.push(' ');
        }
        if iv.micros < 0 {
            out.push('-');
        } else if negative_before {
            out.push('+');
        }
        // |micros| as u64 without `unsigned_abs`: i64::MIN has no i64 absolute value.
        let abs = if iv.micros < 0 {
            (-(iv.micros as i128)) as u64
        } else {
            iv.micros as u64
        };
        let (h, rest) = (abs / HOUR as u64, abs % HOUR as u64);
        let (m, rest) = (rest / MINUTE as u64, rest % MINUTE as u64);
        let (s, frac) = (rest / SECOND as u64, rest % SECOND as u64);
        out.push_str(&format!("{h:02}:{m:02}:{s:02}"));
        if frac != 0 {
            out.push('.');
            out.push_str(format!("{frac:06}").trim_end_matches('0'));
        }
    }
    out
}

/// `-i`, field by field.
pub(crate) fn negate(iv: &Interval) -> R<Interval> {
    Ok(Interval {
        months: i32::try_from(-(iv.months as i64)).map_err(|_| overflow())?,
        days: i32::try_from(-(iv.days as i64)).map_err(|_| overflow())?,
        micros: iv.micros.checked_neg().ok_or_else(overflow)?,
    })
}

/// `a + b`, field by field.
pub(crate) fn add(a: &Interval, b: &Interval) -> R<Interval> {
    Ok(Interval {
        months: a.months.checked_add(b.months).ok_or_else(overflow)?,
        days: a.days.checked_add(b.days).ok_or_else(overflow)?,
        micros: a.micros.checked_add(b.micros).ok_or_else(overflow)?,
    })
}

fn month_len(year: i64, month: i64) -> i64 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// `t + i` on UTC microseconds: months first (the day of month clamped to the target
/// month's length), then days, then microseconds. `t - i` is `t + (-i)`.
pub(crate) fn add_to_timestamp(t: i64, iv: &Interval) -> R<i64> {
    let out_of_range = || ExecError::eval("22008", "timestamp out of range");
    let mut t = t;
    if iv.months != 0 {
        let (day, time) = (t.div_euclid(DAY), t.rem_euclid(DAY));
        let (y, m, d) = civil_from_days(day);
        let total = y * 12 + (m - 1) + i64::from(iv.months);
        let (y, m) = (total.div_euclid(12), total.rem_euclid(12) + 1);
        let d = d.min(month_len(y, m));
        t = days_from_civil(y, m, d)
            .checked_mul(DAY)
            .and_then(|x| x.checked_add(time))
            .ok_or_else(out_of_range)?;
    }
    i64::from(iv.days)
        .checked_mul(DAY)
        .and_then(|d| t.checked_add(d))
        .and_then(|x| x.checked_add(iv.micros))
        .ok_or_else(out_of_range)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iv(months: i32, days: i32, micros: i64) -> Interval {
        Interval {
            months,
            days,
            micros,
        }
    }

    /// `Interval`'s `Eq` is by comparison key, so field-level checks compare the
    /// fields themselves.
    fn fields(i: Interval) -> (i32, i32, i64) {
        (i.months, i.days, i.micros)
    }

    #[test]
    fn fields_stay_separate_on_input() {
        assert_eq!(fields(parse("1 day 1 day").unwrap()), (0, 2, 0));
        assert_eq!(fields(parse("24 hours").unwrap()), (0, 0, 24 * HOUR));
        assert_eq!(fields(parse("1.5 days").unwrap()), (0, 1, 12 * HOUR));
        assert_eq!(fields(parse("1.5 mons").unwrap()), (1, 15, 0));
        assert_eq!(fields(parse("1.5 years").unwrap()), (18, 0, 0));
        assert_eq!(fields(parse("30days").unwrap()), (0, 30, 0));
        assert_eq!(fields(parse("@ 2 days ago").unwrap()), (0, -2, 0));
        assert_eq!(fields(parse("5").unwrap()), (0, 0, 5 * SECOND));
    }

    #[test]
    fn mixed_signs_print_with_plus() {
        assert_eq!(format(&iv(0, -1, 2 * HOUR)), "-1 days +02:00:00");
        assert_eq!(format(&iv(0, 1, -2 * HOUR)), "1 day -02:00:00");
        assert_eq!(format(&iv(-14, 0, 0)), "-1 years -2 mons");
    }

    #[test]
    fn format_parse_round_trips() {
        for i in [
            iv(14, 3, 4 * HOUR + 5 * MINUTE + 6 * SECOND),
            iv(0, -1, 2 * HOUR),
            iv(0, 0, 1_500_000),
            iv(-3, 7, -1),
        ] {
            assert_eq!(
                fields(parse(&format(&i)).unwrap()),
                fields(i),
                "{}",
                format(&i)
            );
        }
    }

    #[test]
    fn negate_then_add_is_identity_on_timestamps() {
        // Lean `add_sub_cancel`, on the day and microsecond fields.
        let t = 1_706_659_200_000_000;
        let i = iv(0, 30, 7 * HOUR + 3);
        let back = add_to_timestamp(add_to_timestamp(t, &i).unwrap(), &negate(&i).unwrap());
        assert_eq!(back.unwrap(), t);
    }

    #[test]
    fn an_out_of_range_timestamp_is_an_error() {
        assert!(add_to_timestamp(i64::MAX - 1, &iv(0, 1, 0)).is_err());
    }
}

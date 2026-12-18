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

//! Strict parsing for operator tunables read from the environment.
//!
//! Every performance tunable is an environment variable that the server's TOML
//! file can pin (see `ferrosa/src/main.rs`, `STORAGE_TUNABLE_BRIDGES`). A value
//! that is set but malformed is an error naming the variable. It is never
//! replaced by the default: a typo must not leave a node quietly running with
//! numbers the operator believes they changed.
//!
//! An unset variable, or one set to an empty string, takes the default. Clearing
//! a variable (`fly machine update --env KEY=`) is a request to unset it.
//!
//! The `parse_*` functions are pure. The `read_*` functions read the process
//! environment and are meant to be called once, at startup or behind a
//! `OnceLock`, not per request. [`or_die`] turns an `Err` into a panic that
//! carries the message, for code that has no `Result` to return.

use std::fmt::Display;
use std::str::FromStr;

/// Parse `raw` as a `T`, naming `name` in the error.
///
/// # Errors
/// `raw` is not a valid `T`.
pub fn parse_num<T>(name: &str, raw: &str) -> Result<T, String>
where
    T: FromStr,
    T::Err: Display,
{
    let trimmed = raw.trim();
    trimmed
        .parse::<T>()
        .map_err(|e| format!("{name} = {raw:?} is not a valid number: {e}"))
}

/// Parse `raw` as a `T` in `min..=max`, naming `name` in the error.
///
/// # Errors
/// `raw` is not a valid `T`, or lies outside the range.
pub fn parse_num_in<T>(name: &str, raw: &str, min: T, max: T) -> Result<T, String>
where
    T: FromStr + PartialOrd + Display + Copy,
    T::Err: Display,
{
    let parsed = parse_num::<T>(name, raw)?;
    if parsed < min || parsed > max {
        return Err(format!(
            "{name} = {raw:?} is outside the supported range {min}..={max}"
        ));
    }
    Ok(parsed)
}

/// Parse a boolean: `1/true/on/yes` or `0/false/off/no`, case-insensitive.
///
/// # Errors
/// Anything else.
pub fn parse_bool(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Ok(true),
        "0" | "false" | "off" | "no" => Ok(false),
        _ => Err(format!(
            "{name} = {raw:?} is not a boolean (expected true/false, on/off, yes/no or 1/0)"
        )),
    }
}

/// The variable's value: `None` when unset or empty.
///
/// # Errors
/// The value is not valid Unicode.
pub fn env_text(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(v) if v.trim().is_empty() => Ok(None),
        Ok(v) => Ok(Some(v)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
    }
}

/// Read `name` as a number in `min..=max`; `default` when unset or empty.
///
/// # Errors
/// The value is set but malformed or out of range.
pub fn read_num_in<T>(name: &str, default: T, min: T, max: T) -> Result<T, String>
where
    T: FromStr + PartialOrd + Display + Copy,
    T::Err: Display,
{
    resolve_num_in(name, env_text(name)?.as_deref(), default, min, max)
}

/// `raw` as a number in `min..=max`; `default` when `raw` is `None` or blank.
/// Pure form of [`read_num_in`].
///
/// # Errors
/// The value is set but malformed or out of range.
pub fn resolve_num_in<T>(
    name: &str,
    raw: Option<&str>,
    default: T,
    min: T,
    max: T,
) -> Result<T, String>
where
    T: FromStr + PartialOrd + Display + Copy,
    T::Err: Display,
{
    match raw.filter(|r| !r.trim().is_empty()) {
        None => Ok(default),
        Some(raw) => parse_num_in(name, raw, min, max),
    }
}

/// `raw` as a boolean; `default` when `raw` is `None` or blank.
///
/// # Errors
/// The value is set but is not a boolean.
pub fn resolve_bool(name: &str, raw: Option<&str>, default: bool) -> Result<bool, String> {
    match raw.filter(|r| !r.trim().is_empty()) {
        None => Ok(default),
        Some(raw) => parse_bool(name, raw),
    }
}

/// Read `name` as a boolean; `default` when unset or empty.
///
/// # Errors
/// The value is set but is not a boolean.
pub fn read_bool(name: &str, default: bool) -> Result<bool, String> {
    resolve_bool(name, env_text(name)?.as_deref(), default)
}

/// Unwrap a tunable read, panicking with the message when it is malformed.
///
/// Startup validation (`validate_env` in each crate) reports the same error as
/// a clean `Err` before any request runs; this is the backstop for a process
/// that did not validate (a test, a bench).
#[track_caller]
pub fn or_die<T>(result: Result<T, String>) -> T {
    match result {
        Ok(v) => v,
        Err(message) => panic!("invalid tunable: {message}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_parse_with_surrounding_space() {
        assert_eq!(parse_num::<u64>("X", " 42 "), Ok(42));
        assert_eq!(parse_num::<f64>("X", "0.5"), Ok(0.5));
    }

    #[test]
    fn a_malformed_number_names_the_variable() {
        for bad in ["lots", "-1", "1.5", "", "18446744073709551616"] {
            let err = parse_num::<u64>("FERROSA_X", bad).unwrap_err();
            assert!(err.contains("FERROSA_X"), "{bad:?}: {err}");
        }
    }

    #[test]
    fn range_is_inclusive_and_enforced() {
        assert_eq!(parse_num_in::<u32>("X", "1", 1, 8), Ok(1));
        assert_eq!(parse_num_in::<u32>("X", "8", 1, 8), Ok(8));
        for bad in ["0", "9"] {
            let err = parse_num_in::<u32>("FERROSA_X", bad, 1, 8).unwrap_err();
            assert!(err.contains("FERROSA_X") && err.contains("1..=8"), "{err}");
        }
    }

    #[test]
    fn booleans_accept_both_spellings_and_refuse_the_rest() {
        for on in ["1", "true", "TRUE", "on", "Yes"] {
            assert_eq!(parse_bool("X", on), Ok(true), "{on}");
        }
        for off in ["0", "false", "OFF", "no"] {
            assert_eq!(parse_bool("X", off), Ok(false), "{off}");
        }
        for bad in ["tru", "2", "enabled", ""] {
            let err = parse_bool("FERROSA_X", bad).unwrap_err();
            assert!(err.contains("FERROSA_X"), "{bad:?}: {err}");
        }
    }

    #[test]
    #[should_panic(expected = "FERROSA_X")]
    fn or_die_panics_with_the_message() {
        let _: u32 = or_die(parse_num("FERROSA_X", "nope"));
    }
}

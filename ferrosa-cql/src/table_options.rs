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

//! Validated `ALTER TABLE ... WITH <option> = <value>` patches.
//!
//! `ALTER TABLE ... WITH` changes only the options it names; every other option
//! keeps its current value. A patch is parsed and validated in full before
//! anything is applied, so an unknown option or a bad value refuses the whole
//! statement and changes nothing.
//!
//! The accepted options are the ones `CREATE TABLE` already stores:
//! `compaction`, `compression`, `comment`, `default_time_to_live`,
//! `gc_grace_seconds` and `bloom_filter_fp_chance`, and `sstable_format`
//! (`'bti'` or `'fnf'`, ADR-022), which is stored as a table extension. Like
//! Cassandra, a map option (`compaction`, `compression`) replaces the whole map.

use std::collections::{HashMap, HashSet};

use crate::error::CqlError;
use ferrosa_schema::TableParams;

/// Cassandra's ceiling for `default_time_to_live` (20 years, in seconds).
const MAX_DEFAULT_TIME_TO_LIVE: i32 = 630_720_000;

/// One validated option assignment.
#[derive(Debug, Clone)]
enum TableOption {
    Compaction(HashMap<String, String>),
    Compression(HashMap<String, String>),
    Comment(String),
    DefaultTimeToLive(i32),
    GcGraceSeconds(i32),
    BloomFilterFpChance(f64),
    SstableFormat(ferrosa_sstable::fnf::SstableFormat),
}

/// A validated set of table option assignments from `ALTER TABLE ... WITH`.
#[derive(Debug, Clone, Default)]
pub struct TableOptionPatch {
    options: Vec<TableOption>,
}

impl TableOptionPatch {
    /// Parse and validate every `(name, value)` pair the parser collected.
    ///
    /// Returns `CqlError::Invalid` naming the option for an unknown option, a
    /// value that does not parse or is out of range, or an option given twice.
    pub fn parse(options: &[(String, String)]) -> Result<Self, CqlError> {
        let mut seen = HashSet::new();
        let mut parsed = Vec::with_capacity(options.len());
        for (name, value) in options {
            let name = name.to_lowercase();
            if !seen.insert(name.clone()) {
                return Err(CqlError::Invalid(format!(
                    "table option '{name}' is given more than once"
                )));
            }
            parsed.push(parse_option(&name, value)?);
        }
        Ok(Self { options: parsed })
    }

    /// True when the statement named no options.
    pub fn is_empty(&self) -> bool {
        self.options.is_empty()
    }

    /// Return `current` with this patch's options applied over it.
    pub fn apply_to(&self, current: &TableParams) -> TableParams {
        let mut params = current.clone();
        for option in &self.options {
            match option {
                TableOption::Compaction(map) => params.compaction = map.clone(),
                TableOption::Compression(map) => params.compression = map.clone(),
                TableOption::Comment(text) => params.comment = text.clone(),
                TableOption::DefaultTimeToLive(ttl) => params.default_time_to_live = *ttl,
                TableOption::GcGraceSeconds(gc) => params.gc_grace_seconds = *gc,
                TableOption::BloomFilterFpChance(fp) => params.bloom_filter_fp_chance = *fp,
                // Stored as a table extension, not a param: see `sstable_format`.
                TableOption::SstableFormat(_) => {}
            }
        }
        params
    }

    /// The data file format the statement selects, if it names one. The
    /// caller stores it under the `sstable_format` table extension.
    pub fn sstable_format(&self) -> Option<ferrosa_sstable::fnf::SstableFormat> {
        self.options.iter().find_map(|option| match option {
            TableOption::SstableFormat(format) => Some(*format),
            _ => None,
        })
    }
}

/// The `sstable_format` a `CREATE TABLE ... WITH` names, validated. `CREATE
/// TABLE` ignores options it does not know, so this one is checked on its
/// own: a misspelt format must refuse the statement, not create a BTI table.
pub fn sstable_format_option(
    options: &[(String, String)],
) -> Result<Option<ferrosa_sstable::fnf::SstableFormat>, CqlError> {
    let mut found = None;
    for (name, value) in options {
        if !name.eq_ignore_ascii_case(ferrosa_common::schema::SSTABLE_FORMAT_EXTENSION) {
            continue;
        }
        if found.is_some() {
            return Err(CqlError::Invalid(format!(
                "table option '{}' is given more than once",
                ferrosa_common::schema::SSTABLE_FORMAT_EXTENSION
            )));
        }
        found = Some(parse_sstable_format(value)?);
    }
    Ok(found)
}

fn parse_sstable_format(value: &str) -> Result<ferrosa_sstable::fnf::SstableFormat, CqlError> {
    let name = value.trim().trim_matches('\'');
    ferrosa_sstable::fnf::SstableFormat::parse(name).ok_or_else(|| {
        invalid(
            ferrosa_common::schema::SSTABLE_FORMAT_EXTENSION,
            value,
            "expected 'bti' or 'fnf'",
        )
    })
}

fn parse_option(name: &str, value: &str) -> Result<TableOption, CqlError> {
    match name {
        "compaction" => {
            let map = parse_map(name, value)?;
            if !map.contains_key("class") {
                return Err(invalid(name, value, "a compaction map needs a 'class'"));
            }
            Ok(TableOption::Compaction(map))
        }
        "compression" => parse_map(name, value).map(TableOption::Compression),
        "comment" => Ok(TableOption::Comment(value.to_string())),
        "default_time_to_live" => {
            let ttl = parse_non_negative_int(name, value)?;
            if ttl > MAX_DEFAULT_TIME_TO_LIVE {
                return Err(invalid(
                    name,
                    value,
                    &format!("the maximum is {MAX_DEFAULT_TIME_TO_LIVE} seconds"),
                ));
            }
            Ok(TableOption::DefaultTimeToLive(ttl))
        }
        "gc_grace_seconds" => parse_non_negative_int(name, value).map(TableOption::GcGraceSeconds),
        "bloom_filter_fp_chance" => {
            let fp: f64 = value
                .parse()
                .map_err(|_| invalid(name, value, "expected a number"))?;
            if !(fp > 0.0 && fp <= 1.0) {
                return Err(invalid(name, value, "must be greater than 0 and at most 1"));
            }
            Ok(TableOption::BloomFilterFpChance(fp))
        }
        "sstable_format" => parse_sstable_format(value).map(TableOption::SstableFormat),
        _ => Err(CqlError::Invalid(format!(
            "unknown or unsupported table option '{name}' in ALTER TABLE ... WITH; \
             supported: compaction, compression, comment, default_time_to_live, \
             gc_grace_seconds, bloom_filter_fp_chance, sstable_format"
        ))),
    }
}

fn invalid(name: &str, value: &str, why: &str) -> CqlError {
    CqlError::Invalid(format!(
        "invalid value '{value}' for table option '{name}': {why}"
    ))
}

fn parse_non_negative_int(name: &str, value: &str) -> Result<i32, CqlError> {
    let n: i32 = value
        .parse()
        .map_err(|_| invalid(name, value, "expected a whole number of seconds"))?;
    if n < 0 {
        return Err(invalid(name, value, "must not be negative"));
    }
    Ok(n)
}

/// Parse the parser's stringified map literal (`{'k': 'v', ...}`), refusing
/// anything that is not one.
fn parse_map(name: &str, value: &str) -> Result<HashMap<String, String>, CqlError> {
    let trimmed = value.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .ok_or_else(|| invalid(name, value, "expected a map literal {'key': 'value', ...}"))?;
    let mut map = HashMap::new();
    if inner.trim().is_empty() {
        return Ok(map);
    }
    for pair in inner.split(',') {
        let (k, v) = pair
            .split_once(':')
            .ok_or_else(|| invalid(name, value, "expected 'key': 'value' entries"))?;
        let k = k.trim().trim_matches('\'').trim_matches('"');
        let v = v.trim().trim_matches('\'').trim_matches('"');
        if k.is_empty() {
            return Err(invalid(name, value, "map keys must not be empty"));
        }
        map.insert(k.to_string(), v.to_string());
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn a_patch_changes_only_the_options_it_names() {
        let current = TableParams {
            comment: "keep".into(),
            default_time_to_live: 77,
            ..TableParams::default()
        };
        let patch = TableOptionPatch::parse(&opts(&[("GC_GRACE_SECONDS", "4500")])).unwrap();
        let merged = patch.apply_to(&current);
        assert_eq!(merged.gc_grace_seconds, 4500);
        assert_eq!(merged.comment, "keep");
        assert_eq!(merged.default_time_to_live, 77);
    }

    #[test]
    fn an_empty_patch_is_empty() {
        assert!(TableOptionPatch::parse(&[]).unwrap().is_empty());
    }

    #[test]
    fn sstable_format_names_bti_or_fnf_and_changes_no_param() {
        use ferrosa_sstable::fnf::SstableFormat::{Bti, Fnf};
        let current = TableParams::default();
        let patch = TableOptionPatch::parse(&opts(&[("SSTABLE_FORMAT", "fnf")])).unwrap();
        assert!(!patch.is_empty());
        assert_eq!(patch.sstable_format(), Some(Fnf));
        assert_eq!(
            serde_json::to_value(patch.apply_to(&current)).unwrap(),
            serde_json::to_value(&current).unwrap(),
            "the format is a table extension, not a param"
        );
        let both = TableOptionPatch::parse(&opts(&[
            ("gc_grace_seconds", "10"),
            ("sstable_format", "BTI"),
        ]))
        .unwrap();
        assert_eq!(both.sstable_format(), Some(Bti));
        assert_eq!(both.apply_to(&current).gc_grace_seconds, 10);
        assert_eq!(
            TableOptionPatch::parse(&opts(&[("gc_grace_seconds", "10")]))
                .unwrap()
                .sstable_format(),
            None
        );
    }

    #[test]
    fn an_unknown_sstable_format_is_refused_in_alter_and_in_create() {
        for bad in ["big", "", "fnf2", "{'class': 'fnf'}"] {
            let err = TableOptionPatch::parse(&opts(&[("sstable_format", bad)])).unwrap_err();
            assert!(
                matches!(err.kind(), crate::error::CqlErrorKind::Invalid(msg) if msg.contains("sstable_format")),
                "{bad}: {err:?}"
            );
            let err = sstable_format_option(&opts(&[("sstable_format", bad)])).unwrap_err();
            assert!(
                matches!(err.kind(), crate::error::CqlErrorKind::Invalid(msg) if msg.contains("sstable_format")),
                "{bad}: {err:?}"
            );
        }
        assert_eq!(
            sstable_format_option(&opts(&[("comment", "x")])).unwrap(),
            None
        );
        assert_eq!(
            sstable_format_option(&opts(&[("comment", "x"), ("Sstable_Format", "fnf")])).unwrap(),
            Some(ferrosa_sstable::fnf::SstableFormat::Fnf)
        );
        assert!(sstable_format_option(&opts(&[
            ("sstable_format", "fnf"),
            ("sstable_format", "bti")
        ]))
        .is_err());
    }

    #[test]
    fn a_malformed_map_entry_is_refused() {
        let err = TableOptionPatch::parse(&opts(&[("compression", "{'class'}")])).unwrap_err();
        assert!(
            matches!(err.kind(), crate::error::CqlErrorKind::Invalid(msg) if msg.contains("compression"))
        );
    }
}

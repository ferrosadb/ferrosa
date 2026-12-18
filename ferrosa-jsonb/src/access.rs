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

//! The SQL access operators' reads over a whole cell: `j -> 'k'`, `j -> n`, `j ->> …`,
//! `j ? 'k'` and `jsonb_typeof(j)` (`specs/lean4/Ferrosa/Sql/JsonbAccess.lean`).
//!
//! Each entry point takes and returns whole cells, so a caller outside this crate needs
//! none of the borrowed reader types. Loops carry their failure in a variable instead
//! of returning from inside the loop, which keeps every function inside the subset the
//! Lean extraction translates.

// jsonb path access for jsonb columns only; tracked on t_89e82938.
#![allow(clippy::result_large_err)]

use crate::copy::copy_value;
use crate::error::JsonbError;
use crate::limits::Limits;
use crate::print::{print_to_string, PrintError, TextStyle};
use crate::reader::{ValueKind, ValueRef};
use crate::value::JsonbValue;

/// PostgreSQL's element index: 0-based, negative counts from the end
/// (`JsonbAccess.resolveIndex`). Out of range either way is `None`.
pub fn resolve_index(len: usize, i: i64) -> Option<usize> {
    let len = len as u64;
    if i >= 0 {
        let n = i as u64;
        if n < len {
            Some(n as usize)
        } else {
            None
        }
    } else {
        // `-i` in i128, so `i64::MIN` has a magnitude too.
        let back = (-(i as i128)) as u64;
        if back <= len {
            Some((len - back) as usize)
        } else {
            None
        }
    }
}

/// `doc -> key`: the member as a cell of its own; `None` when `doc` is not an object
/// or has no such key.
pub fn member(
    doc: &JsonbValue,
    key: &str,
    limits: Limits,
) -> Result<Option<JsonbValue>, JsonbError> {
    let view = doc.view()?;
    let root = view.root();
    if root.kind()? != ValueKind::Object {
        return Ok(None);
    }
    match root.as_object()?.get(key)? {
        Some(v) => Ok(Some(copy_value(v, limits)?)),
        None => Ok(None),
    }
}

/// `doc -> index`: the element as a cell of its own; `None` when `doc` is not an array
/// or the index is out of range.
pub fn element(
    doc: &JsonbValue,
    index: i64,
    limits: Limits,
) -> Result<Option<JsonbValue>, JsonbError> {
    let view = doc.view()?;
    let root = view.root();
    if root.kind()? != ValueKind::Array {
        return Ok(None);
    }
    let arr = root.as_array()?;
    let Some(n) = resolve_index(arr.len(), index) else {
        return Ok(None);
    };
    match arr.get(n)? {
        Some(v) => Ok(Some(copy_value(v, limits)?)),
        None => Ok(None),
    }
}

/// `->>` of a found cell: a string unquoted, JSON null as `None`, anything else as its
/// PostgreSQL JSON text.
pub fn text(doc: &JsonbValue) -> Result<Option<String>, PrintError> {
    let view = doc.view()?;
    let root = view.root();
    match root.kind()? {
        ValueKind::Null => Ok(None),
        ValueKind::String => Ok(Some(String::from(root.as_str()?))),
        _ => Ok(Some(print_to_string(root, TextStyle::PgText, usize::MAX)?)),
    }
}

/// `doc ? key`: an object's top-level key, an array's string element, or the string
/// itself.
pub fn has_key(doc: &JsonbValue, key: &str) -> Result<bool, JsonbError> {
    let view = doc.view()?;
    let root = view.root();
    match root.kind()? {
        ValueKind::Object => Ok(root.as_object()?.get(key)?.is_some()),
        ValueKind::Array => array_has_string(root, key),
        ValueKind::String => Ok(root.as_str()? == key),
        ValueKind::Null | ValueKind::Bool | ValueKind::Number => Ok(false),
    }
}

/// Whether the array `root` holds the string `key`, scanning by index.
fn array_has_string(root: ValueRef<'_>, key: &str) -> Result<bool, JsonbError> {
    let arr = root.as_array()?;
    let mut found = false;
    let mut fault: Option<JsonbError> = None;
    let mut n = 0;
    while !found && fault.is_none() && n < arr.len() {
        let step = match arr.get(n) {
            Ok(item) => is_string(item, key),
            Err(e) => Err(e),
        };
        match step {
            Ok(hit) => found = hit,
            Err(e) => fault = Some(e),
        }
        n += 1;
    }
    match fault {
        Some(e) => Err(e),
        None => Ok(found),
    }
}

/// Whether `item` is present and is the string `key`.
fn is_string(item: Option<ValueRef<'_>>, key: &str) -> Result<bool, JsonbError> {
    let Some(v) = item else {
        return Ok(false);
    };
    if v.kind()? != ValueKind::String {
        return Ok(false);
    }
    Ok(v.as_str()? == key)
}

/// `jsonb_typeof(doc)` (`JsonbAccess.typeOf`).
pub fn type_name(doc: &JsonbValue) -> Result<&'static str, JsonbError> {
    let view = doc.view()?;
    Ok(match view.root().kind()? {
        ValueKind::Null => "null",
        ValueKind::Bool => "boolean",
        ValueKind::Number => "number",
        ValueKind::String => "string",
        ValueKind::Array => "array",
        ValueKind::Object => "object",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::LimitsConfig;
    use crate::parse::parse_text;
    use crate::HARD_MAX_ENCODED_BYTES;

    fn limits() -> Limits {
        Limits::from_config(&LimitsConfig::default(), HARD_MAX_ENCODED_BYTES as u64).unwrap()
    }

    fn cell(text: &str) -> JsonbValue {
        JsonbValue::from_encoded(parse_text(text.as_bytes(), &limits()).unwrap()).unwrap()
    }

    #[test]
    fn index_resolution_counts_negative_from_the_end() {
        assert_eq!(resolve_index(3, 0), Some(0));
        assert_eq!(resolve_index(3, 2), Some(2));
        assert_eq!(resolve_index(3, 3), None);
        assert_eq!(resolve_index(3, -1), Some(2));
        assert_eq!(resolve_index(3, -3), Some(0));
        assert_eq!(resolve_index(3, -4), None);
        assert_eq!(resolve_index(3, i64::MIN), None);
        assert_eq!(resolve_index(0, 0), None);
    }

    #[test]
    fn member_and_element_copy_out_or_miss() {
        let doc = cell(r#"{"a":[1,{"b":null}],"s":"x"}"#);
        let a = member(&doc, "a", limits()).unwrap().unwrap();
        assert_eq!(a.as_bytes(), cell(r#"[1,{"b":null}]"#).as_bytes());
        assert!(member(&doc, "zz", limits()).unwrap().is_none());
        assert!(
            element(&doc, 0, limits()).unwrap().is_none(),
            "an object has no elements"
        );
        let last = element(&a, -1, limits()).unwrap().unwrap();
        assert_eq!(last.as_bytes(), cell(r#"{"b":null}"#).as_bytes());
        assert!(element(&a, 2, limits()).unwrap().is_none());
        assert!(
            member(&a, "a", limits()).unwrap().is_none(),
            "an array has no members"
        );
    }

    #[test]
    fn text_unquotes_strings_and_nulls_json_null() {
        assert_eq!(text(&cell(r#""x\"y""#)).unwrap(), Some("x\"y".to_string()));
        assert_eq!(text(&cell("null")).unwrap(), None);
        assert_eq!(text(&cell("1.50")).unwrap(), Some("1.50".to_string()));
        assert_eq!(
            text(&cell(r#"{"k":1}"#)).unwrap(),
            Some(r#"{"k": 1}"#.to_string())
        );
    }

    #[test]
    fn has_key_covers_objects_arrays_and_strings() {
        assert!(has_key(&cell(r#"{"a":1}"#), "a").unwrap());
        assert!(!has_key(&cell(r#"{"a":1}"#), "b").unwrap());
        assert!(has_key(&cell(r#"[1,"a"]"#), "a").unwrap());
        assert!(
            !has_key(&cell(r#"[1,["a"]]"#), "a").unwrap(),
            "only top-level strings"
        );
        assert!(has_key(&cell(r#""a""#), "a").unwrap());
        assert!(!has_key(&cell("null"), "a").unwrap());
    }

    #[test]
    fn type_name_names_every_kind() {
        for (doc, want) in [
            ("null", "null"),
            ("true", "boolean"),
            ("1", "number"),
            (r#""s""#, "string"),
            ("[]", "array"),
            ("{}", "object"),
        ] {
            assert_eq!(type_name(&cell(doc)).unwrap(), want, "{doc}");
        }
    }
}

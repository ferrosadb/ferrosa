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

//! Cassandra JSON statements use ordinary typed mutations and result paging.
use crate::ast::{InsertStatement, JsonDefault, Term};
use crate::bridge::cql_value_to_json;
use crate::error::CqlError;
use crate::router::SelectRawResult;
use crate::types::{CqlType, CqlValue};
use ferrosa_schema::{ColumnKind, TableMetadata};
use serde_json::Value;
use std::borrow::Cow;

pub(crate) fn columns(input: &str) -> Result<(Vec<String>, Vec<Term>), CqlError> {
    let object = serde_json::from_str::<serde_json::Map<String, Value>>(input)
        .map_err(|e| CqlError::Invalid(format!("invalid INSERT JSON object: {e}")))?;
    let mut columns = Vec::with_capacity(object.len());
    let mut values = Vec::with_capacity(object.len());
    for (key, value) in object {
        let name = key
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .map_or_else(|| key.to_lowercase(), |s| s.replace("\"\"", "\""));
        if columns.contains(&name) {
            return Err(CqlError::Invalid(format!("duplicate JSON column {name}")));
        }
        columns.push(name);
        values.push(term(value));
    }
    Ok((columns, values))
}

fn term(value: Value) -> Term {
    match value {
        Value::Null => Term::Null,
        Value::Bool(b) => Term::BoolLiteral(b),
        Value::String(s) => Term::StringLiteral(s),
        Value::Number(n) => match n.as_i64() {
            Some(i) => Term::IntegerLiteral(i),
            None if n.is_u64() => Term::LargeInteger(n.to_string()),
            None => Term::FloatLiteral(n.as_f64().expect("finite JSON number")),
        },
        Value::Array(items) => Term::ListLiteral(items.into_iter().map(term).collect()),
        Value::Object(map) => Term::MapLiteral(
            map.into_iter()
                .map(|(k, v)| (Term::StringLiteral(k), term(v)))
                .collect(),
        ),
    }
}

/// Omission depends on the live schema. Never synthesize a null for a missing key.
pub(crate) fn expand<'a>(
    s: &'a InsertStatement,
    table: &TableMetadata,
) -> Result<Cow<'a, InsertStatement>, CqlError> {
    let mut result = Cow::Borrowed(s);
    let Some(default) = s.json_default else {
        return Ok(result);
    };
    for (name, meta) in &table.columns {
        let index = s.columns.iter().position(|col| col == name);
        if matches!(meta.kind, ColumnKind::PartitionKey | ColumnKind::Clustering) {
            if index.is_none_or(|i| matches!(s.values[i], Term::Null)) {
                return Err(CqlError::Invalid(format!(
                    "missing or null primary key column {name}"
                )));
            }
        } else if index.is_none() && default == JsonDefault::Null {
            let out = result.to_mut();
            out.columns.push(name.clone());
            out.values.push(Term::Null);
        }
    }
    Ok(result)
}

/// Serialize in projection order. A JSON object map would reorder the labels.
pub(crate) fn project(mut result: SelectRawResult) -> SelectRawResult {
    let names: Vec<_> = result
        .column_names
        .iter()
        .map(|name| {
            let key = if name.chars().any(char::is_uppercase) {
                format!("\"{name}\"")
            } else {
                name.clone()
            };
            Value::String(key).to_string()
        })
        .collect();
    for row in &mut result.rows {
        let mut json = String::from("{");
        for (i, (key, cell)) in names.iter().zip(row.iter()).enumerate() {
            if i != 0 {
                json.push_str(", ");
            }
            json.push_str(key);
            json.push_str(": ");
            json.push_str(&cql_value_to_json(cell.as_ref().unwrap_or(&CqlValue::Null)));
        }
        json.push('}');
        *row = vec![Some(CqlValue::Text(json.into()))];
    }
    result.column_names = vec!["[json]".into()];
    result.column_types = vec![CqlType::Varchar];
    result
}

#[cfg(test)]
mod tests {
    use crate::ast::Statement;
    use crate::parser::parse;

    #[test]
    fn json_dml_preserves_json_identifier() {
        for cql in [
            "SELECT json FROM ks.t",
            "SELECT JSON, k FROM ks.t",
            r#"SELECT "json" FROM ks.t"#,
        ] {
            let Statement::Select(s) = parse(cql).unwrap() else {
                panic!("expected SELECT")
            };
            assert!(!s.json);
        }
        assert!(parse("INSERT INTO ks.t JSON '[]'").is_err());
        assert!(parse("INSERT INTO ks.t JSON '{}' DEFAULT OTHER").is_err());
    }
}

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

//! Standalone scalar clustering slices. Never widen a partially parsed
//! restriction into a row or partition tombstone.
use super::*;

fn invalid(reason: &str) -> CqlError {
    CqlError::Invalid(format!("range DELETE: {reason}"))
}

pub(super) fn is_slice(s: &DeleteStatement) -> bool {
    s.where_clauses.iter().any(|w| {
        matches!(
            w.op,
            ComparisonOp::Gt | ComparisonOp::Ge | ComparisonOp::Lt | ComparisonOp::Le
        )
    })
}

pub(super) fn build(
    s: &DeleteStatement,
    table: &TableMetadata,
    ks: &str,
    schema: &Schema,
    timestamp: i64,
) -> Result<ferrosa_sstable::types::Row, CqlError> {
    if !s.columns.is_empty() || s.if_exists || !s.if_conditions.is_empty() {
        return Err(invalid(
            "column targets and conditional ranges are unsupported",
        ));
    }
    let mut prefix = Vec::new();
    let mut lower = None;
    let mut upper = None;
    let mut consumed = 0;
    for name in &table.partition_key {
        let mut clauses = s.where_clauses.iter().filter(|c| &c.column == name);
        if !clauses.next().is_some_and(|c| {
            c.op == ComparisonOp::Eq && !c.token_fn && !matches!(c.value, Term::Null)
        }) || clauses.next().is_some()
        {
            return Err(invalid("each partition column requires a single equality"));
        }
        consumed += 1;
    }
    for (name, _) in &table.clustering_key {
        let mut equal = None;
        let ty = resolve_col_type(&table.columns[name].column_type, ks, schema)?;
        if !matches!(
            ty,
            CqlType::Int
                | CqlType::Bigint
                | CqlType::Smallint
                | CqlType::Tinyint
                | CqlType::Timestamp
                | CqlType::Ascii
                | CqlType::Varchar
                | CqlType::Date
                | CqlType::Time
        ) {
            return Err(invalid("unsupported clustering component type"));
        }
        for c in s.where_clauses.iter().filter(|c| &c.column == name) {
            if c.token_fn || c.tuple_column_names().is_some() {
                return Err(invalid("expected scalar bounds"));
            }
            let value = bridge::term_to_cql_value(&c.value, &ty)?;
            if matches!(value, CqlValue::Null) {
                return Err(invalid("null bound"));
            }
            let b = encode_value(&value);
            if b.len() > u16::MAX as usize {
                return Err(invalid("component too large"));
            }
            match c.op {
                ComparisonOp::Eq if equal.is_none() => equal = Some(b),
                ComparisonOp::Gt | ComparisonOp::Ge if lower.is_none() => {
                    lower = Some((b, c.op == ComparisonOp::Ge))
                }
                ComparisonOp::Lt | ComparisonOp::Le if upper.is_none() => {
                    upper = Some((b, c.op == ComparisonOp::Le))
                }
                _ => return Err(invalid("duplicate or unsupported clustering restriction")),
            }
            consumed += 1;
        }
        if let Some(b) = equal {
            if lower.is_some() || upper.is_some() {
                return Err(invalid("equality and inequality on the same column"));
            }
            prefix.push(b);
        } else {
            break;
        }
    }
    if consumed != s.where_clauses.len() || (lower.is_none() && upper.is_none()) {
        return Err(invalid(
            "expected a clustering equality prefix followed by one bounded column",
        ));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| invalid("invalid clock"))?;
    let local = u32::try_from(now.as_secs()).map_err(|_| invalid("invalid clock"))?;
    let row = ferrosa_storage::range_tombstone::mutation(prefix, lower, upper, timestamp, local);
    if row.clustering.len() > u16::MAX as usize {
        return Err(invalid("encoded range exceeds storage limit"));
    }
    Ok(row)
}

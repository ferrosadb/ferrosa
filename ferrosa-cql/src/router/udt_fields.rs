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

//! Non-frozen UDT mutations use the storage engine's existing complex cells.
//! A field's path is its schema ordinal, independent of its spelling.
use super::*;

pub(super) fn layouts<'a>(
    columns: impl Iterator<Item = &'a ColumnMetadata>,
    ks: &str,
    schema: &Schema,
) -> HashMap<String, String> {
    let mut layouts = HashMap::new();
    for c in columns {
        if !matches!(c.kind, ColumnKind::Regular | ColumnKind::Static)
            || c.column_type.contains('<')
        {
            continue;
        }
        if let Ok(CqlType::Udt {
            keyspace,
            name,
            fields,
        }) = resolve_col_type(&c.column_type, ks, schema)
        {
            let mut ty = format!(
                "org.apache.cassandra.db.marshal.UserType({keyspace},{}",
                hex_name(&name)
            );
            for (field, kind) in fields {
                ty.push(',');
                ty.push_str(&hex_name(&field));
                ty.push(':');
                ty.push_str(&ferrosa_schema::cql_to_marshal_type(
                    &bridge::udt_field_type_name(&kind, &keyspace),
                ));
            }
            ty.push(')');
            let key = format!("{}{}", ferrosa_schema::convert::UDT_LAYOUT_PREFIX, c.name);
            layouts.insert(key, format!("{}:{ty}", c.column_type));
        }
    }
    layouts
}

fn hex_name(name: &str) -> String {
    use std::fmt::Write;
    name.bytes().fold(String::new(), |mut out, b| {
        write!(out, "{b:02x}").expect("String");
        out
    })
}

fn path(pos: usize) -> Result<Vec<u8>, CqlError> {
    Ok(u16::try_from(pos)
        .map_err(|_| CqlError::Invalid("too many UDT fields".into()))?
        .to_be_bytes()
        .to_vec())
}

pub(super) fn whole(
    values: &[(String, Option<CqlValue>)],
    ts: i64,
    ttl: Option<i32>,
) -> Result<Vec<ferrosa_common::CellValue>, CqlError> {
    let mut cells = Vec::with_capacity(values.len() + 1);
    cells.push(ferrosa_common::CellValue::tombstone(
        ts.saturating_sub(1),
        i32::MAX,
    ));
    for (pos, (_, value)) in values.iter().enumerate() {
        if let Some(value) = value {
            cells.push(complex_value_cell(value, ts, ttl)?.with_path(path(pos)?));
        }
    }
    Ok(cells)
}

pub(super) fn field(
    table: &TableMetadata,
    schema: &Schema,
    column: &str,
    field: &str,
    term: &Term,
    ts: i64,
    ttl: Option<i32>,
) -> Result<(u16, ferrosa_common::CellValue), CqlError> {
    let invalid =
        || CqlError::Invalid(format!("expected a non-frozen UDT field: {column}.{field}"));
    let meta = table.columns.get(column).ok_or_else(invalid)?;
    if ferrosa_schema::convert::udt_layout(table, meta).is_none() || meta.column_type.contains('<')
    {
        return Err(invalid());
    }
    let CqlType::Udt { fields, .. } = resolve_col_type(&meta.column_type, &table.keyspace, schema)?
    else {
        return Err(invalid());
    };
    let (pos, (_, kind)) = fields
        .iter()
        .enumerate()
        .find(|(_, (name, _))| name == field)
        .ok_or_else(invalid)?;
    let value = bridge::term_to_cql_value(term, kind)?;
    Ok((
        table.storage_column_index(column).ok_or_else(invalid)?,
        complex_value_cell(&value, ts, ttl)?.with_path(path(pos)?),
    ))
}

/// Whole-column and per-field assignments cannot overlap. Different fields
/// may be written in the same UPDATE, in any order.
pub(super) fn validate_targets(assignments: &[Assignment]) -> Result<(), CqlError> {
    if !assignments
        .iter()
        .any(|a| matches!(a, Assignment::Field { .. }))
    {
        return Ok(());
    }
    let mut fields = HashSet::new();
    let mut columns = HashSet::new();
    for a in assignments {
        if let Assignment::Field { column, field, .. } = a {
            if !fields.insert((column, field)) {
                return Err(CqlError::Invalid(format!(
                    "repeated field {column}.{field}"
                )));
            }
            columns.insert(column);
        }
    }
    for a in assignments {
        let column = match a {
            Assignment::Field { .. } => continue,
            Assignment::Simple { column, .. }
            | Assignment::Prepend { column, .. }
            | Assignment::Element { column, .. }
            | Assignment::Add { column, .. }
            | Assignment::Sub { column, .. } => column,
        };
        if columns.contains(column) {
            return Err(CqlError::Invalid(format!(
                "conflicting assignments to {column}"
            )));
        }
    }
    Ok(())
}

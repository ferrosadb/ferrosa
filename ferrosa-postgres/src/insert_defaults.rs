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

//! Module: `INSERT` fills the columns it omits (lane W2).
//!
//! An omitted column takes, in order:
//!
//! 1. a durable standalone SERIAL/BIGSERIAL reservation or a legacy/cluster D15 id;
//! 2. its recorded `DEFAULT` ([`crate::pg_default::column_default`]), compiled
//!    once per statement by `ferrosa_sql::compile_default` and evaluated per row
//!    at the statement's time;
//! 3. otherwise NULL, which the NOT NULL check then judges.
//!
//! A column the statement names keeps its value, NULL included: an explicit NULL
//! is a value, not a request for the default (`Dml.lean`, `explicit_value_wins`,
//! `omitted_column_takes_default`, `omitted_without_default_is_null`). The filled
//! values reach the constraint check, the storage row and `RETURNING`, like the
//! supplied ones.
//!
//! Last revised: 2026-11-08

use std::collections::HashMap;

use ferrosa_common::CqlValue;
use ferrosa_schema::{ColumnKind, Schema, TableMetadata};
use ferrosa_sql::{DefaultExpr, Value as SqlValue};

use crate::messages::BackendMessage;
use crate::query::{column_value_to_cql, error_response};

/// How one omitted column is filled.
enum Fill {
    Serial,
    Reserved(std::ops::RangeInclusive<i64>),
    Default(DefaultExpr),
}

/// The fills of one `INSERT` statement, compiled once.
pub(crate) struct InsertDefaults {
    fills: Vec<(String, Fill)>,
}

/// What a fill writes into, for one row.
pub(crate) struct RowFill<'a> {
    pub(crate) col_values: &'a mut HashMap<String, CqlValue>,
    pub(crate) sql_values: &'a mut HashMap<String, SqlValue>,
    pub(crate) regular_cells: &'a mut Vec<(u16, CqlValue)>,
}

/// The table and session a fill resolves types and time against.
pub(crate) struct FillCtx<'a> {
    pub(crate) meta: &'a TableMetadata,
    pub(crate) schema: &'a Schema,
    pub(crate) ks: &'a str,
    pub(crate) timestamp_micros: i64,
    pub(crate) jsonb_limits: &'a ferrosa_jsonb::Limits,
}

/// Allocate the name only on first use. Every subsequent row replaces the value.
pub(crate) fn set_slot<V>(slots: &mut HashMap<String, V>, name: &str, value: V) {
    if let Some(slot) = slots.get_mut(name) {
        *slot = value;
    } else {
        slots.insert(name.to_owned(), value);
    }
}

impl InsertDefaults {
    /// Compile the fill of every column of `meta` that `supplied` omits.
    ///
    /// # Errors
    ///
    /// A recorded DEFAULT that does not compile: never skipped.
    pub(crate) async fn compile(
        engine: &ferrosa_storage::StorageEngine,
        schema: &Schema,
        count: usize,
        meta: &TableMetadata,
        supplied: &[String],
    ) -> Result<Self, BackendMessage> {
        let mut fills = Vec::new();
        for column in meta.columns.keys() {
            if supplied.iter().any(|s| s == column) {
                continue;
            }
            if let Some(id) = crate::serial_int4::sequence(meta, column)
                .map_err(|e| error_response("58000", &e))?
            {
                if schema.deployment_mode()
                    != ferrosa_common::deployment_mode::DeploymentMode::Standalone
                {
                    return Err(error_response(
                        "0A000",
                        "SERIAL requires a standalone deployment",
                    ));
                }
                let first =
                    crate::serial_int4::allocate(engine.data_dir().to_path_buf(), id, Some(count))
                        .await
                        .map_err(|e| error_response("58000", &e))?;
                fills.push((
                    column.clone(),
                    Fill::Reserved(first..=first + (count as i64 - 1)),
                ));
            } else if crate::pg_default::is_bigserial(meta, column) {
                fills.push((column.clone(), Fill::Serial));
            } else if let Some(sql) = crate::pg_default::column_default(meta, column) {
                let compiled = ferrosa_sql::compile_default(sql)
                    .map_err(|e| crate::query::exec_error_response(&e))?;
                fills.push((column.clone(), Fill::Default(compiled)));
            }
        }
        Ok(Self { fills })
    }

    /// Fill one row's omitted columns.
    ///
    /// # Errors
    ///
    /// The DEFAULT's evaluation error, or a value its column cannot store.
    pub(crate) fn apply(
        &mut self,
        ctx: &FillCtx<'_>,
        row: &mut RowFill<'_>,
    ) -> Result<(), BackendMessage> {
        for (column, fill) in &mut self.fills {
            let value = match fill {
                Fill::Reserved(ids) => SqlValue::Int(
                    ids.next()
                        .ok_or_else(|| error_response("58000", "SERIAL reservation exhausted"))?,
                ),
                Fill::Serial => SqlValue::Int(crate::serial_id::next_id()),
                Fill::Default(expr) => expr
                    .eval(ctx.timestamp_micros)
                    .map_err(|e| crate::query::exec_error_response(&e))?,
            };
            let meta = &ctx.meta.columns[column.as_str()];
            let ty = ferrosa_row_bridge::parse_cql_type_in_keyspace(
                &meta.column_type,
                ctx.ks,
                ctx.schema,
            )
            .map_err(|e| error_response("42704", &e.to_string()))?;
            let cql = column_value_to_cql(ctx.meta, column, &value, &ty, ctx.jsonb_limits)?;
            if matches!(meta.kind, ColumnKind::Regular | ColumnKind::Static) {
                let index = ctx.meta.storage_column_index(column).ok_or_else(|| {
                    error_response(
                        "42703",
                        &format!("column \"{column}\" not found in storage schema"),
                    )
                })?;
                row.regular_cells.push((index, cql.clone()));
            }
            // RETURNING reports the value as stored.
            let stored = crate::storage_provider::cql_to_value(&cql)
                .map_err(|e| error_response("XX000", &e))?;
            set_slot(row.col_values, column, cql);
            set_slot(row.sql_values, column, stored);
        }
        Ok(())
    }
}

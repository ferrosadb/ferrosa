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

//! Module: `pg_catalog` relations served as lazily generated streams.
//!
//! The relations in [`crate::catalog`] are built whole into `InMemoryTable`s. The ones here
//! are generated on pull instead: a scan holds the schema snapshot (shared, not copied)
//! and the names of the objects it will visit, and builds each row only when the executor
//! asks for it, so no result set is collected to be forwarded.
//!
//! * `pg_description` — one row per commented table: `objoid` (the table's `pg_class`
//!   OID), `classoid` = 1259 (`pg_class`), `objsubid` = 0, `description`. A table's comment
//!   is `COMMENT ON TABLE` ([`crate::ddl::COMMENT_EXTENSION`]); an empty comment is no
//!   comment, as in PostgreSQL.
//! * `pg_range` — always empty: Ferrosa has no range types. It exists because Postgrex's
//!   type bootstrap `LEFT JOIN`s it, and a missing relation would fail every connect.
//!
//! Last revised: 2026-11-08

use std::sync::Arc;

use ferrosa_schema::{Schema, SchemaSnapshot};
use ferrosa_sql::{Column, ColumnType, RelSchema, Row, SharedTable, TableProvider, Value};

use crate::catalog::relation_oid;
use crate::ddl::COMMENT_EXTENSION;

/// `pg_class`'s own OID, the `classoid` of a table's description.
const PG_CLASS_OID: i64 = 1259;

/// The streamed relation `name`, or `None` when it is not one of this module's.
pub(crate) fn streamed_catalog_table(name: &str, schema: &Schema) -> Option<SharedTable> {
    match name {
        "pg_description" => Some(Arc::new(PgDescription::new(schema.snapshot()))),
        "pg_range" => Some(Arc::new(PgRange::new())),
        _ => None,
    }
}

/// The comment of a table, when it has a non-empty one.
pub(crate) fn table_comment(meta: &ferrosa_schema::TableMetadata) -> Option<&str> {
    meta.extensions
        .get(COMMENT_EXTENSION)
        .map(String::as_str)
        .filter(|text| !text.is_empty())
}

/// `pg_catalog.pg_description`.
pub(crate) struct PgDescription {
    schema: RelSchema,
    snapshot: Arc<SchemaSnapshot>,
    /// The commented tables, in name order: the scan's cursor runs over these keys and
    /// builds each row on pull.
    commented: Arc<[(String, String)]>,
}

impl PgDescription {
    fn new(snapshot: Arc<SchemaSnapshot>) -> Self {
        let mut commented: Vec<(String, String)> = snapshot
            .tables
            .iter()
            .filter(|(_, meta)| table_comment(meta).is_some())
            .map(|(key, _)| key.clone()) // a name key per row, not the row
            .collect();
        commented.sort();
        Self {
            schema: RelSchema::new(vec![
                Column::new("objoid", ColumnType::Oid),
                Column::new("classoid", ColumnType::Oid),
                Column::new("objsubid", ColumnType::Int),
                Column::new("description", ColumnType::Text),
            ]),
            snapshot,
            commented: commented.into(),
        }
    }
}

impl TableProvider for PgDescription {
    fn schema(&self) -> &RelSchema {
        &self.schema
    }

    fn scan(&self) -> Box<dyn Iterator<Item = Row> + Send> {
        Box::new(DescriptionRows {
            snapshot: Arc::clone(&self.snapshot),
            commented: Arc::clone(&self.commented),
            next: 0,
        })
    }
}

/// The pull cursor over [`PgDescription`].
struct DescriptionRows {
    snapshot: Arc<SchemaSnapshot>,
    commented: Arc<[(String, String)]>,
    next: usize,
}

impl Iterator for DescriptionRows {
    type Item = Row;

    fn next(&mut self) -> Option<Row> {
        let (keyspace, table) = self.commented.get(self.next)?;
        self.next += 1;
        let comment = self
            .snapshot
            .tables
            // The map is keyed by an owned (String, String) pair, so a lookup needs one.
            .get(&(keyspace.clone(), table.clone()))
            .and_then(table_comment)?;
        Some(Row::new(vec![
            Value::Int(i64::from(relation_oid(keyspace, table))),
            Value::Int(PG_CLASS_OID),
            Value::Int(0),
            Value::Text(comment.to_string().into()),
        ]))
    }
}

/// `pg_catalog.pg_range`: PostgreSQL's columns, and no rows (no range types exist).
pub(crate) struct PgRange {
    schema: RelSchema,
}

impl PgRange {
    fn new() -> Self {
        Self {
            schema: RelSchema::new(vec![
                Column::new("rngtypid", ColumnType::Oid),
                Column::new("rngsubtype", ColumnType::Oid),
                Column::new("rngmultitypid", ColumnType::Oid),
                Column::new("rngcollation", ColumnType::Oid),
                Column::new("rngsubopc", ColumnType::Oid),
                Column::new("rngcanonical", ColumnType::Text),
                Column::new("rngsubdiff", ColumnType::Text),
            ]),
        }
    }
}

impl TableProvider for PgRange {
    fn schema(&self) -> &RelSchema {
        &self.schema
    }

    fn count_all(&self) -> Option<Result<u64, String>> {
        Some(Ok(0))
    }

    fn scan(&self) -> Box<dyn Iterator<Item = Row> + Send> {
        Box::new(std::iter::empty())
    }
}

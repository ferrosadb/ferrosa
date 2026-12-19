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

//! Module: keep a restarting node's table schemas from moving back.
//! Correctness: while a node recovers a snapshot and replays its log, no table
//! is ever given fewer log entries' worth of ALTERs than its engine already
//! has, unless no log entry accounts for the engine's columns.
//! Last revised: 2026-12-16
//! Last changed: Added for schema rollback on restart (t_91e466cd).
//!
//! A snapshot lags the log, and replay starts from it, while the node already
//! serves peers. Every ALTER re-sorts the columns, so going through the old
//! schemas again gives old column numbers to rows in flight and hides columns
//! the node has data for. The floor of a table is the last CREATE or ALTER in
//! the local log that yields exactly the columns the engine holds: apply is
//! ordered and the engine is changed last, so the node had applied it. Below
//! the floor, recovery and replay leave the table's live schema alone.
//!
//! An engine whose columns no entry yields is stale, and the snapshot corrects
//! it. Entries past the committed marker count, because the marker is written
//! without an fsync and can lag what was applied.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use ferrosa_schema::{TableMetadata, TableUpdates};
use ferrosa_storage::column_layout::ColumnLayout;
use ferrosa_storage::{StorageEngine, TableId};
use openraft::EntryPayload;

use super::log_store::CommittedLogReader;
use super::RaftOp;

/// `(keyspace, table)`.
type TableName = (String, String);

pub(super) struct SchemaFloor {
    /// The log entry that gave the table the columns its engine holds.
    index: u64,
    /// The table as that entry left it.
    table: TableMetadata,
}

#[derive(Default)]
pub(super) struct SchemaFloors(BTreeMap<TableName, SchemaFloor>);

impl SchemaFloors {
    /// The schema `name` already has, if the log up to `applied` has not
    /// caught up with it.
    pub(super) fn ahead_of(
        &self,
        applied: Option<u64>,
        keyspace: &str,
        table: &str,
    ) -> Option<&TableMetadata> {
        if self.0.is_empty() {
            return None;
        }
        self.0
            .get(&(keyspace.to_owned(), table.to_owned()))
            .filter(|floor| applied.unwrap_or(0) < floor.index)
            .map(|floor| &floor.table)
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &TableMetadata> {
        self.0.values().map(|floor| &floor.table)
    }

    /// Walk the local log after `start`, where the tables were `tables`, for
    /// the floor of every table `engine` holds. A log that cannot be read to
    /// its end yields the floors found before the fault; replay meets the same
    /// fault and reports it as its own error.
    // startup only: one decoded entry at a time, plus the table metadata.
    pub(super) fn find(
        engine: &StorageEngine,
        log: &CommittedLogReader,
        start: u64,
        mut tables: BTreeMap<TableName, TableMetadata>,
    ) -> Self {
        let mut held = HeldColumns {
            engine,
            known: HashMap::new(),
        };
        let mut floors = BTreeMap::new();
        let entries = match log.committed_entries_from(start + 1) {
            Ok((_, entries)) => entries,
            Err(error) => {
                tracing::error!(%error, "schema floors: the Raft log cannot be read");
                return Self(floors);
            }
        };
        for (index, entry) in (start + 1..).zip(entries) {
            let entry = match entry {
                Ok(entry) if entry.log_id.index == index => entry,
                Ok(entry) => {
                    tracing::error!(index, found = entry.log_id.index, "schema floors: log hole");
                    break;
                }
                Err(error) => {
                    tracing::error!(index, %error, "schema floors: unreadable log entry");
                    break;
                }
            };
            let EntryPayload::Normal(command) = entry.payload else {
                continue;
            };
            let Some(name) = fold(&mut tables, command.op) else {
                continue;
            };
            if let Some(table) = tables.get(&name).filter(|table| held.matches(table)) {
                let table = table.clone();
                floors.insert(name, SchemaFloor { index, table });
            }
        }
        Self(floors)
    }
}

/// Apply `op` to `tables`, returning the table whose columns it may have set.
fn fold(tables: &mut BTreeMap<TableName, TableMetadata>, op: RaftOp) -> Option<TableName> {
    match op {
        RaftOp::CreateTable(mut table) => {
            let name = (table.keyspace.clone(), table.name.clone());
            // The recovery floor may only expose a published definition.
            match table
                .extensions
                .remove(crate::ddl_path::PRIVATE_CREATE)
                .as_deref()
            {
                Some("prepare" | "open") => return None,
                Some("abort") => {
                    if tables.get(&name).is_some_and(|t| {
                        t.id == table.id
                            && t.extensions.contains_key(crate::ddl_path::PRIVATE_CREATE)
                    }) {
                        tables.remove(&name);
                    }
                    return None;
                }
                Some("publish") => {
                    if let Some(held) = tables.get_mut(&name).filter(|t| t.id == table.id) {
                        held.extensions.remove(crate::ddl_path::PRIVATE_CREATE);
                    }
                }
                Some(_) => return None,
                None => {}
            }
            tables.entry(name.clone()).or_insert(*table);
            Some(name)
        }
        RaftOp::AlterTable {
            keyspace,
            table,
            updates,
        } => {
            let name = (keyspace, table);
            alter(tables.get_mut(&name)?, &updates);
            Some(name)
        }
        RaftOp::DropTable { keyspace, table } => {
            tables.remove(&(keyspace, table));
            None
        }
        RaftOp::DropKeyspace(dropped) => {
            tables.retain(|(keyspace, _), _| *keyspace != dropped);
            None
        }
        _ => None,
    }
}

/// What a committed `ALTER TABLE` does to the replicated table metadata.
pub(super) fn alter(table: &mut TableMetadata, updates: &TableUpdates) {
    if let Some(params) = &updates.params {
        table.params = params.clone();
    }
    for column in &updates.add_columns {
        table.columns.insert(column.name.clone(), column.clone());
    }
    for name in &updates.drop_columns {
        table.columns.shift_remove(name);
    }
    for (key, value) in updates.extensions.iter().flatten() {
        table.extensions.insert(key.clone(), value.clone());
    }
}

/// What an engine holds of a table: its incarnation and columns.
type Held = Option<(String, Arc<ColumnLayout>)>;

struct HeldColumns<'a> {
    engine: &'a StorageEngine,
    known: HashMap<TableId, Held>,
}

impl HeldColumns<'_> {
    /// Whether the engine holds this incarnation of `table` with exactly its
    /// columns.
    fn matches(&mut self, table: &TableMetadata) -> bool {
        let id = TableId::new(&table.keyspace, &table.name);
        let engine = self.engine;
        let held = self.known.entry(id).or_insert_with_key(|id| {
            let incarnation = engine
                .table_schema(id)?
                .extensions
                .get(ferrosa_schema::TABLE_ID_EXTENSION)?
                .clone();
            let layout = engine
                .column_layout(id)
                .inspect_err(|error| tracing::error!(table = %id, %error, "schema floors"))
                .ok()?;
            Some((incarnation, layout))
        });
        held.as_ref().is_some_and(|(incarnation, layout)| {
            *incarnation == table.id.to_string()
                && ColumnLayout::from_schema(&table.to_storage_schema())
                    .is_ok_and(|logged| logged == **layout)
        })
    }
}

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

//! AdjacencyIndexObserver — WriteObserver that maintains the adjacency index.
//!
//! Watches all tables with `extensions["graph.type"] == "edge"`. On each mutation,
//! extracts source and target key bytes and generates OUT and IN adjacency entries.
//! Last revised: 2026-11-03
//! Last changed: Share borrowed-row derivation with scoped deletion and reconciliation.

use std::sync::Arc;

use ferrosa_schema::Schema;
use ferrosa_storage::column_layout::{ColumnLayout, PlannedRow};
use ferrosa_storage::{Mutation, ObserverMode, TableId, WriteObserver};

use crate::adjacency::schema::{adjacency_keyspace_name, DIRECTION_IN, DIRECTION_OUT};

/// Observer that maintains per-keyspace adjacency index entries.
pub struct AdjacencyIndexObserver {
    /// Schema registry for discovering edge tables and reading extensions.
    schema: Arc<Schema>,
    /// The user keyspace this observer manages.
    keyspace: String,
}

impl AdjacencyIndexObserver {
    pub fn new(schema: Arc<Schema>, keyspace: String) -> Self {
        Self { schema, keyspace }
    }

    /// Find all edge tables in this keyspace from the current schema snapshot.
    fn edge_tables(&self) -> Vec<TableId> {
        let snap = self.schema.schema_ref().load();
        snap.tables
            .iter()
            .filter(|((ks, _), meta)| {
                ks == &self.keyspace
                    && meta.extensions.get("graph.type") == Some(&"edge".to_string())
            })
            .map(|((ks, name), _)| TableId::new(ks, name))
            .collect()
    }
}

impl WriteObserver for AdjacencyIndexObserver {
    fn mode(&self) -> ObserverMode {
        ObserverMode::Sync
    }

    fn tables(&self) -> Vec<TableId> {
        self.edge_tables()
    }

    fn on_write(&self, table: &TableId, mutation: &Mutation) -> Vec<Mutation> {
        derive_adjacency_mutations(&self.schema, table, mutation)
    }

    /// Derive in place: the caller owns `out` and reuses it, so this path adds no
    /// per-write buffer. Every input is borrowed; the derived entries are moved in.
    fn derive_into(&self, table: &TableId, mutation: &Mutation, out: &mut Vec<Mutation>) {
        derive_adjacency_into(&self.schema, table, mutation, out)
    }
}

pub(crate) fn derive_adjacency_mutations(
    schema: &Schema,
    table: &TableId,
    mutation: &Mutation,
) -> Vec<Mutation> {
    let mut derived = Vec::new();
    derive_adjacency_into(schema, table, mutation, &mut derived);
    derived
}

/// Append this write's adjacency entries to `out`, which the caller owns and
/// reuses across writes. Inputs are borrowed; nothing is cloned to derive.
pub(crate) fn derive_adjacency_into(
    schema: &Schema,
    table: &TableId,
    mutation: &Mutation,
    out: &mut Vec<Mutation>,
) {
    let snap = schema.schema_ref().load();
    let Some(edges) = EdgeTable::resolve(&snap, table) else {
        return;
    };
    // Two entries per live edge row, so reserve exactly once instead of growing.
    out.reserve(mutation.rows.len() * 2);
    for row in &mutation.rows {
        let columns = mutation.layout.as_deref();
        edges.derive_row_into(&mutation.key, row, columns, mutation.timestamp, out);
    }
}

/// Derive index entries from one borrowed physical row without copying its
/// unrelated cell payloads into a temporary edge mutation. `columns` is what a
/// row about to be written was planned under, and `None` for a row just read.
pub(crate) fn derive_adjacency_row_mutations(
    schema: &Schema,
    table: &TableId,
    key: &ferrosa_common::DecoratedKey,
    row: &ferrosa_sstable::types::Row,
    columns: Option<&ColumnLayout>,
    timestamp: i64,
) -> Vec<Mutation> {
    let mut out = Vec::new();
    let snap = schema.schema_ref().load();
    if let Some(edges) = EdgeTable::resolve(&snap, table) {
        out.reserve(2);
        edges.derive_row_into(key, row, columns, timestamp, &mut out);
    }
    out
}

/// What deriving adjacency entries needs from an edge table's schema, resolved
/// once per write rather than once per row.
struct EdgeTable<'m> {
    meta: &'m ferrosa_schema::metadata::table::TableMetadata,
    source_col: &'m str,
    target_col: &'m str,
    adj_ks: String,
    edge_label: String,
    edge_table: String,
}

impl<'m> EdgeTable<'m> {
    /// `None` unless `table` is an edge table with source and target extensions.
    ///
    /// Phase 1 uses partition key as source and clustering as target; full
    /// column-name mapping will use these values in a later phase.
    fn resolve(snap: &'m ferrosa_schema::SchemaSnapshot, table: &TableId) -> Option<EdgeTable<'m>> {
        let key = (table.keyspace.clone(), table.table.clone());
        let meta = snap.tables.get(&key)?;
        let source_col = meta.extensions.get("graph.source")?;
        let target_col = meta.extensions.get("graph.target")?;
        // Use the graph label from schema extensions (e.g. "KNOWS") so that the
        // adjacency clustering key matches what the hop executor filters by.
        // Fall back to the table name if the extension is missing.
        let edge_label = match meta.extensions.get("graph.label") {
            Some(label) => label.clone(),
            None => table.table.clone(),
        };
        Some(EdgeTable {
            meta,
            source_col,
            target_col,
            adj_ks: adjacency_keyspace_name(&table.keyspace),
            edge_label,
            edge_table: format!("{}.{}", table.keyspace, table.table),
        })
    }

    /// Append the OUT and IN entries of one edge row to `out`.
    fn derive_row_into(
        &self,
        partition_key: &ferrosa_common::DecoratedKey,
        row: &ferrosa_sstable::types::Row,
        columns: Option<&ColumnLayout>,
        timestamp: i64,
        out: &mut Vec<Mutation>,
    ) {
        let pk = partition_key.key.as_bytes();
        let value = |column| extract_graph_column_bytes(self.meta, pk, row, columns, column);
        let Some(source_id) = value(self.source_col) else {
            return;
        };
        let Some(target_id) = value(self.target_col) else {
            return;
        };
        let deleted = crate::adjacency::schema::row_is_deleted(row);
        for (vertex, direction, neighbor) in [
            (&source_id, DIRECTION_OUT, &target_id),
            (&target_id, DIRECTION_IN, &source_id),
        ] {
            let mut entry = adjacency_row(
                direction,
                &self.edge_label,
                neighbor,
                &self.edge_table,
                timestamp,
            );
            // A deleted edge must delete its entries. Deriving live entries
            // from the edge's tombstone would keep the edge traversable. The
            // entry is still a plain row here, so this edits it in place.
            if deleted {
                entry.cells.clear();
                entry.deletion = row.deletion;
                entry.primary_key_liveness = ferrosa_sstable::types::LivenessInfo::NONE;
            }
            out.push(adjacency_mutation(&self.adj_ks, vertex, entry, timestamp));
        }
    }
}

/// Build an adjacency table mutation (tests build expected entries with it).
#[cfg(test)]
pub(crate) fn make_adjacency_mutation(
    adj_keyspace: &str,
    vertex_id: &[u8],
    direction: u8,
    edge_label: &str,
    neighbor_id: &[u8],
    edge_table: &str,
    timestamp: i64,
) -> Mutation {
    let row = adjacency_row(direction, edge_label, neighbor_id, edge_table, timestamp);
    adjacency_mutation(adj_keyspace, vertex_id, row, timestamp)
}

/// One adjacency entry row, before it is shared: callers may still edit it.
fn adjacency_row(
    direction: u8,
    edge_label: &str,
    neighbor_id: &[u8],
    edge_table: &str,
    timestamp: i64,
) -> ferrosa_sstable::types::Row {
    use ferrosa_common::cell::CellValue;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    // Clustering uses standard composite layout: each component is
    // [u16 BE length][bytes]. Required by the SSTable writer's multi-column
    // composite parser (and Gate A `validate_clustering_shape`). Components:
    //   0: direction (tinyint, 1 byte)
    //   1: edge_label (text)
    //   2: neighbor_id (blob)
    let mut clustering = Vec::with_capacity(2 + 1 + 2 + edge_label.len() + 2 + neighbor_id.len());
    clustering.extend_from_slice(&1u16.to_be_bytes()); // direction is 1 byte
    clustering.push(direction);
    clustering.extend_from_slice(&(edge_label.len() as u16).to_be_bytes());
    clustering.extend_from_slice(edge_label.as_bytes());
    clustering.extend_from_slice(&(neighbor_id.len() as u16).to_be_bytes());
    clustering.extend_from_slice(neighbor_id);

    Row {
        clustering,
        cells: vec![(
            0,
            CellValue::live(edge_table.as_bytes().to_vec(), timestamp),
        )],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    }
}

/// Wrap a finished adjacency row as the mutation for `vertex_id`'s partition.
fn adjacency_mutation(
    adj_keyspace: &str,
    vertex_id: &[u8],
    row: ferrosa_sstable::types::Row,
    timestamp: i64,
) -> Mutation {
    use ferrosa_common::key::{DecoratedKey, PartitionKey};
    Mutation::new(
        adj_keyspace.to_string(),
        "adjacency".to_string(),
        DecoratedKey::new(PartitionKey::new(vertex_id.to_vec())),
        vec![Arc::new(row)],
        timestamp,
    )
    .planned_under(&adjacency_columns())
}

/// The columns [`adjacency_row`] numbers its cells by. The adjacency table is
/// fixed in code, so one layout serves every keyspace.
pub(crate) fn adjacency_columns() -> Arc<ColumnLayout> {
    static COLUMNS: std::sync::LazyLock<Arc<ColumnLayout>> = std::sync::LazyLock::new(|| {
        ColumnLayout::for_table(&crate::adjacency::schema::adjacency_table_metadata(""))
            .expect("the fixed adjacency columns fit a layout")
    });
    Arc::clone(&COLUMNS)
}

/// A derived adjacency row, ready to write.
pub(crate) fn planned_adjacency_row(row: Arc<ferrosa_sstable::types::Row>) -> PlannedRow {
    PlannedRow::new(row, adjacency_columns())
}

fn extract_graph_column_bytes(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    partition_key: &[u8],
    row: &ferrosa_sstable::types::Row,
    columns: Option<&ColumnLayout>,
    column_name: &str,
) -> Option<ferrosa_common::CellBytes> {
    let column = meta.columns.get(column_name)?;
    match column.kind {
        ferrosa_schema::metadata::column::ColumnKind::PartitionKey => {
            let idx = meta
                .partition_key
                .iter()
                .position(|name| name == column_name)?;
            let components = decode_partition_components(partition_key, meta.partition_key.len())?;
            components.get(idx).cloned().map(Into::into)
        }
        ferrosa_schema::metadata::column::ColumnKind::Clustering => {
            let idx = meta
                .clustering_key
                .iter()
                .position(|(name, _)| name == column_name)?;
            let components =
                decode_clustering_components(&row.clustering, meta.clustering_key.len())?;
            components.get(idx).cloned().map(Into::into)
        }
        ferrosa_schema::metadata::column::ColumnKind::Regular
        | ferrosa_schema::metadata::column::ColumnKind::Static => {
            let ordinal = match columns {
                Some(columns) => columns.ordinal(column_name)?,
                None => meta.storage_column_index(column_name)?,
            };
            let (_, cell) = row.cells.iter().find(|(at, _)| *at == ordinal)?;
            cell.value.clone()
        }
    }
}

fn decode_partition_components(key: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    if count == 1 {
        return Some(vec![key.to_vec()]);
    }

    let mut offset = 0usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if offset + 2 > key.len() {
            return None;
        }
        let len = u16::from_be_bytes([key[offset], key[offset + 1]]) as usize;
        offset += 2;
        if offset + len > key.len() {
            return None;
        }
        out.push(key[offset..offset + len].to_vec());
        offset += len;
        if offset >= key.len() {
            return None;
        }
        offset += 1; // composite end-of-component marker
    }
    Some(out)
}

fn decode_clustering_components(clustering: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    if count == 1 {
        return Some(vec![clustering.to_vec()]);
    }

    let mut offset = 0usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if offset + 2 > clustering.len() {
            return None;
        }
        let len = u16::from_be_bytes([clustering[offset], clustering[offset + 1]]) as usize;
        offset += 2;
        if offset + len > clustering.len() {
            return None;
        }
        out.push(clustering[offset..offset + len].to_vec());
        offset += len;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An edge's source or target may be a regular column, declared in any
    /// order. Its cell is found by the column's storage ordinal, under the
    /// columns the row was planned with.
    #[test]
    fn a_regular_endpoint_column_is_found_by_its_own_ordinal() {
        use ferrosa_schema::metadata::column::ColumnMetadata;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
        let with = |names: &[&str]| {
            let mut meta = crate::adjacency::schema::adjacency_table_metadata("ks");
            for name in names {
                let mut column: ColumnMetadata = meta.columns["edge_table"].clone();
                column.name = name.to_string();
                meta.columns.insert(name.to_string(), column);
            }
            meta
        };
        let cell = |v: &str| ferrosa_common::CellValue::live(v.as_bytes().to_vec(), 1);
        // Declared after `edge_table`, stored before it.
        let before = with(&["b_source"]);
        let stored = Row {
            clustering: vec![],
            cells: vec![(0, cell("the source")), (1, cell("the table"))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1),
        };
        let read = |meta, columns| {
            extract_graph_column_bytes(meta, b"v", &stored, columns, "b_source")
                .map(|bytes| bytes.to_vec())
        };
        let source = Some(b"the source".to_vec());
        assert_eq!(read(&before, None), source);

        // The registry has the ALTER; the row was planned before it.
        let after = with(&["b_source", "a_new"]);
        let planned = ColumnLayout::for_table(&before).unwrap();
        assert_eq!(read(&after, Some(&planned)), source);
    }

    #[test]
    fn make_adjacency_mutation_out() {
        let m = make_adjacency_mutation(
            "system_graph_social",
            b"alice",
            DIRECTION_OUT,
            "knows",
            b"bob",
            "social.knows",
            1000,
        );
        assert_eq!(m.keyspace, "system_graph_social");
        assert_eq!(m.table, "adjacency");
        assert_eq!(m.key.key.as_bytes(), b"alice");
        assert_eq!(m.rows.len(), 1);
        assert_eq!(m.rows[0].clustering[0], DIRECTION_OUT);
    }

    #[test]
    fn make_adjacency_mutation_in() {
        let m = make_adjacency_mutation(
            "system_graph_social",
            b"bob",
            DIRECTION_IN,
            "knows",
            b"alice",
            "social.knows",
            1000,
        );
        // Clustering is now standard composite: [u16 1][1B direction][...].
        // The direction byte sits at offset 2 (after the u16 length prefix).
        assert_eq!(m.rows[0].clustering[2], DIRECTION_IN);
    }

    /// Pin the adjacency clustering wire format. The SSTable writer's
    /// multi-column composite parser (and Gate A in
    /// `ferrosa-sstable/src/writer.rs::validate_clustering_shape`) requires
    /// every component to be `[u16 BE length][bytes]`. Adjacency must follow
    /// that layout or the writer rejects the row at flush time:
    /// "truncated composite clustering — column 0 (ByteType) length prefix
    ///  claims 256 bytes but only 52 remain"
    /// (the old custom `[1B direction][u16][label][u16][nid]` layout caused
    /// the writer to read the direction+label_len_high as a 256-byte prefix.)
    #[test]
    fn adjacency_clustering_uses_standard_composite_layout() {
        let m = make_adjacency_mutation(
            "system_graph_social",
            b"alice",
            DIRECTION_OUT,
            "knows",
            b"bob",
            "social.knows",
            1000,
        );
        let c = &m.rows[0].clustering;
        // Component 0 (direction tinyint): [u16 1][1B]
        assert_eq!(&c[0..2], &[0x00, 0x01], "direction must be u16-prefixed");
        assert_eq!(c[2], DIRECTION_OUT, "direction value at offset 2");
        // Component 1 (edge_label text): [u16 5][b'k'..]
        assert_eq!(&c[3..5], &[0x00, 0x05], "edge_label u16 length prefix");
        assert_eq!(&c[5..10], b"knows", "edge_label bytes");
        // Component 2 (neighbor_id blob): [u16 3][b'b'..]
        assert_eq!(&c[10..12], &[0x00, 0x03], "neighbor_id u16 length prefix");
        assert_eq!(&c[12..15], b"bob", "neighbor_id bytes");
        assert_eq!(c.len(), 15, "exact composite length");
    }
}

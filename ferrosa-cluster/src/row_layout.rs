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

//! Module: put column layouts on internode messages and apply them on receipt.
//! Correctness: rows from another node reach storage or a merge only under the
//! column names their sender gave them. The one exception, a message from a
//! build that sends no layout, is counted and logged.
//! Last revised: 2026-12-16
//! Last changed: Added for rows that cross nodes (t_91e466cd).
//!
//! Design: `ferrosa-cluster/specs/row-column-layout.md`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrosa_common::accord::Timestamp;
use ferrosa_common::key::DecoratedKey;
use ferrosa_sstable::types::Partition;
use ferrosa_storage::column_layout::{
    ColumnLayout, LayoutError, LayoutMapping, PlannedRow, UnknownColumn,
};
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::{Mutation, TableId};

/// How long a replica waits for a schema it has not applied yet before it
/// refuses a write. The sender can be ahead by as little as one Raft apply;
/// refusing at once would leave this replica short of the row until a hint or
/// a repair delivers it.
pub(crate) const SCHEMA_ARRIVAL_WAIT: Duration = Duration::from_secs(5);
pub(crate) const SCHEMA_ARRIVAL_POLL: Duration = Duration::from_millis(25);

static WITHOUT_LAYOUT: AtomicU64 = AtomicU64::new(0);
static WITHOUT_LAYOUT_SEEN: AtomicBool = AtomicBool::new(false);
static REMAPPED: AtomicU64 = AtomicU64::new(0);
static REFUSED: AtomicU64 = AtomicU64::new(0);
static OMITTED_CELLS: AtomicU64 = AtomicU64::new(0);
static DROPPED_COLUMN_CELLS: AtomicU64 = AtomicU64::new(0);

/// `payload` in bincode with `layout` after it. A build that predates layouts
/// decodes the payload and ignores the rest.
pub(crate) fn encode_with_layout<T: serde::Serialize>(
    payload: &T,
    layout: &ColumnLayout,
) -> bincode::Result<Bytes> {
    let mut body = bincode::serialize(payload)?;
    body.extend_from_slice(layout.encoded());
    Ok(Bytes::from(body))
}

/// [`encode_with_layout`] with this node's current layout of `table_id`.
pub(crate) fn encode_request<T: serde::Serialize>(
    storage: &StorageEngine,
    table_id: &TableId,
    payload: &T,
) -> Result<Bytes, String> {
    let layout = storage
        .column_layout(table_id)
        .map_err(|e| format!("the columns of {table_id}: {e}"))?;
    encode_with_layout(payload, &layout).map_err(|e| format!("encode request: {e}"))
}

/// A bincode payload and the layout after it, `None` from an older build.
pub(crate) fn decode_with_layout<T>(bytes: &[u8]) -> Result<(T, Option<ColumnLayout>), String>
where
    T: serde::Serialize + serde::de::DeserializeOwned,
{
    let payload: T = bincode::deserialize(bytes).map_err(|e| e.to_string())?;
    let used = bincode::serialized_size(&payload).map_err(|e| e.to_string())?;
    let rest = usize::try_from(used)
        .ok()
        .and_then(|used| bytes.get(used..))
        .ok_or("the payload is longer than its message")?;
    let layout = ColumnLayout::from_trailer(rest).map_err(|e| e.to_string())?;
    Ok((payload, layout))
}

/// The mapping from `from` to `to`, where `None` is a build that sent no
/// layout: its ordinals can only be taken as they are.
pub(crate) fn mapping(from: Option<&ColumnLayout>, to: Option<&ColumnLayout>) -> LayoutMapping {
    let (Some(from), Some(to)) = (from, to) else {
        note_without_layout();
        return LayoutMapping::identity();
    };
    let mapping = from.mapping_to(to);
    if !mapping.is_identity() {
        REMAPPED.fetch_add(1, Ordering::Relaxed);
    }
    mapping
}

pub(crate) fn note_without_layout() {
    WITHOUT_LAYOUT.fetch_add(1, Ordering::Relaxed);
    if !WITHOUT_LAYOUT_SEEN.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            "a peer sent a row message without a column layout (an older build); its cells are \
             read by position, which is wrong while the two nodes have applied different ALTERs. \
             Logged once; see ferrosa_row_layout_missing_total"
        );
    }
}

/// Count cells a reader was not sent because it does not know their column.
pub(crate) fn note_omitted(cells: usize) {
    if cells > 0 {
        OMITTED_CELLS.fetch_add(cells as u64, Ordering::Relaxed);
    }
}

pub(crate) fn note_refused() {
    REFUSED.fetch_add(1, Ordering::Relaxed);
}

/// The columns `mutation`'s cells are numbered by. A mutation without them
/// cannot leave this node: the engine's columns now may not be the ones the
/// statement was planned under, and the receiver could not tell.
pub(crate) fn planned_columns(mutation: &Mutation) -> crate::error::Result<&Arc<ColumnLayout>> {
    mutation.layout.as_ref().ok_or_else(|| {
        crate::error::ClusterError::Internal(format!(
            "a write to {}.{} does not say which columns its cells use",
            mutation.keyspace, mutation.table
        ))
    })
}

/// `mutation` for another node, with the columns it was planned under.
pub(crate) fn encode_mutation(mutation: &Mutation) -> crate::error::Result<Bytes> {
    let layout = planned_columns(mutation)?;
    let mut body = Vec::with_capacity(mutation.serialized_size() + layout.encoded().len());
    mutation.serialize_with_layout_into(layout, &mut body);
    Ok(Bytes::from(body))
}

/// A one-row mutation for other nodes, encoded from the borrowed row into one
/// allocation, with the columns it was planned under.
pub(crate) fn encode_single_row(
    table_id: &TableId,
    key: &DecoratedKey,
    planned: &PlannedRow,
    timestamp: i64,
) -> Bytes {
    let (keyspace, table) = (&table_id.keyspace, &table_id.table);
    let (row, layout) = (&*planned.row, &planned.columns);
    let rows = Mutation::serialized_size_for_single_row(keyspace, table, key, row);
    let mut body = vec![0u8; rows + layout.encoded().len()];
    Mutation::serialize_single_row_into(
        ferrosa_common::mutation_id::next_mutation_id(),
        keyspace,
        table,
        key,
        row,
        timestamp,
        &mut body[..rows],
    );
    body[rows..].copy_from_slice(layout.encoded());
    Bytes::from(body)
}

/// Why a received mutation cannot be stored now.
#[derive(Debug)]
pub(crate) enum Refusal {
    /// The bytes are not a mutation. Waiting cannot help.
    Decode(String),
    /// This node does not serve the table, or could not describe its columns.
    Schema(ferrosa_common::Error),
    Layout(LayoutError),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Decode(e) => f.write_str(e),
            Self::Schema(e) => e.fmt(f),
            Self::Layout(e) => e.fmt(f),
        }
    }
}

/// Renumber `mutation`, written under `sender`, to this node's columns, and
/// label it with them: an `ALTER` can land before it is stored. On error it is
/// unchanged.
pub(crate) fn map_to_local(
    storage: &StorageEngine,
    mutation: &mut Mutation,
    sender: Option<&ColumnLayout>,
) -> Result<(), Refusal> {
    let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
    let own = storage.column_layout(&table_id).map_err(Refusal::Schema)?;
    mapping(sender, Some(&own))
        .map_rows(&mut mutation.rows, UnknownColumn::Refuse)
        .map_err(Refusal::Layout)?;
    mutation.layout = Some(own);
    Ok(())
}

/// Store one row of `mutation` after [`map_to_local`]. An `ALTER` since then
/// renumbers it again, or refuses it.
pub(crate) fn store_mapped_row(
    storage: &StorageEngine,
    table_id: &TableId,
    mutation: &Mutation,
    row: &Arc<ferrosa_sstable::types::Row>,
) -> crate::error::Result<()> {
    let columns = planned_columns(mutation)?;
    storage
        .write_planned(
            table_id,
            &mutation.key,
            Arc::clone(row),
            mutation.timestamp,
            columns,
        )
        .map_err(crate::error::ClusterError::Storage)
}

/// [`map_to_local`], waiting up to [`SCHEMA_ARRIVAL_WAIT`] for this node to
/// apply the schema the sender already has. Logs the start and the end of a
/// wait, not each poll.
pub(crate) async fn map_to_local_when_ready(
    storage: &StorageEngine,
    mutation: &mut Mutation,
    sender: Option<&ColumnLayout>,
) -> Result<(), Refusal> {
    let Err(first) = map_to_local(storage, mutation, sender) else {
        return Ok(());
    };
    let table = format!("{}.{}", mutation.keyspace, mutation.table);
    tracing::info!(%table, reason = %first, "received write: waiting for this node's schema");
    let started = std::time::Instant::now();
    let mut last = first;
    for _ in 0..SCHEMA_ARRIVAL_WAIT.as_millis() / SCHEMA_ARRIVAL_POLL.as_millis() {
        tokio::time::sleep(SCHEMA_ARRIVAL_POLL).await;
        match map_to_local(storage, mutation, sender) {
            Ok(()) => {
                tracing::info!(
                    %table,
                    waited_ms = started.elapsed().as_millis() as u64,
                    "received write: schema arrived, applying"
                );
                return Ok(());
            }
            Err(e) => last = e,
        }
    }
    note_refused();
    Err(last)
}

/// Renumber partitions of `table_id`, sent under `sender`, to this node's
/// columns, waiting once as [`await_columns`] does when they do not fit.
/// Returns those columns, for the write that stores them. On error every
/// partition is unchanged.
pub(crate) async fn map_partitions_when_ready(
    storage: &StorageEngine,
    table_id: &TableId,
    partitions: &mut [Partition],
    sender: Option<&ColumnLayout>,
) -> Result<Arc<ColumnLayout>, Refusal> {
    if let Ok(own) = map_partitions(storage, table_id, partitions, sender) {
        return Ok(own);
    }
    if let Some(sender) = sender {
        await_columns(storage, table_id, sender).await;
    }
    map_partitions(storage, table_id, partitions, sender).inspect_err(|_| note_refused())
}

pub(crate) fn map_partitions(
    storage: &StorageEngine,
    table_id: &TableId,
    partitions: &mut [Partition],
    sender: Option<&ColumnLayout>,
) -> Result<Arc<ColumnLayout>, Refusal> {
    let own = storage.column_layout(table_id).map_err(Refusal::Schema)?;
    let mapping = mapping(sender, Some(&own));
    for partition in partitions.iter() {
        mapping
            .check_partition(partition, UnknownColumn::Refuse)
            .map_err(Refusal::Layout)?;
    }
    for partition in partitions {
        mapping
            .map_partition(partition, UnknownColumn::Refuse)
            .map_err(Refusal::Layout)?;
    }
    Ok(own)
}

/// Wait, up to [`SCHEMA_ARRIVAL_WAIT`], until this node knows every column of
/// `sender`. Returns either way: the rows may not use the missing column, and
/// mapping them says so.
pub(crate) async fn await_columns(
    storage: &StorageEngine,
    table_id: &TableId,
    sender: &ColumnLayout,
) {
    let known = || {
        storage
            .column_layout(table_id)
            .is_ok_and(|own| sender.mapping_to(&own).knows_every_column())
    };
    if known() {
        return;
    }
    tracing::info!(table = %table_id, "received rows: waiting for this node's schema");
    for _ in 0..SCHEMA_ARRIVAL_WAIT.as_millis() / SCHEMA_ARRIVAL_POLL.as_millis() {
        tokio::time::sleep(SCHEMA_ARRIVAL_POLL).await;
        if known() {
            return;
        }
    }
    tracing::warn!(
        table = %table_id,
        "received rows: the sender has a column this node does not know"
    );
}

/// This node's columns of every table a write-set touches, read once so that
/// each pass over the write-set renumbers its rows alike even if an `ALTER`
/// lands between passes.
#[derive(Default)]
pub(crate) struct LocalLayouts {
    tables: HashMap<TableId, Arc<ColumnLayout>>,
}

impl LocalLayouts {
    /// Decode a write-set frame under this node's columns, remembering the
    /// columns of its table.
    pub(crate) fn decode(
        &mut self,
        storage: &StorageEngine,
        frame: &[u8],
        rebind_t: Timestamp,
    ) -> Result<Mutation, Refusal> {
        let (mut mutation, trailer) = Mutation::deserialize_with_trailer(frame, Some(rebind_t))
            .map_err(|e| Refusal::Decode(e.to_string()))?;
        if trailer.is_empty() {
            if mutation.rows.iter().any(|row| !row.cells.is_empty()) {
                note_without_layout();
            }
            return Ok(mutation);
        }
        let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        let own = match self.tables.entry(table_id) {
            std::collections::hash_map::Entry::Occupied(known) => known.into_mut(),
            std::collections::hash_map::Entry::Vacant(new) => {
                let layout = storage.column_layout(new.key()).map_err(Refusal::Schema)?;
                new.insert(layout)
            }
        };
        if renumber(&mut mutation, trailer, own)? {
            REMAPPED.fetch_add(1, Ordering::Relaxed);
        }
        mutation.layout = Some(Arc::clone(own));
        Ok(mutation)
    }

    /// Read the columns of every remembered table again, after an `ALTER`.
    pub(crate) fn reload(&mut self, storage: &StorageEngine) -> Result<(), Refusal> {
        for (table_id, layout) in &mut self.tables {
            *layout = storage.column_layout(table_id).map_err(Refusal::Schema)?;
        }
        Ok(())
    }

    /// [`Self::decode`] for a frame it has decoded before.
    pub(crate) fn decode_again(
        &self,
        frame: &[u8],
        rebind_t: Timestamp,
    ) -> Result<Mutation, Refusal> {
        let (mut mutation, trailer) = Mutation::deserialize_with_trailer(frame, Some(rebind_t))
            .map_err(|e| Refusal::Decode(e.to_string()))?;
        if trailer.is_empty() {
            return Ok(mutation);
        }
        let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        let own = self
            .tables
            .get(&table_id)
            .ok_or_else(|| Refusal::Decode(format!("{table_id} was not seen by the first pass")))?;
        renumber(&mut mutation, trailer, own)?;
        mutation.layout = Some(Arc::clone(own));
        Ok(mutation)
    }
}

/// Renumber `mutation` from the layout in `trailer` to `own`; `false` when they
/// are the same bytes, which is settled without parsing them.
fn renumber(mutation: &mut Mutation, trailer: &[u8], own: &ColumnLayout) -> Result<bool, Refusal> {
    if trailer == own.encoded() {
        return Ok(false);
    }
    let Some(sender) = ColumnLayout::from_trailer(trailer).map_err(Refusal::Layout)? else {
        return Ok(false);
    };
    sender
        .mapping_to(own)
        .map_rows(&mut mutation.rows, UnknownColumn::Refuse)
        .map_err(Refusal::Layout)?;
    Ok(true)
}

/// Renumber a frame this node stored earlier (a hint, a batchlog entry) to its
/// columns now, and return it encoded with that layout. A column that is gone
/// was dropped since, so its cells are discarded and counted: refusing would
/// block everything queued behind the frame for good. A frame stored by a
/// build without layouts is returned unchanged.
pub(crate) fn rebase_stored(storage: &StorageEngine, frame: &Bytes) -> Result<Bytes, String> {
    let (mut mutation, stored) =
        Mutation::deserialize_with_layout(frame, None).map_err(|e| e.to_string())?;
    let Some(stored) = stored else {
        note_without_layout();
        return Ok(frame.clone());
    };
    let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
    let own = storage
        .column_layout(&table_id)
        .map_err(|e| e.to_string())?;
    if stored == *own {
        return Ok(frame.clone());
    }
    let dropped = stored
        .mapping_to(&own)
        .map_rows(&mut mutation.rows, UnknownColumn::Omit)
        .map_err(|e| e.to_string())?;
    if dropped > 0 {
        DROPPED_COLUMN_CELLS.fetch_add(dropped as u64, Ordering::Relaxed);
        tracing::warn!(
            table = %table_id,
            cells = dropped,
            "a stored write names a column dropped since; those cells are discarded"
        );
    }
    let mut body = vec![0u8; mutation.serialized_size()];
    mutation.serialize_into(&mut body);
    Ok(Bytes::from(Mutation::append_layout(body, &own)))
}

/// This module's counters in Prometheus text form.
pub(crate) fn render_prometheus() -> String {
    let counter = |name: &str, help: &str, value: &AtomicU64| {
        format!(
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}\n",
            value.load(Ordering::Relaxed)
        )
    };
    [
        counter(
            "ferrosa_row_layout_missing_total",
            "Row messages from builds that send no column layout, read by position.",
            &WITHOUT_LAYOUT,
        ),
        counter(
            "ferrosa_row_layout_remapped_total",
            "Row messages whose sender numbered its columns differently.",
            &REMAPPED,
        ),
        counter(
            "ferrosa_row_layout_refused_total",
            "Row messages refused because a column could not be matched.",
            &REFUSED,
        ),
        counter(
            "ferrosa_row_layout_omitted_cells_total",
            "Cells left out of a read because the requester does not know their column.",
            &OMITTED_CELLS,
        ),
        counter(
            "ferrosa_row_layout_dropped_column_cells_total",
            "Cells discarded from stored writes because their column was dropped.",
            &DROPPED_COLUMN_CELLS,
        ),
    ]
    .concat()
}

/// `row` as a statement planned under `storage`'s columns of `table_id` now. A
/// table it does not serve gets no columns, for tests of that refusal.
#[cfg(test)]
pub(crate) fn planned_now(
    storage: &StorageEngine,
    table_id: &TableId,
    row: Arc<ferrosa_sstable::types::Row>,
) -> PlannedRow {
    let columns = storage.column_layout(table_id).unwrap_or_else(|_| {
        let none = ferrosa_common::schema::TableSchema {
            keyspace: table_id.keyspace.clone(),
            table: table_id.table.clone(),
            key_type: String::new(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: Default::default(),
        };
        Arc::new(ColumnLayout::from_schema(&none).unwrap())
    });
    PlannedRow::new(row, columns)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey};
    use ferrosa_sstable::types::Row;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo};
    use serde::{de::DeserializeOwned, Serialize};

    use crate::raft::handlers::{
        partition_to_wire, RangeReadStreamRequestPayload, ReadRequestPayload,
    };
    use crate::repair::rpc::RepairApplyRequestPayload;
    use crate::streaming::StreamEndPayload;

    const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";

    fn schema(columns: &[&str]) -> TableSchema {
        TableSchema {
            keyspace: "ks".into(),
            table: "t".into(),
            key_type: TEXT.into(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: columns
                .iter()
                .map(|name| ColumnDefinition {
                    name: (*name).into(),
                    type_name: TEXT.into(),
                })
                .collect(),
            extensions: Default::default(),
        }
    }

    fn layout(columns: &[&str]) -> ColumnLayout {
        ColumnLayout::from_schema(&schema(columns)).unwrap()
    }

    fn engine(dir: &std::path::Path, columns: &[&str]) -> StorageEngine {
        let config = ferrosa_storage::StorageEngineConfig::test_config(dir);
        let engine = StorageEngine::new(config, None).unwrap();
        engine.register_table(schema(columns)).unwrap();
        engine
    }

    fn row(cells: &[(u16, &str)]) -> Row {
        Row {
            clustering: vec![],
            cells: cells
                .iter()
                .map(|(at, v)| (*at, CellValue::live(v.as_bytes().to_vec(), 1000)))
                .collect(),
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        }
    }

    /// The write the fixture holds: `a = 1, b = 2` as ordinals 0 and 1.
    fn mutation() -> Mutation {
        Mutation {
            layout: None,
            mutation_id: [7; 16],
            keyspace: "ks".into(),
            table: "t".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
            rows: smallvec::smallvec![Arc::new(row(&[(0, "1"), (1, "2")]))],
            timestamp: 1000,
        }
    }

    fn values(mutation: &Mutation) -> Vec<(u16, Vec<u8>)> {
        let cells = mutation.rows.iter().flat_map(|row| &row.cells);
        cells
            .map(|(at, cell)| (*at, cell.value.as_ref().unwrap().to_vec()))
            .collect()
    }

    fn fixture(name: &str) -> Vec<u8> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
        std::fs::read(dir.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    /// `frozen` is `payload` as a build without layouts sends it. This build
    /// reads it, and sends the same bytes with the layout after them, which
    /// the older build's decoder (plain bincode) reads as if it were not there.
    fn both_directions<T: Serialize + DeserializeOwned>(payload: &T, frozen: &[u8]) {
        let (old, none) = decode_with_layout::<T>(frozen).expect("new reads old");
        assert_eq!(none, None);
        assert_eq!(bincode::serialize(&old).unwrap(), frozen);

        let columns = layout(&["a", "b"]);
        let sent = encode_with_layout(payload, &columns).unwrap();
        assert_eq!(&sent[..frozen.len()], frozen, "the old part is unchanged");
        assert_eq!(&sent[frozen.len()..], &columns.encoded()[..]);
        let read: T = bincode::deserialize(&sent).expect("old reads new");
        assert_eq!(bincode::serialize(&read).unwrap(), frozen);
        assert_eq!(decode_with_layout::<T>(&sent).unwrap().1, Some(columns));
    }

    fn read_request() -> ReadRequestPayload {
        ReadRequestPayload {
            keyspace: "ks".into(),
            table: "t".into(),
            key: b"pk".to_vec(),
            digest_only: true,
            page_size: 0,
            page_state: vec![],
            clustering: vec![],
        }
    }

    fn range_stream_request() -> RangeReadStreamRequestPayload {
        RangeReadStreamRequestPayload {
            request_id: 9,
            keyspace: "ks".into(),
            table: "t".into(),
            index_name: None,
            index_key: None,
            projected_regular_ordinals: Some(vec![1]),
            start_key: None,
            start_clustering: None,
            max_chunks: 0,
        }
    }

    fn repair_apply_request() -> RepairApplyRequestPayload {
        RepairApplyRequestPayload {
            keyspace: "ks".into(),
            table: "t".into(),
            partitions: vec![partition_to_wire(Partition {
                key: mutation().key,
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: mutation().rows.into_vec(),
            })],
        }
    }

    fn stream_end() -> StreamEndPayload {
        StreamEndPayload {
            session_id: 3,
            total_mutations: 4,
            checksum: 5,
        }
    }

    #[test]
    fn requests_are_readable_in_both_directions_across_versions() {
        both_directions(&read_request(), &fixture("read_request_v0_41_12.bin"));
        both_directions(
            &range_stream_request(),
            &fixture("range_stream_request_v0_41_12.bin"),
        );
        both_directions(
            &repair_apply_request(),
            &fixture("repair_apply_request_v0_41_12.bin"),
        );
        both_directions(&stream_end(), &fixture("stream_end_v0_41_12.bin"));
    }

    /// The same for a mutation frame, which a write, a hint, a batchlog entry
    /// and an Accord write-set all carry.
    #[test]
    fn mutation_frames_are_readable_in_both_directions_across_versions() {
        let frozen = fixture("mutation_frame_v0_41_12.bin");
        let (old, none) = Mutation::deserialize_with_layout(&frozen, None).expect("new reads old");
        assert_eq!(none, None);
        assert_eq!(values(&old), values(&mutation()));

        let mut sent = Vec::new();
        mutation().serialize_with_layout_into(&layout(&["a", "b"]), &mut sent);
        assert_eq!(&sent[..frozen.len()], frozen, "the old part is unchanged");
        let read = Mutation::deserialize_from(&sent).expect("old reads new");
        assert_eq!(values(&read), values(&mutation()));
    }

    /// A hint written before an ALTER is replayed under the columns this node
    /// has now, and says so.
    #[test]
    fn a_stored_frame_is_renumbered_to_the_columns_now() {
        let dir = tempfile::tempdir().unwrap();
        let storage = engine(dir.path(), &["a", "aa", "b"]);
        let mut stored = Vec::new();
        mutation().serialize_with_layout_into(&layout(&["a", "b"]), &mut stored);
        let sent = rebase_stored(&storage, &stored.into()).unwrap();
        let (sent, now) = Mutation::deserialize_with_layout(&sent, None).unwrap();
        assert_eq!(values(&sent), [(0, b"1".to_vec()), (2, b"2".to_vec())]);
        assert_eq!(now, Some(layout(&["a", "aa", "b"])));
    }

    /// `b` was dropped after the hint was written: its cell goes, the rest of
    /// the row is delivered, and the count says so.
    #[test]
    fn a_stored_frame_loses_only_the_cells_of_a_dropped_column() {
        let dir = tempfile::tempdir().unwrap();
        let storage = engine(dir.path(), &["a"]);
        let mut stored = Vec::new();
        mutation().serialize_with_layout_into(&layout(&["a", "b"]), &mut stored);
        let before = DROPPED_COLUMN_CELLS.load(Ordering::Relaxed);
        let sent = rebase_stored(&storage, &stored.into()).unwrap();
        let (sent, _) = Mutation::deserialize_with_layout(&sent, None).unwrap();
        assert_eq!(values(&sent), [(0, b"1".to_vec())]);
        assert!(DROPPED_COLUMN_CELLS.load(Ordering::Relaxed) > before);
    }

    /// A hint file from an older build: replayed as it is.
    #[test]
    fn a_stored_frame_without_a_layout_is_sent_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let storage = engine(dir.path(), &["a", "b"]);
        let frozen = Bytes::from(fixture("mutation_frame_v0_41_12.bin"));
        assert_eq!(rebase_stored(&storage, &frozen).unwrap(), frozen);
    }

    /// An Accord write-set frame lands by name on both passes, and one naming
    /// a column this replica lacks is refused rather than partly applied.
    #[test]
    fn a_write_set_frame_is_renumbered_on_every_pass() {
        let dir = tempfile::tempdir().unwrap();
        let storage = engine(dir.path(), &["a", "aa", "b"]);
        let mut frame = Vec::new();
        mutation().serialize_with_layout_into(&layout(&["a", "b"]), &mut frame);
        let at = Timestamp::synthetic(5_000_000);
        let mut layouts = LocalLayouts::default();
        let first = layouts.decode(&storage, &frame, at).unwrap();
        let again = layouts.decode_again(&frame, at).unwrap();
        for decoded in [first, again] {
            assert_eq!(values(&decoded), [(0, b"1".to_vec()), (2, b"2".to_vec())]);
        }

        let mut unknown = Vec::new();
        mutation().serialize_with_layout_into(&layout(&["a", "zz"]), &mut unknown);
        let refused = LocalLayouts::default().decode(&storage, &unknown, at);
        assert!(matches!(refused, Err(Refusal::Layout(_))), "{refused:?}");
    }

    /// A write ahead of this node's ALTER waits for it.
    #[tokio::test(start_paused = true)]
    async fn a_write_waits_for_the_alter_it_needs() {
        let dir = tempfile::tempdir().unwrap();
        let storage = engine(dir.path(), &["a"]);
        let mut waiting = mutation();
        let sender = layout(&["a", "b"]);
        let alter = async {
            tokio::time::sleep(SCHEMA_ARRIVAL_WAIT / 2).await;
            let id = TableId::new("ks", "t");
            storage
                .update_table_schema(&id, schema(&["a", "b"]))
                .unwrap();
        };
        let write = map_to_local_when_ready(&storage, &mut waiting, Some(&sender));
        let (mapped, ()) = tokio::join!(write, alter);
        mapped.expect("the column arrived in time");
        assert_eq!(values(&waiting), values(&mutation()));
    }
}

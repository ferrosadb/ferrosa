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

//! DETACH DELETE as ONE atomic batch whose size never sits in memory.
//!
//! Deleting a vertex tombstones every physical edge row incident to it, the
//! adjacency entries those edges derive, and the vertex row, all in one atomic
//! batch. An adjacency entry is keyed by (vertex, direction, label, neighbour)
//! without tenant scope, so an entry another scope's live edge still derives
//! must be written back LIVE at `timestamp + 1` instead of tombstoned. Both
//! halves have to commit together: written in chunks, a protected entry at
//! `timestamp + 1` would outrank a later chunk's tombstone at `timestamp`.
//!
//! One statement is one batch, whatever number of vertices it matched
//! (`DetachBatch`, t_94d9dc03). It used to commit one batch per vertex,
//! each built from two full passes over every edge table: a statement over
//! `n` vertices read the edge tables `2n` times, and a failure part way left
//! the vertices already committed deleted. Now the vertices are grouped
//! `TARGETS_PER_SCAN` at a time, each group costs two passes, and nothing is
//! written until the single commit.
//!
//! - **The batch is staged**, not collected: every mutation is serialized into a
//!   [`WriteSetStage`] (resident up to the spill threshold, then on disk) and
//!   committed with [`GraphWrite::write_staged_batch`], which applies the staged
//!   set through the storage engine's atomic batch one mutation at a time.
//! - **Edge tombstones are de-duplicated by an external sort**: an edge between
//!   two deleted vertices in different groups is found by both groups.
//! - **The protect pass is a sort-merge.** Pass 1 records every entry an
//!   incident edge derives (a candidate tombstone); pass 2 records every entry
//!   a live edge touching a group vertex derives at `timestamp + 1` (a possible
//!   protector). All groups' records go into one [`ExternalSorter`] keyed by the
//!   entry, so the merge sees each entry's records together, including a
//!   protector one group recorded for an edge a later group deletes, and decides
//!   it with O(1) state.
//!
//! Each entry is decided as before: a candidate becomes the LAST protector the
//! scan met when one exists, else a tombstone; a protector derived from an edge
//! being deleted does not count; entries no deleted edge derives are untouched.

use super::*;
use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use ferrosa_common::ClusteringComparator;
use ferrosa_storage::external_sort::{ExternalSorter, SpillOrder, SpillRow};
use ferrosa_storage::write_set_stage::WriteSetStage;

/// DETACH DELETE batches whose staged write-set spilled to disk.
static SPILLED_BATCHES: AtomicU64 = AtomicU64::new(0);
/// DETACH DELETE batches built without a spill backend (fully resident).
static IN_MEMORY_BATCHES: AtomicU64 = AtomicU64::new(0);

/// DETACH DELETE batches whose staged write-set spilled to disk (observability).
pub fn detach_delete_spilled_batches() -> u64 {
    SPILLED_BATCHES.load(AtomicOrdering::Relaxed)
}

/// DETACH DELETE batches built with no spill backend configured: the designed,
/// counted in-memory fallback (unit tests, embedded use).
pub fn detach_delete_in_memory_batches() -> u64 {
    IN_MEMORY_BATCHES.load(AtomicOrdering::Relaxed)
}

/// Record kind: an entry an edge being deleted derives (a candidate
/// tombstone). Sorts before [`PROTECTOR`] for the same source row, so a
/// deleted edge's own live derivation is recognised and skipped.
const CANDIDATE: u32 = 0;
/// Record kind: an entry a live edge derives at `timestamp + 1`.
const PROTECTOR: u32 = 1;

/// One record of the protect sort-merge.
#[derive(serde::Serialize, serde::Deserialize)]
struct EntryRecord {
    /// The adjacency entry: keyspace, table, partition key, clustering.
    keyspace: String,
    table: String,
    key: Vec<u8>,
    clustering: Vec<u8>,
    /// The physical edge row it was derived from: edge table, partition key,
    /// clustering. Stored as plain fields so the record serializes without a
    /// nested type.
    source_table: String,
    source_key: Vec<u8>,
    source_clustering: Vec<u8>,
    /// [`CANDIDATE`] or [`PROTECTOR`].
    kind: u32,
    /// Scan order. Among the protectors of one entry the highest wins.
    seq: usize,
    /// A protector's serialized live entry mutation; empty for a candidate.
    entry: Vec<u8>,
}

/// The physical edge row an adjacency entry was derived from.
struct EdgeSource {
    edge_table: String,
    key: Vec<u8>,
    clustering: Vec<u8>,
}

impl EdgeSource {
    /// Take a record's source row out of it.
    fn of(record: EntryRecord) -> Self {
        Self {
            edge_table: record.source_table,
            key: record.source_key,
            clustering: record.source_clustering,
        }
    }

    /// Whether `record` was derived from this edge row.
    fn is_source_of(&self, record: &EntryRecord) -> bool {
        self.edge_table == record.source_table
            && self.key == record.source_key
            && self.clustering == record.source_clustering
    }
}

impl EntryRecord {
    /// Source row order: edge table, then partition key, then clustering by
    /// `grouping` (see [`EntryOrder`]).
    fn compare_source(&self, other: &EntryRecord, grouping: &ClusteringComparator) -> Ordering {
        let edge_table = self.source_table.cmp(&other.source_table);
        if edge_table != Ordering::Equal {
            return edge_table;
        }
        let key = self.source_key.cmp(&other.source_key);
        if key != Ordering::Equal {
            return key;
        }
        grouping.compare(&self.source_clustering, &other.source_clustering)
    }

    fn same_entry(&self, other: &EntryRecord) -> bool {
        self.keyspace == other.keyspace
            && self.table == other.table
            && self.key == other.key
            && self.clustering == other.clustering
    }
}

impl SpillRow for EntryRecord {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.keyspace.capacity()
            + self.table.capacity()
            + self.key.capacity()
            + self.clustering.capacity()
            + self.source_table.capacity()
            + self.source_key.capacity()
            + self.source_clustering.capacity()
            + self.entry.capacity()
    }
}

/// Entry, then source row, then kind, then scan order: a total order, so the
/// merge is deterministic whether or not it spilled.
///
/// The sort only GROUPS records of one entry (and one source row) together;
/// nothing reads rows back in this order. Records of many tables share one
/// sort, so no single table's clustering types apply: clustering keys are
/// compared as opaque values (a `blob` column), whose order is equal exactly
/// when the bytes are equal — all a grouping needs.
#[derive(Clone)]
struct EntryOrder {
    grouping: ClusteringComparator,
}

impl EntryOrder {
    fn new() -> Self {
        Self {
            grouping: ClusteringComparator::from_types(["blob"]),
        }
    }
}

impl SpillOrder<EntryRecord> for EntryOrder {
    fn compare(&self, a: &EntryRecord, b: &EntryRecord) -> Ordering {
        let keyspace = a.keyspace.cmp(&b.keyspace);
        if keyspace != Ordering::Equal {
            return keyspace;
        }
        let table = a.table.cmp(&b.table);
        if table != Ordering::Equal {
            return table;
        }
        let key = a.key.cmp(&b.key);
        if key != Ordering::Equal {
            return key;
        }
        let clustering = self.grouping.compare(&a.clustering, &b.clustering);
        if clustering != Ordering::Equal {
            return clustering;
        }
        let source = a.compare_source(b, &self.grouping);
        if source != Ordering::Equal {
            return source;
        }
        let kind = a.kind.cmp(&b.kind);
        if kind != Ordering::Equal {
            return kind;
        }
        a.seq.cmp(&b.seq)
    }
}

/// Where a DETACH DELETE stages its batch and sorts its records, and how much
/// of each it keeps resident. Holds the temp-dir reservations so they outlive
/// the staged batch they back. The two sorters write run files with the same
/// names, so each has its own directory.
struct DetachSpill {
    _stage_dir: Option<ferrosa_storage::TempSortTableReservation>,
    sort_dirs: Vec<ferrosa_storage::TempSortTableReservation>,
    stage: WriteSetStage,
    sorter: ExternalSorter<EntryRecord, EntryOrder>,
    edge_sorter: ExternalSorter<EdgeRecord, EdgeOrder>,
}

/// Reserve one DETACH DELETE spill directory, failing loud if it cannot.
fn reserve_spill_dir(
    reserver: &dyn crate::executor::spill::SpillReserver,
    label: &str,
) -> Result<ferrosa_storage::TempSortTableReservation> {
    match reserver.reserve(label) {
        Ok(reservation) => Ok(reservation),
        Err(e) => Err(GraphError::Internal(format!(
            "DETACH DELETE spill setup failed: {e}"
        ))),
    }
}

impl DetachSpill {
    fn new(config: &GraphEngineConfig) -> Result<Self> {
        let Some(reserver) = config.spill.as_ref() else {
            let prior = IN_MEMORY_BATCHES.fetch_add(1, AtomicOrdering::Relaxed);
            if prior == 0 {
                tracing::warn!(
                    "graph DETACH DELETE is building its batch in memory: no spill backend \
                     is configured (GraphEngineConfig::spill is None), so it is not bounded \
                     by spill_threshold_bytes. Expected only in unit tests and embedded use; \
                     further occurrences are counted by detach_delete_in_memory_batches()"
                );
            }
            let unused = std::env::temp_dir();
            return Ok(Self {
                _stage_dir: None,
                sort_dirs: Vec::new(),
                stage: WriteSetStage::with_threshold(&unused, u64::MAX),
                sorter: ExternalSorter::new(&unused, EntryOrder::new(), u64::MAX),
                edge_sorter: ExternalSorter::new(unused, EdgeOrder::opaque(), u64::MAX),
            });
        };
        let threshold = config.spill_threshold_bytes;
        let stage_dir = reserve_spill_dir(reserver.as_ref(), "detach-delete-batch")?;
        let sort_dir = reserve_spill_dir(reserver.as_ref(), "detach-delete-entries")?;
        let edge_dir = reserve_spill_dir(reserver.as_ref(), "detach-delete-edges")?;
        Ok(Self {
            stage: WriteSetStage::with_threshold(stage_dir.path(), threshold),
            sorter: ExternalSorter::new(sort_dir.path(), EntryOrder::new(), threshold),
            edge_sorter: ExternalSorter::new(edge_dir.path(), EdgeOrder::opaque(), threshold),
            _stage_dir: Some(stage_dir),
            sort_dirs: vec![sort_dir, edge_dir],
        })
    }

    /// Hand one entry record to the external sorter, which spills it to a
    /// sorted run on disk past the threshold; nothing accumulates here.
    fn record(&mut self, record: EntryRecord) -> Result<()> {
        self.sorter.push(record).map_err(GraphError::Storage)
    }

    /// Hand one incident edge row to the de-duplicating edge sorter.
    fn record_edge(&mut self, record: EdgeRecord) -> Result<()> {
        self.edge_sorter.push(record).map_err(GraphError::Storage)
    }

    /// Serialize one mutation into the staged batch.
    fn stage(&mut self, mutation: &Mutation, buf: &mut Vec<u8>) -> Result<()> {
        buf.clear();
        buf.resize(mutation.serialized_size(), 0);
        mutation.serialize_into(buf);
        self.stage.append(buf).map_err(GraphError::Storage)
    }
}

/// One edge row a DETACH DELETE tombstones. Sorted and de-duplicated before it
/// is staged: an edge between two deleted vertices in different scan groups is
/// found once per group.
#[derive(serde::Serialize, serde::Deserialize)]
struct EdgeRecord {
    keyspace: String,
    table: String,
    key: Vec<u8>,
    clustering: Vec<u8>,
}

impl SpillRow for EdgeRecord {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.keyspace.capacity()
            + self.table.capacity()
            + self.key.capacity()
            + self.clustering.capacity()
    }
}

impl EdgeRecord {
    fn same_row(&self, other: &EdgeRecord) -> bool {
        self.keyspace == other.keyspace
            && self.table == other.table
            && self.key == other.key
            && self.clustering == other.clustering
    }
}

/// An order over the edge row's identity. It only has to group duplicates, so
/// the clustering key is compared as opaque bytes, through the comparator every
/// clustering comparison goes through.
#[derive(Clone)]
struct EdgeOrder {
    clustering: ClusteringComparator,
}

impl EdgeOrder {
    fn opaque() -> Self {
        Self {
            clustering: ClusteringComparator::from_types(["blob"]),
        }
    }
}

impl SpillOrder<EdgeRecord> for EdgeOrder {
    fn compare(&self, a: &EdgeRecord, b: &EdgeRecord) -> Ordering {
        (&a.keyspace, &a.table, &a.key)
            .cmp(&(&b.keyspace, &b.table, &b.key))
            .then_with(|| self.clustering.compare(&a.clustering, &b.clustering))
    }
}

/// How many vertices one pair of edge-table scans serves. A DETACH DELETE of
/// `n` vertices scans every edge table `2 * ceil(n / TARGETS_PER_SCAN)` times
/// instead of `2 * n` times (t_94d9dc03), and holds at most this many targets.
pub(super) const TARGETS_PER_SCAN: usize = 1024;

/// One vertex a DETACH DELETE removes: its exact physical row and the logical
/// id its incident edges name.
pub(super) struct DetachTarget {
    pub(super) table: TableId,
    pub(super) meta: ferrosa_schema::metadata::table::TableMetadata,
    pub(super) key: DecoratedKey,
    pub(super) clustering: Vec<u8>,
    pub(super) logical_key: DecoratedKey,
}

impl DetachTarget {
    fn as_delete_target(&self) -> VertexDeleteTarget<'_> {
        VertexDeleteTarget {
            table: &self.table,
            meta: &self.meta,
            key: &self.key,
            clustering: &self.clustering,
            logical_key: &self.logical_key,
        }
    }
}

/// The targets of one scan, indexed by logical id. Several physical vertices
/// can share a logical id (one per scope); each candidate is confirmed exactly.
#[derive(Default)]
struct ScanGroup {
    targets: Vec<DetachTarget>,
    by_logical: HashMap<Vec<u8>, Vec<usize>>,
}

impl ScanGroup {
    fn push(&mut self, target: DetachTarget) {
        self.by_logical
            .entry(target.logical_key.key.as_bytes().to_vec())
            .or_default()
            .push(self.targets.len());
        self.targets.push(target);
    }

    fn len(&self) -> usize {
        self.targets.len()
    }

    fn names(&self, logical_id: &[u8]) -> bool {
        self.by_logical.contains_key(logical_id)
    }

    /// Whether the physical edge `row` is incident to one of these targets.
    async fn incident(
        &self,
        write_path: &dyn GraphWrite,
        schema: &Schema,
        edge: &ferrosa_schema::metadata::table::TableMetadata,
        partition: &ferrosa_sstable::types::Partition,
        row: &Row,
    ) -> Result<bool> {
        for endpoint in ["graph.source", "graph.target"] {
            let Some(column) = edge.extensions.get(endpoint) else {
                continue;
            };
            let Some(id) =
                extract_column_bytes_from_row(edge, partition.key.key.as_bytes(), row, column)
            else {
                continue;
            };
            let Some(candidates) = self.by_logical.get(id.as_ref()) else {
                continue;
            };
            for &idx in candidates {
                let target = self.targets[idx].as_delete_target();
                if edge_is_incident(write_path, schema, &target, edge, partition, row).await? {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

/// A DETACH DELETE of every vertex one statement matched, built as ONE atomic
/// batch: nothing is written until [`DetachBatch::commit`], so a statement
/// that fails or times out part way leaves no vertex deleted (t_94d9dc03).
///
/// Targets are grouped [`TARGETS_PER_SCAN`] at a time; each group costs one
/// pass over every edge table for its incident edges and one for the live
/// edges that protect shared adjacency entries. Entry records of every group
/// go to one sorter and are decided once, at commit, so a protector edge that
/// a later group deletes is recognised as deleted.
pub(super) struct DetachBatch<'a> {
    write_path: &'a dyn GraphWrite,
    schema: &'a Schema,
    edges: Vec<ferrosa_schema::metadata::table::TableMetadata>,
    timestamp: i64,
    spill: DetachSpill,
    group: ScanGroup,
    buf: Vec<u8>,
    seq: usize,
}

impl<'a> DetachBatch<'a> {
    pub(super) fn new(
        write_path: &'a dyn GraphWrite,
        schema: &'a Schema,
        keyspace: &str,
        timestamp: i64,
        config: &GraphEngineConfig,
    ) -> Result<Self> {
        Ok(Self {
            write_path,
            schema,
            edges: graph_edge_tables(schema, keyspace),
            timestamp,
            spill: DetachSpill::new(config)?,
            group: ScanGroup::default(),
            buf: Vec::new(),
            seq: 0,
        })
    }

    /// Add one vertex: stage its tombstone now, its edges with its group.
    pub(super) async fn add(&mut self, target: DetachTarget) -> Result<()> {
        let vertex = tombstone_mutation(
            &target.table.keyspace,
            &target.table.table,
            &target.key,
            Some(target.clustering.clone()),
            self.timestamp,
        );
        self.spill.stage(&vertex, &mut self.buf)?;
        self.group.push(target);
        if self.group.len() >= TARGETS_PER_SCAN {
            self.scan_group().await?;
        }
        Ok(())
    }

    async fn scan_group(&mut self) -> Result<()> {
        if self.group.targets.is_empty() {
            return Ok(());
        }
        let group = std::mem::take(&mut self.group);
        self.stage_incident_edges(&group).await?;
        self.record_protectors(&group).await?;
        Ok(())
    }

    /// Stream every edge table; record each physical row incident to the
    /// group as an edge to tombstone, and the entries it derives as candidates.
    async fn stage_incident_edges(&mut self, group: &ScanGroup) -> Result<()> {
        for edge in &self.edges {
            let table = TableId::new(&edge.keyspace, &edge.name);
            let mut partitions = self.write_path.range_read_stream_all(&table, 0).await?;
            while let Some(partition) = partitions.next().await {
                let partition = partition?;
                if is_partition_dead(&partition) {
                    continue;
                }
                for row in &partition.rows {
                    if crate::adjacency::schema::row_is_deleted(row)
                        || !group
                            .incident(self.write_path, self.schema, edge, &partition, row)
                            .await?
                    {
                        continue;
                    }
                    let source = EdgeSource {
                        edge_table: edge.name.clone(),
                        key: partition.key.key.as_bytes().to_vec(),
                        clustering: row.clustering.clone(),
                    };
                    let derived = derive_adjacency_row_mutations(
                        self.schema,
                        &table,
                        &partition.key,
                        row,
                        None,
                        self.timestamp,
                    );
                    for entry in derived {
                        let record =
                            entry_record(&entry, &source, CANDIDATE, self.seq, Vec::new())?;
                        self.spill.record(record)?;
                    }
                    self.seq += 1;
                    self.spill.record_edge(EdgeRecord {
                        keyspace: edge.keyspace.clone(),
                        table: edge.name.clone(),
                        key: source.key,
                        clustering: source.clustering,
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Stream every edge table again and record, as protectors, the entries
    /// each live row touching a group target's logical id derives at
    /// `timestamp + 1`. Only such a row can derive a candidate entry: an entry
    /// names both endpoints, and every candidate has a target as one of them.
    async fn record_protectors(&mut self, group: &ScanGroup) -> Result<()> {
        let restore_at = self.timestamp.saturating_add(1);
        for edge in &self.edges {
            let table = TableId::new(&edge.keyspace, &edge.name);
            let mut partitions = self.write_path.range_read_stream_all(&table, 0).await?;
            while let Some(partition) = partitions.next().await {
                let partition = partition?;
                if is_partition_dead(&partition) {
                    continue;
                }
                for row in &partition.rows {
                    if crate::adjacency::schema::row_is_deleted(row) {
                        continue;
                    }
                    let entries = derive_adjacency_row_mutations(
                        self.schema,
                        &table,
                        &partition.key,
                        row,
                        None,
                        restore_at,
                    );
                    if !entries.iter().any(|e| group.names(e.key.key.as_bytes())) {
                        continue;
                    }
                    let source = EdgeSource {
                        edge_table: edge.name.clone(),
                        key: partition.key.key.as_bytes().to_vec(),
                        clustering: row.clustering.clone(),
                    };
                    for entry in entries {
                        // The record owns its encoded entry: it may outlive
                        // this loop in a sorted run on disk.
                        let mut payload = Vec::new();
                        entry
                            .serialize_planned_into(&mut payload)
                            .map_err(GraphError::Storage)?;
                        let record = entry_record(&entry, &source, PROTECTOR, self.seq, payload)?;
                        self.spill.record(record)?;
                    }
                    self.seq += 1;
                }
            }
        }
        Ok(())
    }

    /// Scan the last group, stage the de-duplicated edge tombstones and the
    /// decided adjacency entries, and commit everything as one atomic batch.
    /// Returns the number of distinct edges deleted.
    pub(super) async fn commit(mut self, strategy: &ReplicationStrategy) -> Result<usize> {
        self.scan_group().await?;
        let DetachSpill {
            _stage_dir: stage_dir,
            sort_dirs,
            mut stage,
            sorter,
            edge_sorter,
        } = self.spill;
        let edges_deleted = stage_distinct_edges(edge_sorter, self.timestamp, &mut stage)?;
        stage_decided_entries(sorter, self.timestamp, &mut stage, &mut self.buf)?;
        drop(sort_dirs);
        let batch = stage.finish().map_err(GraphError::Storage)?;
        if batch.spilled_to_disk() {
            SPILLED_BATCHES.fetch_add(1, AtomicOrdering::Relaxed);
        }
        self.write_path
            .write_staged_batch(
                batch,
                graph_write_consistency(),
                strategy.replication_factor(),
            )
            .await
            .map_err(GraphError::Storage)?;
        drop(stage_dir);
        Ok(edges_deleted)
    }
}

/// Stage one tombstone per distinct edge row; returns how many.
fn stage_distinct_edges(
    sorter: ExternalSorter<EdgeRecord, EdgeOrder>,
    timestamp: i64,
    stage: &mut WriteSetStage,
) -> Result<usize> {
    let mut previous: Option<EdgeRecord> = None;
    let mut buf = Vec::new();
    let mut staged = 0usize;
    for record in sorter.finish().map_err(GraphError::Storage)? {
        let record = record.map_err(GraphError::Storage)?;
        if previous.as_ref().is_some_and(|p| p.same_row(&record)) {
            continue;
        }
        let tombstone = tombstone_mutation(
            &record.keyspace,
            &record.table,
            &DecoratedKey::new(PartitionKey::new(record.key.clone())),
            Some(record.clustering.clone()),
            timestamp,
        );
        tombstone
            .serialize_planned_into(&mut buf)
            .map_err(GraphError::Storage)?;
        stage.append(&buf).map_err(GraphError::Storage)?;
        staged += 1;
        previous = Some(record);
    }
    Ok(staged)
}

fn entry_record(
    entry: &Mutation,
    source: &EdgeSource,
    kind: u32,
    seq: usize,
    payload: Vec<u8>,
) -> Result<EntryRecord> {
    let [row] = entry.rows.as_slice() else {
        return Err(GraphError::Internal(format!(
            "adjacency derivation produced {} rows for one entry; expected exactly one",
            entry.rows.len()
        )));
    };
    Ok(EntryRecord {
        keyspace: entry.keyspace.to_string(),
        table: entry.table.to_string(),
        key: entry.key.key.as_bytes().to_vec(),
        clustering: row.clustering.clone(),
        source_table: source.edge_table.clone(),
        source_key: source.key.clone(),
        source_clustering: source.clustering.clone(),
        kind,
        seq,
        entry: payload,
    })
}

/// What the merge has seen of the entry it is on.
struct EntryDecision {
    first: EntryRecord,
    has_candidate: bool,
    /// The protector with the highest scan order whose source edge is not
    /// being deleted.
    best: Option<EntryRecord>,
    /// Source of the last candidate seen; that edge's own protector record
    /// follows it immediately and does not count.
    deleted_source: Option<EdgeSource>,
}

impl EntryDecision {
    fn new(record: EntryRecord) -> Self {
        let mut decision = Self {
            first: EntryRecord {
                keyspace: record.keyspace.clone(),
                table: record.table.clone(),
                key: record.key.clone(),
                clustering: record.clustering.clone(),
                source_table: String::new(),
                source_key: Vec::new(),
                source_clustering: Vec::new(),
                kind: CANDIDATE,
                seq: 0,
                entry: Vec::new(),
            },
            has_candidate: false,
            best: None,
            deleted_source: None,
        };
        decision.observe(record);
        decision
    }

    fn observe(&mut self, record: EntryRecord) {
        if record.kind == CANDIDATE {
            self.has_candidate = true;
            self.deleted_source = Some(EdgeSource::of(record));
            return;
        }
        if let Some(deleted) = &self.deleted_source {
            if deleted.is_source_of(&record) {
                return;
            }
        }
        let newer = match &self.best {
            Some(best) => record.seq > best.seq,
            None => true,
        };
        if newer {
            self.best = Some(record);
        }
    }

    /// Stage the decided entry: the winning protector, else a tombstone. An
    /// entry no deleted edge derives is left alone.
    fn stage(self, timestamp: i64, stage: &mut WriteSetStage, buf: &mut Vec<u8>) -> Result<()> {
        if !self.has_candidate {
            return Ok(());
        }
        if let Some(best) = self.best {
            return stage.append(&best.entry).map_err(GraphError::Storage);
        }
        let tombstone = tombstone_mutation(
            &self.first.keyspace,
            &self.first.table,
            &DecoratedKey::new(PartitionKey::new(self.first.key)),
            Some(self.first.clustering),
            timestamp,
        );
        tombstone
            .serialize_planned_into(buf)
            .map_err(GraphError::Storage)?;
        stage.append(buf).map_err(GraphError::Storage)
    }
}

/// Merge the sorted entry records and stage one decided mutation per
/// candidate entry.
fn stage_decided_entries(
    sorter: ExternalSorter<EntryRecord, EntryOrder>,
    timestamp: i64,
    stage: &mut WriteSetStage,
    buf: &mut Vec<u8>,
) -> Result<()> {
    let mut current: Option<EntryDecision> = None;
    for record in sorter.finish().map_err(GraphError::Storage)? {
        let record = record.map_err(GraphError::Storage)?;
        match &mut current {
            Some(decision) if decision.first.same_entry(&record) => decision.observe(record),
            _ => {
                if let Some(done) = current.replace(EntryDecision::new(record)) {
                    done.stage(timestamp, stage, buf)?;
                }
            }
        }
    }
    if let Some(done) = current {
        done.stage(timestamp, stage, buf)?;
    }
    Ok(())
}

/// Resolve one matched vertex row to a [`DetachTarget`]; `None` when the row
/// no longer exists (nothing of it is left to delete).
pub(super) async fn detach_target(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    table: &TableId,
    key: DecoratedKey,
    clustering: Vec<u8>,
) -> Result<Option<DetachTarget>> {
    let meta = table_metadata_for(Some(schema), &table.keyspace, &table.table)
        .ok_or_else(|| GraphError::Validation("DETACH DELETE vertex metadata is missing".into()))?;
    let Some(logical_key) =
        read_vertex_endpoint(write_path, &meta, table, &key, &clustering).await?
    else {
        return Ok(None);
    };
    Ok(Some(DetachTarget {
        table: table.clone(),
        meta,
        key,
        clustering,
        logical_key,
    }))
}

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

//! Background index build scheduler.
//!
//! [`IndexBuildScheduler`] receives [`IndexBuildJob`]s via an mpsc channel and
//! processes them on N worker threads, following the same pattern as
//! `CompactionExecutor`.
//!
//! Workers currently only update the [`IndexStateTracker`] — actual SSTable
//! reading and index building will be wired in a later task.

// index build scheduling (background).
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use parking_lot::Mutex;

use super::tracker::IndexStateTracker;
use ferrosa_index::IndexType;

/// Priority for an index build job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildPriority {
    /// Normal priority — triggered by flush or compaction.
    Normal,
    /// High priority — eager build on flush/compaction completion.
    /// Keeps MemtableIndex (Layer 4) bounded to 0-1 entries in steady state.
    High,
    /// Initial build — the index was just created and needs a full build.
    Initial,
}

/// Reference to one clustering-key component of a table (t_430c4188).
///
/// An index on a CLUSTERING column cannot be built from `row.cells` — the
/// value lives inside the row's composite clustering-key bytes. The builder
/// needs both the component's index and the table's total clustering-column
/// count to split the composite encoding correctly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct ClusteringComponentRef {
    /// Zero-based index of the component within the clustering key.
    pub component: usize,
    /// Total number of clustering columns in the table.
    pub total: usize,
}

/// Where a PARTITION-KEY column's value lives, for the index builder.
///
/// The partition-key twin of [`ClusteringComponentRef`], and it exists for the
/// same reason: an index on a partition-key column cannot be built from
/// `row.cells`, because the value is encoded in the partition key rather than
/// stored as a cell. The builder needs the component's index and the table's
/// total partition-key column count to split the composite encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct PartitionKeyComponentRef {
    /// Zero-based index of the component within the partition key.
    pub component: usize,
    /// Total number of partition-key columns in the table.
    pub total: usize,
}

/// A job to build an index for a single SSTable.
#[derive(Debug, Clone)]
pub struct IndexBuildJob {
    /// SSTable to index.
    pub sstable_id: String,
    /// Name of the index to build.
    pub index_name: String,
    /// Type of the index.
    pub index_type: IndexType,
    /// (keyspace, table) the index belongs to.
    pub table: (String, String),
    /// Build priority.
    pub priority: BuildPriority,
    /// When this job was enqueued.
    pub enqueued_at: Instant,
    /// Column position within the row to index.
    pub column_position: usize,
    /// `Some` when the indexed column is a CLUSTERING column: the value is
    /// extracted from the row's clustering-key bytes at this component instead
    /// of from the cell at `column_position` (which is ignored). `None` for
    /// regular/static-column indexes (t_430c4188).
    pub clustering_source: Option<ClusteringComponentRef>,
    /// `Some` when the indexed column is a PARTITION-KEY column: the value is
    /// extracted from the partition key at this component instead of from the
    /// cell at `column_position` (which is ignored). Mutually exclusive with
    /// `clustering_source` — a column cannot be in both halves of the key.
    pub partition_key_source: Option<PartitionKeyComponentRef>,
    /// Partial-index predicate. `Some` only for [`IndexType::Filtered`] jobs:
    /// the build skips any row whose filter-column cell does not satisfy this
    /// predicate, so the sidecar holds only matching rows. `None` for every
    /// other index type (the whole-column index).
    pub filter_predicate: Option<ferrosa_index::FilterPredicate>,
    /// The table's clustering column types, in key order (marshal or CQL
    /// spellings): the built sidecar's postings are sorted in the
    /// [`PostingOrder`](crate::index::PostingOrder) they define, so an index
    /// read returns rows in typed clustering order (t_81752c74). Empty for a
    /// table without clustering columns.
    pub clustering_types: Vec<String>,
}

impl IndexBuildJob {
    /// The order the built sidecar's postings must be in.
    pub fn posting_order(&self) -> crate::index::PostingOrder {
        crate::index::PostingOrder::new(&ferrosa_common::ClusteringComparator::from_types(
            &self.clustering_types,
        ))
    }
}

/// Strategy for executing index builds.
///
/// The default implementation is [`LocalBackend`], which reads the SSTable
/// from local disk and produces sidecar entries in-process. Future
/// implementations can offload builds to remote nodes or external workers
/// by sending the SSTable's S3 path and index metadata over the network.
///
/// The trait is synchronous because the scheduler runs on dedicated OS
/// threads with a blocking mpsc channel (same pattern as `CompactionExecutor`).
pub trait IndexBuildBackend: Send + Sync {
    /// Build index entries for the given job.
    ///
    /// Returns sidecar entries on success, or a human-readable error string
    /// on failure. Failures are recorded in the `IndexStateTracker` but do
    /// not block compaction.
    fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String>;

    /// [`Self::build`] with a typed error, which the scheduler records so the
    /// tracker can tell an unavailable evicted generation from a failed build.
    /// The default wraps `build`'s message as [`BuildError::Failed`].
    fn build_typed(
        &self,
        job: &IndexBuildJob,
    ) -> std::result::Result<IndexBuildResult, BuildError> {
        self.build(job).map_err(BuildError::Failed)
    }
}

/// Why an index build failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuildError {
    /// The generation is evicted and its object-store copy cannot be read
    /// (deleted, or no registered store owns it). Retrying cannot help until
    /// the object is restored.
    EvictedUnavailable {
        /// The generation.
        sstable_id: String,
        /// What was found missing.
        detail: String,
    },
    /// Any other failure, as a human-readable message.
    Failed(String),
}

impl BuildError {
    /// The tracker's classification of this failure.
    #[must_use]
    pub fn kind(&self) -> crate::index::BuildFailureKind {
        match self {
            Self::EvictedUnavailable { .. } => crate::index::BuildFailureKind::EvictedUnavailable,
            Self::Failed(_) => crate::index::BuildFailureKind::Build,
        }
    }
}

impl From<String> for BuildError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl std::fmt::Display for BuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EvictedUnavailable { sstable_id, detail } => write!(
                f,
                "evicted generation {sstable_id} is unavailable from the object store: {detail}"
            ),
            Self::Failed(message) => f.write_str(message),
        }
    }
}

/// Result of a completed index build for a single SSTable.
///
/// Contains the sidecar entries produced by the backend for each index.
/// The scheduler uses this to write sidecar files and update the tracker.
#[derive(Debug, Clone)]
pub struct IndexBuildResult {
    /// SSTable that was indexed.
    pub sstable_id: String,
    /// Type of the index that was built. Lets the scheduler and reader
    /// selection stay type-correct after the build completes.
    pub index_type: IndexType,
    /// Per-index sidecar entries: index_name -> [(key, position)].
    pub sidecar_entries:
        HashMap<String, Vec<(ferrosa_index::IndexKey, ferrosa_index::RowPosition)>>,
    /// How long the build took.
    pub build_duration: std::time::Duration,
    /// If true, sidecar files were already written to S3 by the backend
    /// (e.g. `RemoteBackend`). The scheduler should skip local
    /// `SidecarWriter::write()`.
    pub sidecar_written_to_s3: bool,
    /// Object-backed artifacts already uploaded by the backend and validated
    /// for manifest publication.
    pub artifact_manifest_entries: Vec<crate::index::ArtifactManifestEntry>,
}

/// Default backend that builds indexes in-process from local SSTable files.
///
/// Reads the SSTable from `data_dir/{sstable_id}-Data.db`,
/// iterates all rows, and produces sidecar entries for each index.
pub struct LocalBackend {
    /// Root data directory where SSTable files live.
    data_dir: PathBuf,
}

impl LocalBackend {
    /// Create a new `LocalBackend` rooted at the given data directory.
    pub fn new(data_dir: PathBuf) -> Self {
        Self { data_dir }
    }
}

fn table_path_component(job: &IndexBuildJob) -> String {
    format!("{}.{}", job.table.0, job.table.1)
}

fn table_data_dir(data_dir: &Path, job: &IndexBuildJob) -> PathBuf {
    data_dir.join("sstables").join(table_path_component(job))
}

fn sstable_component_path(data_dir: &Path, job: &IndexBuildJob, component: &str) -> PathBuf {
    let gen = &job.sstable_id;
    let flat = data_dir.join(format!("{gen}-{component}"));
    if flat.exists() {
        return flat;
    }

    let table_dir = table_data_dir(data_dir, job);
    let nested = table_dir.join(gen).join(format!("{gen}-{component}"));
    if nested.exists() {
        return nested;
    }

    let table_flat = table_dir.join(format!("{gen}-{component}"));
    if table_flat.exists() {
        return table_flat;
    }

    let table_dir_without_sstables = data_dir.join(table_path_component(job));
    let alternate_nested = table_dir_without_sstables
        .join(gen)
        .join(format!("{gen}-{component}"));
    if alternate_nested.exists() {
        return alternate_nested;
    }

    let alternate_flat = table_dir_without_sstables.join(format!("{gen}-{component}"));
    if alternate_flat.exists() {
        return alternate_flat;
    }

    table_flat
}

pub(crate) fn sidecar_output_dir(data_dir: &Path, job: &IndexBuildJob) -> PathBuf {
    let gen = &job.sstable_id;
    let flat_data = data_dir.join(format!("{gen}-Data.db"));
    if flat_data.exists() {
        return data_dir.to_path_buf();
    }

    let table_dir = table_data_dir(data_dir, job);
    let nested_data = table_dir.join(gen).join(format!("{gen}-Data.db"));
    if nested_data.exists() {
        return table_dir.join(gen);
    }

    let table_flat_data = table_dir.join(format!("{gen}-Data.db"));
    if table_flat_data.exists() {
        return table_dir;
    }

    let alternate_table_dir = data_dir.join(table_path_component(job));
    let alternate_nested_data = alternate_table_dir.join(gen).join(format!("{gen}-Data.db"));
    if alternate_nested_data.exists() {
        return alternate_table_dir.join(gen);
    }

    let alternate_flat_data = alternate_table_dir.join(format!("{gen}-Data.db"));
    if alternate_flat_data.exists() {
        return alternate_table_dir;
    }

    if table_dir.exists() {
        table_dir
    } else {
        data_dir.to_path_buf()
    }
}

/// Encode a raw cell value into a sidecar key according to the index type.
///
/// `BTree`/`Hash`/`Composite`/`Filtered` use the raw value verbatim.
/// `Phonetic` returns the metaphone code of the UTF-8 text; non-UTF-8 or
/// empty-code values yield `None` (the row is skipped). `Vector`/`FullText`
/// are flush-built and must never reach this path.
pub(crate) fn encode_index_key(
    index_type: IndexType,
    value: &[u8],
) -> std::result::Result<Option<ferrosa_index::IndexKey>, String> {
    use ferrosa_index::phonetic::metaphone::MetaphoneEncoder;
    use ferrosa_index::phonetic::PhoneticEncoder;
    use ferrosa_index::IndexKey;

    match index_type {
        IndexType::BTree | IndexType::Hash | IndexType::Composite | IndexType::Filtered => {
            Ok(Some(IndexKey(value.to_vec())))
        }
        IndexType::Phonetic => {
            let text = match std::str::from_utf8(value) {
                Ok(t) => t,
                Err(_) => return Ok(None),
            };
            if text.is_empty() {
                return Ok(None);
            }
            let code = MetaphoneEncoder.encode(text);
            if code.is_empty() {
                Ok(None)
            } else {
                Ok(Some(IndexKey(code.into_bytes())))
            }
        }
        IndexType::Geo => match decode_geo_point(value) {
            Some((lat, lon)) => Ok(Some(IndexKey(
                ferrosa_index::geo::cell_id_key(lat, lon).to_vec(),
            ))),
            None => Ok(None),
        },
        IndexType::Vector | IndexType::FullText => Err(format!(
            "{index_type:?} indexes are flush-built and must not be scheduler-built"
        )),
    }
}

/// Decode a CQL `frozen<tuple<double,double>>` cell into `(lat, lon)`.
///
/// The wire layout is two elements, each `[i32 big-endian length][value]`.
/// A geo point therefore is `[0,0,0,8][8-byte f64 lat][0,0,0,8][8-byte f64 lon]`.
/// Returns `None` (skip the row) if the bytes are not a well-formed pair of
/// f64s rather than guessing — a malformed point must not silently index to a
/// wrong cell.
pub(crate) fn decode_geo_point(value: &[u8]) -> Option<(f64, f64)> {
    let lat = read_tuple_f64(value, 0)?;
    let lon = read_tuple_f64(value, 12)?;
    Some((lat, lon))
}

/// Read the f64 element at byte `at` of a CQL tuple body (4-byte length prefix
/// followed by an 8-byte big-endian f64).
fn read_tuple_f64(value: &[u8], at: usize) -> Option<f64> {
    let len_end = at.checked_add(4)?;
    let body_end = len_end.checked_add(8)?;
    if value.len() < body_end {
        return None;
    }
    let len = i32::from_be_bytes(value[at..len_end].try_into().ok()?);
    if len != 8 {
        return None;
    }
    let bytes: [u8; 8] = value[len_end..body_end].try_into().ok()?;
    Some(f64::from_be_bytes(bytes))
}

/// Open generation `job.sstable_id`'s `Data.db` for a build, classifying the
/// generation first (D7, outage 2026-10-10). An evicted generation is read by
/// ranged reads, exactly as a query opens it: its small index components are
/// fetched and `Data.db` stays in the object store. Opening the evicted
/// `Data.db` path directly failed every backfill with `No such file or
/// directory`. A generation whose object is gone is
/// [`BuildError::EvictedUnavailable`].
fn open_build_data(
    data_dir: &Path,
    job: &IndexBuildJob,
) -> std::result::Result<ferrosa_sstable::io::FileReadAt, BuildError> {
    use crate::index::orphan::GenerationState;
    use ferrosa_sstable::io::FileReadAt;

    let gen = &job.sstable_id;
    let data_path = sstable_component_path(data_dir, job, "Data.db");
    let dir = data_path
        .parent()
        .expect("an SSTable component path always has a directory");
    let marker = crate::engine::StorageEngine::evicted_marker_path(
        crate::flush::eviction_marker_dir(dir, gen),
        gen,
    );
    let state = GenerationState::from_files(
        data_path.exists(),
        marker.exists(),
        dir.join(format!("{gen}-TOC.txt")).exists(),
    );
    if state != GenerationState::Evicted {
        return FileReadAt::open(&data_path)
            .map_err(|e| BuildError::Failed(format!("open data: {e}")));
    }
    match crate::flush::prepare_evicted_for_query(dir, gen) {
        Ok(true) => Ok(FileReadAt::open_evicted(&data_path)),
        Ok(false) => Err(BuildError::EvictedUnavailable {
            sstable_id: gen.clone(),
            detail: format!(
                "{} is evicted (marker {}) but no object store serves it: its object is \
                 missing or no store owns this path",
                data_path.display(),
                marker.display()
            ),
        }),
        Err(e) => Err(BuildError::Failed(format!(
            "prepare evicted generation {gen} for a ranged read: {e}"
        ))),
    }
}

impl IndexBuildBackend for LocalBackend {
    fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
        self.build_typed(job).map_err(|e| e.to_string())
    }

    fn build_typed(
        &self,
        job: &IndexBuildJob,
    ) -> std::result::Result<IndexBuildResult, BuildError> {
        self.build_local(job)
    }
}

impl LocalBackend {
    fn build_local(
        &self,
        job: &IndexBuildJob,
    ) -> std::result::Result<IndexBuildResult, BuildError> {
        use ferrosa_index::RowPosition;
        use ferrosa_sstable::io::FileReadAt;
        use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};

        let start = Instant::now();

        // Vector and FullText indexes are built on the flush path, not by the
        // scheduler. Skip them here so no garbage sidecar is produced.
        if matches!(job.index_type, IndexType::Vector | IndexType::FullText) {
            return Ok(IndexBuildResult {
                sstable_id: job.sstable_id.clone(),
                index_type: job.index_type,
                sidecar_entries: HashMap::new(),
                build_duration: start.elapsed(),
                sidecar_written_to_s3: false,
                artifact_manifest_entries: Vec::new(),
            });
        }

        // Open SSTable components. `Data.db` first: for an evicted generation
        // this also fetches the index components the opens below read.
        let data = open_build_data(&self.data_dir, job)?;
        let partitions_file =
            FileReadAt::open(sstable_component_path(&self.data_dir, job, "Partitions.db"))
                .map_err(|e| format!("open partitions: {e}"))?;
        let rows_file = FileReadAt::open(sstable_component_path(&self.data_dir, job, "Rows.db"))
            .map_err(|e| format!("open rows: {e}"))?;
        let filter = std::fs::read(sstable_component_path(&self.data_dir, job, "Filter.db"))
            .map_err(|e| format!("read filter: {e}"))?;
        let statistics =
            std::fs::read(sstable_component_path(&self.data_dir, job, "Statistics.db"))
                .map_err(|e| format!("read statistics: {e}"))?;
        let compression_info = std::fs::read(sstable_component_path(
            &self.data_dir,
            job,
            "CompressionInfo.db",
        ))
        .ok();

        let is_compressed = compression_info.is_some();
        let mut reader = SSTableReader::open(SSTableComponents {
            data,
            partitions: partitions_file,
            rows: rows_file,
            filter,
            compression_info,
            statistics,
        })
        .map_err(|e| format!("open sstable: {e}"))?;

        // Digest.crc32/CRC.db, when present, so per-chunk CRC.db verification
        // on uncompressed reads runs during index building too, instead of
        // silently opting out (T-012; this call site previously never loaded
        // them). Tolerant of either being absent -- an SSTable written before
        // T-011 has neither, and must keep building indexes.
        let digest_path = sstable_component_path(&self.data_dir, job, "Digest.crc32");
        let crc_path = sstable_component_path(&self.data_dir, job, "CRC.db");
        ferrosa_sstable::reader::load_checksums_if_present(
            &mut reader,
            &job.sstable_id,
            Some(&digest_path),
            if is_compressed { None } else { Some(&crc_path) },
        );

        // Stream partitions one at a time rather than materializing the whole
        // SSTable. A full partition Vec would hold every decoded partition —
        // all cell values of all columns — in memory at once; on a large
        // SSTable that is an OOM hazard. `partitions_iter()` keeps a single
        // partition live plus the (much smaller) extracted index entries:
        // O(1) memory for uncompressed SSTables, O(decompressed chunk) for
        // compressed, independent of partition count. The index `entries` Vec
        // is inherently O(indexed rows) — a sidecar must index every row, so it
        // is not capped here (dropping entries would silently corrupt the
        // index); the win is not holding the full row payloads alongside it.
        // Reconciliation counters (see `orphan::ScanTally`): the partition
        // count the writer recorded, read BEFORE the iterator borrows the
        // reader, against what the walk below actually reads.
        let partitions_declared = reader.key_count();
        let mut partitions_scanned: u64 = 0;
        let mut partitions_to_index: u64 = 0;
        let mut iter = reader
            .partitions_iter()
            .map_err(|e| format!("open partition iterator: {e}"))?;

        let mut entries: Vec<(ferrosa_index::IndexKey, RowPosition)> = Vec::new();

        while let Some(partition) = iter
            .next_partition()
            .map_err(|e| format!("read partition: {e}"))?
        {
            partitions_scanned += 1;
            let pk_bytes = partition.key.key.as_bytes().to_vec();
            let mut counted_for_index = false;
            for row in &partition.rows {
                // Partial (filtered) index: skip rows that do not satisfy the
                // predicate. For a multi-column conjunction, EVERY clause's
                // column must be present (live) and satisfy its comparison. The
                // sidecar must hold ONLY matching rows so the read path (a plain
                // btree point/range lookup) returns the partial result set.
                // `evaluate_predicate_row` is the shared source of truth with the
                // memtable write path, so sidecar and memtable agree.
                if let Some(predicate) = job.filter_predicate.as_ref() {
                    let matches = ferrosa_index::evaluate_predicate_row(predicate, |col_pos| {
                        row.cells
                            .iter()
                            .find(|(pos, _)| *pos as usize == col_pos)
                            .and_then(|(_, c)| c.value.as_deref())
                    });
                    if !matches {
                        continue;
                    }
                }

                // A partition-key index owes this partition exactly one entry
                // once a row passes the predicate (see `ScanTally`).
                if job.partition_key_source.is_some() && !counted_for_index {
                    counted_for_index = true;
                    partitions_to_index += 1;
                }

                // Extract the indexed value: a clustering-column index reads
                // its component out of the composite clustering-key bytes
                // (t_430c4188); a regular/static index reads the cell at the
                // declared column position.
                let value_owned: Option<ferrosa_common::CellBytes> =
                    match (job.clustering_source, job.partition_key_source) {
                        (Some(src), _) => {
                            ferrosa_row_bridge::decode_clustering(&row.clustering, src.total)
                                .into_iter()
                                .nth(src.component)
                                .map(Into::into)
                        }
                        // A partition-key index: every row in this partition shares
                        // the same value, decoded once from the key.
                        (None, Some(src)) => {
                            ferrosa_row_bridge::decode_pk(&partition.key, src.total)
                                .into_iter()
                                .nth(src.component)
                                .map(Into::into)
                        }
                        (None, None) => row
                            .cells
                            .iter()
                            .find(|(pos, _)| *pos == job.column_position as u16)
                            .and_then(|(_, cell)| cell.value.clone()),
                    };
                if let Some(ref value) = value_owned {
                    if let Some(key) = encode_index_key(job.index_type, value)? {
                        // A partition-key index names the PARTITION: every row
                        // shares the value, so one (pk, []) posting covers them
                        // and the read streams the partition instead of
                        // point-reading each row (t_c5bccc65).
                        let clustering_key = if job.partition_key_source.is_some() {
                            Vec::new()
                        } else {
                            row.clustering.clone()
                        };
                        entries.push((
                            key,
                            RowPosition {
                                partition_key: pk_bytes.clone(),
                                clustering_key,
                            },
                        ));
                    }
                }
                if job.partition_key_source.is_some() {
                    break;
                }
            }
        }

        // Reconcile before handing the entries over: a build that read fewer
        // partitions than the SSTable declares, or indexed fewer than it owed,
        // is a failed build, not a smaller index.
        crate::index::orphan::ScanTally {
            partitions_declared,
            partitions_scanned,
            entries_expected: job
                .partition_key_source
                .is_some()
                .then_some(partitions_to_index),
            entries_indexed: entries.len() as u64,
        }
        .verify()
        .map_err(|e| format!("{e} (sstable {})", job.sstable_id))?;

        let mut sidecar_entries = HashMap::new();
        if !entries.is_empty() {
            sidecar_entries.insert(job.index_name.clone(), entries);
        }

        Ok(IndexBuildResult {
            sstable_id: job.sstable_id.clone(),
            index_type: job.index_type,
            sidecar_entries,
            build_duration: start.elapsed(),
            sidecar_written_to_s3: false,
            artifact_manifest_entries: Vec::new(),
        })
    }
}

/// Callback invoked after each index build job completes successfully.
pub type BuildCompleteCallback = Box<dyn Fn(&IndexBuildJob) + Send + Sync>;

/// Installs a sidecar the scheduler just wrote into the owning table's live
/// view: `(job, index_name, path)`. The scheduler calls it BEFORE marking the
/// SSTable indexed, so an index the tracker reports current is one the read
/// path already serves (t_7ac6b0e3). An `Err` marks the build failed.
pub type SidecarInstaller =
    Arc<dyn Fn(&IndexBuildJob, &str, &Path) -> std::result::Result<(), String> + Send + Sync>;

/// Background scheduler that dispatches index build jobs to worker threads.
///
/// Follows the `CompactionExecutor` pattern: an mpsc channel feeds N worker
/// threads. Each worker pulls jobs, performs the build (stub for now), and
/// updates the shared [`IndexStateTracker`].
pub struct IndexBuildScheduler {
    task_tx: std::sync::mpsc::Sender<IndexBuildJob>,
    handles: Mutex<Vec<thread::JoinHandle<()>>>,
    stop_flag: Arc<AtomicBool>,
    /// Root data directory for writing sidecar files.
    #[allow(dead_code)]
    data_dir: Option<PathBuf>,
    #[allow(dead_code)]
    on_build_complete: Arc<Option<BuildCompleteCallback>>,
    /// The workers' shared receiver, kept so a test can hold every worker
    /// at its dequeue (see `hold_workers_for_test`).
    #[cfg(test)]
    task_rx: Arc<Mutex<std::sync::mpsc::Receiver<IndexBuildJob>>>,
}

impl IndexBuildScheduler {
    /// Creates and starts the index build scheduler with `worker_count` threads.
    ///
    /// Uses a no-op stub backend for backward compatibility. Call
    /// [`with_backend()`](Self::with_backend) for production use with a real backend.
    pub fn new(worker_count: usize, tracker: Arc<IndexStateTracker>) -> Self {
        // Stub backend that does nothing -- preserves existing test behavior.
        struct StubBackend;
        impl IndexBuildBackend for StubBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries: HashMap::new(),
                    build_duration: std::time::Duration::from_millis(0),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }
        Self::with_backend(worker_count, tracker, Arc::new(StubBackend))
    }

    /// Creates the scheduler with an optional completion callback (no backend).
    ///
    /// The callback is invoked on the worker thread after each successful
    /// build. The cluster layer uses this to propose `RaftOp::IndexStatus`.
    pub fn with_callback(
        worker_count: usize,
        tracker: Arc<IndexStateTracker>,
        on_build_complete: Option<BuildCompleteCallback>,
    ) -> Self {
        let (task_tx, task_rx) = std::sync::mpsc::channel::<IndexBuildJob>();
        let task_rx = Arc::new(Mutex::new(task_rx));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let on_build_complete = Arc::new(on_build_complete);

        let mut handles = Vec::with_capacity(worker_count);

        for i in 0..worker_count {
            let rx = Arc::clone(&task_rx);
            let stop = Arc::clone(&stop_flag);
            let tracker = Arc::clone(&tracker);
            let callback = Arc::clone(&on_build_complete);

            let handle = thread::Builder::new()
                .name(format!("index-builder-{i}"))
                .spawn(move || {
                    Self::worker_loop(&rx, &stop, &tracker, &callback);
                })
                .expect("failed to spawn index builder thread");

            handles.push(handle);
        }

        Self {
            task_tx,
            handles: Mutex::new(handles),
            stop_flag,
            data_dir: None,
            on_build_complete,
            #[cfg(test)]
            task_rx,
        }
    }

    /// Creates a scheduler with the given backend for executing builds.
    pub fn with_backend(
        worker_count: usize,
        tracker: Arc<IndexStateTracker>,
        backend: Arc<dyn IndexBuildBackend>,
    ) -> Self {
        let (task_tx, task_rx) = std::sync::mpsc::channel::<IndexBuildJob>();
        let task_rx = Arc::new(Mutex::new(task_rx));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let on_build_complete = Arc::new(None);

        let mut handles = Vec::with_capacity(worker_count);

        for i in 0..worker_count {
            let rx = Arc::clone(&task_rx);
            let stop = Arc::clone(&stop_flag);
            let tracker = Arc::clone(&tracker);
            let backend = Arc::clone(&backend);

            let handle = thread::Builder::new()
                .name(format!("index-builder-{i}"))
                .spawn(move || {
                    Self::worker_loop_with_backend(&rx, &stop, &tracker, &*backend);
                })
                .expect("failed to spawn index builder thread");

            handles.push(handle);
        }

        Self {
            task_tx,
            handles: Mutex::new(handles),
            stop_flag,
            data_dir: None,
            on_build_complete,
            #[cfg(test)]
            task_rx,
        }
    }

    /// Creates a scheduler with backend and data directory for sidecar writes.
    /// `installer`, when given, puts each written sidecar into the live view
    /// before its SSTable is marked indexed.
    pub fn with_backend_and_data_dir(
        worker_count: usize,
        tracker: Arc<IndexStateTracker>,
        backend: Arc<dyn IndexBuildBackend>,
        data_dir: PathBuf,
        installer: Option<SidecarInstaller>,
    ) -> Self {
        let (task_tx, task_rx) = std::sync::mpsc::channel::<IndexBuildJob>();
        let task_rx = Arc::new(Mutex::new(task_rx));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let on_build_complete = Arc::new(None);

        let mut handles = Vec::with_capacity(worker_count);

        for i in 0..worker_count {
            let rx = Arc::clone(&task_rx);
            let stop = Arc::clone(&stop_flag);
            let tracker = Arc::clone(&tracker);
            let backend = Arc::clone(&backend);
            let data_dir = data_dir.clone();
            let installer = installer.clone();

            let handle = thread::Builder::new()
                .name(format!("index-builder-{i}"))
                .spawn(move || {
                    Self::worker_loop_full(
                        &rx,
                        &stop,
                        &tracker,
                        &*backend,
                        &data_dir,
                        installer.as_ref(),
                    );
                })
                .expect("failed to spawn index builder thread");

            handles.push(handle);
        }

        Self {
            task_tx,
            handles: Mutex::new(handles),
            stop_flag,
            data_dir: Some(data_dir),
            on_build_complete,
            #[cfg(test)]
            task_rx,
        }
    }

    /// Hold every worker at its dequeue until the guard drops: jobs submitted
    /// meanwhile queue up and none runs. Lets a test order a build after an
    /// event (a compaction retiring its SSTable) instead of racing it.
    #[cfg(test)]
    pub(crate) fn hold_workers_for_test(
        &self,
    ) -> parking_lot::MutexGuard<'_, std::sync::mpsc::Receiver<IndexBuildJob>> {
        self.task_rx.lock()
    }

    /// Submits a build job to the worker pool.
    pub fn submit(&self, job: IndexBuildJob) -> ferrosa_common::Result<()> {
        self.task_tx
            .send(job)
            .map_err(|_| ferrosa_common::Error::InvalidFormat("index build channel closed".into()))
    }

    /// Shuts down the scheduler, waiting for all worker threads to finish.
    pub fn shutdown(&self) {
        self.stop_flag.store(true, Ordering::Release);
        let mut handles = self.handles.lock();
        for handle in handles.drain(..) {
            let _ = handle.join();
        }
    }

    /// Shuts down the scheduler, waiting up to `timeout` for in-flight builds.
    ///
    /// Sets the stop flag, then joins each worker thread with the given timeout.
    /// Workers that do not finish within the timeout are detached (their threads
    /// will exit when their current job completes, but we stop waiting).
    pub fn shutdown_with_timeout(&self, timeout: std::time::Duration) {
        self.stop_flag.store(true, Ordering::Release);
        let deadline = Instant::now() + timeout;
        let mut handles = self.handles.lock();
        for handle in handles.drain(..) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                // Timeout exhausted; detach remaining threads.
                break;
            }
            let start = Instant::now();
            loop {
                if handle.is_finished() {
                    let _ = handle.join();
                    break;
                }
                if start.elapsed() >= remaining {
                    // Timeout for this thread; detach it.
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }

    /// Worker loop with optional callback after each successful build.
    fn worker_loop(
        rx: &Mutex<std::sync::mpsc::Receiver<IndexBuildJob>>,
        stop: &AtomicBool,
        tracker: &IndexStateTracker,
        on_build_complete: &Option<BuildCompleteCallback>,
    ) {
        while !stop.load(Ordering::Acquire) {
            let job = {
                let rx_guard = rx.lock();
                rx_guard.recv_timeout(std::time::Duration::from_millis(100))
            };

            match job {
                Ok(job) => {
                    let (keyspace, table) = &job.table;
                    tracker.mark_indexed(keyspace, table, &job.index_name, &job.sstable_id);
                    if let Some(cb) = on_build_complete.as_ref() {
                        cb(&job);
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    /// Worker loop that delegates to the backend.
    fn worker_loop_with_backend(
        rx: &Mutex<std::sync::mpsc::Receiver<IndexBuildJob>>,
        stop: &AtomicBool,
        tracker: &IndexStateTracker,
        backend: &dyn IndexBuildBackend,
    ) {
        while !stop.load(Ordering::Acquire) {
            let job = {
                let rx_guard = rx.lock();
                rx_guard.recv_timeout(std::time::Duration::from_millis(100))
            };

            match job {
                Ok(job) => {
                    let (keyspace, table) = &job.table;
                    match backend.build_typed(&job) {
                        Ok(_result) => {
                            tracker.mark_indexed(keyspace, table, &job.index_name, &job.sstable_id);
                        }
                        Err(err) => {
                            record_build_failure(tracker, &job, err);
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }

    /// Worker loop that delegates to backend and writes sidecar files.
    fn worker_loop_full(
        rx: &Mutex<std::sync::mpsc::Receiver<IndexBuildJob>>,
        stop: &AtomicBool,
        tracker: &IndexStateTracker,
        backend: &dyn IndexBuildBackend,
        data_dir: &std::path::Path,
        installer: Option<&SidecarInstaller>,
    ) {
        while !stop.load(Ordering::Acquire) {
            let job = {
                let rx_guard = rx.lock();
                rx_guard.recv_timeout(std::time::Duration::from_millis(100))
            };

            match job {
                Ok(job) => {
                    let (keyspace, table) = &job.table;
                    match backend.build_typed(&job) {
                        Ok(result) => {
                            // Write sidecar files locally unless the backend
                            // already wrote them to S3 (e.g. RemoteBackend), and
                            // install each into the live view BEFORE marking the
                            // SSTable indexed: a sidecar only on disk used to be
                            // invisible until a restart while the tracker called
                            // the index current (t_7ac6b0e3).
                            let published = if result.sidecar_written_to_s3 {
                                Ok(())
                            } else {
                                publish_sidecars(&job, &result, data_dir, installer)
                            };
                            match published {
                                Ok(()) => tracker.mark_indexed(
                                    keyspace,
                                    table,
                                    &job.index_name,
                                    &job.sstable_id,
                                ),
                                Err(err) => {
                                    record_build_failure(
                                        tracker,
                                        &job,
                                        BuildError::Failed(format!(
                                            "sidecar built but not published: {err}"
                                        )),
                                    );
                                }
                            }
                        }
                        Err(err) => {
                            record_build_failure(tracker, &job, err);
                        }
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

/// How long a failed backfill waits before the maintenance loop's healer
/// (`StorageEngine::heal_secondary_index_backfills`) resubmits it.
pub const BUILD_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

/// Record a failed build of `job` in the tracker, count it, and log it on the
/// edges: ERROR when the index turns failed, WARN for a retry that failed
/// again (at most once per [`BUILD_RETRY_DELAY`]), INFO for a build whose
/// generation is no longer pending. Every failed build used to be recorded
/// with no log line at all, and nothing ever retried it (2026-10-04).
pub(crate) fn record_build_failure(
    tracker: &IndexStateTracker,
    job: &IndexBuildJob,
    failure: BuildError,
) -> crate::index::BuildFailure {
    use crate::index::BuildFailure;

    let (keyspace, table) = &job.table;
    crate::metrics::index_backfill_build_failed();
    let kind = failure.kind();
    let error = failure.to_string();
    let outcome = tracker.mark_failed_as(
        keyspace,
        table,
        &job.index_name,
        &job.sstable_id,
        error.clone(),
        BUILD_RETRY_DELAY,
        kind,
    );
    match outcome {
        BuildFailure::FirstFailure
            if kind == crate::index::BuildFailureKind::EvictedUnavailable =>
        {
            tracing::error!(
                %error,
                keyspace = %keyspace,
                table = %table,
                index_name = %job.index_name,
                sstable = %job.sstable_id,
                retry_secs = BUILD_RETRY_DELAY.as_secs(),
                "index backfill FAILED: an evicted generation's object is unavailable from the \
                 object store, so the index cannot cover its rows; reads through the index are \
                 refused, and retries cannot succeed until the object is restored"
            )
        }
        BuildFailure::FirstFailure => tracing::error!(
            %error,
            keyspace = %keyspace,
            table = %table,
            index_name = %job.index_name,
            sstable = %job.sstable_id,
            retry_secs = BUILD_RETRY_DELAY.as_secs(),
            "index backfill FAILED: the index is not current, so reads through it are \
             refused until a retry builds this generation; see ferrosa_index_backfill_failed"
        ),
        BuildFailure::RepeatedFailure => tracing::warn!(
            %error,
            keyspace = %keyspace,
            table = %table,
            index_name = %job.index_name,
            sstable = %job.sstable_id,
            "index backfill retry failed again; reads through the index are still refused"
        ),
        BuildFailure::NotPending => tracing::info!(
            %error,
            keyspace = %keyspace,
            table = %table,
            index_name = %job.index_name,
            sstable = %job.sstable_id,
            "index build failed for a generation that is no longer pending (a compaction \
             retired it, or it was already built); nothing is missing from the index"
        ),
    }
    outcome
}

/// Write each built sidecar next to its SSTable and install it through
/// `installer`. The first failure is returned: a sidecar that is not both on
/// disk and in the view leaves the index incomplete for this SSTable.
fn publish_sidecars(
    job: &IndexBuildJob,
    result: &IndexBuildResult,
    data_dir: &Path,
    installer: Option<&SidecarInstaller>,
) -> std::result::Result<(), String> {
    for (index_name, entries) in &result.sidecar_entries {
        if entries.is_empty() {
            continue;
        }
        let path = sidecar_output_dir(data_dir, job)
            .join(format!("{}-{}.sidecar", job.sstable_id, index_name));
        crate::index::sidecar::SidecarWriter::write(&path, entries, &job.posting_order())
            .map_err(|e| format!("write {}: {e}", path.display()))?;
        if let Some(install) = installer {
            install(job, index_name, &path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flush::FlushTarget;
    use crate::index::IndexStatus;
    use std::time::Duration;

    /// Build a CQL `frozen<tuple<double,double>>` wire body for a point.
    fn geo_tuple_bytes(lat: f64, lon: f64) -> Vec<u8> {
        let mut v = Vec::with_capacity(24);
        for f in [lat, lon] {
            v.extend_from_slice(&8i32.to_be_bytes());
            v.extend_from_slice(&f.to_be_bytes());
        }
        v
    }

    #[test]
    fn geo_index_encodes_cell_id_key() {
        let bytes = geo_tuple_bytes(37.7749, -122.4194);
        let key = encode_index_key(IndexType::Geo, &bytes)
            .expect("geo encode must not error")
            .expect("well-formed point yields a key");
        let expected = ferrosa_index::geo::cell_id_key(37.7749, -122.4194);
        assert_eq!(key.0, expected.to_vec());
    }

    #[test]
    fn geo_keys_are_sortable_by_proximity_prefix() {
        let near_a = encode_index_key(IndexType::Geo, &geo_tuple_bytes(37.7749, -122.4194))
            .unwrap()
            .unwrap();
        let near_b = encode_index_key(IndexType::Geo, &geo_tuple_bytes(37.7750, -122.4195))
            .unwrap()
            .unwrap();
        // Adjacent points share a long big-endian key prefix.
        assert_eq!(near_a.0[..3], near_b.0[..3]);
    }

    #[test]
    fn geo_index_skips_malformed_point() {
        // Too short / wrong length prefix => skip the row rather than mis-index.
        let result = encode_index_key(IndexType::Geo, &[0, 0, 0, 4, 1, 2, 3, 4]).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn decode_geo_point_round_trips() {
        let bytes = geo_tuple_bytes(-12.5, 178.25);
        let (lat, lon) = decode_geo_point(&bytes).expect("valid tuple decodes");
        assert!((lat - (-12.5)).abs() < 1e-12);
        assert!((lon - 178.25).abs() < 1e-12);
    }

    #[test]
    fn scheduler_processes_jobs() {
        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "my_idx");
        tracker.mark_pending("ks", "tbl", "my_idx", "sst-001", 500);

        let scheduler = IndexBuildScheduler::new(2, Arc::clone(&tracker));

        let job = IndexBuildJob {
            sstable_id: "sst-001".to_string(),
            index_name: "my_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        scheduler.submit(job).unwrap();

        // Wait for the worker to process the job.
        std::thread::sleep(Duration::from_millis(500));

        let state = tracker.get_state("ks", "tbl", "my_idx").unwrap();
        assert!(
            state.indexed_sstables.contains("sst-001"),
            "sst-001 should be marked as indexed"
        );
        assert!(
            state.pending_sstables.is_empty(),
            "no pending sstables should remain"
        );
        assert!(
            matches!(state.status, IndexStatus::Current),
            "status should be Current after indexing, got {:?}",
            state.status
        );

        scheduler.shutdown();
    }

    #[test]
    fn scheduler_shutdown_stops_cleanly() {
        let tracker = Arc::new(IndexStateTracker::new());
        let scheduler = IndexBuildScheduler::new(1, tracker);
        scheduler.shutdown();
        // Should not hang or panic.
    }

    #[test]
    fn scheduler_processes_multiple_jobs() {
        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "idx");
        tracker.mark_pending("ks", "tbl", "idx", "sst-001", 100);
        tracker.mark_pending("ks", "tbl", "idx", "sst-002", 200);
        tracker.mark_pending("ks", "tbl", "idx", "sst-003", 300);

        let scheduler = IndexBuildScheduler::new(2, Arc::clone(&tracker));

        for id in ["sst-001", "sst-002", "sst-003"] {
            scheduler
                .submit(IndexBuildJob {
                    sstable_id: id.to_string(),
                    index_name: "idx".to_string(),
                    index_type: IndexType::Hash,
                    table: ("ks".to_string(), "tbl".to_string()),
                    priority: BuildPriority::Initial,
                    enqueued_at: Instant::now(),
                    column_position: 0,
                    clustering_source: None,
                    partition_key_source: None,
                    filter_predicate: None,
                    clustering_types: vec!["blob".to_string()],
                })
                .unwrap();
        }

        std::thread::sleep(Duration::from_millis(500));

        let state = tracker.get_state("ks", "tbl", "idx").unwrap();
        assert_eq!(state.total_builds, 3);
        assert!(state.pending_sstables.is_empty());
        assert_eq!(state.indexed_sstables.len(), 3);

        scheduler.shutdown();
    }

    #[test]
    fn index_build_result_creation() {
        use ferrosa_index::{IndexKey, RowPosition};

        let entries = vec![(
            IndexKey(b"val1".to_vec()),
            RowPosition {
                partition_key: b"pk1".to_vec(),
                clustering_key: b"ck1".to_vec(),
            },
        )];

        let mut sidecar_entries = std::collections::HashMap::new();
        sidecar_entries.insert("my_idx".to_string(), entries);

        let result = IndexBuildResult {
            sstable_id: "sst-001".to_string(),
            index_type: IndexType::BTree,
            sidecar_entries,
            build_duration: Duration::from_millis(42),
            sidecar_written_to_s3: false,
            artifact_manifest_entries: Vec::new(),
        };

        assert_eq!(result.sstable_id, "sst-001");
        assert_eq!(result.sidecar_entries.len(), 1);
        assert!(result.sidecar_entries.contains_key("my_idx"));
        assert_eq!(result.build_duration.as_millis(), 42);
    }

    #[test]
    fn index_build_backend_is_object_safe() {
        // Verify the trait can be used as a trait object.
        struct MockBackend;
        impl IndexBuildBackend for MockBackend {
            fn build(&self, _job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                Ok(IndexBuildResult {
                    sstable_id: "mock".to_string(),
                    index_type: IndexType::BTree,
                    sidecar_entries: std::collections::HashMap::new(),
                    build_duration: Duration::from_millis(0),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        let backend: Arc<dyn IndexBuildBackend> = Arc::new(MockBackend);
        let job = IndexBuildJob {
            sstable_id: "sst-test".to_string(),
            index_name: "idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };
        let result = backend.build(&job).unwrap();
        assert_eq!(result.sstable_id, "mock");
    }

    #[test]
    fn local_backend_construction() {
        // Verify LocalBackend can be constructed.
        let backend = LocalBackend::new(PathBuf::from("/tmp/test-data"));
        // Build on a nonexistent dir returns an error (no SSTable files).
        let job = IndexBuildJob {
            sstable_id: "sst-001".to_string(),
            index_name: "my_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };
        let result = backend.build(&job);
        assert!(result.is_err());
    }

    #[test]
    fn local_backend_builds_sidecar_from_sstable() {
        use ferrosa_common::cell::CellValue;
        use ferrosa_common::key::{DecoratedKey, PartitionKey};
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
        use ferrosa_sstable::writer::SSTableWriter;
        use ferrosa_sstable::WriteOptions;

        let dir = tempfile::tempdir().unwrap();
        let sstable_dir = dir.path().to_path_buf();

        // Create a table schema with one clustering and one regular column.
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };

        // Build two partitions with distinct values.
        let mut partitions = vec![
            Partition {
                key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![0x00, 0x00, 0x00, 0x01],
                    cells: vec![(0, CellValue::live(b"alice".to_vec(), 1000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1000),
                })],
            },
            Partition {
                key: DecoratedKey::new(PartitionKey::new(b"pk2".to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![0x00, 0x00, 0x00, 0x02],
                    cells: vec![(0, CellValue::live(b"bob".to_vec(), 2000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(2000),
                })],
            },
        ];
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let header = crate::flush::build_serialization_header(&schema, &partitions);
        let options = WriteOptions {
            compression: None,
            ..WriteOptions::default()
        };
        let mut writer = SSTableWriter::new(options, header);
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        // Write SSTable files to disk with generation "1".
        let flush_target = crate::flush::FileFlushTarget::new(sstable_dir.clone()).unwrap();
        let _reader = flush_target.flush(output).unwrap();
        let gen = flush_target.generation();

        // Build using LocalBackend.
        let backend = LocalBackend::new(sstable_dir.clone());
        let job = IndexBuildJob {
            sstable_id: format!("{gen}"),
            index_name: "val_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };
        let result = backend.build(&job).unwrap();

        assert_eq!(result.sstable_id, format!("{gen}"));
        // The backend should produce sidecar entries for the "val_idx" index.
        assert!(
            result.sidecar_entries.contains_key("val_idx"),
            "expected val_idx in sidecar_entries, got keys: {:?}",
            result.sidecar_entries.keys().collect::<Vec<_>>()
        );
        let entries = &result.sidecar_entries["val_idx"];
        assert_eq!(
            entries.len(),
            2,
            "expected 2 sidecar entries, got {}",
            entries.len()
        );
    }

    /// A Filtered (partial) index build must skip rows whose filter-column cell
    /// does not satisfy the predicate, so the sidecar holds only matching rows.
    /// Here the index is on `name` (col 0), partial on `status = 'active'`
    /// (col 1). Two rows are active, one is inactive — the sidecar must contain
    /// exactly the two active rows.
    #[test]
    fn local_backend_filtered_build_skips_non_matching_rows() {
        use ferrosa_common::cell::CellValue;
        use ferrosa_common::key::{DecoratedKey, PartitionKey};
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        use ferrosa_index::{FilterOp, FilterPredicate};
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
        use ferrosa_sstable::writer::SSTableWriter;
        use ferrosa_sstable::WriteOptions;

        let dir = tempfile::tempdir().unwrap();
        let sstable_dir = dir.path().to_path_buf();

        // name (col 0) is indexed; status (col 1) is the filter column.
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
                ColumnDefinition {
                    name: "status".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };

        let mut partitions = vec![
            Partition {
                key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![
                        (0, CellValue::live(b"alice".to_vec(), 1000)),
                        (1, CellValue::live(b"active".to_vec(), 1000)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1000),
                })],
            },
            Partition {
                key: DecoratedKey::new(PartitionKey::new(b"pk2".to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![
                        (0, CellValue::live(b"bob".to_vec(), 2000)),
                        (1, CellValue::live(b"inactive".to_vec(), 2000)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(2000),
                })],
            },
            Partition {
                key: DecoratedKey::new(PartitionKey::new(b"pk3".to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![
                        (0, CellValue::live(b"carol".to_vec(), 3000)),
                        (1, CellValue::live(b"active".to_vec(), 3000)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(3000),
                })],
            },
        ];
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let header = crate::flush::build_serialization_header(&schema, &partitions);
        let options = WriteOptions {
            compression: None,
            ..WriteOptions::default()
        };
        let mut writer = SSTableWriter::new(options, header);
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        let flush_target = crate::flush::FileFlushTarget::new(sstable_dir.clone()).unwrap();
        let _reader = flush_target.flush(output).unwrap();
        let gen = flush_target.generation();

        let backend = LocalBackend::new(sstable_dir.clone());
        let job = IndexBuildJob {
            sstable_id: format!("{gen}"),
            index_name: "name_active_idx".to_string(),
            index_type: IndexType::Filtered,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: Some(FilterPredicate::single(1, FilterOp::Eq, b"active".to_vec())),
            clustering_types: vec!["blob".to_string()],
        };
        let result = backend.build(&job).unwrap();

        let entries = result
            .sidecar_entries
            .get("name_active_idx")
            .expect("filtered index must produce sidecar entries");
        // Only the two active rows (alice, carol) are indexed; bob is skipped.
        assert_eq!(
            entries.len(),
            2,
            "filtered index must hold only the 2 active rows, got {}",
            entries.len()
        );
        let mut pks: Vec<Vec<u8>> = entries
            .iter()
            .map(|(_, pos)| pos.partition_key.clone())
            .collect();
        pks.sort();
        assert_eq!(pks, vec![b"pk1".to_vec(), b"pk3".to_vec()]);
    }

    #[test]
    fn index_build_job_has_column_position() {
        let job = IndexBuildJob {
            sstable_id: "sst-001".to_string(),
            index_name: "val_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 2,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };
        assert_eq!(job.column_position, 2);
    }

    #[test]
    fn local_backend_returns_error_for_missing_sstable() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: "nonexistent".to_string(),
            index_name: "idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };
        let result = backend.build(&job);
        assert!(result.is_err(), "expected error for missing SSTable");
        let err = result.unwrap_err();
        assert!(
            err.contains("open data"),
            "expected file-open error, got: {err}"
        );
    }

    #[test]
    fn scheduler_delegates_to_backend() {
        use std::sync::atomic::AtomicUsize;

        static BUILD_COUNT: AtomicUsize = AtomicUsize::new(0);

        struct CountingBackend;
        impl IndexBuildBackend for CountingBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                BUILD_COUNT.fetch_add(1, Ordering::Relaxed);
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries: std::collections::HashMap::new(),
                    build_duration: Duration::from_millis(1),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        BUILD_COUNT.store(0, Ordering::Relaxed);
        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "idx");
        tracker.mark_pending("ks", "tbl", "idx", "sst-001", 100);

        let backend: Arc<dyn IndexBuildBackend> = Arc::new(CountingBackend);
        let scheduler = IndexBuildScheduler::with_backend(2, Arc::clone(&tracker), backend);

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "sst-001".to_string(),
                index_name: "idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        std::thread::sleep(Duration::from_millis(500));

        assert_eq!(BUILD_COUNT.load(Ordering::Relaxed), 1);
        let state = tracker.get_state("ks", "tbl", "idx").unwrap();
        assert!(matches!(state.status, IndexStatus::Current));

        scheduler.shutdown();
    }

    #[test]
    fn scheduler_backend_failure_marks_index_failed() {
        struct FailingBackend;
        impl IndexBuildBackend for FailingBackend {
            fn build(&self, _job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                Err("disk full".to_string())
            }
        }

        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "idx");
        tracker.mark_pending("ks", "tbl", "idx", "sst-001", 100);

        let backend: Arc<dyn IndexBuildBackend> = Arc::new(FailingBackend);
        let scheduler = IndexBuildScheduler::with_backend(1, Arc::clone(&tracker), backend);

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "sst-001".to_string(),
                index_name: "idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        std::thread::sleep(Duration::from_millis(500));

        let state = tracker.get_state("ks", "tbl", "idx").unwrap();
        assert!(
            matches!(state.status, IndexStatus::Failed { .. }),
            "expected Failed status, got {:?}",
            state.status
        );
        assert_eq!(state.total_build_errors, 1);

        scheduler.shutdown();
    }

    #[test]
    fn scheduler_shutdown_with_timeout_completes_in_flight_jobs() {
        use std::sync::atomic::AtomicUsize;

        static COMPLETED: AtomicUsize = AtomicUsize::new(0);

        struct SlowBackend;
        impl IndexBuildBackend for SlowBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                std::thread::sleep(Duration::from_millis(200));
                COMPLETED.fetch_add(1, Ordering::Relaxed);
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries: HashMap::new(),
                    build_duration: Duration::from_millis(200),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        COMPLETED.store(0, Ordering::Relaxed);
        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "idx");
        tracker.mark_pending("ks", "tbl", "idx", "sst-001", 100);

        let backend: Arc<dyn IndexBuildBackend> = Arc::new(SlowBackend);
        let scheduler = IndexBuildScheduler::with_backend(1, Arc::clone(&tracker), backend);

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "sst-001".to_string(),
                index_name: "idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        // Give the job time to be picked up by the worker thread.
        std::thread::sleep(Duration::from_millis(50));

        // Shutdown with a 5-second timeout -- the 200ms job should complete.
        scheduler.shutdown_with_timeout(Duration::from_secs(5));

        assert_eq!(COMPLETED.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn scheduler_shutdown_timeout_does_not_hang_on_slow_job() {
        struct VerySlowBackend;
        impl IndexBuildBackend for VerySlowBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                std::thread::sleep(Duration::from_secs(30));
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries: HashMap::new(),
                    build_duration: Duration::from_secs(30),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        let tracker = Arc::new(IndexStateTracker::new());
        let backend: Arc<dyn IndexBuildBackend> = Arc::new(VerySlowBackend);
        let scheduler = IndexBuildScheduler::with_backend(1, Arc::clone(&tracker), backend);

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "sst-slow".to_string(),
                index_name: "idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        let start = Instant::now();
        // Short timeout: 500ms. The 30s job will not finish.
        scheduler.shutdown_with_timeout(Duration::from_millis(500));
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_secs(2),
            "shutdown should return within ~500ms, took {:?}",
            elapsed
        );
    }

    #[test]
    fn scheduler_writes_sidecar_files_from_backend_result() {
        use ferrosa_index::{IndexKey, RowPosition};

        let dir = tempfile::tempdir().unwrap();
        let sidecar_dir = dir.path().to_path_buf();

        struct SidecarBackend;
        impl IndexBuildBackend for SidecarBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                let mut sidecar_entries = HashMap::new();
                sidecar_entries.insert(
                    job.index_name.clone(),
                    vec![(
                        IndexKey(b"val1".to_vec()),
                        RowPosition {
                            partition_key: b"pk1".to_vec(),
                            clustering_key: vec![],
                        },
                    )],
                );
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries,
                    build_duration: Duration::from_millis(1),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "my_idx");
        tracker.mark_pending("ks", "tbl", "my_idx", "1", 100);

        let backend: Arc<dyn IndexBuildBackend> = Arc::new(SidecarBackend);
        let scheduler = IndexBuildScheduler::with_backend_and_data_dir(
            1,
            Arc::clone(&tracker),
            backend,
            sidecar_dir.clone(),
            None,
        );

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "1".to_string(),
                index_name: "my_idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        std::thread::sleep(Duration::from_millis(500));

        // Verify sidecar file was written.
        let sidecar_path = sidecar_dir.join("1-my_idx.sidecar");
        assert!(
            sidecar_path.exists(),
            "sidecar file should exist at {}",
            sidecar_path.display()
        );

        // Verify contents.
        let reader = crate::index::sidecar::SidecarReader::open(
            &sidecar_path,
            &crate::index::PostingOrder::opaque_bytes(),
        )
        .unwrap();
        assert_eq!(reader.entry_count(), 1);
        let results = reader.lookup(&IndexKey(b"val1".to_vec())).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].partition_key, b"pk1");

        scheduler.shutdown();
    }

    #[test]
    fn scheduler_invokes_on_build_complete_callback() {
        use std::sync::atomic::{AtomicU32, Ordering};

        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "my_idx");
        tracker.mark_pending("ks", "tbl", "my_idx", "sst-001", 500);

        let callback_count = Arc::new(AtomicU32::new(0));
        let cb_count = Arc::clone(&callback_count);

        let scheduler = IndexBuildScheduler::with_callback(
            2,
            Arc::clone(&tracker),
            Some(Box::new(move |job: &IndexBuildJob| {
                cb_count.fetch_add(1, Ordering::SeqCst);
                assert_eq!(job.index_name, "my_idx");
            })),
        );

        scheduler
            .submit(IndexBuildJob {
                sstable_id: "sst-001".to_string(),
                index_name: "my_idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(callback_count.load(Ordering::SeqCst), 1);

        scheduler.shutdown();
    }

    #[test]
    fn scheduler_callback_not_called_when_no_jobs() {
        use std::sync::atomic::{AtomicU32, Ordering};

        let tracker = Arc::new(IndexStateTracker::new());
        let callback_count = Arc::new(AtomicU32::new(0));
        let cb_count = Arc::clone(&callback_count);

        let scheduler = IndexBuildScheduler::with_callback(
            1,
            tracker,
            Some(Box::new(move |_: &IndexBuildJob| {
                cb_count.fetch_add(1, Ordering::SeqCst);
            })),
        );

        std::thread::sleep(Duration::from_millis(300));
        scheduler.shutdown();

        assert_eq!(callback_count.load(Ordering::SeqCst), 0);
    }

    /// Build a single-column SSTable with one UTF-8 text value per partition in
    /// `sstable_dir` and return its generation id. The column to index is at
    /// position 0 (the lone regular column).
    fn write_text_sstable_to(sstable_dir: PathBuf, values: &[(&[u8], &[u8])]) -> String {
        use ferrosa_common::cell::CellValue;
        use ferrosa_common::key::{DecoratedKey, PartitionKey};
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
        use ferrosa_sstable::writer::SSTableWriter;
        use ferrosa_sstable::WriteOptions;

        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };

        let mut partitions: Vec<Partition> = values
            .iter()
            .enumerate()
            .map(|(i, (pk, val))| Partition {
                key: DecoratedKey::new(PartitionKey::new(pk.to_vec())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: (i as u32 + 1).to_be_bytes().to_vec(),
                    cells: vec![(0, CellValue::live(val.to_vec(), 1000 + i as i64))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1000 + i as i64),
                })],
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let header = crate::flush::build_serialization_header(&schema, &partitions);
        let options = WriteOptions {
            compression: None,
            ..WriteOptions::default()
        };
        let mut writer = SSTableWriter::new(options, header);
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        let flush_target = crate::flush::FileFlushTarget::new(sstable_dir).unwrap();
        let _reader = flush_target.flush(output).unwrap();
        let gen = flush_target.generation();
        format!("{gen}")
    }

    /// Build a single-column SSTable with one UTF-8 text value per partition and
    /// return its data directory and generation id. The column to index is at
    /// position 0 (the lone regular column).
    fn write_text_sstable(values: &[(&[u8], &[u8])]) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let gen = write_text_sstable_to(dir.path().to_path_buf(), values);
        (dir, gen)
    }

    #[test]
    fn local_backend_resolves_sstable_under_engine_table_dir() {
        let root = tempfile::tempdir().unwrap();
        let table_dir = root.path().join("sstables").join("ks.tbl");
        std::fs::create_dir_all(&table_dir).unwrap();
        let gen = write_text_sstable_to(table_dir, &[(b"pk1", b"alice")]);
        let backend = LocalBackend::new(root.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "name_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend
            .build(&job)
            .expect("engine data_dir root should resolve table SSTable dir");
        let entries = result
            .sidecar_entries
            .get("name_idx")
            .expect("btree build should produce sidecar entries");

        assert_eq!(entries.len(), 1);
        let (key, _) = &entries[0];
        assert_eq!(key.0, b"alice".to_vec());
    }

    #[test]
    fn scheduler_writes_sidecars_under_engine_table_dir() {
        use ferrosa_index::{IndexKey, RowPosition};

        let root = tempfile::tempdir().unwrap();
        let table_dir = root.path().join("sstables").join("ks.tbl");
        std::fs::create_dir_all(&table_dir).unwrap();
        let gen = write_text_sstable_to(table_dir.clone(), &[(b"pk1", b"alice")]);

        struct SidecarBackend;
        impl IndexBuildBackend for SidecarBackend {
            fn build(&self, job: &IndexBuildJob) -> std::result::Result<IndexBuildResult, String> {
                let mut sidecar_entries = HashMap::new();
                sidecar_entries.insert(
                    job.index_name.clone(),
                    vec![(
                        IndexKey(b"alice".to_vec()),
                        RowPosition {
                            partition_key: b"pk1".to_vec(),
                            clustering_key: vec![],
                        },
                    )],
                );
                Ok(IndexBuildResult {
                    sstable_id: job.sstable_id.clone(),
                    index_type: job.index_type,
                    sidecar_entries,
                    build_duration: Duration::from_millis(1),
                    sidecar_written_to_s3: false,
                    artifact_manifest_entries: Vec::new(),
                })
            }
        }

        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "name_idx");
        tracker.mark_pending("ks", "tbl", "name_idx", &gen, 100);

        let scheduler = IndexBuildScheduler::with_backend_and_data_dir(
            1,
            Arc::clone(&tracker),
            Arc::new(SidecarBackend),
            root.path().to_path_buf(),
            None,
        );

        scheduler
            .submit(IndexBuildJob {
                sstable_id: gen.clone(),
                index_name: "name_idx".to_string(),
                index_type: IndexType::BTree,
                table: ("ks".to_string(), "tbl".to_string()),
                priority: BuildPriority::Normal,
                enqueued_at: Instant::now(),
                column_position: 0,
                clustering_source: None,
                partition_key_source: None,
                filter_predicate: None,
                clustering_types: vec!["blob".to_string()],
            })
            .unwrap();

        std::thread::sleep(Duration::from_millis(500));
        scheduler.shutdown();

        let table_sidecar_path = table_dir.join(format!("{gen}-name_idx.sidecar"));
        let root_sidecar_path = root.path().join(format!("{gen}-name_idx.sidecar"));
        assert!(
            table_sidecar_path.exists(),
            "sidecar should be written beside table SSTables at {}",
            table_sidecar_path.display()
        );
        assert!(
            !root_sidecar_path.exists(),
            "sidecar must not be written at the engine data_dir root"
        );
    }

    #[test]
    fn local_backend_phonetic_emits_metaphone_keys() {
        use ferrosa_index::phonetic::metaphone::MetaphoneEncoder;
        use ferrosa_index::phonetic::PhoneticEncoder;
        use ferrosa_index::IndexKey;

        let (dir, gen) = write_text_sstable(&[(b"pk1", b"Smith"), (b"pk2", b"Jones")]);
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "name_phon".to_string(),
            index_type: IndexType::Phonetic,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend.build(&job).unwrap();
        assert_eq!(result.index_type, IndexType::Phonetic);

        let entries = result
            .sidecar_entries
            .get("name_phon")
            .expect("phonetic build should produce sidecar entries");

        let enc = MetaphoneEncoder;
        let raw_keys: Vec<IndexKey> = [b"Smith".to_vec(), b"Jones".to_vec()]
            .into_iter()
            .map(IndexKey)
            .collect();
        for (key, _pos) in entries {
            // Keys must be metaphone-encoded, never the raw column value.
            assert!(
                !raw_keys.contains(key),
                "phonetic key {key:?} is a raw value, not metaphone-encoded"
            );
            let text = std::str::from_utf8(&key.0).unwrap();
            assert!(
                text == enc.encode("Smith") || text == enc.encode("Jones"),
                "phonetic key {text:?} is not a known metaphone code"
            );
        }
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn local_backend_vector_produces_no_sidecar() {
        let (dir, gen) = write_text_sstable(&[(b"pk1", b"alice"), (b"pk2", b"bob")]);
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "vec_idx".to_string(),
            index_type: IndexType::Vector,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend.build(&job).unwrap();
        assert_eq!(result.index_type, IndexType::Vector);
        assert!(
            result.sidecar_entries.is_empty(),
            "vector columns are flush-built; scheduler must not emit a sidecar, got {:?}",
            result.sidecar_entries.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn local_backend_fulltext_produces_no_sidecar() {
        let (dir, gen) = write_text_sstable(&[(b"pk1", b"hello world")]);
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "ft_idx".to_string(),
            index_type: IndexType::FullText,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend.build(&job).unwrap();
        assert_eq!(result.index_type, IndexType::FullText);
        assert!(
            result.sidecar_entries.is_empty(),
            "fulltext is flush-built; scheduler must not emit a sidecar"
        );
    }

    #[test]
    fn local_backend_btree_emits_raw_value_keys() {
        use ferrosa_index::IndexKey;

        let (dir, gen) = write_text_sstable(&[(b"pk1", b"alice"), (b"pk2", b"bob")]);
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "name_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend.build(&job).unwrap();
        assert_eq!(result.index_type, IndexType::BTree);

        let entries = result.sidecar_entries.get("name_idx").unwrap();
        let keys: Vec<IndexKey> = entries.iter().map(|(k, _)| k.clone()).collect();
        // BTree keeps raw column values, unchanged from before.
        assert!(keys.contains(&IndexKey(b"alice".to_vec())));
        assert!(keys.contains(&IndexKey(b"bob".to_vec())));
        assert_eq!(entries.len(), 2);
    }

    /// Regression guard for the streaming build path: building over many
    /// partitions must emit exactly one index entry per indexed row — proving
    /// the streaming `partitions_iter()` visits every partition with nothing
    /// dropped or truncated, while never materializing the whole SSTable.
    #[test]
    fn local_backend_build_streams_all_rows_across_partitions() {
        let values: Vec<(Vec<u8>, Vec<u8>)> = (0..50u32)
            .map(|i| {
                (
                    format!("pk{i:03}").into_bytes(),
                    format!("val{i:03}").into_bytes(),
                )
            })
            .collect();
        let refs: Vec<(&[u8], &[u8])> = values
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        let (dir, gen) = write_text_sstable(&refs);
        let backend = LocalBackend::new(dir.path().to_path_buf());
        let job = IndexBuildJob {
            sstable_id: gen,
            index_name: "name_idx".to_string(),
            index_type: IndexType::BTree,
            table: ("ks".to_string(), "tbl".to_string()),
            priority: BuildPriority::Normal,
            enqueued_at: Instant::now(),
            column_position: 0,
            clustering_source: None,
            partition_key_source: None,
            filter_predicate: None,
            clustering_types: vec!["blob".to_string()],
        };

        let result = backend.build(&job).unwrap();
        let entries = result
            .sidecar_entries
            .get("name_idx")
            .expect("btree build should produce sidecar entries");
        // Exactly one entry per row across all 50 partitions — nothing dropped.
        assert_eq!(
            entries.len(),
            50,
            "streaming build must visit every partition"
        );
        // Boundary partitions (first and last in token order) are indexed.
        let has = |v: &[u8]| entries.iter().any(|(k, _)| k.0 == v);
        assert!(
            has(b"val000") && has(b"val049"),
            "first and last partitions must both produce entries"
        );
    }

    #[test]
    fn scheduler_callback_invoked_for_each_job() {
        use std::sync::atomic::{AtomicU32, Ordering};

        let tracker = Arc::new(IndexStateTracker::new());
        tracker.register_index("ks", "tbl", "idx");
        for id in ["sst-001", "sst-002", "sst-003"] {
            tracker.mark_pending("ks", "tbl", "idx", id, 100);
        }

        let callback_count = Arc::new(AtomicU32::new(0));
        let cb_count = Arc::clone(&callback_count);

        let scheduler = IndexBuildScheduler::with_callback(
            2,
            Arc::clone(&tracker),
            Some(Box::new(move |_: &IndexBuildJob| {
                cb_count.fetch_add(1, Ordering::SeqCst);
            })),
        );

        for id in ["sst-001", "sst-002", "sst-003"] {
            scheduler
                .submit(IndexBuildJob {
                    sstable_id: id.to_string(),
                    index_name: "idx".to_string(),
                    index_type: IndexType::Hash,
                    table: ("ks".to_string(), "tbl".to_string()),
                    priority: BuildPriority::Initial,
                    enqueued_at: Instant::now(),
                    column_position: 0,
                    clustering_source: None,
                    partition_key_source: None,
                    filter_predicate: None,
                    clustering_types: vec!["blob".to_string()],
                })
                .unwrap();
        }

        std::thread::sleep(Duration::from_millis(500));

        assert_eq!(callback_count.load(Ordering::SeqCst), 3);
        scheduler.shutdown();
    }
}

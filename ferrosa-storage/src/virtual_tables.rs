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

//! Virtual tables backed by storage engine internals.
//!
//! [`StorageStatsTable`] exposes per-(keyspace, table) storage statistics as a
//! virtual table queryable through the CQL native protocol under
//! `system_observability.storage_stats`.
//!
//! The actual wiring to `StorageEngine` is deferred behind the
//! [`StorageStatsProvider`] trait so that this module compiles and tests pass
//! before the engine exposes metrics.

use std::sync::Arc;

use ferrosa_common::{CellValue, DataType};
use ferrosa_schema::virtual_table::{
    RowPredicate, SubscriptionMode, VirtualColumnDef, VirtualRow, VirtualTable,
};

// ---------------------------------------------------------------------------
// Public data types
// ---------------------------------------------------------------------------

/// Snapshot of storage statistics for a single (keyspace, table) pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageStats {
    pub keyspace: String,
    pub table_name: String,
    pub memtable_size_bytes: i64,
    pub memtable_count: i32,
    pub sstable_count: i32,
    pub sstable_size_bytes: i64,
    pub s3_object_count: i32,
    pub s3_bytes: i64,
    pub local_sstable_component_count: i32,
    pub compressed_sstable_count: i32,
    pub uncompressed_sstable_count: i32,
    pub local_cache_max_bytes: i64,
    pub local_sstable_cache_bytes: i64,
    pub pending_compactions: i32,
}

// ---------------------------------------------------------------------------
// Provider trait
// ---------------------------------------------------------------------------

/// A source of [`StorageStats`] data.
///
/// `StorageEngine` will implement this trait once its internal metrics are
/// exposed. Tests use `MockStatsProvider`.
pub trait StorageStatsProvider: Send + Sync {
    /// Collect current storage statistics for all (keyspace, table) pairs.
    fn collect_stats(&self) -> Vec<StorageStats>;
}

// ---------------------------------------------------------------------------
// Virtual table implementation
// ---------------------------------------------------------------------------

/// Virtual table: `system_observability.storage_stats`
///
/// Exposes per-(keyspace, table) storage statistics pulled from a
/// [`StorageStatsProvider`] on every `read()`.
pub struct StorageStatsTable {
    provider: Arc<dyn StorageStatsProvider>,
    columns: Vec<VirtualColumnDef>,
}

impl StorageStatsTable {
    /// Create a new `StorageStatsTable` backed by `provider`.
    pub fn new(provider: Arc<dyn StorageStatsProvider>) -> Self {
        let columns = vec![
            VirtualColumnDef {
                name: "keyspace".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "table_name".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "memtable_size_bytes".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "memtable_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "sstable_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "sstable_size_bytes".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "s3_object_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "s3_bytes".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "local_sstable_component_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "compressed_sstable_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "uncompressed_sstable_count".into(),
                data_type: DataType::Int,
            },
            VirtualColumnDef {
                name: "local_cache_max_bytes".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "local_sstable_cache_bytes".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "pending_compactions".into(),
                data_type: DataType::Int,
            },
        ];
        Self { provider, columns }
    }
}

impl VirtualTable for StorageStatsTable {
    fn name(&self) -> &str {
        "storage_stats"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    /// Primary key: (keyspace, table_name) — indices 0 and 1.
    fn primary_key_columns(&self) -> &[usize] {
        &[0, 1]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        for s in self.provider.collect_stats() {
            let cells = vec![
                CellValue::live(s.keyspace.into_bytes(), 0),
                CellValue::live(s.table_name.into_bytes(), 0),
                CellValue::live(s.memtable_size_bytes.to_be_bytes().to_vec(), 0),
                CellValue::live(s.memtable_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.sstable_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.sstable_size_bytes.to_be_bytes().to_vec(), 0),
                CellValue::live(s.s3_object_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.s3_bytes.to_be_bytes().to_vec(), 0),
                CellValue::live(s.local_sstable_component_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.compressed_sstable_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.uncompressed_sstable_count.to_be_bytes().to_vec(), 0),
                CellValue::live(s.local_cache_max_bytes.to_be_bytes().to_vec(), 0),
                CellValue::live(s.local_sstable_cache_bytes.to_be_bytes().to_vec(), 0),
                CellValue::live(s.pending_compactions.to_be_bytes().to_vec(), 0),
            ];
            visit(VirtualRow { cells });
        }
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::Pollable
    }
}

// ===========================================================================
// ArchiveStatusTable — Task 4.3
// ===========================================================================

// ---------------------------------------------------------------------------
// Public data types
// ---------------------------------------------------------------------------

/// A point-in-time snapshot of commit-log archive status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveStatusRow {
    /// Number of commit-log segments not yet archived to S3.
    pub unarchived_segments: i64,
    /// Age in seconds of the oldest unarchived segment (0 when none pending).
    pub oldest_unarchived_age_secs: i64,
    /// ISO 8601 timestamp of the most recent successful archive operation.
    pub last_archive_success: String,
    /// Cumulative count of archive errors since node start.
    pub archive_errors_total: i64,
}

// ---------------------------------------------------------------------------
// Provider trait
// ---------------------------------------------------------------------------

/// Source of [`ArchiveStatusRow`] data.
///
/// `CommitLogArchiver` will implement this trait once it exposes its metrics.
/// Tests use a mock implementation.
pub trait ArchiveStatusProvider: Send + Sync {
    /// Return current archive status.
    fn archive_status(&self) -> ArchiveStatusRow;
}

// ---------------------------------------------------------------------------
// Virtual table implementation
// ---------------------------------------------------------------------------

/// Virtual table: `system_observability.archive_status`
///
/// Single-row table showing the current state of the commit-log archiver.
pub struct ArchiveStatusTable {
    provider: Arc<dyn ArchiveStatusProvider>,
    columns: Vec<VirtualColumnDef>,
}

impl ArchiveStatusTable {
    /// Create a new `ArchiveStatusTable` backed by `provider`.
    pub fn new(provider: Arc<dyn ArchiveStatusProvider>) -> Self {
        let columns = vec![
            VirtualColumnDef {
                name: "unarchived_segments".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "oldest_unarchived_age_secs".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "last_archive_success".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "archive_errors_total".into(),
                data_type: DataType::BigInt,
            },
        ];
        Self { provider, columns }
    }
}

impl VirtualTable for ArchiveStatusTable {
    fn name(&self) -> &str {
        "archive_status"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    /// Primary key: single synthetic row; no natural key — use index 0.
    fn primary_key_columns(&self) -> &[usize] {
        &[0]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        let s = self.provider.archive_status();
        let cells = vec![
            CellValue::live(s.unarchived_segments.to_be_bytes().to_vec(), 0),
            CellValue::live(s.oldest_unarchived_age_secs.to_be_bytes().to_vec(), 0),
            CellValue::live(s.last_archive_success.into_bytes(), 0),
            CellValue::live(s.archive_errors_total.to_be_bytes().to_vec(), 0),
        ];
        visit(VirtualRow { cells });
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::Pollable
    }
}

// ===========================================================================
// SnapshotsTable — Task 4.4
// ===========================================================================

// ---------------------------------------------------------------------------
// Public data types
// ---------------------------------------------------------------------------

/// A single snapshot record returned by [`SnapshotsTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotInfoRow {
    /// Human-readable snapshot name.
    pub name: String,
    /// ISO 8601 creation timestamp.
    pub created_at: String,
    /// ISO 8601 expiry timestamp, or `None` for permanent snapshots.
    pub expires_at: Option<String>,
    /// Commit-log segment ID at which the snapshot was taken.
    pub commit_log_segment: i64,
    /// Byte offset within `commit_log_segment` at which the snapshot was taken.
    pub commit_log_offset: i64,
    /// Node identifier that created the snapshot.
    pub node_id: String,
}

// ---------------------------------------------------------------------------
// Provider trait
// ---------------------------------------------------------------------------

/// Source of [`SnapshotInfoRow`] data.
///
/// The snapshot subsystem will implement this trait. Tests use a mock.
pub trait SnapshotInfoProvider: Send + Sync {
    /// Return all known snapshots for this node.
    fn snapshot_info(&self) -> Vec<SnapshotInfoRow>;
}

// ---------------------------------------------------------------------------
// Virtual table implementation
// ---------------------------------------------------------------------------

/// Virtual table: `system_observability.snapshots`
///
/// Enumerates all point-in-time snapshots tracked by this node.
pub struct SnapshotsTable {
    provider: Arc<dyn SnapshotInfoProvider>,
    columns: Vec<VirtualColumnDef>,
}

impl SnapshotsTable {
    /// Create a new `SnapshotsTable` backed by `provider`.
    pub fn new(provider: Arc<dyn SnapshotInfoProvider>) -> Self {
        let columns = vec![
            VirtualColumnDef {
                name: "name".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "created_at".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "expires_at".into(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "commit_log_segment".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "commit_log_offset".into(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "node_id".into(),
                data_type: DataType::Text,
            },
        ];
        Self { provider, columns }
    }
}

impl VirtualTable for SnapshotsTable {
    fn name(&self) -> &str {
        "snapshots"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    /// Primary key: snapshot name (index 0).
    fn primary_key_columns(&self) -> &[usize] {
        &[0]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        for s in self.provider.snapshot_info() {
            let expires_at_bytes = match s.expires_at {
                Some(ts) => ts.into_bytes(),
                None => Vec::new(),
            };
            let cells = vec![
                CellValue::live(s.name.into_bytes(), 0),
                CellValue::live(s.created_at.into_bytes(), 0),
                CellValue::live(expires_at_bytes, 0),
                CellValue::live(s.commit_log_segment.to_be_bytes().to_vec(), 0),
                CellValue::live(s.commit_log_offset.to_be_bytes().to_vec(), 0),
                CellValue::live(s.node_id.into_bytes(), 0),
            ];
            visit(VirtualRow { cells });
        }
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::Pollable
    }
}

// ===========================================================================
// ObjectStoreStatsTable / ObjectStoreOpsTable — object-store tuning stats
// ===========================================================================

use crate::upload::stats::ObjectStoreStats;

fn col(name: &str, data_type: DataType) -> VirtualColumnDef {
    VirtualColumnDef {
        name: name.into(),
        data_type,
    }
}

fn big(value: u64) -> CellValue {
    CellValue::live(
        i64::try_from(value)
            .unwrap_or(i64::MAX)
            .to_be_bytes()
            .to_vec(),
        0,
    )
}

fn empty() -> CellValue {
    CellValue::live(Vec::new(), 0)
}

fn dbl(value: f64) -> CellValue {
    CellValue::live(value.to_be_bytes().to_vec(), 0)
}

fn text(value: &str) -> CellValue {
    CellValue::live(value.as_bytes().to_vec(), 0)
}

/// Virtual table: `system_observability.object_store_stats`
///
/// One row per (table, component) with bytes, object sizes, ranged versus
/// whole reads, download throughput and read amplification, so keys and table
/// sizes can be tuned. Empty unless `FERROSA_S3_STATS=1` enabled collection.
pub struct ObjectStoreStatsTable {
    stats: Option<Arc<ObjectStoreStats>>,
    columns: Vec<VirtualColumnDef>,
}

impl ObjectStoreStatsTable {
    /// `stats` is [`crate::upload::stats::global`]; `None` means collection is off.
    pub fn new(stats: Option<Arc<ObjectStoreStats>>) -> Self {
        let columns = vec![
            col("table_name", DataType::Text),
            col("component", DataType::Text),
            col("get_whole", DataType::BigInt),
            col("get_ranged", DataType::BigInt),
            col("put_requests", DataType::BigInt),
            col("bytes_fetched", DataType::BigInt),
            col("bytes_requested", DataType::BigInt),
            col("bytes_put", DataType::BigInt),
            col("objects_seen", DataType::BigInt),
            col("object_size_max_bytes", DataType::BigInt),
            col("object_size_sum_bytes", DataType::BigInt),
            col("downloads", DataType::BigInt),
            col("ranged_downloads", DataType::BigInt),
            col("download_mb_per_sec", DataType::Double),
            col("part_retries", DataType::BigInt),
            col("read_amplification", DataType::Double),
        ];
        Self { stats, columns }
    }
}

impl VirtualTable for ObjectStoreStatsTable {
    fn name(&self) -> &str {
        "object_store_stats"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    fn primary_key_columns(&self) -> &[usize] {
        &[0, 1]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        let Some(stats) = &self.stats else {
            return;
        };
        for s in stats.object_snapshots() {
            visit(VirtualRow {
                cells: vec![
                    text(&s.key.table),
                    text(&s.key.component),
                    big(s.get_whole),
                    big(s.get_ranged),
                    big(s.put_requests),
                    big(s.bytes_fetched),
                    big(s.bytes_requested),
                    big(s.bytes_put),
                    big(s.objects_seen),
                    big(s.size_max),
                    big(s.size_sum),
                    big(s.downloads),
                    big(s.ranged_downloads),
                    dbl(s.download_mb_per_sec()),
                    big(s.part_retries),
                    dbl(s.read_amplification()),
                ],
            });
        }
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::Pollable
    }
}

/// Virtual table: `system_observability.object_store_ops`
///
/// One row per operation kind (get, get_range, put, multipart, delete, list,
/// head, other): request count, bytes, errors, 429s, retries and latency.
/// Empty unless `FERROSA_S3_STATS=1` enabled collection.
pub struct ObjectStoreOpsTable {
    stats: Option<Arc<ObjectStoreStats>>,
    columns: Vec<VirtualColumnDef>,
}

impl ObjectStoreOpsTable {
    /// `stats` is [`crate::upload::stats::global`]; `None` means collection is off.
    pub fn new(stats: Option<Arc<ObjectStoreStats>>) -> Self {
        let columns = vec![
            col("op", DataType::Text),
            col("requests", DataType::BigInt),
            col("bytes", DataType::BigInt),
            col("errors", DataType::BigInt),
            col("rate_limited", DataType::BigInt),
            col("retries", DataType::BigInt),
            col("p50_ms", DataType::BigInt),
            col("p99_ms", DataType::BigInt),
            col("total_ms", DataType::Double),
        ];
        Self { stats, columns }
    }
}

impl VirtualTable for ObjectStoreOpsTable {
    fn name(&self) -> &str {
        "object_store_ops"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    fn primary_key_columns(&self) -> &[usize] {
        &[0]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        let Some(stats) = &self.stats else {
            return;
        };
        for s in stats.op_snapshots() {
            visit(VirtualRow {
                cells: vec![
                    text(s.op),
                    big(s.requests),
                    big(s.bytes),
                    big(s.errors),
                    big(s.rate_limited),
                    big(s.retries),
                    // A histogram with no samples has no quantile: report an
                    // empty value (as `snapshots.expires_at` does), not a
                    // made-up zero.
                    s.p50_ms.map_or_else(empty, big),
                    s.p99_ms.map_or_else(empty, big),
                    dbl(s.total_ms),
                ],
            });
        }
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::Pollable
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod object_store_stats_tests {
    use super::*;
    use crate::upload::stats::DownloadRecord;
    use object_store::path::Path;
    use std::time::Duration;

    fn cell_text(row: &VirtualRow, i: usize) -> String {
        String::from_utf8(row.cells[i].value.clone().expect("live cell").to_vec()).unwrap()
    }

    fn cell_i64(row: &VirtualRow, i: usize) -> i64 {
        i64::from_be_bytes(row.cells[i].value.as_deref().unwrap().try_into().unwrap())
    }

    #[test]
    fn disabled_stats_give_empty_tables() {
        assert!(ObjectStoreStatsTable::new(None).read(None).is_empty());
        assert!(ObjectStoreOpsTable::new(None).read(None).is_empty());
    }

    #[test]
    fn stats_table_has_one_row_per_table_and_component() {
        let stats = Arc::new(ObjectStoreStats::new());
        let path = Path::from("p/ab/ks.t/7/7-Data.db");
        stats.record_download(&DownloadRecord {
            path: &path,
            object_bytes: 4096,
            elapsed: Duration::from_secs(1),
            parts: 1,
            ranged: false,
            part_retries: 0,
        });
        let table = ObjectStoreStatsTable::new(Some(stats));
        let rows = table.read(None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cells.len(), table.columns().len());
        assert_eq!(cell_text(&rows[0], 0), "ks.t");
        assert_eq!(cell_text(&rows[0], 1), "Data.db");
        assert_eq!(cell_i64(&rows[0], 11), 1, "downloads");
    }

    #[test]
    fn ops_table_has_a_row_per_operation_and_null_quantiles_when_idle() {
        let table = ObjectStoreOpsTable::new(Some(Arc::new(ObjectStoreStats::new())));
        let rows = table.read(None);
        assert_eq!(rows.len(), 8);
        assert_eq!(rows[0].cells.len(), table.columns().len());
        assert_eq!(cell_text(&rows[0], 0), "get");
        assert_eq!(
            rows[0].cells[6].value.as_deref(),
            Some([].as_slice()),
            "idle op has no p50"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Test helpers
    // -----------------------------------------------------------------------

    struct MockStatsProvider {
        data: Vec<StorageStats>,
    }

    impl MockStatsProvider {
        fn new(data: Vec<StorageStats>) -> Arc<Self> {
            Arc::new(Self { data })
        }
    }

    impl StorageStatsProvider for MockStatsProvider {
        fn collect_stats(&self) -> Vec<StorageStats> {
            self.data.clone()
        }
    }

    fn sample_stats(ks: &str, tbl: &str) -> StorageStats {
        StorageStats {
            keyspace: ks.into(),
            table_name: tbl.into(),
            memtable_size_bytes: 1024,
            memtable_count: 2,
            sstable_count: 5,
            sstable_size_bytes: 65536,
            s3_object_count: 3,
            s3_bytes: 131072,
            local_sstable_component_count: 15,
            compressed_sstable_count: 4,
            uncompressed_sstable_count: 1,
            local_cache_max_bytes: 1_048_576,
            local_sstable_cache_bytes: 32768,
            pending_compactions: 1,
        }
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[test]
    fn storage_stats_table_metadata() {
        let table = StorageStatsTable::new(MockStatsProvider::new(vec![]));

        assert_eq!(table.name(), "storage_stats");
        assert_eq!(table.keyspace(), "system_observability");
        assert_eq!(table.columns().len(), 14);

        let names: Vec<&str> = table.columns().iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            &[
                "keyspace",
                "table_name",
                "memtable_size_bytes",
                "memtable_count",
                "sstable_count",
                "sstable_size_bytes",
                "s3_object_count",
                "s3_bytes",
                "local_sstable_component_count",
                "compressed_sstable_count",
                "uncompressed_sstable_count",
                "local_cache_max_bytes",
                "local_sstable_cache_bytes",
                "pending_compactions",
            ]
        );

        // Primary key columns: keyspace (0) and table_name (1)
        assert_eq!(table.primary_key_columns(), &[0, 1]);
    }

    #[test]
    fn storage_stats_returns_provider_data() {
        let stats = vec![sample_stats("ks_a", "tbl_1"), sample_stats("ks_b", "tbl_2")];
        let table = StorageStatsTable::new(MockStatsProvider::new(stats));

        let rows = table.read(None);
        assert_eq!(rows.len(), 2);

        // Each row has exactly one cell per column.
        for row in &rows {
            assert_eq!(row.cells.len(), 14);
        }

        // Spot-check first row: keyspace bytes
        let ks_bytes = rows[0].cells[0].value.as_deref().unwrap();
        assert_eq!(ks_bytes, b"ks_a");

        // Spot-check second row: table_name bytes
        let tbl_bytes = rows[1].cells[1].value.as_deref().unwrap();
        assert_eq!(tbl_bytes, b"tbl_2");

        // Spot-check memtable_size_bytes encoding (big-endian i64 = 1024)
        let size_bytes = rows[0].cells[2].value.as_deref().unwrap();
        assert_eq!(i64::from_be_bytes(size_bytes.try_into().unwrap()), 1024i64);
    }

    #[test]
    fn storage_stats_is_pollable() {
        let table = StorageStatsTable::new(MockStatsProvider::new(vec![]));
        assert!(matches!(
            table.subscription_mode(),
            SubscriptionMode::Pollable
        ));
    }

    // -----------------------------------------------------------------------
    // ArchiveStatusTable helpers and tests
    // -----------------------------------------------------------------------

    struct MockArchiveStatusProvider {
        row: ArchiveStatusRow,
    }

    impl MockArchiveStatusProvider {
        fn new(row: ArchiveStatusRow) -> Arc<Self> {
            Arc::new(Self { row })
        }
    }

    impl ArchiveStatusProvider for MockArchiveStatusProvider {
        fn archive_status(&self) -> ArchiveStatusRow {
            self.row.clone()
        }
    }

    fn sample_archive_status() -> ArchiveStatusRow {
        ArchiveStatusRow {
            unarchived_segments: 3,
            oldest_unarchived_age_secs: 120,
            last_archive_success: "2026-03-19T00:00:00Z".into(),
            archive_errors_total: 7,
        }
    }

    #[test]
    fn archive_status_table_metadata() {
        let table =
            ArchiveStatusTable::new(MockArchiveStatusProvider::new(sample_archive_status()));

        assert_eq!(table.name(), "archive_status");
        assert_eq!(table.keyspace(), "system_observability");
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "unarchived_segments"));
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "oldest_unarchived_age_secs"));
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "last_archive_success"));
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "archive_errors_total"));
        assert_eq!(table.columns().len(), 4);
    }

    #[test]
    fn archive_status_returns_single_row() {
        let status = sample_archive_status();
        let table = ArchiveStatusTable::new(MockArchiveStatusProvider::new(status));

        let rows = table.read(None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cells.len(), 4);

        // unarchived_segments == 3
        let seg_bytes = rows[0].cells[0].value.as_deref().unwrap();
        assert_eq!(i64::from_be_bytes(seg_bytes.try_into().unwrap()), 3i64);

        // oldest_unarchived_age_secs == 120
        let age_bytes = rows[0].cells[1].value.as_deref().unwrap();
        assert_eq!(i64::from_be_bytes(age_bytes.try_into().unwrap()), 120i64);

        // last_archive_success as UTF-8 text
        let ts_bytes = rows[0].cells[2].value.as_deref().unwrap();
        assert_eq!(ts_bytes, b"2026-03-19T00:00:00Z");

        // archive_errors_total == 7
        let err_bytes = rows[0].cells[3].value.as_deref().unwrap();
        assert_eq!(i64::from_be_bytes(err_bytes.try_into().unwrap()), 7i64);
    }

    #[test]
    fn archive_status_is_pollable() {
        let table =
            ArchiveStatusTable::new(MockArchiveStatusProvider::new(sample_archive_status()));
        assert!(matches!(
            table.subscription_mode(),
            SubscriptionMode::Pollable
        ));
    }

    // -----------------------------------------------------------------------
    // SnapshotsTable helpers and tests
    // -----------------------------------------------------------------------

    struct MockSnapshotInfoProvider {
        rows: Vec<SnapshotInfoRow>,
    }

    impl MockSnapshotInfoProvider {
        fn new(rows: Vec<SnapshotInfoRow>) -> Arc<Self> {
            Arc::new(Self { rows })
        }
    }

    impl SnapshotInfoProvider for MockSnapshotInfoProvider {
        fn snapshot_info(&self) -> Vec<SnapshotInfoRow> {
            self.rows.clone()
        }
    }

    fn sample_snapshot(name: &str, expires: bool) -> SnapshotInfoRow {
        SnapshotInfoRow {
            name: name.into(),
            created_at: "2026-03-19T01:00:00Z".into(),
            expires_at: if expires {
                Some("2026-04-19T01:00:00Z".into())
            } else {
                None
            },
            commit_log_segment: 42,
            commit_log_offset: 4096,
            node_id: "node-1".into(),
        }
    }

    #[test]
    fn snapshot_info_table_metadata() {
        let table = SnapshotsTable::new(MockSnapshotInfoProvider::new(vec![]));

        assert_eq!(table.name(), "snapshots");
        assert_eq!(table.keyspace(), "system_observability");
        assert!(table.columns().iter().any(|c| c.name == "name"));
        assert!(table.columns().iter().any(|c| c.name == "created_at"));
        assert!(table.columns().iter().any(|c| c.name == "expires_at"));
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "commit_log_segment"));
        assert!(table
            .columns()
            .iter()
            .any(|c| c.name == "commit_log_offset"));
        assert!(table.columns().iter().any(|c| c.name == "node_id"));
        assert_eq!(table.columns().len(), 6);
    }

    #[test]
    fn snapshot_info_returns_provider_rows() {
        let snaps = vec![
            sample_snapshot("snap-a", true),
            sample_snapshot("snap-b", false),
        ];
        let table = SnapshotsTable::new(MockSnapshotInfoProvider::new(snaps));

        let rows = table.read(None);
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert_eq!(row.cells.len(), 6);
        }

        // First row: name == "snap-a"
        let name_bytes = rows[0].cells[0].value.as_deref().unwrap();
        assert_eq!(name_bytes, b"snap-a");

        // First row: expires_at present
        let exp_bytes = rows[0].cells[2].value.as_deref().unwrap();
        assert_eq!(exp_bytes, b"2026-04-19T01:00:00Z");

        // Second row: expires_at absent — encoded as empty bytes
        let exp_bytes2 = rows[1].cells[2].value.as_deref().unwrap();
        assert_eq!(exp_bytes2, b"");

        // Spot-check commit_log_segment == 42
        let seg_bytes = rows[0].cells[3].value.as_deref().unwrap();
        assert_eq!(i64::from_be_bytes(seg_bytes.try_into().unwrap()), 42i64);

        // Spot-check node_id
        let node_bytes = rows[1].cells[5].value.as_deref().unwrap();
        assert_eq!(node_bytes, b"node-1");
    }

    #[test]
    fn snapshots_is_pollable() {
        let table = SnapshotsTable::new(MockSnapshotInfoProvider::new(vec![]));
        assert!(matches!(
            table.subscription_mode(),
            SubscriptionMode::Pollable
        ));
    }
}

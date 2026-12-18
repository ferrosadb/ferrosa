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

//! Last revised: 2026-12-15
//! Last changed: `ensure_rows_strictly_ordered` for the replica merge, which must not trust a replica's row order (t_f8252859).
//! Correctness: Stable LWW reconciliation and collection-path tests.
//!
//! Read-path merge for partitions from multiple SSTables and memtables.
//!
//! Cassandra's storage model is append-only: writes never update in place.
//! When reading, we must merge data from multiple sources (memtable + SSTables)
//! into a single consistent view. The merge rules are:
//!
//! - **Cell-level last-write-wins (LWW):** When the same column appears in
//!   multiple sources, the cell with the highest timestamp wins.
//! - **Deletion suppression:** Partition-level and row-level deletions suppress
//!   cells with timestamps older than the deletion timestamp.
//! - **Static row merge:** Static rows are merged using the same cell-level LWW
//!   rules as regular rows.
//! - **Row-level deletion:** When merging two versions of the same row, the
//!   newer deletion timestamp wins.

use ferrosa_common::ClusteringComparator;
use ferrosa_sstable::types::{DeletionTime, Partition, Row};
use std::sync::Arc;

/// Merge multiple partitions (from different SSTables/memtable) into one.
///
/// All sources must represent the same partition key. The merge applies
/// cell-level last-write-wins, resolves deletions, and produces a single
/// consistent partition view.
///
/// Rows are ordered by `order`, the table's clustering comparator
/// (t_8f93be9a); every source must already be in that order or be folded by
/// it.
///
/// # Panics
///
/// Panics if `sources` is empty.
pub fn merge_partitions(sources: Vec<Partition>, order: &ClusteringComparator) -> Partition {
    merge_partition_metadata(sources, true, order)
}

/// Merge projection metadata without discarding cells or clustering cursors
/// covered by tombstones. Callers must apply their own visibility rules; this
/// is not a logical query result. Input pages remain bounded by the store.
pub(crate) fn merge_projection_metadata(
    sources: Vec<Partition>,
    order: &ClusteringComparator,
) -> Partition {
    merge_partition_metadata(sources, false, order)
}

fn merge_partition_metadata(
    sources: Vec<Partition>,
    suppress_deletions: bool,
    order: &ClusteringComparator,
) -> Partition {
    assert!(
        !sources.is_empty(),
        "merge_partitions requires at least one source"
    );

    if sources.len() == 1 {
        let mut result = sources.into_iter().next().unwrap();
        if suppress_deletions {
            apply_deletions(&mut result);
        }
        return result;
    }

    let mut iter = sources.into_iter();
    let first = iter.next().unwrap();

    let result_key = first.key;
    let mut result_deletion = first.deletion;
    let mut result_static_row = first.static_row;
    let mut all_rows: Vec<Arc<Row>> = first.rows;

    for source in iter {
        // Partition-level deletion: newest wins
        if source.deletion.marked_for_delete_at > result_deletion.marked_for_delete_at {
            result_deletion = source.deletion;
        }

        // Static row merge
        result_static_row = match (result_static_row, source.static_row) {
            (None, None) => None,
            (Some(r), None) => Some(r),
            (None, Some(r)) => Some(r),
            (Some(a), Some(b)) => Some(merge_rows(a, b)),
        };

        // Collect all rows
        all_rows.extend(source.rows);
    }

    sort_and_fold_rows(&mut all_rows, order);

    let mut result = Partition {
        key: result_key,
        deletion: result_deletion,
        static_row: result_static_row,
        rows: all_rows,
    };

    if suppress_deletions {
        apply_deletions(&mut result);
    }
    result
}

/// Sort rows by clustering key IN PLACE and fold same-clustering rows via
/// cell-level LWW (`pop/merge/push`). `sort_by` is stable, so equal-clustering
/// rows keep their input order before folding. Operates on `&mut Vec<Row>` (no
/// `Vec<Row>` return) so it does not read as a read-path materialization site.
/// Shared by [`merge_partitions`] (multi source) and
/// [`ensure_partition_rows_sorted`] (single-source compaction rewrite) so the
/// two paths produce identical row order.
///
/// Rows are shared: a row with no same-clustering peer is passed through as
/// the source's own `Arc`. Folding two versions is a genuine mutation, so the
/// surviving row is copied on write only if another owner (the memtable, a
/// reader) still holds it.
fn sort_and_fold_rows(rows: &mut Vec<Arc<Row>>, order: &ClusteringComparator) {
    rows.sort_by(|a, b| order.compare(&a.clustering, &b.clustering));
    rows.dedup_by(|later, earlier| {
        if later.clustering != earlier.clustering {
            return false;
        }
        merge_rows_into(Arc::make_mut(earlier), Arc::make_mut(later));
        true
    });
}

/// Guarantee a partition's rows are in clustering order, sorting + folding
/// duplicates only if they are not already.
///
/// A compaction is a REWRITE: its output must be monotonic. But
/// [`merge_partitions`] returns a single-source partition (`sources.len() == 1`)
/// in its on-disk order — and a legacy Cassandra-format SSTable can store a
/// wide partition's rows OUT of clustering order (t_a0f922a3). Without this,
/// such a partition would be rewritten with byte-comparable bounds
/// (`legacy_format = false`) yet keep its non-monotonic rows, and never be
/// re-selected. Compaction calls this on every merged partition; the
/// `is_sorted_by` guard makes it a cheap O(n) check (no reorder) for the common
/// already-sorted case — including every multi-source `merge_partitions` output,
/// which is already sorted.
pub fn ensure_partition_rows_sorted(partition: &mut Partition, order: &ClusteringComparator) {
    if partition
        .rows
        .is_sorted_by(|a, b| order.compare(&a.clustering, &b.clustering).is_le())
    {
        return;
    }
    sort_and_fold_rows(&mut partition.rows, order);
}

/// Put one source's rows into STRICT clustering order, folding same-key rows by
/// cell-level LWW, and leave them untouched when they already are.
///
/// The coordinator's streaming replica merge pairs rows by walking every
/// source in `order`, so a source must be strictly increasing in it: a source
/// out of order makes equal keys miss each other (each is emitted twice), and a
/// key repeated within one source is emitted twice too. A replica running a
/// build older than clustering-order version 2 (0.38.10, t_f8252859) streams
/// its rows in raw byte order, which differs from `order` for signed, varint,
/// decimal, floating-point and multi-column keys.
///
/// Rows already in order cost one comparison each and are not moved or
/// allocated. Returns whether it reordered.
pub fn ensure_rows_strictly_ordered(
    rows: &mut Vec<Arc<Row>>,
    order: &ClusteringComparator,
) -> bool {
    if rows.is_sorted_by(|a, b| order.compare(&a.clustering, &b.clustering).is_lt()) {
        return false;
    }
    sort_and_fold_rows(rows, order);
    true
}

/// Merge two rows with the same clustering key using cell-level LWW.
///
/// Public so the cluster repair crate's cross-source streaming
/// merge in `TableStore::walk_token_range_for_digest` can fold
/// rows arriving one-at-a-time from N SSTable iterators into the
/// merged row that gets hashed into a `PartitionDigestStream` —
/// without ever materialising the full multi-source partition.
pub fn merge_rows(mut a: Row, mut b: Row) -> Row {
    merge_rows_into(&mut a, &mut b);
    a
}

/// [`merge_rows`] over shared rows: the result reuses `a`'s allocation when
/// no one else holds it, and copies on write otherwise (a merge of two
/// versions is a genuine mutation; neither source row is changed in place
/// while shared).
pub fn merge_shared_rows(mut a: Arc<Row>, mut b: Arc<Row>) -> Arc<Row> {
    merge_rows_into(Arc::make_mut(&mut a), Arc::make_mut(&mut b));
    a
}

/// Fold a consumed row into existing storage, retaining the winner's buffers.
/// Stable ordering preserves the first source on exact metadata ties.
fn merge_rows_into(a: &mut Row, b: &mut Row) {
    if b.deletion.marked_for_delete_at > a.deletion.marked_for_delete_at {
        a.deletion = b.deletion;
    }
    if b.primary_key_liveness.timestamp > a.primary_key_liveness.timestamp {
        a.primary_key_liveness = b.primary_key_liveness;
    }
    a.cells.append(&mut b.cells);
    a.cells
        .sort_by(|(ca, va), (cb, vb)| (ca, &va.path).cmp(&(cb, &vb.path)));
    a.cells.dedup_by(|later, earlier| {
        if later.0 != earlier.0 || later.1.path != earlier.1.path {
            return false;
        }
        if cell_supersedes(&later.1, &earlier.1) {
            std::mem::swap(&mut later.1, &mut earlier.1);
        }
        true
    });
}

/// Whether a candidate wins the common cell reconciliation order.
///
/// Shares the memtable rule: newest timestamp first, deletion wins an equal
/// timestamp, then the full-cell ordering breaks same-kind ties. Exact equality
/// is not a change. Repair callers use the same rule as reads and compaction.
pub fn cell_supersedes(cand: &ferrosa_common::CellValue, cur: &ferrosa_common::CellValue) -> bool {
    ferrosa_common::reconcile_cmp(cand, cur).is_gt()
}

/// Apply deletion suppression to a merged partition.
///
/// - Partition-level deletion suppresses rows with `primary_key_liveness.timestamp`
///   older than the deletion timestamp.
/// - Row-level deletion suppresses cells with timestamps older than the row
///   deletion timestamp.
/// - Partition deletion also applies to the static row.
pub(crate) fn apply_deletions(partition: &mut Partition) {
    let partition_delete_at = partition.deletion.marked_for_delete_at;

    if !partition.deletion.is_live() {
        // Suppress rows older than partition deletion
        partition
            .rows
            .retain(|row| row.primary_key_liveness.timestamp >= partition_delete_at);

        // Apply partition deletion to static row
        if let Some(ref mut static_row) = partition.static_row {
            static_row
                .cells
                .retain(|(_col, cell)| cell.timestamp >= partition_delete_at);
            if static_row.cells.is_empty() {
                partition.static_row = None;
            }
        }
    }

    // Apply row-level deletions to cells within each row
    for row in &mut partition.rows {
        let row_delete_at = row.deletion.marked_for_delete_at;
        // Copy on write only a shared row that actually loses a cell.
        if !row.deletion.is_live()
            && row
                .cells
                .iter()
                .any(|(_col, cell)| cell.timestamp < row_delete_at)
        {
            Arc::make_mut(row)
                .cells
                .retain(|(_col, cell)| cell.timestamp >= row_delete_at);
        }
    }
}

/// Apply a **table-level** tombstone to `partition`: if `table_delete` is newer
/// than the partition's own deletion, adopt it as the effective partition deletion,
/// then apply deletion suppression.
///
/// This is the table-scope twin of `apply_deletions`, and it ALWAYS applies
/// suppression (as the read paths did before this existed): when there is no table
/// tombstone it degrades exactly to `apply_deletions`. A TRUNCATE is stored as one
/// reserved partition whose `deletion` is the table tombstone; every read path folds
/// that watermark into the partition it is reading here, so rows older than the
/// truncate are suppressed table-wide with the SAME predicate and timestamp ordering
/// the per-partition case uses. Rows written at or after
/// `table_delete.marked_for_delete_at` survive (a later `INSERT` keeps its data).
pub fn apply_table_deletion(partition: &mut Partition, table_delete: DeletionTime) {
    if !table_delete.is_live()
        && table_delete.marked_for_delete_at > partition.deletion.marked_for_delete_at
    {
        partition.deletion = table_delete;
    }
    apply_deletions(partition);
}

/// Physically drop the rows and static cells a table tombstone covers, WITHOUT
/// adopting the tombstone as the partition's own deletion.
///
/// Compaction's reclamation of a truncated table's data. Reads already suppress
/// these rows immediately ([`apply_table_deletion`]); dropping them here is what
/// reclaims the space at the next compaction. A row written at or after the
/// truncate (`primary_key_liveness.timestamp >= table_delete.marked_for_delete_at`)
/// survives — the same predicate `apply_deletions` uses for a partition tombstone,
/// at table scope.
pub fn reclaim_covers_table(partition: &mut Partition, table_delete: DeletionTime) {
    if table_delete.is_live() {
        return;
    }
    let cut = table_delete.marked_for_delete_at;
    partition
        .rows
        .retain(|row| row.primary_key_liveness.timestamp >= cut);
    if let Some(static_row) = &mut partition.static_row {
        static_row
            .cells
            .retain(|(_col, cell)| cell.timestamp >= cut);
        if static_row.cells.is_empty() {
            partition.static_row = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tests' keys are opaque bytes: order them as a blob column.
    fn test_order() -> ClusteringComparator {
        ClusteringComparator::from_types(["blob"])
    }
    use ferrosa_common::cell::CellValue;
    use ferrosa_common::key::{DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo};

    fn make_key(s: &str) -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(s.as_bytes().to_vec()))
    }

    fn make_cell(col: u16, value: &[u8], ts: i64) -> (u16, CellValue) {
        (col, CellValue::live(value.to_vec(), ts))
    }

    fn make_row_with_clustering(clustering: &[u8], cells: Vec<(u16, CellValue)>, ts: i64) -> Row {
        Row {
            clustering: clustering.to_vec(),
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        }
    }

    fn make_partition(key: &str, rows: Vec<Row>) -> Partition {
        Partition {
            key: make_key(key),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: rows.into_iter().map(Arc::new).collect(),
        }
    }

    #[test]
    fn equal_timestamp_deletion_agrees_in_memtable_and_after_flush() {
        use crate::engine::{StorageEngine, StorageEngineConfig};
        use crate::TableId;
        let dir = tempfile::tempdir().unwrap();
        let engine =
            StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        engine.register_system_tables().unwrap();
        let tid = TableId::new("system_auth", "role_permissions");
        let local_delete = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i32;
        let row = |cell| make_row_with_clustering(b"resource", vec![(0, cell)], 42);
        let read = |engine: &StorageEngine, name: &str| {
            engine
                .read(&tid, &make_key(name))
                .unwrap()
                .and_then(|p| p.rows.into_iter().next())
                .and_then(|r| Arc::unwrap_or_clone(r).cells.into_iter().next())
                .map(|(_, cell)| cell)
        };
        engine
            .write(
                &tid,
                &make_key("memory"),
                Arc::new(row(CellValue::live(b"SELECT".to_vec(), 42))),
                42,
            )
            .unwrap();
        assert_eq!(
            read(&engine, "memory").unwrap().value.as_deref(),
            Some(&b"SELECT"[..])
        );
        engine
            .write(
                &tid,
                &make_key("memory"),
                Arc::new(row(CellValue::tombstone(42, local_delete))),
                42,
            )
            .unwrap();
        let memory = read(&engine, "memory");
        assert!(
            memory.as_ref().is_none_or(CellValue::is_tombstone),
            "same-memtable deletion positive control"
        );
        engine
            .write(
                &tid,
                &make_key("flushed"),
                Arc::new(row(CellValue::live(b"SELECT".to_vec(), 42))),
                42,
            )
            .unwrap();
        engine
            .write(
                &tid,
                &make_key("unrelated"),
                Arc::new(row(CellValue::live(b"keep".to_vec(), 42))),
                42,
            )
            .unwrap();
        engine.flush(&tid).unwrap();
        assert_eq!(
            read(&engine, "flushed").unwrap().value.as_deref(),
            Some(&b"SELECT"[..])
        );
        engine
            .write(
                &tid,
                &make_key("flushed"),
                Arc::new(row(CellValue::tombstone(42, local_delete))),
                42,
            )
            .unwrap();
        let across_flush = read(&engine, "flushed");
        engine.flush(&tid).unwrap();
        engine.force_commit_log_sync().unwrap();
        drop(engine);
        let (reopened, pending) =
            StorageEngine::open(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        reopened.register_system_tables().unwrap();
        reopened.replay_mutations(pending).unwrap();
        assert_eq!(
            read(&reopened, "unrelated").unwrap().value.as_deref(),
            Some(&b"keep"[..]),
            "cold engine must retain the unrelated positive control"
        );
        let cold = read(&reopened, "flushed");
        assert!(across_flush.as_ref().is_none_or(CellValue::is_tombstone)
            && cold.as_ref().is_none_or(CellValue::is_tombstone),
            "equal-timestamp deletion must agree with memtable before/after reopen: memory={memory:?}, across_flush={across_flush:?}, cold={cold:?}");
    }

    /// t_a0f922a3: `merge_partitions` leaves a single-source partition in its
    /// on-disk order (a legacy SSTable can store rows non-monotonically).
    /// `ensure_partition_rows_sorted` re-sorts it so a compaction rewrite emits
    /// monotonic output, and is a no-op for already-sorted rows.
    #[test]
    fn ensure_partition_rows_sorted_fixes_misordered_single_source() {
        // Rows out of clustering order (c5 misplaced to the front), exactly the
        // legacy-SSTable shape. merge_partitions of this single source keeps the
        // bad order:
        let misordered = make_partition(
            "k1",
            vec![
                make_row_with_clustering(b"c5", vec![make_cell(0, b"v", 5)], 5),
                make_row_with_clustering(b"c1", vec![make_cell(0, b"v", 1)], 1),
                make_row_with_clustering(b"c2", vec![make_cell(0, b"v", 2)], 2),
                make_row_with_clustering(b"c3", vec![make_cell(0, b"v", 3)], 3),
                make_row_with_clustering(b"c4", vec![make_cell(0, b"v", 4)], 4),
            ],
        );
        let mut merged = merge_partitions(vec![misordered], &test_order());
        let before: Vec<Vec<u8>> = merged.rows.iter().map(|r| r.clustering.clone()).collect();
        assert_eq!(
            before,
            vec![
                b"c5".to_vec(),
                b"c1".to_vec(),
                b"c2".to_vec(),
                b"c3".to_vec(),
                b"c4".to_vec()
            ],
            "precondition: merge_partitions leaves the single source unsorted"
        );

        ensure_partition_rows_sorted(&mut merged, &test_order());
        let after: Vec<Vec<u8>> = merged.rows.iter().map(|r| r.clustering.clone()).collect();
        assert_eq!(
            after,
            vec![
                b"c1".to_vec(),
                b"c2".to_vec(),
                b"c3".to_vec(),
                b"c4".to_vec(),
                b"c5".to_vec()
            ],
            "ensure_partition_rows_sorted must produce strictly increasing clustering order"
        );

        // Idempotent: a second call changes nothing.
        ensure_partition_rows_sorted(&mut merged, &test_order());
        let again: Vec<Vec<u8>> = merged.rows.iter().map(|r| r.clustering.clone()).collect();
        assert_eq!(again, after, "re-sorting already-sorted rows is a no-op");
    }

    fn int_key(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    fn int_rows(keys: &[(i32, &[u8], i64)]) -> Vec<Arc<Row>> {
        keys.iter()
            .map(|&(k, v, ts)| {
                Arc::new(make_row_with_clustering(
                    &int_key(k),
                    vec![make_cell(0, v, ts)],
                    ts,
                ))
            })
            .collect()
    }

    fn keys_of(rows: &[Arc<Row>]) -> Vec<i32> {
        rows.iter()
            .map(|r| i32::from_be_bytes(r.clustering.as_slice().try_into().unwrap()))
            .collect()
    }

    /// t_f8252859: rows in raw byte order (how a pre-clustering-order-v2
    /// replica streams a signed `int` key: `0, 2, -3, -1`) are put into typed
    /// order.
    #[test]
    fn ensure_rows_strictly_ordered_puts_byte_ordered_signed_keys_in_typed_order() {
        let order = ClusteringComparator::from_types(["int"]);
        let mut rows = int_rows(&[(0, b"a", 1), (2, b"b", 1), (-3, b"c", 1), (-1, b"d", 1)]);
        assert!(ensure_rows_strictly_ordered(&mut rows, &order));
        assert_eq!(keys_of(&rows), [-3, -1, 0, 2]);
    }

    /// Rows already strictly in order are left exactly as they are: the same
    /// allocations, nothing reported as reordered.
    #[test]
    fn ensure_rows_strictly_ordered_leaves_ordered_rows_untouched() {
        let order = ClusteringComparator::from_types(["int"]);
        let mut rows = int_rows(&[(-3, b"a", 1), (-1, b"b", 1), (0, b"c", 1), (2, b"d", 1)]);
        let before: Vec<*const Row> = rows.iter().map(Arc::as_ptr).collect();
        assert!(!ensure_rows_strictly_ordered(&mut rows, &order));
        let after: Vec<*const Row> = rows.iter().map(Arc::as_ptr).collect();
        assert_eq!(before, after);
        let mut empty = Vec::new();
        assert!(!ensure_rows_strictly_ordered(&mut empty, &order));
    }

    /// The proptest lives in its own module so its `allow` covers nothing else.
    mod lean_model {
        // Test code: proptest's closure returns `Result<(), TestCaseError>`, which
        // never runs on a request path, so the register-return limit (clippy.toml,
        // forge task t_6e068600) does not apply.
        #![allow(clippy::result_large_err)]
        use super::*;

        proptest::proptest! {
            /// Ties the Rust to the Lean model in
            /// `specs/lean4-rust/FerrosaRust/Link/RowOrderModel.lean`: the four
            /// properties proved there, checked here over random signed `int`
            /// keys in any order (raw byte order included), with repeats.
            #[test]
            fn ensure_rows_strictly_ordered_matches_the_lean_model(
                input in proptest::collection::vec((-40i32..40, 1i64..20), 0..64)
            ) {
                let order = ClusteringComparator::from_types(["int"]);
                let mut rows: Vec<Arc<Row>> = input
                    .iter()
                    .map(|&(k, ts)| {
                        Arc::new(make_row_with_clustering(&int_key(k), vec![make_cell(0, b"v", ts)], ts))
                    })
                    .collect();
                let was_ordered = input.windows(2).all(|w| w[0].0 < w[1].0);
                let before: Vec<*const Row> = rows.iter().map(Arc::as_ptr).collect();
                let reordered = ensure_rows_strictly_ordered(&mut rows, &order);
                let out = keys_of(&rows);
                // strictlyOrdered_ensure (and with it key_once).
                proptest::prop_assert!(out.windows(2).all(|w| w[0] < w[1]), "not strict: {out:?}");
                // keys_ensure: exactly the input's keys.
                let mut want: Vec<i32> = input.iter().map(|&(k, _)| k).collect();
                want.sort_unstable();
                want.dedup();
                proptest::prop_assert_eq!(&out, &want);
                // newest_survives: each surviving row is the newest of its key.
                for row in &rows {
                    let k = i32::from_be_bytes(row.clustering.as_slice().try_into().unwrap());
                    let newest = input.iter().filter(|e| e.0 == k).map(|e| e.1).max().unwrap();
                    proptest::prop_assert_eq!(row.cells[0].1.timestamp, newest);
                }
                // The fast path: rows already strictly ordered are not touched.
                proptest::prop_assert_eq!(reordered, !was_ordered);
                if was_ordered {
                    let after: Vec<*const Row> = rows.iter().map(Arc::as_ptr).collect();
                    proptest::prop_assert_eq!(before, after);
                }
            }
        }
    }

    /// A key repeated within one source is folded to ONE row by cell-level
    /// LWW, so the merge downstream never sees it twice.
    #[test]
    fn ensure_rows_strictly_ordered_folds_a_repeated_key_last_write_wins() {
        let order = ClusteringComparator::from_types(["int"]);
        let mut rows = int_rows(&[(1, b"old", 1), (-1, b"x", 1), (1, b"new", 9)]);
        assert!(ensure_rows_strictly_ordered(&mut rows, &order));
        assert_eq!(keys_of(&rows), [-1, 1]);
        assert_eq!(rows[1].cells[0].1.value.as_deref(), Some(&b"new"[..]));
    }

    #[test]
    fn single_source_passthrough() {
        let p = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"v1", 1000)],
                1000,
            )],
        );
        let merged = merge_partitions(vec![p.clone()], &test_order());
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0].cells.len(), 1);
        assert_eq!(merged.rows[0].cells[0].1.timestamp, 1000);
    }

    #[test]
    fn merge_rows_keeps_distinct_path_complex_cells() {
        // Two per-element cells of the SAME collection column (col 0) with
        // DIFFERENT cell paths must BOTH survive a cross-SSTable merge — they are
        // distinct collection elements, not competing writes to one cell. Keying
        // the merge by column index alone would collapse them and destroy the
        // collection.
        let a = Row {
            clustering: b"c1".to_vec(),
            cells: vec![(
                0,
                CellValue::live(b"a".to_vec(), 10).with_path(b"pA".to_vec()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(10),
        };
        let b = Row {
            clustering: b"c1".to_vec(),
            cells: vec![(
                0,
                CellValue::live(b"b".to_vec(), 11).with_path(b"pB".to_vec()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(11),
        };
        let merged = merge_rows(a, b);
        assert_eq!(
            merged.cells.len(),
            2,
            "both distinct-path elements retained"
        );
        assert_eq!(merged.cells[0].1.path.as_deref(), Some(b"pA".as_slice()));
        assert_eq!(merged.cells[1].1.path.as_deref(), Some(b"pB".as_slice()));
    }

    #[test]
    fn merge_rows_reconciles_same_path_complex_cell_lww() {
        // Same (col, path) from two sources IS a competing write — LWW applies.
        let a = Row {
            clustering: b"c1".to_vec(),
            cells: vec![(
                0,
                CellValue::live(b"old".to_vec(), 10).with_path(b"pA".to_vec()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(10),
        };
        let b = Row {
            clustering: b"c1".to_vec(),
            cells: vec![(
                0,
                CellValue::live(b"new".to_vec(), 20).with_path(b"pA".to_vec()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(20),
        };
        let merged = merge_rows(a, b);
        assert_eq!(merged.cells.len(), 1, "same (col,path) reconciled");
        assert_eq!(merged.cells[0].1.value.as_deref(), Some(b"new".as_slice()));
    }

    #[test]
    fn cell_level_lww_newer_wins() {
        let p1 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"old", 1000)],
                1000,
            )],
        );
        let p2 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"new", 2000)],
                2000,
            )],
        );
        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0].cells.len(), 1);
        assert_eq!(
            merged.rows[0].cells[0].1.value.as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(merged.rows[0].cells[0].1.timestamp, 2000);
    }

    #[test]
    fn cell_level_lww_is_commutative() {
        let p1 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"old", 1000)],
                1000,
            )],
        );
        let p2 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"new", 2000)],
                2000,
            )],
        );

        let merged_ab = merge_partitions(vec![p1.clone(), p2.clone()], &test_order());
        let merged_ba = merge_partitions(vec![p2, p1], &test_order());

        assert_eq!(
            merged_ab.rows[0].cells[0].1.value,
            merged_ba.rows[0].cells[0].1.value
        );
        assert_eq!(
            merged_ab.rows[0].cells[0].1.timestamp,
            merged_ba.rows[0].cells[0].1.timestamp
        );
    }

    #[test]
    fn disjoint_rows_concatenate() {
        let p1 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"v1", 1000)],
                1000,
            )],
        );
        let p2 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c2",
                vec![make_cell(0, b"v2", 2000)],
                2000,
            )],
        );
        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert_eq!(merged.rows.len(), 2);
        assert_eq!(merged.rows[0].clustering, b"c1");
        assert_eq!(merged.rows[1].clustering, b"c2");
    }

    #[test]
    fn disjoint_cells_merge_within_same_row() {
        let p1 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"v0", 1000)],
                1000,
            )],
        );
        let p2 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(1, b"v1", 2000)],
                2000,
            )],
        );
        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0].cells.len(), 2);
        assert_eq!(merged.rows[0].cells[0].0, 0);
        assert_eq!(merged.rows[0].cells[1].0, 1);
    }

    #[test]
    fn row_deletion_suppresses_older_cells() {
        let p1 = make_partition(
            "k1",
            vec![make_row_with_clustering(
                b"c1",
                vec![make_cell(0, b"v1", 1000)],
                1000,
            )],
        );
        let p2 = make_partition(
            "k1",
            vec![Row {
                clustering: b"c1".to_vec(),
                cells: vec![],
                deletion: DeletionTime::new(2000, 100),
                primary_key_liveness: LivenessInfo::NONE,
            }],
        );
        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert_eq!(merged.rows.len(), 1);
        assert!(
            merged.rows[0].cells.is_empty(),
            "cells should be suppressed"
        );
    }

    #[test]
    fn partition_deletion_suppresses_all_rows() {
        let mut p = make_partition(
            "k1",
            vec![
                make_row_with_clustering(b"c1", vec![make_cell(0, b"v1", 1000)], 1000),
                make_row_with_clustering(b"c2", vec![make_cell(0, b"v2", 1000)], 1000),
            ],
        );
        p.deletion = DeletionTime::new(2000, 100);
        let merged = merge_partitions(vec![p], &test_order());
        assert!(merged.rows.is_empty(), "all rows should be suppressed");
    }

    #[test]
    fn partition_deletion_keeps_newer_rows() {
        let mut p = make_partition(
            "k1",
            vec![
                make_row_with_clustering(b"c1", vec![make_cell(0, b"v1", 1000)], 1000),
                make_row_with_clustering(b"c2", vec![make_cell(0, b"v2", 3000)], 3000),
            ],
        );
        p.deletion = DeletionTime::new(2000, 100);
        let merged = merge_partitions(vec![p], &test_order());
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0].clustering, b"c2");
    }

    #[test]
    fn static_row_merge_one_sided() {
        let mut p1 = make_partition("k1", vec![]);
        p1.static_row = Some(Row {
            clustering: vec![],
            cells: vec![make_cell(0, b"static_val", 1000)],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });
        let p2 = make_partition("k1", vec![]);

        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert!(merged.static_row.is_some());
        assert_eq!(merged.static_row.as_ref().unwrap().cells.len(), 1);
    }

    #[test]
    fn static_row_merge_two_sided_lww() {
        let mut p1 = make_partition("k1", vec![]);
        p1.static_row = Some(Row {
            clustering: vec![],
            cells: vec![make_cell(0, b"old_static", 1000)],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });

        let mut p2 = make_partition("k1", vec![]);
        p2.static_row = Some(Row {
            clustering: vec![],
            cells: vec![make_cell(0, b"new_static", 2000)],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });

        let merged = merge_partitions(vec![p1, p2], &test_order());
        assert!(merged.static_row.is_some());
        let static_row = merged.static_row.as_ref().unwrap();
        assert_eq!(static_row.cells.len(), 1);
        assert_eq!(
            static_row.cells[0].1.value.as_deref(),
            Some(b"new_static".as_slice())
        );
    }

    #[test]
    #[should_panic(expected = "merge_partitions requires at least one source")]
    fn empty_inputs() {
        merge_partitions(vec![], &test_order());
    }
}

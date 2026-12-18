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

//! Point-read early exit: one test per invariant in
//! `ferrosa-storage/specs/point-read-early-exit.md`.
//!
//! The work counter these tests assert on
//! ([`TableStore::point_read_sstable_partitions_read`]) counts SSTable
//! partitions decoded by point reads of ONE store, so parallel tests on other
//! stores cannot move it.

use super::*;
use crate::flush::InMemoryFlushTarget;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_sstable::writer::WriteOptions;

type Store = TableStore<InMemoryFlushTarget>;

const UTF8: &str = "org.apache.cassandra.db.marshal.UTF8Type";

/// A table with no clustering columns: one row per partition.
fn kv_schema(columns: &[&str]) -> TableSchema {
    TableSchema {
        keyspace: "early_exit".into(),
        table: "kv".into(),
        key_type: UTF8.into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: columns
            .iter()
            .map(|name| ColumnDefinition {
                name: (*name).into(),
                type_name: UTF8.into(),
            })
            .collect(),
        extensions: Default::default(),
    }
}

fn kv_store(columns: &[&str]) -> Store {
    TableStore::new(
        kv_schema(columns),
        InMemoryFlushTarget::new(),
        WriteOptions {
            compression: None,
            ..WriteOptions::default()
        },
    )
}

fn key(name: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec()))
}

/// An INSERT: primary-key liveness and one live cell per `(column, value)`.
fn insert(ts: i64, cells: &[(u16, &str)]) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: cells
            .iter()
            .map(|(col, value)| (*col, CellValue::live(value.as_bytes().to_vec(), ts)))
            .collect(),
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

/// An UPDATE: cells only, no primary-key liveness.
fn update(ts: i64, cells: &[(u16, &str)]) -> Arc<Row> {
    let mut row = Arc::unwrap_or_clone(insert(ts, cells));
    row.primary_key_liveness = LivenessInfo::NONE;
    Arc::new(row)
}

/// `DELETE FROM t WHERE pk = ?`: the partition-tombstone marker row.
fn partition_delete(ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: vec![],
        deletion: DeletionTime::new(ts, 1_700_000_000),
        primary_key_liveness: LivenessInfo::NONE,
    })
}

/// Write `row` under `k`, plus a row under another key so no SSTable holds
/// only the key under test, then flush.
fn write_and_flush(store: &Store, k: &DecoratedKey, row: Arc<Row>, filler_ts: i64) {
    store.write(k, row).unwrap();
    store
        .write(
            &key(&format!("filler-{filler_ts}")),
            insert(filler_ts, &[(0, "f")]),
        )
        .unwrap();
    store.flush().unwrap();
}

/// Read `k` and return the result with the number of SSTable partitions the
/// read decoded.
fn read_counting(store: &Store, k: &DecoratedKey) -> (Option<Partition>, u64) {
    let before = store.point_read_sstable_partitions_read();
    let got = store.read_limited_rows(k, 1).unwrap();
    (got, store.point_read_sstable_partitions_read() - before)
}

fn cell_value(partition: &Partition, col: u16) -> Option<Vec<u8>> {
    partition.rows.first().and_then(|row| {
        row.cells
            .iter()
            .find(|(idx, _)| *idx == col)
            .and_then(|(_, cell)| cell.value.as_deref().map(<[u8]>::to_vec))
    })
}

/// Invariant 3 (the behaviour this change exists for): a key overwritten in N
/// flushed SSTables with increasing timestamps is answered from the newest
/// one alone.
#[test]
fn full_row_overwrites_read_one_sstable() {
    const N: i64 = 6;
    let store = kv_store(&["value"]);
    let k = key("overwritten");
    for i in 0..N {
        let value = format!("v{i}");
        write_and_flush(&store, &k, insert(1_000 + i, &[(0, &value)]), 1_000 + i);
    }
    let (got, sstables_read) = read_counting(&store, &k);
    let got = got.expect("the key is present");
    assert_eq!(cell_value(&got, 0), Some(b"v5".to_vec()));
    assert_eq!(
        sstables_read, 1,
        "a full-row overwrite newer than every older SSTable must be answered from one \
         SSTable; this read decoded the partition from {sstables_read} of {N}"
    );
    assert_eq!(store.point_read_sstables_skipped_by_timestamp(), 5);
}

/// Control for the test above: with the exit switched off the same store
/// reads every SSTable again, so the count of 1 comes from the exit and not
/// from the fixture.
#[test]
fn switching_the_exit_off_reads_every_sstable_again() {
    const N: i64 = 6;
    let store = kv_store(&["value"]);
    let k = key("overwritten");
    for i in 0..N {
        let value = format!("v{i}");
        write_and_flush(&store, &k, insert(1_000 + i, &[(0, &value)]), 1_000 + i);
    }
    let (with_exit, read_with_exit) = read_counting(&store, &k);
    store.set_point_read_early_exit(false);
    let (full_merge, read_without_exit) = read_counting(&store, &k);
    assert_eq!(read_with_exit, 1);
    assert_eq!(read_without_exit, N as u64);
    assert_eq!(with_exit, full_merge, "I1: same partition either way");
}

/// I3: the memtables are sources. A full row in the active memtable newer
/// than every SSTable reads no SSTable.
#[test]
fn memtable_hit_newer_than_every_sstable_reads_none() {
    let store = kv_store(&["value"]);
    let k = key("hot");
    for i in 0..4 {
        write_and_flush(&store, &k, insert(1_000 + i, &[(0, "old")]), 1_000 + i);
    }
    store.write(&k, insert(2_000, &[(0, "new")])).unwrap();
    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(cell_value(&got.unwrap(), 0), Some(b"new".to_vec()));
    assert_eq!(sstables_read, 0);
}

/// I3: the visit order is by recorded write time, not by generation. An
/// SSTable flushed later that holds an older version (a client-supplied
/// timestamp, or compacted old data in a new generation) is visited after
/// the one with the newer data, and skipped.
#[test]
fn sstables_are_visited_by_write_time_not_generation() {
    let store = kv_store(&["value"]);
    let k = key("backdated");
    write_and_flush(&store, &k, insert(2_000, &[(0, "newest")]), 2_000);
    write_and_flush(&store, &k, insert(10, &[(0, "backdated")]), 10);
    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(cell_value(&got.unwrap(), 0), Some(b"newest".to_vec()));
    assert_eq!(
        sstables_read, 1,
        "the later generation holds the older write and must be the one skipped"
    );
}

/// I2 e: a partial update covers only the columns it writes. The older
/// SSTable still holds the newest value of the other column and is read.
#[test]
fn partial_update_newer_than_full_row_reads_the_older_sstable() {
    let store = kv_store(&["a", "b"]);
    let k = key("partial");
    write_and_flush(&store, &k, insert(10, &[(0, "a-old"), (1, "b-old")]), 10);
    write_and_flush(&store, &k, insert(20, &[(0, "a-new")]), 20);
    let (got, sstables_read) = read_counting(&store, &k);
    let got = got.unwrap();
    assert_eq!(cell_value(&got, 0), Some(b"a-new".to_vec()));
    assert_eq!(
        cell_value(&got, 1),
        Some(b"b-old".to_vec()),
        "column b lives only in the older SSTable"
    );
    assert_eq!(sstables_read, 2);

    // Once a newer write covers both columns the older two are skipped.
    write_and_flush(&store, &k, insert(30, &[(0, "a3"), (1, "b3")]), 30);
    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(cell_value(&got.unwrap(), 1), Some(b"b3".to_vec()));
    assert_eq!(sstables_read, 1);
}

/// I2 d, g: a tombstone older than the newest cell of the row, sitting in an
/// SSTable whose bound is older than that cell, is still applied. The row's
/// newest timestamp (100) is not what must beat the unread SSTable; its
/// oldest part (liveness at 10) is.
#[test]
fn older_tombstone_is_still_applied_to_a_row_with_one_newer_cell() {
    let store = kv_store(&["a", "b"]);
    let k = key("deleted");
    store.write(&k, partition_delete(20)).unwrap();
    store.flush().unwrap();
    // Liveness and `a` at 10 (before the delete), `b` at 100 (after it).
    let mut row = Arc::unwrap_or_clone(insert(10, &[(0, "a"), (1, "b")]));
    row.cells[1].1.timestamp = 100;
    store.write(&k, Arc::new(row)).unwrap();
    store.flush().unwrap();

    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(sstables_read, 2, "the tombstone's SSTable must be read");
    let got = got.expect("the partition tombstone is returned");
    assert_eq!(got.deletion.marked_for_delete_at, 20);
    assert!(
        got.rows.is_empty(),
        "the row's liveness (10) is older than the partition deletion (20): {got:?}"
    );
    store.set_point_read_early_exit(false);
    assert_eq!(read_counting(&store, &k).0, Some(got), "I1");
}

/// I2 g: an SSTable that holds a partition deletion is skipped only when a
/// newer partition deletion was already read. Here the row is newer than the
/// tombstone, so the tombstone shadows nothing, yet it is part of the merged
/// partition and the full merge returns it: the SSTable is read.
#[test]
fn shadowed_partition_tombstone_is_still_returned() {
    let store = kv_store(&["value"]);
    let k = key("reinserted");
    store.write(&k, partition_delete(20)).unwrap();
    store.flush().unwrap();
    write_and_flush(&store, &k, insert(30, &[(0, "back")]), 30);
    let (got, sstables_read) = read_counting(&store, &k);
    let got = got.unwrap();
    assert_eq!(sstables_read, 2);
    assert_eq!(got.deletion.marked_for_delete_at, 20);
    assert_eq!(cell_value(&got, 0), Some(b"back".to_vec()));
    store.set_point_read_early_exit(false);
    assert_eq!(read_counting(&store, &k).0, Some(got), "I1");
}

/// I2 f: the same for a row deletion. The older SSTable holds a row
/// tombstone that the newer full row outlives; it is still part of the
/// merged row, so the SSTable is read.
#[test]
fn shadowed_row_tombstone_is_still_returned() {
    let store = kv_store(&["value"]);
    let k = key("row-deleted");
    let mut tombstone = Arc::unwrap_or_clone(update(5, &[(0, "gone")]));
    tombstone.deletion = DeletionTime::new(20, 1_700_000_000);
    store.write(&k, Arc::new(tombstone)).unwrap();
    store.flush().unwrap();
    write_and_flush(&store, &k, insert(30, &[(0, "back")]), 30);
    let (got, sstables_read) = read_counting(&store, &k);
    let got = got.unwrap();
    assert_eq!(sstables_read, 2);
    assert_eq!(got.rows[0].deletion.marked_for_delete_at, 20);
    assert_eq!(cell_value(&got, 0), Some(b"back".to_vec()));
    store.set_point_read_early_exit(false);
    assert_eq!(read_counting(&store, &k).0, Some(got), "I1");
}

/// I2 (ties): two writes of the same column at the same timestamp. The
/// newer-visited one does not dominate the other, both are read, and the
/// merge picks the winner by the cell reconcile order as it always did.
#[test]
fn equal_timestamp_overwrite_is_not_skipped() {
    let store = kv_store(&["value"]);
    let k = key("tie");
    write_and_flush(&store, &k, insert(10, &[(0, "zzz")]), 10);
    write_and_flush(&store, &k, insert(10, &[(0, "aaa")]), 10);
    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(sstables_read, 2, "a tie must not be decided by skipping");
    assert_eq!(
        cell_value(&got.unwrap(), 0),
        Some(b"zzz".to_vec()),
        "equal timestamps: the greater value wins, whichever SSTable holds it"
    );
}

/// I2 d: a row written only by UPDATE has no primary-key liveness, so the
/// sources read cannot rule out an older liveness: every SSTable is read.
#[test]
fn update_without_liveness_does_not_exit() {
    let store = kv_store(&["value"]);
    let k = key("updated");
    write_and_flush(&store, &k, insert(10, &[(0, "inserted")]), 10);
    write_and_flush(&store, &k, update(20, &[(0, "updated")]), 20);
    let (got, sstables_read) = read_counting(&store, &k);
    let got = got.unwrap();
    assert_eq!(sstables_read, 2);
    assert_eq!(cell_value(&got, 0), Some(b"updated".to_vec()));
    assert_eq!(
        got.rows[0].primary_key_liveness.timestamp, 10,
        "the liveness comes from the older SSTable"
    );
}

/// Replace the live view's descriptors with edited copies.
fn edit_descriptors(store: &Store, edit: impl Fn(&mut SstableDescriptor)) {
    let current = store.view.load_full();
    let mut sstables = (*current.sstables).clone();
    sstables.iter_mut().for_each(edit);
    store.view.store(Arc::new(StoreView {
        active: Arc::clone(&current.active),
        flushing: Arc::clone(&current.flushing),
        sstables: Arc::new(sstables),
        sstable_ids: Arc::clone(&current.sstable_ids),
        indexes: Arc::clone(&current.indexes),
        sidecar_indexes: Arc::clone(&current.sidecar_indexes),
        vector_indexes: Arc::clone(&current.vector_indexes),
    }));
}

/// The descriptors in the live view that cover `k`'s token, as generations.
fn generations_covering(store: &Store, k: &DecoratedKey) -> Vec<String> {
    store
        .view
        .load()
        .sstables
        .iter()
        .filter(|desc| k.token.0 >= desc.min_token && k.token.0 <= desc.max_token)
        .map(|desc| desc.gen.clone())
        .collect()
}

/// I4: an SSTable with no usable bounds is read on every point read, even
/// when a newer full row was already read.
#[test]
fn sstable_without_bounds_is_always_read() {
    const N: i64 = 5;
    let store = kv_store(&["value"]);
    let k = key("unbounded");
    for i in 0..N {
        write_and_flush(&store, &k, insert(1_000 + i, &[(0, "v")]), 1_000 + i);
    }
    assert!(
        store
            .view
            .load()
            .sstables
            .iter()
            .all(|desc| desc.point_skip.is_some()),
        "every flushed SSTable of this table carries bounds"
    );
    assert_eq!(read_counting(&store, &k).1, 1, "positive control");

    edit_descriptors(&store, |desc| desc.point_skip = None);
    assert_eq!(
        read_counting(&store, &k).1,
        N as u64,
        "no SSTable has bounds, so none may be skipped"
    );
}

/// I4: where "no usable bounds" comes from. A file whose Statistics.db has
/// no trailer (written before it existed, or by Cassandra) gets none, and so
/// does a file whose shape the exit does not cover.
#[test]
fn descriptor_has_bounds_only_for_a_recorded_single_row_file() {
    use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};
    use ferrosa_sstable::statistics::{read_statistics, write_statistics};
    use ferrosa_sstable::writer::SSTableWriter;

    let build = |schema: &TableSchema, row: Row, strip_trailer: bool| {
        let partition = Partition {
            key: key("k"),
            deletion: DeletionTime::new(7, 1),
            static_row: None,
            rows: vec![Arc::new(row)],
        };
        let header =
            crate::flush::build_serialization_header(schema, std::slice::from_ref(&partition));
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                ..WriteOptions::default()
            },
            header,
        );
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();
        let statistics = if strip_trailer {
            let mut stats = read_statistics(&output.statistics).unwrap();
            assert!(
                stats.write_time_bounds.is_some(),
                "the writer records bounds"
            );
            stats.write_time_bounds = None;
            write_statistics(&stats)
        } else {
            output.statistics
        };
        let reader = SSTableReader::open(SSTableComponents {
            data: output.data,
            partitions: output.partitions,
            rows: output.rows,
            filter: output.filter,
            compression_info: output.compression_info,
            statistics,
        })
        .unwrap();
        SstableDescriptor::from_reader("gen".into(), std::path::PathBuf::new(), &reader).point_skip
    };

    let kv = kv_schema(&["value"]);
    let row = || Arc::unwrap_or_clone(insert(40, &[(0, "v")]));
    assert_eq!(
        build(&kv, row(), false),
        Some(PointSkipBounds {
            max_timestamp: 40,
            has_partition_deletion: true,
            has_row_deletion: false,
        }),
        "the bound covers the newest cell and records the partition deletion"
    );
    assert_eq!(build(&kv, row(), true), None, "no trailer, no bounds");

    let mut clustered = kv_schema(&["value"]);
    clustered.clustering_columns = vec![ColumnDefinition {
        name: "ck".into(),
        type_name: "org.apache.cassandra.db.marshal.Int32Type".into(),
    }];
    let mut clustered_row = row();
    clustered_row.clustering = 1i32.to_be_bytes().to_vec();
    assert_eq!(
        build(&clustered, clustered_row, false),
        None,
        "a clustered table is out of scope"
    );

    let mut counter = kv_schema(&["value"]);
    counter.regular_columns[0].type_name =
        "org.apache.cassandra.db.marshal.CounterColumnType".into();
    let mut counter_row = row();
    counter_row.cells[0].1 = CellValue::live(7i64.to_be_bytes().to_vec(), 40);
    assert_eq!(build(&counter, counter_row, false), None, "counters merge");
}

/// I5: a quarantined generation that covers the key fails the read, even
/// when a newer full row would have let it be skipped.
#[test]
fn quarantined_sstable_fails_the_read_even_if_skippable() {
    let store = kv_store(&["value"]);
    let k = key("quarantine");
    write_and_flush(&store, &k, insert(10, &[(0, "old")]), 10);
    let old = generations_covering(&store, &k);
    assert_eq!(old.len(), 1);
    write_and_flush(&store, &k, insert(20, &[(0, "new")]), 20);
    assert_eq!(
        read_counting(&store, &k).1,
        1,
        "the old SSTable is skippable"
    );

    let view = store.view.load_full();
    let desc = view.sstables.iter().find(|d| d.gen == old[0]).unwrap();
    assert!(store.quarantine_sstable(&CorruptSstableId::from_descriptor(desc)));
    let err = store
        .read_limited_rows(&k, 1)
        .expect_err("a quarantined generation over the key must fail the read");
    assert!(
        matches!(err.kind(), ferrosa_common::ErrorKind::CorruptSstable { gen, .. } if *gen == old[0]),
        "{err:?}"
    );
}

/// I5: an SSTable that must be read and cannot be opened fails the read as
/// before. One whose bounds are dominated is never opened, so it cannot fail
/// the read: the answer provably does not depend on it.
#[test]
fn unreadable_sstable_fails_the_read_only_when_it_must_be_read() {
    let store = kv_store(&["value"]);
    let k = key("unreadable");
    write_and_flush(&store, &k, insert(10, &[(0, "old")]), 10);
    let old = generations_covering(&store, &k);
    assert_eq!(old.len(), 1);
    write_and_flush(&store, &k, insert(20, &[(0, "new")]), 20);

    // Point the old descriptor at a generation with no files.
    edit_descriptors(&store, |desc| {
        if desc.gen == old[0] {
            desc.gen = "no-such-generation".into();
        }
    });
    let (got, sstables_read) = read_counting(&store, &k);
    assert_eq!(cell_value(&got.unwrap(), 0), Some(b"new".to_vec()));
    assert_eq!(sstables_read, 1, "the dominated SSTable was not opened");

    // The same file with no bounds must be read, and its failure is loud.
    edit_descriptors(&store, |desc| {
        if desc.gen == "no-such-generation" {
            desc.point_skip = None;
        }
    });
    let err = store
        .read_limited_rows(&k, 1)
        .expect_err("an unreadable SSTable that must be read fails the read");
    assert!(
        matches!(err.kind(), ferrosa_common::ErrorKind::CorruptSstable { gen, .. } if gen == "no-such-generation"),
        "{err:?}"
    );
}

/// The exit is not attempted outside its scope: a clustered table reads
/// every SSTable.
#[test]
fn clustered_table_reads_every_sstable() {
    let mut schema = kv_schema(&["value"]);
    schema.clustering_columns = vec![ColumnDefinition {
        name: "ck".into(),
        type_name: "org.apache.cassandra.db.marshal.Int32Type".into(),
    }];
    let store: Store = TableStore::new(
        schema,
        InMemoryFlushTarget::new(),
        WriteOptions {
            compression: None,
            ..WriteOptions::default()
        },
    );
    let k = key("clustered");
    for i in 0..3 {
        let mut row = Arc::unwrap_or_clone(insert(10 + i, &[(0, "v")]));
        row.clustering = 1i32.to_be_bytes().to_vec();
        store.write(&k, Arc::new(row)).unwrap();
        store.flush().unwrap();
    }
    assert_eq!(read_counting(&store, &k).1, 3);
    assert_eq!(store.point_read_sstables_skipped_by_timestamp(), 0);
}

// ---------------------------------------------------------------------------
// I1: differential test
// ---------------------------------------------------------------------------

/// Deterministic generator (xorshift64*), so a failure names its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// One random mutation of a two-column row. Timestamps come from a small
/// range so ties and out-of-order writes are common.
fn random_mutation(rng: &mut Rng) -> Arc<Row> {
    let ts = 1 + rng.below(12) as i64;
    let ldt = 1_700_000_000 + rng.below(3) as i32;
    let value = |rng: &mut Rng| vec![b'a' + rng.below(4) as u8];
    let cell = |rng: &mut Rng, ts: i64| match rng.below(6) {
        0 => CellValue::tombstone(ts, ldt),
        1 => CellValue::expiring(value(rng), ts, 60 + rng.below(2) as i32, ldt),
        _ => CellValue::live(value(rng), ts),
    };
    // Which columns the mutation writes: a, b, or both.
    let columns: &[u16] = match rng.below(4) {
        0 => &[0],
        1 => &[1],
        _ => &[0, 1],
    };
    // Cells may carry their own timestamp, different from the row's.
    let mut cells = Vec::new();
    for column in columns {
        let cell_ts = if rng.below(4) == 0 {
            1 + rng.below(12) as i64
        } else {
            ts
        };
        cells.push((*column, cell(rng, cell_ts)));
    }
    let liveness = match rng.below(5) {
        0 => LivenessInfo::NONE,
        1 => LivenessInfo::with_ttl(ts, 60, ldt),
        _ => LivenessInfo::with_timestamp(ts),
    };
    match rng.below(10) {
        // Partition delete.
        0 => partition_delete(ts),
        // Row delete that also writes cells (a row tombstone, not the
        // partition-tombstone marker).
        1 => Arc::new(Row {
            clustering: vec![],
            cells,
            deletion: DeletionTime::new(1 + rng.below(12) as i64, ldt as u32),
            primary_key_liveness: liveness,
        }),
        _ => Arc::new(Row {
            clustering: vec![],
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: liveness,
        }),
    }
}

/// Read `k` with the exit on and off, limited and unlimited, and require the
/// same partition. Returns whether the exit skipped anything.
fn assert_exit_equals_full_merge(store: &Store, k: &DecoratedKey, context: &str) -> bool {
    let skipped_before = store.point_read_sstables_skipped_by_timestamp();
    store.set_point_read_early_exit(true);
    let limited = store.read_limited_rows(k, 1).unwrap();
    let unlimited = store.read_limited_rows(k, 0).unwrap();
    let skipped = store.point_read_sstables_skipped_by_timestamp() > skipped_before;
    store.set_point_read_early_exit(false);
    let full_limited = store.read_limited_rows(k, 1).unwrap();
    let full_unlimited = store.read_limited_rows(k, 0).unwrap();
    store.set_point_read_early_exit(true);
    assert_eq!(limited, full_limited, "{context}: limited read");
    assert_eq!(unlimited, full_unlimited, "{context}: unlimited read");
    skipped
}

/// I1: for random histories of inserts, overwrites, partial updates, cell
/// tombstones, TTL cells and liveness, row deletes, partition deletes and
/// flushes, a read with the exit equals the read that merges every source,
/// at every point of the history (so with data in the memtable, in SSTables,
/// and in both).
#[test]
fn early_exit_read_equals_full_merge_read() {
    const HISTORIES: u64 = 250;
    const STEPS: u64 = 30;
    let keys = [key("k0"), key("k1"), key("k2")];
    let mut reads_that_skipped = 0u64;
    let mut reads = 0u64;
    for seed in 1..=HISTORIES {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let store = kv_store(&["a", "b"]);
        for step in 0..STEPS {
            match rng.below(5) {
                0 => store.flush().unwrap(),
                _ => {
                    let k = &keys[rng.below(3) as usize];
                    store.write(k, random_mutation(&mut rng)).unwrap();
                }
            }
            for (i, k) in keys.iter().enumerate() {
                let context = format!("seed {seed} step {step} key k{i}");
                reads += 1;
                reads_that_skipped += u64::from(assert_exit_equals_full_merge(&store, k, &context));
            }
        }
    }
    assert!(
        reads_that_skipped > reads / 50,
        "the histories must exercise the exit, not only the fallback: \
         {reads_that_skipped} of {reads} reads skipped an SSTable"
    );
}

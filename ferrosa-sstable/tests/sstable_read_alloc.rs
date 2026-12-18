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

//! Allocation-count guard for the SSTable READ path.
//!
//! Counts the allocations of the reading thread (`ferrosa_alloc_count`); the
//! streaming reader does all its work there.
//!
//! Measured shape: decode `P` partitions × `R` rows through the real streaming
//! reader (`partitions_iter` + `next_partition`). The warm-up primes every
//! one-time lazy static and the reader's own bounded caches; the steady-state
//! delta is what the read loop itself allocates.
//!
//! This is the read-path counterpart to `row_encode_alloc.rs`: the target is
//! ZERO steady-state allocations per decoded row. `read_row` built a
//! `Vec<(usize, bool, String)>` (`col_meta`) per row — one `String` per column,
//! per row — which is O(columns) allocations per row on the hot scan path.

use std::sync::Arc;

use ferrosa_alloc_count::thread_allocations;
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::io::FileReadAt;
use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};
use ferrosa_sstable::statistics::SerializationHeader;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_sstable::writer::{SSTableWriter, WriteOptions};

#[global_allocator]
static GLOBAL: ferrosa_alloc_count::CountingAllocator = ferrosa_alloc_count::CountingAllocator;

const KS: &str = "org.apache.cassandra.db.marshal.BytesType";
const UTF8: &str = "org.apache.cassandra.db.marshal.UTF8Type";
const INT32: &str = "org.apache.cassandra.db.marshal.Int32Type";

/// Two simple regular columns, single Int32 clustering column.
fn header() -> SerializationHeader {
    SerializationHeader {
        min_timestamp: 0,
        min_local_deletion_time: 0,
        min_ttl: 0,
        max_timestamp: i64::MAX,
        key_type: KS.to_string(),
        clustering_types: vec![INT32.to_string()],
        static_columns: Vec::new(),
        regular_columns: vec![
            (b"c0".to_vec(), UTF8.to_string()),
            (b"c1".to_vec(), UTF8.to_string()),
        ],
        complex_collections: false,
    }
}

fn row(i: i32) -> Row {
    Row {
        clustering: i.to_be_bytes().to_vec(),
        cells: vec![
            (0, CellValue::live(b"v0".to_vec(), 1000)),
            (1, CellValue::live(b"v1".to_vec(), 1000)),
        ],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    }
}

fn partition(idx: usize, rows: usize) -> Partition {
    Partition {
        key: DecoratedKey::new(PartitionKey::new(format!("pk-{idx:016}").into_bytes())),
        deletion: DeletionTime::LIVE,
        static_row: None,
        rows: (0..rows as i32).map(row).map(Arc::new).collect(),
    }
}

fn build_and_open(n: usize, rows: usize) -> (tempfile::TempDir, SSTableReader<FileReadAt>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let staging = dir.path().join("staging");
    let options = WriteOptions {
        compression: None,
        bloom_fp_chance: 0.01,
        chunk_size: 16 * 1024,
        verify_output: false,
        format: Default::default(),
        output_cache: ferrosa_sstable::OutputCache::Plain,
    };
    let mut writer = SSTableWriter::new_file_backed(options, header(), staging.join("Data.raw"))
        .expect("writer");
    let mut parts: Vec<Partition> = (0..n).map(|i| partition(i, rows)).collect();
    parts.sort_by_key(|p| p.key.token);
    for p in &parts {
        writer.add_partition(p).expect("add_partition");
    }
    let files = writer.finish_to_directory(&staging).expect("finish");
    let components = SSTableComponents {
        data: FileReadAt::open(&files.data).expect("data"),
        partitions: FileReadAt::open(&files.partitions).expect("partitions"),
        rows: FileReadAt::open(&files.rows).expect("rows"),
        filter: std::fs::read(&files.filter).expect("filter"),
        compression_info: None,
        statistics: std::fs::read(&files.statistics).expect("stats"),
    };
    let reader = SSTableReader::open(components).expect("open");
    (dir, reader)
}

/// Scan every partition through the streaming reader and count allocations.
fn scan_allocs(reader: &SSTableReader<FileReadAt>) -> usize {
    let before = thread_allocations();
    let mut iter = reader.partitions_iter().expect("iter");
    while iter.next_partition().expect("next").is_some() {}
    thread_allocations() - before
}

/// The steady-state read loop must not allocate
/// per row: only the caller-visible `Vec<Row>`/`Vec<CellValue>` payloads (the
/// rows themselves) may allocate, and those are the return value, not waste.
#[test]
fn sstable_scan_steady_state_allocation_count() {
    const PARTITIONS: usize = 24;
    const ROWS: usize = 16;

    let (dir, reader) = build_and_open(PARTITIONS, ROWS);

    // Warm-up: primes the chunk cache and any lazily-built reader caches.
    let warm = scan_allocs(&reader);
    let steady = scan_allocs(&reader);

    let rows_scanned = PARTITIONS * ROWS;
    eprintln!(
        "SSTABLE_SCAN_ALLOC partitions={PARTITIONS} rows_per_partition={ROWS} \
         rows_scanned={rows_scanned} warmup_allocs={warm} steady_allocs={steady} \
         allocs_per_row={:.3} dir={}",
        steady as f64 / rows_scanned as f64,
        dir.path().display()
    );

    // Measured (this fixture: 2 simple columns, Int32 clustering):
    //   3552 allocs / 384 rows = 9.250 per row   (original)
    //   2400 allocs / 384 rows = 6.250 per row   (per-row `col_meta` table removed)
    //   2016 allocs / 384 rows = 5.250 per row   (per-row `present_columns` Vec removed)
    // — an exact 4-alloc/row drop across the two fixes.
    //
    // The remainder is the honest return payload: each decoded row owns a
    // clustering `Vec<u8>`, a `Vec<(u16, CellValue)>` of 2 cells, and two cell
    // value `Vec<u8>`s. Those are *constructed* by the decoder, so moving does
    // not remove them; only a caller-owned/pooled decode could, which is a
    // separate API change.
    //
    //   under 5 per row                           (compaction value cursors; the
    //                                             budget was tightened to 5)
    //   2016 allocs / 384 rows = 5.250 per row   (rows are shared: `Partition.rows`
    //                                             is `Vec<Arc<Row>>`, design A,
    //                                             2026-11-16 — one `Arc` header
    //                                             per decoded row, the price of
    //                                             every later reader and writer
    //                                             sharing the row instead of
    //                                             deep-copying it)
    //
    // Guard budget: 6/row, so it catches EITHER regression — the `col_meta`
    // table (+3/row -> 8.25) and the `present_columns` Vec (+1/row -> 6.25)
    // each trip it, while the current 5.25 clears it.
    const BUDGET_PER_ROW: usize = 6;
    let budget = rows_scanned * BUDGET_PER_ROW;
    assert!(
        steady <= budget,
        "REGRESSION: scan allocated {steady} times for {rows_scanned} rows ({:.3}/row), \
         over the {BUDGET_PER_ROW}/row budget ({budget}). `read_row`/`read_partition_projected` \
         must not build a per-row `col_meta` `Vec<(usize, bool, String)>` (one `String` per \
         column per row).",
        steady as f64 / rows_scanned as f64
    );

    let _ = dir;
}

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

//! A replica that streams a partition's rows in a different clustering order
//! than this build must still merge to each row exactly once, in the table's
//! typed order (t_f8252859).
//!
//! Ferrosa 0.38.10 (9204ae8ab, what installer 0.8.5 ships) predates
//! clustering-order version 2: it keeps and streams every partition's rows in
//! RAW BYTE order. This build keeps them in TYPED order. For a signed key the
//! two disagree: bytewise, `-1` (`ff ff ff ff`) sorts after `2`
//! (`00 00 00 02`). During a rolling upgrade a coordinator on this build
//! merges its own typed-order stream with 0.38.10 replicas' byte-order
//! streams, and the N-way merge paired rows by walking both in typed order —
//! so equal keys never met and the negative rows came back twice.
//!
//! The fixtures are not hand-made: each is the `RangeReadStreamChunk` payload
//! 0.38.10's own code produced. The capture ran 9204ae8ab's CQL write path
//! (`INSERT` through `run_ddl`, half the rows flushed to an SSTable, half left
//! in the memtable), its `StorageEngine::range_iter_fragmented` scan, and the
//! exact chunk construction of its `emit_chunk` (`partition_to_wire`, then
//! `bincode`). The tables were:
//!
//! ```text
//! ord   (p int, c int, v text, PRIMARY KEY (p, c))
//! dsc   (p int, c int, v text, PRIMARY KEY (p, c)) WITH CLUSTERING ORDER BY (c DESC)
//! multi (p int, a int, b bigint, v text, PRIMARY KEY (p, a, b))
//! stat  (p int, c int, s text static, v text, PRIMARY KEY (p, c))
//! ```
//!
//! with `p` in `0..2`, `c` (and `a`) in `{-3, -2, -1, 0, 1, 2}`, `b` in
//! `{-7, 7}`, and for `stat` a static `s` per partition, written together with
//! a row at `c = 5` (0.38.10's in-process harness refuses a static-only
//! `INSERT` with "table has 0 static column(s)").
//!
//! Oldest build tested against: 9204ae8ab (0.38.10-nightly).

use super::*;
use crate::raft::handlers::{partition_from_wire, RangeReadStreamChunkPayload};
use ferrosa_common::ClusteringComparator;

/// The partitions a 0.38.10 replica streams for `table`, decoded exactly as
/// `forward_remote_range_stream` decodes a chunk.
fn legacy_chunk(table: &str) -> Vec<Partition> {
    let path = format!(
        "{}/tests/fixtures/range_chunk_{table}_v0_38_10.bin",
        env!("CARGO_MANIFEST_DIR")
    );
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    let chunk: RangeReadStreamChunkPayload =
        bincode::deserialize(&bytes).unwrap_or_else(|e| panic!("decode {path}: {e}"));
    chunk
        .partitions
        .into_iter()
        .map(partition_from_wire)
        .collect()
}

/// The storage order of each fixture table on this build: every clustering
/// column ascending by its CQL type (a `DESC` column is reversed only when
/// rows are read, never in storage).
fn table_order(table: &str) -> ClusteringComparator {
    match table {
        "ord" | "dsc" | "stat" => ClusteringComparator::from_types(["int"]),
        "multi" => ClusteringComparator::from_types(["int", "bigint"]),
        other => panic!("no fixture table {other}"),
    }
}

/// The same rows as this build's own replica streams them: typed order.
fn typed(partitions: &[Partition], order: &ClusteringComparator) -> Vec<Partition> {
    partitions
        .iter()
        .cloned()
        .map(|mut p| {
            ferrosa_storage::merge::ensure_partition_rows_sorted(&mut p, order);
            p
        })
        .collect()
}

/// Split each partition into `<= k`-row fragments; only the first carries the
/// partition header, as every producer does.
fn fragments(partitions: Vec<Partition>, k: usize) -> Vec<Partition> {
    let mut out = Vec::new();
    for p in partitions {
        let mut chunks: Vec<Vec<Arc<ferrosa_sstable::types::Row>>> =
            p.rows.chunks(k).map(<[_]>::to_vec).collect();
        if chunks.is_empty() {
            chunks.push(Vec::new());
        }
        for (i, rows) in chunks.into_iter().enumerate() {
            out.push(Partition {
                key: p.key.clone(),
                deletion: if i == 0 {
                    p.deletion
                } else {
                    ferrosa_sstable::types::DeletionTime::LIVE
                },
                static_row: if i == 0 { p.static_row.clone() } else { None },
                rows,
            });
        }
    }
    out
}

/// Run the coordinator's N-way merge over `sources` and return what the
/// consumer receives: the emitted fragments, or the first error.
async fn merge(
    sources: Vec<Vec<Partition>>,
    k: usize,
    order: ClusteringComparator,
) -> Result<Vec<Partition>, ClusterError> {
    let (tx, mut rx) = mpsc::channel(1024);
    let cursors: Vec<_> = sources
        .into_iter()
        .map(|s| FragmentCursor::new(futures::stream::iter(s.into_iter().map(Ok))))
        .collect();
    let driver = tokio::spawn(run_fragment_merge_nway(cursors, k, tx, order));
    let mut out = Vec::new();
    while let Some(item) = rx.recv().await {
        out.push(item?);
    }
    driver.await.expect("merge task panicked");
    Ok(out)
}

/// Reassemble emitted fragments into one partition per key, as the CQL row
/// bridge reads them: rows concatenated, the header from the first fragment.
fn reassemble(fragments: Vec<Partition>) -> Vec<Partition> {
    let mut out: Vec<Partition> = Vec::new();
    for f in fragments {
        match out.last_mut() {
            Some(last) if last.key == f.key => last.rows.extend(f.rows),
            _ => out.push(f),
        }
    }
    out
}

/// The client-visible rows: `(partition key, static row, rows in order)`.
type Visible = Vec<(
    Vec<u8>,
    Option<ferrosa_sstable::types::Row>,
    Vec<Arc<ferrosa_sstable::types::Row>>,
)>;

fn visible(partitions: Vec<Partition>) -> Visible {
    partitions
        .into_iter()
        .map(|p| (p.key.key.as_bytes().to_vec(), p.static_row, p.rows))
        .collect()
}

/// The fixture must actually carry the defect's precondition, or the merge
/// assertions below prove nothing: every 0.38.10 partition is in raw byte
/// order, and at least one is NOT in typed order.
fn assert_fixture_is_legacy_order(table: &str, legacy: &[Partition], order: &ClusteringComparator) {
    // Raw byte order is the opaque-key comparator's order.
    let bytes = ClusteringComparator::from_types(["blob"]);
    for p in legacy {
        assert!(
            p.rows
                .is_sorted_by(|a, b| bytes.compare(&a.clustering, &b.clustering).is_le()),
            "{table}: a 0.38.10 partition is not in raw byte order"
        );
    }
    assert!(
        legacy.iter().any(|p| !p
            .rows
            .is_sorted_by(|a, b| order.compare(&a.clustering, &b.clustering).is_le())),
        "{table}: the 0.38.10 fixture is already in typed order, so it cannot \
         reproduce the mixed-order merge"
    );
}

/// CL=ALL through an upgraded coordinator: its own typed-order stream plus
/// two 0.38.10 replicas' byte-order streams. Every row must come back once,
/// in typed order, with its static row — for signed single, DESC, two-column
/// and static-row tables.
#[tokio::test]
async fn an_upgraded_coordinator_merges_0_38_10_replicas_without_duplicate_rows() {
    for table in ["ord", "dsc", "multi", "stat"] {
        let order = table_order(table);
        let legacy = legacy_chunk(table);
        assert_fixture_is_legacy_order(table, &legacy, &order);
        let expected = typed(&legacy, &order);
        let written: usize = legacy.iter().map(|p| p.rows.len()).sum();
        let k = crate::coordinator::stream_request_handler::stream_chunk_row_cap();

        for sources in [
            vec![expected.clone(), legacy.clone(), legacy.clone()],
            vec![legacy.clone(), expected.clone()],
        ] {
            let merged = merge(
                sources.into_iter().map(|s| fragments(s, k)).collect(),
                k,
                order.clone(),
            )
            .await
            .unwrap_or_else(|e| panic!("{table}: merge failed: {e}"));
            let merged = reassemble(merged);
            let returned: usize = merged.iter().map(|p| p.rows.len()).sum();
            assert_eq!(
                returned, written,
                "{table}: the merge returned {returned} rows for {written} written"
            );
            assert_eq!(
                visible(merged),
                visible(expected.clone()),
                "{table}: merged rows differ from the typed-order rows"
            );
        }
    }
}

/// Two 0.38.10 replicas alone (an upgraded coordinator that is not itself a
/// replica of the range): the merge must still return typed order, because
/// the CQL layer pages and resumes by the typed clustering position.
#[tokio::test]
async fn a_merge_of_only_0_38_10_replicas_returns_typed_order() {
    let order = table_order("ord");
    let legacy = legacy_chunk("ord");
    let k = crate::coordinator::stream_request_handler::stream_chunk_row_cap();
    let merged = merge(
        vec![fragments(legacy.clone(), k), fragments(legacy.clone(), k)],
        k,
        order.clone(),
    )
    .await
    .expect("merge failed");
    assert_eq!(visible(reassemble(merged)), visible(typed(&legacy, &order)));
}

/// A 0.38.10 partition WIDER than one fragment cannot be re-sorted without
/// holding the whole partition, which the bounded merge never does. Its order
/// breaks across a fragment boundary, and the merge must refuse loudly rather
/// than emit duplicated or misordered rows.
#[tokio::test]
async fn a_wide_0_38_10_partition_out_of_order_across_fragments_fails_loudly() {
    let order = table_order("ord");
    let legacy = legacy_chunk("ord");
    let expected = typed(&legacy, &order);
    // Two rows per fragment: the byte-order partition `0, 1, 2, -3, -2, -1`
    // splits as `[0, 1] [2, -3] [-2, -1]`; each fragment re-sorts on its own,
    // but `[-3, 2]` starts below the `1` already delivered.
    let k = 2;
    let result = merge(vec![fragments(expected, k), fragments(legacy, k)], k, order).await;
    let err = match result {
        Ok(fragments) => panic!(
            "the merge returned {} rows instead of refusing an out-of-order wide partition",
            fragments.iter().map(|p| p.rows.len()).sum::<usize>()
        ),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("out of clustering order"),
        "the refusal must name the cause, got: {err}"
    );
}

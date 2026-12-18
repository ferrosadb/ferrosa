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

//! Secondary-index reads of a `CLUSTERING ORDER BY (ck DESC)` table return
//! each partition's rows in the declared (descending) order (t_9d61cfdc).
//!
//! #699 applied the declared order to every SELECT read path except index
//! results, which kept storage order (ascending clustering within a
//! partition). Cassandra returns index results partition by partition, each
//! partition's rows in the table's clustering order.
//!
//! Covered: a global single-index read (unpaged and paged across page
//! boundaries that split a partition), an index intersection, and the keyed
//! in-partition index consult (`WHERE pk = ? AND v = ?`). Each goes through
//! `route_select_raw` and asserts clustering VALUES in order.

use super::*;

const KS: &str = "cidx";

fn int_cell(cell: &Option<CqlValue>) -> i32 {
    match cell {
        Some(CqlValue::Int(v)) => *v,
        other => panic!("expected an int cell, got {other:?}"),
    }
}

async fn exec(state: &SharedState, cql: &str) {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    run_ddl(state, &paging_ctx(&auth, &ks, None, None), cql).await;
}

/// `(pk, ck)` pairs in returned order.
async fn pk_ck_rows(state: &SharedState, cql: &str, page_size: Option<i32>) -> Vec<(i32, i32)> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let (rows, _pages) = collect_all_pages(state, &auth, &ks, cql, page_size).await;
    rows.iter()
        .map(|r| (int_cell(&r[0]), int_cell(&r[1])))
        .collect()
}

fn in_partition(rows: &[(i32, i32)], pk: i32) -> Vec<i32> {
    rows.iter()
        .filter(|(p, _)| *p == pk)
        .map(|(_, c)| *c)
        .collect()
}

/// A DESC table with an index on `v` and one on `w`. Partitions 0 and 1 each
/// hold matching rows (v = 7, w = 1) at several clustering keys, written out
/// of order and split across an SSTable and the memtable, plus non-matching
/// rows in between.
async fn indexed_desc_table(state: &SharedState) {
    exec(
        state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(
        state,
        "CREATE TABLE cidx.t (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) \
         WITH CLUSTERING ORDER BY (ck DESC)",
    )
    .await;
    exec(state, "CREATE INDEX t_v ON cidx.t (v)").await;
    exec(state, "CREATE INDEX t_w ON cidx.t (w)").await;
    let first = [(0, 2), (0, 5), (1, 30), (0, 4), (1, 10)];
    let second = [(0, 1), (1, 20), (0, 3), (1, 40)];
    for (pk, ck) in first {
        exec(
            state,
            &format!("INSERT INTO cidx.t (pk, ck, v, w) VALUES ({pk}, {ck}, 7, 1)"),
        )
        .await;
    }
    // A non-matching row inside each partition.
    exec(
        state,
        "INSERT INTO cidx.t (pk, ck, v, w) VALUES (0, 6, 8, 1)",
    )
    .await;
    exec(
        state,
        "INSERT INTO cidx.t (pk, ck, v, w) VALUES (1, 25, 8, 1)",
    )
    .await;
    state
        .engine
        .flush(&ferrosa_storage::TableId::new(KS, "t"))
        .unwrap_or_else(|e| panic!("flush {KS}.t: {e}"));
    for (pk, ck) in second {
        exec(
            state,
            &format!("INSERT INTO cidx.t (pk, ck, v, w) VALUES ({pk}, {ck}, 7, 1)"),
        )
        .await;
    }
}

const P0: [i32; 5] = [5, 4, 3, 2, 1];
const P1: [i32; 4] = [40, 30, 20, 10];

fn assert_desc_partitions(rows: &[(i32, i32)], what: &str) {
    assert_eq!(rows.len(), P0.len() + P1.len(), "{what}: rows {rows:?}");
    assert_eq!(in_partition(rows, 0), P0, "{what}: rows {rows:?}");
    assert_eq!(in_partition(rows, 1), P1, "{what}: rows {rows:?}");
    // Partitions are not interleaved: each partition's rows are contiguous.
    let mut seen = Vec::new();
    for (pk, _) in rows {
        if seen.last() != Some(pk) {
            assert!(!seen.contains(pk), "{what}: partition {pk} split: {rows:?}");
            seen.push(*pk);
        }
    }
}

#[tokio::test]
async fn single_index_read_of_a_desc_table_is_descending_within_each_partition() {
    let (state, _dir) = setup();
    indexed_desc_table(&state).await;
    let rows = pk_ck_rows(&state, "SELECT pk, ck FROM cidx.t WHERE v = 7", None).await;
    assert_desc_partitions(&rows, "unpaged single-index read");
}

#[tokio::test]
async fn paged_single_index_read_of_a_desc_table_keeps_descending_order_across_pages() {
    let (state, _dir) = setup();
    indexed_desc_table(&state).await;
    for page_size in [1, 2, 3, 4] {
        let rows = pk_ck_rows(
            &state,
            "SELECT pk, ck FROM cidx.t WHERE v = 7",
            Some(page_size),
        )
        .await;
        assert_desc_partitions(&rows, &format!("single-index read, page size {page_size}"));
    }
}

#[tokio::test]
async fn index_intersection_of_a_desc_table_is_descending_within_each_partition() {
    let (state, _dir) = setup();
    indexed_desc_table(&state).await;
    for page_size in [None, Some(2), Some(3)] {
        let rows = pk_ck_rows(
            &state,
            "SELECT pk, ck FROM cidx.t WHERE v = 7 AND w = 1",
            page_size,
        )
        .await;
        assert_desc_partitions(
            &rows,
            &format!("index intersection, page size {page_size:?}"),
        );
    }
}

#[tokio::test]
async fn keyed_index_read_of_a_desc_table_is_descending() {
    let (state, _dir) = setup();
    indexed_desc_table(&state).await;
    let rows = pk_ck_rows(
        &state,
        "SELECT pk, ck FROM cidx.t WHERE pk = 0 AND v = 7",
        None,
    )
    .await;
    assert_eq!(
        rows.iter().map(|(_, c)| *c).collect::<Vec<_>>(),
        P0,
        "keyed index read: rows {rows:?}"
    );
    let first = pk_ck_rows(
        &state,
        "SELECT pk, ck FROM cidx.t WHERE pk = 1 AND v = 7 LIMIT 1",
        None,
    )
    .await;
    assert_eq!(
        first,
        [(1, 40)],
        "keyed index read LIMIT 1 must be the greatest ck"
    );
}

/// Control: an ASC table's index read stays ascending.
#[tokio::test]
async fn single_index_read_of_an_asc_table_stays_ascending() {
    let (state, _dir) = setup();
    exec(
        &state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(
        &state,
        "CREATE TABLE cidx.a (pk int, ck int, v int, PRIMARY KEY (pk, ck))",
    )
    .await;
    exec(&state, "CREATE INDEX a_v ON cidx.a (v)").await;
    for ck in [3, 1, 2] {
        exec(
            &state,
            &format!("INSERT INTO cidx.a (pk, ck, v) VALUES (0, {ck}, 7)"),
        )
        .await;
    }
    for page_size in [None, Some(1), Some(2)] {
        let rows = pk_ck_rows(&state, "SELECT pk, ck FROM cidx.a WHERE v = 7", page_size).await;
        assert_eq!(in_partition(&rows, 0), [1, 2, 3], "page size {page_size:?}");
    }
}

/// An ASCENDING table whose `int` clustering key holds signed values, with an
/// index on `v` and one on `w` (t_81752c74). Index postings are kept in raw
/// byte order, where a negative `int` (sign bit set) sorts AFTER every
/// positive one, so the read path must put each partition's rows back into
/// the column's type order, and a paged read must neither skip nor repeat a
/// row when a page ends between the two orders.
async fn indexed_signed_asc_table(state: &SharedState) {
    exec(
        state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(
        state,
        "CREATE TABLE cidx.s (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck))",
    )
    .await;
    exec(state, "CREATE INDEX s_v ON cidx.s (v)").await;
    exec(state, "CREATE INDEX s_w ON cidx.s (w)").await;
    let first = [(0, 300), (0, -1), (1, 2), (0, 0), (1, -7)];
    let second = [(0, -5), (1, -300), (0, 1), (1, 70)];
    for (pk, ck) in first {
        exec(
            state,
            &format!("INSERT INTO cidx.s (pk, ck, v, w) VALUES ({pk}, {ck}, 7, 1)"),
        )
        .await;
    }
    // A non-matching row inside each partition.
    exec(
        state,
        "INSERT INTO cidx.s (pk, ck, v, w) VALUES (0, -2, 8, 1)",
    )
    .await;
    exec(
        state,
        "INSERT INTO cidx.s (pk, ck, v, w) VALUES (1, 3, 8, 1)",
    )
    .await;
    state
        .engine
        .flush(&ferrosa_storage::TableId::new(KS, "s"))
        .unwrap_or_else(|e| panic!("flush {KS}.s: {e}"));
    for (pk, ck) in second {
        exec(
            state,
            &format!("INSERT INTO cidx.s (pk, ck, v, w) VALUES ({pk}, {ck}, 7, 1)"),
        )
        .await;
    }
}

const S0: [i32; 5] = [-5, -1, 0, 1, 300];
const S1: [i32; 4] = [-300, -7, 2, 70];

fn assert_signed_partitions(rows: &[(i32, i32)], what: &str) {
    assert_eq!(in_partition(rows, 0), S0, "{what}: rows {rows:?}");
    assert_eq!(in_partition(rows, 1), S1, "{what}: rows {rows:?}");
    assert_eq!(rows.len(), S0.len() + S1.len(), "{what}: rows {rows:?}");
}

#[tokio::test]
async fn single_index_read_of_signed_int_clustering_is_in_type_order() {
    let (state, _dir) = setup();
    indexed_signed_asc_table(&state).await;
    for page_size in [None, Some(1), Some(2), Some(3)] {
        let rows = pk_ck_rows(&state, "SELECT pk, ck FROM cidx.s WHERE v = 7", page_size).await;
        assert_signed_partitions(
            &rows,
            &format!("single-index read, page size {page_size:?}"),
        );
    }
}

#[tokio::test]
async fn index_intersection_of_signed_int_clustering_is_in_type_order() {
    let (state, _dir) = setup();
    indexed_signed_asc_table(&state).await;
    for page_size in [None, Some(1), Some(2), Some(3)] {
        let rows = pk_ck_rows(
            &state,
            "SELECT pk, ck FROM cidx.s WHERE v = 7 AND w = 1",
            page_size,
        )
        .await;
        assert_signed_partitions(
            &rows,
            &format!("index intersection, page size {page_size:?}"),
        );
    }
}

/// A composite `(int, text)` clustering key, half the rows flushed to an
/// SSTable sidecar and half left in the memtable index. The stored encoding
/// length-prefixes each component, so raw byte order compares the int's sign
/// bit first and puts `-1` after `1` (t_81752c74).
async fn indexed_composite_table(state: &SharedState) {
    exec(
        state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(
        state,
        "CREATE TABLE cidx.c (pk int, a int, b text, v int, PRIMARY KEY (pk, a, b))",
    )
    .await;
    exec(state, "CREATE INDEX c_v ON cidx.c (v)").await;
    for (a, b) in [(1, "b"), (-1, "x"), (0, "zz")] {
        exec(
            state,
            &format!("INSERT INTO cidx.c (pk, a, b, v) VALUES (0, {a}, '{b}', 7)"),
        )
        .await;
    }
    state
        .engine
        .flush(&ferrosa_storage::TableId::new(KS, "c"))
        .unwrap_or_else(|e| panic!("flush {KS}.c: {e}"));
    for (a, b) in [(-1, "a"), (1, "a"), (-20, "q")] {
        exec(
            state,
            &format!("INSERT INTO cidx.c (pk, a, b, v) VALUES (0, {a}, '{b}', 7)"),
        )
        .await;
    }
}

const C0: [(i32, &str); 6] = [
    (-20, "q"),
    (-1, "a"),
    (-1, "x"),
    (0, "zz"),
    (1, "a"),
    (1, "b"),
];

async fn composite_rows(
    state: &SharedState,
    cql: &str,
    page_size: Option<i32>,
) -> Vec<(i32, String)> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let (rows, _pages) = collect_all_pages(state, &auth, &ks, cql, page_size).await;
    rows.iter()
        .map(|r| {
            let b = match &r[1] {
                Some(CqlValue::Text(s)) => s.as_str().to_string(),
                other => panic!("expected a text cell, got {other:?}"),
            };
            (int_cell(&r[0]), b)
        })
        .collect()
}

#[tokio::test]
async fn index_reads_of_composite_clustering_are_in_type_order() {
    let (state, _dir) = setup();
    indexed_composite_table(&state).await;
    let want: Vec<(i32, String)> = C0.iter().map(|(a, b)| (*a, b.to_string())).collect();
    for page_size in [None, Some(1), Some(2), Some(3)] {
        for cql in [
            "SELECT a, b FROM cidx.c WHERE v = 7",
            "SELECT a, b FROM cidx.c WHERE pk = 0 AND v = 7",
        ] {
            let rows = composite_rows(&state, cql, page_size).await;
            assert_eq!(rows, want, "{cql}, page size {page_size:?}");
        }
    }
}

#[tokio::test]
async fn keyed_index_read_of_signed_int_clustering_is_in_type_order() {
    let (state, _dir) = setup();
    indexed_signed_asc_table(&state).await;
    for page_size in [None, Some(1), Some(2), Some(3)] {
        let rows = pk_ck_rows(
            &state,
            "SELECT pk, ck FROM cidx.s WHERE pk = 0 AND v = 7",
            page_size,
        )
        .await;
        assert_eq!(
            rows.iter().map(|(_, c)| *c).collect::<Vec<_>>(),
            S0,
            "keyed index read, page size {page_size:?}: rows {rows:?}"
        );
    }
    let first = pk_ck_rows(
        &state,
        "SELECT pk, ck FROM cidx.s WHERE pk = 1 AND v = 7 LIMIT 1",
        None,
    )
    .await;
    assert_eq!(
        first,
        [(1, -300)],
        "keyed index read LIMIT 1 must be the least ck"
    );
}

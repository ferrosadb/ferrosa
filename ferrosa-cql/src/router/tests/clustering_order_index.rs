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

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

//! A table's declared `CLUSTERING ORDER BY` governs the order rows come back in.
//!
//! Filed as `specs/todo/bug-clustering-order-desc-ignored-on-read.md`: a table
//! declared `WITH CLUSTERING ORDER BY (ck DESC)` read back ASCENDING while
//! `system_schema.columns` recorded `desc`. Cassandra returns a partition's rows
//! in the declared order when the SELECT has no `ORDER BY`, and applications
//! (ferrosa-memory's classification history) rely on it for "newest first".
//!
//! Every case goes through `route` / `route_select_raw`, the CQL entry point,
//! and asserts the clustering VALUES in order. Each storage shape gets its own
//! case — memtable only, flushed SSTable, memtable + SSTable merge, a rebuilt
//! table registry — because a sort applied in one read path does not prove
//! the others.

use super::*;

const KS: &str = "corder";

fn select(cql: &str) -> SelectStatement {
    match crate::parser::parse(cql).unwrap() {
        Statement::Select(s) => s,
        other => panic!("expected SELECT, got {other:?}"),
    }
}

fn int_cell(cell: &Option<CqlValue>) -> i32 {
    match cell {
        Some(CqlValue::Int(v)) => *v,
        other => panic!("expected an int cell, got {other:?}"),
    }
}

/// Every row's integer columns, in the order the engine returned them.
async fn int_rows(state: &SharedState, cql: &str) -> Vec<Vec<i32>> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let ctx = paging_ctx(&auth, &ks, None, None);
    let res = route_select_raw(state, &ctx, &select(cql))
        .await
        .unwrap_or_else(|e| panic!("SELECT failed [{cql}]: {e}"));
    res.rows
        .iter()
        .map(|row| row.iter().map(int_cell).collect())
        .collect()
}

/// The single selected integer column of every row, in returned order.
async fn ints(state: &SharedState, cql: &str) -> Vec<i32> {
    int_rows(state, cql)
        .await
        .into_iter()
        .map(|row| {
            assert_eq!(row.len(), 1, "expected one selected column, got {row:?}");
            row[0]
        })
        .collect()
}

async fn exec(state: &SharedState, cql: &str) {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    run_ddl(state, &paging_ctx(&auth, &ks, None, None), cql).await;
}

async fn create_table(state: &SharedState, table_ddl: &str) {
    exec(
        state,
        &format!(
            "CREATE KEYSPACE IF NOT EXISTS {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(state, table_ddl).await;
}

async fn insert_cks(state: &SharedState, table: &str, pk: i32, cks: &[i32]) {
    for ck in cks {
        exec(
            state,
            &format!("INSERT INTO {KS}.{table} (pk, ck, v) VALUES ({pk}, {ck}, {ck})"),
        )
        .await;
    }
}

fn flush(state: &SharedState, table: &str) {
    state
        .engine
        .flush(&ferrosa_storage::TableId::new(KS, table))
        .unwrap_or_else(|e| panic!("flush {KS}.{table}: {e}"));
}

async fn desc_table(state: &SharedState) {
    create_table(
        state,
        "CREATE TABLE corder.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) \
         WITH CLUSTERING ORDER BY (ck DESC)",
    )
    .await;
}

#[tokio::test]
async fn desc_table_reads_descending_from_the_memtable() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;

    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0").await,
        [3, 2, 1]
    );
    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0 LIMIT 1").await,
        [3],
        "LIMIT 1 on a DESC table must return the greatest clustering key"
    );
}

#[tokio::test]
async fn desc_table_reads_descending_from_a_flushed_sstable() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;
    flush(&state, "t");

    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0").await,
        [3, 2, 1]
    );
    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0 LIMIT 1").await,
        [3]
    );
}

#[tokio::test]
async fn desc_table_reads_descending_across_a_memtable_and_sstable_merge() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[1, 4]).await;
    flush(&state, "t");
    insert_cks(&state, "t", 0, &[3, 2]).await;

    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0").await,
        [4, 3, 2, 1]
    );
    assert_eq!(
        ints(&state, "SELECT ck FROM corder.t WHERE pk = 0 LIMIT 1").await,
        [4]
    );
}

#[tokio::test]
async fn desc_table_reads_descending_within_each_partition_of_a_scan() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;
    insert_cks(&state, "t", 1, &[20, 10, 30]).await;

    let rows = int_rows(&state, "SELECT pk, ck FROM corder.t").await;
    let in_partition =
        |pk: i32| -> Vec<i32> { rows.iter().filter(|r| r[0] == pk).map(|r| r[1]).collect() };
    assert_eq!(in_partition(0), [3, 2, 1], "full scan rows: {rows:?}");
    assert_eq!(in_partition(1), [30, 20, 10], "full scan rows: {rows:?}");
}

#[tokio::test]
async fn desc_table_keeps_descending_order_across_page_boundaries() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[3, 5, 1]).await;
    flush(&state, "t");
    insert_cks(&state, "t", 0, &[2, 4]).await;

    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let (rows, pages) = collect_all_pages(
        &state,
        &auth,
        &ks,
        "SELECT ck FROM corder.t WHERE pk = 0",
        Some(2),
    )
    .await;
    let cks: Vec<i32> = rows.iter().map(|r| int_cell(&r[0])).collect();
    assert_eq!(cks, [5, 4, 3, 2, 1]);
    assert_eq!(pages, 3, "five rows at page size 2 must take three pages");
}

#[tokio::test]
async fn desc_table_reads_descending_for_each_partition_of_an_in_list() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;
    insert_cks(&state, "t", 1, &[20, 10]).await;
    flush(&state, "t");

    let rows = int_rows(&state, "SELECT pk, ck FROM corder.t WHERE pk IN (0, 1)").await;
    let in_partition =
        |pk: i32| -> Vec<i32> { rows.iter().filter(|r| r[0] == pk).map(|r| r[1]).collect() };
    assert_eq!(in_partition(0), [3, 2, 1], "IN rows: {rows:?}");
    assert_eq!(in_partition(1), [20, 10], "IN rows: {rows:?}");
}

/// The prepared single-partition fast path (what drivers hit with a bound
/// `WHERE pk = ?`) must never answer a DESC table in storage order.
#[tokio::test]
async fn prepared_partition_read_of_a_desc_table_is_never_ascending() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;

    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let ctx = paging_ctx(&auth, &ks, None, None);
    for cql in [
        "SELECT ck FROM corder.t WHERE pk = ?",
        "SELECT * FROM corder.t WHERE pk = ?",
        "SELECT ck FROM corder.t WHERE pk = ? LIMIT 1",
    ] {
        let bound = [Term::IntegerLiteral(0)];
        // `None` means the fast path declined and the general path (covered
        // above) serves the query, as the connection handler does.
        if let Some(result) = route_prepared_select_fast(&state, &ctx, &select(cql), &bound).await {
            let RouteResult::Result(body) = result.unwrap() else {
                panic!("expected rows for [{cql}]");
            };
            let cks = extract_int_column_values(&body, "ck");
            let expected: &[i32] = if cql.ends_with("LIMIT 1") {
                &[3]
            } else {
                &[3, 2, 1]
            };
            assert_eq!(cks, expected, "prepared fast path answered [{cql}]");
        }
    }
}

#[tokio::test]
async fn desc_table_honours_an_explicit_order_by() {
    let (state, _dir) = setup();
    desc_table(&state).await;
    insert_cks(&state, "t", 0, &[2, 1, 3]).await;

    assert_eq!(
        ints(
            &state,
            "SELECT ck FROM corder.t WHERE pk = 0 ORDER BY ck ASC"
        )
        .await,
        [1, 2, 3]
    );
    assert_eq!(
        ints(
            &state,
            "SELECT ck FROM corder.t WHERE pk = 0 ORDER BY ck DESC"
        )
        .await,
        [3, 2, 1]
    );
}

#[tokio::test]
async fn asc_table_stays_ascending() {
    let (state, _dir) = setup();
    create_table(
        &state,
        "CREATE TABLE corder.a (pk int, ck int, v int, PRIMARY KEY (pk, ck)) \
         WITH CLUSTERING ORDER BY (ck ASC)",
    )
    .await;
    insert_cks(&state, "a", 0, &[2, 1]).await;
    flush(&state, "a");
    insert_cks(&state, "a", 0, &[3]).await;

    assert_eq!(
        ints(&state, "SELECT ck FROM corder.a WHERE pk = 0").await,
        [1, 2, 3]
    );
    assert_eq!(
        ints(&state, "SELECT ck FROM corder.a WHERE pk = 0 LIMIT 1").await,
        [1]
    );
}

#[tokio::test]
async fn mixed_asc_desc_clustering_columns_order_each_column_its_own_way() {
    let (state, _dir) = setup();
    create_table(
        &state,
        "CREATE TABLE corder.m (pk int, a int, b int, v int, PRIMARY KEY (pk, a, b)) \
         WITH CLUSTERING ORDER BY (a ASC, b DESC)",
    )
    .await;
    for (a, b) in [(2, 1), (1, 1), (2, 2)] {
        exec(
            &state,
            &format!("INSERT INTO corder.m (pk, a, b, v) VALUES (0, {a}, {b}, 0)"),
        )
        .await;
    }
    flush(&state, "m");
    exec(
        &state,
        "INSERT INTO corder.m (pk, a, b, v) VALUES (0, 1, 2, 0)",
    )
    .await;

    assert_eq!(
        int_rows(&state, "SELECT a, b FROM corder.m WHERE pk = 0").await,
        [vec![1, 2], vec![1, 1], vec![2, 2], vec![2, 1]]
    );
}

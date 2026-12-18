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

//! A `CLUSTERING ORDER BY (ck DESC)` table still reads newest-first after the
//! node restarts (t_25bab77a).
//!
//! #699 reads the declared order from `TableMetadata.clustering_key` on every
//! SELECT. That only holds after a restart if the order survives the schema
//! round trip (the `schema.json` registry snapshot node startup restores
//! from) and the rows come back from SSTables alone. Each case writes,
//! flushes, shuts the engine down, DROPS the whole state, reopens engine and
//! registry from the data directory (`reopen_state`, which mirrors
//! `ferrosa/src/main.rs` startup) and reads through `route_select_raw`.

use super::*;

const KS: &str = "crestart";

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

async fn exec(state: &SharedState, cql: &str) {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    run_ddl(state, &paging_ctx(&auth, &ks, None, None), cql).await;
}

async fn cks(state: &SharedState, cql: &str) -> Vec<i32> {
    let auth = dev_auth();
    let ks = Some(KS.to_string());
    let ctx = paging_ctx(&auth, &ks, None, None);
    let res = route_select_raw(state, &ctx, &select(cql))
        .await
        .unwrap_or_else(|e| panic!("SELECT failed [{cql}]: {e}"));
    res.rows.iter().map(|r| int_cell(&r[0])).collect()
}

/// The declared order the reopened registry reports for `table`'s `ck`.
fn declared_order(state: &SharedState, table: &str) -> ferrosa_schema::ClusteringOrder {
    let snap = state.schema.snapshot();
    let meta = snap
        .tables
        .get(&(KS.to_string(), table.to_string()))
        .unwrap_or_else(|| panic!("{KS}.{table} missing from the reopened registry"));
    assert_eq!(meta.clustering_key.len(), 1, "one clustering column");
    meta.clustering_key[0].1
}

fn shut_down(state: SharedState) {
    state.engine.shutdown().expect("engine shutdown");
    drop(state);
}

#[tokio::test]
async fn desc_table_reads_newest_first_after_a_restart() {
    let (state, dir) = setup();
    exec(
        &state,
        &format!(
            "CREATE KEYSPACE {KS} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;
    exec(
        &state,
        "CREATE TABLE crestart.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) \
         WITH CLUSTERING ORDER BY (ck DESC)",
    )
    .await;
    // Control table: ASC must stay ascending across the same restart.
    exec(
        &state,
        "CREATE TABLE crestart.a (pk int, ck int, v int, PRIMARY KEY (pk, ck))",
    )
    .await;
    for ck in [200, 100, 400] {
        for table in ["t", "a"] {
            exec(
                &state,
                &format!("INSERT INTO crestart.{table} (pk, ck, v) VALUES (0, {ck}, 0)"),
            )
            .await;
        }
    }
    for table in ["t", "a"] {
        state
            .engine
            .flush(&ferrosa_storage::TableId::new(KS, table))
            .unwrap_or_else(|e| panic!("flush {KS}.{table}: {e}"));
    }
    exec(
        &state,
        "INSERT INTO crestart.t (pk, ck, v) VALUES (0, 300, 0)",
    )
    .await;
    exec(
        &state,
        "INSERT INTO crestart.a (pk, ck, v) VALUES (0, 300, 0)",
    )
    .await;
    // Shutdown flushes the memtable, so both writes are in SSTables.
    shut_down(state);

    let state = reopen_state(dir.path());
    assert_eq!(
        declared_order(&state, "t"),
        ferrosa_schema::ClusteringOrder::Desc,
        "the reopened registry must still declare ck DESC"
    );
    assert_eq!(
        cks(&state, "SELECT ck FROM crestart.t WHERE pk = 0").await,
        [400, 300, 200, 100],
        "DESC table after restart"
    );
    assert_eq!(
        cks(&state, "SELECT ck FROM crestart.t WHERE pk = 0 LIMIT 1").await,
        [400],
        "LIMIT 1 on a DESC table after restart must be the newest row"
    );
    assert_eq!(
        cks(&state, "SELECT ck FROM crestart.t").await,
        [400, 300, 200, 100],
        "full scan of a DESC table after restart"
    );
    assert_eq!(
        cks(&state, "SELECT ck FROM crestart.a WHERE pk = 0").await,
        [100, 200, 300, 400],
        "ASC control after restart"
    );

    // A second restart with a write that only reached the commit log (no
    // flush, no shutdown): replay must land it in declared order too.
    exec(
        &state,
        "INSERT INTO crestart.t (pk, ck, v) VALUES (0, 500, 0)",
    )
    .await;
    drop(state);
    let state = reopen_state(dir.path());
    assert_eq!(
        cks(&state, "SELECT ck FROM crestart.t WHERE pk = 0 LIMIT 2").await,
        [500, 400],
        "DESC table after a commit-log-replay restart"
    );
}

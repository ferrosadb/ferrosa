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

//! Which row a statement means, when its key is empty, null or incomplete.
//!
//! A DELETE that names a row must never delete the partition (t_2f8f982c). In a
//! table with one clustering column, `''` encodes to no bytes, and a row
//! tombstone with no clustering bytes means "delete this partition". So
//! `DELETE FROM t WHERE pk = 1 AND ck = ''` answered success and removed every
//! row of partition 1. `ck = null` did the same for any type, and so did a
//! restriction on a column that is not part of the key, which was ignored.
//!
//! Each statement runs on its own table of three rows. The rows are read back
//! from the memtable, after a flush, and after the node is opened again.

#![cfg(feature = "test-util")]

use std::path::Path;
use std::sync::Arc;

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cql::ast::Statement;
use ferrosa_cql::error::CqlError;
use ferrosa_cql::router::{route, route_select_raw, RequestContext, SharedState};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_storage::TableId;

const KS: &str = "del";

fn open(dir: &Path) -> Arc<SharedState> {
    let state = ferrosa_cql::test_util::standalone_for_test(dir);
    let saved = ferrosa_storage::schema_snapshot::SchemaSnapshotStore::new(dir)
        .load()
        .expect("read the schema snapshot");
    if let Some(snapshot) = saved {
        state.schema.apply_snapshot(snapshot).expect("apply schema");
        for table in state.schema.snapshot().tables.values() {
            if table.keyspace == KS {
                let storage_schema = table.to_storage_schema();
                state.engine.register_table(storage_schema).unwrap();
            }
        }
    }
    state
}

async fn run(state: &SharedState, cql: &str) -> Result<(), CqlError> {
    with_context(|ctx| async move {
        let statement = ferrosa_cql::parser::parse(cql)?;
        route(state, &ctx, statement).await.map(|_| ())
    })
    .await
}

async fn with_context<'a, T, F>(call: impl FnOnce(RequestContext<'static>) -> F) -> T
where
    F: std::future::Future<Output = T> + 'a,
{
    static AUTH: std::sync::LazyLock<AuthContext> = std::sync::LazyLock::new(|| AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    });
    static KEYSPACE: std::sync::LazyLock<Option<String>> =
        std::sync::LazyLock::new(|| Some(KS.to_string()));
    call(RequestContext {
        auth: &AUTH,
        current_keyspace: &KEYSPACE,
        consistency: ConsistencyLevel::One,
        serial_consistency: None,
        paging: ferrosa_cql::paging::PagingParams {
            page_size: None,
            paging_state: None,
        },
        client_address: "127.0.0.1:40000".into(),
        protocol_version: 4,
    })
    .await
}

async fn must(state: &SharedState, cql: &str) {
    run(state, cql)
        .await
        .unwrap_or_else(|e| panic!("{cql}: {e}"));
}

async fn row_count(state: &SharedState, table: &str) -> usize {
    let cql = format!("SELECT v FROM {KS}.{table} WHERE pk = 1");
    let Statement::Select(select) = ferrosa_cql::parser::parse(&cql).unwrap() else {
        panic!("not a SELECT: {cql}");
    };
    with_context(|ctx| async move {
        let selected = route_select_raw(state, &ctx, &select).await;
        selected.unwrap_or_else(|e| panic!("{cql}: {e}")).rows.len()
    })
    .await
}

/// A statement that names no existing row, on a table of its own.
struct Case {
    columns: &'static str,
    key: &'static str,
    /// The clustering values of the three rows.
    rows: [&'static str; 3],
    /// `{t}` is the table.
    statement: &'static str,
    /// The column the refusal must name.
    names: &'static str,
}

const TEXT: (&str, [&str; 3]) = ("ck text", ["'a'", "'b'", "'c'"]);
const BLOB: (&str, [&str; 3]) = ("ck blob", ["0x61", "0x62", "0x63"]);
const INT: (&str, [&str; 3]) = ("ck int", ["1", "2", "3"]);

const fn one_column(table: (&'static str, [&'static str; 3]), statement: &'static str) -> Case {
    Case {
        columns: table.0,
        key: "ck",
        rows: table.1,
        statement,
        names: "ck",
    }
}

const fn two_columns(statement: &'static str, names: &'static str) -> Case {
    Case {
        columns: "a text, b text",
        key: "a, b",
        rows: ["'x', 'a'", "'x', 'b'", "'y', 'a'"],
        statement,
        names,
    }
}

const CASES: &[Case] = &[
    one_column(TEXT, "DELETE FROM del.{t} WHERE pk = 1 AND ck = ''"),
    one_column(BLOB, "DELETE FROM del.{t} WHERE pk = 1 AND ck = 0x"),
    one_column(TEXT, "DELETE FROM del.{t} WHERE pk = 1 AND ck = null"),
    one_column(INT, "DELETE FROM del.{t} WHERE pk = 1 AND ck = null"),
    one_column(TEXT, "DELETE v FROM del.{t} WHERE pk = 1 AND ck = ''"),
    one_column(
        TEXT,
        "DELETE FROM del.{t} WHERE pk = 1 AND ck = '' IF EXISTS",
    ),
    one_column(
        TEXT,
        "DELETE FROM del.{t} WHERE pk = 1 AND ck = '' IF v = 'old'",
    ),
    one_column(
        TEXT,
        "BEGIN BATCH DELETE FROM del.{t} WHERE pk = 1 AND ck = ''; APPLY BATCH",
    ),
    one_column(
        TEXT,
        "BEGIN UNLOGGED BATCH DELETE FROM del.{t} WHERE pk = 1 AND ck = ''; APPLY BATCH",
    ),
    one_column(
        TEXT,
        "UPDATE del.{t} SET v = 'new' WHERE pk = 1 AND ck = ''",
    ),
    one_column(
        TEXT,
        "UPDATE del.{t} SET v = 'new' WHERE pk = 1 AND ck = '' IF EXISTS",
    ),
    one_column(
        TEXT,
        "INSERT INTO del.{t} (pk, ck, v) VALUES (1, '', 'new')",
    ),
    two_columns("DELETE FROM del.{t} WHERE pk = 1 AND b = 'a'", "a"),
    two_columns("DELETE FROM del.{t} WHERE pk = 1 AND a = 'x'", "b"),
    two_columns(
        "DELETE FROM del.{t} WHERE pk = 1 AND a = null AND b = 'a'",
        "a",
    ),
    Case {
        names: "v",
        ..one_column(TEXT, "DELETE FROM del.{t} WHERE pk = 1 AND v = 'old'")
    },
    Case {
        names: "nope",
        ..one_column(TEXT, "DELETE FROM del.{t} WHERE pk = 1 AND nope = 'old'")
    },
    Case {
        names: "v",
        ..one_column(
            TEXT,
            "BEGIN BATCH DELETE FROM del.{t} WHERE pk = 1 AND v = 'old'; APPLY BATCH",
        )
    },
];

#[tokio::test]
async fn a_statement_that_names_a_row_leaves_the_rest_of_the_partition() {
    let dir = tempfile::tempdir().unwrap();
    let state = open(dir.path());
    must(
        &state,
        "CREATE KEYSPACE del WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 1}",
    )
    .await;

    let mut wrong = Vec::new();
    for (n, case) in CASES.iter().enumerate() {
        let table = format!("t{n}");
        let (columns, key) = (case.columns, case.key);
        must(
            &state,
            &format!(
                "CREATE TABLE del.{table} (pk int, {columns}, v text, PRIMARY KEY (pk, {key}))"
            ),
        )
        .await;
        for row in case.rows {
            let insert = format!("INSERT INTO del.{table} (pk, {key}, v) VALUES (1, {row}, 'old')");
            must(&state, &insert).await;
        }

        let statement = case.statement.replace("{t}", &table);
        match run(&state, &statement).await {
            Ok(()) => wrong.push(format!("{statement}: accepted")),
            Err(e) if !e.to_string().contains(&format!("'{}'", case.names)) => {
                wrong.push(format!("{statement}: does not name {}: {e}", case.names))
            }
            Err(_) => {}
        }
        let rows = row_count(&state, &table).await;
        if rows != 3 {
            wrong.push(format!("{statement}: {rows} of 3 rows left in memory"));
        }
        state.engine.flush(&TableId::new(KS, &table)).unwrap();
        let rows = row_count(&state, &table).await;
        if rows != 3 {
            wrong.push(format!("{statement}: {rows} of 3 rows left after a flush"));
        }
    }

    state.engine.shutdown().unwrap();
    drop(state);
    let state = open(dir.path());
    for (n, case) in CASES.iter().enumerate() {
        let rows = row_count(&state, &format!("t{n}")).await;
        if rows != 3 {
            let statement = case.statement.replace("{t}", &format!("t{n}"));
            wrong.push(format!(
                "{statement}: {rows} of 3 rows left after a restart"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Two clustering columns keep their lengths, so `''` is an ordinary value.
#[tokio::test]
async fn an_empty_value_in_a_compound_key_deletes_only_its_row() {
    let dir = tempfile::tempdir().unwrap();
    let state = open(dir.path());
    for cql in [
        "CREATE KEYSPACE del WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE TABLE del.t (pk int, a text, b text, v text, PRIMARY KEY (pk, a, b))",
        "INSERT INTO del.t (pk, a, b, v) VALUES (1, '', '', 'old')",
        "INSERT INTO del.t (pk, a, b, v) VALUES (1, '', 'b', 'old')",
        "INSERT INTO del.t (pk, a, b, v) VALUES (1, 'a', '', 'old')",
        "DELETE FROM del.t WHERE pk = 1 AND a = '' AND b = ''",
    ] {
        must(&state, cql).await;
    }
    assert_eq!(row_count(&state, "t").await, 2);
    state.engine.flush(&TableId::new(KS, "t")).unwrap();
    assert_eq!(row_count(&state, "t").await, 2);
}

/// A DELETE by partition key alone still deletes the partition.
#[tokio::test]
async fn a_statement_that_names_the_partition_deletes_it() {
    let dir = tempfile::tempdir().unwrap();
    let state = open(dir.path());
    for cql in [
        "CREATE KEYSPACE del WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE TABLE del.t (pk int, ck text, v text, PRIMARY KEY (pk, ck))",
        "INSERT INTO del.t (pk, ck, v) VALUES (1, 'a', 'old')",
        "INSERT INTO del.t (pk, ck, v) VALUES (1, 'b', 'old')",
        "DELETE FROM del.t WHERE pk = 1",
    ] {
        must(&state, cql).await;
    }
    assert_eq!(row_count(&state, "t").await, 0);
}

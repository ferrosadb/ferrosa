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

//! The SQL jdx/mr-boxington-cache's PostgreSQL metadata store runs, through a real
//! driver against an in-process listener (`specs/in-process/pg-mbx-cache-sql.md`).
//!
//! sqlx is not a dependency; `tokio-postgres` speaks the same extended protocol, and
//! each statement here is copied from `mr-boxington-cache/src/metadata/postgres.rs`,
//! its migrations, or sqlx's migrator.

#[path = "common/pg_server.rs"]
mod pg_server;

use std::time::Duration;

use pg_server::{connect, start_server_with_ddl};

fn sqlstate(error: &tokio_postgres::Error) -> String {
    error
        .code()
        .map(|c| c.code().to_string())
        .unwrap_or_else(|| panic!("expected a server error, got {error}"))
}

// ---- item 1: session-level advisory locks (sqlx's migrator) ---------------------

#[tokio::test]
async fn sqlx_migrator_lock_and_unlock_with_a_bigint_parameter() {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    // sqlx: `SELECT pg_advisory_lock($1)` with the database-derived i64 key.
    let key: i64 = 4_243_121_970_412_354_311;
    client
        .execute("SELECT pg_advisory_lock($1)", &[&key])
        .await
        .expect("pg_advisory_lock($1)");
    let row = client
        .query_one("SELECT pg_advisory_unlock($1)", &[&key])
        .await
        .expect("pg_advisory_unlock($1)");
    assert!(row.get::<_, bool>(0), "the key was held, so unlock is true");
}

#[tokio::test]
async fn a_held_key_excludes_another_session_until_unlocked() {
    let server = start_server_with_ddl().await;
    let a = connect(server.port).await;
    let b = connect(server.port).await;
    let got = |row: tokio_postgres::Row| row.get::<_, bool>(0);
    assert!(got(a
        .query_one("SELECT pg_try_advisory_lock(42)", &[])
        .await
        .unwrap()));
    assert!(!got(b
        .query_one("SELECT pg_try_advisory_lock(42)", &[])
        .await
        .unwrap()));
    assert!(got(a
        .query_one("SELECT pg_advisory_unlock(42)", &[])
        .await
        .unwrap()));
    assert!(got(b
        .query_one("SELECT pg_try_advisory_lock(42)", &[])
        .await
        .unwrap()));
    assert!(
        !got(a
            .query_one("SELECT pg_advisory_unlock(42)", &[])
            .await
            .unwrap()),
        "a no longer holds it"
    );
}

#[tokio::test]
async fn a_blocked_lock_proceeds_when_the_holder_disconnects() {
    let server = start_server_with_ddl().await;
    let a = connect(server.port).await;
    let b = connect(server.port).await;
    a.simple_query("SELECT pg_advisory_lock(7)").await.unwrap();
    let waiter = tokio::spawn(async move {
        b.simple_query("SELECT pg_advisory_lock(7)")
            .await
            .map(|_| b)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "b waits while a holds key 7");
    drop(a);
    let b = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("b was not released when a disconnected")
        .expect("waiter panicked")
        .expect("b's lock failed");
    let row = b
        .query_one("SELECT pg_advisory_unlock(7)", &[])
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));
}

#[tokio::test]
async fn the_result_columns_are_named_and_typed_as_postgresql_does() {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    let stmt = client
        .prepare("SELECT pg_try_advisory_lock($1)")
        .await
        .unwrap();
    assert_eq!(stmt.params(), &[tokio_postgres::types::Type::INT8]);
    assert_eq!(stmt.columns()[0].name(), "pg_try_advisory_lock");
    assert_eq!(
        stmt.columns()[0].type_(),
        &tokio_postgres::types::Type::BOOL
    );
    let stmt = client
        .prepare("SELECT pg_advisory_lock($1) AS held")
        .await
        .unwrap();
    assert_eq!(stmt.columns()[0].name(), "held");
    assert_eq!(
        stmt.columns()[0].type_(),
        &tokio_postgres::types::Type::VOID
    );
}

#[tokio::test]
async fn a_deadlocked_wait_is_refused_with_40p01() {
    let server = start_server_with_ddl().await;
    let a = connect(server.port).await;
    let b = connect(server.port).await;
    a.simple_query("SELECT pg_advisory_lock(1)").await.unwrap();
    b.simple_query("SELECT pg_advisory_lock(2)").await.unwrap();
    let waiter = tokio::spawn(async move {
        let r = a
            .simple_query("SELECT pg_advisory_lock(2)")
            .await
            .map(|_| ());
        (a, r)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = b
        .simple_query("SELECT pg_advisory_lock(1)")
        .await
        .expect_err("b waiting for a's key closes a cycle");
    assert_eq!(sqlstate(&err), "40P01");
    drop(b);
    let (_a, r) = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("a was not released when b disconnected")
        .expect("waiter panicked");
    r.expect("a gets key 2 once b is gone");
}

#[tokio::test]
async fn a_cluster_node_refuses_taking_an_advisory_lock_rather_than_exclude_only_locally() {
    let committer: std::sync::Arc<dyn ferrosa_storage::accord::TransactionCommitter> =
        std::sync::Arc::new(ferrosa_storage::accord::MockTransactionCommitter::new());
    let server = pg_server::start_server_with_accord(
        0,
        ferrosa_postgres::PortalLimits::default(),
        ferrosa_postgres::AccordAccess::fixed(committer),
    )
    .await;
    let client = connect(server.port).await;
    for sql in [
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_try_advisory_lock(1)",
    ] {
        let err = client.simple_query(sql).await.expect_err(sql);
        assert_eq!(sqlstate(&err), "0A000", "{sql}");
    }
    let err = client
        .query_one("SELECT pg_try_advisory_lock($1)", &[&1_i64])
        .await
        .expect_err("extended protocol too");
    assert_eq!(sqlstate(&err), "0A000");
    // Unlock takes nothing: a session that holds nothing gets PostgreSQL's `false`.
    let row = client
        .query_one("SELECT pg_advisory_unlock(1)", &[])
        .await
        .expect("unlock");
    assert!(!row.get::<_, bool>(0));
}

// ---- item 2: jsonb ->, ->>, ?, jsonb_typeof ----------------------------------------

#[tokio::test]
async fn mbx_cache_result_unwrap_migration_rewrites_only_wrapped_objects() {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    client
        .batch_execute("CREATE TABLE action_results (id BIGINT PRIMARY KEY, result JSONB NOT NULL)")
        .await
        .expect("create");
    client
        .batch_execute(
            "INSERT INTO action_results (id, result) VALUES \
             (1, '{\"result\":{\"exit_code\":0}}'), \
             (2, '{\"exit_code\":1}'), \
             (3, '{\"result\":[1]}')",
        )
        .await
        .expect("insert");
    // Verbatim from mbx-cache's migration.
    let changed = client
        .execute(
            "UPDATE action_results SET result = result -> 'result' WHERE result ? 'result' \
             AND jsonb_typeof(result -> 'result') = 'object'",
            &[],
        )
        .await
        .expect("migration update");
    assert_eq!(changed, 1);
    let rows = client
        .query(
            "SELECT id, result ->> 'exit_code', jsonb_typeof(result) FROM action_results \
             ORDER BY id",
            &[],
        )
        .await
        .expect("read back");
    let got: Vec<(i64, Option<String>, String)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        got,
        vec![
            (1, Some("0".to_string()), "object".to_string()),
            (2, Some("1".to_string()), "object".to_string()),
            (3, None, "object".to_string()),
        ]
    );
}

// ---- item 10: register_blob's ON CONFLICT DO UPDATE SET with CASE and now() --------

/// The blob row's `(created_at, last_accessed_at)`.
async fn blob_times(
    client: &tokio_postgres::Client,
) -> (std::time::SystemTime, std::time::SystemTime) {
    let row = client
        .query_one(
            "SELECT created_at, last_accessed_at FROM namespace_blobs \
             WHERE namespace = 'ns' AND algorithm = 'blake3' AND hash = 'h1' AND size = 42",
            &[],
        )
        .await
        .expect("read blob times");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn mbx_cache_register_blob_keeps_or_resets_created_at_by_a_bound_boolean() {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    // created_at/last_accessed_at are `timestamp`: switch to `timestamptz` as in
    // mbx-cache's migration once timestamptz DDL lands (t_59df79e5).
    client
        .batch_execute(
            "CREATE TABLE namespace_blobs (namespace TEXT NOT NULL, algorithm TEXT NOT NULL, \
             hash TEXT NOT NULL, size BIGINT NOT NULL, \
             created_at TIMESTAMP NOT NULL DEFAULT now(), \
             last_accessed_at TIMESTAMP NOT NULL DEFAULT now(), \
             PRIMARY KEY (namespace, algorithm, hash, size))",
        )
        .await
        .expect("create");
    // Verbatim from mbx-cache's `register_blob`.
    let register = "INSERT INTO namespace_blobs (namespace, algorithm, hash, size) \
                    VALUES ($1, $2, $3, $4) \
                    ON CONFLICT (namespace, algorithm, hash, size) DO UPDATE SET \
                    created_at = CASE WHEN $5 THEN now() ELSE namespace_blobs.created_at END, \
                    last_accessed_at = now()";
    let run = |reset: bool| {
        let client = &client;
        async move {
            client
                .execute(register, &[&"ns", &"blake3", &"h1", &42i64, &reset])
                .await
                .expect("register_blob")
        }
    };
    assert_eq!(run(false).await, 1, "first registration inserts");
    let (created_0, accessed_0) = blob_times(&client).await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(run(false).await, 1, "a repeat registration updates");
    let (created_1, accessed_1) = blob_times(&client).await;
    assert_eq!(created_1, created_0, "$5 = false keeps created_at");
    assert!(accessed_1 > accessed_0, "last_accessed_at advances");

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(run(true).await, 1, "a resetting registration updates");
    let (created_2, accessed_2) = blob_times(&client).await;
    assert!(
        created_2 > created_1,
        "$5 = true resets created_at to now()"
    );
    assert!(accessed_2 > accessed_1, "last_accessed_at advances again");
    assert_eq!(created_2, accessed_2, "both are the statement's now()");
}

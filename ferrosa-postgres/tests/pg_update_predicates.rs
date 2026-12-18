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

//! `UPDATE` and `DELETE` affect only the existing rows that match the WHOLE `WHERE`, and
//! report exactly that many (t_e945d04e).
//!
//! The defect: a `WHERE` naming every storage-key column took a keyed fast path that wrote
//! a blind upsert (or tombstone) and answered `UPDATE 1` / `DELETE 1`. It ignored any other
//! equality in the `WHERE` and created the row when it did not exist, so an optimistic
//! concurrency check (`... WHERE <key> AND etag = $old`, the mbx-cache manifest commit)
//! always "succeeded".
//!
//! Each case runs over both protocols (simple and extended) and under the isolation levels
//! a standalone node serves: the implicit transaction of an autocommit statement and an
//! explicit `SERIALIZABLE` block. The racing case drives two sessions at one expected
//! etag; exactly one may win. The same contract over a real Accord cluster is in
//! `pg_update_predicates_cluster.rs`.

#[path = "common/pg_server.rs"]
mod pg_server;

use pg_server::{connect, start_server_with_ddl};
use tokio_postgres::{Client, SimpleQueryMessage};

const KV: &str = "CREATE TABLE kv (k TEXT, e TEXT, v TEXT, PRIMARY KEY (k))";
const KC: &str = "CREATE TABLE kc (k TEXT, c INT, e TEXT, v TEXT, PRIMARY KEY (k, c))";

/// How a statement reaches the server.
#[derive(Clone, Copy, Debug)]
enum Protocol {
    Simple,
    Extended,
}

const PROTOCOLS: [Protocol; 2] = [Protocol::Simple, Protocol::Extended];

/// Run `sql` and return its affected-row count, failing the test on an error.
async fn affected(client: &Client, protocol: Protocol, sql: &str) -> u64 {
    match protocol {
        Protocol::Extended => client
            .execute(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        Protocol::Simple => {
            let messages = client
                .simple_query(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let counts: Vec<u64> = messages
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::CommandComplete(n) => Some(*n),
                    _ => None,
                })
                .collect();
            assert_eq!(counts.len(), 1, "{sql}: one command tag, got {counts:?}");
            counts[0]
        }
    }
}

/// Every `(k, e, v)` row of `kv`, sorted.
async fn kv_rows(client: &Client) -> Vec<(String, String, String)> {
    let mut rows: Vec<_> = client
        .query("SELECT k, e, v FROM kv", &[])
        .await
        .expect("read kv")
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    rows.sort();
    rows
}

/// Every `(k, c, e, v)` row of `kc`, sorted.
async fn kc_rows(client: &Client) -> Vec<(String, i32, String, String)> {
    let mut rows: Vec<_> = client
        .query("SELECT k, c, e, v FROM kc", &[])
        .await
        .expect("read kc")
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    rows.sort();
    rows
}

fn row(k: &str, e: &str, v: &str) -> (String, String, String) {
    (k.to_string(), e.to_string(), v.to_string())
}

async fn fresh_kv() -> (pg_server::TestServer, Client) {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    client.batch_execute(KV).await.expect("create kv");
    client
        .execute(
            "INSERT INTO kv (k, e, v) VALUES ('a', 'etag-2', 'new')",
            &[],
        )
        .await
        .expect("seed kv");
    (server, client)
}

// ---- UPDATE, full key plus a non-key predicate -----------------------------------

#[tokio::test]
async fn a_stale_etag_updates_nothing_and_reports_zero() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let n = affected(
            &client,
            protocol,
            "UPDATE kv SET e = 'etag-3', v = 'stale' WHERE k = 'a' AND e = 'etag-1'",
        )
        .await;
        assert_eq!(n, 0, "{protocol:?}: the etag does not match");
        assert_eq!(
            kv_rows(&client).await,
            vec![row("a", "etag-2", "new")],
            "{protocol:?}: the row is unchanged"
        );
    }
}

#[tokio::test]
async fn the_current_etag_updates_the_row_and_reports_one() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let n = affected(
            &client,
            protocol,
            "UPDATE kv SET e = 'etag-3', v = 'fresh' WHERE k = 'a' AND e = 'etag-2'",
        )
        .await;
        assert_eq!(n, 1, "{protocol:?}: the etag matches");
        assert_eq!(kv_rows(&client).await, vec![row("a", "etag-3", "fresh")]);
    }
}

#[tokio::test]
async fn a_bound_stale_etag_updates_nothing() {
    // The mbx-cache shape: every value bound.
    let (_server, client) = fresh_kv().await;
    let sql = "UPDATE kv SET e = $1, v = $2 WHERE k = $3 AND e = $4";
    let stale = client
        .execute(sql, &[&"etag-3", &"stale", &"a", &"etag-1"])
        .await
        .expect("stale update");
    assert_eq!(stale, 0);
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
    let current = client
        .execute(sql, &[&"etag-3", &"fresh", &"a", &"etag-2"])
        .await
        .expect("current update");
    assert_eq!(current, 1);
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-3", "fresh")]);
}

// ---- UPDATE of a row that does not exist -----------------------------------------

#[tokio::test]
async fn an_update_of_a_missing_row_with_a_predicate_inserts_nothing() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let n = affected(
            &client,
            protocol,
            "UPDATE kv SET v = 'ghost' WHERE k = 'zzz' AND e = 'etag-1'",
        )
        .await;
        assert_eq!(n, 0, "{protocol:?}: no row has that key");
        assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
    }
}

#[tokio::test]
async fn an_update_of_a_missing_row_by_its_full_key_alone_inserts_nothing() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let sql = "UPDATE kv SET v = 'ghost' WHERE k = 'zzz'";
        let n = affected(&client, protocol, sql).await;
        assert_eq!(n, 0, "{protocol:?}: UPDATE is not an upsert");
        assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
    }
}

#[tokio::test]
async fn an_update_by_its_full_key_alone_reports_one() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let sql = "UPDATE kv SET v = 'set' WHERE k = 'a'";
        let n = affected(&client, protocol, sql).await;
        assert_eq!(n, 1, "{protocol:?}");
        assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "set")]);
    }
}

#[tokio::test]
async fn an_arithmetic_set_on_a_missing_row_inserts_nothing() {
    let server = start_server_with_ddl().await;
    let client = connect(server.port).await;
    client
        .batch_execute("CREATE TABLE counters (k TEXT PRIMARY KEY, n INT)")
        .await
        .expect("create");
    let n = client
        .execute("UPDATE counters SET n = n + 1 WHERE k = 'missing'", &[])
        .await
        .expect("update");
    assert_eq!(n, 0);
    let rows = client
        .query("SELECT k FROM counters", &[])
        .await
        .expect("read");
    assert!(rows.is_empty(), "no row was created");
}

// ---- UPDATE shapes that do not name the full storage key -------------------------

#[tokio::test]
async fn a_partial_key_update_counts_only_rows_matching_the_whole_predicate() {
    for protocol in PROTOCOLS {
        let server = start_server_with_ddl().await;
        let client = connect(server.port).await;
        client.batch_execute(KC).await.expect("create kc");
        client
            .batch_execute(
                "INSERT INTO kc (k, c, e, v) VALUES ('a', 1, 'x', 'one'); \
                 INSERT INTO kc (k, c, e, v) VALUES ('a', 2, 'y', 'two'); \
                 INSERT INTO kc (k, c, e, v) VALUES ('b', 1, 'x', 'three')",
            )
            .await
            .expect("seed kc");
        let n = affected(
            &client,
            protocol,
            "UPDATE kc SET v = 'hit' WHERE k = 'a' AND e = 'x'",
        )
        .await;
        assert_eq!(n, 1, "{protocol:?}: only (a, 1) matches");
        let n = affected(
            &client,
            protocol,
            "UPDATE kc SET v = 'none' WHERE k = 'a' AND e = 'nope'",
        )
        .await;
        assert_eq!(n, 0, "{protocol:?}");
        let n = affected(
            &client,
            protocol,
            "UPDATE kc SET v = 'x-rows' WHERE e = 'x'",
        )
        .await;
        assert_eq!(n, 2, "{protocol:?}: (a, 1) and (b, 1)");
        let n = affected(
            &client,
            protocol,
            "UPDATE kc SET v = 'ghost' WHERE k = 'zzz' AND c = 9 AND e = 'x'",
        )
        .await;
        assert_eq!(n, 0, "{protocol:?}: a missing full key inserts nothing");
        assert_eq!(
            kc_rows(&client).await,
            vec![
                ("a".to_string(), 1, "x".to_string(), "x-rows".to_string()),
                ("a".to_string(), 2, "y".to_string(), "two".to_string()),
                ("b".to_string(), 1, "x".to_string(), "x-rows".to_string()),
            ],
            "{protocol:?}"
        );
    }
}

// ---- inside an explicit SERIALIZABLE transaction ---------------------------------

#[tokio::test]
async fn a_serializable_block_respects_the_predicate_and_inserts_nothing() {
    let (_server, client) = fresh_kv().await;
    client
        .batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .expect("begin");
    let stale = affected(
        &client,
        Protocol::Simple,
        "UPDATE kv SET e = 'etag-3', v = 'stale' WHERE k = 'a' AND e = 'etag-1'",
    )
    .await;
    let ghost = affected(
        &client,
        Protocol::Extended,
        "UPDATE kv SET v = 'ghost' WHERE k = 'zzz'",
    )
    .await;
    let current = affected(
        &client,
        Protocol::Extended,
        "UPDATE kv SET e = 'etag-3', v = 'fresh' WHERE k = 'a' AND e = 'etag-2'",
    )
    .await;
    // The transaction sees its own write: the etag it just installed now matches.
    let own = affected(
        &client,
        Protocol::Simple,
        "UPDATE kv SET v = 'own' WHERE k = 'a' AND e = 'etag-3'",
    )
    .await;
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!((stale, ghost, current, own), (0, 0, 1, 1));
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-3", "own")]);
}

// ---- DELETE ----------------------------------------------------------------------

#[tokio::test]
async fn a_delete_respects_a_non_key_predicate_and_counts_real_rows() {
    for protocol in PROTOCOLS {
        let (_server, client) = fresh_kv().await;
        let stale = affected(
            &client,
            protocol,
            "DELETE FROM kv WHERE k = 'a' AND e = 'etag-1'",
        )
        .await;
        assert_eq!(stale, 0, "{protocol:?}: the etag does not match");
        assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
        let missing = affected(&client, protocol, "DELETE FROM kv WHERE k = 'zzz'").await;
        assert_eq!(missing, 0, "{protocol:?}: no row has that key");
        let current = affected(
            &client,
            protocol,
            "DELETE FROM kv WHERE k = 'a' AND e = 'etag-2'",
        )
        .await;
        assert_eq!(current, 1, "{protocol:?}");
        assert!(kv_rows(&client).await.is_empty());
        let again = affected(&client, protocol, "DELETE FROM kv WHERE k = 'a'").await;
        assert_eq!(again, 0, "{protocol:?}: the row is already gone");
    }
}

#[tokio::test]
async fn a_serializable_delete_respects_the_predicate() {
    let (_server, client) = fresh_kv().await;
    client
        .batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .expect("begin");
    let stale = affected(
        &client,
        Protocol::Extended,
        "DELETE FROM kv WHERE k = 'a' AND e = 'etag-1'",
    )
    .await;
    let missing = affected(&client, Protocol::Simple, "DELETE FROM kv WHERE k = 'zzz'").await;
    client.batch_execute("COMMIT").await.expect("commit");
    assert_eq!((stale, missing), (0, 0));
    assert_eq!(kv_rows(&client).await, vec![row("a", "etag-2", "new")]);
}

// ---- racing compare-and-set ------------------------------------------------------

/// Two sessions race to move one row from the same expected etag. PostgreSQL lets exactly
/// one of them match; the other re-evaluates its `WHERE` against the winner's row and
/// reports 0. Repeated so an interleaving that lets both win has many chances to appear.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_updates_at_one_expected_etag_have_exactly_one_winner() {
    let (server, setup) = fresh_kv().await;
    let a = connect(server.port).await;
    let b = connect(server.port).await;
    const ROUNDS: usize = 40;
    for round in 0..ROUNDS {
        let expected = format!("round-{round}");
        setup
            .execute(
                "UPDATE kv SET e = $1, v = 'start' WHERE k = 'a'",
                &[&expected],
            )
            .await
            .expect("reset");
        let sql = "UPDATE kv SET e = $1, v = $2 WHERE k = 'a' AND e = $3";
        let params_a: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
            [&"won-by-a", &"a", &expected];
        let params_b: [&(dyn tokio_postgres::types::ToSql + Sync); 3] =
            [&"won-by-b", &"b", &expected];
        let (ra, rb) = tokio::join!(a.execute(sql, &params_a), b.execute(sql, &params_b));
        let (ra, rb) = (
            ra.unwrap_or_else(|e| panic!("round {round}: session a failed: {e:?}")),
            rb.unwrap_or_else(|e| panic!("round {round}: session b failed: {e:?}")),
        );
        assert_eq!(
            ra + rb,
            1,
            "round {round}: exactly one winner (a={ra}, b={rb})"
        );
        let winner = if ra == 1 { "a" } else { "b" };
        assert_eq!(
            kv_rows(&setup).await,
            vec![row("a", &format!("won-by-{winner}"), winner)],
            "round {round}: the row is the winner's"
        );
    }
}

// ── Autocommit statements never surface 40001 (standalone) ───────────────────

/// Eight sessions upsert into ten hot keys, in both protocols. PostgreSQL absorbs every
/// such race at READ COMMITTED; so must ferrosa: no 40001, and every increment lands once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_hot_key_upserts_never_surface_40001() {
    let server = start_server_with_ddl().await;
    let setup = connect(server.port).await;
    setup
        .batch_execute("CREATE TABLE zz (k BIGINT PRIMARY KEY, n BIGINT)")
        .await
        .expect("create zz");
    const CLIENTS: usize = 8;
    const STATEMENTS: usize = 25;
    let mut tasks = Vec::new();
    for client_no in 0..CLIENTS {
        let port = server.port;
        tasks.push(tokio::spawn(async move {
            let client = connect(port).await;
            let mut failures = Vec::new();
            for i in 0..STATEMENTS {
                let k = ((client_no * 7 + i * 3) % 10) as i64;
                let result = if i % 2 == 0 {
                    client
                        .execute(
                            "INSERT INTO zz (k, n) VALUES ($1, 1) \
                             ON CONFLICT (k) DO UPDATE SET n = zz.n + 1",
                            &[&k],
                        )
                        .await
                        .map(|_| ())
                } else {
                    client
                        .simple_query(&format!(
                            "INSERT INTO zz (k, n) VALUES ({k}, 1) \
                             ON CONFLICT (k) DO UPDATE SET n = zz.n + 1"
                        ))
                        .await
                        .map(|_| ())
                };
                if let Err(error) = result {
                    failures.push(format!("{error:?}"));
                }
            }
            failures
        }));
    }
    let mut failures = Vec::new();
    for task in tasks {
        failures.extend(task.await.expect("client task"));
    }
    assert!(
        failures.is_empty(),
        "{} of {} autocommit upserts failed: {:?}",
        failures.len(),
        CLIENTS * STATEMENTS,
        failures.first()
    );
    let total: i64 = setup
        .query("SELECT n FROM zz", &[])
        .await
        .expect("read zz")
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .sum();
    assert_eq!(
        total,
        (CLIENTS * STATEMENTS) as i64,
        "every increment landed once"
    );
}

/// `UPDATE … FROM UNNEST(…)` racing inserts of other rows into the same table succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_from_unnest_survives_concurrent_inserts_into_its_table() {
    let server = start_server_with_ddl().await;
    let setup = connect(server.port).await;
    setup
        .batch_execute("CREATE TABLE zz (k BIGINT PRIMARY KEY, n BIGINT)")
        .await
        .expect("create zz");
    for k in 0..4i64 {
        setup
            .execute("INSERT INTO zz (k, n) VALUES ($1, 0)", &[&k])
            .await
            .expect("seed");
    }
    let port = server.port;
    let inserter = tokio::spawn(async move {
        let client = connect(port).await;
        let mut failures = Vec::new();
        for k in 1000..1040i64 {
            if let Err(error) = client
                .execute("INSERT INTO zz (k, n) VALUES ($1, 0)", &[&k])
                .await
            {
                failures.push(format!("insert {k}: {error:?}"));
            }
        }
        failures
    });
    let updater = connect(server.port).await;
    let keys: Vec<i64> = vec![0, 1, 2, 3];
    const ROUNDS: usize = 20;
    let mut failures = Vec::new();
    for _ in 0..ROUNDS {
        match updater
            .execute(
                "UPDATE zz SET n = zz.n + 1 FROM UNNEST($1::bigint[]) AS requested(k) \
                 WHERE zz.k = requested.k",
                &[&keys],
            )
            .await
        {
            Ok(n) => assert_eq!(n, 4, "each round updates the four seeded rows"),
            Err(error) => failures.push(format!("update: {error:?}")),
        }
    }
    failures.extend(inserter.await.expect("inserter"));
    assert!(
        failures.is_empty(),
        "{} failed: {:?}",
        failures.len(),
        failures.first()
    );
    let rows = setup
        .query("SELECT n FROM zz WHERE k = 0", &[])
        .await
        .expect("read");
    assert_eq!(rows[0].get::<_, i64>(0), ROUNDS as i64);
}

/// An explicit SERIALIZABLE block that loses a race still sees 40001: only the client
/// can replay a block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_transaction_still_reports_40001() {
    let server = start_server_with_ddl().await;
    let a = connect(server.port).await;
    let b = connect(server.port).await;
    a.batch_execute("CREATE TABLE zz (k BIGINT PRIMARY KEY, n BIGINT)")
        .await
        .expect("create zz");
    a.batch_execute("INSERT INTO zz (k, n) VALUES (7, 0)")
        .await
        .expect("seed");
    a.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .expect("begin");
    a.execute("UPDATE zz SET n = n + 1 WHERE k = 7", &[])
        .await
        .expect("buffered update");
    b.execute("UPDATE zz SET n = n + 10 WHERE k = 7", &[])
        .await
        .expect("a concurrent autocommit write commits first");
    let error = a
        .batch_execute("COMMIT")
        .await
        .expect_err("the block's write is stale");
    assert_eq!(error.code().map(|c| c.code()), Some("40001"), "{error:?}");
    let rows = b
        .query("SELECT n FROM zz WHERE k = 7", &[])
        .await
        .expect("read");
    assert_eq!(
        rows[0].get::<_, i64>(0),
        10,
        "only the autocommit write landed"
    );
}

/// With one text clustering column, `''` encodes to no clustering bytes, which
/// storage reads as the partition (t_2f8f982c). Writing such a row is refused
/// by column name; a DELETE or UPDATE that names it touches nothing else.
#[tokio::test]
async fn an_empty_clustering_value_never_reaches_the_rest_of_the_partition() {
    for protocol in PROTOCOLS {
        let server = start_server_with_ddl().await;
        let client = connect(server.port).await;
        client
            .batch_execute("CREATE TABLE kt (k TEXT, c TEXT, v TEXT, PRIMARY KEY (k, c))")
            .await
            .expect("create kt");
        for c in ["a", "b"] {
            let insert = format!("INSERT INTO kt (k, c, v) VALUES ('p', '{c}', 'v')");
            affected(&client, protocol, &insert).await;
        }
        let refused = client
            .execute("INSERT INTO kt (k, c, v) VALUES ('p', '', 'v')", &[])
            .await
            .expect_err("an empty only clustering value is refused");
        let refusal = format!("{refused:?}");
        assert!(refusal.contains("'c'"), "{refusal}");
        for sql in [
            "DELETE FROM kt WHERE k = 'p' AND c = ''",
            "UPDATE kt SET v = 'w' WHERE k = 'p' AND c = ''",
        ] {
            assert_eq!(
                affected(&client, protocol, sql).await,
                0,
                "{protocol:?}: {sql}"
            );
        }
        let rows = client
            .query("SELECT c, v FROM kt", &[])
            .await
            .expect("read kt");
        let rows: Vec<(String, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        assert_eq!(rows.len(), 2, "{protocol:?}: {rows:?}");
        assert!(rows.iter().all(|(_, v)| v == "v"), "{protocol:?}: {rows:?}");
    }
}

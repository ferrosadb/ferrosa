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

//! `(VALUES …) AS v(cols)` and `UNNEST(a, …) [WITH ORDINALITY] AS r(cols)` as FROM
//! items (`specs/in-process/pg-mbx-cache-sql.md` items 5 and 6). The statements in the
//! `mbx_*` tests are mbx-cache's own (`src/metadata/postgres.rs`), verbatim, over its
//! `timestamptz` columns (forge t_59df79e5).

#[path = "common/pg_server.rs"]
mod pg_server;

use tokio_postgres::types::Type;
use tokio_postgres::Client;

async fn setup() -> (pg_server::TestServer, Client) {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute(
            "CREATE TABLE namespace_blobs (namespace text, algorithm text, hash text, \
               size bigint, last_accessed_at timestamptz, \
               PRIMARY KEY (namespace, algorithm, hash, size)); \
             CREATE TABLE action_results (namespace text, algorithm text, hash text, \
               size bigint, result jsonb, PRIMARY KEY (namespace, algorithm, hash, size))",
        )
        .await
        .expect("create tables");
    (server, client)
}

fn code(err: tokio_postgres::Error) -> String {
    err.as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_else(|| format!("not a db error: {err:?}"))
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

#[tokio::test]
async fn values_rows_are_a_relation_with_named_columns() {
    let (_s, c) = setup().await;
    let rows = c
        .query(
            "SELECT v.a, v.b FROM (VALUES (2, 'y'), (1, 'x')) AS v(a, b) ORDER BY v.a",
            &[],
        )
        .await
        .expect("VALUES in FROM");
    // Integer literals are int4, as in PostgreSQL.
    let got: Vec<(i32, String)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, vec![(1, "x".into()), (2, "y".into())]);
}

#[tokio::test]
async fn values_jsonb_probe() {
    let (_s, c) = setup().await;
    let rows = c
        .query(
            "SELECT 1 FROM (VALUES ('{\"a\":1}'::jsonb)) AS v(d) WHERE jsonb_typeof(v.d) = 'object'",
            &[],
        )
        .await
        .expect("the mbx probe");
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn values_refusals() {
    let (_s, c) = setup().await;
    for (sql, want) in [
        ("SELECT 1 FROM (VALUES (1, 2), (3)) AS v(a, b)", "42601"),
        ("SELECT 1 FROM (VALUES (1, 2)) AS v(a, b, c)", "42P10"),
    ] {
        let err = c.query(sql, &[]).await.expect_err(sql);
        assert_eq!(code(err), want, "{sql}");
    }
}

#[tokio::test]
async fn mbx_sweep_deletes_results_whose_objects_are_gone() {
    let (_s, c) = setup().await;
    c.batch_execute(
        "INSERT INTO namespace_blobs (namespace, algorithm, hash, size) \
           VALUES ('ns', 'sha256', 'aa', 1); \
         INSERT INTO action_results (namespace, algorithm, hash, size, result) VALUES \
           ('ns', 'sha256', 'r1', 1, \
              '{\"metadata\": {\"algorithm\": \"sha256\", \"hash\": \"aa\", \"size\": 1}}'), \
           ('ns', 'sha256', 'r2', 1, \
              '{\"metadata\": {\"algorithm\": \"sha256\", \"hash\": \"gone\", \"size\": 1}}'), \
           ('ns', 'sha256', 'r3', 1, '{\"metadata\": null, \"output_root\": \"x\"}')",
    )
    .await
    .expect("seed");
    let n = c
        .execute(
            "DELETE FROM action_results AS results \
             WHERE EXISTS ( \
               SELECT 1 \
               FROM (VALUES (results.result -> 'metadata'), \
                            (results.result -> 'output_root')) AS referenced(digest) \
               WHERE jsonb_typeof(referenced.digest) = 'object' \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM namespace_blobs AS blobs \
                   WHERE blobs.namespace = results.namespace \
                     AND blobs.algorithm = referenced.digest ->> 'algorithm' \
                     AND blobs.hash = referenced.digest ->> 'hash' \
                     AND blobs.size = (referenced.digest ->> 'size')::bigint \
                 ) \
             )",
            &[],
        )
        .await
        .expect("the mbx sweep");
    assert_eq!(n, 1);
    let left: Vec<String> = c
        .query("SELECT hash FROM action_results ORDER BY hash", &[])
        .await
        .expect("read back")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(left, strings(&["r1", "r3"]));
}

#[tokio::test]
async fn unnest_zips_longest_with_one_based_ordinality() {
    let (_s, c) = setup().await;
    let stmt = c
        .prepare_typed(
            "SELECT r.ordinality, r.a, r.b \
             FROM UNNEST($1::text[], $2::bigint[]) WITH ORDINALITY AS r(a, b, ordinality) \
             ORDER BY r.ordinality",
            &[Type::TEXT_ARRAY, Type::INT8_ARRAY],
        )
        .await
        .expect("prepare UNNEST");
    let rows = c
        .query(&stmt, &[&strings(&["x", "y", "z"]), &vec![10i64, 20]])
        .await
        .expect("UNNEST");
    let got: Vec<(i64, String, Option<i64>)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        got,
        vec![
            (1, "x".into(), Some(10)),
            (2, "y".into(), Some(20)),
            (3, "z".into(), None)
        ]
    );
}

#[tokio::test]
async fn unnest_refuses_a_non_array_and_a_wrong_column_count() {
    let (_s, c) = setup().await;
    for (sql, want) in [
        ("SELECT 1 FROM UNNEST(1) AS r(a)", "42804"),
        ("SELECT 1 FROM UNNEST(ARRAY[1, 2]) AS r(a, b)", "42P10"),
    ] {
        let err = c.query(sql, &[]).await.expect_err(sql);
        assert_eq!(code(err), want, "{sql}");
    }
}

/// Year 2000: long before any `now() - interval`.
fn y2000() -> std::time::SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_secs(946_684_800)
}

async fn seed_blobs(c: &Client) {
    for (ns, hash, size) in [("ns", "aa", 1i64), ("ns", "cc", 3), ("other", "bb", 2)] {
        c.execute(
            "INSERT INTO namespace_blobs (namespace, algorithm, hash, size, last_accessed_at) \
             VALUES ($1, 'sha256', $2, $3, $4)",
            &[&ns, &hash, &size, &y2000()],
        )
        .await
        .expect("seed blobs");
    }
}

#[tokio::test]
async fn mbx_find_blobs_joins_unnest_to_the_table() {
    let (_s, c) = setup().await;
    seed_blobs(&c).await;
    let rows = c
        .query(
            "SELECT requested.ordinality \
             FROM UNNEST($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY \
                  AS requested(algorithm, hash, size, ordinality) \
             JOIN namespace_blobs AS blobs \
               ON blobs.algorithm = requested.algorithm \
              AND blobs.hash = requested.hash \
              AND blobs.size = requested.size \
             WHERE blobs.namespace = $1 \
             ORDER BY requested.ordinality",
            &[
                &"ns",
                &strings(&["sha256", "sha256", "sha256", "sha256"]),
                &strings(&["cc", "bb", "aa", "aa"]),
                &vec![3i64, 2, 1, 9],
            ],
        )
        .await
        .expect("the mbx blob lookup");
    let got: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(
        got,
        vec![1, 3],
        "cc (1) and aa (3); bb is another namespace, aa/9 absent"
    );
}

#[tokio::test]
async fn mbx_touch_updates_from_unnest() {
    let (_s, c) = setup().await;
    seed_blobs(&c).await;
    // Typed as sqlx sends them: `$5` is text, cast by the statement.
    let stmt = c
        .prepare_typed(
            "UPDATE namespace_blobs AS blobs \
             SET last_accessed_at = now() \
             FROM UNNEST($2::text[], $3::text[], $4::bigint[]) \
                  AS requested(algorithm, hash, size) \
             WHERE blobs.namespace = $1 \
               AND blobs.algorithm = requested.algorithm \
               AND blobs.hash = requested.hash \
               AND blobs.size = requested.size \
               AND blobs.last_accessed_at < now() - $5::interval",
            &[
                Type::TEXT,
                Type::TEXT_ARRAY,
                Type::TEXT_ARRAY,
                Type::INT8_ARRAY,
                Type::TEXT,
            ],
        )
        .await
        .expect("prepare the mbx touch");
    let n = c
        .execute(
            &stmt,
            &[
                &"ns",
                &strings(&["sha256", "sha256"]),
                &strings(&["aa", "bb"]),
                &vec![1i64, 2],
                &"1 hour",
            ],
        )
        .await
        .expect("the mbx touch");
    assert_eq!(n, 1, "only ns/aa matches");
    let fresh: Vec<String> = c
        .query(
            "SELECT hash FROM namespace_blobs WHERE last_accessed_at > $1 ORDER BY hash",
            &[&y2000()],
        )
        .await
        .expect("read back")
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(fresh, strings(&["aa"]));
}

#[tokio::test]
async fn mbx_results_lookup_is_a_correlated_scalar_subquery_over_unnest() {
    let (_s, c) = setup().await;
    c.batch_execute(
        "INSERT INTO action_results (namespace, algorithm, hash, size, result) VALUES \
           ('ns', 'sha256', 'r1', 1, '{\"k\": 1}')",
    )
    .await
    .expect("seed");
    let rows = c
        .query(
            "SELECT requested.ordinality, ( \
                 SELECT results.result \
                 FROM action_results AS results \
                 WHERE results.namespace = $1 \
                   AND results.algorithm = requested.algorithm \
                   AND results.hash = requested.hash \
                   AND results.size = requested.size \
             )::text AS result \
             FROM UNNEST($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY \
                  AS requested(algorithm, hash, size, ordinality) \
             ORDER BY requested.ordinality",
            &[
                &"ns",
                &strings(&["sha256", "sha256"]),
                &strings(&["nope", "r1"]),
                &vec![1i64, 1],
            ],
        )
        .await
        .expect("the mbx results lookup");
    let got: Vec<(i64, Option<String>)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, vec![(1, None), (2, Some("{\"k\": 1}".to_string()))]);
}

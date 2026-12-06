//! `INSERT ... ON CONFLICT` (`specs/in-process/pg-mbx-cache-sql.md` items 8 and 9).
//!
//! PostgreSQL's contract: a proposed row whose primary key already exists is either
//! skipped (`DO NOTHING`) or turns into an update of the existing row (`DO UPDATE`),
//! where `excluded.col` is the proposed value and an unqualified or table-qualified
//! column is the existing row's. The tag counts rows inserted plus rows updated.

#[path = "common/pg_server.rs"]
mod pg_server;

use tokio_postgres::Client;

async fn setup() -> (pg_server::TestServer, Client) {
    let server = pg_server::start_server_public(Default::default()).await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute(
            "CREATE TABLE public.kv (id bigint PRIMARY KEY, v text); \
             CREATE TABLE public.namespace_blobs (namespace text, digest text, size bigint, \
               hits bigint, created_at timestamp, PRIMARY KEY (namespace, digest))",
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

async fn kv(client: &Client) -> Vec<(i64, String)> {
    client
        .query("SELECT id, v FROM public.kv", &[])
        .await
        .expect("read kv")
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[tokio::test]
async fn do_nothing_leaves_the_existing_row_and_reports_zero() {
    let (_s, c) = setup().await;
    c.execute("INSERT INTO public.kv (id, v) VALUES (1, 'a')", &[])
        .await
        .expect("seed");
    for sql in [
        "INSERT INTO public.kv (id, v) VALUES (1, 'b') ON CONFLICT DO NOTHING",
        "INSERT INTO public.kv (id, v) VALUES (1, 'b') ON CONFLICT (id) DO NOTHING",
    ] {
        assert_eq!(c.execute(sql, &[]).await.expect(sql), 0, "{sql}");
    }
    assert_eq!(kv(&c).await, vec![(1, "a".to_string())]);
}

#[tokio::test]
async fn do_nothing_inserts_the_rows_that_do_not_conflict() {
    let (_s, c) = setup().await;
    c.execute("INSERT INTO public.kv (id, v) VALUES (1, 'a')", &[])
        .await
        .expect("seed");
    let n = c
        .execute(
            "INSERT INTO public.kv (id, v) VALUES (1, 'x'), (2, 'b'), (3, 'c'), (3, 'd') \
             ON CONFLICT (id) DO NOTHING",
            &[],
        )
        .await
        .expect("multi-row DO NOTHING");
    // Row 1 exists; the second (3, ...) conflicts with the first, as in PostgreSQL.
    assert_eq!(n, 2);
    assert_eq!(
        kv(&c).await,
        vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
    );
}

#[tokio::test]
async fn returning_reports_only_inserted_rows() {
    let (_s, c) = setup().await;
    c.execute("INSERT INTO public.kv (id, v) VALUES (1, 'a')", &[])
        .await
        .expect("seed");
    let rows = c
        .query(
            "INSERT INTO public.kv (id, v) VALUES (1, 'x'), (2, 'b') \
             ON CONFLICT DO NOTHING RETURNING id",
            &[],
        )
        .await
        .expect("RETURNING with DO NOTHING");
    let ids: Vec<i64> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(ids, vec![2]);
}

#[tokio::test]
async fn a_conflict_target_that_is_not_the_primary_key_is_42p10() {
    let (_s, c) = setup().await;
    let err = c
        .execute(
            "INSERT INTO public.kv (id, v) VALUES (1, 'a') ON CONFLICT (v) DO NOTHING",
            &[],
        )
        .await
        .expect_err("v is not a unique key");
    assert_eq!(code(err), "42P10");
}

#[tokio::test]
async fn do_update_sees_the_existing_row_and_the_excluded_one() {
    let (_s, c) = setup().await;
    // `created_at` is bound as a typed timestamp: a string literal into a timestamp
    // column has no text coercion yet (0A000 by name), and drivers bind timestamps.
    let upsert = "INSERT INTO public.namespace_blobs (namespace, digest, size, hits, created_at) \
                  VALUES ($1, $2, $3, 1, $4) \
                  ON CONFLICT (namespace, digest) DO UPDATE SET \
                    size = EXCLUDED.size, \
                    hits = namespace_blobs.hits + 1, \
                    created_at = namespace_blobs.created_at";
    let at = |secs: u64| std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs);
    let (jan_2024, jun_2025) = (at(1_704_067_200), at(1_748_736_000));
    let first = c
        .execute(upsert, &[&"ns", &"d1", &10i64, &jan_2024])
        .await
        .expect("insert");
    assert_eq!(first, 1);
    let second = c
        .execute(upsert, &[&"ns", &"d1", &20i64, &jun_2025])
        .await
        .expect("update on conflict");
    assert_eq!(second, 1);
    let row = c
        .query_one(
            "SELECT size, hits, created_at FROM public.namespace_blobs \
             WHERE namespace = 'ns' AND digest = 'd1'",
            &[],
        )
        .await
        .expect("read back");
    assert_eq!(row.get::<_, i64>(0), 20, "size from EXCLUDED");
    assert_eq!(
        row.get::<_, i64>(1),
        2,
        "hits from the existing row, plus one"
    );
    assert_eq!(
        row.get::<_, std::time::SystemTime>(2),
        jan_2024,
        "created_at kept from the existing row"
    );
}

#[tokio::test]
async fn do_update_refusals() {
    let (_s, c) = setup().await;
    let cases = [
        // DO UPDATE needs a conflict target (inference specification).
        (
            "INSERT INTO public.kv (id, v) VALUES (1, 'a') ON CONFLICT DO UPDATE SET v = 'b'",
            "42601",
        ),
        // The same key twice in one DO UPDATE command.
        (
            "INSERT INTO public.kv (id, v) VALUES (5, 'a'), (5, 'b') \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
            "21000",
        ),
    ];
    for (sql, want) in cases {
        let err = c.execute(sql, &[]).await.expect_err(sql);
        assert_eq!(code(err), want, "{sql}");
    }
    assert_eq!(
        kv(&c).await,
        Vec::<(i64, String)>::new(),
        "a refused statement writes nothing"
    );
}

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

//! `timestamptz` columns, `::type` casts in `INSERT ... VALUES`, and text written to
//! `timestamp`/`timestamptz` columns, through a real driver against an in-process
//! listener (forge t_59df79e5; `specs/in-process/pg-mbx-cache-sql.md` item 10).
//!
//! mbx-cache's migrations declare `timestamptz` columns and its queries bind
//! `$n::timestamp`. A `timestamptz` column advertises OID 1184 everywhere (RowDescription,
//! parameter inference, `pg_attribute`) and renders PostgreSQL's UTC text (`+00`); a
//! `timestamp` column keeps OID 1114. CQL `timestamp` cells keep whole milliseconds, so
//! the values here are whole seconds.

#[path = "common/pg_server.rs"]
mod pg_server;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio_postgres::types::Type;
use tokio_postgres::{Client, SimpleQueryMessage};

/// 2024-01-01 00:00:00 UTC.
const NEW_YEAR_2024: u64 = 1_704_067_200;

async fn setup() -> (pg_server::TestServer, Client) {
    let server = pg_server::start_server_public(Default::default()).await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute(
            "CREATE TABLE public.t (id bigint PRIMARY KEY, at timestamptz, \
             plain timestamp without time zone, spelled timestamp with time zone)",
        )
        .await
        .expect("CREATE TABLE with timestamptz columns");
    (server, client)
}

fn code(err: &tokio_postgres::Error) -> String {
    err.as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_else(|| panic!("expected a server error, got {err:?}"))
}

fn message(err: &tokio_postgres::Error) -> String {
    err.as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_else(|| panic!("expected a server error, got {err:?}"))
}

/// The text-format rows of a simple query, NULL as `None`.
async fn text_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let messages = client.simple_query(sql).await.expect(sql);
    let mut out = Vec::new();
    for message in messages {
        if let SimpleQueryMessage::Row(row) = message {
            let mut cells = Vec::new();
            for i in 0..row.len() {
                cells.push(row.get(i).map(str::to_string));
            }
            out.push(cells);
        }
    }
    out
}

fn at(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

#[tokio::test]
async fn timestamptz_columns_advertise_oid_1184_and_timestamp_keeps_1114() {
    let (_s, c) = setup().await;
    let stmt = c
        .prepare("SELECT at, plain, spelled FROM public.t")
        .await
        .expect("describe");
    let types: Vec<&Type> = stmt.columns().iter().map(|col| col.type_()).collect();
    assert_eq!(
        types,
        vec![&Type::TIMESTAMPTZ, &Type::TIMESTAMP, &Type::TIMESTAMPTZ]
    );
    let rows = text_rows(
        &c,
        "SELECT a.attname, a.atttypid FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relname = 't' AND n.nspname = 'public' AND a.attnum > 0 ORDER BY a.attnum",
    )
    .await;
    let got: Vec<(String, String)> = rows
        .into_iter()
        .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
        .collect();
    assert_eq!(
        got,
        vec![
            ("id".to_string(), "20".to_string()),
            ("at".to_string(), "1184".to_string()),
            ("plain".to_string(), "1114".to_string()),
            ("spelled".to_string(), "1184".to_string()),
        ]
    );
}

#[tokio::test]
async fn text_literals_into_timestamp_columns_read_back_in_postgres_text() {
    let (_s, c) = setup().await;
    c.batch_execute(
        "INSERT INTO public.t (id, at, plain) VALUES \
         (1, '2024-01-01 00:00:00', '2024-01-01 00:00:00'), \
         (2, '2024-01-01 05:30:00+05:30', '2024-01-01 12:34:56'), \
         (3, '2023-12-31 19:00:00-05', NULL)",
    )
    .await
    .expect("text literals into timestamp and timestamptz columns");
    let rows = text_rows(&c, "SELECT id, at, plain FROM public.t ORDER BY id").await;
    let s = |v: &str| Some(v.to_string());
    assert_eq!(
        rows,
        vec![
            vec![
                s("1"),
                s("2024-01-01 00:00:00+00"),
                s("2024-01-01 00:00:00")
            ],
            vec![
                s("2"),
                s("2024-01-01 00:00:00+00"),
                s("2024-01-01 12:34:56")
            ],
            vec![s("3"), s("2024-01-01 00:00:00+00"), None],
        ]
    );
    // Binary format: the same instants, decoded by the driver per OID.
    let rows = c
        .query("SELECT at, plain FROM public.t WHERE id = 2", &[])
        .await
        .expect("binary read");
    assert_eq!(rows[0].get::<_, SystemTime>(0), at(NEW_YEAR_2024));
    assert_eq!(
        rows[0].get::<_, SystemTime>(1),
        at(NEW_YEAR_2024 + 12 * 3600 + 34 * 60 + 56)
    );
}

#[tokio::test]
async fn a_malformed_timestamp_literal_is_refused_not_defaulted() {
    let (_s, c) = setup().await;
    for (column, value) in [("at", "2024-13-01 00:00:00"), ("plain", "yesterday-ish")] {
        let err = c
            .batch_execute(&format!(
                "INSERT INTO public.t (id, {column}) VALUES (9, '{value}')"
            ))
            .await
            .expect_err("a malformed timestamp must be refused");
        assert_eq!(code(&err), "22007", "{column}: {err:?}");
    }
    assert!(text_rows(&c, "SELECT id FROM public.t").await.is_empty());
}

#[tokio::test]
async fn a_zone_offset_into_a_timestamp_column_is_refused_by_name() {
    // PostgreSQL silently discards the offset for `timestamp without time zone`;
    // ferrosa refuses rather than store an instant the writer may not have meant.
    let (_s, c) = setup().await;
    let err = c
        .batch_execute("INSERT INTO public.t (id, plain) VALUES (1, '2024-01-01 00:00:00+05')")
        .await
        .expect_err("an offset into a timestamp column is refused");
    assert_eq!(code(&err), "0A000", "{err:?}");
    assert!(message(&err).contains("time zone"), "{err:?}");
}

#[tokio::test]
async fn casts_in_values_are_applied_and_type_their_parameters() {
    let (_s, c) = setup().await;
    // mbx-cache binds `$n::timestamp`, also into timestamptz columns.
    let stmt = c
        .prepare("INSERT INTO public.t (id, at, plain, spelled) VALUES ($1, $2::timestamptz, $3::timestamp, $4::timestamp)")
        .await
        .expect("prepare a VALUES list with casts");
    assert_eq!(
        stmt.params(),
        &[
            Type::INT8,
            Type::TIMESTAMPTZ,
            Type::TIMESTAMP,
            Type::TIMESTAMP
        ]
    );
    let when = at(NEW_YEAR_2024);
    let later = at(NEW_YEAR_2024 + 60);
    let n = c
        .execute(&stmt, &[&1i64, &when, &later, &when])
        .await
        .expect("bind SystemTime values");
    assert_eq!(n, 1);
    let rows = c
        .query("SELECT at, plain, spelled FROM public.t WHERE id = 1", &[])
        .await
        .expect("read back");
    assert_eq!(rows[0].get::<_, SystemTime>(0), when);
    assert_eq!(rows[0].get::<_, SystemTime>(1), later);
    assert_eq!(rows[0].get::<_, SystemTime>(2), when);
}

#[tokio::test]
async fn casts_of_literals_in_values_are_applied() {
    let (_s, c) = setup().await;
    c.batch_execute(
        "INSERT INTO public.t (id, at, plain) VALUES \
         (1, '2024-01-01 05:00:00+05'::timestamptz, '2024-01-01 00:00:00'::timestamp), \
         (2, '2024-01-01'::timestamptz, '2024-01-01 00:00:01'::text::timestamp)",
    )
    .await
    .expect("literal casts in VALUES");
    let rows = text_rows(&c, "SELECT id, at, plain FROM public.t ORDER BY id").await;
    let s = |v: &str| Some(v.to_string());
    assert_eq!(
        rows,
        vec![
            vec![
                s("1"),
                s("2024-01-01 00:00:00+00"),
                s("2024-01-01 00:00:00")
            ],
            vec![
                s("2"),
                s("2024-01-01 00:00:00+00"),
                s("2024-01-01 00:00:01")
            ],
        ]
    );
}

#[tokio::test]
async fn a_cast_is_applied_before_the_column_sees_the_value() {
    // `'12'::int` is an integer, which a timestamp column refuses: the cast is not dropped.
    let (_s, c) = setup().await;
    let err = c
        .batch_execute("INSERT INTO public.t (id, at) VALUES (1, '12'::int)")
        .await
        .expect_err("an integer into a timestamptz column is refused");
    assert_eq!(code(&err), "42804", "{err:?}");
    // A cast whose input is malformed fails the statement.
    let err = c
        .batch_execute("INSERT INTO public.t (id, at) VALUES (1, 'nope'::timestamptz)")
        .await
        .expect_err("a malformed cast input is refused");
    assert_eq!(code(&err), "22007", "{err:?}");
    // A cast to a type ferrosa does not implement is refused by name.
    let err = c
        .batch_execute("INSERT INTO public.t (id, at) VALUES (1, '1'::money)")
        .await
        .expect_err("an unknown cast target is refused");
    assert_eq!(code(&err), "0A000", "{err:?}");
    assert!(message(&err).contains("money"), "{err:?}");
    assert!(text_rows(&c, "SELECT id FROM public.t").await.is_empty());
}

#[tokio::test]
async fn an_untyped_parameter_into_a_timestamptz_column_is_typed_1184() {
    let (_s, c) = setup().await;
    let stmt = c
        .prepare("INSERT INTO public.t (id, at) VALUES ($1, $2) RETURNING at")
        .await
        .expect("prepare");
    assert_eq!(stmt.params(), &[Type::INT8, Type::TIMESTAMPTZ]);
    assert_eq!(stmt.columns()[0].type_(), &Type::TIMESTAMPTZ);
    let row = c
        .query_one(&stmt, &[&7i64, &at(NEW_YEAR_2024)])
        .await
        .expect("insert returning");
    assert_eq!(row.get::<_, SystemTime>(0), at(NEW_YEAR_2024));
    // A text-declared parameter (sqlx binds a String as text) is coerced with its offset.
    let stmt = c
        .prepare_typed(
            "INSERT INTO public.t (id, at) VALUES ($1, $2)",
            &[Type::INT8, Type::TEXT],
        )
        .await
        .expect("prepare typed");
    c.execute(&stmt, &[&8i64, &"2024-01-01 01:00:00+01"])
        .await
        .expect("text into timestamptz");
    let rows = text_rows(&c, "SELECT at FROM public.t WHERE id = 8").await;
    assert_eq!(rows, vec![vec![Some("2024-01-01 00:00:00+00".to_string())]]);
}

#[tokio::test]
async fn add_column_timestamptz_and_drop_recreate_keep_the_right_oid() {
    let (_s, c) = setup().await;
    c.batch_execute("ALTER TABLE public.t ADD COLUMN seen timestamptz")
        .await
        .expect("ADD COLUMN timestamptz");
    let stmt = c
        .prepare("SELECT seen FROM public.t")
        .await
        .expect("describe");
    assert_eq!(stmt.columns()[0].type_(), &Type::TIMESTAMPTZ);
    // A dropped timestamptz column re-added as timestamp is a timestamp.
    c.batch_execute(
        "ALTER TABLE public.t DROP COLUMN seen; ALTER TABLE public.t ADD COLUMN seen timestamp",
    )
    .await
    .expect("drop and re-add");
    let stmt = c
        .prepare("SELECT seen FROM public.t")
        .await
        .expect("describe");
    assert_eq!(stmt.columns()[0].type_(), &Type::TIMESTAMP);
    // The type is not changed silently in either direction.
    let err = c
        .batch_execute("ALTER TABLE public.t ALTER COLUMN at TYPE timestamp")
        .await
        .expect_err("timestamptz -> timestamp is a type change");
    assert_eq!(code(&err), "0A000", "{err:?}");
    c.batch_execute("ALTER TABLE public.t ALTER COLUMN at TYPE timestamptz")
        .await
        .expect("same type is a no-op");
}

#[tokio::test]
async fn a_timestamptz_array_column_is_refused_not_mislabelled() {
    let server = pg_server::start_server_public(Default::default()).await;
    let c = pg_server::connect(server.port).await;
    let err = c
        .batch_execute("CREATE TABLE public.u (id bigint PRIMARY KEY, ats timestamptz[])")
        .await
        .expect_err("timestamptz[] has no array OID mapping here");
    assert_eq!(code(&err), "0A000", "{err:?}");
}

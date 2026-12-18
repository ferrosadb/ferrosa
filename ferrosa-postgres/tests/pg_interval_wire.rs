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

//! `interval` (OID 1186) on the PG wire with a real driver
//! (`specs/in-process/pg-mbx-cache-sql.md` item 3).
//!
//! mbx-cache's sweep is `DELETE ... WHERE created_at < now() - $1::interval`, bound
//! by sqlx as a `String`. sqlx declares a `String` parameter as `text` (OID 25) in
//! Parse; `prepare_typed` reproduces that. A driver with an interval codec sends
//! OID 1186 in binary, which the raw wrapper reproduces byte for byte.

#[path = "common/pg_server.rs"]
mod pg_server;

use std::error::Error;

use bytes::BytesMut;
use tokio_postgres::types::{to_sql_checked, FromSql, IsNull, ToSql, Type};

/// interval_send / interval_recv: BE i64 micros, i32 days, i32 months.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
struct Iv {
    months: i32,
    days: i32,
    micros: i64,
}

impl ToSql for Iv {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.extend_from_slice(&self.micros.to_be_bytes());
        out.extend_from_slice(&self.days.to_be_bytes());
        out.extend_from_slice(&self.months.to_be_bytes());
        Ok(IsNull::No)
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::INTERVAL
    }
    to_sql_checked!();
}

impl<'a> FromSql<'a> for Iv {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let b: [u8; 16] = raw.try_into()?;
        Ok(Iv {
            micros: i64::from_be_bytes(b[0..8].try_into()?),
            days: i32::from_be_bytes(b[8..12].try_into()?),
            months: i32::from_be_bytes(b[12..16].try_into()?),
        })
    }
    fn accepts(ty: &Type) -> bool {
        *ty == Type::INTERVAL
    }
}

const HOUR: i64 = 3_600_000_000;

#[tokio::test]
async fn a_text_bound_interval_parameter_reads_back_as_an_interval() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed("SELECT $1::interval", &[Type::TEXT])
        .await
        .expect("prepare with a text parameter, as sqlx declares a String");
    let row = client
        .query_one(&stmt, &[&"1 day 02:00:00"])
        .await
        .expect("bind '1 day 02:00:00' as text");
    assert_eq!(row.columns()[0].type_(), &Type::INTERVAL);
    assert_eq!(
        row.get::<_, Iv>(0),
        Iv {
            months: 0,
            days: 1,
            micros: 2 * HOUR
        }
    );
}

#[tokio::test]
async fn the_sweep_cutoff_compares_with_a_timestamptz() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed(
            "SELECT '2024-01-31 00:00:00+00'::timestamptz - $1::interval \
             < '2024-01-02 00:00:00+00'::timestamptz",
            &[Type::TEXT],
        )
        .await
        .expect("prepare the sweep predicate");
    for (days, older) in [("30 days", true), ("28 days", false)] {
        let row = client
            .query_one(&stmt, &[&days])
            .await
            .expect("sweep predicate");
        assert_eq!(row.get::<_, bool>(0), older, "{days}");
    }
}

#[tokio::test]
async fn a_binary_interval_parameter_is_decoded() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed("SELECT ($1::interval)::text", &[Type::INTERVAL])
        .await
        .expect("prepare with an interval parameter");
    let iv = Iv {
        months: 14,
        days: 3,
        micros: 4 * HOUR,
    };
    let row = client
        .query_one(&stmt, &[&iv])
        .await
        .expect("bind binary interval");
    assert_eq!(row.get::<_, String>(0), "1 year 2 mons 3 days 04:00:00");
}

#[tokio::test]
async fn a_malformed_interval_parameter_is_refused_by_sqlstate() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed("SELECT $1::interval", &[Type::TEXT])
        .await
        .expect("prepare");
    let err = client
        .query_one(&stmt, &[&"30 dayz"])
        .await
        .expect_err("a malformed interval must be refused");
    let code = err.as_db_error().map(|d| d.code().code().to_string());
    assert_eq!(code.as_deref(), Some("22007"), "{err:?}");
}

/// `INTERVAL '…'`, the SQL-standard typed literal, over the wire (t_e945d04e). These are
/// mbx-cache's test statements; each failed with 42601 before.
#[tokio::test]
async fn the_interval_typed_literal_runs_in_select_and_update() {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;

    let row = client
        .query_one(
            "SELECT now() - interval '3 days' < now() - interval '2 days'",
            &[],
        )
        .await
        .expect("no-FROM select with an interval typed literal");
    assert!(row.get::<_, bool>(0));
    let row = client
        .query_one("SELECT interval '1 day 02:00:00'", &[])
        .await
        .expect("a bare interval typed literal");
    assert_eq!(
        row.get::<_, Iv>(0),
        Iv {
            months: 0,
            days: 1,
            micros: 2 * HOUR
        }
    );

    client
        .batch_execute(
            "CREATE TABLE blobs (namespace TEXT NOT NULL, hash TEXT NOT NULL, \
             last_accessed_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
             PRIMARY KEY (namespace, hash))",
        )
        .await
        .expect("create");
    client
        .execute(
            "INSERT INTO blobs (namespace, hash) VALUES ('ns', 'h1')",
            &[],
        )
        .await
        .expect("insert");
    let aged = client
        .execute(
            "UPDATE blobs SET last_accessed_at = now() - interval '3 days' WHERE namespace = $1",
            &[&"ns"],
        )
        .await
        .expect("mbx-cache's ageing UPDATE");
    assert_eq!(aged, 1);
    let row = client
        .query_one(
            "SELECT last_accessed_at < now() - interval '2 days' FROM blobs \
             WHERE namespace = 'ns' AND hash = 'h1'",
            &[],
        )
        .await
        .expect("read back");
    assert!(
        row.get::<_, bool>(0),
        "the access time moved back three days"
    );
    // mbx-cache's `access_age_seconds`: EXTRACT(EPOCH FROM (now() - ts))::float8.
    let age = client
        .query_one(
            "SELECT EXTRACT(EPOCH FROM (now() - last_accessed_at))::float8 AS age \
             FROM blobs WHERE namespace = $1",
            &[&"ns"],
        )
        .await
        .expect("mbx-cache's age query")
        .get::<_, f64>("age");
    assert!(
        (259_200.0..259_300.0).contains(&age),
        "three days and a moment, in seconds: {age}"
    );
}

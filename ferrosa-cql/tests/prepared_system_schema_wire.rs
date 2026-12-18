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

//! A prepared SELECT on a synthesized `system_schema` table, over the wire.
//!
//! Drivers check the session keyspace at connect with
//! `SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?`,
//! prepared. The unprepared form always worked; the prepared form failed with
//! "table system_schema.keyspaces not found" because the prepared-SELECT fast
//! path treated "not a storage table" as "does not exist" instead of handing
//! the statement to the general SELECT path that serves the schema tables.

// `ferrosa_cql::test_util` exists only with the `test-util` feature.
#![cfg(feature = "test-util")]

use ferrosa_cql::client::CqlClient;
use ferrosa_cql::server::{CqlServer, ServerConfig};

const KEYSPACE_PROBE: &str =
    "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?";

async fn start_server() -> (std::net::SocketAddr, tempfile::TempDir) {
    let dir = tempfile::TempDir::new().unwrap();
    let state = ferrosa_cql::test_util::standalone_for_test(dir.path());
    let config = ServerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        max_connections: 4,
        auth_disabled: true,
        ..ServerConfig::default()
    };
    let addr = CqlServer::new(config, state)
        .start_background()
        .await
        .unwrap();
    (addr, dir)
}

fn text_column(row: &ferrosa_cql::client::ResultRow, idx: usize) -> String {
    let bytes = row.columns[idx]
        .as_ref()
        .unwrap_or_else(|| panic!("column {idx} is NULL"));
    String::from_utf8(bytes.clone()).unwrap()
}

#[tokio::test]
async fn prepared_select_on_system_schema_keyspaces_returns_the_row() {
    let (addr, _dir) = start_server().await;
    let mut client = CqlClient::connect(addr).await.unwrap();
    client
        .query(
            "CREATE KEYSPACE baselines WITH replication = \
             {'class': 'SimpleStrategy', 'replication_factor': 1}",
        )
        .await
        .unwrap();

    let unprepared = client
        .query(
            "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'baselines'",
        )
        .await
        .unwrap();
    assert_eq!(
        unprepared.rows.len(),
        1,
        "unprepared form returns the keyspace"
    );

    let stmt = client.prepare(KEYSPACE_PROBE).await.unwrap();
    let hit = client
        .execute(&stmt, &[Some(b"baselines".to_vec())], 0x0001)
        .await
        .expect("prepared SELECT on system_schema.keyspaces must execute");
    assert_eq!(hit.rows.len(), 1, "prepared form returns the keyspace");
    assert_eq!(text_column(&hit.rows[0], 0), "baselines");

    let miss = client
        .execute(&stmt, &[Some(b"no_such_keyspace".to_vec())], 0x0001)
        .await
        .unwrap();
    assert!(
        miss.rows.is_empty(),
        "a keyspace that does not exist matches no row, got {:?}",
        miss.rows
    );
}

#[tokio::test]
async fn prepared_select_on_a_missing_table_still_fails_loud() {
    let (addr, _dir) = start_server().await;
    let mut client = CqlClient::connect(addr).await.unwrap();
    client
        .query(
            "CREATE KEYSPACE ks1 WITH replication = \
             {'class': 'SimpleStrategy', 'replication_factor': 1}",
        )
        .await
        .unwrap();
    let outcome = match client
        .prepare("SELECT v FROM ks1.absent WHERE id = ?")
        .await
    {
        Err(e) => e.to_string(),
        Ok(stmt) => match client
            .execute(&stmt, &[Some(vec![0, 0, 0, 1])], 0x0001)
            .await
        {
            Err(e) => e.to_string(),
            Ok(rows) => panic!("SELECT on a missing table returned {:?}", rows.rows),
        },
    };
    assert!(
        outcome.contains("absent"),
        "the error names the missing table: {outcome}"
    );
}

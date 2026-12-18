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

//! Session settings over the PostgreSQL wire.
#[path = "common/pg_server.rs"]
mod pg_server;

use tokio_postgres::{Client, SimpleQueryMessage};

async fn check_setting(client: &Client, sql: &str, name: &str, value: &str) {
    let messages = client.simple_query(sql).await.unwrap();
    let rows = messages
        .iter()
        .filter_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => Some(row.get(name)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(rows, [Some(value)], "{sql}");
}

#[tokio::test]
async fn show_matches_startup_parameters() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    check_setting(&client, "SHOW server_encoding", "server_encoding", "UTF8").await;
    check_setting(
        &client,
        "show STANDARD_CONFORMING_STRINGS;",
        "standard_conforming_strings",
        "on",
    )
    .await;
}

#[tokio::test]
async fn session_name_is_local_and_transactional() {
    let server = pg_server::start_server(0).await;
    let a = pg_server::connect(server.port).await;
    let b = pg_server::connect(server.port).await;
    let name = "application_name";
    let show = "SHOW application_name";
    check_setting(
        &a,
        "SET application_name = 'it''s; mine'; SHOW application_name",
        name,
        "it's; mine",
    )
    .await;
    check_setting(&b, show, name, "").await;
    a.batch_execute("BEGIN; SET application_name TO 'temporary'")
        .await
        .unwrap();
    check_setting(&a, show, name, "temporary").await;
    let error = a.simple_query("SHOW not_a_parameter").await.unwrap_err();
    assert_eq!(error.code().unwrap().code(), "42704");
    assert_eq!(
        a.simple_query(show)
            .await
            .unwrap_err()
            .code()
            .unwrap()
            .code(),
        "25P02"
    );
    a.batch_execute("ROLLBACK").await.unwrap();
    check_setting(&a, show, name, "it's; mine").await;
    a.batch_execute("BEGIN; SET application_name = 'persist'; COMMIT")
        .await
        .unwrap();
    let stmt = a.prepare(show).await.unwrap();
    assert_eq!(
        a.query_one(&stmt, &[]).await.unwrap().get::<_, String>(0),
        "persist"
    );
    a.execute("RESET application_name", &[]).await.unwrap();
    assert_eq!(
        a.query_one(&stmt, &[]).await.unwrap().get::<_, String>(0),
        ""
    );
    assert!(a
        .simple_query("SET server_encoding TO 'foo'")
        .await
        .is_err());
}

#[tokio::test]
async fn reset_restores_startup_application_name() {
    let server = pg_server::start_server(0).await;
    let (client, connection) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(server.port)
        .user("ferrosa_user")
        .password("devpass")
        .dbname("ferrosa")
        .application_name("startup")
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
        .execute("SET application_name TO 'changed'", &[])
        .await
        .unwrap();
    check_setting(
        &client,
        "SHOW application_name",
        "application_name",
        "changed",
    )
    .await;
    check_setting(
        &client,
        "RESET application_name; SHOW application_name",
        "application_name",
        "startup",
    )
    .await;
}

#[tokio::test]
async fn malformed_settings_do_not_apply_a_prefix() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    for query in [
        "SHOW application_name extra",
        "SET application_name = 'a' garbage",
        "RESET application_name garbage",
    ] {
        assert_eq!(
            client
                .simple_query(query)
                .await
                .unwrap_err()
                .code()
                .unwrap()
                .code(),
            "42601",
            "{query}"
        );
    }
    check_setting(&client, "SHOW application_name", "application_name", "").await;
}

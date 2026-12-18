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

//! INSERT without a target column list follows the visible catalog order.
#[path = "common/pg_server.rs"]
mod pg_server;
use tokio_postgres::types::Type;

#[tokio::test]
async fn implicit_insert_uses_the_declared_prefix_for_values_and_parameters() {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute("CREATE TABLE by_position (z text, id int PRIMARY KEY, a int DEFAULT 42)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO by_position VALUES ('first', 1, 7), ('second', 2, 8)")
        .await
        .unwrap();
    let insert = client
        .prepare("INSERT INTO by_position VALUES ($1, $2)")
        .await
        .unwrap();
    assert_eq!(insert.params(), &[Type::TEXT, Type::INT4]);
    assert_eq!(
        client.execute(&insert, &[&"third", &3i32]).await.unwrap(),
        1
    );
    for (sql, code) in [
        (
            "INSERT INTO by_position VALUES ('extra', 4, 9, 10)",
            "42601",
        ),
        (
            "INSERT INTO by_position VALUES ('fourth', 4), ('fifth', 5, 11)",
            "42601",
        ),
        ("INSERT INTO by_position (id, z) VALUES (4)", "42601"),
        (
            "INSERT INTO by_position (id, missing) VALUES (4, 2)",
            "42703",
        ),
        ("INSERT INTO no_such_table VALUES (1)", "42P01"),
    ] {
        assert_eq!(
            client
                .simple_query(sql)
                .await
                .unwrap_err()
                .code()
                .unwrap()
                .code(),
            code,
            "{sql}"
        );
    }
    let rows = client
        .query("SELECT z, id, a FROM by_position ORDER BY id", &[])
        .await
        .unwrap();
    let values: Vec<(String, i32, i32)> = rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        values,
        [
            ("first".into(), 1, 7),
            ("second".into(), 2, 8),
            ("third".into(), 3, 42)
        ]
    );
}

#[tokio::test]
async fn implicit_insert_skips_hidden_key() {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute("CREATE TABLE no_key (z text, a int)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO no_key VALUES ('abc', 123)")
        .await
        .unwrap();
    let row = client
        .query_one("SELECT z, a FROM no_key", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "abc");
    assert_eq!(row.get::<_, i32>(1), 123);
}

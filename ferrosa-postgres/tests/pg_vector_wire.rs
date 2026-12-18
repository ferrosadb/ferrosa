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

//! Fixed-width float vectors through the PG wire and storage provider.
#[path = "common/pg_server.rs"]
mod pg_server;

#[tokio::test]
async fn vectors_round_trip_and_enforce_dimensions() {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute("CREATE TABLE vecs (id integer PRIMARY KEY, embedding vector(3))")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO vecs (id, embedding) VALUES (1, '[1, 2.5,-3]'), (2, NULL)")
        .await
        .unwrap();
    for bad in ["[1,2]", "not a vector", "[1,Inf,0]", "[NaN,1,0]"] {
        assert!(client
            .batch_execute(&format!(
                "INSERT INTO vecs (id, embedding) VALUES (3, '{bad}')"
            ))
            .await
            .is_err());
    }
    let rows = client
        .query("SELECT embedding FROM vecs ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "[1,2.5,-3]");
    assert_eq!(rows[1].get::<_, Option<String>>(0), None);
}

#[tokio::test]
async fn exact_vector_operations_and_filtered_ordering() {
    let server = pg_server::start_server_with_ddl().await;
    let client = pg_server::connect(server.port).await;
    client
        .batch_execute("CREATE TABLE vecs (id integer PRIMARY KEY, embedding vector(2))")
        .await
        .unwrap();
    client
        .batch_execute(
            "INSERT INTO vecs (id, embedding) VALUES (1, '[3,4]'), (2, '[0,1]'), (3,'[0,0]')",
        )
        .await
        .unwrap();
    let row = client
        .query_one(
            "SELECT embedding <-> '[0,0]', embedding <#> '[1,1]', embedding <=> '[1,0]',
                inner_product(embedding,'[1,1]'), vector_dims(embedding), vector_norm(embedding),
                embedding + '[1,1]', embedding - '[1,1]' FROM vecs WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, f64>(0), 5.);
    assert_eq!(row.get::<_, f64>(1), -7.);
    assert_eq!(row.get::<_, f64>(2), 0.4);
    assert_eq!(row.get::<_, f64>(3), 7.);
    assert_eq!(row.get::<_, i32>(4), 2);
    assert_eq!(row.get::<_, f64>(5), 5.);
    assert_eq!(row.get::<_, String>(6), "[4,5]");
    assert_eq!(row.get::<_, String>(7), "[2,3]");
    let rows = client
        .query(
            "SELECT id FROM vecs WHERE id > $1 ORDER BY embedding <-> '[0,0]' LIMIT 2",
            &[&0i32],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.get::<_, i32>(0)).collect::<Vec<_>>(),
        [3, 2]
    );
    for (op, nearest) in [("<=>", 2), ("<#>", 1)] {
        let row = client
            .query_one(
                &format!(
                    "SELECT id FROM vecs WHERE id <> 3 ORDER BY embedding {op} '[0,1]' LIMIT 1"
                ),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), nearest);
    }
    assert!(client
        .query("SELECT embedding <-> '[1]' FROM vecs", &[])
        .await
        .is_err());
}

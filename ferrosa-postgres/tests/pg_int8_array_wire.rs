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

//! `int8[]` parameters (OID 1016) with a real driver (`specs/in-process/pg-mbx-cache-sql.md`
//! item 7). mbx-cache binds `Vec<i64>`, which drivers send in binary under OID 1016.

#[path = "common/pg_server.rs"]
mod pg_server;

use tokio_postgres::types::Type;

#[tokio::test]
async fn a_binary_int8_array_parameter_round_trips() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed("SELECT $1::bigint[]", &[Type::INT8_ARRAY])
        .await
        .expect("prepare with an int8[] parameter");
    let values: Vec<i64> = vec![1, -2, i64::MAX, i64::MIN];
    let row = client
        .query_one(&stmt, &[&values])
        .await
        .expect("bind a binary int8[]");
    assert_eq!(row.get::<_, Vec<i64>>(0), values);
}

#[tokio::test]
async fn null_elements_and_the_empty_array_survive() {
    let server = pg_server::start_server(0).await;
    let client = pg_server::connect(server.port).await;
    let stmt = client
        .prepare_typed("SELECT $1::bigint[]", &[Type::INT8_ARRAY])
        .await
        .expect("prepare");
    let with_null: Vec<Option<i64>> = vec![Some(7), None];
    let row = client
        .query_one(&stmt, &[&with_null])
        .await
        .expect("NULL element");
    assert_eq!(row.get::<_, Vec<Option<i64>>>(0), with_null);
    let empty: Vec<i64> = Vec::new();
    let row = client
        .query_one(&stmt, &[&empty])
        .await
        .expect("empty array");
    assert_eq!(row.get::<_, Vec<i64>>(0), empty);
}

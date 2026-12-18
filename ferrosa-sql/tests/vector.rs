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

//! PostgreSQL fixed-width vector syntax.
use ferrosa_sql::parse_statement;

#[test]
fn vector_dimensions_are_bounded() {
    parse_statement("CREATE TABLE v (id integer PRIMARY KEY, embedding vector(3))").unwrap();
    for n in [0, 16001] {
        assert!(parse_statement(&format!(
            "CREATE TABLE v (id integer PRIMARY KEY, embedding vector({n}))"
        ))
        .is_err());
    }
}

#[test]
fn vector_distance_operators_in_projection_and_sort() {
    for op in ["<->", "<#>", "<=>"] {
        parse_statement(&format!(
            "SELECT embedding {op} '[1,0]' FROM v ORDER BY embedding {op} '[1,1]' LIMIT 1"
        ))
        .unwrap();
    }
}

#[test]
fn fixed_width_literals_support_exact_distance() {
    use ferrosa_sql::{execute, MapCatalog, Statement, Value};
    let Statement::Select(stmt) =
        parse_statement("SELECT l2_distance('[3,4]', '[0,0]'), cosine_distance('[1,0]', '[0,1]')")
            .unwrap()
    else {
        panic!()
    };
    let result = execute(&stmt, &MapCatalog::new(), "public", &[]).unwrap();
    assert_eq!(result.rows[0].0, vec![Value::float(5.), Value::float(1.)]);
}

#[test]
fn vector_functions_do_not_reinterpret_text_columns() {
    use ferrosa_sql::{
        execute, Column, ColumnType, InMemoryTable, MapCatalog, RelSchema, Row, Statement, Value,
    };
    let table = InMemoryTable::new(
        RelSchema::new(vec![
            Column::new("s", ColumnType::Text),
            Column::new("v", ColumnType::Vector),
        ]),
        vec![Row(vec![
            Value::Text("[1]".into()),
            Value::Text("[2]".into()),
        ])],
    );
    let catalog = MapCatalog::new().with_table("public", "vectors", std::sync::Arc::new(table));
    for sql in [
        "SELECT s <-> '[1]' FROM vectors",
        "SELECT v + s FROM vectors",
        "SELECT v - s FROM vectors",
    ] {
        let Statement::Select(stmt) = parse_statement(sql).unwrap() else {
            panic!()
        };
        assert!(execute(&stmt, &catalog, "public", &[]).is_err(), "{sql}");
    }
}

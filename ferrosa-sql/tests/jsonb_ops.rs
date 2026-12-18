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

//! jsonb field access: `->`, `->>`, `?` and `jsonb_typeof`
//! (`specs/in-process/pg-mbx-cache-sql.md` item 2; model
//! `specs/lean4/Ferrosa/Sql/JsonbAccess.lean`).
//!
//! Expected values are PostgreSQL 16's answers to the same queries.

use std::sync::Arc;

use ferrosa_sql::types::{Column, ColumnType, RelSchema, Row, Value};
use ferrosa_sql::{execute, parse_statement, ExecError, InMemoryTable, MapCatalog, Statement};

fn jsonb(text: &str) -> Value {
    let limits = ferrosa_jsonb::Limits::from_config(
        &ferrosa_jsonb::LimitsConfig::default(),
        ferrosa_jsonb::HARD_MAX_ENCODED_BYTES as u64,
    )
    .expect("limits");
    let encoded = ferrosa_jsonb::parse_text(text.as_bytes(), &limits).expect("valid json");
    Value::Jsonb(ferrosa_jsonb::JsonbValue::from_encoded(encoded).expect("cell"))
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

/// `public.d (id int, doc jsonb)`: the shapes mbx-cache stores in `action_results.result`.
fn catalog() -> MapCatalog {
    let schema = RelSchema::new(vec![
        Column::new("id", ColumnType::Int),
        Column::new("doc", ColumnType::Jsonb),
    ]);
    let rows = vec![
        vec![
            Value::Int(1),
            jsonb(r#"{"result":{"k":1},"metadata":{"algorithm":"blake3","hash":"ab","size":12}}"#),
        ],
        vec![
            Value::Int(2),
            jsonb(r#"{"result":[1,"two",null],"n":null}"#),
        ],
        vec![Value::Int(3), jsonb(r#""result""#)],
        vec![Value::Int(4), Value::Null],
    ];
    MapCatalog::new().with_table(
        "public",
        "d",
        Arc::new(InMemoryTable::new(
            schema,
            rows.into_iter().map(Row).collect(),
        )),
    )
}

fn select(sql: &str) -> Vec<Vec<Value>> {
    let Statement::Select(stmt) =
        parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
    else {
        panic!("not a select: {sql}")
    };
    execute(&stmt, &catalog(), "public", &[])
        .unwrap_or_else(|e| panic!("execute {sql}: {e}"))
        .rows
        .into_iter()
        .map(|r| r.0)
        .collect()
}

fn column(sql: &str) -> Vec<Value> {
    select(sql).into_iter().map(|mut r| r.remove(0)).collect()
}

#[test]
fn arrow_text_extracts_strings_unquoted_and_json_null_as_sql_null() {
    assert_eq!(
        column("SELECT doc -> 'metadata' ->> 'algorithm' FROM d ORDER BY id"),
        vec![text("blake3"), Value::Null, Value::Null, Value::Null]
    );
    // A number renders as its JSON text, ready for `::bigint`.
    assert_eq!(
        column("SELECT (doc -> 'metadata' ->> 'size')::bigint FROM d WHERE id = 1"),
        vec![Value::Int(12)]
    );
    // JSON null under a present key: `->` finds it, `->>` is SQL NULL.
    assert_eq!(
        select("SELECT doc -> 'n' IS NULL, doc ->> 'n' IS NULL FROM d WHERE id = 2"),
        vec![vec![Value::Bool(false), Value::Bool(true)]]
    );
}

#[test]
fn arrow_returns_jsonb_and_null_for_a_missing_key_or_wrong_container() {
    assert_eq!(
        column("SELECT doc -> 'result' FROM d ORDER BY id"),
        vec![
            jsonb(r#"{"k":1}"#),
            jsonb(r#"[1,"two",null]"#),
            Value::Null, // a string has no keys
            Value::Null, // NULL in, NULL out
        ]
    );
    assert_eq!(
        column("SELECT doc -> 'absent' FROM d WHERE id = 1"),
        vec![Value::Null]
    );
}

#[test]
fn arrow_with_an_integer_indexes_arrays_negative_from_the_end() {
    assert_eq!(
        select(
            "SELECT doc -> 'result' -> 0, doc -> 'result' ->> 1, doc -> 'result' -> -1, \
             doc -> 'result' -> 3, doc -> 0 FROM d WHERE id = 2"
        ),
        vec![vec![
            jsonb("1"),
            text("two"),
            jsonb("null"),
            Value::Null, // past the end
            Value::Null, // an object is not indexed
        ]]
    );
}

#[test]
fn question_mark_tests_top_level_keys_array_strings_and_a_string_itself() {
    assert_eq!(
        column("SELECT doc ? 'result' FROM d ORDER BY id"),
        vec![
            Value::Bool(true), // object key
            Value::Bool(true), // object key
            Value::Bool(true), // the string itself
            Value::Null,       // NULL in, NULL out
        ]
    );
    assert_eq!(
        select(
            "SELECT doc -> 'result' ? 'two', doc -> 'result' ? '1', doc ? 'k' FROM d WHERE id = 2"
        ),
        vec![vec![
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(false)
        ]]
    );
}

#[test]
fn jsonb_typeof_names_each_kind() {
    assert_eq!(
        select(
            "SELECT jsonb_typeof(doc), jsonb_typeof(doc -> 'result'), \
             jsonb_typeof(doc -> 'metadata' -> 'size') FROM d WHERE id = 1"
        ),
        vec![vec![text("object"), text("object"), text("number")]]
    );
    assert_eq!(
        select(
            "SELECT jsonb_typeof(doc -> 'result'), jsonb_typeof(doc -> 'result' -> 1), \
             jsonb_typeof(doc -> 'n'), jsonb_typeof(doc -> 'absent') FROM d WHERE id = 2"
        ),
        vec![vec![
            text("array"),
            text("string"),
            text("null"),
            Value::Null
        ]]
    );
}

#[test]
fn mbx_cache_migration_predicate_selects_only_wrapped_objects() {
    // `UPDATE action_results SET result = result -> 'result'
    //    WHERE result ? 'result' AND jsonb_typeof(result -> 'result') = 'object'`
    assert_eq!(
        column(
            "SELECT id FROM d WHERE doc ? 'result' \
             AND jsonb_typeof(doc -> 'result') = 'object' ORDER BY id"
        ),
        vec![Value::Int(1)]
    );
}

#[test]
fn operators_bind_tighter_than_comparison_and_looser_than_arithmetic() {
    // `a ->> 'k' = 'v'` is `(a ->> 'k') = 'v'`.
    assert_eq!(
        column("SELECT doc -> 'metadata' ->> 'hash' = 'ab' FROM d WHERE id = 1"),
        vec![Value::Bool(true)]
    );
}

#[test]
fn a_non_jsonb_left_operand_is_refused() {
    let Statement::Select(stmt) = parse_statement("SELECT id -> 'k' FROM d").unwrap() else {
        panic!("select")
    };
    match execute(&stmt, &catalog(), "public", &[]) {
        Err(ExecError::Eval { sqlstate, .. }) => assert_eq!(sqlstate, "42883"),
        other => panic!("int has no ->: {other:?}"),
    }
}

#[test]
fn containment_and_numeric_member_cast() {
    assert_eq!(
        select(
            r#"SELECT doc @> '{"result":{"k":1.0}}', (doc->'result'->'k')::int, doc @> '{"result":[null,1]}' FROM d ORDER BY id"#
        ),
        vec![
            vec![Value::Bool(true), Value::Int(1), Value::Bool(false)],
            vec![Value::Bool(false), Value::Null, Value::Bool(true)],
            vec![Value::Bool(false), Value::Null, Value::Bool(false)],
            vec![Value::Null, Value::Null, Value::Null],
        ]
    );
}

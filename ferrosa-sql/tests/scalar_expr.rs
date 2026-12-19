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

//! W1 — general scalar expressions, joins, subqueries and CTEs, end to end
//! (parse → plan → execute) against in-memory tables.
//!
//! The semantics are the ones `specs/lean4/Ferrosa/Sql/Expr.lean` pins: three-
//! valued logic, `= ANY` and `NOT IN` with NULLs, `coalesce`, and `WHERE` keeping
//! only TRUE rows. The last tests run Postgrex's type-bootstrap query verbatim,
//! which is the first statement any Elixir client sends.

use std::sync::Arc;

use ferrosa_sql::types::{Column, ColumnType, RelSchema, Row, Value};
use ferrosa_sql::{
    execute, parse_statement, ArrayElem, ArrayValue, Catalog, Expr, InMemoryTable, MapCatalog,
    Statement,
};

fn int(n: i64) -> Value {
    Value::Int(n)
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

fn table(cols: &[(&str, ColumnType)], rows: Vec<Vec<Value>>) -> Arc<InMemoryTable> {
    let schema = RelSchema::new(cols.iter().map(|(n, t)| Column::new(*n, *t)).collect());
    Arc::new(InMemoryTable::new(
        schema,
        rows.into_iter().map(Row).collect(),
    ))
}

/// `public.t`: id, a, b, s, n (n is nullable).
fn catalog() -> MapCatalog {
    use ColumnType::*;
    let t = table(
        &[("id", Int), ("a", Int), ("b", Int), ("s", Text), ("n", Int)],
        vec![
            vec![int(1), int(1), int(1), text("x"), Value::Null],
            vec![int(2), int(2), int(5), text("y"), int(7)],
            vec![int(3), int(9), int(4), text("x"), int(3)],
        ],
    );
    let u = table(
        &[("tid", Int), ("tag", Text)],
        vec![
            vec![int(1), text("red")],
            vec![int(1), text("blue")],
            vec![int(3), text("green")],
        ],
    );
    MapCatalog::new()
        .with_table("public", "t", t)
        .with_table("public", "u", u)
}

fn select(sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    select_in(&catalog(), "public", sql, params)
}

fn select_in(cat: &MapCatalog, schema: &str, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    let Statement::Select(stmt) =
        parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
    else {
        panic!("not a select: {sql}")
    };
    execute(&stmt, cat, schema, params)
        .unwrap_or_else(|e| panic!("execute {sql}: {e}"))
        .rows
        .into_iter()
        .map(|r| r.0)
        .collect()
}

// -- projections and arithmetic --------------------------------------------------

#[test]
fn projects_arithmetic_over_columns() {
    let rows = select("SELECT id, a + b * 2 AS x, -a FROM t ORDER BY id", &[]);
    assert_eq!(
        rows,
        vec![
            vec![int(1), int(3), int(-1)],
            vec![int(2), int(12), int(-2)],
            vec![int(3), int(17), int(-9)],
        ]
    );
}

#[test]
fn arithmetic_with_null_is_null_and_parameters_bind() {
    let rows = select("SELECT n + $1 FROM t ORDER BY id", &[int(10)]);
    assert_eq!(rows, vec![vec![Value::Null], vec![int(17)], vec![int(13)]]);
}

// -- WHERE beyond column-op-literal ---------------------------------------------

#[test]
fn compares_column_to_column() {
    let rows = select("SELECT id FROM t WHERE a = b", &[]);
    assert_eq!(rows, vec![vec![int(1)]]);
    let rows = select("SELECT id FROM t WHERE a < b ORDER BY id", &[]);
    assert_eq!(rows, vec![vec![int(2)]]);
}

#[test]
fn unknown_conditions_drop_rows_and_is_null_is_two_valued() {
    // n > 0 is UNKNOWN for id 1: dropped, not kept.
    assert_eq!(
        select("SELECT id FROM t WHERE n > 0 ORDER BY id", &[]),
        vec![vec![int(2)], vec![int(3)]]
    );
    assert_eq!(
        select("SELECT id FROM t WHERE n IS NULL", &[]),
        vec![vec![int(1)]]
    );
    assert_eq!(
        select("SELECT id FROM t WHERE n IS NOT NULL ORDER BY id", &[]),
        vec![vec![int(2)], vec![int(3)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE (a < b AND s = 'y') OR n IS NULL ORDER BY id",
            &[]
        ),
        vec![vec![int(1)], vec![int(2)]]
    );
}

#[test]
fn legacy_shapes_still_lower_to_the_fast_path() {
    let Statement::Select(stmt) = parse_statement("SELECT * FROM t WHERE id = $1").unwrap() else {
        panic!()
    };
    assert!(
        matches!(stmt.filter, Some(Expr::Compare { .. })),
        "column = $1 keeps the Compare shape point reads and Accord read sets rely on"
    );
}

// -- functions, CASE, IN, BETWEEN, casts ----------------------------------------

#[test]
fn coalesce_char_length_mod_and_case() {
    let rows = select(
        "SELECT coalesce(n, 0), char_length(s || 'ab'), mod(a, 3), \
         CASE WHEN a > 1 THEN 'big' ELSE 'small' END FROM t ORDER BY id",
        &[],
    );
    assert_eq!(
        rows,
        vec![
            vec![int(0), int(3), int(1), text("small")],
            vec![int(7), int(3), int(2), text("big")],
            vec![int(3), int(3), int(0), text("big")],
        ]
    );
}

#[test]
fn in_lists_and_not_in_with_a_null() {
    assert_eq!(
        select("SELECT id FROM t WHERE a IN (2, 9) ORDER BY id", &[]),
        vec![vec![int(2)], vec![int(3)]]
    );
    // NOT IN over a list holding NULL is never TRUE (Expr.lean: not_in_with_null_never_true).
    assert_eq!(
        select("SELECT id FROM t WHERE a NOT IN (2, NULL)", &[]),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        select("SELECT id FROM t WHERE a BETWEEN 2 AND 9 ORDER BY id", &[]),
        vec![vec![int(2)], vec![int(3)]]
    );
}

#[test]
fn casts_between_scalar_types() {
    let rows = select(
        "SELECT a::text, '42'::int + 1, (a > 1)::int FROM t WHERE id = 2",
        &[],
    );
    assert_eq!(rows, vec![vec![text("2"), int(43), int(1)]]);
}

// -- = ANY(array) ---------------------------------------------------------------

#[test]
fn equals_any_over_an_array_parameter_and_constructor() {
    let states = Value::Array(ArrayValue::new(ArrayElem::Text, vec![text("x"), text("z")]));
    assert_eq!(
        select("SELECT id FROM t WHERE s = ANY($1) ORDER BY id", &[states]),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE a = ANY(ARRAY[2, 9]) ORDER BY id",
            &[]
        ),
        vec![vec![int(2)], vec![int(3)]]
    );
}

// -- joins ----------------------------------------------------------------------

#[test]
fn left_join_keeps_unmatched_rows_with_nulls() {
    let rows = select(
        "SELECT t.id, u.tag FROM t LEFT JOIN u ON u.tid = t.id ORDER BY t.id, u.tag",
        &[],
    );
    assert_eq!(
        rows,
        vec![
            vec![int(1), text("blue")],
            vec![int(1), text("red")],
            vec![int(2), Value::Null],
            vec![int(3), text("green")],
        ]
    );
}

#[test]
fn joins_on_arbitrary_conditions_and_more_than_two_tables() {
    let rows = select(
        "SELECT x.id, y.id FROM t AS x JOIN t AS y ON y.a = x.b OR y.id = x.n \
         LEFT JOIN u ON u.tid = y.id AND u.tag = 'green' WHERE u.tag IS NOT NULL ORDER BY x.id",
        &[],
    );
    // x=2 (b=5, n=7): no y. x=3 (b=4, n=3): y=3 via n; u has green for 3.
    assert_eq!(rows, vec![vec![int(3), int(3)]]);
}

#[test]
fn comma_and_cross_join_are_the_same_product() {
    // t_07aa234b: PostgreSQL accepts `FROM t a, t b` and `FROM t a CROSS JOIN t b`
    // as one thing — every row of `a` paired with every row of `b`. Ferrosa refused
    // both at the parser (`expected end of statement, found Comma` and
    // `found Ident("CROSS")`).
    //
    // RED as written: the parse fails, so the query never runs. `t` has 3 rows, so
    // the product is 9.
    assert_eq!(
        select("SELECT count(*) FROM t a, t b", &[]),
        vec![vec![int(9)]],
        "a comma join is a cross product"
    );
    assert_eq!(
        select("SELECT count(*) FROM t a CROSS JOIN t b", &[]),
        vec![vec![int(9)]],
        "CROSS JOIN is the same product"
    );
}

#[test]
fn generate_series_in_from_lists_the_inclusive_range() {
    // t_07aa234b: `SELECT count(*) FROM generate_series(1,3)` is three rows, and
    // PostgreSQL's range is INCLUSIVE of both ends. Ferrosa refused it at the parser
    // (`expected end of statement, found LParen`).
    //
    // RED as written: the parse fails, so the query never runs.
    assert_eq!(
        select("SELECT count(*) FROM generate_series(1,3)", &[]),
        vec![vec![int(3)]],
        "1..=3 is three rows"
    );
    assert_eq!(
        select("SELECT * FROM generate_series(1,3) ORDER BY 1", &[]),
        vec![vec![int(1)], vec![int(2)], vec![int(3)]],
        "the series lists 1, 2, 3 in order"
    );
    // A single value is one row, not zero.
    assert_eq!(
        select("SELECT count(*) FROM generate_series(5,5)", &[]),
        vec![vec![int(1)]]
    );
    // A descending range yields nothing, as in PostgreSQL.
    assert_eq!(
        select("SELECT count(*) FROM generate_series(3,1)", &[]),
        vec![vec![int(0)]]
    );
}

#[test]
fn generate_series_streams_so_limit_bounds_it_without_a_server_side_cap() {
    // A result is bounded by the query's LIMIT and paging, never by a server-side
    // row cap (p0-oom-audit `server-side-result-cap`). The series is streamed, so a
    // trillion-row range under LIMIT 2 OFFSET 1 yields its 2nd and 3rd values. A
    // materialised series could not finish this, and a capped one refuses it.
    //
    // RED as written: the old source refused any series past 1,000,000 rows with
    // SQLSTATE 54000 before LIMIT applied.
    assert_eq!(
        select(
            "SELECT * FROM generate_series(1,1000000000000) LIMIT 2 OFFSET 1",
            &[]
        ),
        vec![vec![int(2)], vec![int(3)]],
    );
}

#[test]
fn generate_series_over_the_whole_bigint_range_streams_without_overflow() {
    // The full i64 range has 2^64 values, so its length is not an i64: computing
    // `hi - lo + 1` overflows. A streamed range never computes a length.
    //
    // RED as written: the length was computed before LIMIT applied.
    assert_eq!(
        select(
            "SELECT * FROM generate_series(-9223372036854775808,9223372036854775807) LIMIT 1",
            &[]
        ),
        vec![vec![int(i64::MIN)]],
    );
}

#[test]
fn generate_series_with_either_null_bound_is_empty() {
    // PostgreSQL: a NULL bound yields no rows, not an error.
    //
    // RED as written: a NULL bound was refused with SQLSTATE 42883.
    for bounds in ["NULL,3", "1,NULL"] {
        assert_eq!(
            select(
                &format!("SELECT count(*) FROM generate_series({bounds})"),
                &[]
            ),
            vec![vec![int(0)]],
            "generate_series({bounds})"
        );
    }
}

// -- subqueries -----------------------------------------------------------------

#[test]
fn correlated_exists_and_not_exists() {
    assert_eq!(
        select(
            "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.tid = t.id) ORDER BY id",
            &[]
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.tid = t.id)",
            &[]
        ),
        vec![vec![int(2)]]
    );
}

#[test]
fn scalar_and_array_subqueries() {
    let rows = select(
        "SELECT id, (SELECT count(*) FROM u WHERE u.tid = t.id), \
         ARRAY(SELECT u.tag FROM u WHERE u.tid = t.id ORDER BY u.tag) FROM t ORDER BY id",
        &[],
    );
    let arr = |items: Vec<Value>| Value::Array(ArrayValue::new(ArrayElem::Text, items));
    assert_eq!(
        rows,
        vec![
            vec![int(1), int(2), arr(vec![text("blue"), text("red")])],
            vec![int(2), int(0), arr(vec![])],
            vec![int(3), int(1), arr(vec![text("green")])],
        ]
    );
}

// -- CTEs -----------------------------------------------------------------------

#[test]
fn with_clause_feeds_the_main_select() {
    let rows = select(
        "WITH big AS (SELECT id, a FROM t WHERE a > 1 ORDER BY id LIMIT 1) \
         SELECT t.id, t.s FROM t JOIN big ON big.id = t.id",
        &[],
    );
    assert_eq!(rows, vec![vec![int(2), text("y")]]);
}

// -- Postgrex's type bootstrap, verbatim ----------------------------------------

fn pg_catalog() -> MapCatalog {
    use ColumnType::*;
    let pg_type = table(
        &[
            ("oid", Int),
            ("typname", Text),
            ("typsend", Text),
            ("typreceive", Text),
            ("typoutput", Text),
            ("typinput", Text),
            ("typelem", Int),
            ("typrelid", Int),
            ("typbasetype", Int),
        ],
        vec![
            vec![
                int(23),
                text("int4"),
                text("int4send"),
                text("int4recv"),
                text("int4out"),
                text("int4in"),
                int(0),
                int(0),
                int(0),
            ],
            vec![
                int(1007),
                text("_int4"),
                text("array_send"),
                text("array_recv"),
                text("array_out"),
                text("array_in"),
                int(23),
                int(0),
                int(0),
            ],
            // A composite (row) type: typrelid != 0, filtered out by the query.
            vec![
                int(16500),
                text("t"),
                text("record_send"),
                text("record_recv"),
                text("record_out"),
                text("record_in"),
                int(0),
                int(16501),
                int(0),
            ],
            // An array OF that composite: excluded by the NOT EXISTS.
            vec![
                int(16502),
                text("_t"),
                text("array_send"),
                text("array_recv"),
                text("array_out"),
                text("array_in"),
                int(16500),
                int(0),
                int(0),
            ],
        ],
    );
    let pg_attribute = table(
        &[
            ("attrelid", Int),
            ("attnum", Int),
            ("atttypid", Int),
            ("attisdropped", Bool),
        ],
        vec![vec![int(16501), int(1), int(23), Value::Bool(false)]],
    );
    let pg_range = table(
        &[
            ("rngtypid", Int),
            ("rngmultitypid", Int),
            ("rngsubtype", Int),
        ],
        vec![],
    );
    MapCatalog::new()
        .with_table("pg_catalog", "pg_type", pg_type)
        .with_table("pg_catalog", "pg_attribute", pg_attribute)
        .with_table("pg_catalog", "pg_range", pg_range)
}

const POSTGREX_BOOTSTRAP: &str = "SELECT t.oid, t.typname, t.typsend, t.typreceive, t.typoutput, t.typinput,
       coalesce(d.typelem, t.typelem), coalesce(r.rngsubtype, 0), ARRAY (
  SELECT a.atttypid
  FROM pg_attribute AS a
  WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
  ORDER BY a.attnum
)

FROM pg_type AS t
LEFT JOIN pg_type AS d ON t.typbasetype = d.oid
LEFT JOIN pg_range AS r ON r.rngtypid = t.oid OR r.rngmultitypid = t.oid OR (t.typbasetype <> 0 AND r.rngtypid = t.typbasetype)
WHERE (t.typrelid = 0)
AND (t.typelem = 0 OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type s WHERE s.typrelid != 0 AND s.oid = t.typelem))";

#[test]
fn postgrex_type_bootstrap_runs_verbatim() {
    let rows = select_in(&pg_catalog(), "pg_catalog", POSTGREX_BOOTSTRAP, &[]);
    let oids: Vec<Value> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        oids,
        vec![int(23), int(1007)],
        "composite and array-of-composite are excluded"
    );
    let int4 = &rows[0];
    assert_eq!(
        int4[6],
        int(0),
        "coalesce(d.typelem, t.typelem) with no base type"
    );
    assert_eq!(int4[7], int(0), "coalesce(r.rngsubtype, 0) with no range");
    assert_eq!(
        int4[8],
        Value::Array(ArrayValue::new(ArrayElem::Int, vec![]))
    );
}

#[test]
fn postgrex_bootstrap_for_new_oids_runs() {
    let sql = "SELECT t.oid, t.typname, t.typsend, t.typreceive, t.typoutput, t.typinput,
       coalesce(d.typelem, t.typelem), coalesce(r.rngsubtype, 0), ARRAY (
  SELECT a.atttypid
  FROM pg_attribute AS a
  WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
  ORDER BY a.attnum
)

FROM pg_type AS t
LEFT JOIN pg_type AS d ON t.typbasetype = d.oid
LEFT JOIN pg_range AS r ON r.rngtypid = t.oid OR r.rngmultitypid = t.oid OR (t.typbasetype <> 0 AND r.rngtypid = t.typbasetype)
WHERE t.oid IN (16500)";
    let rows = select_in(&pg_catalog(), "pg_catalog", sql, &[]);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][8],
        Value::Array(ArrayValue::new(ArrayElem::Int, vec![int(23)])),
        "attribute types of the composite"
    );
}

// -- failing loud ---------------------------------------------------------------

fn select_err(sql: &str, params: &[Value]) -> ferrosa_sql::ExecError {
    let Statement::Select(stmt) =
        parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
    else {
        panic!("not a select: {sql}")
    };
    execute(&stmt, &catalog(), "public", params).expect_err(sql)
}

fn sqlstate(err: &ferrosa_sql::ExecError) -> &'static str {
    match err {
        ferrosa_sql::ExecError::Eval { sqlstate, .. } => sqlstate,
        ferrosa_sql::ExecError::Unsupported(_) => "0A000",
        other => panic!("expected an evaluation error, got {other:?}"),
    }
}

#[test]
fn a_cast_to_a_type_the_engine_does_not_implement_is_refused_by_name() {
    let err = select_err("SELECT a::nowhere FROM t", &[]);
    assert_eq!(sqlstate(&err), "0A000");
    assert!(err.to_string().contains("nowhere"), "{err}");
}

#[test]
fn an_expression_error_reaches_the_caller_with_its_sqlstate_even_through_a_sort() {
    // 10 / (a - 1) divides by zero on id 1. The error is raised under the sort,
    // which must surface it as 22012, not as a spill failure or a short result.
    let err = select_err("SELECT 10 / (a - 1) FROM t ORDER BY 1", &[]);
    assert_eq!(sqlstate(&err), "22012", "{err}");
    let err = select_err("SELECT id FROM t WHERE 10 / (a - 1) > 0", &[]);
    assert_eq!(sqlstate(&err), "22012", "{err}");
}

#[test]
fn a_scalar_subquery_returning_two_rows_is_an_error() {
    let err = select_err("SELECT (SELECT tag FROM u WHERE u.tid = t.id) FROM t", &[]);
    assert_eq!(sqlstate(&err), "21000", "{err}");
}

#[test]
fn a_missing_parameter_is_refused_before_any_row() {
    let err = select_err("SELECT a + $2 FROM t", &[int(1)]);
    assert!(
        matches!(err, ferrosa_sql::ExecError::MissingParameter(2)),
        "{err:?}"
    );
}

#[test]
fn int4_overflow_is_an_error_not_a_wrapped_value() {
    let err = select_err("SELECT a * 2147483647 * 2 FROM t", &[]);
    assert_eq!(sqlstate(&err), "22003", "{err}");
}

#[test]
fn group_by_with_expressions_over_aggregates() {
    let rows = select(
        "SELECT s, count(*) * 10, max(a) + min(b) FROM t GROUP BY s HAVING count(*) > 0 ORDER BY s",
        &[],
    );
    assert_eq!(
        rows,
        vec![
            vec![text("x"), int(20), int(10)],
            vec![text("y"), int(10), int(7)]
        ]
    );
}

#[test]
fn describe_and_param_inference_follow_the_expression_types() {
    let Statement::Select(stmt) =
        parse_statement("SELECT a + 1 AS x, s || '!' FROM t WHERE s = ANY($1) AND a > $2").unwrap()
    else {
        panic!()
    };
    let cols = ferrosa_sql::describe(&stmt, &catalog(), "public").unwrap();
    assert_eq!(cols[0].name, "x");
    assert_eq!(cols[0].ty, ColumnType::Int);
    assert_eq!(cols[1].ty, ColumnType::Text);
    let params = ferrosa_sql::infer_param_types(&stmt, &catalog(), "public").unwrap();
    assert_eq!(
        params,
        vec![ColumnType::Array(ArrayElem::Text), ColumnType::Int]
    );
}

// -- LIMIT / OFFSET parameters (Limit.lean) ------------------------------------

#[test]
fn limit_and_offset_take_bound_parameters() {
    assert_eq!(
        select(
            "SELECT id FROM t ORDER BY id LIMIT $1 OFFSET $2",
            &[int(1), int(1)]
        ),
        vec![vec![int(2)]]
    );
    // LIMIT NULL is LIMIT ALL; OFFSET NULL is no offset.
    assert_eq!(
        select(
            "SELECT id FROM t ORDER BY id LIMIT $1 OFFSET $2",
            &[Value::Null, Value::Null]
        )
        .len(),
        3
    );
}

#[test]
fn a_negative_limit_or_offset_parameter_is_an_error() {
    let err = select_err("SELECT id FROM t LIMIT $1", &[int(-1)]);
    assert_eq!(sqlstate(&err), "2201W", "{err}");
    let err = select_err("SELECT id FROM t OFFSET $1", &[int(-1)]);
    assert_eq!(sqlstate(&err), "2201X", "{err}");
}

#[test]
fn limit_parameter_types_are_inferred_as_bigint() {
    let Statement::Select(stmt) =
        parse_statement("SELECT id FROM t WHERE a > $1 LIMIT $2").unwrap()
    else {
        panic!()
    };
    let params = ferrosa_sql::infer_param_types(&stmt, &catalog(), "public").unwrap();
    assert_eq!(params, vec![ColumnType::Int, ColumnType::BigInt]);
}

// -- IN / = ANY over a subquery (PostgreSQL defines IN (subquery) as = ANY) ------

#[test]
fn in_a_subquery_matches_any_row_it_returns() {
    assert_eq!(
        select(
            "SELECT id FROM t WHERE id IN (SELECT tid FROM u) ORDER BY id",
            &[]
        ),
        vec![vec![int(1)], vec![int(3)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE id = ANY (SELECT tid FROM u WHERE tag = 'green')",
            &[]
        ),
        vec![vec![int(3)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE id NOT IN (SELECT tid FROM u) ORDER BY id",
            &[]
        ),
        vec![vec![int(2)]]
    );
}

#[test]
fn not_in_a_subquery_that_returns_a_null_is_never_true() {
    // n is NULL on id 1: NOT IN over a set holding NULL keeps nothing
    // (Expr.lean not_in_with_null_never_true).
    assert_eq!(
        select("SELECT id FROM t WHERE a NOT IN (SELECT n FROM t)", &[]),
        Vec::<Vec<Value>>::new()
    );
}

#[test]
fn in_a_limited_subquery_as_oban_prunes() {
    assert_eq!(
        select(
            "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE a > 1 ORDER BY id LIMIT 1)",
            &[]
        ),
        vec![vec![int(2)]]
    );
}

// -- functions Oban's defaults, plugins and triggers call -----------------------

#[test]
fn timezone_utc_flips_between_timestamp_and_timestamptz() {
    let rows = select(
        "SELECT timezone('UTC', now()) IS NOT NULL FROM t WHERE id = 1",
        &[],
    );
    assert_eq!(rows, vec![vec![Value::Bool(true)]]);
    let Statement::Select(stmt) = parse_statement("SELECT timezone('UTC', now()) FROM t").unwrap()
    else {
        panic!()
    };
    let cols = ferrosa_sql::describe(&stmt, &catalog(), "public").unwrap();
    assert_eq!(
        cols[0].ty,
        ColumnType::Timestamp,
        "timezone(zone, timestamptz) is a timestamp"
    );
    let err = select_err("SELECT timezone('America/New_York', now()) FROM t", &[]);
    assert_eq!(sqlstate(&err), "0A000", "{err}");
}

#[test]
fn array_append_adds_one_element_and_starts_a_null_array() {
    let tags = Value::Array(ArrayValue::new(ArrayElem::Text, vec![text("a")]));
    assert_eq!(
        select("SELECT array_append($1, s) FROM t WHERE id = 2", &[tags]),
        vec![vec![Value::Array(ArrayValue::new(
            ArrayElem::Text,
            vec![text("a"), text("y")]
        ))]]
    );
    assert_eq!(
        select(
            "SELECT array_append(CAST(NULL AS text[]), s) FROM t WHERE id = 2",
            &[]
        ),
        vec![vec![Value::Array(ArrayValue::new(
            ArrayElem::Text,
            vec![text("y")]
        ))]]
    );
}

#[test]
fn json_build_object_builds_an_object_from_pairs() {
    let rows = select(
        "SELECT json_build_object('queue', s, 'n', a, 'none', n)::text FROM t WHERE id = 1",
        &[],
    );
    assert_eq!(
        rows,
        vec![vec![text(r#"{"n": 1, "none": null, "queue": "x"}"#)]]
    );
    let err = select_err("SELECT json_build_object('odd') FROM t", &[]);
    assert_eq!(sqlstate(&err), "42883", "{err}");
}

// -- an uncorrelated subquery runs once per statement --------------------------

struct CountingTable {
    inner: InMemoryTable,
    scans: std::sync::atomic::AtomicUsize,
}

impl ferrosa_sql::TableProvider for CountingTable {
    fn schema(&self) -> &RelSchema {
        self.inner.schema()
    }
    fn scan(&self) -> Box<dyn Iterator<Item = Row> + Send> {
        self.scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.scan()
    }
}

#[test]
fn an_uncorrelated_subquery_is_scanned_once_however_many_outer_rows() {
    use ferrosa_sql::TableProvider;
    let u = Arc::new(CountingTable {
        inner: InMemoryTable::new(
            RelSchema::new(vec![Column::new("tid", ColumnType::Int)]),
            vec![Row(vec![int(1)]), Row(vec![int(3)])],
        ),
        scans: std::sync::atomic::AtomicUsize::new(0),
    });
    let t = catalog().resolve("public", "t").unwrap();
    let cat = MapCatalog::new()
        .with_table("public", "t", t)
        .with_table("public", "u", u.clone());
    let rows = select_in(
        &cat,
        "public",
        "SELECT id, id IN (SELECT tid FROM u), EXISTS (SELECT 1 FROM u), \
         (SELECT max(tid) FROM u) FROM t ORDER BY id",
        &[],
    );
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[1],
        vec![int(2), Value::Bool(false), Value::Bool(true), int(3)]
    );
    // Three distinct uncorrelated subqueries, each scanned once — not once per row.
    assert_eq!(u.scans.load(std::sync::atomic::Ordering::SeqCst), 3);
    let _ = u.schema();
}

#[test]
fn a_correlated_subquery_still_sees_each_outer_row() {
    assert_eq!(
        select(
            "SELECT id, (SELECT count(*) FROM u WHERE u.tid = t.id) FROM t ORDER BY id",
            &[]
        ),
        vec![
            vec![int(1), int(2)],
            vec![int(2), int(0)],
            vec![int(3), int(1)]
        ]
    );
}

// -- SELECT without FROM: the general planner over one empty row ----------------

#[test]
fn a_select_without_from_evaluates_general_expressions() {
    let cat = catalog();
    assert_eq!(
        select_in(
            &cat,
            "public",
            "SELECT coalesce($1, 0) + 1, json_build_object('q', $2)::text",
            &[Value::Null, text("a")]
        ),
        vec![vec![int(1), text(r#"{"q": "a"}"#)]]
    );
    assert_eq!(
        select_in(
            &cat,
            "public",
            "SELECT EXISTS (SELECT 1 FROM t WHERE id = 3)",
            &[]
        ),
        vec![vec![Value::Bool(true)]]
    );
}

#[test]
fn a_plain_select_without_from_keeps_the_scalar_path() {
    assert!(matches!(
        parse_statement("SELECT 1").unwrap(),
        Statement::SelectExprs(_)
    ));
    assert!(matches!(
        parse_statement("SELECT version()").unwrap(),
        Statement::SelectExprs(_)
    ));
    assert!(matches!(
        parse_statement("SELECT coalesce(1, 2)").unwrap(),
        Statement::Select(_)
    ));
}

/// The statements the PL/pgSQL layer (W4) sends for each expression it
/// evaluates, verbatim, with NEW/OLD/TG_OP already bound as parameters.
#[test]
fn plpgsql_expression_statements_evaluate() {
    let cat = catalog();
    let one = |sql: &str, params: &[Value]| -> Value {
        let Statement::Select(stmt) =
            parse_statement(sql).unwrap_or_else(|e| panic!("parse {sql}: {e}"))
        else {
            panic!("{sql}: expected a general select");
        };
        let mut rows = execute(&stmt, &cat, "public", params)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .rows;
        assert_eq!(rows.len(), 1, "{sql}");
        rows.remove(0).0.remove(0)
    };
    let t = Value::Bool(true);
    assert_eq!(one("SELECT ($1 = 'INSERT')", &[text("INSERT")]), t);
    assert_eq!(
        one("SELECT $1 = 'available'", &[text("scheduled")]),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            "SELECT json_build_object('queue', $1, 'state', $2)::text",
            &[text("default"), text("available")]
        ),
        text(r#"{"queue": "default", "state": "available"}"#)
    );
    assert_eq!(
        one(
            "SELECT json_build_object('queue', $1, 'new_state', $2, 'old_state', $3)::text",
            &[text("q"), text("a"), Value::Null]
        ),
        text(r#"{"queue": "q", "new_state": "a", "old_state": null}"#)
    );
    // A job scheduled in the past is not "in the future".
    assert_eq!(
        one(
            "SELECT $1 IS NOT NULL AND $1 > now() AT TIME ZONE 'utc'",
            &[Value::Timestamp(0)]
        ),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            "SELECT $1 IS NOT NULL AND $1 > now() AT TIME ZONE 'utc'",
            &[Value::Null]
        ),
        Value::Bool(false)
    );
    assert_eq!(
        one(
            "SELECT (CASE WHEN $1 > 2147483647 THEN mod($1, 2147483647) ELSE $1 END)::int",
            &[int(2147483650)]
        ),
        int(3)
    );
    assert_eq!(
        one(
            "SELECT (CASE WHEN $1 > 2147483647 THEN mod($1, 2147483647) ELSE $1 END)::int",
            &[int(5)]
        ),
        int(5)
    );
    // These three stay on the scalar path the front end already serves.
    for sql in ["SELECT 'public.oban_insert'", "SELECT NULL"] {
        assert!(
            matches!(parse_statement(sql).unwrap(), Statement::SelectExprs(_)),
            "{sql}"
        );
    }
    let s = parse_statement("SELECT $1::text").unwrap();
    match s {
        Statement::Select(_) => assert_eq!(one("SELECT $1::text", &[int(7)]), text("7")),
        Statement::SelectExprs(_) => {}
        other => panic!("{other:?}"),
    }
}

// -- untyped literals take the other side's type; typed mismatches are errors ----

fn events() -> MapCatalog {
    use ColumnType::*;
    let e = table(
        &[("id", Int), ("at", Timestamp), ("u", Uuid)],
        vec![
            vec![int(1), Value::Timestamp(0), Value::Uuid(uuid::Uuid::nil())],
            // 2020-01-02 00:00:00 UTC
            vec![
                int(2),
                Value::Timestamp(1_577_923_200_000_000),
                Value::Uuid(uuid::Uuid::max()),
            ],
        ],
    );
    MapCatalog::new().with_table("public", "e", e)
}

#[test]
fn a_string_literal_compared_with_a_timestamp_is_read_as_a_timestamp() {
    let cat = events();
    assert_eq!(
        select_in(
            &cat,
            "public",
            "SELECT id FROM e WHERE at > '2020-01-01' AND id IN (1, 2)",
            &[]
        ),
        vec![vec![int(2)]]
    );
    assert_eq!(
        select_in(
            &cat,
            "public",
            "SELECT id FROM e WHERE at = '2020-01-02 00:00:00'",
            &[]
        ),
        vec![vec![int(2)]]
    );
    assert_eq!(
        select_in(
            &cat,
            "public",
            "SELECT id FROM e WHERE u = '00000000-0000-0000-0000-000000000000'",
            &[]
        ),
        vec![vec![int(1)]]
    );
}

#[test]
fn a_literal_that_cannot_be_the_other_type_is_an_error_not_unknown() {
    let Statement::Select(stmt) = parse_statement("SELECT id FROM e WHERE at > 'soon'").unwrap()
    else {
        panic!()
    };
    let err = execute(&stmt, &events(), "public", &[]).expect_err("bad timestamp literal");
    assert_eq!(sqlstate(&err), "22007", "{err}");
}

#[test]
fn comparing_two_typed_values_of_different_types_is_an_error_not_unknown() {
    let err = select_err("SELECT id FROM t WHERE s = a", &[]);
    assert_eq!(sqlstate(&err), "42883", "{err}");
}

#[test]
fn like_patterns_bind_after_concat_and_preserve_nulls() {
    assert_eq!(
        select(
            "SELECT tid FROM u WHERE tag LIKE $1 || '%' ORDER BY tid",
            &[text("bl")]
        ),
        vec![vec![int(1)]]
    );
    assert_eq!(
        select("SELECT id FROM t WHERE id IN (1,2,3) AND s BETWEEN 'x' AND 'z' AND s NOT LIKE '%y' ORDER BY id", &[]),
        vec![vec![int(1)],vec![int(3)]]
    );
    assert_eq!(
        select(
            r"SELECT 'é界' LIKE '_界', 'a_b' LIKE 'a\_b', 'a%b' LIKE 'a\%b', 'ab' LIKE '_', NULL NOT LIKE '%', 'ab' LIKE NULL FROM t LIMIT 1",
            &[]
        ),
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Null,
            Value::Null
        ]]
    );
}
#[test]
fn pg_scalar_math() {
    assert_eq!(select(
        "SELECT ceil('9007199254740993.2'::numeric)::text, floor('-1.1'::numeric)::text, power(NULL,3)",
        &[],
    ), vec![vec![text("9007199254740994"), text("-2"), Value::Null]]);
    assert_eq!(
        select(
            "SELECT ceil(1.2)::text, floor(-1.2)::text, power(2,10)::text, sqrt(16.0)::text, ceiling(-1.2)::text, sqrt(NULL)",
            &[],
        ),
        vec![vec![text("2"), text("-2"), text("1024"), text("4"), text("-1"), Value::Null]]);
    assert_eq!(sqlstate(&select_err("SELECT sqrt(-1)", &[])), "2201F");
    assert_eq!(sqlstate(&select_err("SELECT power(-2,0.5)", &[])), "2201F");
}

#[test]
fn pg_scalar_round() {
    assert_eq!(
        select(
            "SELECT round(1, -2147483647)::text, round('-2.5'::numeric)::text, round(1,NULL)",
            &[],
        ),
        vec![vec![text("0"), text("-3"), Value::Null]]
    );
    assert_eq!(
        select(
            "SELECT round(2.675, 2)::text, round(-2.675, 2)::text, round(155, -1)::text, round(NULL, 4), round(2.5::float8)",
            &[],
        ),
        vec![vec![text("2.68"), text("-2.68"), text("160"), Value::Null, Value::float(2.0)]]);
}

#[test]
fn pg_scalar_division() {
    assert_eq!(
        select(
            "SELECT (10::numeric / 4)::text, (2::numeric / 3)::text, (-1::numeric / 8)::text",
            &[]
        ),
        vec![vec![
            text("2.5"),
            text("0.66666666666666666667"),
            text("-0.125")
        ]]
    );
    assert_eq!(sqlstate(&select_err("SELECT 2::numeric / 0", &[])), "22012");
}

#[test]
fn pg_scalar_json() {
    assert_eq!(
        select(
            "SELECT jsonb_build_object('a', 1, 'b', ARRAY[1, 2])::text, to_jsonb('x'::text)::text, to_jsonb(ARRAY[1,NULL])::text, to_jsonb(NULL::int)",
            &[],
        ),
        vec![vec![text(r#"{"a": 1, "b": [1, 2]}"#), text(r#""x""#), text("[1, null]"), Value::Null]]);
    assert_eq!(
        sqlstate(&select_err("SELECT jsonb_build_object('a')", &[])),
        "22023"
    );
}

#[test]
fn pg_scalar_split_part_version() {
    assert_eq!(
        select(
            "SELECT split_part(version(), ' ', 1), split_part('a--b--c','--',-2), split_part('ab','',1), split_part('x','y',2), split_part(NULL, ' ', 1)",
            &[],
        ),
        vec![vec![text("PostgreSQL"), text("b"), text("ab"), text(""), Value::Null]]);
    assert_eq!(
        sqlstate(&select_err("SELECT split_part('x',' ',0)", &[])),
        "22023"
    );
}

#[test]
fn by_is_nonreserved_in_ddl_and_group_and_order_clauses() {
    parse_statement("CREATE TABLE qualifiers (id integer PRIMARY KEY, by bytea)").unwrap();
    parse_statement("SELECT by FROM qualifiers GROUP BY by ORDER BY by").unwrap();
    assert!(parse_statement("SELECT by FROM qualifiers ORDER id").is_err());
}

#[test]
fn null_placement_is_independent_of_direction() {
    assert_eq!(
        select("SELECT n FROM t ORDER BY n ASC NULLS FIRST", &[]),
        vec![vec![Value::Null], vec![int(3)], vec![int(7)]]
    );
    assert_eq!(
        select("SELECT n FROM t ORDER BY n DESC NULLS LAST", &[]),
        vec![vec![int(7)], vec![int(3)], vec![Value::Null]]
    );
    assert!(parse_statement("SELECT n FROM t ORDER BY n NULLS MIDDLE").is_err());
}

#[test]
fn scalar_subselect_keeps_inner_name() {
    let Statement::Select(stmt) =
        parse_statement("SELECT (SELECT max(a) FROM t), (SELECT 1 AS xyz) FROM t").unwrap()
    else {
        panic!()
    };
    let result = execute(&stmt, &catalog(), "public", &[]).unwrap();
    assert_eq!(
        result
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["max", "xyz"]
    );
}

#[test]
fn sql_string_forms() {
    assert_eq!(select("SELECT substring('héllo' from 2 for 2), replace('aXa','a','z'), trim(' x '), concat('a', 1, NULL), position('l' in 'héllo')",&[]),vec![vec![text("él"),text("zXz"),text("x"),text("a1"),int(3)]]);
}

#[test]
fn date_difference() {
    assert_eq!(
        select("SELECT date '2024-03-01' - date '2024-02-01'", &[]),
        vec![vec![int(29)]]
    );
}

#[test]
fn derived_grouping() {
    assert_eq!(
        select(
            "SELECT max(total) FROM (SELECT s, sum(a) AS total FROM t GROUP BY s) d",
            &[]
        ),
        vec![vec![int(10)]]
    );
}

#[test]
fn filtered_count() {
    assert_eq!(
        select("SELECT count(*) FILTER (WHERE a>1) FROM t", &[]),
        vec![vec![int(2)]]
    );
}

#[test]
fn scalar_array_ops() {
    assert_eq!(select("SELECT x[2], array_length(x,1), cardinality(x), (x || 7)[3] FROM (SELECT ARRAY[2,5] AS x) a",&[]),vec![vec![int(5),int(2),int(2),int(7)]]);
}

#[test]
fn projected_unnest() {
    assert_eq!(
        select("SELECT unnest(ARRAY[5,3]) AS x ORDER BY x", &[]),
        vec![vec![int(3)], vec![int(5)]]
    );
}

#[test]
fn scalar_cast_forms() {
    let sql="SELECT 1::text, '42'::integer, 3.7::integer, '2024-02-29'::date + 1, CAST(12.5 AS numeric(4, 1)), 'true'::boolean, 1e3::bigint";
    let result = select(sql, &[]);
    assert_eq!(result[0][2], int(4));
    assert_eq!(result[0][6], int(1000));
}

#[test]
fn spillable_windows_use_partition_and_peer_boundaries() {
    assert_eq!(select("SELECT id, row_number() OVER (PARTITION BY s ORDER BY id DESC), rank() OVER (ORDER BY s), lag(id) OVER (ORDER BY id), sum(a) OVER (ORDER BY s) FROM t ORDER BY id",&[]),vec![
    vec![int(1),int(2),int(1),Value::Null,int(10)],
    vec![int(2),int(1),int(3),int(1),int(12)],
    vec![int(3),int(1),int(1),int(2),int(10)]]);
}

#[test]
fn full_and_right_outer_preserve_unmatched_and_duplicate_rows() {
    for (kind, expected) in [
        (
            "FULL OUTER",
            vec![
                vec![int(2), Value::Null],
                vec![int(3), Value::Null],
                vec![int(1), int(1)],
                vec![int(1), int(1)],
                vec![Value::Null, int(3)],
            ],
        ),
        (
            "RIGHT",
            vec![
                vec![int(1), int(1)],
                vec![int(1), int(1)],
                vec![Value::Null, int(3)],
            ],
        ),
    ] {
        assert_eq!(select(&format!("SELECT t.id,u.tid FROM t {kind} JOIN u ON t.id=u.tid AND t.id=1 ORDER BY u.tid NULLS FIRST,t.id"),&[]),expected);
    }
}

#[test]
fn set_operations_honor_duplicates_and_left_column_names() {
    assert_eq!(
        select("SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 2", &[]),
        vec![vec![int(1)], vec![int(1)], vec![int(2)]]
    );
    assert_eq!(
        select(
            "(SELECT s FROM t UNION SELECT 'z') EXCEPT SELECT 'x' ORDER BY 1",
            &[]
        ),
        vec![vec![text("y")], vec![text("z")]]
    );
}

#[test]
fn text_and_boolean_aggregates_ignore_nulls() {
    let sql = "SELECT string_agg(s, ',' ORDER BY s DESC), bool_and(a>0), bool_or(n<5) FROM t";
    assert_eq!(
        select(sql, &[]),
        vec![vec![text("y,x,x"), Value::Bool(true), Value::Bool(true)]]
    );
    assert_eq!(
        select(&format!("{sql} WHERE id<1"), &[]),
        vec![vec![Value::Null; 3]]
    );
}

#[test]
fn recursive_linear_cte_evaluates_each_step_once() {
    assert_eq!(select("WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x * 2 FROM n WHERE x < 7) SELECT sum(x) FROM n",&[]),vec![vec![int(15)]]);
    assert_eq!(select("WITH RECURSIVE n(x) AS (SELECT 10 UNION ALL SELECT x - 1 FROM n WHERE x > 7) SELECT x FROM n LIMIT 2",&[]),vec![vec![int(10)],vec![int(9)]]);
}

#[test]
fn surface_numeric_literals_and_comments() {
    assert_eq!(
        select(
            "SELECT +5, +.2E2, -.25, .75, 1+2 FROM t WHERE id=1 -- hello",
            &[]
        ),
        vec![vec![
            int(5),
            Value::float(20.),
            Value::float(-0.25),
            Value::float(0.75),
            int(3)
        ]]
    );
    assert_eq!(
        select("SELECT '--' FROM t -- ignored\n WHERE id=2", &[]),
        vec![vec![text("--")]]
    );
}

#[test]
fn surface_projection_and_case() {
    assert_eq!(
        select("SELECT ALL T.* FROM T", &[]),
        select("SELECT * FROM t", &[])
    );
    assert_eq!(
        select("SELECT ALL A FROM T WHERE ID=1", &[]),
        vec![vec![int(1)]]
    );
    assert_eq!(
        select("SELECT Z.X FROM T AS Z (X,Y) WHERE Z.Y=2", &[]),
        vec![vec![int(2)]]
    );
    assert!(parse_statement("SELECT wrong.* FROM t").is_err());
    let Statement::Select(q) = parse_statement("SELECT \"A\" FROM \"MiX\"").unwrap() else {
        panic!()
    };
    assert_eq!(q.from.table, "MiX");
}

#[test]
fn surface_quantified_comparisons() {
    assert_eq!(
        select(
            "SELECT id FROM t WHERE a < ALL (SELECT b FROM t WHERE id > 1) ORDER BY id",
            &[]
        ),
        vec![vec![int(1)], vec![int(2)]]
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE a = ALL (SELECT n FROM t WHERE id = 1)",
            &[]
        ),
        Vec::<Vec<Value>>::new()
    );
    assert_eq!(
        select(
            "SELECT id FROM t WHERE a = ALL (SELECT n FROM t WHERE id = 0)",
            &[]
        )
        .len(),
        3
    );
}

#[test]
fn surface_between_and_escape() {
    assert_eq!(
        select(
            "SELECT id FROM t WHERE id BETWEEN SYMMETRIC 3 AND 2 ORDER BY id",
            &[]
        ),
        vec![vec![int(2)], vec![int(3)]]
    );
    assert!(select("SELECT id FROM t WHERE id BETWEEN ASYMMETRIC 3 AND 2", &[]).is_empty());
    assert_eq!(
        select(
            "SELECT id FROM t WHERE 'a_b' LIKE 'a!_b' ESCAPE '!' AND id=1",
            &[]
        ),
        vec![vec![int(1)]]
    );
    assert!(select("SELECT id FROM t WHERE 'axb' LIKE 'a!_b' ESCAPE '!'", &[]).is_empty());
}

#[test]
fn surface_string_functions() {
    assert_eq!(select("SELECT TRIM(BOTH 'ab' FROM 'abXba'), TRIM(LEADING FROM ' a '), TRIM(TRAILING 'z' FROM 'zzXz'), OCTET_LENGTH('é') FROM t WHERE id=1",&[]), vec![vec![text("X"),text("a "),text("zzX"),int(2)]]);
}

#[test]
fn surface_temporal_casts() {
    assert_eq!(select("SELECT CAST(CAST('01:02:03' AS TIME) AS VARCHAR), CAST(CAST('2016-03-26' AS DATE) AS VARCHAR) FROM t WHERE id=1",&[]),vec![vec![text("01:02:03"),text("2016-03-26")]]);
}

#[test]
fn surface_using_qualified_columns_preserve_outer_nulls() {
    let sql = "SELECT a.id,b.id FROM t AS a LEFT JOIN t AS b USING (id) AS keys WHERE a.id=1";
    assert_eq!(select(sql, &[]), vec![vec![int(1), int(1)]]);
    let sql = "SELECT a.id, b.id FROM t AS a LEFT JOIN u AS b(id, name) USING (id) WHERE a.id=2";
    assert_eq!(select(sql, &[]), vec![vec![int(2), Value::Null]]);
}

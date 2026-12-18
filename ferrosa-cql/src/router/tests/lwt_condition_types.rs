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

//! `IF <column> <op> <value>` must compare by the COLUMN's CQL type (t_d6aefdaa).
//!
//! The evaluator converted the condition's value without knowing the column
//! type, so a value whose CQL literal or bind form is not already its stored
//! form (`timestamp`, `timeuuid`, `decimal`, `blob`, collections, ...) never
//! compared equal: a correct compare-and-set was refused, and `IF c != <the
//! stored value>` applied.
//!
//! Every case runs on both paths that decide a condition: the standalone path
//! (`route`) and the Accord gate (replica read + coordinator verdict), with the
//! value written as a literal and as the raw bytes of a bind value. All cases
//! are checked before failing, so one run shows the full picture.

use super::*;

const KS: &str = "lwt_ty";

/// One column type: a stored value with a smaller and a greater one.
struct Case {
    cql_type: &'static str,
    less: &'static str,
    stored: &'static str,
    greater: &'static str,
}

const fn case(
    cql_type: &'static str,
    less: &'static str,
    stored: &'static str,
    greater: &'static str,
) -> Case {
    Case {
        cql_type,
        less,
        stored,
        greater,
    }
}

const ORDERED: &[Case] = &[
    case("int", "-5", "1", "7"),
    case("bigint", "-5", "1", "5000000000"),
    case("smallint", "-5", "1", "7"),
    case("tinyint", "-5", "1", "7"),
    case("varint", "-5", "1", "7"),
    case("decimal", "-12.5", "1.5", "12.25"),
    case("float", "-1.5", "0.1", "2"),
    case("double", "-1.5", "0.1", "2"),
    case("boolean", "false", "true", "true"),
    case("text", "'a'", "'b'", "'ba'"),
    case("ascii", "'a'", "'b'", "'ba'"),
    case("blob", "0x00ff", "0x01", "0xff"),
    case(
        "timestamp",
        "0",
        "1765000000000",
        "'2030-01-01 00:00:00+0000'",
    ),
    case("date", "'1969-12-31'", "'2026-12-15'", "'2027-01-01'"),
    case("time", "'01:00:00'", "'10:30:00.5'", "'23:00:00'"),
    // Text order would put 10.0.0.1 before 9.0.0.1.
    case("inet", "'9.0.0.1'", "'10.0.0.1'", "'10.0.0.2'"),
    case(
        "uuid",
        "00000000-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-000000000002",
        "00000000-0000-4000-8000-000000000003",
    ),
    // Byte order is the reverse of time order for the first two.
    case(
        "timeuuid",
        "ffffffff-0000-1000-8000-000000000001",
        "00000000-0001-1000-8000-000000000001",
        "00000000-0002-1000-8000-000000000001",
    ),
    case("list<int>", "[1, 1]", "[1, 2]", "[1, 2, 0]"),
    case("set<text>", "{'a'}", "{'a', 'b'}", "{'b'}"),
    case("map<text, int>", "{'a': 1}", "{'a': 1, 'b': 2}", "{'b': 1}"),
    case("frozen<list<int>>", "[1, 1]", "[1, 2]", "[1, 2, 0]"),
    case("frozen<set<bigint>>", "{-1}", "{1, 2}", "{2}"),
    case("tuple<int, text>", "(1, 'a')", "(1, 'b')", "(2, 'a')"),
    case(
        "frozen<addr>",
        "{street: 'a', zip: 1}",
        "{street: 'a', zip: 2}",
        "{street: 'b', zip: 1}",
    ),
    case("vector<float, 2>", "[1.0, 1.0]", "[1.0, 2.0]", "[2.0, 0.0]"),
];

/// `(operator and operand, whether the condition holds)`.
fn expectations(c: &Case) -> Vec<(String, bool)> {
    let (less, stored, greater) = (c.less, c.stored, c.greater);
    let mut all = vec![
        (format!("= {stored}"), true),
        (format!("!= {stored}"), false),
        (format!("= {less}"), false),
        (format!("!= {less}"), true),
        (format!("IN ({less}, {stored})"), true),
        (format!("IN ({less})"), false),
        (format!("> {less}"), true),
        (format!("< {less}"), false),
        (format!(">= {stored}"), true),
        (format!("<= {stored}"), true),
        (format!("> {stored}"), false),
        ("= null".into(), false),
        ("!= null".into(), true),
    ];
    if greater != stored {
        all.push((format!("< {greater}"), true));
        all.push((format!("> {greater}"), false));
        all.push((format!("<= {greater}"), true));
    }
    all
}

async fn exec(state: &SharedState, ctx: &RequestContext<'_>, cql: &str) -> RouteResult {
    let stmt = crate::parser::parse(cql).unwrap_or_else(|e| panic!("parse {cql}: {e}"));
    route(state, ctx, stmt)
        .await
        .unwrap_or_else(|e| panic!("run {cql}: {e}"))
}

async fn create_schema(state: &SharedState, ctx: &RequestContext<'_>) {
    for ddl in [
        format!(
            "CREATE KEYSPACE {KS} WITH REPLICATION = \
             {{'class': 'SimpleStrategy', 'replication_factor': '1'}}"
        ),
        format!("CREATE TYPE {KS}.addr (street text, zip int)"),
    ] {
        exec(state, ctx, &ddl).await;
    }
}

async fn create_table(state: &SharedState, ctx: &RequestContext<'_>, table: &str, ty: &str) {
    let ddl = format!("CREATE TABLE {KS}.{table} (k int PRIMARY KEY, v text, c {ty})");
    exec(state, ctx, &ddl).await;
}

/// Replace the condition's value (each item of an `IN` list) with the raw
/// CQL bytes a driver binds for it.
fn bind_raw(stmt: &mut Statement, ty: &CqlType) {
    let Statement::Update(u) = stmt else {
        panic!("an UPDATE");
    };
    let raw = |t: &Term| match t {
        Term::Null => Term::Null,
        t => Term::BlobLiteral(crate::types::encode_value(
            &bridge::term_to_cql_value(t, ty).expect("typed operand"),
        )),
    };
    let value = &mut u.if_conditions[0].value;
    *value = match &*value {
        Term::InList(items) => Term::InList(items.iter().map(raw).collect()),
        t => raw(t),
    };
}

/// Whether the standalone path applied `stmt` (it writes `v = mark`).
async fn applied_locally(
    state: &SharedState,
    ctx: &RequestContext<'_>,
    table: &str,
    stmt: Statement,
    mark: &str,
) -> Result<bool, CqlError> {
    route(state, ctx, stmt).await?;
    let select = format!("SELECT v FROM {KS}.{table} WHERE k = 1");
    let RouteResult::Result(bytes) = exec(state, ctx, &select).await else {
        panic!("expected a result set");
    };
    Ok(String::from_utf8_lossy(&bytes).contains(mark))
}

#[tokio::test]
async fn every_column_type_compares_by_its_cql_type_on_both_paths() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let no_ks: Option<String> = None;
    let ctx = test_ctx(&auth, &no_ks);
    create_schema(&state, &ctx).await;

    let mut wrong = Vec::new();
    let mut checked = 0usize;
    for (i, c) in ORDERED.iter().enumerate() {
        let table = format!("t{i}");
        create_table(&state, &ctx, &table, c.cql_type).await;
        let seed = format!(
            "INSERT INTO {KS}.{table} (k, v, c) VALUES (1, 'seed', {})",
            c.stored
        );
        exec(&state, &ctx, &seed).await;
        let ty = resolve_col_type(c.cql_type, KS, &state.schema).unwrap();

        for (n, (cond, want)) in expectations(c).into_iter().enumerate() {
            for bound in [false, true] {
                let mark = format!("mark-{n}-{bound}.");
                let cql = format!("UPDATE {KS}.{table} SET v = '{mark}' WHERE k = 1 IF c {cond}");
                let mut stmt = crate::parser::parse(&cql).unwrap();
                if bound {
                    bind_raw(&mut stmt, &ty);
                }
                let accord = accord_lwt_verdict_for(&state, &ctx, &stmt, 1 << 62);
                let local = applied_locally(&state, &ctx, &table, stmt, &mark).await;
                checked += 2;
                for (path, got) in [("accord", accord), ("local", local)] {
                    if !matches!(got, Ok(got) if got == want) {
                        let ty = c.cql_type;
                        wrong.push(format!(
                            "{path} {ty} = {} bound={bound}: IF c {cond} gave {got:?}, want {want}",
                            c.stored
                        ));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {checked} conditions were decided wrongly:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Equality is by value, not by representation.
#[tokio::test]
async fn equal_values_written_differently_compare_equal() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let no_ks: Option<String> = None;
    let ctx = test_ctx(&auth, &no_ks);
    create_schema(&state, &ctx).await;

    let mut wrong = Vec::new();
    for (i, (ty, stored, cond)) in [
        ("set<text>", "{'a', 'b'}", "{'b', 'a', 'b'}"),
        ("map<text, int>", "{'a': 1, 'b': 2}", "{'b': 2, 'a': 1}"),
        ("timestamp", "0", "'1970-01-01 00:00:00+0000'"),
        // scale 2, unscaled 150: 1.50
        ("decimal", "1.5", "0x000000020096"),
        ("duration", "1h30m", "90m"),
    ]
    .into_iter()
    .enumerate()
    {
        let table = format!("e{i}");
        create_table(&state, &ctx, &table, ty).await;
        let seed = format!("INSERT INTO {KS}.{table} (k, v, c) VALUES (1, 'seed', {stored})");
        exec(&state, &ctx, &seed).await;
        let cql = format!("UPDATE {KS}.{table} SET v = 'applied' WHERE k = 1 IF c = {cond}");
        let stmt = crate::parser::parse(&cql).unwrap();
        let accord = accord_lwt_verdict_for(&state, &ctx, &stmt, 1 << 62);
        let local = applied_locally(&state, &ctx, &table, stmt, "applied").await;
        if !matches!((&accord, &local), (Ok(true), Ok(true))) {
            wrong.push(format!(
                "{ty}: {stored} = {cond}: accord={accord:?} local={local:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A server-side function is evaluated for the column's type.
#[tokio::test]
async fn a_condition_can_compare_with_current_timestamp() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let no_ks: Option<String> = None;
    let ctx = test_ctx(&auth, &no_ks);
    create_schema(&state, &ctx).await;
    create_table(&state, &ctx, "lease", "timestamp").await;
    let seed = format!("INSERT INTO {KS}.lease (k, v, c) VALUES (1, 'seed', 1000)");
    exec(&state, &ctx, &seed).await;

    for (op, want) in [("<", true), (">", false)] {
        let cql =
            format!("UPDATE {KS}.lease SET v = 'applied' WHERE k = 1 IF c {op} currentTimestamp()");
        let stmt = crate::parser::parse(&cql).unwrap();
        let got = accord_lwt_verdict_for(&state, &ctx, &stmt, 1 << 62).unwrap();
        assert_eq!(got, want, "expired lease: IF c {op} currentTimestamp()");
    }
}

/// A condition that cannot be evaluated is an error, never `[applied]=false`.
#[tokio::test]
async fn a_condition_that_cannot_be_evaluated_is_refused_and_writes_nothing() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let no_ks: Option<String> = None;
    let ctx = test_ctx(&auth, &no_ks);
    create_schema(&state, &ctx).await;
    create_table(&state, &ctx, "bad", "int").await;
    create_table(&state, &ctx, "dur", "duration").await;
    for (table, stored) in [("bad", "1"), ("dur", "1h")] {
        let seed = format!("INSERT INTO {KS}.{table} (k, v, c) VALUES (1, 'seed', {stored})");
        exec(&state, &ctx, &seed).await;
    }

    let mut wrong = Vec::new();
    for (table, cond) in [
        ("bad", "c = 'text'"),
        ("bad", "c != 'text'"),
        ("bad", "c = 5000000000"),
        ("bad", "c IN (1, 'text')"),
        ("bad", "c = no_such_function()"),
        ("bad", "c > null"),
        ("bad", "nope = 1"),
        // A false condition first must not hide the bad one.
        ("bad", "c = 2 AND c = 'text'"),
        ("dur", "c > 1m"),
    ] {
        // k = 2 does not exist: the refusal must not depend on the row.
        for k in [1, 2] {
            let cql = format!("UPDATE {KS}.{table} SET v = 'applied' WHERE k = {k} IF {cond}");
            let stmt = crate::parser::parse(&cql).unwrap();
            let accord = accord_lwt_verdict_for(&state, &ctx, &stmt, 1 << 62);
            let local = applied_locally(&state, &ctx, table, stmt, "applied").await;
            if accord.is_ok() || local.is_ok() {
                wrong.push(format!(
                    "k={k} IF {cond}: accord={accord:?} local={local:?}, want errors"
                ));
            }
        }
        let select = format!("SELECT v FROM {KS}.{table} WHERE k = 1");
        let RouteResult::Result(bytes) = exec(&state, &ctx, &select).await else {
            panic!("expected a result set");
        };
        assert!(String::from_utf8_lossy(&bytes).contains("seed"), "{cond}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

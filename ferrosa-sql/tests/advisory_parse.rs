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

//! Session-level advisory lock calls (`specs/in-process/pg-mbx-cache-sql.md`, item 1).
//!
//! `SELECT pg_advisory_lock($1)` is how sqlx's migrator serializes migrations. The
//! engine cannot evaluate it (it needs the session), so the parser hands it to the
//! front end as its own statement, recognized only in exactly this shape.

use ferrosa_sql::{parse_statement, AdvisoryCall, AdvisoryKey, AdvisoryOp, Statement};

fn advisory(sql: &str) -> AdvisoryCall {
    match parse_statement(sql) {
        Ok(Statement::AdvisoryLock(call)) => call,
        other => panic!("expected an advisory lock call for {sql}, got {other:?}"),
    }
}

#[test]
fn each_advisory_function_parses_to_its_operation() {
    assert_eq!(advisory("SELECT pg_advisory_lock(42)").op, AdvisoryOp::Lock);
    assert_eq!(
        advisory("SELECT pg_try_advisory_lock(42)").op,
        AdvisoryOp::TryLock
    );
    assert_eq!(
        advisory("SELECT pg_advisory_unlock(42)").op,
        AdvisoryOp::Unlock
    );
    assert_eq!(
        advisory("select PG_ADVISORY_LOCK(42);").op,
        AdvisoryOp::Lock
    );
}

#[test]
fn the_key_is_a_bigint_literal_or_a_parameter() {
    assert_eq!(
        advisory("SELECT pg_advisory_lock(42)").key,
        AdvisoryKey::Literal(42)
    );
    assert_eq!(
        advisory("SELECT pg_advisory_lock(-7)").key,
        AdvisoryKey::Literal(-7)
    );
    assert_eq!(
        advisory("SELECT pg_advisory_lock(9223372036854775807)").key,
        AdvisoryKey::Literal(i64::MAX)
    );
    assert_eq!(
        advisory("SELECT pg_advisory_unlock($1)").key,
        AdvisoryKey::Param(1)
    );
}

#[test]
fn an_alias_names_the_result_column() {
    assert_eq!(
        advisory("SELECT pg_try_advisory_lock(1) AS got")
            .alias
            .as_deref(),
        Some("got")
    );
    assert_eq!(advisory("SELECT pg_try_advisory_lock(1)").alias, None);
}

#[test]
fn other_shapes_are_not_advisory_calls() {
    // Two-key and shared variants are not built: they must not be read as the
    // one-key exclusive form.
    for sql in [
        "SELECT pg_advisory_lock(1, 2)",
        "SELECT pg_advisory_lock_shared(1)",
        "SELECT pg_advisory_lock(1), 2",
        "SELECT pg_advisory_lock(1) FROM t",
        "SELECT pg_advisory_lock(99999999999999999999)",
    ] {
        assert!(
            !matches!(parse_statement(sql), Ok(Statement::AdvisoryLock(_))),
            "{sql} must not parse as a one-key advisory call"
        );
    }
}

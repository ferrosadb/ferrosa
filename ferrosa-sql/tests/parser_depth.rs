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

//! The SQL parser reads untrusted query text. Nesting depth is client-chosen,
//! so a recursive-descent parser without a depth limit lets one query overflow
//! the stack of the thread parsing it, which aborts the whole server. Each
//! shape must parse at a modest depth (so the deep case is not refused for
//! an unrelated reason) and come back as a parse error at a hostile depth, on
//! a thread no larger than a tokio worker's (2 MiB).

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

const DEPTH: usize = 100_000;
const MODEST: usize = 16;
const WORKER_STACK: usize = 2 * 1024 * 1024;

fn parse_on_worker_stack(sql: String) -> Result<(), ferrosa_sql::ParseError> {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(move || ferrosa_sql::parse_statement(&sql).map(drop))
        .expect("spawn parser thread")
        .join()
        .expect("the parser thread must not panic")
}

fn check(shape: fn(usize) -> String) {
    assert_eq!(
        parse_on_worker_stack(shape(MODEST)),
        Ok(()),
        "the shape must parse at depth {MODEST}: {}",
        shape(MODEST)
    );
    assert_eq!(
        parse_on_worker_stack(shape(ferrosa_sql::MAX_EXPR_DEPTH)),
        Ok(()),
        "the limit itself must parse"
    );
    assert_eq!(
        parse_on_worker_stack(shape(DEPTH)),
        Err(ferrosa_sql::ParseError::TooDeep),
        "depth {DEPTH} must be refused as too deep"
    );
}

#[test]
fn nested_parentheses_in_where() {
    check(|d| {
        format!(
            "SELECT a FROM t WHERE {}a = 1{}",
            "(".repeat(d),
            ")".repeat(d)
        )
    });
}

#[test]
fn chained_not() {
    check(|d| format!("SELECT a FROM t WHERE {}a = 1", "NOT ".repeat(d)));
}

#[test]
fn alternating_not_and_parentheses() {
    check(|d| {
        format!(
            "SELECT a FROM t WHERE {}a = 1{}",
            "NOT (".repeat(d / 2),
            ")".repeat(d / 2)
        )
    });
}

// A left-deep operator chain recurses nowhere in the parser, but it builds a tree
// as deep as the chain is long, and lowering, planning, evaluation and drop all
// walk that tree recursively. Its length is bounded by the same limit.

#[test]
fn long_and_chain() {
    check(|d| format!("SELECT a FROM t WHERE a = 1{}", " AND a = 1".repeat(d)));
}

#[test]
fn long_arithmetic_chain_in_a_select_item() {
    check(|d| format!("SELECT a{} FROM t", " + 1".repeat(d)));
}

#[test]
fn long_concatenation_chain() {
    check(|d| format!("SELECT s{} FROM t", " || 'x'".repeat(d)));
}

#[test]
fn array_subscripts_obey_the_expression_depth_limit() {
    let n = ferrosa_sql::MAX_EXPR_DEPTH;
    let parse = |count| parse_on_worker_stack(format!("SELECT arr{} FROM t", "[1]".repeat(count)));
    assert_eq!(parse(n), Ok(()));
    assert_eq!(parse(n + 1), Err(ferrosa_sql::ParseError::TooDeep));
}

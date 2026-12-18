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

//! `USING DEADLINE` and conditional batches on a standalone node.
//!
//! Contract: a conditional write applies only before its deadline; a missed
//! one answers `[applied]=false, [deadline_exceeded]=true` and writes nothing;
//! a statement without a deadline keeps its result columns.

use super::*;

const FLAG: &str = "[deadline_exceeded]";

/// `offset_ms` from now, in epoch milliseconds.
fn at(offset_ms: i64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64;
    now + offset_ms
}

fn flag(d: &Decoded) -> bool {
    assert_eq!(d.names[1], FLAG, "flag follows [applied]: {:?}", d.names);
    d.cells[1].as_deref() == Some(&[1u8][..])
}

async fn run_ok(state: &SharedState, cql: &str) -> Decoded {
    decode(
        &run(state, cql)
            .await
            .unwrap_or_else(|e| panic!("{cql}: {e:?}")),
    )
}

async fn run_err(state: &SharedState, cql: &str) -> String {
    match run(state, cql).await {
        Ok(_) => panic!("{cql}: must be refused"),
        Err(e) => format!("{e}"),
    }
}

/// Every conditional form, each of which would apply on the seeded row.
fn conditional_forms(deadline: i64) -> Vec<String> {
    vec![
        format!("INSERT INTO lwt_ks.t (k, v, n) VALUES (7, 'new', 1) IF NOT EXISTS USING DEADLINE {deadline}"),
        format!("UPDATE lwt_ks.t USING DEADLINE {deadline} SET v = 'new' WHERE k = 1 IF v = 'orig'"),
        format!("UPDATE lwt_ks.t USING DEADLINE {deadline} SET v = 'new' WHERE k = 1 IF EXISTS"),
        format!("DELETE FROM lwt_ks.t USING DEADLINE {deadline} WHERE k = 1 IF v = 'orig'"),
        format!(
            "BEGIN BATCH USING DEADLINE {deadline} \
             UPDATE lwt_ks.t SET v = 'new' WHERE k = 1 IF v = 'orig'; APPLY BATCH"
        ),
    ]
}

#[tokio::test]
async fn a_timely_conditional_write_applies_and_reports_the_flag_as_false() {
    for cql in conditional_forms(at(60_000)) {
        let (state, _d) = setup().await;
        let d = run_ok(&state, &cql).await;
        assert!(applied(&d), "{cql}");
        assert!(!flag(&d), "{cql}");
        assert_eq!(d.names.len(), 2, "{cql}: {:?}", d.names);
    }
}

#[tokio::test]
async fn a_missed_deadline_writes_nothing_and_reports_it() {
    for cql in conditional_forms(at(-1)) {
        let (state, _d) = setup().await;
        let d = run_ok(&state, &cql).await;
        assert!(!applied(&d), "{cql}");
        assert!(flag(&d), "{cql}");
        assert_eq!(current_v(&state).await.as_deref(), Some("orig"), "{cql}");
        let k7 = run_ok(&state, "SELECT v FROM lwt_ks.t WHERE k = 7").await;
        assert_eq!(k7.rows, 0, "{cql}");
    }
}

/// The uncertainty counts: a deadline nearer than the bound is already missed.
#[tokio::test]
async fn a_deadline_within_the_clock_uncertainty_is_missed() {
    let (state, _d) = setup().await;
    let uncertainty = ferrosa_cluster::accord::DeadlineClock::configured()
        .uncertainty()
        .as_millis() as i64;
    let cql = format!(
        "UPDATE lwt_ks.t USING DEADLINE {} SET v = 'new' WHERE k = 1 IF v = 'orig'",
        at(uncertainty - 50)
    );
    let d = run_ok(&state, &cql).await;
    assert!(!applied(&d) && flag(&d));
    assert_eq!(current_v(&state).await.as_deref(), Some("orig"));
}

/// The clock is read under the partition lock, at the write: a statement that
/// arrived in time and waited past its deadline must not apply.
#[tokio::test]
async fn a_write_that_waits_past_its_deadline_does_not_apply() {
    for make in [
        |d: i64| {
            format!("UPDATE lwt_ks.t USING DEADLINE {d} SET v = 'new' WHERE k = 1 IF v = 'orig'")
        },
        |d: i64| format!("DELETE FROM lwt_ks.t USING DEADLINE {d} WHERE k = 1 IF EXISTS"),
        |d: i64| {
            format!(
                "BEGIN BATCH USING DEADLINE {d} \
                 UPDATE lwt_ks.t SET v = 'new' WHERE k = 1 IF v = 'orig'; APPLY BATCH"
            )
        },
    ] {
        let (state, _d) = setup().await;
        let table = TableId::new("lwt_ks", "t");
        let key = crate::bridge::build_decorated_key(
            &[crate::types::CqlValue::Int(1)],
            &[crate::types::CqlType::Int],
        )
        .expect("key");
        let held = crate::local_lwt::lock_partition(&table, &key).await;
        let deadline = at(900);
        let cql = make(deadline);
        let task = {
            let state = state.clone();
            let cql = cql.clone();
            tokio::spawn(async move { run(&state, &cql).await.expect("route") })
        };
        while at(0) < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        drop(held);
        let d = decode(&task.await.expect("join"));
        assert!(!applied(&d) && flag(&d), "{cql}");
        assert_eq!(current_v(&state).await.as_deref(), Some("orig"), "{cql}");
    }
}

#[tokio::test]
async fn a_failed_condition_before_the_deadline_returns_current_values_and_false_flag() {
    let (state, _d) = setup().await;
    let cql = format!(
        "UPDATE lwt_ks.t USING DEADLINE {} SET v = 'new' WHERE k = 1 IF v = 'WRONG'",
        at(60_000)
    );
    let d = run_ok(&state, &cql).await;
    assert!(!applied(&d));
    assert!(!flag(&d));
    assert_eq!(cell_text(&d, "v").as_deref(), Some("orig"));
}

#[tokio::test]
async fn statements_without_a_deadline_keep_their_columns() {
    let (state, _d) = setup().await;
    let ok = run_ok(
        &state,
        "UPDATE lwt_ks.t SET v = 'b' WHERE k = 1 IF v = 'orig'",
    )
    .await;
    assert_eq!(ok.names, ["[applied]"]);
    let no = run_ok(
        &state,
        "UPDATE lwt_ks.t SET v = 'c' WHERE k = 1 IF v = 'orig'",
    )
    .await;
    assert_eq!(no.names, ["[applied]", "v"]);
    let ins = run_ok(
        &state,
        "INSERT INTO lwt_ks.t (k, v) VALUES (1, 'z') IF NOT EXISTS",
    )
    .await;
    assert!(!ins.names.iter().any(|n| n == FLAG));
}

#[tokio::test]
async fn a_deadline_on_anything_but_a_conditional_write_is_refused() {
    let (state, _d) = setup().await;
    let d = at(60_000);
    for cql in [
        format!("INSERT INTO lwt_ks.t (k, v) VALUES (1, 'x') USING DEADLINE {d}"),
        format!("UPDATE lwt_ks.t USING DEADLINE {d} SET v = 'x' WHERE k = 1"),
        format!("DELETE FROM lwt_ks.t USING DEADLINE {d} WHERE k = 1"),
        format!("BEGIN BATCH USING DEADLINE {d} UPDATE lwt_ks.t SET v = 'x' WHERE k = 1; APPLY BATCH"),
        format!("BEGIN UNLOGGED BATCH USING DEADLINE {d} UPDATE lwt_ks.t SET v = 'x' WHERE k = 1; APPLY BATCH"),
        // A member's own deadline needs that member to be conditional.
        format!(
            "BEGIN BATCH UPDATE lwt_ks.t USING DEADLINE {d} SET v = 'x' WHERE k = 1; \
             UPDATE lwt_ks.t SET n = 1 WHERE k = 1 IF EXISTS; APPLY BATCH"
        ),
    ] {
        let err = run_err(&state, &cql).await;
        assert!(err.contains("USING DEADLINE"), "{cql}: {err}");
        assert_eq!(current_v(&state).await.as_deref(), Some("orig"), "{cql}");
    }
}

#[tokio::test]
async fn a_malformed_deadline_is_refused() {
    let (state, _d) = setup().await;
    for value in ["0", "-5", "9223372036854775807"] {
        let cql =
            format!("UPDATE lwt_ks.t USING DEADLINE {value} SET v = 'x' WHERE k = 1 IF v = 'orig'");
        // The text form is run through the parser here, which refuses the sign
        // of -5 itself; a bound negative value reaches the router.
        let err = run_err(&state, &cql).await;
        assert!(err.contains("DEADLINE"), "{value}: {err}");
    }
    assert_eq!(current_v(&state).await.as_deref(), Some("orig"));
}

#[tokio::test]
async fn a_staged_statement_with_a_deadline_is_refused() {
    let (state, _d) = setup().await;
    let auth = auth();
    let ks = Some("lwt_ks".to_string());
    let now = std::time::Instant::now();
    let mut shim = None;
    let begin = crate::parser::parse("BEGIN TRANSACTION").expect("parse");
    route_transactional(&state, &ctx(&auth, &ks), &begin, &mut shim, now)
        .await
        .expect("txn stmt")
        .expect("begin");
    // Unconditional on purpose: only the deadline is wrong with it.
    let upd = crate::parser::parse(&format!(
        "UPDATE lwt_ks.t USING DEADLINE {} SET v = 'x' WHERE k = 1",
        at(60_000)
    ))
    .expect("parse");
    let err = route_transactional(&state, &ctx(&auth, &ks), &upd, &mut shim, now)
        .await
        .expect("staged in txn")
        .err()
        .expect("a deadline in a transaction must be refused");
    assert!(format!("{err}").contains("USING DEADLINE"), "{err}");
}

// ── Conditional batches ──────────────────────────────────────────────────

async fn batch_setup() -> (Arc<SharedState>, tempfile::TempDir) {
    let (state, dir) = setup().await;
    let auth = auth();
    let none = None;
    for cql in [
        "CREATE TABLE lwt_ks.j (s text, e text, v text, n int, PRIMARY KEY (s, e))",
        "CREATE TABLE lwt_ks.other (s text PRIMARY KEY, v text)",
        "INSERT INTO lwt_ks.j (s, e, v, n) VALUES ('a', 'root', 'r0', 0)",
    ] {
        let stmt = crate::parser::parse(cql).expect("parse");
        route(&state, &ctx(&auth, &none), stmt).await.expect("ddl");
    }
    (state, dir)
}

/// The guarded switch: the root moves and its receipt and audit rows appear.
fn switch(using: &str, expect_root: &str) -> String {
    format!(
        "BEGIN BATCH {using} \
         UPDATE lwt_ks.j SET v = 'r1', n = 1 WHERE s = 'a' AND e = 'root' IF v = '{expect_root}'; \
         INSERT INTO lwt_ks.j (s, e, v) VALUES ('a', 'receipt', 'ok') IF NOT EXISTS; \
         INSERT INTO lwt_ks.j (s, e, v) VALUES ('a', 'audit', 'who'); \
         APPLY BATCH"
    )
}

async fn rows_in_a(state: &SharedState) -> usize {
    run_ok(state, "SELECT e, v FROM lwt_ks.j WHERE s = 'a'")
        .await
        .rows
}

#[tokio::test]
async fn a_conditional_batch_applies_all_members_or_none() {
    let (state, _d) = batch_setup().await;
    let ok = run_ok(&state, &switch("", "r0")).await;
    assert_eq!(ok.names, ["[applied]"]);
    assert!(applied(&ok));
    assert_eq!(rows_in_a(&state).await, 3);

    // The same batch again: both conditions now fail and nothing changes.
    let again = run_ok(&state, &switch("", "r0")).await;
    assert!(!applied(&again));
    assert_eq!(rows_in_a(&state).await, 3);
    let root = run_ok(
        &state,
        "SELECT v FROM lwt_ks.j WHERE s = 'a' AND e = 'root'",
    )
    .await;
    assert_eq!(cell_text(&root, "v").as_deref(), Some("r1"));
}

/// One failing condition of two must hold back every member, whichever it is.
#[tokio::test]
async fn one_failed_condition_holds_back_the_whole_batch() {
    let (state, _d) = batch_setup().await;
    let d = run_ok(&state, &switch("", "WRONG")).await;
    assert!(!applied(&d));
    assert_eq!(cell_text(&d, "v").as_deref(), Some("r0"));
    assert_eq!(rows_in_a(&state).await, 1);

    run_ok(
        &state,
        "INSERT INTO lwt_ks.j (s, e, v) VALUES ('a', 'receipt', 'x') IF NOT EXISTS",
    )
    .await;
    let d = run_ok(&state, &switch("", "r0")).await;
    assert!(!applied(&d));
    assert_eq!(rows_in_a(&state).await, 2);
}

#[tokio::test]
async fn a_batch_past_its_deadline_writes_no_member() {
    let (state, _d) = batch_setup().await;
    let d = run_ok(&state, &switch(&format!("USING DEADLINE {}", at(-1)), "r0")).await;
    assert!(!applied(&d) && flag(&d));
    assert_eq!(rows_in_a(&state).await, 1);

    let d = run_ok(
        &state,
        &switch(&format!("USING DEADLINE {}", at(60_000)), "r0"),
    )
    .await;
    assert!(applied(&d) && !flag(&d));
    assert_eq!(rows_in_a(&state).await, 3);
}

/// The driver BATCH opcode has no batch-level clause, so members carry the
/// deadline. The earliest one bounds the whole batch.
#[tokio::test]
async fn the_earliest_member_deadline_bounds_the_batch() {
    let (state, _d) = batch_setup().await;
    let batch = |root: i64, receipt: i64| {
        format!(
            "BEGIN BATCH \
             UPDATE lwt_ks.j USING DEADLINE {root} SET v = 'r1' WHERE s = 'a' AND e = 'root' IF v = 'r0'; \
             INSERT INTO lwt_ks.j (s, e, v) VALUES ('a', 'receipt', 'ok') IF NOT EXISTS USING DEADLINE {receipt}; \
             APPLY BATCH"
        )
    };
    let d = run_ok(&state, &batch(at(60_000), at(-1))).await;
    assert!(!applied(&d) && flag(&d));
    assert_eq!(rows_in_a(&state).await, 1);
    let d = run_ok(&state, &batch(at(60_000), at(90_000))).await;
    assert!(applied(&d) && !flag(&d));
}

#[tokio::test]
async fn a_conditional_batch_that_leaves_its_partition_is_refused_whole() {
    let (state, _d) = batch_setup().await;
    for (other, why) in [
        (
            "INSERT INTO lwt_ks.j (s, e, v) VALUES ('b', 'x', 'y')",
            "partition",
        ),
        ("INSERT INTO lwt_ks.other (s, v) VALUES ('a', 'y')", "table"),
        (
            "INSERT INTO lwt_ks.j (s, e, v) VALUES ('a', 'x', 'y') USING TIMESTAMP 5",
            "TIMESTAMP",
        ),
    ] {
        let cql = format!(
            "BEGIN BATCH UPDATE lwt_ks.j SET v = 'r1' WHERE s = 'a' AND e = 'root' IF v = 'r0'; \
             {other}; APPLY BATCH"
        );
        let err = run_err(&state, &cql).await;
        assert!(err.contains(why), "{cql}: {err}");
        assert_eq!(rows_in_a(&state).await, 1);
    }
    let counter = "BEGIN COUNTER BATCH \
         UPDATE lwt_ks.j SET v = 'r1' WHERE s = 'a' AND e = 'root' IF v = 'r0'; APPLY BATCH";
    assert!(run_err(&state, counter).await.contains("COUNTER"));
}

/// Two members may write one row: both conditions read the row as it was before
/// the batch, and both writes land.
#[tokio::test]
async fn two_members_on_one_row_are_decided_on_the_same_read() {
    let (state, _d) = batch_setup().await;
    let cql = "BEGIN BATCH \
               UPDATE lwt_ks.j SET v = 'r1' WHERE s = 'a' AND e = 'root' IF v = 'r0'; \
               UPDATE lwt_ks.j SET n = 9 WHERE s = 'a' AND e = 'root' IF v = 'r0'; \
               APPLY BATCH";
    assert!(applied(&run_ok(&state, cql).await));
    let row = run_ok(
        &state,
        "SELECT v, n FROM lwt_ks.j WHERE s = 'a' AND e = 'root'",
    )
    .await;
    assert_eq!(cell_text(&row, "v").as_deref(), Some("r1"));
    assert_eq!(row.cells[1].as_deref(), Some(&9i32.to_be_bytes()[..]));
}

/// Racing conditional batches on one partition: exactly one wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_conditional_batches_apply_exactly_once() {
    let (state, _d) = batch_setup().await;
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let state = state.clone();
        tasks.push(tokio::spawn(async move {
            applied(&run_ok(&state, &switch("", "r0")).await)
        }));
    }
    let mut wins = 0;
    for t in tasks {
        wins += usize::from(t.await.expect("join"));
    }
    assert_eq!(wins, 1);
}

// ── Statement forms added by the protocol conformance work (v0.42.0) ─────────

/// `INSERT JSON` expands to a typed INSERT; the deadline must survive that.
#[tokio::test]
async fn insert_json_honours_its_deadline() {
    let insert = |deadline: i64| {
        format!(
            "INSERT INTO lwt_ks.t JSON '{{\"k\": 7, \"v\": \"new\"}}' IF NOT EXISTS \
             USING DEADLINE {deadline}"
        )
    };
    let (state, _d) = setup().await;
    let late = run_ok(&state, &insert(at(-1))).await;
    assert!(!applied(&late) && flag(&late));
    let k7 = run_ok(&state, "SELECT v FROM lwt_ks.t WHERE k = 7").await;
    assert_eq!(k7.rows, 0, "a late INSERT JSON wrote its row");

    let timely = run_ok(&state, &insert(at(60_000))).await;
    assert!(applied(&timely) && !flag(&timely));

    let err = run_err(
        &state,
        &format!(
            "INSERT INTO lwt_ks.t JSON '{{\"k\": 8}}' USING DEADLINE {}",
            at(60_000)
        ),
    )
    .await;
    assert!(err.contains("needs a condition"), "{err}");
}

/// A deadline past i64 parses as a large integer, which is not an instant.
#[tokio::test]
async fn a_deadline_past_i64_is_refused() {
    let (state, _d) = setup().await;
    let err = run_err(
        &state,
        "UPDATE lwt_ks.t USING DEADLINE 99999999999999999999 SET v = 'new' WHERE k = 1 IF EXISTS",
    )
    .await;
    assert!(err.contains("DEADLINE"), "{err}");
    assert_eq!(current_v(&state).await.as_deref(), Some("orig"));
}

/// A range DELETE has no condition, so it has nothing to bound by a deadline.
#[tokio::test]
async fn a_range_delete_with_a_deadline_is_refused() {
    let (state, _d) = batch_setup().await;
    let before = rows_in_a(&state).await;
    for tail in ["", " IF EXISTS"] {
        run_err(
            &state,
            &format!(
                "DELETE FROM lwt_ks.j USING DEADLINE {} WHERE s = 'a' AND e > ''{tail}",
                at(60_000)
            ),
        )
        .await;
    }
    assert_eq!(rows_in_a(&state).await, before);
}

/// An arithmetic transaction block evaluates its conditions before it stages a
/// write. A deadline inside it must be refused first: a false condition would
/// otherwise answer as if the deadline had been taken into account.
#[tokio::test]
async fn a_deadline_in_an_arithmetic_block_is_refused_before_its_condition() {
    let (state, _d) = setup().await;
    for condition in ["n >= 0", "n >= 1000000"] {
        let cql = format!(
            "BEGIN TRANSACTION UPDATE lwt_ks.t USING DEADLINE {} SET n = n + 1 WHERE k = 1 \
             IF {condition}; COMMIT TRANSACTION",
            at(60_000)
        );
        let err = match run_transactional(&state, &cql).await {
            Ok(_) => panic!("{cql}: must be refused"),
            Err(e) => format!("{e}"),
        };
        assert!(err.contains("inside a transaction"), "{cql}: {err}");
    }
}

/// Run one statement the way a connection runs a transaction statement.
async fn run_transactional(state: &SharedState, cql: &str) -> Result<RouteResult, CqlError> {
    let auth = auth();
    let ks = Some("lwt_ks".to_string());
    let stmt = crate::parser::parse(cql)?;
    let now = std::time::Instant::now();
    route_transactional(state, &ctx(&auth, &ks), &stmt, &mut None, now)
        .await
        .expect("a transaction statement")
}

async fn static_setup() -> (Arc<SharedState>, tempfile::TempDir) {
    let (state, dir) = setup().await;
    for cql in [
        "CREATE TABLE lwt_ks.st (p int, c int, s text STATIC, v text, PRIMARY KEY (p, c))",
        "INSERT INTO lwt_ks.st (p, c, s, v) VALUES (1, 1, 'shared', 'a')",
    ] {
        let stmt = crate::parser::parse(cql).expect(cql);
        route(&state, &ctx(&auth(), &None), stmt).await.expect(cql);
    }
    (state, dir)
}

/// A condition may read a static column of a row it names.
#[tokio::test]
async fn a_batch_condition_reads_a_static_column_of_its_row() {
    let (state, _d) = static_setup().await;
    for (expect, want) in [("other", false), ("shared", true)] {
        let d = run_ok(
            &state,
            &format!(
                "BEGIN BATCH UPDATE lwt_ks.st SET v = 'b' WHERE p = 1 AND c = 1 IF s = '{expect}'; \
                 INSERT INTO lwt_ks.st (p, c, v) VALUES (1, 2, 'x'); APPLY BATCH"
            ),
        )
        .await;
        assert_eq!(applied(&d), want, "IF s = '{expect}'");
    }
}

/// A static write names no row, and a static cell among one row's cells would
/// not be stored as static. A conditional batch refuses both, whole.
#[tokio::test]
async fn a_conditional_batch_refuses_static_writes_and_rowless_conditions() {
    let (state, _d) = static_setup().await;
    for member in [
        "UPDATE lwt_ks.st SET s = 'new' WHERE p = 1 IF s = 'shared'",
        "UPDATE lwt_ks.st SET s = 'new' WHERE p = 1",
        "INSERT INTO lwt_ks.st (p, c, s) VALUES (1, 3, 'new')",
        "DELETE s FROM lwt_ks.st WHERE p = 1",
        "DELETE FROM lwt_ks.st WHERE p = 1 IF EXISTS",
    ] {
        let cql = format!(
            "BEGIN BATCH UPDATE lwt_ks.st SET v = 'b' WHERE p = 1 AND c = 1 IF v = 'a'; \
             {member}; APPLY BATCH"
        );
        let err = run_err(&state, &cql).await;
        assert!(
            err.contains("static") || err.contains("one row"),
            "{member}: {err}"
        );
        let d = run_ok(&state, "SELECT s, v FROM lwt_ks.st WHERE p = 1 AND c = 1").await;
        assert_eq!(d.cells[0].as_deref(), Some(&b"shared"[..]), "{member}");
        assert_eq!(d.cells[1].as_deref(), Some(&b"a"[..]), "{member}");
    }
}

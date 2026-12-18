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

//! ADR-025: a standalone node offers validated read-then-write CQL
//! transactions, as a multi-node Accord cluster does (stakeholder decision,
//! 2026-12-05). This is the Trust Center shape, `TrustStore::commit`'s revision
//! compare-and-swap, driven end to end through `route_transactional` on a
//! standalone node (the Mac and deb installers run `mode = "standalone"`).

use super::*;

struct Session<'a> {
    state: &'a SharedState,
    ctx: RequestContext<'a>,
    shim: Option<crate::txn_registry::CqlTxnId>,
}

impl<'a> Session<'a> {
    fn new(state: &'a SharedState, auth: &'a AuthContext) -> Self {
        Self {
            state,
            ctx: RequestContext {
                auth,
                current_keyspace: &None,
                consistency: ConsistencyLevel::One,
                serial_consistency: None,
                paging: crate::paging::PagingParams::default(),
                client_address: String::new(),
                protocol_version: 4,
            },
            shim: None,
        }
    }

    /// Run one statement the way a connection does: transaction control first,
    /// ordinary routing otherwise.
    async fn run(&mut self, cql: &str) -> Result<RouteResult, CqlError> {
        let stmt = crate::parser::parse(cql).unwrap_or_else(|e| panic!("parse [{cql}]: {e}"));
        let now = std::time::Instant::now();
        match route_transactional(self.state, &self.ctx, &stmt, &mut self.shim, now).await {
            Some(result) => result,
            None => route(self.state, &self.ctx, stmt).await,
        }
    }

    async fn begin(&mut self) -> String {
        self.run("BEGIN TRANSACTION")
            .await
            .unwrap_or_else(|e| panic!("BEGIN on a standalone node must succeed: {e}"));
        self.shim.expect("BEGIN binds the transaction").to_string()
    }

    async fn revision(&mut self, sql_suffix: &str) -> i64 {
        match self
            .run(&format!(
                "SELECT revision FROM tz.zone WHERE k = 'a'{sql_suffix}"
            ))
            .await
            .expect("SELECT revision")
        {
            RouteResult::Result(body) => extract_first_bigint_value(&body),
            _ => panic!("SELECT must return rows"),
        }
    }
}

async fn trust_zone(state: &SharedState, auth: &AuthContext) {
    let mut s = Session::new(state, auth);
    s.run("CREATE KEYSPACE tz WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        .await
        .expect("keyspace");
    s.run("CREATE TABLE tz.zone (k text PRIMARY KEY, revision bigint)")
        .await
        .expect("table");
    s.run("INSERT INTO tz.zone (k, revision) VALUES ('a', 1)")
        .await
        .expect("seed revision 1");
}

/// The Trust Center flow: BEGIN; SELECT revision; UPDATE revision; COMMIT, with
/// nothing else touching the row. It must COMMIT and the write must land.
#[tokio::test]
async fn standalone_read_then_write_transaction_commits() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut s = Session::new(&state, &auth);

    let id = s.begin().await;
    assert_eq!(s.revision(&format!(" IN TRANSACTION {id}")).await, 1);
    s.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage the revision bump");
    s.run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .unwrap_or_else(|e| {
            panic!("an untouched read-then-write must commit on a standalone node: {e}")
        });

    assert_eq!(s.revision("").await, 2, "the committed write is visible");
}

/// CL-92 over the wire: COMMIT of a transaction that read returns, as a ROWS
/// result, the rows it read as of its snapshot (the revision Trust Center's
/// CAS compared against). A write-only COMMIT stays void.
#[tokio::test]
async fn commit_returns_the_read_revision_over_the_wire() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut s = Session::new(&state, &auth);

    let id = s.begin().await;
    assert_eq!(s.revision(&format!(" IN TRANSACTION {id}")).await, 1);
    s.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage");
    let RouteResult::Result(body) = s
        .run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .expect("commit")
    else {
        panic!("COMMIT answers with a result");
    };
    assert_eq!(&body[..4], &[0, 0, 0, 2], "a ROWS result, not void");
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("[read]") && text.contains("[json]"), "{text}");
    assert!(
        text.contains("\"revision\": 1"),
        "the revision as the transaction read it, not the committed 2: {text}"
    );

    let id = s.begin().await;
    s.run(&format!(
        "UPDATE tz.zone SET revision = 3 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage");
    let RouteResult::Result(body) = s
        .run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .expect("write-only commit")
    else {
        panic!("COMMIT answers with a result");
    };
    assert_eq!(&body[..4], &[0, 0, 0, 1], "a write-only COMMIT stays void");
}

/// Stale read on a standalone node: another transaction bumps the revision
/// after this one read it, so this COMMIT must be refused with nothing applied.
#[tokio::test]
async fn standalone_stale_read_is_refused_and_nothing_applied() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut ours = Session::new(&state, &auth);
    let mut theirs = Session::new(&state, &auth);

    let id = ours.begin().await;
    assert_eq!(ours.revision(&format!(" IN TRANSACTION {id}")).await, 1);

    // A second writer runs the same CAS to completion first.
    let other = theirs.begin().await;
    assert_eq!(
        theirs.revision(&format!(" IN TRANSACTION {other}")).await,
        1
    );
    theirs
        .run(&format!(
            "UPDATE tz.zone SET revision = 99 WHERE k = 'a' IN TRANSACTION {other}"
        ))
        .await
        .expect("stage 99");
    theirs
        .run(&format!("COMMIT TRANSACTION {other}"))
        .await
        .expect("the first writer commits");

    ours.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage 2");
    let refused = ours.run(&format!("COMMIT TRANSACTION {id}")).await;

    let Err(error) = refused else {
        panic!("committing against a stale revision is the lost update (t_362e2e8b case I)");
    };
    // The retryable conflict specifically, not a generic Invalid that shares its
    // wire code: TrustStore::commit maps ReadConflict to Conflict { current }.
    assert!(
        matches!(error.kind(), crate::error::CqlErrorKind::ReadConflict(_)),
        "a stale read is a ReadConflict, got {error:?}"
    );
    assert_eq!(
        error.error_code(),
        0x2200,
        "retryable, not a server error: {error}"
    );
    assert!(
        format!("{error}").contains("nothing was applied"),
        "{error}"
    );
    assert_eq!(
        ours.revision("").await,
        99,
        "the other writer's 99 survives"
    );
}

/// CL-90 (t_f3a9ba6a), the t_362e2e8b live shape: a PLAIN, non-transactional
/// `UPDATE` lands between this transaction's SELECT and its COMMIT. COMMIT
/// must refuse with the retryable conflict and the plain write must survive;
/// committing here overwrites it unseen.
#[tokio::test]
async fn standalone_plain_write_between_select_and_commit_is_refused() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut ours = Session::new(&state, &auth);
    let mut theirs = Session::new(&state, &auth);

    let id = ours.begin().await;
    assert_eq!(ours.revision(&format!(" IN TRANSACTION {id}")).await, 1);
    theirs
        .run("UPDATE tz.zone SET revision = 50 WHERE k = 'a'")
        .await
        .expect("a plain UPDATE outside any transaction");
    ours.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage 2");
    let refused = ours.run(&format!("COMMIT TRANSACTION {id}")).await;

    let Err(error) = refused else {
        panic!("COMMIT overwrote a plain write it never read: the CL-90 lost update");
    };
    assert!(
        matches!(error.kind(), crate::error::CqlErrorKind::ReadConflict(_)),
        "a plain write to a read row is a ReadConflict, got {error:?}"
    );
    assert_eq!(error.error_code(), 0x2200, "retryable: {error}");
    assert_eq!(ours.revision("").await, 50, "the plain write survives");
}

fn wall_us() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch");
    i64::try_from(since.as_micros()).expect("fits")
}

/// CL-90, the late-arriving plain write (`lateWrite_not_serializable` in
/// `Ferrosa.Accord.CommitValidation`): a plain write stamped at or below the
/// snapshot that lands after the transaction read the row, or stamped between
/// the snapshot and the commit that lands after COMMIT validated, would be
/// ordered before the transaction although it never saw it. Both are refused
/// (the row watermark), here driven with `USING TIMESTAMP`, the way a backdated
/// client write reaches storage; the transaction then commits.
#[tokio::test]
async fn standalone_late_plain_write_stamped_before_the_commit_is_refused() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut ours = Session::new(&state, &auth);
    let mut theirs = Session::new(&state, &auth);

    let before_begin = wall_us();
    let id = ours.begin().await;
    assert_eq!(ours.revision(&format!(" IN TRANSACTION {id}")).await, 1);
    let early = theirs
        .run(&format!(
            "UPDATE tz.zone USING TIMESTAMP {} SET revision = 40 WHERE k = 'a'",
            before_begin - 1_000
        ))
        .await;
    assert!(
        early.is_err(),
        "a write stamped before the snapshot landing after the read must be refused"
    );
    let between = wall_us();
    ours.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage 2");
    ours.run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .unwrap_or_else(|e| panic!("the refused write left the row unchanged: {e}"));
    let late = theirs
        .run(&format!(
            "UPDATE tz.zone USING TIMESTAMP {between} SET revision = 41 WHERE k = 'a'"
        ))
        .await;
    assert!(
        late.is_err(),
        "a write stamped before the commit landing after it must be refused"
    );
    assert_eq!(ours.revision("").await, 2, "the transaction's write stands");
    theirs
        .run("UPDATE tz.zone SET revision = 3 WHERE k = 'a'")
        .await
        .expect("a server-stamped plain write after the commit is admitted");
    assert_eq!(ours.revision("").await, 3);
}

/// Negative controls for CL-90: a plain write that finished BEFORE the
/// transaction began, or that touches a different row, does not refuse it.
#[tokio::test]
async fn standalone_plain_write_before_begin_or_to_another_row_does_not_refuse() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut ours = Session::new(&state, &auth);
    let mut theirs = Session::new(&state, &auth);

    theirs
        .run("UPDATE tz.zone SET revision = 5 WHERE k = 'a'")
        .await
        .expect("plain write before BEGIN");
    let id = ours.begin().await;
    assert_eq!(ours.revision(&format!(" IN TRANSACTION {id}")).await, 5);
    theirs
        .run("INSERT INTO tz.zone (k, revision) VALUES ('b', 7)")
        .await
        .expect("plain write to another row");
    ours.run(&format!(
        "UPDATE tz.zone SET revision = 6 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage 6");
    ours.run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .unwrap_or_else(|e| panic!("neither plain write touched what we read since BEGIN: {e}"));
    assert_eq!(ours.revision("").await, 6);
}

/// A write to a DIFFERENT row does not refuse a transaction (row granular, as
/// on the Accord path; t_5504f601).
#[tokio::test]
async fn standalone_write_to_another_row_does_not_refuse() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    trust_zone(&state, &auth).await;
    let mut ours = Session::new(&state, &auth);
    let mut theirs = Session::new(&state, &auth);

    let id = ours.begin().await;
    assert_eq!(ours.revision(&format!(" IN TRANSACTION {id}")).await, 1);
    let other = theirs.begin().await;
    theirs
        .run(&format!(
            "INSERT INTO tz.zone (k, revision) VALUES ('b', 7) IN TRANSACTION {other}"
        ))
        .await
        .expect("stage b");
    theirs
        .run(&format!("COMMIT TRANSACTION {other}"))
        .await
        .expect("commit b");

    ours.run(&format!(
        "UPDATE tz.zone SET revision = 2 WHERE k = 'a' IN TRANSACTION {id}"
    ))
    .await
    .expect("stage 2");
    ours.run(&format!("COMMIT TRANSACTION {id}"))
        .await
        .unwrap_or_else(|e| panic!("a write to another row must not refuse: {e}"));
    assert_eq!(ours.revision("").await, 2);
}

// ---------------------------------------------------------------------------
// CL-90, cluster half (ADR-025 point 10): the "transactional table" advisory.
// The advisory is the table extension `transaction.advisory = 'true'`, carried
// in the schema (Raft-replicated on a cluster). `route()` is the coordinator
// entry point on every node, so these hold on a cluster as on a standalone node.
// ---------------------------------------------------------------------------

/// A keyspace `ks` holding `tz.zone`-shaped tables `adv` (the advisory set)
/// and `plain` (no advisory), replicated as `replication`.
async fn advisory_tables(state: &SharedState, auth: &AuthContext, replication: &str) {
    let mut s = Session::new(state, auth);
    s.run(&format!(
        "CREATE KEYSPACE ks WITH replication = {replication}"
    ))
    .await
    .expect("keyspace");
    s.run(
        "CREATE TABLE ks.adv (k text PRIMARY KEY, revision bigint) \
         WITH extensions = {'transaction.advisory': 'true'}",
    )
    .await
    .expect("advisory table");
    s.run("CREATE TABLE ks.plain (k text PRIMARY KEY, revision bigint)")
        .await
        .expect("plain table");
    s.ctx.consistency = ConsistencyLevel::Quorum;
    for table in ["adv", "plain"] {
        s.run(&format!(
            "INSERT INTO ks.{table} (k, revision) VALUES ('a', 1)"
        ))
        .await
        .unwrap_or_else(|e| panic!("seed ks.{table} at QUORUM: {e}"));
    }
}

/// A route outcome for a failure message (`RouteResult` is not `Debug`).
fn shown(outcome: &Result<RouteResult, CqlError>) -> String {
    match outcome {
        Ok(_) => "Ok (admitted)".to_string(),
        Err(error) => format!("{error:?}"),
    }
}

async fn revision_of(s: &mut Session<'_>, table: &str) -> i64 {
    match s
        .run(&format!("SELECT revision FROM ks.{table} WHERE k = 'a'"))
        .await
        .expect("SELECT revision")
    {
        RouteResult::Result(body) => extract_first_bigint_value(&body),
        _ => panic!("SELECT must return rows"),
    }
}

/// After the advisory, a plain write below QUORUM is refused with a clear
/// error and the row is unchanged; QUORUM is admitted (positive control) and a
/// table without the advisory still takes ONE (negative control).
///
/// RED as written: nothing checks a write's consistency against the table, so
/// the ONE write lands and the revision reads 9.
#[tokio::test]
async fn a_below_quorum_write_to_an_advisory_table_is_refused_and_the_row_is_unchanged() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    // RF 5: a quorum is 3, so TWO is below it and THREE is not.
    advisory_tables(
        &state,
        &auth,
        "{'class': 'SimpleStrategy', 'replication_factor': 5}",
    )
    .await;
    let mut s = Session::new(&state, &auth);

    for cl in [
        ConsistencyLevel::One,
        ConsistencyLevel::LocalOne,
        ConsistencyLevel::Two,
    ] {
        s.ctx.consistency = cl;
        let refused = s.run("UPDATE ks.adv SET revision = 9 WHERE k = 'a'").await;
        match refused.map_err(CqlError::into_kind) {
            Err(crate::error::CqlErrorKind::Invalid(message)) => assert!(
                message.contains("transaction") && message.contains("QUORUM"),
                "the refusal must name the advisory and the required level: {message}"
            ),
            other => panic!(
                "a {cl:?} write to an advisory table must be refused: {}",
                shown(&other.map_err(CqlError::from))
            ),
        }
        let batch = s
            .run("BEGIN BATCH UPDATE ks.adv SET revision = 9 WHERE k = 'a'; APPLY BATCH")
            .await;
        assert!(
            matches!(
                batch.as_ref().map_err(CqlError::kind),
                Err(crate::error::CqlErrorKind::Invalid(_))
            ),
            "a {cl:?} batch writing an advisory table must be refused: {}",
            shown(&batch)
        );
    }
    s.ctx.consistency = ConsistencyLevel::Quorum;
    assert_eq!(
        revision_of(&mut s, "adv").await,
        1,
        "the refused writes left the row"
    );

    s.run("UPDATE ks.adv SET revision = 2 WHERE k = 'a'")
        .await
        .expect("a QUORUM write to an advisory table is admitted");
    assert_eq!(revision_of(&mut s, "adv").await, 2);
    s.ctx.consistency = ConsistencyLevel::Three;
    s.run("UPDATE ks.adv SET revision = 2 WHERE k = 'a'")
        .await
        .expect("THREE is a quorum of five replicas and is admitted");

    s.ctx.consistency = ConsistencyLevel::One;
    s.run("UPDATE ks.plain SET revision = 3 WHERE k = 'a'")
        .await
        .expect("a table without the advisory still takes ONE");
    assert_eq!(revision_of(&mut s, "plain").await, 3);
}

/// The prepared-INSERT fast path (`connection.rs` calls it without `route()`)
/// holds the same line. Written after the check, so its red is the sabotage
/// control: delete the check in `route_prepared_insert_fast` and this fails.
#[tokio::test]
async fn the_prepared_insert_fast_path_refuses_a_below_quorum_advisory_write() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_tables(
        &state,
        &auth,
        "{'class': 'SimpleStrategy', 'replication_factor': 3}",
    )
    .await;
    let mut s = Session::new(&state, &auth);
    s.ctx.consistency = ConsistencyLevel::One;
    let Statement::Insert(insert) =
        crate::parser::parse("INSERT INTO ks.adv (k, revision) VALUES ('a', 9)").expect("parse")
    else {
        panic!("an INSERT parses as an INSERT");
    };
    let outcome = route_prepared_insert_fast(&state, &s.ctx, &insert, &[]).await;
    assert!(
        matches!(
            outcome.as_ref().map(|r| r.as_ref().map_err(CqlError::kind)),
            Some(Err(crate::error::CqlErrorKind::Invalid(_)))
        ),
        "the fast path must refuse a ONE write to an advisory table: {:?}",
        outcome.as_ref().map(shown)
    );
    s.ctx.consistency = ConsistencyLevel::Quorum;
    assert_eq!(
        revision_of(&mut s, "adv").await,
        1,
        "the refused write left the row"
    );
}

/// Multi-DC: LOCAL_QUORUM does not intersect across data centres, so it is
/// refused on an advisory table; QUORUM and EACH_QUORUM are admitted.
#[tokio::test]
async fn local_quorum_to_a_multi_dc_advisory_table_is_refused() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_tables(
        &state,
        &auth,
        "{'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3}",
    )
    .await;
    let mut s = Session::new(&state, &auth);

    s.ctx.consistency = ConsistencyLevel::LocalQuorum;
    let refused = s.run("UPDATE ks.adv SET revision = 9 WHERE k = 'a'").await;
    assert!(
        matches!(refused.as_ref().map_err(CqlError::kind), Err(crate::error::CqlErrorKind::Invalid(m)) if m.contains("LOCAL_QUORUM")),
        "LOCAL_QUORUM on a multi-DC advisory table must be refused: {}",
        shown(&refused)
    );
    s.run("UPDATE ks.plain SET revision = 4 WHERE k = 'a'")
        .await
        .expect("LOCAL_QUORUM to a table without the advisory is admitted");

    for (cl, value) in [
        (ConsistencyLevel::EachQuorum, 5),
        (ConsistencyLevel::Quorum, 6),
    ] {
        s.ctx.consistency = cl;
        s.run(&format!(
            "UPDATE ks.adv SET revision = {value} WHERE k = 'a'"
        ))
        .await
        .unwrap_or_else(|e| panic!("{cl:?} intersects across DCs and is admitted: {e}"));
    }
    s.ctx.consistency = ConsistencyLevel::Quorum;
    assert_eq!(revision_of(&mut s, "adv").await, 6);
}

/// Restart (ADR-025 point 10, decided 2026-12-05): on boot
/// every advisory table's row watermarks get a floor at the boot clock, so a
/// write stamped before the restart cannot land under a commit made before it,
/// even though the in-memory watermarks were lost. A server-stamped write after
/// boot is admitted (positive control); a table without the advisory still
/// takes the backdated write (negative control).
///
/// RED as written: watermarks come back absent after a restart, so the write
/// backdated to before the restart is admitted and the revision reads 9.
#[tokio::test]
async fn after_a_restart_a_write_backdated_below_boot_to_an_advisory_table_is_refused() {
    let (state, dir) = setup();
    let auth = dev_auth();
    advisory_tables(
        &state,
        &auth,
        "{'class': 'SimpleStrategy', 'replication_factor': 1}",
    )
    .await;
    let before_restart = wall_us();
    state.engine.shutdown().expect("engine shutdown");
    drop(state);

    let state = reopen_state(dir.path());
    let mut s = Session::new(&state, &auth);
    let backdated = s
        .run(&format!(
            "UPDATE ks.adv USING TIMESTAMP {before_restart} SET revision = 9 WHERE k = 'a'"
        ))
        .await;
    assert!(
        backdated.is_err(),
        "a write stamped before the restart must be refused on an advisory table: {}",
        shown(&backdated)
    );
    assert_eq!(
        revision_of(&mut s, "adv").await,
        1,
        "the refused write left the row"
    );

    s.run("UPDATE ks.adv SET revision = 2 WHERE k = 'a'")
        .await
        .expect("a server-stamped write after boot is admitted");
    assert_eq!(revision_of(&mut s, "adv").await, 2);

    s.run(&format!(
        "UPDATE ks.plain USING TIMESTAMP {before_restart} SET revision = 9 WHERE k = 'a'"
    ))
    .await
    .expect("a table without the advisory keeps its old USING TIMESTAMP behaviour");
    assert_eq!(revision_of(&mut s, "plain").await, 9);
}

async fn decision_cell(s: &mut Session<'_>, query: &str) -> Vec<u8> {
    let RouteResult::Result(body) = s.run(query).await.unwrap() else {
        panic!("expected result")
    };
    extract_single_row_cells(&body, 1)[0].clone().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_decision_batch_racing_compare_and_swap() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let mut a = Session::new(&state, &auth);
    let mut b = Session::new(&state, &auth);
    for q in [
        "CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
        "CREATE TABLE ks.st (p int, c int, s text static, v text, PRIMARY KEY(p,c))",
        "INSERT INTO ks.st(p,c,s,v) VALUES(1,1,'shared','a')",
        "INSERT INTO ks.st(p,c,v) VALUES(1,2,'b')",
    ] {
        a.run(q).await.unwrap();
    }
    let first = "BEGIN BATCH UPDATE ks.st SET v='cas' WHERE p=1 AND c=1 IF v='a'; UPDATE ks.st SET v='cas2' WHERE p=1 AND c=2; APPLY BATCH";
    let second = first.replace("cas", "other");
    let (x, y) = tokio::join!(a.run(first), b.run(&second));
    let applied = |outcome: Result<RouteResult, CqlError>| match outcome {
        Ok(RouteResult::Result(body)) => {
            extract_single_row_cells(&body, extract_column_count(&body))[0] == Some(vec![1])
        }
        Err(e) if matches!(e.kind(), crate::error::CqlErrorKind::ReadConflict(_)) => false,
        Err(e) => panic!("batch: {e}"),
        _ => panic!(),
    };
    let left = applied(x);
    assert_ne!(left, applied(y));
    let winner = if left { "cas" } else { "other" };
    assert_eq!(
        decision_cell(&mut a, "SELECT v FROM ks.st WHERE p=1 AND c=1").await,
        winner.as_bytes()
    );
    assert_eq!(
        decision_cell(&mut a, "SELECT v FROM ks.st WHERE p=1 AND c=2").await,
        format!("{winner}2").as_bytes()
    );
    assert_eq!(
        decision_cell(&mut a, "SELECT s FROM ks.st WHERE p=1 AND c=2").await,
        b"shared"
    );
    let RouteResult::Result(body) = a.run(first).await.unwrap() else {
        panic!()
    };
    assert_eq!(
        extract_single_row_cells(&body, extract_column_count(&body))[0],
        Some(vec![0])
    );
    assert_eq!(
        decision_cell(&mut a, "SELECT v FROM ks.st WHERE p=1 AND c=2").await,
        format!("{winner}2").as_bytes()
    );
    assert!(a
        .run(&first.replace("p=1 AND c=2", "p=2 AND c=2"))
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atomic_decision_transfer_abort_and_retry() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let mut a = Session::new(&state, &auth);
    let mut b = Session::new(&state, &auth);
    for q in [
        "CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
        "CREATE TABLE ks.ledger (id text PRIMARY KEY, balance int)",
        "INSERT INTO ks.ledger(id,balance) VALUES('a',1000)",
        "INSERT INTO ks.ledger(id,balance) VALUES('b',0)",
    ] {
        a.run(q).await.unwrap();
    }
    let transfer = "BEGIN TRANSACTION UPDATE ks.ledger SET balance = balance - 100 WHERE id = 'a' IF balance >= 100; UPDATE ks.ledger SET balance = balance + 100 WHERE id = 'b'; COMMIT TRANSACTION";
    let debit = "SELECT balance FROM ks.ledger WHERE id='a'";
    let credit = "SELECT balance FROM ks.ledger WHERE id='b'";
    a.run(transfer).await.unwrap();
    assert_eq!(decision_cell(&mut a, debit).await, 900i32.to_be_bytes());
    assert_eq!(decision_cell(&mut a, credit).await, 100i32.to_be_bytes());
    assert!(a.run(&transfer.replace(">= 100", ">= 999")).await.is_err());
    assert!(a
        .run(&transfer.replace("+ 100", "+ 2147483647"))
        .await
        .is_err());
    assert_eq!(decision_cell(&mut a, debit).await, 900i32.to_be_bytes());
    assert_eq!(decision_cell(&mut a, credit).await, 100i32.to_be_bytes());
    // Stage both legs before another session commits the same transfer.
    // This forces the stale-snapshot interleaving even on a fast local node.
    let id = b.begin().await;
    let Statement::TransactionBlock { statements, .. } = crate::parser::parse(transfer).unwrap()
    else {
        panic!()
    };
    let plans = atomic_decision::members(&state, &b.ctx, &statements).unwrap();
    assert!(
        atomic_decision::stage(&state, &b.ctx, b.shim.unwrap(), plans)
            .await
            .unwrap()
    );
    a.run(transfer).await.unwrap();
    let Err(error) = b.run(&format!("COMMIT TRANSACTION {id}")).await else {
        panic!("stale transfer committed")
    };
    assert!(
        matches!(error.kind(), crate::error::CqlErrorKind::ReadConflict(_)),
        "{error}"
    );
    assert_eq!(decision_cell(&mut a, debit).await, 800i32.to_be_bytes());
    assert_eq!(decision_cell(&mut a, credit).await, 200i32.to_be_bytes());
    b.run(transfer).await.unwrap();
    assert_eq!(decision_cell(&mut a, debit).await, 700i32.to_be_bytes());
    assert_eq!(decision_cell(&mut a, credit).await, 300i32.to_be_bytes());
}

/// A cluster decides a batch on rows its replicas voted on, and a vote has no
/// static row: `IF s = null` would hold on a partition whose `s` is set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clustered_batch_refuses_a_condition_on_a_static_column() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    let mut session = Session::new(&state, &auth);
    for q in [
        "CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
        "CREATE TABLE ks.st (p int, c int, s text static, v text, PRIMARY KEY(p,c))",
    ] {
        session.run(q).await.unwrap();
    }
    for (condition, refused) in [
        ("IF s = null", true),
        ("IF v = 'a' AND s = 'x'", true),
        ("IF v = 'a'", false),
        ("IF EXISTS", false),
    ] {
        let cql = format!(
            "BEGIN BATCH UPDATE ks.st SET v='b' WHERE p=1 AND c=1 {condition}; APPLY BATCH"
        );
        let Statement::Batch(batch) = crate::parser::parse(&cql).unwrap() else {
            panic!("not a batch: {cql}");
        };
        let plan = ConditionalBatch::plan(&state, &session.ctx, &batch, None).unwrap();
        let verdict = plan.refuse_unvoted_columns(&state.schema);
        assert_eq!(verdict.is_err(), refused, "{condition}: {verdict:?}");
        if let Err(error) = verdict {
            assert!(error.to_string().contains("static column s"), "{error}");
        }
    }
}

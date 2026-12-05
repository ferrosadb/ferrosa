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
        matches!(error, CqlError::ReadConflict(_)),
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
        matches!(error, CqlError::ReadConflict(_)),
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

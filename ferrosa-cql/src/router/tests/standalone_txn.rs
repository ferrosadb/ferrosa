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

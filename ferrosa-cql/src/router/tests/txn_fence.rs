//! The transaction fence on a cluster (ADR-025 point 10; t_2ad8bdb5,
//! t_c57e6b0f). A cluster transaction reads a table only once its fence is
//! open, and a client cannot open the fence itself.
//!
//! A cluster snapshot is an Accord barrier, which this single-process state
//! cannot take, so the transaction is opened in the registry with an Accord
//! origin directly. Everything after that is the real route.

use super::*;
use ferrosa_common::schema::{
    advisory_applied_key, TRANSACTION_ADVISORY_EXTENSION, TRANSACTION_FENCE_EXTENSION,
};

fn ctx<'a>(auth: &'a AuthContext) -> RequestContext<'a> {
    RequestContext {
        auth,
        current_keyspace: &None,
        consistency: ConsistencyLevel::Quorum,
        serial_consistency: None,
        paging: crate::paging::PagingParams::default(),
        client_address: String::new(),
        protocol_version: 4,
    }
}

async fn run(state: &SharedState, auth: &AuthContext, cql: &str) -> Result<RouteResult, CqlError> {
    let stmt = crate::parser::parse(cql).unwrap_or_else(|e| panic!("parse [{cql}]: {e}"));
    let mut shim = None;
    let now = std::time::Instant::now();
    let ctx = ctx(auth);
    match route_transactional(state, &ctx, &stmt, &mut shim, now).await {
        Some(result) => result,
        None => route(state, &ctx, stmt).await,
    }
}

/// `ks.adv` with the advisory, seeded at QUORUM.
async fn advisory_table(state: &SharedState, auth: &AuthContext) {
    for cql in [
        "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE TABLE ks.adv (k text PRIMARY KEY, revision bigint) \
         WITH extensions = {'transaction.advisory': 'true'}",
        "INSERT INTO ks.adv (k, revision) VALUES ('a', 1)",
    ] {
        run(state, auth, cql)
            .await
            .unwrap_or_else(|e| panic!("{cql}: {e}"));
    }
}

/// Open a transaction whose snapshot is an Accord one, as a cluster BEGIN does.
fn accord_transaction(state: &SharedState, auth: &AuthContext) -> crate::txn_registry::CqlTxnId {
    let owner = auth.role.as_str();
    let mut registry = state.txn_registry.lock();
    let id = registry
        .begin(owner, std::time::Instant::now(), None)
        .expect("begin");
    registry
        .take_snapshot(
            id,
            owner,
            ferrosa_common::accord::Timestamp::synthetic(1_000),
            crate::session::SnapshotOrigin::Accord,
        )
        .expect("snapshot");
    id
}

/// What the fence loop writes through Raft, applied straight to the schema.
fn set_server_extensions(state: &SharedState, pairs: &[(String, &str)]) {
    state
        .schema
        .alter_table_internal(
            "ks",
            "adv",
            TableUpdates {
                params: None,
                add_columns: Vec::new(),
                drop_columns: Vec::new(),
                extensions: Some(
                    pairs
                        .iter()
                        .map(|(k, v)| (k.clone(), (*v).to_string()))
                        .collect(),
                ),
            },
        )
        .expect("server-side alter");
}

fn shown(outcome: &Result<RouteResult, CqlError>) -> String {
    match outcome {
        Ok(_) => "Ok (read served)".to_string(),
        Err(error) => format!("{error:?}"),
    }
}

/// Before the fence opens, a cluster transaction's SELECT of an advisory table
/// is refused with the named error, retryably (0x2200), and nothing is staged.
/// Once the fence is open the same SELECT is served.
#[tokio::test]
async fn a_cluster_transaction_read_waits_for_the_open_fence() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_table(&state, &auth).await;
    let id = accord_transaction(&state, &auth);
    let select = format!("SELECT revision FROM ks.adv WHERE k = 'a' IN TRANSACTION {id}");

    let refused = run(&state, &auth, &select).await;
    match &refused {
        Err(
            error @ CqlError::TransactionFenceClosed {
                keyspace, table, ..
            },
        ) => {
            assert_eq!((keyspace.as_str(), table.as_str()), ("ks", "adv"));
            assert_eq!(
                error.error_code(),
                0x2200,
                "retryable, like a read conflict"
            );
            assert!(error
                .to_string()
                .contains("transaction fence closed on ks.adv"));
        }
        other => panic!(
            "a read before the fence opens must be refused: {}",
            shown(other)
        ),
    }

    // Every member applied the advisory (this test state's ring has none, so
    // the members list is empty) but the repair has not run: still closed.
    let closed = run(&state, &auth, &select).await;
    assert!(
        matches!(&closed, Err(CqlError::TransactionFenceClosed { reason, .. }) if reason.contains("repair")),
        "the fence waits for the repair: {}",
        shown(&closed)
    );

    set_server_extensions(&state, &[(TRANSACTION_FENCE_EXTENSION.to_string(), "open")]);
    let served = run(&state, &auth, &select).await;
    assert!(
        served.is_ok(),
        "an open fence serves the read: {}",
        shown(&served)
    );
}

/// A table without the advisory never opens a fence: a cluster transaction
/// that reads it is told how to set the advisory.
#[tokio::test]
async fn a_cluster_transaction_read_of_a_table_without_the_advisory_is_refused() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    for cql in [
        "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
        "CREATE TABLE ks.plain (k text PRIMARY KEY, revision bigint)",
    ] {
        run(&state, &auth, cql).await.expect(cql);
    }
    let id = accord_transaction(&state, &auth);
    let refused = run(
        &state,
        &auth,
        &format!("SELECT revision FROM ks.plain WHERE k = 'a' IN TRANSACTION {id}"),
    )
    .await;
    assert!(
        matches!(&refused, Err(CqlError::TransactionFenceClosed { reason, .. })
            if reason.contains(TRANSACTION_ADVISORY_EXTENSION)),
        "{}",
        shown(&refused)
    );
}

/// The fence gates only cluster transactions: a standalone transaction on the
/// same table reads as before (its validation is local and complete).
#[tokio::test]
async fn a_standalone_transaction_is_not_fenced() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_table(&state, &auth).await;
    let mut shim = None;
    let ctx = ctx(&auth);
    let begin = crate::parser::parse("BEGIN TRANSACTION").expect("parse");
    route_transactional(&state, &ctx, &begin, &mut shim, std::time::Instant::now())
        .await
        .expect("transaction control")
        .unwrap_or_else(|e| panic!("BEGIN: {e}"));
    let id = shim.expect("BEGIN binds the transaction");
    let read = run(
        &state,
        &auth,
        &format!("SELECT revision FROM ks.adv WHERE k = 'a' IN TRANSACTION {id}"),
    )
    .await;
    assert!(read.is_ok(), "{}", shown(&read));
}

/// An acknowledgement from a host that is not a member opens nothing: the
/// fence still waits for the repair.
#[tokio::test]
async fn an_acknowledgement_from_a_non_member_does_not_open_the_fence() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_table(&state, &auth).await;
    // With no ring, no member is missing, so the state is AwaitingRepair; an
    // acknowledgement key of a stranger changes nothing.
    set_server_extensions(
        &state,
        &[(advisory_applied_key(&uuid::Uuid::from_u128(9)), "true")],
    );
    let err = require_open_transaction_fence(&state, "ks", "adv").unwrap_err();
    assert!(
        matches!(&err, CqlError::TransactionFenceClosed { reason, .. } if reason.contains("repair")),
        "{err:?}"
    );
}

/// A client cannot open the fence or forge a node's acknowledgement, on
/// CREATE or on ALTER; the statement changes nothing.
#[tokio::test]
async fn a_client_cannot_set_the_server_only_fence_extensions() {
    let (state, _dir) = setup();
    let auth = dev_auth();
    advisory_table(&state, &auth).await;
    let forged_ack = advisory_applied_key(&uuid::Uuid::from_u128(1));
    for cql in [
        "ALTER TABLE ks.adv WITH extensions = {'transaction.fence': 'open'}".to_string(),
        "ALTER TABLE ks.adv WITH extensions = {'Transaction.Fence': 'open'}".to_string(),
        format!("ALTER TABLE ks.adv WITH extensions = {{'{forged_ack}': 'true'}}"),
        "CREATE TABLE ks.forged (k text PRIMARY KEY) WITH extensions = \
         {'transaction.advisory': 'true', 'transaction.fence': 'open'}"
            .to_string(),
    ] {
        let refused = run(&state, &auth, &cql).await;
        assert!(
            matches!(&refused, Err(CqlError::Invalid(m)) if m.contains("set only by the server")),
            "{cql}: {}",
            shown(&refused)
        );
    }
    let snap = state.schema.snapshot();
    let adv = &snap.tables[&("ks".to_string(), "adv".to_string())];
    assert!(!adv.extensions.contains_key(TRANSACTION_FENCE_EXTENSION));
    assert!(!adv.extensions.contains_key(&forged_ack));
    assert!(!snap
        .tables
        .contains_key(&("ks".to_string(), "forged".to_string())));
}

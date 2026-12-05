//! A CQL `BEGIN … COMMIT` that read a row must be validated against its read set
//! (t_45a5ff18).
//!
//! PR #705 stages reads from `route_in_transaction` but nothing ever validates
//! them, so `AccordTransactionCommitter` falls through to the trait default,
//! which refuses a NON-EMPTY read set **unconditionally** — not "when a row
//! changed". The observable consequence is worse than the lost update it was
//! meant to prevent: every read-then-write CQL transaction now fails, including
//! one nothing else touched.
//!
//! The contract is the one the Postgres front-end already has
//! (`commit_postgres`, `ferrosa-cluster/src/accord/transaction_commit.rs`) and
//! the one `specs/in-process/repro/cql-conditional-multi-row-probe` measures
//! live in its cases I, J and K:
//!
//! - J: nothing touched the row we read  -> COMMIT succeeds, reads returned;
//! - I: the row we read changed          -> REFUSED, retryably;
//! - K (Postgres only): described in the reproducer as "a DIFFERENT row we
//!   read". It does NOT apply here: a row-granular CQL read registers one row,
//!   so a write to a different row must commit. See the note on the test.
//!
//! Harness: a sole-replica `AccordTransactionCommitter` (the coordinator is the
//! only replica, so every send is a self-send the driver never makes) over a
//! real `AccordStateMachine`. Same fixture the Postgres commit-path tests use.

use std::sync::Arc;

use std::collections::HashMap;

use ferrosa_cluster::accord::apply::{
    ApplyError, ApplyMutation, RowReadError, StorageApplier, StorageReader,
};
use ferrosa_cluster::accord::handlers::AccordState;
use ferrosa_cluster::accord::state_machine::AccordStateMachine;
use ferrosa_cluster::accord::transaction_commit::{AccordTransactionCommitter, ReplicaResolver};
use ferrosa_cluster::accord::transport::AccordTransport;
use ferrosa_common::accord::HybridLogicalClock;
use ferrosa_storage::accord::sync_writer::MockSyncWriter;
use ferrosa_storage::accord::{
    CommitOutcome, StagedAccordWriteSet, StagedAccordWriteSetBuilder, TransactionCommitter,
    TransactionRead, TransactionWrite,
};
use uuid::Uuid;

struct RecordingApplier;

impl StorageApplier for RecordingApplier {
    fn apply(
        &self,
        _txn_id: ferrosa_common::TxnId,
        _mutation: ApplyMutation,
    ) -> Result<(), ApplyError> {
        Ok(())
    }
}

/// Serves seeded rows and records the timestamp each read was asked at, so a
/// test can say WHICH state COMMIT read back.
#[derive(Default)]
struct SeededRows {
    rows: HashMap<Vec<u8>, Vec<u8>>,
    asked_at: parking_lot::Mutex<Vec<ferrosa_common::accord::Timestamp>>,
}

impl StorageReader for SeededRows {
    fn read_row_at(
        &self,
        _keyspace: &str,
        _table: &str,
        key: &[u8],
        t: ferrosa_common::accord::Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        self.asked_at.lock().push(t);
        Ok(self.rows.get(key).cloned())
    }

    fn read_clustering_row_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        _clustering: &[u8],
        t: ferrosa_common::accord::Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        self.read_row_at(keyspace, table, key, t)
    }
}

/// No reachable peers: this node is the sole replica, so the whole commit runs
/// locally.
struct NoPeersTransport;

#[async_trait::async_trait]
impl AccordTransport for NoPeersTransport {
    async fn send(
        &self,
        _host: Uuid,
        _msg: ferrosa_net::message::Message,
        _lane: ferrosa_net::codec::Lane,
    ) -> ferrosa_net::error::Result<ferrosa_net::message::Message> {
        Err(ferrosa_net::error::NetError::Timeout("no peers".into()))
    }
}

const HOST: Uuid = Uuid::from_u128(0xC0FFEE);

fn node_id_of(uuid: Uuid) -> u64 {
    u64::from_be_bytes(uuid.as_bytes()[..8].try_into().expect("uuid 16 bytes"))
}

fn committer() -> AccordTransactionCommitter {
    bare_committer(HOST).with_row_reader(Arc::new(SeededRows::default()))
}

/// The fixture with no row reader, whose keys `replica` owns.
fn bare_committer(replica: Uuid) -> AccordTransactionCommitter {
    let node_id = node_id_of(HOST);
    let clock = Arc::new(HybridLogicalClock::new(node_id, 0));
    let applier: Arc<dyn StorageApplier> = Arc::new(RecordingApplier);
    let state: AccordState = Arc::new(parking_lot::Mutex::new(AccordStateMachine::with_applier(
        node_id,
        Arc::new(MockSyncWriter::new()),
        applier.clone(),
    )));
    let resolve: ReplicaResolver = Arc::new(move |_ks: &str, _key: &[u8]| Some(vec![replica]));
    AccordTransactionCommitter::new(node_id, clock, Arc::new(NoPeersTransport), applier, resolve)
        .with_local_accord_state(state)
}

fn writes() -> StagedAccordWriteSet {
    let mut builder = StagedAccordWriteSetBuilder::with_threshold_bytes(u64::MAX);
    builder
        .accept(TransactionWrite {
            keyspace: "ks".to_string(),
            key: b"row-a".to_vec(),
            mutation: vec![1, 2, 3],
        })
        .expect("stage a write");
    builder.finish().expect("build the write set")
}

/// The snapshot a transaction takes at BEGIN. Epoch 0 / time 1: every commit in
/// this file is ordered after it until the test moves it.
fn snapshot() -> ferrosa_common::accord::Timestamp {
    ferrosa_common::accord::Timestamp {
        epoch: 0,
        time: 1,
        seq: 0,
        node: 0,
    }
}

fn read_of(key: &[u8]) -> TransactionRead {
    TransactionRead {
        keyspace: "ks".to_string(),
        table: "auth".to_string(),
        key: key.to_vec(),
    }
}

/// J: the row this transaction read was not touched, so the commit must SUCCEED
/// and hand the rows back.
///
/// RED as written: the committer has no `commit_with_reads`, so the trait
/// default refuses a non-empty read set outright and this reports `Err`. It
/// fails on the committer's BEHAVIOUR — the refusal — not on a missing symbol.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untouched_read_row_commits_and_returns_its_reads() {
    let committer = committer();

    let (outcome, reads) = committer
        .commit_with_reads(
            writes().to_resident().expect("resident write set"),
            vec![read_of(b"row-a")],
            Some(snapshot()),
        )
        .await
        .expect(
            "a transaction whose read row did not change must commit; the trait default \
             refuses every non-empty read set, which is the defect",
        );

    assert!(
        matches!(outcome, CommitOutcome::Committed),
        "an untouched read set must commit, got {outcome:?}"
    );
    // The row bytes are asserted by
    // `commit_returns_the_rows_the_transaction_read` and
    // `commit_returns_each_read_row_as_of_the_snapshot` below.
    let _ = reads;
}

/// I: the row this transaction read changed before COMMIT, so the commit must be
/// REFUSED — retryably, with nothing applied.
///
/// This is the defect `t_362e2e8b` measured live (case I: read `revision`, a
/// second session writes 99, the transaction's own write of 5 commits and 99 is
/// lost). A commit that validates its read set must see that write and abort.
///
/// RED as written: the committer registers the read key but has no transaction
/// snapshot to compare against, and `ReadPredicate::Always` skips the read-vote
/// phase entirely, so `SnapshotStale` is never produced and this commit
/// SUCCEEDS — the lost update, still there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_changed_read_row_is_refused() {
    // ONE cluster: the concurrent writer and the transaction share a state
    // machine, as they do on a real node. Two separate `committer()` calls would
    // each own their own Accord state, so the transaction would never see the
    // writer's key and this would pass vacuously.
    let cluster = committer();

    // The transaction's snapshot is taken at BEGIN...
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");

    // ...then a DIFFERENT writer commits the very row the transaction is about
    // to read, which is case I: the revision the transaction saw is now stale.
    let concurrent = cluster
        .commit(vec![TransactionWrite {
            keyspace: "ks".to_string(),
            key: b"row-a".to_vec(),
            mutation: vec![99],
        }])
        .await
        .expect("the concurrent writer commits");
    assert!(matches!(concurrent, CommitOutcome::Committed));

    // The transaction stages its own write and commits against its OLD snapshot.
    let (outcome, _reads) = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            Some(snapshot),
        )
        .await
        .expect("the commit must reach a decision, not error");

    assert!(
        matches!(outcome, CommitOutcome::Aborted { .. }),
        "a row that changed after this transaction read it must be refused; \
         committing here IS the lost update (t_362e2e8b case I). Got {outcome:?}"
    );
}

/// An untouched read still commits against a REAL snapshot taken from the same
/// cluster — the other half of case J, now that the snapshot is not hard-coded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_untouched_read_commits_against_a_real_snapshot() {
    let cluster = committer();
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");

    let (outcome, _reads) = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            Some(snapshot),
        )
        .await
        .expect("the commit must reach a decision");

    assert!(
        matches!(outcome, CommitOutcome::Committed),
        "a read row nothing touched must commit, got {outcome:?}"
    );
}

// ---------------------------------------------------------------------------
// The FEATURE these exist for: trust_zone needs a revision compare-and-swap.
// ---------------------------------------------------------------------------
//
// `TrustStore::commit(ChangeSet, expected_revision)` must apply its writes and
// its revision check atomically, or apply nothing. The only CQL shape for that
// is
//
//     BEGIN TRANSACTION
//     SELECT revision FROM trust_zone.zone WHERE k = 'a' IN TRANSACTION <id>
//     ... writes ...
//     COMMIT TRANSACTION <id>
//
// so the contract these tests state is the one that shape must honour. Two
// halves, and BOTH are needed before TrustStore::commit can be built:
//
//   1. the revision the transaction READ comes back from COMMIT, so the caller
//      can report `Conflict { current }` rather than guessing;
//   2. a revision that moved after the read makes COMMIT refuse, retryably,
//      with nothing applied.
//
// These are written at the committer boundary because that is the highest level
// that can be driven today: `route()` reaches a committer only through
// `SessionCore::accord_enabled()`, which requires a `WritePath::Cluster` plus a
// live peer manager and Accord clock, and no fixture in this workspace builds
// one. Lifting these to `route()` is the follow-on, and it does not change the
// contract they state.

/// The read rows must come BACK from the commit.
///
/// Was RED at 7d4fe2f53 ("got 0 rows"): `commit_with_reads` returned
/// `CommitReads::default()`, so the caller could not read the revision it
/// compared against and `TrustStore::commit` could not report
/// `Conflict { current }`. The committer now reads each row back at the
/// transaction's snapshot (CL-92); the content is asserted by
/// `commit_returns_each_read_row_as_of_the_snapshot`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_returns_the_rows_the_transaction_read() {
    let cluster = committer();
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");

    let (outcome, reads) = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a"), read_of(b"never-written")],
            Some(snapshot),
        )
        .await
        .expect("the commit must reach a decision");

    assert!(
        matches!(outcome, CommitOutcome::Committed),
        "nothing touched these rows, got {outcome:?}"
    );
    assert_eq!(
        reads.rows.len(),
        2,
        "one row per staged read, positionally aligned with the read set; \
         TrustStore::commit reads rows[0] as the revision it compared against \
         (got {} rows)",
        reads.rows.len()
    );
}

/// The revision CAS: a revision that moved after the read refuses the commit.
///
/// This is the shape `TrustStore::commit(ChangeSet, expected_revision)` needs —
/// read the revision, decide, write, and FAIL if the revision moved meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trust_zone_revision_cas_refuses_when_the_revision_moved() {
    let cluster = committer();

    // BEGIN: take the snapshot the revision is read at.
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");

    // The revision this transaction read is 'row-a'.
    // Another writer bumps it before this transaction commits.
    let bumped = cluster
        .commit(vec![TransactionWrite {
            keyspace: "trust_zone".to_string(),
            key: b"row-a".to_vec(),
            mutation: vec![2],
        }])
        .await
        .expect("the concurrent revision bump commits");
    assert!(matches!(bumped, CommitOutcome::Committed));

    // COMMIT against the snapshot that predates the bump.
    let (outcome, _reads) = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            Some(snapshot),
        )
        .await
        .expect("the commit must reach a decision, not error");

    assert!(
        matches!(outcome, CommitOutcome::Aborted { .. }),
        "the revision moved after this transaction read it, so the CAS must \
         refuse (TrustStore::commit turns this into Conflict {{ current }}); \
         committing here applies a ChangeSet against a stale revision. \
         Got {outcome:?}"
    );
}

/// CL-92, the content half: COMMIT hands back each read row as the
/// transaction READ it — at its snapshot, the revision `TrustStore::commit`
/// compared against — and `None` for a row that did not exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_returns_each_read_row_as_of_the_snapshot() {
    let rows = Arc::new(SeededRows {
        rows: HashMap::from([(b"row-a".to_vec(), b"revision-1".to_vec())]),
        ..SeededRows::default()
    });
    let cluster = bare_committer(HOST).with_row_reader(rows.clone());
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");

    let (outcome, reads) = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a"), read_of(b"never-written")],
            Some(snapshot),
        )
        .await
        .expect("the commit must reach a decision");

    assert!(matches!(outcome, CommitOutcome::Committed), "{outcome:?}");
    assert_eq!(
        reads.rows,
        vec![Some(b"revision-1".to_vec()), None],
        "rows[0] is the revision the transaction compared against; rows[1] did not exist"
    );
    assert_eq!(
        *rows.asked_at.lock(),
        vec![snapshot, snapshot],
        "the rows are read as of the transaction's snapshot"
    );
}

/// A committer that cannot read the rows back refuses a read set rather than
/// committing and returning no rows (which would claim every row absent).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_set_is_refused_when_its_rows_cannot_be_returned() {
    let cluster = bare_committer(HOST);
    let snapshot = cluster
        .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
        .await
        .expect("BEGIN takes a snapshot");
    let refused = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            Some(snapshot),
        )
        .await;
    assert!(
        refused.is_err(),
        "no reader: refuse, do not fabricate absence: {refused:?}"
    );
}

/// The rows are read from this node, so a coordinator that is not a replica of
/// a read key refuses instead of reporting the row absent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_non_replica_coordinator_refuses_rather_than_reporting_absence() {
    let elsewhere = Uuid::from_u128(0xBEEF_0000_0000_0000_0000_0000_0000_0000);
    let cluster = bare_committer(elsewhere).with_row_reader(Arc::new(SeededRows::default()));
    let refused = cluster
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            Some(snapshot()),
        )
        .await;
    let error = refused.expect_err("a non-replica cannot return the row");
    assert!(error.reason.contains("not a replica"), "{error}");
}

/// A read set with no snapshot is refused: without one the state machine skips
/// the read check, which commits the lost update.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_set_without_a_snapshot_is_refused() {
    let refused = committer()
        .commit_with_reads(
            writes().to_resident().expect("resident"),
            vec![read_of(b"row-a")],
            None,
        )
        .await;
    assert!(refused.is_err(), "{refused:?}");
}

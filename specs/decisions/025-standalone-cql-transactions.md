---
title: ADR-025 — Standalone nodes offer validated read-then-write CQL transactions
status: proposed
date: 2026-12-05
component: transaction-manager
executive_summary: >
  A standalone node (the Mac and deb installers run `mode = "standalone"`) refused every CQL
  COMMIT ("multi-statement transactions require cluster mode (Accord)") on main and on #708, so
  Trust Center's revision compare-and-swap (`TrustStore::commit`) could not run on a single-node
  install. Locked stakeholder decision (2026-12-05): single nodes get transactions as multi-node
  Accord clusters do. A standalone node now commits through `LocalTransactionCommitter`: a snapshot
  from the node's monotonic HLC taken under one node-wide commit lock, read-set validation against
  per-row commit marks, and the same atomic `apply_writeset` the Accord apply path uses. The
  no-snapshot refusal from #708 is unchanged.
---

# ADR-025: Standalone nodes offer validated read-then-write CQL transactions

## Status

Proposed. The product axis is **locked**:

> "single node needs transactions as do multi-node with accord." (stakeholder, 2026-12-05)

## Context

- Trust Center's `TrustStore::commit(ChangeSet, expected_revision)` needs `BEGIN; SELECT revision
  … IN TRANSACTION; writes; COMMIT` to apply atomically or refuse. Today ferrosa-memory's
  `CqlStorage` stubs it (`crates/ferrosa-memory-core/src/trust/store_cql.rs:43,658`, `COMMIT_UNAVAILABLE`,
  t_70b83093).
- Deployments: the macOS and deb installers write `[cluster] mode = "standalone"`
  (`ferrosa-installer/src/ferrosa_installer/nodeconf.py:64`). fmem-dev and the enterprise
  deployments are 3-node Accord clusters.
- `SessionCore::accord_transaction_committer()` is `None` unless the write path is
  `WritePath::Cluster` (`ferrosa-session/src/lib.rs:98-118`). On a standalone node BEGIN took no
  snapshot and COMMIT refused (`ferrosa-cql/src/router.rs` `commit_transaction`), on main and on
  #708 alike, and `route_transactional_handles_begin_rollback_and_fails_commit_in_standalone` pinned
  that refusal.
- #708 adds the Accord snapshot (`begin_postgres_snapshot` at BEGIN, `SnapshotStale` at PreAccept)
  and the refusal of a read set without a snapshot (`session.rs` `commit`). Its unit test
  `cql_txn_commit_returns_staged_reads_rows` was red only because it drove `CqlTransaction`
  directly without taking a snapshot.

## Decision

1. **Standalone COMMIT goes through `LocalTransactionCommitter`**
   (`ferrosa-cluster/src/accord/local_commit.rs`). The router picks it in `node_committer` when the
   live write path is `WritePath::Direct`. Accord is preferred whenever it is offered. Pair and
   unavailable modes still refuse.
2. **One history per node.** `LocalCommitState` lives in the node-wide `TransactionRegistry`, so
   every connection validates against the same marks.
3. **Snapshot under the commit lock.** BEGIN takes `clock.now()` while holding the commit lock, so
   every commit ordered before the snapshot has fully applied.
4. **Validation.** At COMMIT, under the lock, a read key whose `(keyspace, partition key)` mark is
   later than the snapshot refuses with `Aborted` ("nothing was applied, retry"). The router reports
   that as 0x2200. Otherwise the writes apply atomically at `t = clock.now()` and their marks are
   recorded.
5. **Bounded by time, not count.** A mark matters only to a transaction whose snapshot predates
   it, and no CQL transaction stays open past the registry's configured maximum timeout
   (`FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS`, default 600 s): the reaper ends it. So the index
   keeps marks newer than the horizon `now − retention`, where `retention` is that configured
   maximum, passed in when `TransactionRegistry` builds `LocalCommitState`. Every commit prunes
   the marks older than its horizon (in commit order, amortized O(1)). A snapshot older than the
   horizon is refused as stale, retryably, logged at WARN, whether or not a pruned mark concerned
   it. A pruned mark is older than every snapshot the index still accepts, so pruning can cause a
   spurious abort but never a missed one. An earlier draft capped the index at a key count and
   folded it into a floor on overflow; the OOM audit rejects a count cap as the wrong shape, and
   the transaction lifetime already gives the real bound.
6. **Mode change mid-transaction refuses.** Each snapshot records its `SnapshotOrigin`. A COMMIT
   whose committer origin differs (standalone to cluster) is a retryable `ReadConflict`.
7. **The #708 rule stays.** A read set without a snapshot is refused in `CqlTransaction::commit`
   and again inside `LocalTransactionCommitter`.

## Alternatives rejected

- **Single-node installs offer no CQL transactions.** Rejected by the stakeholder.
- **Run single-node installs as a one-node Raft/Accord cluster.** This is an installer and
  deployment change with formation and port implications. It is also not what "standalone" means
  to existing installs.
- **Validate by cell write-time in storage.** A plain write whose timestamp was assigned before
  validation but that applied after it would be overwritten unseen. That is a silent lost update.
- **Commit unvalidated on standalone.** This is the lost update itself (t_362e2e8b).

## Consequences and required controls

- The guarantee matches the Accord path: **transactions are validated against other committed
  transactions**. A NON-transactional plain write to a row a transaction read is not in either
  history: plain cluster writes go through `ClusterCoordinator`, not Accord, and plain standalone
  writes go straight to the engine. Trust tables are written only through `TrustStore::commit`, so
  Trust Center is covered. The general gap is FMEA CL-90 and is tracked on the board.
- Both committers return `CommitReads` rows, one per staged read, as of the transaction's snapshot:
  the value it compared against (FMEA CL-92, fixed). A row that cannot be read back refuses the
  commit; it is never reported absent. The CQL router still acks COMMIT with void, so a CQL client
  reads the revision from the in-transaction SELECT, which a successful COMMIT proves current.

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

8. **Reads are validated against the data, plain writes included (CL-90).** Stakeholder decision
   (2026-12-05): option (c). At COMMIT, for each read row, the committer reads the row's newest
   stored write timestamp and refuses (`ReadConflict` 0x2200, nothing applied) when it is newer
   than the snapshot, or inside the skew margin of it. Plain writes stay plain: no commit marks, no
   Accord routing. The Lean proof showed the data check alone is not enough
   (`Ferrosa.Accord.CommitValidation.lateWrite_not_serializable`): a plain write stamped at or
   below the snapshot, or between snapshot and commit, that lands after the read passes the check
   and is ordered before a transaction that never saw it. So a per-row timestamp watermark (a
   CockroachDB-style timestamp cache, `ferrosa_storage::row_watermark`) is part of the design:
   - **ReadReg**: a transactional SELECT raises its row's watermark to the snapshot before it reads;
   - **ValReg**: COMMIT raises each read row's watermark to the commit timestamp before it checks;
   - a plain write stamped at or below its row's watermark is refused before the commit log.
   A write between admission and memtable insert is counted per bucket; a raise that finds one in
   flight cannot prove the write saw it, so the read is recorded unvalidated (COMMIT refuses beside
   a write) or the commit refuses. A row whose newest write cannot be read refuses. With these
   rules every history is strictly serializable in commit-timestamp order, plain writes at their
   stored timestamps: **`Ferrosa.Accord.CommitValidation.commit_validation_strictly_serializable`**
   (`specs/lean4`), under the named premises that timestamps respect real time and are distinct.
   - **Skew margin (decided 2026-12-05).** `STANDALONE_SKEW_MARGIN_US = 1`, confirmed by the
     stakeholder. The HLC max drift bounds how far the
     snapshot clock can lead the cell-timestamp clock. On a standalone node both are the host's
     wall clock (the HLC merges no remote timestamp), and both are truncated to microseconds, so
     the bound is one truncation step. A stored write within it refuses retryably and logs at
     WARN. A cluster compares stamps from different hosts and needs its HLC max drift instead.
   - **`USING TIMESTAMP`.** The simplest correct rule turned out to be the watermark itself: a
     backdated plain write (client `USING TIMESTAMP` at or below the watermark) is refused on every
     row a transaction has read since the node started. No table flag is needed, and rows no
     transaction read are untouched.
   - **Bounded memory.** 1024 buckets per registered table (12 KiB), fixed; a collision only raises
     a watermark (a spurious, retryable refusal). The commit marks of point 5 stay beside the data
     check: they cover transactional conflicts without a storage read.
   - **Residual.** Watermarks are in memory. After a restart a backdated `USING TIMESTAMP` write to a
     row read before the restart is not refused, which breaks the real-time premise for that write.
     Server-stamped writes are unaffected. A table carrying the advisory (point 10) is floored at
     boot, which closes this for it; others keep the residual (t_0ed46dd2).
   - **Cluster.** Point 10.

9. **COMMIT returns its read rows over the CQL wire (CL-92).** A COMMIT whose transaction staged
   reads answers with one ROWS result (keyspace `system`, table `transaction_reads`) spanning
   every table read: `[read] int` (position in the read set), `keyspace text`, `table text`,
   `[json] text` (the row decoded with its table's schema, the `SELECT JSON` shape; one row per
   stored clustering row; null when the row was absent at the snapshot). A JSON column is what lets
   one result carry rows of different tables. Compatibility: a write-only COMMIT still answers
   void, so existing clients that only write see no change; a client that read inside the
   transaction gets ROWS where it got void, which drivers accept for any statement. A read-count
   mismatch or an undecodable row fails loud.

10. **Cluster half of CL-90: QUORUM writes under a "transactional table" advisory.**
    Stakeholder decision (2026-12-05): option 1 plus a cluster-wide advisory. Proof:
    **`Ferrosa.Accord.CommitValidationCluster.cluster_commit_validation_strictly_serializable`**
    (`specs/lean4`). It applies the single-copy rules (ReadReg, ValReg, Check) on every replica
    a read or a validation asked, adds ReadCheck (a read that returned a write stamped after the
    snapshot dooms its transaction) and the advisory premise (every write to a read key landed
    on, and was acknowledged by, a quorum), and quorum intersection gives the visibility law.
    `oneWrite_not_serializable` is the counterexample: a write acknowledged at `ONE` by a replica
    neither the read nor the validation asked breaks no per-replica rule, yet the history has no
    serial order. `Run.toVisRun` shows the standalone protocol is an instance of the same law.
    - **The advisory** is the table extension `transaction.advisory = 'true'`
      (`ferrosa_common::schema::TRANSACTION_ADVISORY_EXTENSION`). It lives in the schema, so a
      cluster replicates it through Raft (`RaftOp::AlterTable` merges extensions and never
      removes one: it is sticky). Today it is set by DDL
      (`CREATE/ALTER TABLE … WITH extensions = {'transaction.advisory': 'true'}`).
    - **Enforcement, landed.** Every coordinator checks it in `route()` and in the prepared-INSERT
      fast path (`transactional_write_error`, `below_transactional_quorum` in
      `ferrosa-cql/src/router.rs`). A plain INSERT/UPDATE/DELETE/BATCH member is refused with
      `Invalid` (0x2200), nothing written, when its level need not intersect a quorum: ONE,
      LOCAL_ONE, TWO or THREE below the majority of all replicas, and every LOCAL_* level when
      the keyspace spans data centres. QUORUM, ALL, EACH_QUORUM, DC_QUORUM and SERIAL are
      admitted. An advisory table whose replication cannot be read refuses (fail closed).
    - **Watermark floor, landed; restart floor decided (2026-12-05).** When a
      node registers an advisory table (at boot, before it serves writes) or applies the advisory
      (`update_table_schema`), the table's row watermarks get a floor at the wall clock
      (`RowWatermarks::raise_floor`, seam `row_watermarks_for`/`floor_at_clock` in
      `ferrosa-storage/src/engine.rs`). A write stamped at or below it is refused: a backdated
      `USING TIMESTAMP`, a hint or an in-flight write issued before the restart or before this
      node applied the advisory cannot land under an earlier commit. On standalone this closes
      the point-8 restart residual for advisory tables (t_0ed46dd2) without persistence. The
      stakeholder confirmed the restart floor: advisory tables set their watermarks to the wall
      clock at boot, behind the `row_watermarks_for` seam.
    - **Replica copies bypass the floor.** Repair, bootstrap and streaming, and local read repair
      apply rows through `StorageEngine::write_replica_copy`, which skips the watermark check
      (`apply_partition_rows`). Without it, a row written at ONE before the advisory could never
      be copied to the replicas missing it, which makes the repair below impossible. It is sound
      because the proof needs the watermark rules only on one quorum holding each write
      (`RepairPlacement.heldQ`); a copy lands outside that quorum (`byCopy`).
    - **Rows written before the advisory are repaired to QUORUM, inside a fence** (stakeholder
      decision, 2026-12-05; t_2ad8bdb5, t_c57e6b0f). Proof:
      **`Ferrosa.Accord.CommitValidationCluster.repair_then_fence_strictly_serializable`**.
      `fenceWithoutRepair_not_serializable` is a history where every member applied the advisory
      but a pre-advisory write held by one replica is missed: the repair must be inside the
      fence. `repairAfterRead_not_serializable` is a history where the repair copies the write
      after a transaction read around it: the fence must hold the transactional READ, not only
      COMMIT. Built (`ferrosa-cluster/src/txn_fence.rs`):
      1. each node records, through Raft, that it applied a table's advisory
         (`transaction.advisory.applied.<host id> = 'true'`), reading its own applied schema, so
         the record never runs ahead of the apply. Raft exposes only the replicated index, which
         is why the record is needed;
      2. the ring member with the lowest host id drives the fence: once every member recorded the
         advisory and every member is a settled replica, it repairs every range of the table
         between every pair (first replica with each other, two rounds, both directions), and if
         the ring did not change during the repair it proposes `transaction.fence = 'open'`;
      3. a cluster transaction's SELECT of the table and its COMMIT wait (up to
         `TRANSACTION_FENCE_WAIT`, 10 s, under a driver's default request timeout) until the
         coordinator has applied that. If the table has no advisory, the first such transaction
         proposes `transaction.advisory = 'true'` through Raft and then waits behind the fence
         (stakeholder decision 2026-12-05, t_6e20e476). A failed proposal, or a fence still closed
         after the wait, fails loud with `TransactionFenceClosed` (0x2200, retryable), naming the
         condition not met; the fence keeps opening in the background. Standalone transactions
         are not fenced. A client CREATE/ALTER that sets either server-only key is refused.
      All fence state is in the Raft-replicated schema, so it survives a coordinator restart; a
      member that joins before the fence opens must record its own acknowledgement first, and a
      ring change during the repair discards it.
    - **Not yet built (open on the board).** (a) COMMIT validation and the watermark raise on a
      QUORUM of each read key's replicas, and ReadReg/ReadCheck for the transactional read on a
      cluster (t_70633d63); until then a cluster COMMIT validates only against Accord writes.

## Alternatives rejected

- **Single-node installs offer no CQL transactions.** Rejected by the stakeholder.
- **Run single-node installs as a one-node Raft/Accord cluster.** This is an installer and
  deployment change with formation and port implications. It is also not what "standalone" means
  to existing installs.
- **(a) Plain writes register commit marks** (an engine write hook on standalone, Accord routing or
  a mark visible to PreAccept on cluster). Rejected by the stakeholder (2026-12-05): it adds
  per-write state to every plain write and, on cluster, puts plain writes on the Accord path.
- **(b) Refuse plain writes to tables read in transactions.** Rejected: it breaks ordinary CQL.
- **Validate by cell write-time in storage, alone.** A plain write whose timestamp was assigned
  before validation but that applied after it would be overwritten unseen. This is why option (c)
  carries the row watermark; the proof's counterexample is exactly this history.
- **Commit unvalidated on standalone.** This is the lost update itself (t_362e2e8b).

## Consequences and required controls

- On a standalone node, transactions are validated against every writer, plain writes included
  (point 8, FMEA CL-90 standalone half).
- **Cluster half (partly landed, point 10; t_f3a9ba6a).** On a cluster a plain write acknowledged
  at `ONE` can land on a replica the commit's validation never asked
  (`oneWrite_not_serializable`). The advisory now refuses such writes at every coordinator, and
  advisory tables are floored on registration. Quorum validation, the fence and automatic
  proposal are still open (point 10).
- Both committers return `CommitReads` rows, one per staged read, as of the transaction's snapshot:
  the value it compared against (FMEA CL-92, fixed). A row that cannot be read back refuses the
  commit; it is never reported absent. The router returns them over the wire (point 9). A
  coordinator that is not a replica of a read key reads that row at QUORUM from its replicas
  (`ReplicaRowReader`, production `WritePathReplicaRowReader` over `WritePath::pk_read`, kept as
  of the snapshot by the shared `encode_partition_at`); an unreadable row is an error, and an
  unwired replica reader still refuses up front (CL-92(b), t_c399429f).

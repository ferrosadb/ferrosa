---
title: Standalone CQL read-then-write transactions
status: proposed
date: 2026-12-05
component: transaction-manager
executive_summary: >
  Validated `BEGIN; SELECT; UPDATE; COMMIT` on a standalone node (ADR-025), with the same
  no-lost-update refusal as the Accord path from #708. Includes the current and proposed flows,
  acceptance criteria mapped to tests, and a short plan. Both committers return the rows the
  transaction read (CL-92). Still owed: validating against non-transactional writers (CL-90) and
  carrying the returned rows out over the CQL wire.
---

# Standalone CQL read-then-write transactions

## Problem

Trust Center's revision CAS needs a read-then-write CQL transaction on every deployment. A
standalone node (the Mac and deb installers) refused every COMMIT. A cluster on #708 validates
reads through Accord.

## Goal / non-goals

- **Goal:** on a standalone node, BEGIN takes a real snapshot, and COMMIT validates the read set,
  refusing a stale read retryably with nothing applied.
- **Goal (CL-92):** COMMIT returns, per staged read, the row as the transaction read it (at its
  snapshot), from both committers.
- **Goal (CL-90, standalone):** validate reads against every writer, plain writes included.
- **Goal (CL-92 wire):** a COMMIT that read returns those rows as a ROWS result (ADR-025 point 9).
- **Non-goals:** the cluster half of CL-90; a quorum read for a non-replica coordinator; pair mode.

## Current state (main and #708)

```mermaid
flowchart TD
    B[BEGIN TRANSACTION] --> Q{accord_transaction_committer?}
    Q -->|Some: cluster| S[begin_postgres_snapshot]
    Q -->|None: standalone| N[no snapshot]
    S --> C1[COMMIT: Accord PreAccept validates reads]
    N --> C2[COMMIT refused: require cluster mode]
```

## Proposed state

```mermaid
flowchart TD
    B[BEGIN TRANSACTION] --> Q{node_committer}
    Q -->|Accord| SA[Accord barrier snapshot, origin Accord]
    Q -->|WritePath Direct| SL[local HLC snapshot under commit lock, origin Local]
    Q -->|pair or unavailable| NO[no snapshot]
    SA --> CA[COMMIT via AccordTransactionCommitter]
    SL --> CL[COMMIT via LocalTransactionCommitter]
    NO --> CR[COMMIT refused loudly]
    CA --> O{origin matches committer?}
    CL --> O
    O -->|no| RC[ReadConflict 0x2200, retry]
    O -->|yes| V{read mark later than snapshot?}
    V -->|yes| AB[Aborted, nothing applied, 0x2200]
    V -->|no| W[raise each read row watermark to commit ts c]
    W --> DC{newest stored write of a read row later than s minus margin, in flight, or unreadable?}
    DC -->|yes| AB2[Aborted or CommitError, nothing applied]
    DC -->|no| RD[read each read row at snapshot s]
    RD -->|read failed| RF[CommitError, nothing applied]
    RD --> AP[apply_writeset atomically, record marks]
    AP --> RR[Committed plus CommitReads rows]
```

## Standalone commit sequence

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Router
    participant L as LocalTransactionCommitter
    participant E as StorageEngine
    C->>R: BEGIN TRANSACTION
    R->>L: begin_postgres_snapshot
    L-->>R: snapshot s (taken under commit lock)
    C->>R: SELECT revision IN TRANSACTION id
    R->>E: read row (staged read key)
    C->>R: UPDATE revision IN TRANSACTION id
    C->>R: COMMIT TRANSACTION id
    R->>L: commit_with_reads(writes, reads, s)
    L->>L: lock, check marks of read keys against s
    alt a read key moved after s
        L-->>R: Aborted (nothing applied)
        R-->>C: 0x2200 retry
    else unchanged
        L->>E: read each read row as of s
        L->>E: apply_writeset at t
        L->>L: record marks at t
        L-->>R: Committed, CommitReads rows
        R-->>C: ROWS of the read rows, void when nothing was read
    end
```

## API additions

- `ferrosa_cluster::accord::local_commit::{LocalCommitState, LocalTransactionCommitter}` (marks retained for the configured max transaction timeout; see ADR-025 point 5).
- `ferrosa_cql::session::SnapshotOrigin`, plus `CqlTransaction::take_snapshot(ts, origin)` and
  `snapshot_origin()`.
- `TransactionRegistry::local_commit_state()`.
- `LocalTransactionCommitter::with_parts(applier, reader, state)` (replaces `with_applier`).
- `AccordTransactionCommitter::with_row_reader(reader)`; production wires an
  `EngineStorageReader` in `ferrosa-session`. Without one, a commit with a read set is refused.
  A coordinator that is not a replica of a read key refuses rather than reporting the row absent.
- A clean `CommitOutcome::Aborted` maps to `CqlError::ReadConflict` (0x2200) at the router.

## Acceptance criteria

| # | Criterion | Test |
|---|---|---|
| AC1 | Standalone untouched read-then-write commits, write visible | `router::tests::standalone_txn::standalone_read_then_write_transaction_commits` |
| AC2 | Standalone stale read refused 0x2200, "nothing was applied", other writer's value survives | `standalone_txn::standalone_stale_read_is_refused_and_nothing_applied` |
| AC3 | Write to another row does not refuse | `standalone_txn::standalone_write_to_another_row_does_not_refuse`, `local_commit::tests::a_write_to_a_different_row_does_not_refuse` |
| AC4 | Read set without snapshot refused (rule kept) | `session::tests::cql_txn_commit_refuses_reads_without_a_snapshot`, `local_commit::tests::a_read_set_without_a_snapshot_is_an_error_not_a_commit` |
| AC5 | Folded history refuses older snapshots | `local_commit::tests::a_folded_history_refuses_an_older_snapshot_rather_than_forgetting` |
| AC6 | Accord path unchanged | `ferrosa-cluster/tests/cql_commit_with_reads.rs` (I, J, revision CAS) |
| AC7 | Committer receives read set and snapshot, rows returned as the committer reports them | `session::tests::cql_txn_commit_returns_staged_reads_rows` |
| AC8 | Accord COMMIT returns one row per read, as of the snapshot (CL-92) | `cql_commit_with_reads::{commit_returns_the_rows_the_transaction_read, commit_returns_each_read_row_as_of_the_snapshot}` |
| AC9 | Standalone COMMIT returns one row per read, as of the snapshot (CL-92) | `local_commit::tests::standalone_commit_returns_the_rows_the_transaction_read` |
| AC11 | A plain write between SELECT and COMMIT refuses 0x2200 and survives (CL-90, standalone) | `standalone_txn::standalone_plain_write_between_select_and_commit_is_refused` |
| AC12 | A plain write stamped before the commit that lands late is refused (row watermark) | `standalone_txn::standalone_late_plain_write_stamped_before_the_commit_is_refused`, `row_watermark::tests::*` |
| AC13 | COMMIT returns the read revision over the wire; a write-only COMMIT stays void | `standalone_txn::commit_returns_the_read_revision_over_the_wire` |
| AC10 | Rows that cannot be returned refuse, never read as absent | `cql_commit_with_reads::{a_read_set_is_refused_when_its_rows_cannot_be_returned, a_non_replica_coordinator_refuses_rather_than_reporting_absence, a_read_set_without_a_snapshot_is_refused}`, `local_commit::tests::a_failed_read_back_refuses_with_nothing_applied` |

## Plan

1. **Sprint 1 (this PR):** the local committer, router selection, origin check, tests AC1–AC7, and
   ADR-025. Shippable: Trust Center's CAS works on standalone and on cluster.
2. **Sprint 2 (landed in this PR):** both committers return `CommitReads` rows, read as of the
   transaction's snapshot: under the lock before apply (local), after the Accord apply on a replica
   coordinator (cluster). `commit_returns_the_rows_the_transaction_read` is green. Follow-ons: a
   quorum read of the rows so a non-replica coordinator can answer, and encoding the rows into the
   CQL COMMIT response.
3. **Sprint 3 (standalone half landed in this PR):** cover non-transactional writers (FMEA CL-90)
   with option (c), validation against the data, plus the row watermark
   (ADR-025 point 8; proof `Ferrosa.Accord.CommitValidation.commit_validation_strictly_serializable`).
   The cluster half (ADR-025 point 10, decided 2026-12-05) is partly landed: the
   transactional-table advisory refuses below-quorum plain writes at every coordinator, advisory
   tables are floored on registration, and the protocol is proved
   (`Ferrosa.Accord.CommitValidationCluster`). Quorum validation on replicas, the fence and
   automatic proposal remain (t_f3a9ba6a).
4. **Sprint 4:** in ferrosa-memory, implement `CqlStorage::commit` on this shape and prove it
   against a standalone node and a 3-node cluster.

**Definition of done:** CI green with no waivers; the live reproducer
(`specs/in-process/repro/cql-conditional-multi-row-probe` cases I/J) passes on a standalone node and
on a 3-node cluster.

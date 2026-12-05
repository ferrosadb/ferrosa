---
title: Standalone CQL read-then-write transactions
status: proposed
date: 2026-12-05
component: transaction-manager
executive_summary: >
  Validated `BEGIN; SELECT; UPDATE; COMMIT` on a standalone node (ADR-025), with the same
  no-lost-update refusal as the Accord path from #708. Includes the current and proposed flows,
  acceptance criteria mapped to tests, and a short plan. Still owed: returning COMMIT's read rows,
  and validating against non-transactional writers.
---

# Standalone CQL read-then-write transactions

## Problem

Trust Center's revision CAS needs a read-then-write CQL transaction on every deployment. A
standalone node (the Mac and deb installers) refused every COMMIT. A cluster on #708 validates
reads through Accord.

## Goal / non-goals

- **Goal:** on a standalone node, BEGIN takes a real snapshot, and COMMIT validates the read set,
  refusing a stale read retryably with nothing applied.
- **Non-goals:** returning row bytes from COMMIT (`CommitReads`); validating against
  non-transactional writers (FMEA CL-90); pair mode.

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
    V -->|no| AP[apply_writeset atomically, record marks]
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
        L->>E: apply_writeset at t
        L->>L: record marks at t
        L-->>R: Committed
        R-->>C: void
    end
```

## API additions

- `ferrosa_cluster::accord::local_commit::{LocalCommitState, LocalTransactionCommitter, MAX_TRACKED_KEYS}`.
- `ferrosa_cql::session::SnapshotOrigin`, plus `CqlTransaction::take_snapshot(ts, origin)` and
  `snapshot_origin()`.
- `TransactionRegistry::local_commit_state()`.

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

## Plan

1. **Sprint 1 (this PR):** the local committer, router selection, origin check, tests AC1–AC7, and
   ADR-025. Shippable: Trust Center's CAS works on standalone and on cluster.
2. **Sprint 2:** return `CommitReads` rows from both committers. This turns
   `commit_returns_the_rows_the_transaction_read` green. The rows come from a storage read at commit
   `t` under the lock (local) or after the Accord apply (cluster).
3. **Sprint 3:** cover non-transactional writers (FMEA CL-90). Either plain writes register marks
   (standalone: engine write hook, cluster: route through Accord), or plain writes to tables read
   in transactions are refused by schema flag.
4. **Sprint 4:** in ferrosa-memory, implement `CqlStorage::commit` on this shape and prove it
   against a standalone node and a 3-node cluster.

**Definition of done:** CI green with no waivers; the live reproducer
(`specs/in-process/repro/cql-conditional-multi-row-probe` cases I/J) passes on a standalone node and
on a 3-node cluster.

# node3 refused Raft forever: the committed log never created its local table incarnations

- Status: fixed on `fix/raft-snapshot-refusal-repair-20261207`
- Board: t_264c39f1
- Seen on: GPU-PC 3-node `ferrosa-memory` cluster (0.40.0 / 0.40.1-nightly),
  2026-12-06 19:28 PT, rolling restart of node3
- Precedent: [`bug-node1-restart-refusal-and-stalled-lane.md`](bug-node1-restart-refusal-and-stalled-lane.md)
  (t_0a6633c5), which added the verified committed-log recovery this bug fell
  through.

## What was seen

Every start of node3 logged:

```
refusing Raft startup after persisted snapshot recovery failed
... persisted snapshot at index 37847 cannot establish replacement order for
agent_memory.cohort_definition_versions, agent_memory.cohort_definitions_by_account,
agent_memory.cohort_runs; local physical data preserved; verified committed-log
recovery failed: the committed log through LogId{term 197377, index 38100}
never creates agent_memory.cohort_definition_versions (local incarnation 5d5ab558-...),
agent_memory.cohort_definitions_by_account (local incarnation 4ab0e7c7-...),
agent_memory.cohort_runs (local incarnation e07df991-...)
```

After the refusal the controller returned without starting Raft, so the node
never registered Raft handlers. Peers logged `no handler registered
msg_type=RaftAppendEntries`, health stayed `waiting_for: consensus_runtime`,
and nothing on the node could ever change the durable facts the refusal was
derived from. The same run had started Raft normally at 12:32, so the
divergence arose during that run. Before the restart, node1's health already
showed node3's replication stalled (lag 38101).

## Root cause

Two things, one that made the state and one that made it terminal.

**How the state arose.** The engine holds a table incarnation that neither the
persisted snapshot (index 37847) nor the committed log through 38100 creates.
There are two ways a node can hold such an incarnation:

1. It applied a committed `CREATE TABLE` whose log entry it then lost. Raft log
   appends were acknowledged before a durable flush, so a shutdown can drop the
   appended tail while the engine and schema file keep its effects. PR #718
   (`fix/raft-wal-durability-20261206`) makes appends durable; this branch does
   not duplicate it.
2. It received the incarnation outside Raft. node3's journal for the same run
   shows the pair-mode schema catch-up path active (`schema catch-up to peer NOT
   confirmed ... pushing the schema to ...` at 12:36). `PairSchemaSync`
   registers a peer's tables with the peer's incarnation ids, with no Raft
   entry behind them.

Either way, nothing on the node can order the local incarnation against the
snapshot's. The t_0a6633c5 recovery folds the committed log looking for the
`CREATE` that minted the local incarnation, and correctly concludes it is not
there.

**Why it was terminal.** `recover_from_persisted_snapshot` turned that
conclusion into `Err`, and `transition_to_cluster` turned the `Err` into "no
Raft, forever". The peer repair that exists for exactly this situation (a node
that cannot honour its own state pulls a committed cut from a healthy peer:
`controller/raft_repair.rs`, `RaftRepairSnapshotRequest`) was only entered
when the recovery journal showed an apply group interrupted mid-effect. A
clean journal with an unprovable snapshot order never reached it.

## Fix

`order_against_local_incarnations` now reports *why* it could not order the
snapshot. Only one outcome is repairable: the log was read contiguously
through the committed index and never creates the local incarnation. For that
outcome, `recover_from_persisted_snapshot`:

1. journals the group `Quarantined` with the refusal as its reason
   (`RecoverySession::quarantine_unordered_startup`, via
   `RecoveryJournal::quarantine`), before anything else changes;
2. closes the `local-raft` admission fault with the same reason;
3. returns `Ok(false)` with `recovery_requires_repair()` set, adopting
   **nothing** from the stale snapshot and touching no physical data.

`transition_to_cluster` then takes the existing quarantine branch unchanged:
drain, retire the group's owners, prepare the repair with the committed target
(38100 on node3) as the minimum, and start the repair driver. The driver asks
same-DC peers advertising `CAP_RAFT_REPAIR_SNAPSHOT` for a committed cut
through at least that minimum, installs it authoritatively, purges the local
log through it, journals `SnapshotSynced`, releases admission and starts Raft
from the installed snapshot.

Because the quarantine is journalled, a restart before the repair completes
re-enters the same quarantine from the journal without re-deriving it.

The other outcomes keep the original refusal unchanged and loud: no committed
log reader, a hole in the log, an unreadable entry or committed marker, and a
state machine with no recovery journal. A hole is arguably the same durability
failure and could take the same route; it is left out of this change and
tracked as t_21fe0485.

### What the install does with the conflicting incarnations

The cut is the cluster's committed state through at least the node's committed
index, and the install treats it as authoritative:

- **The cut names the local incarnation** (the expected live case: the
  `CREATE` the node lost from its log is committed on the peers). No conflict;
  the local rows are kept.
- **The cut names another incarnation.** The local one is retired and the
  committed one registered. Rows of an incarnation the cluster does not name
  belong to no committed table; replicas of the committed incarnation's rows
  live on the peers and anti-entropy refills them.

### The "would orphan local rows" guard is unchanged

`install_repair_snapshot` refuses a cut that omits a table this node holds
rows for. This change keeps that guard exactly as it is, for this route too:

- **Absence carries no identity.** The snapshot format has no drop marker. A
  table missing from the cut may have been dropped by the cluster, or the cut
  may simply predate a `CREATE` this node applied (shape 1 above: the node
  applied an entry its log lost, and a peer's cut at the node's *committed*
  index need not reach it). Relaxing the guard would erase or orphan rows on a
  guess.
- **A conflicting incarnation is different.** It is positive evidence of what
  the cluster names for that table at the cut, and the install retires the
  local one cleanly through `unregister_table` (drop intent recorded first), so
  nothing is left for a later same-name `CREATE` to resurrect.
- **The live shape does not need it relaxed.** The three node3 tables are
  present in the stale snapshot under other ids, so they are present in any
  later committed cut unless the cluster dropped them.

If the guard fires, the preparation moves to `Failed`, admission stays closed,
the node stays a quarantined member, and the reason names the table. That is
the loud "repair impossible" discharge; the operator reseed is the way out.

### No capable peer

If no same-DC peer serves a covering cut (none advertises
`CAP_RAFT_REPAIR_SNAPSHOT`, all refuse, or none is reachable), the driver
retries with capped backoff and logs only the edges of the failing streak. The
node never starts from the stale snapshot, keeps its data, and keeps admission
closed with the reason. That is not the old refusal: the moment a capable peer
appears the repair completes without a restart.

## Spec

`specs/lean4/Ferrosa/Raft/Quarantine.lean` gains the quarantine reason
`orderUnproven snapshot committed` and section 9a with three theorems, all
`decide`-closed on the design machine:

- `an_unordered_snapshot_is_quarantined_not_adopted`: detection shuts every
  surface and adopts nothing from the snapshot.
- `a_covering_peer_repairs_an_unordered_snapshot`: the ordinary repair trace
  leaves quarantine on the delivered state.
- `an_unordered_snapshot_without_a_peer_stays_quarantined`: with no peer the
  node stays quarantined and up.

## Tests

`ferrosa-cluster/src/controller/tests.rs` builds the live shape through the
ordinary apply path: snapshot at 2 naming `smoke_ks.kv` incarnation `X`, then
`DROP kv` (3) and `CREATE kv` as `Y` (4) applied with a row acknowledged into
`Y`, while the sled log durably holds only 1..=3, committed through 3. The node
restarts on a cold engine.

- `an_unordered_local_incarnation_is_repaired_from_a_peer_cut` (RED first:
  preparation timed out because startup refused): the node prepares a repair
  with minimum 3, keeps admission closed and runs no Raft; a peer cut at 4
  (which names `Y`) completes it, the row survives, the schema names `Y`, and
  Raft starts.
- `an_unordered_local_incarnation_yields_to_the_incarnation_the_cluster_committed`:
  a cut whose entry 4 created `Z` instead retires `Y` and registers `Z`.
- `an_unordered_local_incarnation_without_a_capable_peer_stays_quarantined`:
  the driver retries against an incapable peer; no Raft, admission closed and
  naming the table, the stale snapshot file byte-identical, the row intact.

`ferrosa-cluster/src/raft/state_machine.rs`:

- `committed_log_that_never_creates_the_local_incarnation_quarantines_for_peer_repair`
  replaces the old negative control that pinned the refusal (RED first): the
  recovery returns `Ok(false)`, requires repair, closes admission naming the
  table, journals `Quarantined`, adopts nothing, keeps the row, and a second
  restart re-enters the quarantine from the journal.
- `an_unproven_order_without_a_recovery_journal_still_refuses`.
- `a_hole_in_the_committed_log_refuses_recovery` is unchanged and still passes.

## Open question

The repair asks for a cut through the node's *committed* index. If the local
incarnation came from a committed `CREATE` beyond that index (shape 1), a peer
whose current snapshot sits between the two serves a cut that predates it: the
install then retires the incarnation (if the cut names the older one) or
refuses (if the table is absent). Rows are replicated, so the first is a local
copy loss that anti-entropy refills, not a cluster loss, but it is avoidable by
asking the peer for a cut at its current applied index. That needs a request
field and a capability bit; it is tracked with the hole case in t_21fe0485.
With #718 the node no longer loses applied entries from its log, which closes
shape 1 at the source.

## Live recovery

Not part of this change. node3 is being reseeded by an operator separately.
Once nodes carry this fix (and #718), an equivalent restart quarantines and
repairs from node1/node2 instead of refusing.

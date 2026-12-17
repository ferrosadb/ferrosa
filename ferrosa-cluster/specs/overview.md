---
crate: ferrosa-cluster
status: implemented
last_updated: 2026-10-10
executive_summary: >
  The distribution layer that turns single-node ferrosa-storage engines into a
  cluster: Raft metadata consensus (openraft 0.9 fork with CheckQuorum; a PreVote
  gate exists in the fork but defaults OFF until its network transport is built),
  tunable-CL read/write coordination with write backpressure and read repair, the
  Standalone→Pair→Forming→Cluster formation state machine, Merkle anti-entropy
  repair + hinted handoff, and Accord strict-serializable transactions. Consensus
  and transaction logic are heavily *tested in-crate* on deterministic harnesses;
  external/public Jepsen validation is tracked (ferrosa-jepsen) but not yet built.
---

# ferrosa-cluster — Architecture Overview

## Purpose & boundary

Single-row replica writes encode borrowed inputs with
`pair::coordinator::encode_single_row_mutation`; local application still consumes
the original row. The helper uses the storage mutation encoder and retains its
wire format and per-mutation replay ID. This changes allocation ownership, not
consistency levels or acknowledgment semantics.

`ferrosa-cluster` is the **distribution boundary**. Below it sits
`ferrosa-storage` (a single-node engine); above it sit the query front-ends
(`ferrosa-cql`, `ferrosa-graph`, `ferrosa-sparql`, `ferrosa-flight`,
`ferrosa-session`) and the control surface (`ferrosa`, `ferrosa-ctl`). It is the
*only* place that knows how data and metadata are replicated, routed, and
reconciled across nodes.

It owns five concerns that share a token ring + a Raft-replicated metadata state
machine but are otherwise loosely coupled:

1. **Metadata consensus** — strongly-consistent DDL/membership/tokens via Raft.
2. **Data-path coordination** — eventually-consistent, tunable-CL reads/writes.
3. **Formation** — bringing nodes from standalone to a quorum-backed cluster.
4. **Anti-entropy** — Merkle repair + hinted handoff to converge replicas.
5. **Transactions** — Accord for strict-serializable multi-key / LWT operations.

Raft command apply stages metadata in an owned blocking job together with physical
schema effects and system-table writes. A retained handle fences later trait
calls across cancellation; completed state and applied indexes publish in order.
Committed local Schema/Engine effect failures and projection failures propagate
through that job and prevent publishing its metadata/index. Ordinary command
rejection remains non-fatal. For DROP, only directory cleanup after durable
intents and checked writer/registry retirement is a typed statement refusal.
Pre-retirement intent or persistence failures remain hard faults; the original
physical table can still be live, so its index must not advance. A CREATE whose
registration the node refuses (`register_table`: an unremovable same-name
directory, `EACCES`, a mount point) and an ALTER of a table its engine holds no
registration for are the same class — committed metadata plus a refused
statement, not a log this node could not apply. `ApplyError::fences_replica`
classifies every variant explicitly; a latch means the durable bytes are
untrustworthy, never that a statement was refused. The process-local failure latch
prevents later snapshots or successful apply results. A failed persisted restore
retains the previous Raft metadata and refuses consensus startup/readiness,
preserving its files rather than adopting a purge point on a failed restore.
This is not a rollback of already visible physical effects or automatic recovery.
Snapshot file publication and network agreement deadlines are separate
boundaries.

Physical retirement also owns the actual OpenRaft SM loop lifetime, independently
of Core's shutdown join. A sealed start/publication registry waits for that owner
and every retained blocking job, then verifies applied coverage of durable
commitment before Pair takes authority. Snapshot completion advances that coverage;
orphaned job panics retain failure even if an async lease share survives unwind.
Public retirement operations use a nonblocking operation permit before phase one.
Intent-only/legacy dissolution records refuse standalone/Pair restart authority;
`retirement_complete` is persisted only after the drain and final mode check.
These guards add no per-entry fsync and do not implement automatic failed-apply
repair or prove legacy/mixed-version peer receipts.

## Module map

| Module | Responsibility |
|--------|----------------|
| `raft/` | openraft type config, `FerrosStateMachine`/`RaftState`, `SledLogStore` (log appends and vote saves report durability from the `raft-log-flush` thread, off the Raft core loop; CL-95. That thread is the log's only writer: appends are staged in memory and readable at once, and the core never waits for sled's flush lock; CL-105), network, handlers, `election_guard`, `snapshot_pusher`, `snapshot_transport`, `multi_dc_apply`, `group_id` |
| `coordinator/` | `ClusterCoordinator`: `write`, `read`, `batch` (batchlog), `cl_routing`, `truncate`, streaming range reads (`range_read_stream`, `stream_*`) |
| `consistency.rs` | `ConsistencyLevel` enum, `block_for`/`block_for_dc`, wire + string codecs |
| `controller/` | `ModeController`, `ClusterStateHolder`, `bootstrap/` 8-phase pipeline, `membership` (`MembershipChanger`), `cluster_rejoin`, `invite`, `operator`, `peer_*` |
| `mode.rs` | `DeploymentMode` enum + transition rules |
| `ring/` | `TokenRing`, SimpleStrategy + NetworkTopologyStrategy replica selection (per-request NTS lookup allocates only its result) |
| `pair/` | two-node primary/secondary coordination, switchover, catch-up |
| `rebalance.rs` | token-skew rebalancing with data streaming |
| `repair/` | Merkle trees, repair coordinator/executor, scheduler, quarantine→refill trigger, RPC, cluster view |
| `hints/` | per-peer hint segments, delivery/replay, CRC + crash recovery |
| `accord/` | EPaxos-family transactions: coordinator, state machine, bounded decided-txn record (`finalized.rs`, CL-36), recovery, dep-wait, cross-shard/DC, electorate, durability, deterministic test cluster |
| `state.rs` | `SingleNodeClusterState` / `PairClusterState` / `RaftClusterState` |
| `write_path.rs`, `raft_forward.rs`, `raft_forward_codec.rs`, `raft_forward_encoding.rs`, `ddl_path.rs`, `index_coordination.rs`, `streaming/`, `system_table_*` | write routing, leader forwarding (incl. the Cap'n Proto frame for the forwarded schema/membership `RaftCommand`), DDL routing, index build coordination, SSTable streaming, system-table persistence |

## Data flow (summary)

**Tunable-CL write.** A front-end calls `ClusterCoordinator::coordinate_write*`.
The coordinator acquires a `write_semaphore` permit (cap 128, backpressure),
resolves replicas from the `TokenRing`, computes the ack threshold
`cl.block_for(rf)`, writes locally and fans out to remotes, and returns once the
threshold is met. The local write runs inline on the async task when it avoids
known fsync and rotation waits (periodic commit-log sync, no observers, room in
the commit-log segment) and on the `coordinator-local-write` blocking pool
otherwise; both are counted as the same local acknowledgment. Failed replicas get hints; post-quorum stragglers are drained in
one of the coordinator's long-lived drainer shards (`post_quorum_drainer.rs`).
Remote replica writes are futures polled by the coordinator's own task
(`ReplicaFanOut`), not a spawned task each, and the writes still pending at the
client's answer go to a drainer shard: a write spawns no task (t_893c8af8,
CL-98). If the coordinator's future is dropped before the threshold is met,
the fan-out hands its unfinished writes to the drainer, which hints the ones
that fail, and a panic in one replica's write counts as that replica not
acknowledging. `coordinate_all_serving_write` (TRUNCATE markers)
still spawns a task per remote node. See [data-flow.md](data-flow.md).

**Tunable-CL read.** `coordinate_read*` issues one full read + (block_for − 1)
digest reads, then resolves. Every digest (`raft::handlers::read_digest`) is taken
over the partition without data past the table's purge horizon, so replicas that
purged tombstones or expired TTL data at different times still agree (CL-80). On
digest mismatch it fail-loud re-fetches the newest
copy and repairs stale replicas inline. Each target is sent the merged partition
without what it could drop on its own: elements past grace and older than
everything live its own response holds (`compaction::purge::repair_guard`). A
replica whose digest matched shares the full read's guard, and a sliced read caps
every guard at the merged partition deletion (CL-81, Lean
`Tombstone.repair_converges_every_replica_to_the_merged_answer`). A remote whole-partition full read to a peer
advertising `CAP_PURGED_READ` is a `PurgedReadRequest`: the replica answers without what its own compaction
would drop and reports the newest timestamp it left out, and on a digest mismatch the coordinator keeps that
answer only when the timestamp is below every refetched replica's guard, otherwise it reads the replica again
in full (CL-82, Lean `Tombstone.a_stripped_version_below_every_other_guard_leaves_the_read_unchanged`). On a corrupt local SSTable it fails over
to a healthy replica and enqueues a background anti-entropy refill. Remote
single-partition reads that are unbounded (`row_limit = 0`, no exact clustering
key) page on `Lane::Bulk`; bounded and exact reads remain on `Lane::Data`. This
isolates long wide-partition scans from write coordination, which also uses the
Data lane (t_82052066).

**Range read.** The public write-path range-read surface is streaming-first:
projected scans use `range_read_projected_stream_all_from` /
`range_read_projected_stream_all_with`, and the old `Vec<Partition>`-returning
`range_read_projected` wrapper has been removed so projected scans cannot drift
back to local-only materialization.

NetworkTopologyStrategy scans and COUNT retain the configured per-DC RF map.
NTS point/index reads, writes and streaming ranges share CL role eligibility
and canonicalize targets by physical host UUID before quorum accounting.
Conflicting DC labels within a selected replica scope invalidate that scope;
filtering never reduces the configured RF denominator.
A pinned ring snapshot supplies distinct eligible replica identities for each
token ownership scope; every scope must meet the shared consistency predicate
before a scan is exposed. QUORUM needs the origin replica majority plus replica
majorities in a strict majority of configured DCs; LOCAL_QUORUM uses only the
origin DC, and EACH_QUORUM requires each configured DC. Unavailable DCs never
shrink these denominators. Accepted sources still use the bounded fragment merge,
and interruption of any selected source fails the scan rather than returning a
successful partial result. Legacy scalar-RF calls retain SimpleStrategy behavior, preserve the configured RF
denominator, and refuse EACH_QUORUM or ambiguous multi-DC local scopes.

**Keyed index read (t_430c4188).** `coordinate_index_read_in_partition`
serves `WHERE <full partition key> AND <indexed_col> = ?`: it resolves the
partition's replicas from the ring under the keyspace strategy and sends each an
`IndexReadInPartitionRequest` (`0x66`/`0x67`); the replica consults its
secondary index restricted to that partition and point-reads only the matching
rows (O(matching rows), never O(partition rows)). Results merge per token;
the coordinator returns once the requested consistency level has received enough
successful replica responses (t_2f174c97). Failures never count toward that
threshold, and an unmet threshold returns `ReadTimeout`. Exposed as
`WritePath::index_read_in_partition` (Direct/Pair resolve locally). Unlike
`coordinate_index_read`, this never fans out to the whole ring.

**Global index stream.** `coordinate_index_read_stream` reuses the bounded Bulk
stream framing for high-cardinality secondary-index lookups. Each replica
visits postings incrementally and the coordinator forwards bounded partitions;
the coordinator retains one head per node and deduplicates adjacent row
identities in row order. It initializes every source before yielding its first
row, allowing a bounded cold readiness probe to observe an initially stale peer.
`ddl_path::build_replicated_index` is also callable by graph first-access setup,
so automatic scalar indexes share the replicated-DDL storage wiring.

**Full-text scatter-gather.** `coordinate_fulltext_search` fans an `fts_match`
index lookup out to every node — its hits span all token ranges (there is no
partition key) — running each node's local FTI via a `FulltextSearchRequest` RPC
and unioning/de-duping the matching keys. Partial failures degrade only if every
node fails; if at least one node completes, the union is returned even when it is
empty, so transient remote stream faults do not convert legitimate no-hit queries
into errors. Routed through `WritePath::fulltext_search` (Direct/Pair resolve
locally). Fixes the coordinator-local non-determinism of BUG-F-007.

**DDL / membership.** Mutations are wrapped as `RaftOp`, proposed via
`raft.client_write` (forwarded to the leader if needed via `raft_forward`),
committed, and applied deterministically into `RaftState` on every node. DROP
INDEX also calls `StorageEngine::drop_index` in Direct, pair, and Raft apply
paths so live `TableStore`/index-tracker state follows the replicated schema.

**Accord transaction.** `AccordCoordinator` runs PreAccept → (fast path or Accept)
→ Commit → Apply across the participating shards, dep-waiting on conflicting
transactions before applying to storage at the agreed HLC timestamp. On the
slow path, each AcceptOK reports the replica's effective dependencies, including
conflicts observed locally after PreAccept; the coordinator carries the accepted
quorum's dependency union into Commit so Accept cannot erase a newly observed
ordering edge. Apply fanout to remote replicas runs concurrently with the
coordinator's local dependency wait, while success still requires both local
`Applied` and the per-shard remote quorum. LWT read-votes return as soon as F+1 matching votes decide, so an
unavailable minority does not hold a completed quorum open. PostgreSQL snapshot
barriers rely on their committed slow quorum and the serving replica's local
dependency/apply check, without remote read-vote fanout. That check decides on
evidence of progress - the dependency set, each dependency's phase, and the
engine's completion watermark - with its bound a no-progress backstop rather
than a total wait budget (CL-63). The coordinator protocol runs on its own
task, detached from the caller's future, so a caller that times out or
disconnects after the local commit cannot strand the transaction half-committed
(CL-93); a coordinator crash still can, because recovery is not wired. See
[data-flow.md](data-flow.md).

## Key invariants

1. **CL is an ack/digest threshold, never a fake success.** Writes return only
   after `cl.block_for(rf)` acks; reads return only after `block_for` matching
   digests. A read that cannot resolve a digest mismatch returns `ReadTimeout`,
   not stale data.
2. **Raft serves only metadata.** Schema, membership, tokens, and cluster config
   flow through Raft; user data does not. This keeps the Raft log small and
   apply-fast, and is why write backpressure (`WRITE_CONCURRENCY_LIMIT = 128`)
   protects Raft heartbeats from data-path saturation.
3. **Repair never silently picks a winner.** Equal-timestamp content divergence is
   recorded as a timestamp tie and surfaced, not auto-resolved.
4. **Corruption is loud.** Corrupt SSTables fail over + enqueue refill; hint
   eviction sets `needs_repair` and logs ERROR; formation under-durability
   increments a counter. No path masquerades corruption as "not found".
5. **Single deterministic repair initiator per range.** Computed as a pure
   function of the ring (lowest live `host_id`), so each range is repaired once.
6. **Membership mutates four stores atomically.** `MembershipChanger` keeps the
   Raft state machine, openraft voter set, network node-map, and peer table in
   sync; a partial change is an error, not a silent skew.
7. **Reverse dialing uses the peer's canonical endpoint.** An inbound socket's
   source port is ephemeral. When the handshake advertises an internode
   host/port, `peer_events` resolves and uses it for the reverse pool and
   `connected_peers`; only legacy peers without a usable advertisement fall back
   to the observed IP plus the local internode port.
8. **Replica read failures are not successful partial results.** Legacy range,
   secondary-index, and full-text scatter-gathers fail the request when a
   required replica errors; streaming paths propagate the replica error through
   their bounded result stream.
9. **No-write finalization releases merged dependencies.** If a replica never
   registered a txn that appears in a committed dependency set, its explicit
   empty Apply resolves that dependency and cascades parked writes. Non-empty
   Apply to an absent txn remains a failure and is never acknowledged.
10. **A degraded ring is loud, and a stuck joiner is repairable.** `replicas()`
    excludes any member that is not `Normal`, so a `Joining` token owner's
    ranges are served by other nodes. `ring_health` / `ring_data_scatter_risk`
    make that state reportable (`GET /api/cluster/ring` exposes `ring_healthy`,
    `non_normal_members`, `data_scatter_risk`), and the recovered-topology path
    resumes the Promote phase via `promote_joining_members` rather than
    skipping it on every restart. Promote touches `Joining` only: `Leaving`,
    `Decommissioned` and `Learner` are never promoted (CL-29).
11. **No replica-ownership change without verified data movement.** A
    `Joining` member becomes `Normal` only after a committed
    `RecordBootstrapComplete` (every range it will replicate pulled from every
    current replica by anti-entropy); a decommission proposes `LeaveNode` only
    after every range the node replicates reached each new owner and the
    receiver verified it. A failure leaves the node `Joining` / `Leaving` and is
    logged and counted (CL-40, CL-41). Existing `Normal` members are
    grandfathered: they need no record. `downgrade_to_pair` is accepted only
    after a node was taken down, and stops this node's Raft before pairing
    (CL-42).

12. **No hard bound on the size of data the engine accepts or returns.** A cap that
    refuses (`stream: mutation/byte budget exceeded`) or silently truncates
    (`read_range(.., 10_000)` on cold-start system tables; the 1 000-partition
    bootstrap row fallback) is gone. The only bounding structure is a **buffer**, and
    exceeding one SPILLS: the row-stream receiver stages every mutation into a
    resident buffer (`FERROSA_STREAM_RESIDENT_BUFFER_BYTES`, default 4 MiB, `0` = hold
    nothing) that spills to its staging file; the system-table loaders and the
    bootstrap row fallback stream every partition through `StorageEngine::walk_token_range`,
    one resident at a time. Resource bounds (fan-out windows, repair chunks, hint byte
    budget, peer-count maps, backoff, net lane capacities) remain and are census'd in
    the crate README (CL-56/57/58).

13. **A command that changes no schema carries the CURRENT schema version.**
    Topology (`JoinNode` / `AssignTokens` / `UpdateNodeInfo`) and data-movement
    (`SetNodeState` / `LeaveNode`) commands mint no version: the controller
    stamps them with the node's committed `Schema` version (`ForwardingProposer`,
    `controller/membership.rs`). The state machine's `schema_changed` gate keeps
    the committed version where the last real DDL put it. A restarted node
    re-adopts its persisted version through `Schema::apply_snapshot`
    (ferrosa-schema), so `system.local.schema_version` agrees with the cluster
    after a restart instead of diverging until the next DDL (t_7dda9421).

- **Ordinals never cross nodes unnamed.** A message with rows carries its
  sender's column layout, and the receiver maps by name or refuses. See
  [row-column-layout.md](row-column-layout.md).
- **Recovery never takes a table's live schema back** behind what its engine
  already holds, when the local log accounts for it (`raft/schema_floor.rs`).

## Correctness evidence (be honest)

- **What exists:** ~1050 in-crate tests, including Accord state-machine/recovery
  scenarios, property tests (ballot invariant, recovery determinism, dep-wait
  cycle detection, HLC monotonicity), simulated bank/nemesis workloads on the
  deterministic `TestCluster`, Raft election-storm and snapshot-push suites, and a
  failure-mode matrix.
- **What does NOT exist yet:** a real external/public Jepsen run. `ferrosa-jepsen`
  (multi-language CQL drivers, Firecracker/Fly chaos plane, Knossos/Elle checking)
  is an **approved but unbuilt** standalone crate
  ([../specs/todo/jepsen-e2e-test-plan.md](../specs/todo/jepsen-e2e-test-plan.md)).
- **Implication:** consensus + transaction safety is *tested deterministically*,
  not *empirically validated under real partitions, clock skew, and disk faults.*
  This is the crate's headline FMEA gap — see [fmea.md](fmea.md).

## Position in the dependency graph

**Calls** `ferrosa-cdc`, `ferrosa-common`, `ferrosa-index`, `ferrosa-net`,
`ferrosa-schema`, `ferrosa-sstable`, `ferrosa-storage`.

**Called by** `ferrosa`, `ferrosa-cql`, `ferrosa-ctl`, `ferrosa-flight`,
`ferrosa-graph`, `ferrosa-session`, `ferrosa-sparql`.

It is a hub crate: a wide fan-in of front-ends depend on its coordinator/consensus
API, so its public surface (CL semantics, `ModeController`, `MembershipChanger`,
repair) changes ripple broadly. See the [root crate index](../../specs/crates.md).

### Cell payload boundary

Raft cell DTOs carry `CellBytes` and serialize the same byte sequence as
the former owned vector. Frozen legacy-format tests cover this boundary; replay
identities and digest ordering are unchanged.


### PostgreSQL table incarnation isolation (2026-10-26)

PostgreSQL replica apply acquires each MVCC observer's lifecycle lease before preparing row images and retains the leases through the complete atomic storage batch and publication. Stale table UUIDs reject the whole batch before any storage effect; a fresh applier also rejects replay into a replacement incarnation. Schema/storage reconciliation uses synchronous lifecycle write fences with the lifecycle fence acquired before registry/storage locks; no guard spans an await. PostgreSQL metadata without incarnation UUIDs requires explicit upgrade handling and is refused by the new observer.

Installed Raft snapshots retire physical rows when authoritative incoming schema names a different UUID, then install the replacement; storage/schema reconciliation errors propagate instead of reporting a successful snapshot. Direct DDL and pair catch-up retain one write fence across registry and storage transitions. The all-serving TRUNCATE fan-out is a separate raw-marker path and is not covered by the MVCC observer lease.

Storage schemas now persist the authoritative UUID in the reserved `ferrosa.table_id` extension (overwriting caller-supplied values). Restore prefers that provenance, with the local schema registry supplying legacy provenance when available. Unidentified data or malformed UUID metadata is refused before any table is retired; recoverable data is preserved for explicit repair. Empty registrations without UUID metadata can adopt the incoming schema.

Persisted startup snapshots do not establish ordering against a different local
physical UUID. The startup path validates all incoming table bindings and refuses
replacement before any retirement, preserving newer durable rows and the original
snapshot for verified committed-log recovery. It reuses the existing validation
pass without another decode, state copy or per-apply fsync. This guard is distinct
from reconstructing the committed target and from automatic failure repair.

## Single-row COUNT pushdown

The single-row liveness-count route follows the same consistency/replication selection as range reads. When the selected read needs no remote replica it invokes the exact local metadata counter; otherwise it counts the existing consistency-merged partition stream and applies row visibility. Remote errors propagate; they never become a local-only or zero count. Remote reconciliation can still decode payloads: the metadata-only optimization applies to the local route.


Pair authority is durable in `pair-authority.json` from initial pairing onward,
with peer identities, owner and monotonic generation. Every known pair member
restarts with client writes and DDL fenced; UUID ordering is only initial
bootstrap selection. A restarted member needs a fresh versioned handoff or
explicit operator promotion. This deliberately sacrifices automatic recovery
when offline promotion cannot be ruled out; recorded ownership alone cannot
prove a peer has not been promoted while this node was down.

Switchover requires capability `CAP_PAIR_AUTHORITY` and uses the distinct
`PairAuthority` RPC (`0x4C`): prepare a fresh receiver challenge, withdraw and
persist sender ownership, then grant the next generation. The receiver persists
before opening its writer and consumes the challenge once. Wrong peers,
malformed messages, replayed grants and legacy `RoleSwap` cannot promote.
Timeout/cancellation after withdrawal leaves the sender fenced. The same
handoff gate drains admitted writes and DDL and is retained across re-pairing.
Before the authority exchange the primary pushes its schema and requires an ack
naming the version it pushed; a `Bulk` lane that is still reconnecting has not
carried that request, so the push waits for the redial inside the switchover
timeout instead of reporting the peer unconfirmed, and a peer that never
answers still refuses the handoff.
Reconnect takes this gate before choosing or installing a role; a busy transfer
or admitted write defers reconnect without consuming operator promotion state.
Mixed-version handoff fails with an upgrade error. Replica promotion remains an
explicit operator decision requiring the previous primary to be unable to write;
partition detection never automatically promotes it. Automatic reconciliation of
two restarted peers is not implemented.


Pair singleton QUORUM defaults to a local WAL fsync before ACK. Set
`FERROSA_PAIR_QUORUM_STRICT=true` to require the surviving writable primary to
upload closed WAL and publish the PITR archive manifest before ACK when the
follower does not durably ACK. Invalid explicit values fail startup. The flag
also applies to LOCAL_QUORUM and pair batches; ONE remains local. RF2 ALL/TWO
still require a durable follower ACK. Authority and handoff fencing apply in
both modes. A configured shared S3 backend is required for the singleton strict
barrier; `file://` cannot satisfy it. No separate background-archive opt-in is
needed. Healthy follower ACKs avoid a forced S3 upload.

Strict mode conservatively retains unarchived WAL for the engine lifetime;
failed/cancelled publication cannot unpin it. Long healthy-follower periods or
archive outages can grow retained WAL and eventually trigger disk admission
limits. Strict latency includes S3 upload and manifest publication. Pair
`WritePath::write_batch` preserves its existing per-mutation application shape
while propagating caller consistency; `coordinate_batch_with` applies an atomic
local batch and requires each replicated mutation to ACK when two copies are
required. This does not provide a cross-node atomic visibility transaction.


Keyed scalar index reads now treat replica postings as candidates. Each candidate tracks its own distinct positive responders under the configured
consistency/DC certificate. Healthy certified rows use their merged payloads;
ambiguous positives obtain a canonical exact-row certificate. Both paths check
the declared predicate. Empty posting responses can
therefore invalidate stale positives after a quorum-acknowledged value change.
Fallback verification reads exactly one clustering row at a time. Healthy
positive certificates add no row-refetch RPCs; ambiguous candidates add canonical
read/repair work proportional to candidate count.
The existing point-read planner and wire shapes are unchanged.


### Direct DDL execution

`DdlPath::execute` drains required compactions asynchronously, then transfers the
operation and its pauses to a blocking job. The job applies schema and physical
storage changes under the existing lifecycle writer and retains the pauses until
completion, including after client cancellation. Paired and Raft execution retain
their existing coordination.

The synchronous `ddl_path::apply_direct` implementation is shared with CQL
authorization jobs to keep grant/revoke persistence canonical. Callers must check
authorization, run it on a blocking worker and own required compaction pauses;
physical cleanup refuses success if compactions remain active.

### Pair local I/O

Pair-mode local writes and commit-log syncs run on TaskPool blocking workers.
The admitted caller and local I/O job share the existing handoff read lease: the
worker retains admission until I/O finishes when the caller is cancelled, and a
live caller retains its share through peer ACK and the strict archive barrier.
Inbound handlers retain their existing primary apply/replicate-back and secondary
apply-only behavior; they acquire no nested handoff read lease. Cancellation
produces no successful ACK and can leave an unacknowledged local write.


### Durable snapshot file promotion

Snapshot writers coordinate through a persistent per-path writer lock. The
comparison with the stored log and membership positions and the durable rename
run under that same lock, so a delayed builder cannot overwrite a newer file.
A stale candidate synchronizes the accepted file and directory before reporting
success. Before accepting a stale candidate, complete outer-record framing is
validated with bounded read scratch rather than another payload allocation.
This framing check is not a checksum or semantic bit-rot guarantee.

Each attempt creates its own staging file and streams the existing bincode
format into it. File and parent-directory synchronization failures propagate;
failed or unwound attempts remove only their own staging file. Cancellation of
an async waiter does not cancel an already-running blocking file operation.
This file-ownership rule is separate from state-machine restore publication.


### Role projection clock and reload visibility

Role-row updates advance beyond the stored role cells and row/partition deletion
clock before writing, including after wall-clock regression. Checked exhaustion
fails the projection. The role lookup retains at most one target row and one
metadata row. Role and permission reload accepts newer cells above older partition
tombstones. This is a node-local serialized-writer rule; other schema projection
families and role-membership partition reconciliation have separate ordering rules.


### Physical projection timestamp inspection

Role deletion and permission regrant inspect physical metadata through bounded
32-row pages, including rows hidden by an older partition tombstone. The
node-local serialized writer chooses a checked successor beyond stored cells,
row deletions and partition deletions; clock ties/regression cannot resurrect a
removed role or suppress a later grant. Role deletion preflights role, grant
and owned-membership clocks before its first write. Role updates replace the
owned membership partition, then write exactly the stored parents above that
delete; a revoked parent is not retained. Keyspace, table/column, index, type and
function rows use the same checked successor and restamp all their cells and
liveness/deletion metadata. This is serialized node-local ordering, not
concurrent or cross-node timestamp arbitration. Membership reload and cleanup of
other roles that reference a dropped parent are separate concerns.


### Direct permission projection poststate

The Direct DDL path persists the complete resource permission set after both grants and partial revokes. A revoke writes the existing deletion projection only when the remaining set is empty. The existing schema lifecycle fence covers mutation and poststate lookup; no transaction rollback or new acknowledgment durability guarantee is implied.

### Group-scoped retirement

`ModeController::retire_raft_group_for_recovery` requires the exact quarantined
admission epoch and completed publication drain. The physical-worker registry
then fences only the selected group before awaiting its Core and physical owner.
Retries retain the same scope and failed-owner history. While it is fenced,
ordinary group starts/publication and global Pair retirement refuse; unrelated
group registration remains available. The returned observations are quiescence
and log-position evidence, not a storage-adoption or healthy-state receipt.
Only the retirement that fenced a group lifts it: `release_retired_log` hands
the retired owners' log handles to the repair while the fence stands, and
`finish_recovery` lifts the fence once the repair is durable.


Recovery sessions retain a durable pre-effect guard beside each Raft group directory. The guard is armed before an apply group's physical effects and settles once they all complete, so a restart after completed applies replays the un-snapshotted log tail as normal. Only a group interrupted mid-effect, or one whose apply failed or panicked, is an unsafe restart. After an unsafe restart, native startup keeps admission closed, drains that group’s actual state-machine owner, and records the retirement scope plus committed and purged bounds for repair preparation. Repeated peer discovery retains that session rather than reopening its files. Preparation alone does not authorize data installation, Core replacement, or healthy admission.

### Repair installation (t_6f2ba27a)

A prepared repair is completed by `controller/raft_repair.rs`. The design source
is `specs/lean4/Ferrosa/Raft/Quarantine.lean`.

1. **Fetch.** A driver task asks each same-DC peer advertising
   `CAP_RAFT_REPAIR_SNAPSHOT` for a committed snapshot through at least
   `max(required_snapshot_index, committed_target.index)`, so no entry this
   node may have half-applied is replayed. A peer serves only while its own
   admission admits (`raft/repair_snapshot.rs`); when its current snapshot is
   too old it triggers one and waits a bounded time. Retries back off to 30 s
   and log only the edges of a failing streak.
2. **Verify and install.** At the target index the cut's leader must match
   the target. `FerrosStateMachine::install_repair_snapshot` refuses a cut that
   omits a local table holding rows (no lost durable data; checked against the
   live schema, since the install machine starts empty), then applies it as an
   authoritative install, fsyncs `state-machine.snapshot.bin` and raises the
   durable watermark.
3. **Leave quarantine.** The local log is purged through the cut (and the purge
   point checked, since a purge can defer), the journal records `SnapshotSynced`
   (`RecoverySession::repair_installed`), the fence is lifted, the `local-raft`
   admission fault is released at the prepared epoch, and the cluster transition
   is re-driven, starting Raft from the installed snapshot.

**Second entry: an unordered startup snapshot (t_264c39f1).** When the
persisted snapshot names a table incarnation the engine does not hold, and the
committed log read contiguously through the committed index never creates the
engine's incarnation, verified committed-log recovery cannot order the two.
Startup used to refuse Raft forever. It now journals the group `Quarantined`
(`RecoverySession::quarantine_unordered_startup`, no failed index), closes the
`local-raft` admission fault, adopts nothing from the stale snapshot, and takes
the repair above. The peer cut is authoritative: a table it names with the
local incarnation keeps its rows; one it names with another incarnation
retires the local one. The orphaned-rows guard is unchanged (absence carries no
identity). A hole, an unreadable entry, no committed log, or no recovery
journal still refuses loudly. See `specs/bug-node3-unordered-snapshot-refusal.md`.

A crash before the journal write restarts quarantined and prepares again from
the larger purge point; a crash after it starts healthy. A refusal that retrying
cannot fix (orphaned local rows) moves the preparation to `Failed` and the group
stays quarantined, loudly. **Known limit:** a partially applied `DROP TABLE` is
always refused this way, because snapshots carry no drop markers; that node
needs an operator decision.

## Scored full-text search (2026-12-06)

Cluster full-text search has a scored path gated by `CAP_FULLTEXT_SCORED`
(handshake bit 12). `FulltextSearchScoredRequest`/`Response` (wire types
`0x6C`/`0x6D`) carry `(doc_key, score)` pairs; the coordinator merges replicas
by maximum score per doc key, sorts score descending with a doc-key tie-break,
and applies the global LIMIT. Peers that do not advertise the capability fail
cleanly instead of receiving an unknown message type. The legacy key-only
`fulltext_search` API and streaming path remain available.

### Standalone PostgreSQL extension registration

Pair and Raft schema projections initialize vector_extension to None.
The PostgreSQL built-in registration belongs to a standalone database and
does not change the peer wire format. Pair and cluster nodes cannot install
the extension through their DDL paths.

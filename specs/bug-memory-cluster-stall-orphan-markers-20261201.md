# Memory cluster stall: orphan eviction markers kept node2 down, and index reads did not fail over

- Status: defect 1 fixed upstream (#681), recovery tool on `fix/evicted-marker-compaction-race`; defect 2 open (t_28e42e38); defect 3 fixed upstream (b676076bc, see `bug-node1-restart-refusal-and-stalled-lane.md`)
- Board: t_114970b9
- Seen on: Ben's Mac 3-node dev cluster (`~/.ferrosa`, launchd `com.ferrosa.node1/2/3`), 2026-11-30 to 2026-12-01
- Builds: node1 `0.36.1-logrecovery-eac0546e7`, node2 and node3 `0.36.1`
- Evidence: `ferrosa-suite/handoff/memory-db-stall-20261201/` (log tails, `sample` stacks, per-table counts before and after, data-dir clones of all three nodes)

Three defects showed up together. The original stall (defect 3) led to a restart
of node2. The restart then hit defect 1, which kept node2 down. With node2 down,
defect 2 meant memory reads failed even though two healthy replicas held every row.

## Defect 1: orphan `.evicted` markers make startup refuse

### What was seen

After `launchctl kickstart -k`, node2 exited on every boot:

```
6 evicted SSTable generation(s) are neither local nor resolvable from the object store;
refusing to start and serve their tables without them:
agent_memory.lwt_v generation 1787406694506374: not in the manifest; ...
```

The six generations were `agent_memory.lwt_v` (3), `agent_memory.test_vector_blob` (1)
and `control.device_keys_by_fingerprint` (2).

### Diagnosis

The markers did not point at lost data. Each one named an input to a compaction
that had already retired it:

| table | marker written (UTC) | compaction output in the manifest |
|---|---|---|
| `agent_memory.lwt_v` | 2026-11-28 10:02:17 | `1795860130142161` (written 10:02:10) |
| `control.device_keys_by_fingerprint` | 2026-11-28 10:02:17 | `1795860130420749` (written 10:02:10) |
| `agent_memory.test_vector_blob` | 2026-11-28 10:17:18 | `1795860138604533` (written 10:02:18) |

- Every marker was written *after* the compaction output that replaced its generation.
- No object exists under any of the six generations' key prefixes in `ferrosa-memory-dev/node2/`. GC had already removed them.
- Every output is listed in node2's manifest, and its objects are present.

This is ST-114 (`ferrosa-storage/specs/fmea.md`), which also hit production on
2026-11-16/17. The 0.36 free-space evictor picked candidates from a manifest snapshot,
awaited a store HEAD per component, and then wrote `<gen>.evicted` without the
generation guard and without re-checking that the generation still existed.

- **Upload order is not the cause.** Every generation was uploaded and listed before compaction retired it.
- **The fix is upstream.** PR #681 (`e14f7aa85`, in nightlies from v2026.11.24.1942) makes the evictor hold the guard and skip a retired generation. 0.36.1 predates it.

### What was missing

#681 stops new orphan markers. A node that already holds one still cannot start, and
the boot guard is right to refuse: from the marker alone it cannot tell a retired
generation from a lost one. The earlier production incident was recovered by moving
the markers aside by hand. Nothing in the product did it.

### Fix: `ferrosa-ctl sstable reconcile-evicted`

`ferrosa_storage::evicted_reconcile` classifies every marker of a **stopped** node
against its manifest and its object-store prefix:

| verdict | condition | action |
|---|---|---|
| `Local` | `Data.db` is on disk | left alone; startup clears it |
| `Listed` | in the manifest | left alone; startup serves it remote-backed |
| `Retired` | unlisted, no object, and a newer listed generation exists in the table | moved to `<table>/quarantine/orphan-markers/`; one line appended to `eviction-audit/reconcile.jsonl` |
| `UnlistedButStored` | unlisted, but objects remain | **blocks**: the manifest lost a live generation |
| `Lost` | unlisted, nothing stored, nothing newer | **blocks**: rebuild the node from its peers |

Behaviour of the command:

- Markers are moved, never deleted.
- A blocking marker fails the run, both dry and `--apply`, and moves nothing.
- It refuses a running node (sled lock probe).
- It prints the tables to repair after the node starts.
- The boot guard is unchanged.

### Tests

- `engine_evicted_reconcile_tests.rs` drives the real startup registration (`register_evicted_sstables_remote_in`). It refuses before the reconcile and succeeds after.
  - RED against a stub plan: the findings assertion failed with the refusal precondition holding.
  - Negative control: with the stored-objects check disabled, `an_unlisted_generation_with_objects_blocks_and_nothing_moves` fails.
- `ferrosa-ctl` (`commands::evicted`) covers:
  - a dry run moves nothing;
  - `--apply` moves the marker;
  - a non-retired marker fails dry and applied;
  - a running node is refused;
  - a plain file under `raft/` (`datacenter1.recovery.lock`, seen on node2) no longer breaks the liveness probe. RED first: ENOTDIR.
- Lean: `specs/lean4/Ferrosa/Storage/EvictionMarker.lean` proves:
  - the fixed evictor and retirement each preserve the startup guard;
  - the 0.36 evictor breaks it on the incident interleaving (`the_race_leaves_a_node_that_cannot_start`);
  - the reconcile never removes the marker of a stored or listed generation;
  - with nothing blocking, the reconciled node passes the guard.

### Live recovery, 2026-12-01

1. node2's data dir was cloned to `handoff/.../node2-data-backup/`.
2. The dry run listed exactly the six markers as `Retired`, with none blocking, and `--apply` moved them.
3. node2 then needed `b676076bc` (defect 3) to start Raft, so all three nodes were rolled to v2026.12.01.0056 (0.38.4-nightly). Each node's data dir was cloned first, and node1 and node3 dry-ran with 0 orphans.
4. Anti-entropy repair on the three reconciled tables streamed **0 partitions in either direction** on all nodes, so no rows were lost.
5. Counts: the row counts of all 206 `agent_memory` and `control` tables were taken via node1 and node3 before and via all three nodes after. Every table's post-change maximum is at or above its baseline, and `knowledge_item`/`knowledge_version` are 1413/1413 on all nodes. Five tables read lower through one coordinator. Three were repaired: `mobile_control_events` (5 partitions), `typed_edges` (1) and `consolidation_requests` (8). The other two are the high-churn term indexes `document_terms` and `document_phonetic_terms`, whose maximum is above baseline; they were not repaired.

## Defect 2: a streaming index read fails when one node's lane is down

### What was seen

With node2 down, memory reads and recounts failed:

```
streaming index read: failed to fire request to 22222222-…: lane is reconnecting; retry later
```

node1 and node3 each held a full replica (RF 3 on 3 nodes).

### Root cause

`coordinate_index_read_stream` (`ferrosa-cluster/src/coordinator/range_read_stream.rs`)
fires a fragment stream at **every** remote node. It returns `Err` on the first one it
cannot fire. Range reads already try the next replica (`streaming range read: failed
to fire request, trying the next replica`); index reads do not.

### Fix (open: t_28e42e38)

Not fixed yet. The read needs the table's `ReplicationStrategy`, which
`WritePath::index_read_stream` does not carry, so the fix has to reach its seven
callers in ferrosa-cluster, ferrosa-cql, ferrosa-graph and ferrosa-sparql. With the
strategy in hand, a remote that cannot be fired is skipped only while every token
range still has a live source. Otherwise the read fails loud and names the uncovered
range. The red test, the Lean obligation and the call sites are listed on t_28e42e38.

## Defect 3: the original stall

node1 logged `lane failing repeatedly … probing the connection` for its Data lane to
node3 for about a day. Reads timed out at CL=ONE with `received=0`. node3 logged Apply
timeouts and "Apply target absent". This is defect 1 of
`bug-node1-restart-refusal-and-stalled-lane.md`: a peer that stops reading wedges the
lane, because `send_with_timeout` had no deadline on queueing. It is fixed on main by
`b676076bc` (main's port of `eac0546e7`), which node1's one-off build carried and
node2/node3 did not.

After the roll to v2026.12.01.0056, every lane reconnected within a minute of each
restart, with no `reconnecting` warnings afterwards. Draft PR #694 (CheckQuorum
step-down, pair rejoin replay) covers a different failure, a leader that never
demotes. It does not touch this lane path.

Residual: node1 logged one `accord: Apply target is absent from local state — refusing
ApplyOK` after its restart. It is tracked as t_0f067612 and was not reproduced as a stall.

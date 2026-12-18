# ferrosa-cluster

Single-row replica fan-out serializes borrowed row/key fields through
`encode_single_row_mutation`, then moves the row into the local write. It avoids
an owned temporary mutation solely for encoding and retains a distinct mutation
ID for each encoded mutation. `tests/single_row_encode.rs` checks wire bytes,
cached key tokens and the borrowed input's identity. Hex diagnostics use a
table-driven encoder while retaining the previous lowercase, padded output.

The coordinator's own replica write runs inline on the async task when it avoids
known fsync and segment-rotation waits (`write_local_replica` in `src/coordinator/write.rs`, over
`StorageEngine::try_write_inline`): periodic commit-log sync, no write observers
on the table, room in the active commit-log segment. That is the same call a
replica makes for a forwarded mutation. It goes to the `coordinator-local-write`
blocking pool, as every local write did before, when the sync strategy is batch
or group (the write waits for an fsync), when the table has observers, or when
the append would rotate the segment. Acknowledgment counting, error handling and
hints are unchanged: an inline result is counted exactly as the blocking task's
result was. Inline writes are bounded by the coordinator write semaphore
(`write_concurrency_limit`), which is acquired before the write; the blocking
pool's admission still bounds the handed-off ones. A concurrently registered
observer returns an engine-bound, single-use completion receipt: only observer
work is handed off, and the local acknowledgment waits for it. The source WAL
append and memtable insert are not repeated. The detached completion survives a
dropped coordinator handle and retains the watermark admission through dispatch.
A disk-space refresh or contended memtable shard lock can still delay the async
worker, so this is not a universal nonblocking guarantee.
`ferrosa_coordinator_local_write_inline_total` and
`ferrosa_coordinator_local_write_handoffs_total{reason}` count the two paths.
Tests: `src/coordinator/write_local_replica_tests.rs`.

The coordinator's own replica point read also runs inline when storage can
finish it from memory (`read_local_partition` in `src/coordinator/read.rs`, over
`StorageEngine::try_read_inline`): memtables, pooled SSTable readers,
memory-held indexes and cached data chunks, within a work budget. Otherwise
storage stops before the step that could wait and the read is handed off to
one of two blocking pools, so a read that needs the disk blocks only itself
(t_2aa63e9e):

- refusals that need I/O (chunk not resident, file not open, index not
  mapped, ...) go to `coordinator-local-read-io`
  (`storage.read_io_pool_threads`, default 32), which runs the full read;
- refusals that need only CPU (busy memtable partition, inline budget used
  up) go to `coordinator-local-read-cpu` (`storage.read_cpu_pool_threads`,
  default cores, at least 2). There the read runs resident-only with no budget
  and waits for memtable locks (`try_read_off_worker`), so it never queues
  behind disk reads. If it then finds it needs the disk, it moves to the I/O
  pool, counted in `ferrosa_coordinator_local_read_cpu_to_io_total{reason}`.

Pool waits are exported as `ferrosa_blocking_pool_wait_seconds_total` and
`_max` per pool. Regression: `reads_stalled_on_io_do_not_delay_cpu_refused_or_resident_reads`
(256 reads stalled on a hooked data file; a CPU-refused read and a resident
read still finish in time; RED with one shared pool).
`ferrosa_coordinator_local_read_inline_total` and
`ferrosa_coordinator_local_read_handoffs_total{reason}` count the two paths;
`ferrosa_read_scope_violations_total` counts blocking work reached inside an
inline read and must stay zero. `FERROSA_READ_INLINE=0` sends every local read
to the pool (reason `disabled`). This covers only the coordinator's local point
read: replica read handlers, range reads and read repair are unchanged. Tests:
`src/coordinator/read_local_inline_tests.rs`.

`cargo run --release -p ferrosa-cluster --example replica_scope_probe` checks
in-place replica eligibility selection for allocations, buffer retention and
release timing. This measures selection only, not complete query latency.

The live archive test `strict_pair_live_s3_ack_replays_exact_mutation` is gated
by `live-infra-tests`; credential-free PR, nightly fuzz and local mirror lanes
exclude it explicitly. It requires `FERROSA_TEST_FLY=1`, an explicitly disposable
`FERROSA_LIVE_S3_TEST_BUCKET` beginning `ferrosa-strict-verify-`,
`FERROSA_LIVE_S3_TEST_ENDPOINT`, and AWS credentials/region. It verifies two
strict ACKs, conditional manifest publication and exact remote WAL bytes before
removing its test-prefix objects. Default tests never provision cloud resources.

> The distribution layer: Raft metadata consensus (openraft), tunable-consistency
> read/write coordination, the cluster-formation state machine, anti-entropy
> repair, hinted handoff, and Accord strict-serializable transactions.

## What this crate is

`ferrosa-cluster` turns a set of single-node `ferrosa-storage` engines into a
distributed database. It owns four largely independent subsystems that share a
token ring and a Raft-replicated metadata state machine:

1. **Raft metadata consensus** (`raft/`) — schema/DDL, membership, token
   assignments, and cluster config are replicated through openraft 0.9 (a pinned
   ferrosa fork with a CheckQuorum extension; a PreVote gate also exists in the
   fork but is **disabled by default** — its network transport is unimplemented,
   see below). The state machine is in-memory `RaftState`; the log is sled-backed.
Raft command application owns its blocking schema/storage transition and ordered
system-table writes in one worker job. Dropping an async waiter retains that job;
subsequent apply/status/snapshot entry points await it before exposing the applied
index or constructing a snapshot. A worker panic, failed committed local Schema/Engine effect, or configured
system-table persistence failure poisons the state machine and returns a storage
error rather than publishing staged metadata or advancing the applied index.
The retained worker forces the commit log to disk before publication, including
with Periodic acknowledgement. Log severity does not exempt failed projections.
Shared schema/storage effects can already be visible; this is not rollback or
transactional isolation. Ordinary domain rejection remains a command error
response and does not poison the machine. Only directory-cleanup refusal after durable drop/sweep intents and checked
writer retirement plus registry removal is an ordinary DROP rejection. It stays
loud to the caller, leaves the Core usable, and a later same-name CREATE sweeps
the orphaned bytes. Creating those intents, retiring the store, or other
persistence failures remain hard storage errors: they may leave the original
physical table readable and cannot advertise a completed DROP. The typed storage
result records this phase without matching error text. This is not reader-drain
or installed-checkpoint authority. A CREATE whose registration the node refuses
(`register_table`: the same unremovable directory, `EACCES`, a mount point) is
the same class — committed metadata plus a refused statement — so the CREATE is
reported as an error while the node keeps serving; a re-issued CREATE after the
directory is usable registers the table without a restart. An ALTER of a table
this node's engine holds no registration for is refused the same way, for the
same reason: with no registration no write reaches a memtable, so no flush can
be built from a stale header. The refusals live in `ApplyError::fences_replica`,
which classifies every variant explicitly; a latch means the durable bytes are
untrustworthy (a stale per-table engine schema, an index built from a failed
rotation), never that a statement was refused. A failed persisted snapshot restore
keeps the prior Raft metadata and closes startup readiness instead of continuing
with a partially restored shared schema; the snapshot and log files are retained
for recovery. Persisted startup also refuses a different physical table UUID before
retirement: the file can lag committed DROP/CREATE and durable rows in the newer
incarnation. Installed snapshots use a separate source path. This preservation
check does not reconstruct the retained committed target or repair a failed
projection. The apply latch is currently process-local, not an automatic repair
mechanism. Snapshot-file publication has a separate per-path writer fence. A
file cannot regress behind its stored log or membership position when an older
builder finishes. Each attempt owns a unique staging file; it flushes the file,
renames it, and flushes the directory before reporting success. Cancelled async
waiters cannot make concurrent writers truncate or rename one another's staging
files.

Controller retirement separately tracks the actual state-machine owner and its
queued/running physical jobs. Core shutdown alone is not a drain. Before replacing
Raft authority with Pair, the controller seals new group starts, waits for the SM
queue and retained jobs, and checks applied coverage against persisted commitment.
Failed jobs and unresolved committed suffixes refuse the handoff. Snapshot install
progress is reported only after successful completion. These in-memory leases add
no per-entry disk I/O; they do not implement a durable failed-apply repair journal.

2. **Read/write coordination** (`coordinator/`) — fans writes and reads out to
   replicas with tunable CQL consistency-level (CL) enforcement, write
   backpressure, read repair, batchlog, and range/streaming reads.
   NTS QUORUM requires a replica majority in the origin DC and replica majorities
   in a strict majority of configured DCs; LOCAL_QUORUM requires only the origin.
   Partitions do not reduce these configured denominators. Point reads reconcile
   differing responder data before returning a quorum result.
   Configured NTS range scans and COUNT validate origin/DC quorum obligations
   for every token ownership scope against one pinned ring snapshot, then merge
   bounded replica fragments; a selected-source interruption fails the scan.
   NTS read/write targets share CL role eligibility and count each physical host
   UUID once; conflicting DC labels in a selected scope fail closed.
3. **Cluster formation** (`controller/`, `mode.rs`, `ring/`, `pair/`) — the
   `ModeController` state machine drives `Standalone → Pair → Forming → Cluster`,
   the token ring computes replicas (SimpleStrategy / NetworkTopologyStrategy),
   and pair mode gives two-node durability before a Raft quorum exists.
4. **Anti-entropy & repair** (`repair/`, `hints/`) — Merkle-tree repair sessions,
   an automatic repair scheduler, hinted handoff for transiently-down replicas,
   and a quarantine → refill trigger from the storage self-heal path.

It also implements **Accord** (`accord/`), an EPaxos-family protocol for
strict-serializable multi-key / cross-shard transactions and LWT.
During Apply, remote replica fanout runs concurrently with the coordinator's
local dependency wait. The coordinator reports success only after its local
transaction reaches `Applied` and every participating shard reaches Apply
quorum, so a locally parked dependency does not delay propagation or become an
early acknowledgement.

The Apply fan-out is **bounded on both axes**: `apply_fanout_bounded` drives the
per-replica `AccordApplyV2` sends through a `FuturesUnordered` with
`APPLY_FANOUT_WINDOW` payloads in flight, so replicas OVERLAP while the number of
resident payloads stays capped. The per-shard quorum accounting is unchanged.
Getting only one axis right is a trap this has already fallen into once: bounding
memory by sending SEQUENTIALLY made the coordinator pay the SUM of replica apply
latencies instead of the MAX, which measured as 57% of a large commit. Hence the
test asserts both — peak in-flight > 1 and <= the window. See FMEA `CL-50`.

The coordinator's own replica apply runs inside the SAME `tokio::join!` as the
remote fan-out and the local dependency wait, so the Apply phase pays
`max(local, remote)` instead of `local + remote`. It used to run serially ahead of
the fan-out (measured 889 ms at N=100 000). See FMEA `CL-51`.

A large write-set is **staged in local temp storage**: `drive_accord` pushes the
transaction's encoded mutation payloads through `ferrosa_storage::WriteSetSpill`
once they cross an 8 MiB floor and hands the driver `with_spilled_write_set`, so
the resident write-set is the KEYS (Accord's conflict ordering and the per-shard
participant set need them) plus a ~1.2 MB offset index at N=100 000 — never the
~51 MB payload bulk. The fan-out borrows each payload as a slice of the spill's mmap,
and the coordinator's own apply borrows it the same way (see below — no owned
`Vec<u8>` per entry), so a staged entry's empty `mutation` never reaches the wire and
never becomes a per-entry copy; small write-sets stay wholly resident. See FMEA
`CL-51` and `ferrosa-storage`'s `write_set_spill`.

Every conflict key the COMMIT path holds is IMMUTABLE, write-once bytes that are
read and handed through to disk — so nothing needs to OWN a second copy. The two
places that used to clone one key buffer per key now BORROW: the per-shard
participant set is carried BY POSITION, aligned with the driver's write-set
(`with_per_key_replica_sets_by_position` — the commit path resolves each key during
its single walk and so builds no keyed index), and the `PreAcceptV2` wire key list
is a borrowed `Vec<&[u8]>` serialized by `PreAcceptV2PayloadBorrowed`, whose frame is
byte-identical to the owned one. Together they take the consumer's peak from 4.05 to
3.04 key-sized buffers per conflict key, so the ratchet in
`tests/pg_commit_path_consumer_residency.rs` tightened 4 -> 3, and
`tests/pg_commit_path_key_attribution.rs` pins each site's own count (the per-key
index site at ZERO). See FMEA `CL-73`.

When the write-set is the **same for every peer** — no per-key resolver, or every
key resolving to the same replica set (the `RF == node count` shape) — the payload
is built and CAPNP-encoded ONCE (`borrowed_write_set_entries` borrows `(key, mutation)`
slices straight out of the resident write-set, or out of the spill's mmap, so not even
one clone is materialized) and the resulting frame is handed to each peer by refcount.
The Apply frame is capnproto (`encode_accord_apply_v2`), not bincode; a peer that has
not advertised `CAP_ACCORD_CAPNP` still receives the legacy bincode frame. That removes N-1 write-set copies, N-1 staged-payload re-reads and N-1
whole-frame serializations from Apply. A genuinely per-peer write-set (a token-aware
ring with `RF < node count`) still gets its OWN scoped frame and never a shared one —
sharing a frame across scopes would put a key on a peer that does not own it. The
`FERROSA_PG_COMMIT_PROFILE` fan-out line reports `frame_bytes` (the largest frame on
the wire, which is what the Data-lane wait bound is spent on) and `shared_frame`.

**Where the Apply phase's time actually goes (measured, N=1 100 000, 3-node, the
`pgbench -i` shape).** The dependency-wait bound is 10 s; the commit is ABANDONED
(`unmet=3 timeout=10s`). The `FERROSA_PG_COMMIT_PROFILE` split of the 25.4 s apply
phase, with the peer-side `accord apply_writeset attribution` lines:

| Component | Before mmap (N=1.1M) | After mmap (see below) |
|---|---|---|
| (a) coordinator frame build + serialize | **15.2 s** (`serialize_ms=15229`, bincode) | **86 ms** at N=100 000 after the capnp rewire (`serialize_ms=86.13`, **15.6x**; `frame_bytes` +22%) |
| (b) transport + peer-side frame deserialize | **~9.4 s** (`max_ack_ms=17442` minus peer apply) | unchanged (still bincode) |
| (c) peer's own local apply (decode+`apply_batch`) | **~8.0 s** (node1 7.4 s, node2 8.0 s, node3 7.6 s) | unchanged |
| per-peer payload bytes | **195 MB** (`frame_bytes=204541573`), `shared_frame=false` | unchanged |

So the peer's own local apply (~8.0 s) is BELOW the 10 s bound — it does NOT alone
make acceptance unreachable — but the peer ROUND TRIP (`(max_ack_ms)=17.4 s`) is
`transport + peer-deserialize + apply`, and that exceeds the bound on its own. **A
frame that carries the write-set INLINE — capnp or bincode — still copies every one
of the ~1.1M entries into the message on the coordinator and out of it on the peer,
so capnp structs alone are NOT sufficient: acceptance needs the region-REFERENCE
wire** (an offset+length into a shared/mapped buffer rather than inline bytes). The
`ferrosa-storage` write-set spill is now MMAPPED (`entry(i)` is a slice of the
mapping), which removes the ~1.1M per-entry seek+read+mutex that was the bulk of (a).
The 10 s bound was NOT raised.

### Peer capability verdicts stay fresh across a rolling upgrade

`ModeController` implements `InboundPeerCallback`, so every accepted inbound handshake
records the bits the peer advertised (`PeerManager::record_inbound_capabilities`).
`PeerManager::peer_capabilities` then returns the NEWER of that advertisement and the
outbound pool's snapshot — an inbound handshake proves the peer runs that build NOW,
whereas our pool snapshot was taken when WE dialled and can predate the peer's restart.
Latest-wins keeps capability-gated peers fail-closed: a peer on a build without a bit is
still seen as lacking it. This was introduced (t_d853fa2a) to stop the interim jsonb
capability gate from staying refused after an ordinary rolling upgrade until the observer
itself restarted. That gate has since been REMOVED (T-300/D24/D32) — jsonb is a
first-class data type — so the freshness mechanism now serves only the surviving
capability bits (e.g. the region-Apply wire below), never jsonb.

### The region-REFERENCE Apply wire (`AccordApplyV2Region`)

The inline frame above copies every entry's key+mutation into the capnp arena on the
coordinator and decodes them back into owned `AccordWriteSetEntry`s on the peer; at
N=1.1M that copy bound stays on the path and `frame_bytes` never falls. The region
wire removes it. It adds ONE message type, `MsgType::AccordApplyV2Region` (0x7E),
gated on the capability bit `CAP_ACCORD_APPLY_REGION` (bit 4). The body is two byte
regions laid end to end:

```text
    0                     H                        H+R
    +---------------------+--------------------------+
    |  capnp HEADER (H)   |   REGION (R bytes)       |
    +---------------------+--------------------------+
                           ^ region[0..] — this peer's write-set payload bytes
```

* **HEADER** — a capnp `Envelope` whose payload is `accord.op.applyV2Region`:
  `txnId`, `entryCount`, and two parallel lists `offsets : List(UInt64)` and
  `lengths : List(UInt32)`. It carries NO entry bytes — it is the index into the
  region plus the transaction stamp. The per-shard SCOPE is applied
  coordinator-side (only the keys this peer owns are in the region), exactly as the
  per-peer `applyV2` frame scoped today. The partition KEY is NOT carried: the
  replica already discards it (it applies the `mutation` bytes in order) and the
  coordinator has already scoped the frame to the peer's keys.
* **REGION** — the concatenation, in write-set order, of this peer's encoded
  mutation payloads. Entry `i` is `region[offsets[i] .. offsets[i] + lengths[i]]`.
  The region begins at the first byte AFTER the capnp message; the decoder finds `H`
  by reading the capnp message out of a `std::io::Cursor` and taking its position, so
  no length field is required and the capnp word-padding costs nothing extra.

**Coordinator — no copy into the arena.** `encode_accord_apply_v2_region` walks the
borrowed `(key, mutation)` slices from `borrowed_write_set_entries` (each `mutation`
is a slice of the spill's mmap, `WriteSetSpill::entry`) and appends them to the region
buffer. Each entry's bytes are copied exactly ONCE, as a bulk `extend_from_slice`,
never into a capnp struct; the header holds only the index. The whole body
(`header ++ region`) is built once and — when the write-set is uniform — shared to
every peer by refcount, as before.

**Peer — reads by offset, no owned wire structure.** `decode_accord_apply_v2_region`
returns an `AccordApplyV2RegionView<'_>` that BORROWS the received `Bytes`:
`entry(i)` / `mutations()` yield `&[u8]` slices of the region, with no
`Vec<AccordWriteSetEntry>` and no per-entry wire decode. The one copy that remains
on the peer is the `Vec<u8>` per mutation the storage applier requires
(`ApplyMutation.data` moves owned bytes through the blocking apply seam); it is NOT
a decode of the message into owned entries.

**Lifetimes.** The coordinator's mapped region is owned by the `Arc<WriteSetSpill>`
the driver holds (`with_spilled_write_set`); consumers borrow slices of it and the
mapping plus the staging file are released on the LAST drop of that `Arc`
(`WriteSetSpill` declares `map` before the temp-dir reservation, so it unmaps before
the directory is removed).

**The coordinator's own local apply BORROWS a staged write-set — the mapping, not a
copy.** A previous revision recorded the owned read-back as *structurally required*;
that claim was **wrong and is superseded**. The `'static` bound
`handlers::on_state_machine` imposes
(`F: FnOnce(&mut AccordStateMachine) -> R + Send + 'static`) constrains the closure's
**captures**, not the payload representation: an `Arc` IS `'static`, so
`apply_phase_within` MOVES the `Arc<WriteSetSpill>` into the closure and borrows the
mapping INSIDE its body via `WriteSetSpill::entry`, handing
`AccordStateMachine::handle_apply_writeset_borrowed` a `&[&[u8]]` of mapped slices —
which it forwards to `StorageApplier::apply_writeset_borrowed` with no owned `Vec<u8>`
per entry. This is compile-verified by `apply.rs`'s
`an_arc_owned_by_the_static_closure_lets_the_mapping_be_borrowed_inside`; the seam
contract itself is the RUNNABLE doctest on
`StorageApplier::apply_writeset_borrowed` (an applier handed a `MutationView` sees the
caller's buffer, not a copy — `cargo test --doc` fails if that changes); the applier
seam is held by the POINTER-IDENTITY guard
`staged_writeset_apply_hands_the_applier_the_spill_mapping_not_a_copy` (its in-test
negative control drives the owned path through the same probe, so the guard can
fail), and the coordinator wiring is held end to end by
`coordinator_local_apply_borrows_the_staged_write_set_not_a_copy`, which runs the real
coordinator driver with a staged write-set and asserts the applier receives the
spill's OWN addresses (a doc example cannot drive `AccordCoordinatorDriver`).

Two paths still hand over owned bytes, each a deliberate choice rather than a lifetime
wall: a RESIDENT write-set (below the staging floor — the bytes are already in RAM, so
a disk round-trip would cost more than it saves) and the no-state-machine
`local_applier` fallback (which persists but has no `AccordStateMachine` to borrow
through). Both read back through `entry_mutation`. A write-set that PARKS on an
unresolved dependency materializes once to outlive the call (and a large park is staged
to disk), and the dep-cascade that applies a parked set goes through the owned
`apply_writeset`. See FMEA `CL-53`. The dep-wait engine likewise no
longer needs owned bytes to park: a large parked write-set is held as
`ParkedWriteSet::Staged` — an `Arc<WriteSetSpill>` plus per-entry indices — so the
bytes outlive the coordinator's call behind the Arc, and the file plus mapping are
freed on its last drop.

**A parked write-set is bounded by the buffer, not by the payload.** A parked
write-set whose payloads reach the staging floor is staged on disk and the park keeps
only an `Arc<WriteSetSpill>` plus indices; `DepWaitApplier::parked_residency` reports
the resident-vs-staged split, and a large park must show `resident_payload_bytes == 0`
(see `parked_write_sets_spill_so_residency_is_bounded_not_proportional_to_payload`, with
its negative control `control_resident_parks_grow_with_the_payload_when_staging_is_disabled`).
A park is never dropped for its age (CL-109, see the apply-phase section below);
the `ApplyMutation::data` doc carries a compiling doctest showing the Arc-owns
-and-borrows-inside shape.

**Version skew.** A peer that did not advertise `CAP_ACCORD_APPLY_REGION` receives
the capnp-inline `AccordApplyV2Capnp` frame (if it advertised `CAP_ACCORD_CAPNP`) or
the bincode `AccordApplyV2` frame (if it did not) — never a type byte it would reject.

**Reused bulk channel?** No. The `ferrosa-cluster/src/streaming/` path
(`StreamStart`/`StreamChunk`/`StreamEnd` + `sstable_transfer`) is a multi-message,
per-chunk-ACKED session protocol whose receiver applies its own `StreamedMutation`
shape; it is the token-range join/decommission channel, not a single request/response
Apply frame with one ack. Folding the Apply region into it would replace one Apply
RPC with a session (and a per-chunk ack round-trip) for no gain, so the region rides
the existing single-frame Accord message path.

#### Region compression: measured (loopback, N = 100,000)

The compression tunable (`FERROSA_ACCORD_COMPRESSION`, see
[../PROFILE.md](../PROFILE.md)) is opt-in and default-`none`; this is its first
measurement. Each row is a 3-node **loopback** cluster receiving ONE transactional
`COPY` of **exactly N = 100,000 rows** and its COMMIT — N is verified from the logs
(the follower applies total 100,000 mutations: 31,798 + 35,180 + 33,022). The CAPs
are advertised by all three nodes (identical build), confirmed behaviourally by
`frame_bytes` falling when a codec is set. `serialize_ms` is the coordinator's frame
build; the codec's own cost is its delta against `none`.

| setting | frame_bytes | ratio | serialize_ms | codec ms | fanout_ms | max_ack_ms | RSS n1/n2/n3 (MB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `none` (default) | 21,671,344 | 1.00x | 82.1 | — | 1086 | 1043 | 608 / 376 / 368 |
| `lz4` | 3,774,361 | 5.74x | 576.8 | +494.7 | 1582 | 1285 | 568 / 380 / 371 |
| `lz4` blk 64 KiB | 3,805,439 | 5.69x | 583.4 | +501.2 | 1615 | 1318 | 573 / 386 / 363 |
| `lz4` blk 1 MiB | 3,767,994 | 5.75x | 554.2 | +472.1 | 1563 | 1279 | 520 / 378 / 371 |
| `snappy` | 4,234,224 | 5.12x | 217.7 | +135.5 | 1208 | 1097 | 527 / 387 / 370 |
| `zstd` | 2,055,220 | 10.54x | 198.7 | +116.6 | 1154 | 1053 | 536 / 373 / 367 |
| `zstd` blk 64 KiB | 2,008,826 | 10.79x | 196.7 | +114.6 | 1158 | 1059 | 554 / 383 / 368 |
| `zstd` blk 1 MiB | 2,117,670 | 10.23x | 212.8 | +130.6 | 1167 | 1059 | 537 / 377 / 367 |

* `zstd` is the best on both axes (cheapest build, best ratio); `lz4` is the worst
  on both (5.7x for +472–501 ms); `snappy` buys `lz4`'s ratio for ~1/4 the CPU.
* Block size barely matters: `zstd` is 10.2–10.8x over 64 KiB…1 MiB, `lz4` 5.7x at
  every block. The 256 KiB default is fine.
* RSS is flat across codecs (±~40 MB): the compressed frame is transient and does
  not change peer memory.
* On a **loopback** cluster compression LOSES on latency — `fanout_ms` rises from
  1086 ms to 1154–1615 ms — because the transport term is ~free and the codec is
  pure added CPU. The byte saving only pays when the transport is byte-bound.

> **The ratio is a benchmark artifact.** The pgbench `accounts` filler is one
> repeated character, near-ideal for LZ; do not quote 5–11x as a general claim. And
> this is a loopback run: it measures the codec's cost, not its wire benefit.

> **Correctness-evidence honesty.** The Accord and Raft subsystems have extensive
> *in-crate, deterministic* tests (state-machine, recovery, property, and
> simulated-nemesis). There is **no external/public Jepsen run yet** — the
> `ferrosa-jepsen` end-to-end harness is an approved-but-unbuilt standalone crate
> ([specs/todo/jepsen-e2e-test-plan.md](../specs/todo/jepsen-e2e-test-plan.md)).
> Treat consensus/transaction correctness as *tested*, not *proven in the wild*.
> See [specs/fmea.md](specs/fmea.md).

## What's implemented

### Raft metadata consensus (`raft/`)
- openraft 0.9 with features `serde`, `storage-v2`, `loosen-follower-log-revert`,
  plus a pinned fork adding **PreVote** (`raft_enable_pre_vote`) and
  **CheckQuorum** (`raft_check_quorum_ratio`, default 0.75) per ADR-012.
  - **PreVote defaults OFF** (`raft_enable_pre_vote = false`). ADR-012 intended
    it on, but the fork's tick election path hard-gates `elect()` behind a
    pre-vote round while `FerrosRaftNetwork` (`raft/network.rs`) never overrides
    `pre_vote` — the default trait impl returns an "unimplemented" error counted
    as a NO vote, making a pre-vote quorum structurally impossible and freezing
    any multi-voter formation at term 1. Leaving it on only subtracts liveness.
    Re-enable only after the pre-vote transport lands (forge t_b0aac0d3 /
    t_32cb5ad3). Regression guard: `candidate_re_campaigns_while_peers_are_down`
    in `tests/cluster_formation.rs`. Spec:
    [`specs/implemented/bug-cluster-formation-pre-vote-election-stall.md`](../specs/implemented/bug-cluster-formation-pre-vote-election-stall.md).
- `FerrosStateMachine` / `RaftState` — keyspaces, tables, roles/grants, indexes,
  types, UDFs/UDAs, members, token map, per-node index status, cluster config.
  `DropTable` apply removes the table's index entries from `RaftState` and, via
  `engine.unregister_table`, cascades tombstones over the dropped table's
  `system_schema.indexes` registrations (t_ae06e925). A refused apply — the
  engine could not remove the table's SSTables — is folded into a
  `RaftResponse::Error`, and the client-facing cluster route
  `ddl_path::execute_via_raft` now SURFACES that refusal as an error instead of
  reporting success; the storage half records the durable sweep intent so the
  node's schema can never say "dropped" while its directory survives unrecorded
  (t_c8625592, CL-47; regression
  `tests/drop_table_replica_agreement.rs::a_refused_drop_on_the_applying_node_surfaces_and_never_resurrects`).
  `DropIndex` apply now
  also calls `engine.drop_index`, so live memtable/vector index state, sidecar
  read guards, and `IndexStateTracker` entries are removed on the applying node
  immediately. `CreateIndex` apply is now symmetric with it: it calls
  `ddl_path::build_replicated_index`, so a `CREATE INDEX` that reaches this node
  through the log — rather than through a CQL session — is BUILT here and not
  merely recorded. It previously registered the index in `Schema` and
  `system_schema.indexes` and wired nothing, which left every node but the DDL
  coordinator holding an index the planner selects and the engine cannot answer
  (CL-18). The same call is made by `apply_ddl_locally` (pair) and by the shared
  `ddl_path` apply, and all three delegate to
  `StorageEngine::register_index_in_engine` — the resolver the restart reload
  uses — so the wiring cannot drift between the paths again.
- **A scan's inactivity budget measures service time, not queue wait**
  (`t_4b7d9c72`). `next_fragment_bounded` wraps `stream.next()`, and for a LOCAL
  engine stream that future spans the scheduler's admission queue: the producer
  produces only once `spawn_resumable_range_scan` is admitted. Without a record
  of admission, a scan legitimately queued behind a slower scan burns the same
  budget as a scan whose walk is wedged, and the merge reports "produced no
  fragment within 30000ms" — the load-dependent CI red at exactly 30.2-30.6 s.
  The producer therefore records its admissions (`ScanAdmission`: admitted runs,
  slot time, queue time) and the local stream carries that record to the merge.
  When the budget expires with the producer holding a slot for under half of it,
  the error names SCHEDULER STARVATION and is retryable (`Overloaded`); a
  producer that held its slot and produced nothing keeps the fail-loud
  unproductive report. The budget is not widened in either case: the detector is
  re-aimed at the condition it can actually distinguish. Regression:
  `coordinator::range_read_stream::tests::a_source_starved_before_it_was_polled_is_not_reported_as_wedged`
  (negative control: disabling the admission probe restores the unproductive
  message).
- **A DDL waits with no time limit, and every wait ends on an event**
  (t_3c5eef9f, CL-120; `raft::schema_applied`). Before proposing, the leader
  checks that it reaches a majority of voters (`PeerManager::is_reachable`: not
  suspected, not awaiting a redial). If it does not, it refuses with
  `DdlProposalNotAgreed { operation, required, alive }`, "not committed, retry",
  which is true because nothing entered the log. Once the entry is in the log,
  `client_write` is raced against the loss of that majority
  (`PeerManager::liveness_changes`): losing it ends the wait with
  `DdlOutcomeUnknown { operation, reason }`, "the change may still take effect,
  so check before you retry"; never "not committed" and never done. A leadership
  change answers through `client_write` itself: a truncated entry is
  `ForwardToLeader`, so `NotLeader` (never committed), and an entry the new
  leader commits is applied and answered. After the commit the leader asks every
  other voter, in parallel, whether it has applied the entry
  (`CAP_SCHEMA_APPLIED`, bit 21), and returns once each one has applied it, is
  lost, or runs an older build. A lost voter delays nobody; an older one is never
  asked and is logged "ddl: not confirmed", and nothing counts it as applied. A
  connected voter that has not applied it is asked again each round and waited
  for: the rule for that case is `CONNECTED_VOTER_POLICY`, one constant (whether
  to wait indefinitely is an open question with Ben). No lock or queue place is
  held across the wait, so DDLs wait for a stuck voter but not for each other,
  and a client that goes away drops its own wait and leaves nothing behind.
  A forwarding node returns once it has applied the entry itself (or lost its
  majority, which it logs) and then waits for the voters the same way. DROP and
  ALTER take the same path as CREATE. Learners are not voters and are not asked.
  **Residual:** a forwarded DDL's commit phase is still bounded by the internode
  Data lane's 10 s RPC deadline; a forward that fails after it was sent is
  reported as `DdlOutcomeUnknown`, except `Reconnecting` and
  `RemoteHandlerFailed`, which mean it was not delivered. Tests:
  `tests/ddl_proposal_bounded.rs` and `tests/ddl_applied_on_every_voter.rs`, each
  with a sabotage control that turns it red. With one voter of three lost,
  200 DDLs in a row take 56 ms each on the in-process harness; before, every DDL
  waited out a 5 s budget for the lost voter (1,200 DDLs over 20 connections took
  301 s).
- `DdlPath::kind()` / `ModeController::ddl_path_kind()` name the live DDL path
  (`direct`, `pair`, `cluster`, `forming`, `unavailable`). The mode reads
  `cluster` from the start of `transition_to_cluster`, while DDL stays `forming`
  until the Raft-backed path is published. A DDL in this window waits for the
  publication (`ddl_path::load_settled`, bounded by `FORMING_DDL_WAIT`, 10 s) and
  then runs on the published path; if formation does not finish in time it gets
  the retriable `DdlFormationInProgress` error, never "peer lost", and cannot
  acknowledge a local-only schema change. The cluster DDL forward handler
  (`LazyClusterDdlForwardHandler`) replaces the pair-mode one at the start of
  the transition, so a leader still in its topology wait proposes a forwarded
  DDL through Raft instead of applying it locally (CL-88).
  Existing formation queues are retained. Declared cluster admission and
  readiness wait for `ddl_path == "cluster"` as well as membership/leadership
  (the path is also exposed on `/api/cluster/status`; CQL-T467ci-01).
  Snapshot install no longer treats `previous - next` as authority to unregister
  local tables. A table that is absent from an incoming snapshot is considered
  ambiguous until snapshots carry explicit identity-scoped drop markers; if the
  local engine still has SSTables or persisted `system_schema.indexes` rows for
  such a table, install fails loud before `engine.unregister_table` can tombstone
  indexes or remove SSTables. Plain `RaftOp::DropTable` still uses the normal
  destructive cleanup path.
- `SystemTableLoader` reconstructs durable schema/auth state during cold
  start. Persisted `system_auth.roles` rows replace fresh-process bootstrap
  roles before missing seed roles are created, so rotated hashes survive both
  graceful and commit-log recovery paths. `bootstrap_roles` is the startup
  sequence (replay, seed, repair): a replay that fails stops it before anything
  is seeded, and `main` refuses to start (exit 65). Seed roles it creates are
  persisted to `system_auth.roles` immediately (CL-89, t_95557f4c).
- `SledLogStore` — sled-backed log + meta trees, legacy-format migration, log
  inspection/reset tooling. Log appends AND vote saves (`save_vote_flushed`)
  report durability through one group-flush thread (`raft-log-flush`), never on
  the Raft core loop; the openraft fork holds replies until what they claim is
  on disk (CL-95). That thread is also the only one that writes the log
  (CL-105): `append` stores its entries in an in-memory staged map, readable at
  once, and queues the sled `apply_batch`; `save_committed`, vote saves,
  `truncate` and `purge` queue their writes the same way (truncate and purge
  wait for theirs to run). sled guards every tree in the process with one lock
  whose read side a flush holds for the whole fsync, and `apply_batch` needs
  its write side, so a core that wrote the log itself waited out every fsync.
  A failed log write poisons the store: every later append, vote and truncate
  fails, and openraft stops. A vote fsync longer than `raft_election_timeout_min_ms`
  fails every election, so keep that timeout well above the disk's worst
  fsync. A node is now visibly a candidate, naming no leader, for the whole
  vote fsync of each election it runs; the core used to hide that by blocking
  on the save. So code that calls `trigger().elect()` and then waits must wait
  for the leader of a term above the one it started from, not for
  `current_leader` alone: that wait can return the leader the triggered
  election is about to depose (the readiness test did, 25 of 25 runs). An open retries a transient directory lock under
  `LockRetryPolicy::DEFAULT` (main's 10 attempts, 50 ms apart, about 490 ms) —
  deliberately short, because a longer wait misses the Raft leader window
  (CL-Tsledrevert). That budget is exhausted by an IN-PROCESS double-open —
  whoever else in this process already holds the raft dir — so the controller no
  longer merely gives up: `open_raft_log_store_with_recovery` re-opens on a bounded,
  explained schedule (`LOG_STORE_RECOVERY_PAUSES_MS = [200, 400, 800, 1600]`, the last
  start 3 s after the first failure), only for lock contention, always naming the
  directory, and any other error is returned unchanged. A give-up therefore cannot
  leave the node dead-ended in `Forming` with no Raft and nothing armed, reporting
  `{"ready":false,"waiting_for":"raft_leader"}` until an unrelated peer event
  re-drives it (t_4e9a3e61). The double-open is fixed at its source twice over now: a
  `ClusterInvite` copy takes `transition_guard` before it re-reads the mode and
  transitions (CL-25), and `transition_to_cluster`'s own re-entry check runs at the
  TOP of the function, before any work — it used to sit beside the end-of-function
  `try_transition_mode(Cluster)` swap, 345 lines after the sled open, where it could
  not stop the re-open (a re-open this schedule can now let SUCCEED). A node already
  in `Cluster`, a mode the state machine forbids, or a `raft()` already installed is
  refused before `create_dir_all`, so a second transition cannot touch the log
  store; `DegradedCluster`'s rejoin and the invite path's `Pair` still transition.
  Regression: `a_second_cluster_transition_is_refused_at_once`.
- `election_guard.rs` — `run_election_guard` watchdog (P0-17/P0-19): a burst
  detector and a 30 s rolling-window detector that call `elect(false)` to suppress
  divergence-driven election storms for 60 s; `ELECTION_STORM_TERM_JUMPS_TOTAL`.
  Both detectors are pure predicates (`burst_storm`, `rolling_window_storm`) and
  both gate on `leader_recently` — whether this node observed a leader within
  `LEADER_CONTACT_WINDOW_MS` (60 s = `STORM_SUPPRESS_MS`), seeded at guard start
  (`leader_contact_is_recent`). Suppression exists so a LIVE leader can catch a
  divergent follower up, but `metrics.current_leader` is `None` both in a
  leaderless cluster AND on a divergent follower isolated from a live leader, so it
  cannot gate the guard directly: gating on it (the first fix, `736fb0b4`) silenced
  the detectors in the very case they exist for. The only node-local separator is
  the *age* of the last leader observation — a divergent follower saw its leader
  seconds ago → suppress; a leaderless outage has seen none for minutes → do not,
  so the cluster re-elects and the 2026-10-11 outage cannot recur. Pinned by
  `raft::election_guard::tests` and `tests/raft_election_storm.rs`.
- `consensus_metrics.rs` — Prometheus surface for Raft liveness:
  `ferrosa_raft_current_term` / `_is_leader` / `_has_leader` (fed by
  `run_consensus_metrics_poller`, a per-cluster-node task that derives leadership
  from `current_leader()` — the reliable `/readyz` source — not the raw
  `metrics().state` snapshot which read 0 for the leader) plus
  `_election_storm_term_jumps_total`. Rendered onto the main binary's
  `/metrics`. Kept separate from `election_guard` per ADR-012 so the metric home
  and its poller outlive the guard. The scan-storm regression (t_88223ad0 / T0.6)
  asserts the storm counter stays 0 under full-table `ALLOW FILTERING` load.
- `snapshot_pusher.rs` — leader-side sweep (P0-20) that triggers snapshot +
  heartbeat to lagging followers; `INSTALLSNAPSHOT_PUSHES_TOTAL`.
- `snapshot_transport.rs` — snapshots travel on `Lane::Bulk` (not `Lane::Raft`),
  3 MiB chunks, 60 s per-chunk timeout.
- `repair_snapshot.rs` + `controller/raft_repair.rs` — the repair installer
  (t_6f2ba27a). A node whose group was quarantined by an interrupted apply pulls
  a committed snapshot covering its committed target from a same-DC peer
  advertising `CAP_RAFT_REPAIR_SNAPSHOT`, installs and fsyncs it (refusing one
  that would orphan local rows), purges its log, records `SnapshotSynced`, lifts
  the fence, releases admission and restarts the group. Peers refuse while their
  own admission is closed. A partially applied `DROP TABLE` stays refused.
  A persisted startup snapshot that the committed log cannot order against the
  engine's table incarnations (the log never creates them) enters the same
  quarantine and repair instead of refusing Raft forever (t_264c39f1); the
  committed peer cut decides which incarnation survives.
- `multi_dc_apply.rs` / `group_id.rs` — per-DC Raft groups (UUID-v5 group ids),
  HLC reorder buffer + applied-txn ledger for cross-DC Accord apply (ADR-015).
- `raft_forward.rs` — forward client writes / membership updates to the leader.
- `raft_forward_codec.rs` — the Cap'n Proto frame for the forwarded `RaftCommand`
  (`ForwardedRaftCommand` in `ferrosa-net`'s `envelope.capnp`). The
  `ClusterMembershipForward` body today is a bincode blob on a shipped contract
  (`raft/mod.rs`'s `raft_op_variant_tag_stability` pins `RaftOp`'s bincode variant
  tags), so the frame is ADDED ALONGSIDE it and the receiver DUAL-READS: the body
  carries a versioned magic (`[magic:u32 BE][version:u8]`, `FORWARD_RAFT_FRAME_MAGIC`
  = `FRWF`) that tells a capnp frame from a bincode blob, because a Cap'n Proto
  message's segment framing conceals a leading struct field. The sender chooses the
  frame only for a peer that advertised `CAP_RAFT_SCHEMA_CAPNP` AND for an op the
  family covers — the DDL subset that carries schema metadata (`CreateKeyspace`,
  `DropKeyspace`, `CreateTable`, `DropTable`, `AlterKeyspace`, `AlterTable`) plus the
  membership ops the same path carries (`JoinNode`, `UpdateNodeInfo`, `ApproveNode`,
  `SetNodeState`, `RecordBootstrapComplete`). Every other admin variant keeps the
  bincode body. A body that carries the magic but does not parse is refused by name
  (`ForwardFrameError::Malformed` / `UnsupportedVersion` / `Truncated` / `BadMagic`)
  and is never retried as bincode, so a torn frame can never become a half-parsed
  command. `FwdColumnMetadata.charWidth` (appended, a NULL pointer reads as
  `None`) carries `ColumnMetadata::char_width` (CL-101).
- `raft_forward_encoding.rs` — the frame-or-bincode decision for one forwarded
  command (`choose_encoding`). A v0.41.4/v0.41.5 leader advertises
  `CAP_RAFT_SCHEMA_CAPNP` but its frame reader has no `charWidth` and ignores it,
  so a command whose columns carry a width goes as a frame only to a leader that
  also advertised `CAP_RAFT_SCHEMA_CHAR_WIDTH`; otherwise it goes as bincode, where
  the width forces the layout v0.41.5 reads and v0.41.4 refuses by name. Plain code
  over integers and booleans, extracted and proved in `specs/lean4-rust`
  (`ForwardEncoding`). It also holds `member_reads_char_width`, the per-member
  half of the cluster gate below.
- `ddl_path.rs` `require_members_read_char_width` — the cluster feature gate for a
  `char(n)` width (CL-102). A DDL whose Raft command carries a `char_width` is
  refused by name, before anything is proposed or forwarded, while any other
  member of the Raft group (voter or learner) has not advertised
  `CAP_RAFT_SCHEMA_CHAR_WIDTH`. An unknown member counts as not reading it. The
  oldest build an upgrade starts from (0.38.10, which ferrosa-installer 0.8.5
  ships) has no field for the width: as a follower it fails every AppendEntries
  after such an entry, which stops Raft from committing anything, and as a leader
  it takes the JSON `PairDdlForward` body and drops the width. Golden bytes from
  0.38.10's own encoders (`tests/fixtures/*_v0_38_10.*`) are byte-identical to the
  v0.41.4 fixtures for every binary Raft surface, so the v0.41.4 golden tests cover
  0.38.10 too; `raft::network::v0_38_10_wire_compat_tests` pins that and decodes the
  JSON forward.
- `raft/entry_frame.rs` + `config.rs` (`cluster_config_wire`) — the binary layouts
  of replicated records (CL-100). `ColumnMetadata::char_width` did not exist up to
  v0.41.4, and bincode is positional, so every record carrying a table (log
  entries, snapshots, AppendEntries, forwarded DDL) has a pre-`char_width` and a
  `char_width` layout. Writers use `serialize_compatible`: v0.41.4's bytes exactly
  unless a column has a width. A log entry's format byte names its layout (`1`
  pre-`char_width`, `2` with it, anything else refused by name); untagged records
  are read by `decode_in_layouts` in `RecordLayout::UNTAGGED_ORDER` (current,
  pre-`char_width`, 0.35.x). Golden bytes from v0.41.4's own encoders live in
  `tests/fixtures/*_v0_41_4.bin`; the frame dispatch is extracted and proved in
  `specs/lean4-rust` (`RaftFrame`).

### Coordination (`coordinator/`, `consistency.rs`, `write_path.rs`)
- `ClusterError` (`error.rs`) — one pointer (8 bytes), a boxed
  `ClusterErrorKind`, so `Result<()>` is 8 bytes and a coordinator `Result`
  with a register-sized `Ok` is at most 16 and returns in registers
  (`error::tests::cluster_error_is_small`). Match with `err.kind()`
  (`ClusterErrorKind::X`); build with the variant-named constructors
  (`ClusterError::Internal(msg)`, `.map_err(ClusterError::Net)`),
  `ClusterError::not_primary()` / `pair_write_unavailable()` /
  `catch_up_required()`, or `ClusterErrorKind::X { .. }.into()`. Display and
  `{:?}` are unchanged (`error::tests::display_golden`).
- Other hot-path errors are boxed the same way (t_6e068600):
  `accord::apply::ApplyError` (was 56 B) and `raft::quarantine::RecoveryRefusal`
  (was 40 B) are `X(Box<XInfo>)` with `Deref` to the info struct, built with
  `X::from(XInfo { .. })`. `StreamConsumeError::Decode` carries a boxed
  `StreamDecodeFailure`, so the range-read consumer's error is 24 B (was 44).
  `result_size_ratchets.rs` pins the coordinator's `Result` sizes: unit
  results 8 B, counts and stream handles at most 16, and the oversized-`Ok`
  reads (`Option<Vec<Arc<Row>>>` 24, `Vec<Partition>` 24, `Option<Partition>`)
  at their current size.
- `ConsistencyLevel` — full CQL CL set incl. `Serial`/`LocalSerial`; `block_for` /
  `block_for_dc` quorum math, wire + string codecs.
- `write_path.rs` — the front-end-facing replica-placement boundary (ADR-021):
  `replicas_for_key(token, strategy)` and `accord_replicas_for_key(key,
  replication)` resolve a key's RF replica host ids from the ring in cluster
  mode (`None` outside it, so the caller keeps its local/all-peers fallback;
  `Err` on an unparseable strategy). The CQL/Postgres LWT/Accord paths pass raw
  key bytes + keyspace replication and never touch the partitioner or ring — the
  CQL LWT path (`route_lwt_via_accord`) uses this for token-aware, RF-correct
  participant sets instead of replicating every key to every connected peer.
- `coordinator/write.rs` — replica fan-out with `cl.block_for(rf)` ack threshold,
  NTS / `LOCAL_QUORUM` / `EACH_QUORUM` per-DC variants, hinted handoff for failed
  replicas, post-quorum straggler hints, lazy mutation encoding.
- `coordinator/post_quorum_drainer.rs` — long-lived drainer shards (one per
  core, at most 16) that poll the replica writes still pending after a write's
  client was answered, and hint the ones that fail. A write spawns no task for
  them (t_893c8af8). Shard queues share the `post_quorum_drain_limit` budget;
  a full or ended queue falls back to a task for that write, counted in
  `ferrosa_coordinator_post_quorum_drainer_overflow_total` with WARN/INFO
  edges. A panic in a drain job is caught, counted in
  `ferrosa_coordinator_replica_write_lost_total`, and the shard keeps running.
  A coordinator future dropped with replica writes pending hands them to the
  drainer too, so their failures are hinted. Bench:
  `cargo bench -p ferrosa-cluster --bench post_quorum_fanout`.
- `coordinator/read.rs` — two-phase digest reads over the purged view (CL-80),
  inline read repair on digest mismatch (fail-loud `ReadTimeout` rather than serve
  stale) that sends each target only what it cannot drop itself, judged by the
  guard of its own response (CL-81), remote whole-partition full reads answered
  without what the replica would compact away (`PurgedReadRequest`, gated on
  `CAP_PURGED_READ`, re-read in full when that could resurrect data, CL-82),
  corrupt-SSTable
  failover feeding the bounded `AntiEntropyRepairQueue` (cap 1024) — *serve now,
  repair in background* (LOCKED DESIGN). Unbounded single-partition reads use
  the `Bulk` internode lane for every remote page, while LIMIT-bounded and exact
  clustering-row reads retain `Data`; this prevents a wide-partition scan from
  queuing ahead of small writes on the latency-sensitive lane (t_82052066).
  Also hosts the index scatter-gathers:
  `coordinate_index_read` (secondary index) and `coordinate_fulltext_search`,
  plus the KEYED index read `coordinate_index_read_in_partition` (t_430c4188):
  `WHERE <full pk> AND <indexed_col> = ?` contacts ONLY the partition's replicas
  (ring placement under the keyspace strategy), each running
  `read_by_index_in_partition` locally — never a global scatter-gather. The
  coordinator stops after the requested consistency level has enough successful
  responses (t_2f174c97), so CL ONE does not inherit a slow peer's three-second
  Bulk timeout; quorum levels still wait for their required successes.
  (`fts_match` — fans out to every node's local FTI and unions/de-dupes the
  matching keys, since full-text hits span all token ranges; BUG-F-007). Legacy
  scatter-gathers fail when any required node fails; returning a local-only union
  as a successful no-hit search would hide missing data. The
  query-derived `LIMIT k` is pushed down to every replica
  (`FulltextSearchRequestPayload.limit`, t_ee98faa0 layer 2) so each holds a
  bounded top-k working set and the union is at most `replicas x k` keys;
  `limit: None` (no-LIMIT statement) requests the complete match set — never a
  server-side cap.
- `coordinator/cl_routing.rs` — W8.4 learner-aware routing (voter-only quorums,
  leader-only serial, cross-DC Accord routing).
- `coordinator/batch.rs` — 3-phase logged batchlog (write → fan out → delete only
  on full success) with replay task; `DEFAULT_BATCH_CONCURRENCY = 32`.
- `coordinator/fulltext_stream.rs` — streaming fulltext search (t_4ae47a9f),
  the `fts_match` twin of the ADR-020 range-read stream: the producer walks the
  local FTI via `fulltext_search_each` on a blocking thread and fires bounded
  `FulltextSearchStreamChunk` key batches (≤ 4096 keys) on `Lane::Bulk` with
  heartbeats + Cancel; `coordinate_fulltext_search_stream` fans out to every
  node, N-way merges over bounded channels, and dedups into one `seen` set —
  the only O(distinct matches) allocation left in the path (scores and extra
  copies are gone; the pre-fix union OOM-killed replicas, t_8fc24ce2). Any
  replica failure fails the stream loudly — no silent partial union (stricter
  than the legacy degrading path). A replica that is building the index it lacks
  appends that reason after its `Done` payload, and the search fails as
  `Overloaded` so the client retries; older builds ignore the extra bytes. `WritePath::fulltext_search_stream` is the
  mode-dispatching entry; `FERROSA_BULK_STREAMING_FULLTEXT=0` falls back to
  the legacy single-message union for mixed-version upgrades.
- `coordinator/range_read_stream.rs` — every merge source pull goes through
  `next_fragment_bounded` (CL-19), so a silent source — including the LOCAL
  engine stream, which has no `clean_end_guarded_stream` watchdog of its own —
  surfaces as a loud, retryable error naming the merge and its budget instead of
  parking the scan until the caller's own timeout fires. Both merge paths are
  covered: the fragment merge (`FragmentCursor::ensure_peeked`) and the
  whole-partition merge used by `LIMIT N` + partition-key reads, which bypasses
  the cursor entirely.
- `coordinator/range_read_stream.rs` — the fragment merge does not trust a
  replica's row order (CL-104, t_f8252859). It pairs equal clustering keys by
  walking every source in the table's typed order, and a 0.38.10 replica
  (installer 0.8.5) streams raw byte order, which differs for signed,
  floating-point, decimal and multi-column keys: during a rolling upgrade the
  negative-key rows came back twice. `TokenRowPuller::load_fragment` puts each
  fragment into strict typed order on arrival
  (`ferrosa_storage::merge::ensure_rows_strictly_ordered`, one comparison per
  row when it already is) and fails the scan loudly when a fragment starts at
  or below the previous fragment's last row (a mixed-order partition wider than
  one fragment). Pinned by `range_read_stream::replica_order_compat_tests`
  over chunk payloads 0.38.10's own encoder produced
  (`tests/fixtures/range_chunk_*_v0_38_10.bin`). The other direction lives in
  `coordinator/stream_request_handler.rs`: a 0.38.10 COORDINATOR merges in byte
  order and cannot be changed, so a replica answering a requester without
  `CAP_CLUSTERING_ORDER_V2` (or with no recorded bits) streams each partition in
  raw byte order, resumes it by bytes, and ends a partition that spans fragments
  out of byte order with a truncated `Done` (`RequesterRowOrder`). Not covered:
  the index merge (`merge_index_streams_in_row_order`, t_b81c9e34) and 0.38.10's
  byte-order resume filter for an upgraded coordinator's resume (t_cffe69b2).
- `coordinator/{range_read_stream,stream_*}.rs` — ADR-020 streaming range reads
  and projected streaming scans; the old Vec-returning
  `WritePath::range_read_projected` wrapper has been removed, so projected
  scans use `range_read_projected_stream_all_*` directly (default; legacy capped
  path behind `FERROSA_BULK_STREAMING_RANGE_READ=0`).
  `DEFAULT_RANGE_READ_LIMIT` — the old 10_000-row *result* cap — is gone; the
  value survives as `LEGACY_RANGE_READ_REPLICA_WINDOW`, a **resource** bound on
  one legacy single-shot range RPC message, never a result bound.
  `coordinate_range_read_stream_limited_rows` honors the caller's own bound (a
  user `LIMIT N`) uncapped. `WritePath` has no `Vec`-returning capped read: the
  `range_read`, `range_read_limited` and `range_read_limited_rows[_checked]`
  wrappers are gone, so a caller pulls from a stream. The window
  is never applied as a result cap on a streaming `*_stream_all_*` scan
  (spec: `../ferrosa/specs/proposed/streaming-range-reads-no-cap.md`).
  The same bounded Bulk frames now carry global secondary-index walks, in row
  order — `(partition key, clustering)` — from an optional cursor carried in
  the request's `start_key` + `start_clustering` (resume strictly after that
  row). `coordinate_index_read_stream` merges the node streams in row order
  (`merge_index_streams_in_row_order`) and drops a row several replicas return
  by comparing it with the previous row: one head per node, no set of rows
  seen (t_50c8bc7d). CQL global index scans use
  `WritePath::index_read_stream`. A replica that does not declare the index
  refuses the walk (truncated `Done` → `TruncatedReplica`) instead of
  contributing zero rows, so a tenant-wide read through a partition-key index
  either unions every node's slice or fails (t_50c8bc7d); callers with a scan
  alternative check `WritePath::declares_index_locally` first. The merge initializes
  every source before yielding its first row. Bolt's cold index setup uses a
  bounded first-result probe to observe initially stale remote indexes; this is
  not a guarantee about later topology/readiness changes. `WritePath::clone`
  shares its Arc-backed destinations for lazy scalar-alias streams.
  The consume path is **bounded memory**: `stream_consumer::PartitionSink` +
  `consume_range_stream_into` MOVE each decoded partition into a sink one at a
  time (resident set `O(chunk)`), and `coordinate_range_read_stream_limited_rows`
  drinks the token-deduped N-way merge stream and folds `<= limit` whole
  partitions — never accumulating `O(result)` (the `t_ee98faa0` / `t_3fc6be3c`
  OOM). The legacy `Vec`-accumulating `consume_range_stream` is a thin wrapper
  (`VecPartitionSink`) kept for point-bounded callers / the e2e tests.
  **Stream lifecycle (t_dc729b1d / t_3fc6be3c):** `StreamFrameRouter` ties chunk
  seq-state to route liveness — a frame with no seq-state AND no registered
  route is a terminal straggler (request_ids are monotonic, never reused, and
  the route is always registered before the request fires) and drops silently
  instead of fabricating fresh `expected=0` state (the phantom
  `expected_seq=0 observed_seq=5` gap-close per abandoned page). A genuine gap
  or reorder on a LIVE route still closes the route loudly, exactly once
  (`route_closures()` counter — non-zero in steady state means real chunk
  loss). When a consumer abandons a coordinated stream mid-flight (every paged
  read does, on every page but the last), the per-replica forwarder task fires
  `RangeReadStreamCancel` (info-logged) so the remote producer stops between
  batches instead of streaming the remaining table onto `Lane::Bulk` for
  nobody; the producer-side handler is registered for the Cancel MsgType. The
  N-way merge also races its core loop against `out_tx.closed()` so abandonment
  aborts even while the merge is parked awaiting a stalled source; pinned by
  `range_read_stream::tests::nway_merge_consumer_drop_aborts_when_parked_on_stalled_source`.
  Harness: `tests/range_scan_multi_replica_paging.rs` (real 3-node loopback,
  RF=3/CL=ALL, counter-asserted).
  **Flow control (t_a0f922a3):** internode range streams are WINDOWED — each
  `RangeReadStreamRequest` carries `max_chunks` (`STREAM_WINDOW_CHUNKS = 16`,
  provably < the 32-slot route buffer); the producer stops at the window and
  reports a `(partition_key, clustering)` resume position in its Done, and the
  coordinator's `WindowedReplicaForwarder` fires the continuation only after
  the consumer drains the window. Without this, any scan larger than the
  buffer overflowed the route (`ChannelFull` → fail-loud close → retryable
  ReadTimeout that drivers retry forever — the live 15k-partition paged-scan
  "stall"). Heartbeats route lossily (`StreamRouter::route_lossy`) so a
  keep-alive can never close a healthy mid-window route. Paged scans resume
  WITHIN a partition end-to-end: `write_path::ScanResume { key, clustering }`
  ships the cursor's clustering position to every producer
  (`start_clustering` on the wire; `resume_filtered_stream` locally), so a
  wide partition spanning pages never re-streams its delivered prefix.
  **Resume-filter fail-loud (t_a0f922a3):** `resume_filtered_stream` drops rows
  `<= resume_ck` as the already-delivered prefix, which is correct only if the
  fragment stream is monotonically ascending in raw clustering. A legacy /
  mis-sorted SSTable can emit a wide partition as two concatenated ascending
  runs, whose second run restarts *below* `resume_ck` and would be silently
  dropped — under-delivering the page with no error. The wrapper now tracks the
  delivered clustering for the resume partition and **errors** (`Storage /
  InvalidData`, "compact this table") on any regression instead of returning a
  silent partial. It is inert on healthy (monotonic) data, adds O(1) state, and
  does no buffering. The permanent fix is at rest: compaction rewrites such
  SSTables in sorted, byte-comparable order (`ferrosa-storage` legacy-format
  rewrite).
  **Wire note:** the request/Done payload field additions are a bincode wire
  change — upgrade all nodes together (mixed versions fail decode loudly).
- **Write backpressure**: each coordinator admits at most
  `write_concurrency_limit` (128) client writes at once. A write gives its
  permit back once its client is answered; the replicas still outstanding are
  driven under a separate `post_quorum_drain_limit` (4096) budget, and when that
  is full the drain keeps the client permit, so admission still bounds the work
  (`ferrosa_coordinator_post_quorum_drain_budget_exhausted_total`, CL-96). Both
  are `[cluster]` keys in `ferrosa.toml` (env `FERROSA_WRITE_CONCURRENCY_LIMIT`,
  `FERROSA_POST_QUORUM_DRAIN_LIMIT`); a malformed value refuses startup.

### Rows between nodes name their columns (t_91e466cd)

A cell travels as `(ordinal, value)`, and `ALTER TABLE` changes the ordinals.
Every message that carries rows now ends with the sender's column layout, and
the receiver matches columns by name, kind and type (`src/row_layout.rs`):

- Reads are answered in the requester's layout, digests included.
- Writes, hints, batches, Accord applies, repair and row streams are mapped to
  the receiver's columns. A value for a column the receiver lacks is never
  dropped: it waits up to 5 s for the ALTER, then goes unacknowledged.
- A message without a layout comes from an older build and is read by position,
  as before. Rows between an old and a new node are therefore still unprotected
  while their ALTER states differ.

Metrics: `ferrosa_row_layout_missing_total` (old senders),
`ferrosa_row_layout_refused_total` and the omitted and dropped cell counts in
`src/row_layout.rs`.

A restarting node no longer takes a table back to the older schema in its Raft
snapshot (`src/raft/schema_floor.rs`). Design and what is not covered:
[specs/row-column-layout.md](specs/row-column-layout.md).

### No hard bounds on streamed data (cap census)

There is no hard bound on the SIZE of data the engine accepts or returns: a cap that
refuses `DataError`s or silently truncates streamed/bootstrap data is the smell to
remove (you either lose the data or blow memory up). A **buffer** is the only bounding
structure, and exceeding a buffer SPILLS — it never refuses and never truncates.
Every other constant here is a resource bound that cannot change data completeness.
Three data-path caps were removed:

| cap (removed) | where | what it did | replacement |
|---|---|---|---|
| `DEFAULT_STREAM_MAX_MUTATIONS` 50 000 / `DEFAULT_STREAM_MAX_BYTES` 128 MiB | `streaming/receiver.rs` | `apply_chunk` returned `stream: mutation budget exceeded` / `stream: byte budget exceeded` — a REFUSAL on an inbound stream | resident buffer (tunable `FERROSA_STREAM_RESIDENT_BUFFER_BYTES`, default 4 MiB, `0` = hold nothing) that SPILLS to the staging file; a record larger than the buffer is written straight through |
| `read_range(.., 10_000)` ×3 | `system_table_loader.rs` | keyspaces/roles/grants cold-start read SILENTLY returned ≤ 10 000 (no error, no flag) — data loss for a larger deployment | `walk_all_partitions` streams every partition via `StorageEngine::walk_token_range`, one resident at a time |
| `BOUNDED_ROW_FALLBACK_LIMIT` 1 000 | `controller/bootstrap/bootstrap_stream.rs` + `controller/cluster.rs` | the 0-SSTable row fallback read SILENTLY dropped the tail of a table larger than 1 000 partitions | `TableStreamPlan::StreamRows` + `stream_row_fallback_into` streams EVERY partition through `walk_token_range` |

The receiver's only remaining bound on replay is a corrupt-file guard: a staged length
prefix larger than the staging file fails loud instead of allocating a huge buffer
(never a cap on how much a session may carry). Red-first evidence:
`streaming::receiver::tests::{apply_chunk_accepts_a_stream_larger_than_the_former_mutation_budget,
apply_chunk_accepts_a_record_larger_than_the_former_byte_budget,
spilling_to_the_staging_file_applies_every_mutation, resident_buffer_knob_is_tunable_and_never_refuses_data}`,
`system_table_loader::tests::load_keyspace_names_returns_every_persisted_keyspace_past_ten_thousand`,
`controller::bootstrap::bootstrap_stream::tests::row_fallback_streams_every_partition_past_the_former_cap`.

**Kept, and why** — each cannot affect data completeness: `accord` `APPLY_FANOUT_WINDOW`
(bounds resident Apply *frames*, not their size — CL-53); `accord/apply.rs`
`DEFAULT_PARKED_APPLY_RECLAIM_SECS` (decides when a stalled park is REPORTED; it drops nothing, CL-109);
`repair` fetch/apply chunk sizes (mid-stream chunks carrying a resume cursor, every batch
sent; the apply queue is moved into its wire chunks, never cloned — CL-84); `hints/` per-peer byte budget (`ClusterError::Overloaded` — loud backpressure,
never a silent drop); `MAX_CONNECTED_PEERS` / `MAX_PENDING_JOINS` / `MAX_SEEN_INVITE_INITIATORS`
(evict-oldest maps that never refuse a real member); `cluster_rejoin`
`MAX_REJOIN_ATTEMPTS` / `BACKOFF_MAX_SECS` (retries/backoff); `ferrosa-net` lane
`channel_capacity` / `pending_stream_capacity` (bounded channels that await, or fail loud
with `Overloaded`) and its frame-body buffer (tunable, loud `FrameTooLarge`).

### Formation (`controller/`, `mode.rs`, `ring/`, `pair/`, `rebalance.rs`)
- `DeploymentMode` + `ModeController` — the `Standalone → Pair → Forming →
  Cluster` state machine with degraded states; `ClusterStateHolder` dispatches
  `SingleNode` / `Pair` / `Raft` cluster state.
- **Boot-state consensus gate** (2026-10-10, `ferrosa` FMEA FE-18).
  `ModeController::defer_consensus_until_boot_state()` /
  `mark_boot_state_loaded()` let `main` bind the internode listener *before* the
  boot-time object-store work while keeping `transition_to_cluster` (and
  `transition_to_forming`) from starting Raft until the node holds its required
  state. A transition requested while the gate is closed is recorded and
  re-driven when it opens, so consensus still starts only *after* the
  object-store work completes — the ordering the old code enforced by blocking
  the listener — while the node's *reachability* is decoupled from object-store
  health. Default-**open**: a controller that is never armed behaves as before.
  Tests: `boot_gate_defers_cluster_transition_until_state_loaded`,
  `cluster_transition_proceeds_when_boot_gate_is_open`,
  `mark_boot_state_loaded_opens_the_gate_and_redrives_the_deferred_transition`.
- **Schema version on non-schema operations** (t_7dda9421, bug
  `schema-version-diverges-after-restart`). Topology (`JoinNode` /
  `AssignTokens` / `UpdateNodeInfo`) and data-movement (`SetNodeState` /
  `LeaveNode` through `ForwardingProposer`) commands change no schema, so the
  controller now stamps them with the node's CURRENT committed `Schema` version
  instead of minting `Uuid::new_v4()`. The state machine's `schema_changed` gate
  (topology arms clear it) already kept the committed version where the last real
  DDL put it, so a random version never propagated cluster-wide; this removes the
  mint so the command carries the version it means to. A node that restarts
  re-adopts its PERSISTED version through `Schema::apply_snapshot`
  (ferrosa-schema), which is what makes `system.local.schema_version` agree with
  the cluster after a restart. When that persisted version is STALE — a crash
  between a DDL's commit and the next maintenance tick, which persists only on a
  version CHANGE — the node converges to the committed version once the Raft state
  machine recovers its state (`recover_from_persisted_snapshot` →
  `sync_schema_and_engine_from_state`); pinned by
  `a_stale_persisted_schema_version_converges_to_the_committed_version`
  (`src/raft/state_machine.rs`).
- `ModeController::expected_cluster_size()` (the operator's
  `FERROSA_EXPECTED_CLUSTER_SIZE` declaration) and `committed_cluster_size()`
  (the membership the node has actually committed to — itself plus the peers it
  invited/joined at last formation — or `0` before any formation) are the two
  sizes the PostgreSQL front end's default `public` keyspace is sized from:
  `max(seeds + 1, expected, committed)`. The seed list alone is not enough — a
  cluster formed by the controller carries no `[internode] seed`, so the seed-only
  rule left `public` at RF=1 and, because the PG read path answers only from local
  storage, a wire `SELECT` returned a fraction of the committed rows (FMEA FE-17
  in `ferrosa`).
- `controller/bootstrap/` — 8-phase formation pipeline (DeliverInvites →
  EstablishPools → CreateRaft → WaitLeader → ReplaySchema → BootstrapStream →
  Promote → DrainQueue). ReplaySchema re-sends local user schema to the
  current leader in bounded rounds (`replay_schema::after_round`): a forward
  that fails during an election is retried, and the outage is logged once
  when it starts and once when it recovers or gives up (FMEA CL-46). It sends
  keyspaces and tables only. `replay_objects` then repairs user types, secondary
  indexes and functions the Raft group lacks (FMEA CL-107): it compares this
  node's schema with the applied Raft state (`raft::replicated_schema`), asks
  EVERY member whether it recorded a DROP of the object or its keyspace or table
  (`raft::drop_record`, behind `CAP_SCHEMA_DROP_RECORD`), and proposes only what
  nobody dropped. A member that is down or on an older build cannot answer, so
  the repair waits: in a rolling upgrade it happens after the last node is
  upgraded. Aggregates leave no drop record, so a missing one is named in the
  log and never proposed.
- `controller/peer_events.rs` — inbound handshakes prefer the peer's advertised
  internode endpoint when creating reverse pools and tracking invite targets;
  the observed IP plus local port is only a compatibility fallback. This keeps
  same-host clusters with per-node ports from routing every host ID to the seed.
- Internode DC/rack propagation — peers advertise their `data_center`/`rack` in
  the handshake; the controller records them (`peer_dcs` / `peer_racks`) from
  both the inbound handshake and outbound connects, and every site that commits
  a peer (ring build, recovered-topology refresh, `handle_join_request`, the
  seed-join loop) resolves that peer's topology through one rule
  (`peer_topology`): the peer's announced value wins, and a peer that announced
  none falls back to local. `NetworkTopologyStrategy` then places replicas
  across real DCs and `LOCAL_*` quorums count only local-DC replicas. Resolution
  happens once per connection establishment, not per message.
- Cross-DC delivery (`accord/cross_dc_dispatch.rs`) — one copy per remote DC,
  retried. A cluster of N DCs holds N-1 cross-DC links per DC (3 DCs: two each;
  4: three each) no matter how many nodes a DC runs, because the local DC
  commits through its own Raft group — whose openraft loop replicates the entry
  to every voter in that DC — and each other DC receives exactly ONE copy that
  its contact node (the lowest host id in that DC, so the choice is
  deterministic) feeds into its own group, where that DC's mesh reaches its own
  quorum. A peer whose DC was never announced is not a target: unplaceable peers
  are local everywhere else, so inventing a remote DC for one would ship a copy
  to a node that is probably in this DC. A DC that refuses an attempt is retried
  with backoff (`CROSS_DC_RETRIES_TOTAL`) and a DC that never acknowledges is
  reported and counted (`CROSS_DC_SEND_FAILURES_TOTAL`) rather than dropped
  silently; `CROSS_DC_SENDS_TOTAL` counts one delivery per DC. Retrying is safe
  because the receiving side deduplicates (Accord by `txn_id` in
  `multi_dc_apply::AppliedTxnLedger`, schema commands by the `schema_version`
  they carry), so a retried copy that already committed is a no-op.
  **Not yet wired into the coordinator**: `coordinate_write_nts` still fans the
  data path out one copy per replica NODE (including remote-DC replicas), and
  `cl_routing::route_for_cl` — the decision that selects cross-DC Accord — has
  no production caller, so this module's channel is exercised by
  `tests/cross_dc_dispatch.rs` against real Raft groups until that call site
  lands.
- `ring/` — `TokenRing` (BTreeMap), SimpleStrategy + NetworkTopologyStrategy
  replica selection with rack diversity, learner `owns_tokens` handling.
  `nts_replicas` runs per request and keeps its scratch state on the stack
  (`smallvec`): for up to 4 DCs, 8 racks per DC and 32 nodes the returned
  `Vec` is its only allocation (`tests/nts_replicas_alloc.rs`; bench
  `benches/nts_replicas.rs`: 545 ns to 128 ns per call on the 3-node RF3
  256-vnode shape). Larger clusters spill to the heap and stay correct.
- `controller/membership.rs` — `MembershipChanger` mutates the four membership
  stores atomically (state machine, openraft voters, network node-map, peers);
  add/remove voter, learner-only join, promote/demote, DC swap drain.
- `controller/cluster_rejoin.rs` — P0-21 rejoin after formation timeout;
  `CLUSTER_REJOIN_ATTEMPTS_TOTAL` / `_FAILURES_TOTAL`.
- Formation deadlines (`controller/cluster.rs`, `FERROSA_FORMATION_TIMEOUT_SECS`,
  default 30 s) are reported, not obeyed. A missed election deadline degrades
  the node and arms the rejoin, but the wait goes on and a late leader completes
  formation. Ring admission belongs to the Raft leader: it admits itself when
  elected and, during the initial-topology wait, re-proposes every voter the
  group has not admitted every 2 s, itself included: each node's ring starts with
  its own local seed, which nobody else has, so a node counts itself as missing
  until its own `JoinNode` is applied. A follower's admission attempt is left to the leader
  (`RingAdmission::LeftToLeader`), never forwarded, because the leader's
  membership-control guard refuses forwarded admissions. Only shutdown ends
  either wait (CL-78).
- `pair/` — two-node primary/secondary coordination (deterministic host-ID
  ordering, independent of which TCP direction wins), switchover, catch-up.
  Schema catch-up (`PairSchemaSyncHandler`) is applied only by a receiver: a
  primary refuses a peer's snapshot. A receiver converges to the primary's
  keyspaces and tables (inserting, replacing a stale definition, dropping what
  the primary dropped), verifies, adopts the primary's schema version and acks
  with it (CL-33). Switchover refuses until the peer confirms that version and
  no rejoin data replay is running or failed (`CatchUpGate`, CL-34). A lane
  that is still reconnecting has not carried the request, so the schema push
  waits for it inside `SWITCHOVER_TIMEOUT` rather than reading the refusal as
  "unconfirmed"; a lane that never comes up still refuses the handoff
  (`push_admits_only_on_the_pushed_version`,
  `push_refuses_when_every_attempt_is_a_reconnecting_lane`). A peer that
  answers `NotReady` (no handler registered yet) is resent the same way, within
  the same budget. Every path into the cluster shape, including a quorum rejoin
  through `transition_to_cluster`, registers the cluster-shape receiver
  (`PairSchemaSyncHandler::for_cluster`), so the leader's snapshot push to a
  rejoining member is applied rather than dropped (CL-106).
  `ModeController::choose_pair_role` gives `Primary` to the **lowest** host_id
  (`local_host_id <= peer_host_id`). A node with no `FERROSA_HOST_ID` generates
  a random UUID on first boot, so any deployment that needs a predictable
  primary must pin the ids — every `docker-compose*.yml` in this repo does, and
  `ferrosa`'s `pair_primary_is_deterministic` test enforces it. An unpromoted
  secondary accepts read-only client CQL — replica reads are admitted and
  mutations are fenced with "writes disallowed on read replica"
  (`ferrosa-cql/src/router.rs`, `replica_write_error`) — so an unpinned stack can
  hand you a node that serves replicated reads and refuses every write until an
  operator promotes it.
- `rebalance.rs` — token-skew rebalancing with data streaming.
- `raft/handlers.rs` `RowWire`/`CellValueWire` — the bincode row format of
  coordinator reads, anti-entropy repair, range-read streaming, digests and
  bootstrap/decommission/rebalance streaming. A complex (non-frozen collection)
  cell carries its path behind leading tag `2`; simple cells keep the legacy
  bytes. A node older than this format refuses a complex cell with a decode
  error rather than flattening it, and the row-stream receiver fails a session
  whose payload does not decode (FMEA CL-32).
- **jsonb capability gate — REMOVED (T-300, D24, D32).** The interim controller
  module that refused leaving standalone (and a non-standalone or seeded startup)
  while any table held jsonb was removed from the tree, not disabled. jsonb is a
  first-class data type: transitions and startup are no longer gated on it, and it
  ships standalone, paired and clustered with no flag, env var, config key or
  operator action. The engine already replicates graph materialization over Raft,
  so a column type is not special; a gate that can refuse a data type is itself
  the defect.

### Repair & hints (`repair/`, `hints/`)
- `repair/merkle.rs` — depth-15 Merkle trees (32 768 leaves), content-aware
  partition hashing, divergent-leaf detection.
- `repair/{coordinator,executor}.rs` — Merkle-then-stream sessions with bounded
  fetch/apply chunks; deterministic single-initiator selection (no thundering
  herd), and adjacent token ranges that share a replica set collapse into ONE
  session per replica set on BOTH the table-wide and the automatic/initiated path
  (CL-64); timestamp ties surfaced, never auto-resolved (Aphyr-safe).
- Every path that moves a partition between nodes carries the whole partition:
  rows, static row and partition deletion (P0-3, CL-43). Row streaming encodes
  through `StreamedMutation::from_partition` (legacy `Vec<RowWire>` bytes when
  there is nothing else, otherwise the versioned envelope old nodes refuse
  with a decode error); repair apply, `RepairApplyHandler`, the stream receiver
  and local read repair call `StorageEngine::apply_partition`; read repair
  encodes `read_repair_body` from borrowed rows (deletion and static marker
  rows) and applies the same decoded body locally.
- `repair/scheduler.rs` — `AutoRepairScheduler` / `AutoRepairConfig` (24 h default
  interval, round-robin tables), Prometheus metrics.
- `repair/trigger.rs` — quarantine → anti-entropy refill: a corrupt SSTable
  quarantined in storage schedules a targeted refill from a verified-healthy peer.
- `hints/` — per-peer on-disk hint segments (CRC32, crash-recoverable),
  byte-budget backpressure (no silent loss → `needs_repair` + ERROR), FIFO
  at-least-once delivery as `MutationForward`. **No time-based TTL** (budget cap).
  A hint whose table this node has dropped is discarded at delivery (counted in
  `ferrosa_coordinator_hints_discarded_dropped_table_total`, logged once per
  table and pass), so it cannot block the hints stored after it.
- `repair/coordinator.rs::ring_health` / `RingHealth` / `ring_data_scatter_risk`
  — pure ring-membership health derived from node states. A member that is not
  `Normal` (`Joining` / `Leaving` / `Decommissioned` / `Learner`) is excluded
  from `TokenRing::replicas()`, so its tokens are served by other nodes. These
  make that degraded state reportable; `GET /api/cluster/ring` returns
  `ring_healthy`, `non_normal_members` and `data_scatter_risk` (CL-29).
- `repair/coordinator.rs::promote_joining_members` — pure Promote-phase planner:
  one `SetNodeState{Normal}` per `Joining` member WHOSE BOOTSTRAP IS RECORDED
  (`RaftOp::RecordBootstrapComplete`, CL-41), and nothing for
  `Leaving` / `Decommissioned` / `Learner` (operator intent and the ADR-014
  learner state are never reversed). `joiners_awaiting_bootstrap` names the
  unrecorded joiners, which stay `Joining`. The controller runs it on the
  recovered-topology path (CL-29); a joiner found unrecorded there reruns its
  own bootstrap.
- `controller/data_movement.rs` — no replica-ownership change without verified
  data movement (CL-40, CL-41):
  - `decommission_verified`: `Leaving` → stream every partition of every range
    the leaving node REPLICATES (per keyspace strategy, `DecommissionPlan`) to
    each new owner, each batch verified by the receiver → only then
    `LeaveNode`. Any read error, stream rejection, short apply or range left
    with no replica aborts; the node stays `Leaving` with its data
    (`DECOMMISSION_ABORTS`). `ModeController::initiate_decommission` runs it and
    only for the local node.
  - `bootstrap_verified`: one Merkle anti-entropy session per (table, range the
    joiner will replicate, current replica), all must succeed, then
    `RecordBootstrapComplete`, then `Normal` (`BOOTSTRAP_ABORTS`).
  - The row-stream `StreamEnd` reply carries a `StreamEndAck` verdict
    (`Applied { applied }` / `Rejected { reason }`); `StreamSender::send_stream`
    returns the verified applied count and fails on a rejection or a pre-upgrade
    peer's bare `ok`.
- `ModeController::downgrade_to_pair(Some(peer))` — operator downgrade, with
  friction by design (t_ad872ac7): accepted only after a node was taken down,
  i.e. every ring member other than this node and the named, connected peer is
  down, and only if those downed members are a Raft-voter MINORITY. Two-phase
  and fenced (t_47bbeb66, `controller/dissolution.rs`): the peer durably
  records retirement intent in `dissolved-into-pair.json`, drains its Core,
  state-machine queue and physical jobs, then confirms `retirement_complete`
  before installing Pair (`PairDissolve`). This node follows the same sequence.
  A confirmed marker disables Raft and retains the existing partner-only
  `Standalone` restart path. An incomplete or legacy unconfirmed marker instead
  keeps the node degraded, unhealthy and closed to peers; its bytes remain for
  verified recovery. Concurrent public retirement operations refuse rather than
  retiring different peers, and stale checks cannot rewrite partner authority.
  The legacy unversioned peer `Done` reply is not cross-version retirement proof;
  mixed-version dissolution and lost phase-one reply recovery remain unqualified.

### Accord transactions (`accord/`)
- **A PostgreSQL snapshot's staleness is judged on the transaction's OWN keys, never on a
  cluster-global marker.** Every PostgreSQL commit bumps one shared
  `POSTGRES_TRANSACTION_MARKER_KEY` high-water mark, and the pre-accept stale check used to refuse any
  transaction whose snapshot predated that mark — regardless of which rows it touched. Since every PG
  transaction touches that one protocol key, this serialized the entire front end: two concurrent
  transactions on DISJOINT keys conflicted, one side refused `40001`, and four concurrent clients
  measured 0 tps. Staleness is now computed from the keys the transaction itself wrote, excluding the
  two shared protocol keys (the data-commit marker and the BEGIN/COMMIT barrier). Verified from a real
  client on a settled 3-node cluster (two concurrent pairs, `refused A=0 B=0`, no `40001`). See FMEA
  CL-62; the read-set half of the same family is CL-28 (`t_1ba6ccc8`).
- **A PostgreSQL transaction's READ SET now participates in the distributed ordering.** The tables a
  transaction SCANNED are passed to `commit_postgres` and each drives a synthetic
  `POSTGRES_READ_TABLE_KEY_PREFIX` conflict key in the transaction's key set, so the read registers at
  PreAccept, joins the dependency union and the per-key execution high-water-mark. A later writer that
  scanned the same table is refused (`SnapshotStale` → `CommitOutcome::Aborted` → SQLSTATE `40001`)
  once the table was written after the reader's snapshot — the write-skew the engine used to commit
  (EPIC t_27672375, FMEA CL-72). Row-level point reads are judged by the row they named and register
  no table key, so two disjoint-key writers still commit concurrently (RT-2).
- **A scan also reads each scanned table's WRITE WATERMARK, so a PHANTOM is caught even when the
  writer never scanned the table.** The table-level read key above is only ever registered *by*
  scanners, so a transaction that WROTE the table without reading it was invisible to it and the
  stale scan committed on the strength of a row it never saw (the residual CL-72 named). Now every
  table a transaction WROTE contributes `postgres_write_table_key(t)`
  (`POSTGRES_WRITE_TABLE_KEY_PREFIX`) — its whole-table WRITE watermark — and every table it SCANNED
  contributes a READ registration of that watermark (`postgres_read_key(...)`,
  `POSTGRES_READ_KEY_PREFIX`). A READ registration CONSULTS the key it read
  (`postgres_read_lookup_key`) and is never itself consulted, so **read-read never conflicts** while
  read-write does: two scanners of one table do not collide on the watermark, but a scanner is
  refused as soon as any writer of that table committed after its snapshot. The watermark is a
  watermark, not a data key — a plain watermark key is SKIPPED in a writer's own staleness check, so
  two transactions writing DISJOINT rows of one table still commit concurrently (RT-2). A READ
  registration is also ROUTED by the key it read, so its registration lands on the same replicas as
  the writer's and the check cannot silently miss. Test (red first):
  `quorum_availability::an_insert_into_a_table_a_scanner_read_is_refused`; the negative control — a
  writer that registers no watermark — leaves the stale scan committing (`got Committed`).
- **Writers of DIFFERENT rows of ONE partition do not conflict.** Accord orders a PostgreSQL commit
  by partition key, so a table whose partition holds many rows (`PRIMARY KEY (ns, h, sz)`) made
  every two writers of a namespace collide. The front end now records each written row's ROW
  conflict key (`postgres_row_key(partition, clustering)`, `POSTGRES_ROW_KEY_PREFIX`; at most
  `PostgresRowConflictKeys::MAX_ROWS` per commit, past which the commit is judged by whole
  partitions exactly as before) and `commit_postgres` drives them beside the partition keys. A
  row key is ROUTED by its partition (`postgres_routing_key`), so it reaches the replicas that
  judge the partition. The PreAccept staleness check skips a partition key the transaction wrote
  row by row (`postgres_row_granular_partitions`) and judges those rows by their own keys: disjoint
  rows commit concurrently, the same row is still refused (40001). A write not confined to
  clustered rows (no clustering columns, partition deletion, static row) registers the
  partition's WIDE key (empty clustering) and keeps the partition-key check; every row writer
  READS the wide key, so the two still see each other in either order. The partition keys still
  carry routing, dependencies and apply ordering. FMEA: `ferrosa-postgres` PG-ROWCONFLICT-01.
- **The read set `commit_postgres` receives is HYBRID and STREAMED, not a table list.** The
  argument is a `ferrosa_storage::accord::PgReadSet`: `scan_tables` (the wide scans that could not be
  resolved to keys, each driving the synthetic `POSTGRES_READ_TABLE_KEY_PREFIX` key above) PLUS the
  keyed reads resolved to ROW keys, which are visited one at a time through
  `PgReadSet::for_each_row_key` out of a spilled, memory-mapped staging region — never a resident
  `Vec`. A keyed reader therefore registers the ROW it visited: two keyed readers of DISJOINT rows of
  one table both commit, while a concurrent writer of one of those rows still conflicts (the reader
  consults the key it read, `postgres_read_lookup_key`). The engine streams the row keys into the
  driven read registrations rather than materializing them, which is what lets a fixed-4-GB node carry
  a read set of any size. The staging is `ferrosa-storage`'s `row_read_set` (FMEA ST-WS-03); the
  front-end gate is
  `ferrosa-postgres/tests/pg_full_scan_memory_bound.rs::keyed_read_set_residency_stays_flat_through_the_postgres_front_end`.
- `wait_log.rs` — bounded, throttled diagnostics for stalled waits (CL-108). A
  stall report gives a total, a count per phase and the oldest eight
  transactions, at most once per 30 s per replica, with
  `suppressed_since_last_report` counting the repeats. The error is never
  dropped without being counted.
- `coordinator.rs` / `state_machine.rs` — PreAccept → {fast path | Accept} →
  Commit → [read-vote] → Apply, fast/slow quorum math, HLC timestamps + `TxnId`.
  Accept is dependency-monotonic: replicas retain dependencies seen locally
  after PreAccept and return that effective set in AcceptOK; the coordinator
  unions the accepted quorum's dependencies before Commit. This prevents a
  delayed Accept from dropping a conflict discovered during the first round.
  **The protocol runs detached from its caller (CL-93, t_7f4b2649).**
  `run_transaction` spawns the protocol on its own task and only awaits its
  outcome, so a caller that stops waiting (a timeout, a dropped connection, the
  PostgreSQL advisory-lock renewal at its fence deadline) loses only the reply.
  Before, dropping the caller's future cancelled the in-flight Commit/Apply sends
  after the coordinator had committed locally, stranding the transaction
  `Committed` here and `Accepted` on its peers with nothing left to finish it.
  A coordinator *crash* mid-protocol still strands it: peer-driven recovery is
  not wired (`recovery.rs` is unused in production) because only the coordinator
  holds the write set before Apply.
  **The conflict index is UNBOUNDED — it grows to hold any write-set.**
  A PreAccept registers the transaction under EVERY key in its write-set and is
  all-or-nothing, so a bound here was a hard floor on the largest decidable
  transaction. `ConflictIndex::register`/`register_range` are now infallible:
  there is no capacity, `ConflictIndexFull`/`capacity()` and the
  `AccordDriverError::WriteSetExceedsCapacity` refusal are gone, and the
  constructor argument (`DEFAULT_CONFLICT_INDEX_RESERVE`) is a pre-allocation
  hint, never a bound. Before this the index was a fixed 100 000 that no setting
  could raise — a ~1,000,112-key transactional `COPY` (`pgbench -i`, admitted
  because `FERROSA_POSTGRES_MAX_TXN_WRITES=3000000`) was refused by all three
  replicas (`key_count=1000112 e=conflict index at capacity`, zero votes) and
  surfaced as an opaque "Accord quorum unavailable" on a healthy cluster (CL-49).
  The index grows (rather than spilling) because it holds only *in-flight*
  registrations — every entry is removed by `gc_applied`/`remove` once the
  transaction applies — so it is a working set, not a store. It therefore has no
  disk tier: a single transaction with hundreds of millions of keys would still
  grow it resident.
  The read-vote phase is the LWT `IF`-condition gate: every conditional
  statement, `INSERT IF NOT EXISTS` included, sends `ReadClusteringRow`, the
  replicas read only that table's row at `t` (`StorageReader::
  read_clustering_row_at`, t_5504f601), and the coordinator gates on it.
  `ReadRow` (whole partition) is still answered for older coordinators; the
  new variant is appended last, so existing wire tags are unchanged. A replica
  that cannot decode a read-vote now abstains with an error log; one that
  predates this change echoes the request instead, which the coordinator
  logs as a malformed vote and does not count, so the round fails with
  QuorumUnavailable rather than deciding on it. `NotExists` is
  retired: it was answered from the conflict index (partition-key bytes, no
  table), so replicas and the coordinator now refuse it and the transaction
  fails loud (t_7a0acbc8, t_fe2426bb). An unconditional write at SERIAL
  consistency sends `Always`; a general multi-key
  SQL transaction uses `ReadPredicate::Always`, which **skips the read-vote
  entirely** and always applies after commit (there is no `IF` to evaluate). The
  vote collector stops once F+1 matching votes decide the predicate, without
  waiting for an unavailable minority. PostgreSQL snapshot barriers use the
  committed slow quorum plus a local dependency/apply check and do not fan out
  remote read-votes; that check decides on EVIDENCE OF PROGRESS (the dependency
  set, each dependency's protocol phase, and the engine's completed-resolution
  watermark) and its bound is a no-progress STALL BACKSTOP, never a total wait
  budget, so a live-but-behind engine cannot make a barrier abstain (CL-63). The
  replica apply path is **dep-ordered**: `handle_apply`
  routes every real write
  through `apply.rs`'s `DepWaitApplier`, so a mutation persists only once all of
  its dependencies have applied locally (otherwise it parks and the cascade
  applies it in order). An explicit no-write Apply also resolves an absent local
  dependency and cascades parked dependents; this handles merged dependencies
  learned from another replica without falsely acknowledging real writes. A
  transaction waits only for dependencies that execute **before** it: its
  dependency set is computed from `t0`, so a dependency committed with a later
  `t` is waived (at apply time, or when that dependency's commit lands). Without
  this, two transactions whose PreAccepts crossed each waited on the other until
  the dependency wait failed both, with every replica live (FMEA CL-28). A
  dependency cycle among parked transactions is refused loudly, never dropped.
  A committed write-set is **kept until it applies** (FMEA CL-109), for as long
  as the process runs: a restart loses it (t_1cd00fbb). The
  coordinator returns at quorum and does not send an Apply again, so this replica
  holds the only copy that can still reach its storage. One that storage refuses
  (disk reserve, memtable backpressure, a failed fsync) is kept too, and the
  maintenance loop offers it again every second, off the state lock. After
  `FERROSA_ACCORD_PARKED_APPLY_RECLAIM_SECS` (default 60 s, strictly above the
  apply bound) `DepWaitApplier::stalled` reports the backlog at ERROR once a
  minute: its size, the transaction it is queued on, that transaction's phase, and
  whether its write-set is missing, refused (with the reason) or waiting. A
  no-write finalize releases the write-set held for its transaction.
  An Apply processed **before its own Commit** is kept until the Commit arrives
  (FMEA CL-116): inbound messages run as separate tasks, so they can be processed
  out of order, and only the Commit fixes the execution timestamp and the
  dependencies. One that waits past the same bound is reported at ERROR once a
  minute with the transaction that has waited longest.
  An Apply delivered again while the first copy is being released does not park
  the transaction a second time (CL-113).
  The wait is **bounded and operator-tunable**: `FERROSA_ACCORD_TXN_TIMEOUT_SECS`
  (config `[accord] txn_timeout_secs`), defaulting to
  `epoch_drain::DEFAULT_TXN_TIMEOUT` (10 s, single-sourced so the drain that must
  exceed it cannot drift) and read on the hot path through a lock-free atomic —
  no state lock, no blocking-pool hop, no allocation per RPC. When the bound
  expires the coordinator **abandons** the transaction: it finalizes it as a
  no-write — rolled back, never applied, which also releases every successor
  parked behind it — and returns `AccordDriverError::TxnAbandoned`. A stuck apply
  therefore cannot poison a key permanently, and the client is told the
  transaction did not commit and may retry: the PostgreSQL front end maps the
  `abandoned:` reason to SQLSTATE 40001 (serialization failure) and the CQL
  router to a retryable server error.
  **The abandon is decided by EVIDENCE, never by the clock alone.** The
  coordinator's own-shard apply is deferred until the remote Apply quorum is
  secured, so at the decision point the only durable applies are the remote
  replicas that ACKED — and a replica writes its rows durably *before* it acks.
  The apply fan-out therefore reports two facts, not one: `ApplyFanout {
  quorum_reached, peer_acks }` (the per-shard quorum verdict, and the count of
  distinct remote `ApplyOK`s — the coordinator's own deferred self-ack is NOT
  counted). The abandon is reserved for **zero verified Apply acks**: no replica
  is known to have applied, so the "NOT committed" report is the truth and leaves
  no row readable (pinned by
  `abandon_durability::an_abandoned_transaction_leaves_no_row_readable_across_restart`,
  a point lookup of a known key that must survive a restart as absent, and by
  `coordinator::tests::zero_apply_acks_still_abandon_truthfully`). **Any**
  verified Apply ack — even one, below quorum — means the transaction is
  COMMITTED and durably applied on that replica and MUST NOT be abandoned: the
  coordinator fails loud with a non-retryable durability error that names the
  commit, never the retryable 40001
  (`coordinator::tests::a_partial_apply_below_quorum_is_not_reported_as_a_retryable_abandon`;
  the fan-out's evidence is pinned directly by
  `coordinator::tests::the_multi_key_apply_fan_out_reports_the_partial_apply_evidence`).
  The same non-retryable error covers the case where the Apply quorum *is*
  secured but the coordinator's own replica then fails to converge
  (`coordinator local Apply did not reach Applied ... (NOT an abandon)`).
  **A replica that wrote its rows durably always acks.** The protocol-log `Applied`
  marker is the journal's *record* of the apply; it is written after the storage
  write, whose own commit-log fsync is the durability instant for the row, and the
  two are decided together by `applied_journal::record_applied_marker` — the one
  entry point that owns the marker write and the ack decision. A marker fsync
  failure with the rows already durable therefore still acknowledges
  (`bookkeep_applied` advances the txn to `Applied`, which is the phase the ack gate
  waits for) instead of withholding `ApplyOK` on a row that is already readable and
  letting the coordinator report an abandon over durable data (finding G1). A
  **no-write finalize** has no durable row, so there the marker *is* the durability
  and a failed fsync still withholds the ack. Tests:
  `apply_acks_when_the_rows_are_durable_even_if_the_marker_fsync_fails`,
  `sm_marker_fsync_failure_after_a_durable_row_write_still_applies`, with
  `a_failed_marker_withholds_when_nothing_durable_was_written` and
  `sm_storage_apply_failure_does_not_advance` as the negative controls.
  The residual boundary — a remote replica that applies durably and then loses
  its `ApplyOK` before ANY ack reaches the coordinator, so the coordinator sees
  zero acks and abandons a partially applied transaction — is inherent to
  Accord's at-least-once apply and is NOT closed here. Closing it needs a durable
  abandon decision the apply path consults (R6 of the commit-path refactor plan),
  not a bigger wait: the 10 s bound is a detector, never a knob.
  **The apply fan-out is a DETECTOR too, never a per-peer verdict** (FMEA CL-71).
  `apply_fanout_bounded_within` runs bounded ROUNDS over the replicas whose shard
  ack is still missing and RE-SENDS to them while a round MOVES a shard; it stops
  only when a whole round adds no verified ack, the signature of a genuinely
  unreachable shard. A re-sent Apply is safe — it carries the same `txn_id`, so
  the replica's idempotency record makes it a durable no-op and a replica that
  already applied answers at once — so a peer that was merely SLOWER than one
  per-peer RPC deadline still acks and the commit succeeds. Otherwise the bench's
  RF=1 shape (every shard has ONE owner, so the apply quorum is EVERY owner)
  turned one slow owner's ack into `Apply quorum not reached within 10s, but 1
  replica(s) durably applied ... (NOT an abandon; do NOT retry)`. And on the
  committed-but-not-quorum path the coordinator now CONVERGES ITS OWN SHARD
  before returning that non-retryable error: the deferral below exists to keep
  the abandon truthful, and that path never abandons, so leaving its own shard
  unwritten would strand this committed transaction as a permanent dependency on
  its own keys (every later statement there abstains `PostgreSQL snapshot barrier
  dependencies were not applied locally` until a restart — the live wedge). Tests:
  `a_slow_apply_ack_does_not_decide_an_oversized_commits_fate` and
  `a_lost_apply_ack_still_converges_the_coordinators_own_shard`.
  A PreAccept for a transaction the replica already knows is decided is
  refused (`SmResponse::AlreadyDecided`, the empty `PreAcceptOK` on the wire)
  and registers nothing; otherwise a PreAccept queued behind a no-write
  finalize, or delayed past `prune_applied`, would register a conflict nothing
  ever clears (FMEA CL-36). The record is `finalized.rs`'s `FinalizedTxns`:
  exact tombstones plus a monotone floor, bounded by a 60 s retention horizon
  (advanced by `prune_applied` from the shared HLC), a 250 000-id cap that
  evicts into the floor, and a restart floor set when the HLC is wired, since
  the replica does not replay its Accord log.
  `accord/quorum_availability.rs` drives real replicas through the real committer
  to pin the criterion: a live quorum commits while one replica is paused, and a
  lost quorum fails promptly naming the quorum.
- `deadline.rs` — write deadlines (`USING DEADLINE`). The deadline travels in every
  PreAccept, Accept and Commit of a transaction that has one
  (`AccordDeadline`, `0x7F`), and a replica refuses the step once its wall clock
  plus `FERROSA_LWT_DEADLINE_CLOCK_UNCERTAINTY_MS` (default 500) reaches it. The
  commit's clock check runs after the commit is durable. The coordinator checks
  its own clock before each step and again after the commit quorum, and only then
  sends Apply, so a write that missed its deadline is finalized as a no-write. One
  replica of three may have any clock; two beyond the uncertainty can let a write
  commit late (pinned by a test). A coordinator refuses a deadline when a replica
  does not advertise `CAP_ACCORD_DEADLINE`. `RecoveryCoordinator` aborts a
  transaction with a deadline unless a replica already holds its commit. Tests:
  `deadline_tests.rs`, including 400 seeded schedules with skewed clocks, delay,
  duplication, loss and a coordinator that dies.
- `recovery.rs` — Paxos-style recovery selecting by highest `accepted_ballot`.
  Exercised by the deterministic scenarios only; no production path drives it yet
  (see CL-93's residual in `specs/fmea.md`).
- `transaction_commit.rs` — `AccordTransactionCommitter`: the cluster-side
  implementation of `ferrosa_storage`'s `TransactionCommitter` seam (ADR-021). CQL/
  Postgres `BEGIN`/`COMMIT` buffer DML and call it; it resolves replicas per key
  (injected resolver wrapping `WritePath::accord_replicas_for_key` + schema in prod),
  then drives ONE unconditional (`ReadPredicate::Always`) multi-key Accord
  transaction via `new_multi`, mapping the outcome to `Committed`/`Aborted`/`Err`
  (fail-loud — never acks an uncommitted txn). When the coordinator is itself a
  replica for the txn's keys (the common case), it votes its OWN PreAccept
  **locally** against the node's live `AccordState` — a node is never in its own
  peer map, so a self-send would fail "unknown peer" and a sole-replica (RF=1)
  txn would never reach quorum. That state is wired via `with_local_accord_state`
  or, from the session layer, `with_local_accord_state_slot(&AccordStateSlot)`:
  `handlers::publish_accord_state` fills the slot at cluster formation with the
  SAME `AccordState` the node's `AccordHandler` serves, so the coordinator's
  self-vote and its remote peers agree on dependencies.
  **Table tombstones (`TRUNCATE`).** A `TRUNCATE` is ONE reserved-partition
  mutation. Routing it through the per-key Accord path above would place it by
  that key's token on the key's RF replica set — a proper subset of the ring when
  `RF < node count` — so the nodes outside it would keep serving the truncated
  rows. `commit_postgres` therefore splits table-tombstone writes out of the
  Accord write-set and replicates them through the `AllServingMarkerWriter` seam
  (`WritePathAllServingMarkerWriter` over the live `WritePath` in production),
  which fans the marker to **every node serving the table** at
  `ConsistencyLevel::All`: `ClusterCoordinator::coordinate_all_serving_write` uses
  the whole ring as the target set (`WritePath::all_serving_host_ids`) and requires
  **every** target to acknowledge — no quorum shortcut, no hint fallback, because
  `CL=ALL` alone only filters the replica slice it is handed (that one key's RF
  set). An unwired writer, or any node that does not ack, **refuses the commit
  loudly** — an unconfirmed truncate would resurrect the rows on the node that
  missed it.
- `apply.rs` — `DepWaitApplier` (dep-wait + `StorageApplier` seam) +
  `EngineStorageApplier`/`EngineStorageReader` (real persistence and linearizable
  read-at-`t`). **Multi-key (Phase 2/3):** `DepWaitApplier::try_apply_writeset`
  parks a transaction's WHOLE write-set and applies every key on resolve;
  `StorageApplier::apply_writeset` commits all of a txn's partitions in ONE atomic
  all-or-nothing batch (a failure on any key persists none); idempotency
  is keyed by `(txn_id, partition_key, t)` so writes 2..N of one transaction are
  never deduped/dropped. **The idempotency record is bounded by the replay
  window, not by the lifetime transaction count:** entries at or below the
  decided-transaction retention floor are dropped by
  `StorageApplier::prune_applied_below`, which `AccordStateMachine::prune_applied`
  drives in lockstep with its own applied-txn prune (the same maintenance step
  that logs `maintenance: pruned applied Accord transactions`). An entry below the
  floor can never be consulted again — `handle_apply_writeset_borrowed` returns
  *before* the applier whenever the transaction has no live `TxnState`, and a
  floored id cannot regain one (a late PreAccept for it is refused) — so this is a
  correctness-derived watermark, **never a size cap** (FMEA `CL-60`). **The decoded
  batch is never materialized:** the apply
  resolves the survivors (idempotency + PostgreSQL MVCC metadata) in a pass that
  decodes each partition, keeps only its `(txn,key,t)` triple and view index, and
  drops its rows; the survivors then STREAM through ONE atomic `write_atomic_batch`
  (`AccordWriteSet: WriteSetSource`), which decodes one partition per visit — so the
  whole decoded `Vec<BatchOp>` the path used to build first is gone, not merely
  consumed (FMEA `CL-54`). **Parked residency is bounded:** a parked write-set whose
  payloads reach the staging floor is held as a `ParkedWriteSet::Staged`
  (`Arc<WriteSetSpill>` + per-entry indices) rather than resident bytes, so the
  park keeps a pointer plus indices, not the payload; `parked_residency()` reports
  the resident-vs-staged split. A park is never dropped by age (CL-109); it ends
  when its transaction applies or is finalized without a write. **The
  dep-wait graph's own `applied`/`aborted` sets are forgotten the same way:**
  `prune_applied` passes the ids it just removed to `DepWaitGraph::forget`, which
  drops those records by exact id — its age-based `prune(max_age)` is test-only, so
  without this those sets also grew for the life of the process. An age bound is
  deliberately NOT used there: it can forget a dependency whose `TxnState` is still
  live, and the waiter that then registers on it is never woken (CL-60).
- `wire.rs` — bincode payloads for each protocol message. **Multi-key:**
  `WriteSetEntry` + `ApplyV2Payload` back the additive `AccordPreAcceptV2`/
  `AccordApplyV2` wire codes; `AccordCoordinatorDriver::new_multi(write_set)` is
  the multi-key constructor (`new` is the one-entry degenerate case). Multi-key
  *execution is wired*: `run_transaction` drops the old fail-loud guard, builds a
  per-shard participant (`ParticipantSet::from_per_key` via the
  `with_per_key_replicas` resolver) and fans a per-replica `AccordApplyV2`
  (scoped to each replica's owned keys) out under per-shard quorum. Conflict
  ordering unions dependencies across ALL keys: PreAccept fans `AccordPreAcceptV2`
  (every key) so each replica registers the txn under all its keys and returns the
  dep union, serializing transactions that overlap on a non-first key (t_276e12).
- `dep_wait.rs` — waits-for graph, kept acyclic. It stores no edges: a waiter
  holds the same shared `DepSet` its `TxnState` does, and an edge exists while
  that list names a dependency that has not resolved since the waiter registered.
  One stalled transaction makes every later one on its key name the whole
  backlog, so N waiters have N²/2 edges; storing them, and one list per
  transaction, held 1.6 GB at 4,000 (t_243e5110). Each waiter watches its newest
  unresolved dependency and looks at its list again only when that one resolves.
  What a transaction waits on did not change. `register_waits` adds all of a
  waiter's edges and searches for a cycle ONCE (`find_cycle_through`): only a path
  from a newly added dependency back to the waiter can close one, so the search is
  iterative and bidirectional (forward from the new deps to what they wait on,
  backward from the waiter to what waits on it, cheaper side first, stopping when
  either side is exhausted) and costs about one unit per dependency on an in-order
  backlog. A refusal rolls back exactly the edges that call added. The per-
  dependency full re-walk it replaced pinned a node's apply thread (CL-103,
  t_41fc23b5). `cycle_search_work()` is the cumulative cost counter, and a
  registration over `FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES` (`[accord]
  wait_search_warn_edges`, default 100000) is edge-reported (one WARN per episode,
  one INFO on recovery).
- `cross_shard.rs` / `cross_dc_adapter.rs` — multi-shard atomicity, cross-DC glue.
- `electorate.rs` / `epoch.rs` — JoinElectorate membership gates, epoch tracking.
- `durability.rs`, `leaseholder.rs`, `linearizable_read.rs`, `two_phase_ddl.rs`.
- In-crate Jepsen-style tests: `jepsen_bank.rs`, `jepsen_nemesis.rs`,
  `recovery_scenarios.rs`, `proptests.rs` — all on the deterministic `TestCluster`.

- **Peer identity is verified on connect.** `PeerManager::ensure_peer` rejects a
  connection whose handshake host_id differs from the id the ring said lives at
  that address (`peer identity mismatch`), so a stale or looped-back address can
  never be pooled under another node's id. `PeerFireSink` (range-stream
  replies) also refuses to stream to the local host_id with a specific error
  instead of a bare "unknown peer" (t_b78e8e9a).
- **A stream reply waits for a reconnecting lane.** A coordinator that has
  just restarted asks its replicas for a range before their outbound lanes to
  it are back (about a second). `PeerFireSink` retries a frame while the lane
  reports `Reconnecting`, for at most 10 s (`fire_through_reconnect`); before,
  the first chunk was dropped with a warning and the coordinator failed the
  read at its 30 s timeout (t_5615f746). A frame that is lost all the same is
  logged as an error once and closes the stream: no later frame, above all no
  `Done`, follows a hole.
- **Streaming range reads serve the local replica locally.** A ring entry that
  carries this node's own host_id (under any node id) is the local replica, not
  a remote: `range_read_remotes` (and the fulltext fan-out) drop it, so the
  local-engine stream answers it and a node started alone or with peers down
  still serves CL ONE/LOCAL_ONE. `spawn_replica_fragment_stream` errors rather
  than firing to the local host_id.
- **Auto-repair never claims convergence it did not observe.**
  `classify_repair_outcome` maps a table's session tallies to a `RepairOutcome`:
  `Converged` needs at least one successful session, no failures and no
  divergence. All-failed logs ERROR (table + failure count), partial failure
  WARNs, and zero sessions WARNs that agreement was not verified. Failed and
  empty cycles increment `ferrosa_auto_repair_tables_failed_total` /
  `ferrosa_auto_repair_tables_no_sessions_total`, are not counted as repaired,
  and are readable via `AutoRepairScheduler::last_outcome`; the round-robin
  cursor retries them.

### Accord cell timestamps (t_277e2bf9, t_cf637b6e)

`accord_cell_timestamp(t)` is `t.time / 1000`: the HLC is nanoseconds, cell
timestamps are microseconds. It is the write stamp, the read-at-`t` bound and
the read-vote stamp. Rows an older build stamped in nanoseconds are normalised
at decode (see ferrosa-storage), which is what keeps CAS on them working; the
two changes ship together. `RowVotes` counts read votes in canonical form
(decoded and re-encoded) and holds each distinct row once, so replicas on different builds agree on the same
row during a rolling upgrade (t_b986c335). `tests/accord_legacy_ns_compat.rs`
runs real two-node LWTs over data the old build wrote.

## Dependencies

**Calls** (ferrosa crates this depends on):
`ferrosa-cdc`, `ferrosa-common`, `ferrosa-index`, `ferrosa-net`,
`ferrosa-schema`, `ferrosa-sstable`, `ferrosa-storage`.

**Called by** (crates that depend on this):
`ferrosa`, `ferrosa-cql`, `ferrosa-ctl`, `ferrosa-flight`, `ferrosa-graph`,
`ferrosa-session`, `ferrosa-sparql`.

External: `openraft` (pinned fork), `sled`, `tokio`, `arc-swap`, `capnp`
(the forwarded Raft schema/membership frame's codec — `raft_forward_codec`; the
schema lives in `ferrosa-net`'s `envelope.capnp`), `dashmap`, `indexmap`,
`parking_lot`, `bincode`, `crc32fast`, `uuid`, `serde`, `tracing`.

## Tests

~1050 test functions across the crate (in-module `#[cfg(test)]` + `tests/`).
Notable integration suites: `failure_mode_matrix` (44), `raft_election_storm`
(36), `leader_snapshot_push` (31), `accord_lwt_concurrent` (21),
`accord_nemesis` (15), `correctness` (11), `cluster_formation` (10),
`joining_node_health` (9 — ring membership health + Promote-phase planning;
pins that a stuck `Joining` member is reported unhealthy and repaired, while
`Leaving` / `Decommissioned` / `Learner` are never promoted, CL-29). All run on
deterministic in-process harnesses unless gated behind `live-infra-tests`.

Future-size bounds (t_7cba4b23): `cluster_request_futures_stay_small`
(`coordinator/mod.rs`, 4096 B for `WritePath::write`, the coordinator writes
and the limited-rows reads) and `remote_replica_write_future_stays_small`
(`coordinator/write.rs`, 3072 B). A request's spawned task holds these
futures, so a cold path (pair arm, full refetch, read repair, peer dial) that
is inlined again fails them; each is boxed at its call site with a comment.

Range-scan memory boundedness is guarded by two allocator-tracking suites:
`range_scan_streaming_memory_bound` (the coordinator **Stream** API is O(1) in N)
and `replica_scan_serialization_memory_bound` (drives the REAL wire serialization
+ `consume_range_stream_into`; a two-phase measurement isolates the consumer's
resident set from producer/storage noise and asserts it is `O(chunk)`,
INDEPENDENT of N — the `t_3fc6be3c`/`t_ee98faa0` bounded-consume proof — plus the
producer/backpressure bounds). The gated multi-node live confirmation is `fly_stream_scan_live` (feature
`live-infra-tests` + `FERROSA_TEST_FLY=1`), which drives
`deploy/fly-stream-scan/`; it panics loudly on missing infra rather than passing.

Replicated `CREATE INDEX` (FM-70 / CL-18, `t_1f2741a0`) is guarded end to end by
`replicated_create_index` (three in-process Raft voters, each with its own
`StorageEngine` + `Schema` via `TestCluster::with_voters_and_engines`; the DDL is
proposed once on the leader and every node must build the index and answer an
indexed read) and, on a real cluster, `replicated_jsonb_index_live` (feature
`live-infra-tests` + `FERROSA_TEST_CLUSTER_NODES`, panics when unset).

The Accord `ReorderBuffer` drain is guarded without a wall-clock bound.
`accord::perf_regression::perf_regression_suite` measures the 1000-message drain
RELATIVE to a same-run CPU reference loop (the load-independent form of the
absolute `< 10 ms` it used to assert — the absolute form ejected a docs-only PR
at 52.8 ms, `forge t_430e21f7`, and the nightly fuzz lane at 56.7 ms on
2026-09-30 while the dedicated perf job passed in the same workflow). The
deterministic half lives in `tests/reorder_buffer_drain_budget.rs`: it counts
allocations under a `#[global_allocator]` hook (the drain must make ONE output
allocation regardless of message count — measured 1 allocation / 32 bytes per
message, constant from 1000 to 4000 messages) and asserts the per-message drain
cost stays linear. On an idle box the drain is ~0.16 ms for 1000 messages, and
the drain/reference-loop ratio holds at 0.72–0.80 from 0 to 576 competing
threads on an 18-core host, which is why the ratio form does not flake. The
structural invariants (completeness, `t0` order, arrival order within equal
`t0`, contiguous ready prefix, capacity/`len`) are pinned in
`src/accord/reorder_buffer.rs`, including a differential test against a flat
reference model.

The multi-node `TestCluster` harness (`tests/common/raft_harness.rs`) runs
openraft with short timers (50 ms heartbeat, 200–400 ms election). To keep
election convergence deterministic when `cargo test` runs many runtime-heavy test
binaries in parallel, the harness holds one of `K = ceil(cores/4)`
**cross-process** slots (an `fs2` advisory file lock) for each cluster's lifetime,
bounding aggregate raft-worker oversubscription. Leader-dependent setup uses
`require_leader(timeout)`, which fails loud at the real precondition rather than
panicking later in `leader_node()`.

### Write admission

`WritePath::write` and logged `write_batch` await the local storage engine's
per-table pressure gate before dispatching direct, pair, or cluster writes.
The gate uses async notification/deadline waiting only in the soft-pressure
zone; the storage write keeps its synchronous hard-limit check as the final
guard. Batch admission is preflighted before any logged mutation is applied.

## Specs

- [Architecture overview](specs/overview.md) — subsystem map, invariants, position
- [Data flow](specs/data-flow.md) — tunable-CL write + Accord transaction diagrams
- [FMEA / known issues](specs/fmea.md) — ranked failure modes + real evidence gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later

Related reference specs: `specs/reference/cluster-formation-architecture.md`,
`specs/reference/anti-entropy-repair-architecture.md`,
`specs/decisions/015-multi-dc-raft-per-dc-accord.md`,
`specs/todo/jepsen-e2e-test-plan.md`.

### Cell payload boundary

Raft cell DTOs carry `CellBytes` and serialize the same byte sequence as
the former owned vector. Frozen legacy-format tests cover this boundary; replay
identities and digest ordering are unchanged.


### PostgreSQL table incarnation isolation (2026-10-26)

PostgreSQL replica apply acquires each MVCC observer's lifecycle lease before preparing row images and retains the leases through the complete atomic storage batch and publication. Stale table UUIDs reject the whole batch before any storage effect; a fresh applier also rejects replay into a replacement incarnation. Schema/storage reconciliation uses synchronous lifecycle write fences with the lifecycle fence acquired before registry/storage locks; no guard spans an await. PostgreSQL metadata without incarnation UUIDs requires explicit upgrade handling and is refused by the new observer.

Raft restore retires physical rows when authoritative incoming schema names a different UUID, then installs the replacement; storage/schema reconciliation errors propagate instead of reporting a successful snapshot. Direct DDL and pair catch-up retain one write fence across registry and storage transitions. The all-serving TRUNCATE fan-out is a separate raw-marker path and is not covered by the MVCC observer lease.

Storage schemas now persist the authoritative UUID in the reserved `ferrosa.table_id` extension (overwriting caller-supplied values). Restore prefers that provenance, with the local schema registry supplying legacy provenance when available. Unidentified data or malformed UUID metadata is refused before any table is retired; recoverable data is preserved for explicit repair. Empty registrations can adopt the incoming schema.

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


### Raft canonical projection ordering

Canonical system-table persistence is a node-local projection of the ordered Raft
log. Normal apply entries share one retained durability group until a destructive
operation needs its next asynchronous compaction drain. Ordered projection writes
finish before one explicit commit-log fence and group publication; groups with no
projection writes add no fence. This does not change ordinary data-write sync policy
or isolate shared physical effects before publication.

Permission projections replace the complete resource permission set. Their local
timestamps advance beyond the stored resource cell and row tombstone, including
when the wall clock ties or moves backwards; exhaustion is a storage failure. This
requires the existing single Raft projection writer and retained-job ordering. It
is not a deterministic cross-node cell timestamp or an authorization for concurrent
direct mutations of canonical rows. Normal repair and rebalance exclude system
keyspaces; arbitrary cross-node reconciliation of these local projection files is
not covered by this contract.


An owned apply group survives waiter cancellation; a not-yet-transferred input
suffix is still caller-owned. The runtime preserves its first required committed
index and requires a later input to begin there. The Raft caller supplies the
original contiguous committed entries. Reissuing that missing prefix
restores normal progress without a poison latch. A successful authoritative
snapshot advances the requirement to its next index instead of permitting a gap.
The pinned OpenRaft worker owns and awaits complete input batches; this runtime
fence also makes direct trait cancellation refuse silent loss of a mixed suffix.
It is not a persistent incomplete-effect journal.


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

Group recovery has a separate retirement operation from the global Pair handoff.
It fences one group, stops its actual Core, drains its state-machine owner and
owned jobs, and reports observed applied/committed/purged positions and failures.
Other groups are not physically stopped. The opaque retirement scope does not
clear a fault, authorize storage adoption, or reopen traffic; no release exists
without verified live-storage activation. Normal and rebuilt state machines and
log readers share the controller's recovery admission.


Recovery sessions retain a durable pre-effect guard beside each Raft group directory. The guard is armed before an apply group's physical effects and settles once they all complete, so a restart after completed applies replays the un-snapshotted log tail as normal. Only a group interrupted mid-effect, or one whose apply failed or panicked, is an unsafe restart. After an unsafe restart, native startup keeps admission closed, drains that group’s actual state-machine owner, and records the retirement scope plus committed and purged bounds for repair preparation. Repeated peer discovery retains that session rather than reopening its files. Preparation does not authorize data installation, Core replacement, or healthy admission; verified physical-data installation and the corresponding release path remain unfinished.

## Scored full-text search (2026-12-06)

Cluster full-text search has a scored path gated by `CAP_FULLTEXT_SCORED`
(handshake bit 12). `FulltextSearchScoredRequest`/`Response` (wire types
`0x6C`/`0x6D`) carry `(doc_key, score)` pairs; the coordinator merges replicas
by maximum score per doc key, sorts score descending with a doc-key tie-break,
and applies the global LIMIT. Peers that do not advertise the capability fail
cleanly instead of receiving an unknown message type. The legacy key-only
`fulltext_search` API and streaming path remain available.

## The bulk-streaming kill switches (t_73e930d3)

`bulk_streaming` owns the `FERROSA_BULK_STREAMING_*` grammar
(`bulk_streaming_enabled`, `RANGE_READ_ENV`, `FULLTEXT_ENV`,
`range_reads_from_env`). `WritePath::streaming_range_reads()` says whether this
node serves range scans through the streaming path; with
`FERROSA_BULK_STREAMING_RANGE_READ=0` every `range_read_*stream*` entry point,
projected and unprojected, refuses rather than return a partial scan.

### Standalone PostgreSQL extension registration

Pair and Raft schema projections initialize vector_extension to None.
The PostgreSQL built-in registration belongs to a standalone database and
does not change the peer wire format. Pair and cluster nodes cannot install
the extension through their DDL paths.

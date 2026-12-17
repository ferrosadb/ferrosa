---
crate: ferrosa-cluster
doc: roadmap
last_updated: 2026-12-11
---

# ferrosa-cluster — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), in-code deprecation markers,
reference/decision specs, and the dependency/usage review. Ordered by value.

## Recently addressed

- **No task per write for post-quorum stragglers (2026-12-14, t_893c8af8,
  CL-98).** The replica writes still pending when a client is answered were
  drained by one spawned task per write (3.6% of node CPU in a lab flame
  graph). They now go to long-lived drainer shards (`post_quorum_drainer.rs`)
  under the same CL-96 drain budget and permits; overflow falls back to a task,
  counted and logged. A cancelled coordinator's pending writes are now hinted
  too. Tests: `coordinator::write::straggler_tests::*` (timeout, failure and
  ack stragglers through both write entry points; a write keeps no task of its
  own, red before), `post_quorum_drainer::tests::*`,
  `write_acknowledged_locally_leaves_no_task_for_the_remote_replicas`. Bench:
  `benches/post_quorum_fanout.rs`. Open: lab triage run to measure the CPU
  saving (t_ebdc3828 tracks the Mac bench's wall-time question on the #741
  design).

- **Write admission held through the post-quorum drain (2026-12-12,
  t_7f337dc6, CL-96).** A write's admission permit now goes back when its
  client is answered; the replicas still outstanding run under a separate
  `post_quorum_drain_limit` budget (4096), and a full budget falls back to
  holding the client permit, counted and logged. `[cluster]
  write_concurrency_limit` and `post_quorum_drain_limit` are `ferrosa.toml`
  keys, and a malformed value refuses startup. Lab A/B on the 100k step pending.

- **Request futures sized by cold paths (2026-12-11, t_7cba4b23).** Every CQL
  request's spawned task holds the write or read future it awaits, and those
  were sized by paths a request rarely takes: `WritePath::write` 6352 B (the
  pair arm inline), the coordinator reads 7072-7248 B (peer dials and read
  repair inline), each remote replica write 5728 B (boxed once per replica
  per write). Boxing the pair arm, the full refetch, read repair and (in
  ferrosa-net) the dial: `WritePath::write` 688 B, reads 3800-3976 B, remote
  replica write 2456 B (`cluster_request_futures_stay_small`,
  `remote_replica_write_future_stays_small`). **Next:** the reads are still
  near one page; the CL=ONE and quorum gather share one future.
- **Per-request replica lookup allocated and SipHashed (2026-12-11).** The lab
  profile put `TokenRing::nts_replicas` at 2.2% of node CPU (9 allocations per
  call on the 3-node RF3 ring, 13 on a two-DC ring). Its scratch state moved to
  inline vectors; the result `Vec` is the only allocation. Pinned by
  `tests/nts_replicas_alloc.rs`, equivalence to the old algorithm by the
  `nts_replicas_matches_the_hashmap_reference` proptest.

- **A caller that stopped waiting stranded its Accord transaction (CL-93,
  t_7f4b2649).** `run_transaction` now runs the protocol on its own task, so a
  dropped caller future (timeout, closed connection, advisory-lock renewal at its
  fence deadline) can no longer cancel the Commit/Apply fan-out after the local
  commit. Regression:
  `a_caller_that_drops_run_transaction_after_the_local_commit_does_not_strand_the_txn`.

- **No hard bounds on streamed data (CL-56/57/58).** Three data-path caps that
  either refused or silently truncated data are gone: the row-stream receiver's
  `DEFAULT_STREAM_MAX_MUTATIONS`/`DEFAULT_STREAM_MAX_BYTES` refusal (now a tunable
  resident buffer, `FERROSA_STREAM_RESIDENT_BUFFER_BYTES`, that SPILLS to the staging
  file); the `system_table_loader` `read_range(.., 10_000)` silent tail-drop (now a
  streaming `walk_token_range`); and the bootstrap row-fallback `BOUNDED_ROW_FALLBACK_LIMIT`
  silent tail-drop (now `TableStreamPlan::StreamRows` + a streaming walk). Each removal
  landed red-first. Remaining resource bounds (Accord fan-out window, repair chunk sizes,
  hint byte budget, peer-count maps, rejoin backoff, net lane capacities) are kept and
  documented in the crate README's cap census.

- **Region-REFERENCE Apply wire (CL-52).** `MsgType::AccordApplyV2Region` (0x7E),
  gated on `CAP_ACCORD_APPLY_REGION` (1<<4): the Apply frame is now a capnp HEADER
  (`txnId` + a parallel `offsets`/`lengths` index) followed by ONE contiguous REGION
  of the peer's mutation payload bytes. The coordinator writes the spill's borrowed
  mmap slices (`WriteSetSpill::entry`) straight into the region — no per-entry capnp
  struct, no key on the wire — and the peer's `decode_accord_apply_v2_region` reads
  entries BY OFFSET from a borrowed view, with no owned per-entry wire structure. A
  peer that did not advertise the bit still receives the inline capnp (or bincode)
  frame. `frame_bytes` shrinks (test: `region_apply_frame_is_smaller_than_the_inline_capnp_frame`).
  Still to measure on the same 4 GB nodes at N=1e6: `frame_bytes`, `serialize_ms`,
  `fanout_ms`, `max_ack_ms`, peer apply and per-node RSS.
- **Interim jsonb gate on leaving standalone — REMOVED (T-300, D24).**
  Transitions out of standalone and non-standalone startup are no longer refused
  on account of jsonb columns: jsonb is a first-class data type and replicates on
  every topology with no flag. The `/readyz` follow-up is moot, and the T-154b
  ledger replacement is dropped — the gate was removed as the defect, so there is
  nothing to surface or replace.

- **Wide-partition scan / write lane isolation (CL-17, t_82052066).** Remote
  unbounded partition pages now use `Lane::Bulk`, leaving `Lane::Data` for
  bounded reads and mutation fan-out. Unit tests pin the classification and a
  timeout-differential RPC test proves a slow unbounded page receives the Bulk
  timeout. A native three-node replay of the 69K-row incident remains the live
  closure gate.

- **Keyed secondary-index fixed latency floor (t_2f174c97 / CL-17).** The
  partition-scoped coordinator previously waited for every replica even at CL
  ONE, so one slow peer imposed the three-second Bulk timeout. It now returns
  after the requested consistency threshold succeeds and fails loudly when that
  threshold cannot be met.

- **Same-host cluster reverse-address collapse (CL-16).** Live launchd evidence
  showed node3 recovering a three-member ring whose three addresses all pointed
  at node3's `:17002`; node1/node2 consequently stayed in pair mode. Inbound
  peer handling now prefers the handshake-advertised endpoint, including its
  distinct port, and falls back compatibly for older peers. Focused selection +
  fallback tests are green; rebuilding the live launchd cluster remains the
  closure gate.

- **Paged-scan fail-loud completion contract (t_a0f922a3 bug #2).** The N-way
  merge concludes a scan complete once every source stream ends; that inference
  ("channel closed ⇒ replica exhausted") is only sound when the per-replica
  `WindowedReplicaForwarder` closed cleanly. Added a `clean_end` flag set only at
  genuine exhaustion (`Completed { resume: None }`) or a deliberate consumer
  abandon, and wrapped every source stream in `clean_end_guarded_stream`: a close
  WITHOUT that flag now emits one loud, retryable `Internal` error instead of a
  silent `None`, so an unexpected forwarder end (panic / future refactor) fails
  the scan loudly rather than returning a silent partial with `has_more = false`.
  Observability: `forwarder_diag::{error_send_dropped, continuations_fired}`.
  Tests: `range_read_stream` unit guard tests +
  `range_scan_multi_replica_paging` disjoint-data / many-windows-per-page
  harness. **Note:** the exact live truncation was NOT in the coordinator
  merge/forwarder at all — see the root cause below.

- **Paged SCAN under-delivered a non-deterministic subset (Bug B, shared root
  with COUNT over-count / storage FMEA ST-13).** The coordinated paged
  `SELECT *` of `agent_memory.typed_edges` returned a subset of the 21168 rows
  (observed 11506 / 21102 across runs) even pinned to a node holding every row.
  Root cause is NOT in `run_fragment_merge_nway` or the paging cursor (both
  verified correct over synthetic adversarial inputs AND the real capture): it is
  the storage range-merger `partition_into_disjoint_runs` fusing overlapping,
  non-byte-comparable-bounded SSTables into one concatenated run, so the merge
  heap never grouped shared partition keys and per-key duplicates were mishandled
  — COUNT over-counted, the row scan over-dropped during dedup. Fixed by the
  decode-guarded `group_disjoint_runs_by_key` (commit `c8035d37`, which
  explicitly covers "both the COUNT(*) metadata merger and the row-scan merger").
  Regression: `range_read_stream::real_typed_edges_paged_scan_delivers_every_distinct_row`
  drives the REAL `run_fragment_merge_nway` per page with a mid-partition cursor
  over the captured 3-node SSTables (`live-infra-tests` +
  `FERROSA_TEST_TYPED_EDGES_DIR`, expects 21168, zero dropped). Reverting the run
  grouping to the raw-bytes form makes it drop genuine rows (demonstrated RED).
  Plus synthetic always-on guards
  (`nway_merge_wide_partition_{identical_on_all_replicas,disjoint_subsets,misaligned_fragment_boundaries}`).
  Live RF=3 re-validation on the real `typed_edges` shape is the orchestrator's
  remaining confirmation step.

- **`COUNT(*)` counted the local replica subset, not the ring (forge
  t_8c4e44e8 — residual).** The 2026-06 fix (`74e42c3f`) made
  `coordinate_range_count` reuse the CL/RF fan-out decision, but keyed it on the
  coordinator's `default_rf` — the MAX RF across every user keyspace, frozen at
  formation by `resolve_formation_rf`. Any cluster containing a keyspace with
  `RF == node_count` therefore sets `default_rf == node_count`, and the
  local-only fast path then ran for EVERY table, including lower-RF keyspaces
  where the node owns only its share of the ring. `SELECT count(*)` returned
  ~`rows/node_count` (observed `40 of 120` on a 3-node cluster with an RF=3
  keyspace present), while a full `SELECT` fanned out and returned every row.
  Fixed by threading the TABLE's `ReplicationStrategy` from the router
  (`keyspace_strategy`) through `WritePath::count_range_with` /
  `count_range_matching_with` into `coordinate_range_count_matching`, and
  gating the fast path on `strategy.replication_factor()` instead of
  `self.default_rf`. `RF >= node_count` tables keep the exact local metadata
  fast path; `RF < node_count` tables fan out and token-dedup. Regression:
  `tests/count_star_ring_scope.rs` — a real 3-node loopback cluster in the
  production topology (each node owns a disjoint third, `default_rf = 3`,
  `CL=ONE`, `RF=1` SimpleStrategy) must count the whole ring. RED on
  `40 of 120` before the change; neutering the gate back to `self.default_rf`
  restores the RED.

- **Paged multi-replica stream lifecycle (t_dc729b1d / t_3fc6be3c, CL-14).**
  Fixed the phantom `expected_seq=0 observed_seq=5` gap-close on every abandoned
  page (seq-state creation now gated on route liveness; no-state+no-route is a
  terminal straggler and drops silently; genuine gaps on live routes still close
  loudly, counted by `StreamFrameRouter::route_closures()`), and the coordinator
  now actually FIRES `RangeReadStreamCancel` from the per-replica forwarder task
  whenever a stream ends without Done (consumer abandoned a page / errored), with
  the Cancel MsgType registered on the producer side. `run_fragment_merge_nway`
  also races the merge core against `out_tx.closed()` so an abandoned consumer
  aborts the merge while it is parked on a stalled source; deterministic pin:
  `range_read_stream::tests::nway_merge_consumer_drop_aborts_when_parked_on_stalled_source`.
  Counter-asserted 3-node loopback harness: `tests/range_scan_multi_replica_paging.rs`.
  **Follow-up before closing:** live RF=3 validation on fmem-dev (viz WS run +
  15k-row 3-page `SELECT id`) — the reverted predecessor (3ec30240, Drop-guard
  cancel) passed in-process tests but sent zero cancels live.
- **Multi-key Accord — additive V2 wire foundation + `new_multi` API (Phase 1).**
  Multi-key (multi-partition) transactions will travel on new
  `AccordPreAcceptV2`/`AccordApplyV2` message codes (bincode is not
  self-describing, so the single-key payloads keep their exact bytes). Landed so
  far: `WriteSetEntry` + `ApplyV2Payload` wire types, the reserved net message
  codes (round-trip tested in `ferrosa-net`), and
  `AccordCoordinatorDriver::new_multi(write_set)` (with `new` delegating as the
  one-entry degenerate case) so the CQL/Postgres front-ends can be built against
  the API in parallel. Single-key LWT is unchanged.
- **Multi-key Accord — execution wired (Phase 2/3, re-keyed apply).** The
  fail-loud `MultiKeyNotYetExecutable` guard is **removed**; multi-key
  transactions now execute end-to-end in-process:
  - `DepWaitApplier::try_apply_writeset` parks a transaction's WHOLE write-set
    (`pending: HashMap<TxnId, ParkedApply>`) and applies every key on
    resolve — no write 2..N is dropped while parked. A park whose payloads reach
    the staging floor is held as `ParkedWriteSet::Staged` (`Arc<WriteSetSpill>` +
    indices) so its residency is bounded, and a park that outlives the bound is
    reported, never dropped (CL-109).
  - `StorageApplier::apply_writeset` commits all of a txn's partitions through ONE
    atomic `apply_batch` (all-or-nothing: a failure on any key persists none —
    chosen over the spec's per-key loop to guarantee no torn multi-key apply).
  - `EngineStorageApplier` idempotency is keyed by `(txn_id, partition_key, t)`
    (was `(txn_id, t)`), so same-`t` writes to different keys of one txn each
    persist instead of being deduped.
  - `AccordStateMachine::handle_apply_writeset` dedups the per-write applied list
    by `TxnId`, so the protocol-log marker is fsynced / the txn advanced to
    `Applied` exactly once (not once per key).
  - `run_transaction` builds a per-shard participant
    (`ParticipantSet::from_per_key` via the `with_per_key_replicas` resolver) and
    fans a per-replica `AccordApplyV2` (scoped to each replica's owned keys) out
    under per-shard quorum; the `AccordApplyV2` inbound handler applies the
    write-set it was sent. Conflict ordering still uses the representative first
    key — full per-key `PreAcceptV2` dep union is the remaining follow-up.
  - In-process verified (DepWait/engine/state-machine/handler/coordinator unit +
    BDD + property tests for no-lost-write/exactly-once, dep-order, idempotent
    replay, atomic visibility). The live cross-shard bank-transfer e2e is the
    CI gate (`t_afa3ee86`).
- **Replica apply path is now dep-ordered (Phase 0, t_59629c9b).** `handle_apply`
  used to call the storage applier **directly**, ignoring the transaction's
  dependency set — so an `Apply(B)` delivered before its dependency `A` applied
  would persist `B` out of order. It now routes every real write through the
  `DepWaitApplier`: a mutation persists only once all of its dependencies have
  applied on this replica, otherwise it parks and the cascade applies it (in
  dependency order) when the last dependency lands. `try_apply`/`cascade`/
  `notify_applied` return the `(txn_id, data)` of every transaction actually
  persisted, and the state machine runs its post-apply bookkeeping
  (`bookkeep_applied`: protocol-log marker → `Applied` flag → conflict-index GC →
  ReadVote wake) for exactly those. The storage write precedes the marker and the
  applier is idempotent on `(txn_id, t)`, so a crash between them is recovered by
  the maintenance retry (CL-109) — never a falsely-`Applied` txn.
  **Correction (R0 journal slice, 2026-10-12):** that sentence must not be read as
  "a marker fsync failure leaves the txn Committed". The marker is the journal's
  *record*; the storage write is the durability instant, so `bookkeep_applied` now
  decides the marker write and the ack together through
  `applied_journal::record_applied_marker` (`AppliedAck::Ack` / `Withhold`). It
  advances the txn to `Applied` — which is what the ack gate waits for — whenever
  the rows are durable, and withholds the ack only for a no-write finalize, where
  the marker really is the sole durable record. Withholding an ack on a durable row
  is finding G1: the coordinator reports `TxnAbandoned` while the row is readable
  (`apply_acks_when_the_rows_are_durable_even_if_the_marker_fsync_fails`). This is the single-key
  prerequisite for the multi-key/multi-partition transaction work (Phases 1+).
  Regression test: `sm_apply_is_dep_ordered_parks_until_dependency_applies`.
  **R6a abandon-decision split (2026-10-12):** the retryable `TxnAbandoned` is now
  reserved for a transaction with **zero verified Apply acks**. The apply fan-out
  reports `ApplyFanout { quorum_reached, peer_acks }` (distinct remote verified
  `ApplyOK`s; the coordinator's deferred self-ack is excluded), and ANY verified ack
  — a replica writes its rows durably before it acks — turns an unmet quorum into a
  non-retryable committed-and-converging error instead of the abandon, because a
  retry would double-apply. See `specs/reference/commit-path-refactor-plan.md` R6a and
  `coordinator::tests::a_partial_apply_below_quorum_is_not_reported_as_a_retryable_abandon`.
- **Dep-wait cascade replayed queued txns with empty data — fixed (PR #159).**
  `DepWaitApplier` parked dependency waiters but never stored their mutation, so
  when the last dependency resolved the cascade re-applied each waiter with
  `ApplyMutation { data: vec![] }` — silently dropping the write. It now parks the
  real mutation and replays it (transitively); applier errors fail loud rather than
  committing a lost write. `NoopStorageApplier` now records payloads so this is
  regression-tested. (The previously-open follow-up — route `handle_apply` itself
  through `DepWaitApplier` — is now done; see the dep-ordered apply entry above.)
- **A stalled key costs memory in proportion to its backlog, not its square
  (CL-112, t_243e5110).** `ferrosa_common::accord_deps::DepSet` shares blocks between
  similar dependency lists, and the wait graph reads those lists instead of storing
  edges. Pinned by `a_stalled_backlog_costs_the_same_per_transaction_at_every_size`.
  Still open: a transaction whose Apply never arrives is not fetched from a peer, so
  the backlog grows until it is (t_1cd00fbb).
- **Parked write-sets are spillable.**
  `DepWaitApplier::pending` used to hold the FULL owned write-set per parked
  transaction with no cap, prune, spill or TTL, so a park whose dependency never
  arrives (an abandoned dep, a lost apply, a dead coordinator) retained its whole
  write-set in RAM forever — while the dep-wait graph pruned its own bookkeeping.
  Now a parked write-set whose payloads reach the staging floor is `Staged`
  (`Arc<WriteSetSpill>` + per-entry indices), bounded by the buffer not the payload
  (`parked_write_sets_spill_so_residency_is_bounded_not_proportional_to_payload`,
  negative control `control_resident_parks_grow_with_the_payload_when_staging_is_disabled`),
  and an unresolvable park was reclaimed by time. **Reclaiming was itself a defect
  and is gone** (CL-109, t_243e5110): it dropped committed write-sets. This
  also supersedes 30a776eb's "owned bytes are structurally required" claim: an
  `Arc<WriteSetSpill>` is `'static`, so the blocking closure can own it and borrow
  the mapping inside
  (`an_arc_owned_by_the_static_closure_lets_the_mapping_be_borrowed_inside`).
  **Landed:** the coordinator's own local apply now takes the same borrow. For a
  STAGED write-set `apply_phase_within` hands the `Arc<WriteSetSpill>` into the
  `'static` `on_state_machine` closure and borrows the mapping INSIDE it, applying
  through `AccordStateMachine::handle_apply_writeset_borrowed` →
  `DepWaitApplier::try_apply_writeset_borrowed` → `StorageApplier::apply_writeset_borrowed`
  (`MutationView`), so no owned `Vec<u8>` is materialized per entry. A RESIDENT
  (small) write-set keeps the legacy owned path, and only the park path — where the
  bytes must outlive the call — materializes them.
  (`staged_writeset_apply_hands_the_applier_the_spill_mapping_not_a_copy`, whose
  negative control drives the owned path through the same probe.)
- **The Accord dependency-cycle search is one bidirectional search per
  registration, not a full re-walk per dependency (CL-103, t_41fc23b5).** Measured
  by counter: the per-dependency DFS's work per edge doubled with every doubling of
  a dense parked backlog (median ratio 2.02); the single search holds it flat.
  Open: the search still runs under the graph lock and is bounded by the smaller
  reachable side, which only the parked backlog (time-bounded, not count-bounded)
  limits; the parked backlog's resident deps are tracked separately.
- **Every apply-path idempotency structure is now bounded by the replay window
  (CL-61).** `EngineStorageApplier::applied` (an owned partition key per applied
  mutation), `NoopStorageApplier`'s `applied` + `payloads` logs, and the dep-wait
  graph's own `applied`/`aborted` sets all grew for the life of the process. All
  now prune in the SAME maintenance step as the applied-txn prune: the applier
  sets on the decided-transaction retention FLOOR
  (`StorageApplier::prune_applied_below`), the graph by EXACT pruned id
  (`DepWaitGraph::forget`). No size cap anywhere. Measured: three identical
  rounds hold **400 entries / 29 090 B each** where the pre-fix set grew
  **400 → 800 → 1 200 entries** (29 090 → 58 180 → 87 270 B); the negative control
  (`a_watermark_past_a_live_transaction_drops_the_guard_and_double_applies`) shows
  an over-eager prune double-applying a replay. Residual: a late
  `Accept`/`Commit`/`Recover` for an already-applied, floor-covered id (those
  handlers do not consult `finalized.decided`) is bounded only by the same 60 s
  replay horizon the finalized floor already assumes.
- **Cluster-wide `fts_match` scatter-gather (BUG-F-007 / t_0d08aa43).** `fts_match`
  carries no partition key, so its hits span every token range, but the served
  path consulted only the coordinator's local FTI — returning 0/1
  non-deterministically depending on which node coordinated. Added a
  `FulltextSearchRequest`/`Response` internode RPC + `FulltextSearchHandler`, a
  `ClusterCoordinator::coordinate_fulltext_search` that fans out to every node and
  unions/de-dupes the matching keys, and `WritePath::fulltext_search`
  (Direct/Pair → local, Cluster → fan-out). The CQL router now routes the FTI
  lookup through the write path. In-process 2-node fan-out + dedup test in
  `coordinator/read.rs`.
- **Replica-side `fts_match` memory bound (t_ee98faa0 layer 2).** After the
  coordinator-side fix, one broad `fts_match('memory') LIMIT 10` still
  OOM-killed all three 2 GiB replicas at once inside each replica's
  `fulltext_search`. The query-derived `LIMIT k` is now pushed down end-to-end
  (`WritePath::fulltext_search(.., limit)` →
  `coordinate_fulltext_search(.., limit)` →
  `FulltextSearchRequestPayload.limit` → engine top-k / streaming sidecar
  search in `ferrosa-storage`/`ferrosa-index`), so each replica holds O(k) and
  the union is ≤ replicas × k keys. The CQL router escalates k geometrically
  when post-filtering exhausts the bounded hit set (completeness preserved —
  no server-side caps). NOTE: `FulltextSearchRequestPayload` gained a bincode
  field — internode wire change; upgrade all nodes together.

## Now (highest value)

- **Recover a dependency stranded by a crashed coordinator (CL-93 residual).**
  A coordinator that dies after committing locally leaves its transaction
  `Accepted`/`Committed` on the peers, and every later read on its keys
  dep-waits, stalls and abstains until the peers restart. `RecoveryCoordinator`
  exists but is not driven from the dep-wait stall path, and cannot simply be:
  the write set travels only in Apply, so no peer can learn a committed
  transaction's writes, and a peer-driven no-write finalize could race an Apply
  still in flight from the old coordinator. Needs a protocol decision first:
  replicate the write set (or its digest plus a fetch path) before Commit, or
  fence Apply by ballot so a recovery's outcome cannot interleave with the old
  coordinator's.

- **Bound coordinator-side range-scan memory (`t_3fc6be3c` / `t_ee98faa0`).**
  Root CONFIRMED: `coordinator::stream_consumer::consume_range_stream` accumulates
  EVERY partition from EVERY replica into `StreamConsumeOutcome.partitions`, and
  `coordinator::range_read_stream::coordinate_range_read_stream_limited_rows` then
  `all_partitions.extend(outcome.partitions)` — peak = O(result). This is what
  OOM-killed the coordinator on the live `fts_match` content scan and multi-page
  projected scans, at the intentional 2 GiB cap. The replica *producer*
  (`handle_stream_request` → chunked `emit_chunk`) and the coordinator's *Stream*
  API (`range_read_stream_all_with`) are already bounded; the `Vec<Partition>`-
  returning consume path is not. A faithful in-process RED that drives the REAL
  wire serialization + `consume_range_stream` (peak grows with N; producer stays
  flat) is committed in
  `tests/replica_scan_serialization_memory_bound.rs`, plus a gated fly.io
  multi-node harness (`deploy/fly-stream-scan/`, feature `live-infra-tests` +
  `FERROSA_TEST_FLY`). FIX (pending, cross-crate): convert `consume_range_stream`
  + `coordinate_range_read_stream_limited_rows` to yield partitions through a
  bounded channel and rewire `WritePath::range_read` callers (the CQL
  SELECT/ALLOW-FILTERING/FTS-content-scan surface) to consume the stream
  partition-at-a-time. NEVER raise the 2 GiB cap — bounded memory is the fix.
- **Build the external Jepsen harness (FMEA CL-1).** `ferrosa-jepsen` is designed
  and approved (`specs/todo/jepsen-e2e-test-plan.md`) but not built. It is the only
  thing that converts "Accord/Raft is *tested*" into "*validated under real
  partitions, clock skew, and disk faults*". This is the single highest-leverage
  item — it also gates Now-item #2.
- **Add cross-DC + apply-seam failure cases to the transaction tests (CL-4, CL-5).**
  The cross-DC adapter has no in-crate failure test, and the storage-apply seam is
  tested only with `NoopStorageApplier`. Add deterministic crash-at-apply and
  cross-DC partition scenarios now (cheap), pending the full Jepsen run.

## Next

- **Compress the Apply region (owner directive; measure first).** The handshake
  already negotiates a codec (`supportedCompression`/`chosenCompression`,
  `FLAG_COMPRESSED`) and `lz4_flex`/`snap` are already dependencies, but **no codec is
  applied to any frame body** — negotiate-then-ignore. The region-REFERENCE body is the
  one place to apply it: compress the CONTIGUOUS REGION in blocked form (never
  per-entry), the peer decompresses into its own buffer and addresses entries by
  `(offset, length)`. Capability-gated and version-skew safe like the region bit. Do
  NOT apply it blindly: the peer round trip is `transport + deserialize + apply`, so if
  the transport term is CPU/deserialize-bound, compression makes it slower. Measure the
  transport byte-vs-CPU split, then compare `frame_bytes`/`max_ack_ms`/peer apply
  compressed vs uncompressed, and leave it off by default if `max_ack_ms` does not move.
  Note in any commit that `pgbench`'s repeated filler columns flatter any ratio.

- **A replica's failed fulltext search must not answer "no matches".**
  `FulltextSearchHandler` (and `IndexReadInPartitionHandler`) log a storage
  error at WARN and respond with an empty key set, so the coordinator unions a
  failed replica as if it had matched nothing. The response payload has no
  error field; adding one is a bincode wire change that needs the usual
  all-nodes-together upgrade note.
- **Retire the election-storm safety nets once Jepsen is clean (CL-2).**
  `election_guard.rs` (W4.11) and `snapshot_pusher.rs` (W4.12) are explicitly
  marked for deletion after a clean Jepsen window. Do NOT remove before CL-1
  closes — and note the guard is currently load-bearing, not redundant, because
  PreVote is disabled (CL-15): its network transport is unimplemented, so the
  build runs CheckQuorum-only. Track the two-week clean-window gate.
- **Implement the PreVote network transport, then re-enable it (CL-15).**
  Override `FerrosRaftNetwork::pre_vote` (`raft/network.rs`) and the fork's
  `PreCandidate` engine path so `raft_enable_pre_vote` can default back on
  (forge t_32cb5ad3). Until then pre-vote only subtracts liveness — see
  `specs/implemented/bug-cluster-formation-pre-vote-election-stall.md`.
- **Make write backpressure observable and tunable (CL-3).** `WRITE_CONCURRENCY_LIMIT`
  (128) is a hard constant. Add an admission/queue-depth metric and consider a
  configurable / per-tenant limit so operators can trade Raft-protection headroom
  against bulk-write throughput instead of hitting an opaque `Unavailable`.
- **Finish the `ApplyError` migration (raft state machine).** `ApplyError` types
  the engine-register path; remaining schema/system-writer failure sites still use
  `Other(String)`. Type them so apply failures are classified, not stringly.
- **Cross-DC Accord hardening (CL-11).** Reorder-buffer back-pressure policy beyond
  the alarm depth, and clock-skew runbook tie-in for the watermark stall path.

## Later

- **Hint TTL / time-based expiry (CL-7).** Today hints are only byte-budget-capped;
  a long-down peer overflows and triggers `needs_repair`. A time bound would let
  operators reason about hint freshness independent of volume.
- **Anti-entropy queue sizing + adaptive scheduling (CL-8).** Tune the 1024-deep
  queue and let the scheduler prioritise ranges with recent corruption signals
  rather than pure round-robin.
- **Merkle false-negative reduction (CL-10).** Investigate a second hash or
  configurable depth for high-divergence tables where the ~2⁻³² per-leaf
  false-negative rate is unacceptable.
- **Multi-DC SERIAL / LWT routing.** `cl_routing` currently returns
  `NotImplementedCrossDc` for multi-DC serial consistency (deferred). Implement
  cross-DC LWT when a consumer needs it.

## Non-goals

- **User-data durability/storage** — owned by `ferrosa-storage`; this crate routes
  and reconciles, it does not persist SSTables.
- **CQL / Bolt / SPARQL / Flight protocol framing and query planning** — owned by
  the front-end crates that call this one.
- **Putting user data through Raft** — Raft is metadata-only by design (keeps the
  log small and protects heartbeats); the data path stays on the coordinator.


### PostgreSQL table incarnation isolation (2026-10-26)

PostgreSQL replica apply acquires each MVCC observer's lifecycle lease before preparing row images and retains the leases through the complete atomic storage batch and publication. Stale table UUIDs reject the whole batch before any storage effect; a fresh applier also rejects replay into a replacement incarnation. Schema/storage reconciliation uses synchronous lifecycle write fences with the lifecycle fence acquired before registry/storage locks; no guard spans an await. PostgreSQL metadata without incarnation UUIDs requires explicit upgrade handling and is refused by the new observer.

Raft restore retires physical rows when authoritative incoming schema names a different UUID, then installs the replacement; storage/schema reconciliation errors propagate instead of reporting a successful snapshot. Direct DDL and pair catch-up retain one write fence across registry and storage transitions. The all-serving TRUNCATE fan-out is a separate raw-marker path and is not covered by the MVCC observer lease.

Storage schemas now persist the authoritative UUID in the reserved `ferrosa.table_id` extension (overwriting caller-supplied values). Restore prefers that provenance, with the local schema registry supplying legacy provenance when available. Unidentified data or malformed UUID metadata is refused before any table is retired; recoverable data is preserved for explicit repair. Empty registrations can adopt the incoming schema.

## Now

- Validate scored full-text search end-to-end: engine, CQL projection, cluster merge, and memory RRF consumption.

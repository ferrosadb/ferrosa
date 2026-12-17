---
crate: ferrosa-storage
doc: roadmap
last_updated: 2026-12-12
---

# ferrosa-storage — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), the suite-level active-work
notes, in-code module markers (`self_heal`/`index` extension points), and the
dependency/usage review. The crate has **no in-source `TODO`/`FIXME`** markers —
open work lives in specs and the items below.

## Done (recent)

- **Commit log v2 append CPU (t_30f20075, 2026-12-13).** Per-append cost on
  an M-series Mac (`benches/commitlog_append.rs`, lab-mean row 9 B key /
  150 B value): v2 113.8 ns to about 90 ns, v2 with D8 ids 121.3 ns to about
  95 ns; legacy 47-49 ns. One-pass staged encode, one snapshot load for the
  registry, a cheap in-memory name hash, a prefix scan, and a table-chained
  entry checksum (22.6 ns to 16.9 ns at a 174-byte body). Bytes unchanged.
  Then the engine's write passes the table's dense `TableKey`
  (`CommitLog::table_key`, cached on `TableState`), so a segment places the
  table by array index: v2 with D8 97.9 ns to 89.3 ns (lab mean), 86.0 ns to
  80.8 ns (fixture). Attribution (`pieces/*`, lab mean): body encode 25 ns,
  of which the varints 4.4 ns (6.3 ns fixture) against fixed-width integers;
  length, check byte and CRC about 26 ns; table lookup by name 5.8 ns (by key
  0); prefix lookup 1-2 ns; token check 4.3 ns; staging copy 3.6 ns.
  Encoding straight into the reservation (size pass, then encode) is no
  faster than stage and copy (52.2 vs 55.2 ns; 79 vs 67 ns fixture).
  Multi-writer (t_89479eb6, `benches/commitlog_append_mw.rs`, 200k appends,
  median of 5): with production defaults no inline section close happens
  (the 64 MiB max section exceeds the 32 MiB segment), slot waits are 0-8
  per run and one rotation per 32 MiB; the engine caches its `TableKey`, so
  the `table_key` mutex is off the hot path. Both formats hit the same
  shared-path ceiling (2-3.7M appends/s; 8 writers: legacy 2497 ns, v2 2615-
  2682 ns per append, periodic). The `write_entry` metric summed whole
  microseconds per append, so it counted only stalls of 1 us or more; at 16
  writers it read v2 about 2x legacy (1258 vs 667 ns) while wall time
  differed by under 5%, the lab's ratio. Done (t_52de2122): the append-path
  time metrics and the sync wait-writers and file-lock phases sum exact
  nanoseconds (names and units unchanged). Periodic, median of 5, timed path
  (`alloc` + `mark_dirty` + `sync_notify`) against wall ns per append,
  legacy / v2 keyed: 1 writer 218/307, 296/393; 8 writers 1621/2496,
  1874/2770; 16 writers 3507/4487, 2983/4041. The timed path is 65-78% of
  wall in both formats (the id mint, CDC and the timers are outside it), and
  its v2/legacy ratio (1.36, 1.16, 0.85) tracks wall's (1.28, 1.11, 0.90).
  `write_entry` alone reads v2/legacy 1.66, 1.43, 1.30: v2 encodes and
  checksums inside it. Follow-ups: slot false sharing (t_a813ac44), the
  shared ceiling (t_8757844c).
  Open: v2 still costs about 2x legacy per append (t_89479eb6); write-path
  hot spots outside the commit log are t_893c8af8, t_208693b6, t_acb502b6,
  t_f5e93a59, t_a1c9adff, t_9cfe2be0, t_25e32cfa.

- **Structured mutation ids in the v2 commit log (decision D8, 2026-12-13).**
  One generator (`ferrosa_common::mutation_id`) replaces the four UUIDv4 mint
  sites; v2 sections list each id prefix once and entries store a prefix index
  and counter delta. Lab-mean entry 190 B to 176 B at a prefix's first id and
  178 B about 100k ids later (282 B legacy). Descriptor v2 revision 1; pre-D8
  v2 segments are refused (FMEA ST-131..ST-134). Lean: `CommitLogFrame`
  `id_round_trip`, `mkId_injective`. The default stays `legacy`. Open: the lab
  proof run after lab-clv2; dbaas consume-once restore (t_681c13fa); keyed CDC
  `event_id` (t_c20dab62); catch-up digest (t_d3487d3e).

- **Commit log v2 on fnf framing, behind `commitlog_format` (2026-12-12).**
  Steps P0, P1 and P3 of `ferrosa-suite/specs/commitlog-fnf/project-plan.md`:
  a pure codec (`commitlog/v2_codec`), descriptor version 2 naming the
  partitioner, the D7 slot table, and replay that quarantines failed sections
  (FMEA ST-124..ST-130). The lab KeyValue entry drops from 233 B to 140 B. The
  default stays `legacy`. Review fixes (2026-12-13): a bounded slot wait with a
  fail-stop fence, non-idempotence derived from the cells, a reader that
  holds one section at a time, a constant-time table dictionary, and a
  trailer serialized once per registry snapshot. Open:
  - P2: Lean extraction of the codec;
  - P4: segment preallocation;
  - P5: a lab A/B run;
  - P6: flipping the default;
  - dropping the 16-byte id from idempotent cluster writes (123 B entry);
  - replay dedup of non-idempotent entries by id.

- **Table-tombstone probe without a skiplist search (2026-12-11).** Every
  partition read probed the reserved table-tombstone key in each memtable, a
  full skiplist search (0.3% of node CPU in the lab profile). The skiplist
  memtable now answers it from a flag until a truncate writes the key.
  A write to a key new to the memtable searched twice (`get` miss, then
  `get_or_insert_with`). Done 2026-12-14 (t_29273513): `put` calls
  `get_or_insert_with` once; the owned key it needs is a reference-count bump
  since keys share their bytes (t_7a1e2cc3).

- **Skiplist walk cost per write (open, needs a design decision).** After the
  one-walk change a write to an existing partition still costs about 1 us at
  200k partitions against about 0.18 us when the partition is cache-resident
  (`benches/memtable_put.rs`, shapes `existing` and `hot`): the cost is cache
  misses along the skiplist walk and into the partition, not retries or
  contention. Lowering it needs a different index shape (a hash index beside
  the skiplist for point writes and reads, token-range shards, or the B-tree
  memtable as default). Prototyped 2026-12-14 (t_dc47a388, branch
  `perf/memtable-hash-index`, not merged): a token-keyed sharded hash index
  beside the skiplist sharing an `Arc` slot with each node. Medians of three
  interleaved runs: existing-partition writes -30 to -42%, hot -11 to -49%,
  point get hits -45 to -57%, get misses -75 to -91%; but new-partition writes
  +19 to +60%, full scans +42 to +51% (the slot is one more dependent load per
  partition), and 554 -> 611 bytes per one-cell partition. Shipped behind
  `[storage] memtable_point_index` (default off) for a lab comparison; the
  default flips only if the lab shows it faster end to end.

- **Narrow-partition fragment allocation.** `RangeMerger` grows the output row
  vector on demand rather than reserving the full fragment bound per partition.
  The per-fragment row bound and continuation are retained; one-row capacity
  regression and wide-partition equivalence tests cover both invariants.
- **Shared memtable fragment cursors.** Retain the immutable source Arc and
  copy only requested row metadata; move rows when the source is unique.
  Already sorted rows avoid stable-sort scratch. A 20,000-row source's first
  one-row pull stays below 64 KiB of allocation traffic in regression tests.
  Noncanonical source ordering retains a sorted-index fallback; validating
  source order still scans its clustering keys before the first fragment.

- **Streaming write-set staging (`write_set_stage.rs`).** `WriteSetStage` is the
  streaming twin of `WriteSetSpill`: driven one payload at a time as rows arrive, it
  keeps a bounded resident prefix and spills the rest to a private temp file, so the
  front end that BUILDS a write-set never holds the bulk. `entry(i)` reads back in
  append order (resident slice or mmap slice) and fails loud on an un-staged index.
  The resident limit is a streaming BUFFER SIZE externalized as
  `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` (default 8 MiB), never a cap — a larger
  write-set spills. See FMEA ST-WS-02.
- **Two public helpers for the Postgres foreign-key front end.** `add_btree_index(table,
  name, column_position)` (the declaration half) and `read_by_index_exists(table, name,
  key_bytes)` (the read half) let `ferrosa-postgres`'s `FOREIGN KEY` enforcement build and
  probe a single-column BTree index without naming `ferrosa-index`'s `IndexType`.
  `read_by_index_exists` stops at the first posting (one lookup, never O(result)) and
  propagates the same fail-loud errors as `read_by_index_each` — an undeclared or
  not-current index is an error, never an empty "no such parent" answer. See
  `ferrosa-postgres/specs/roadmap.md` for the enforcement feature.

## Now (highest value)

- **Operator-facing durability guidance (FMEA ST-1).** The default `Periodic`
  sync strategy trades a bounded loss window for throughput. Make the per-table /
  per-deployment choice explicit (when to pick `Batch`/`Group`), and surface the
  active strategy + observed sync interval in metrics/health so the window is
  never assumed away. The window also covers a plain process kill (measured
  4 to 30 ms on macOS); whether `Periodic` should get each acknowledged entry
  into the page cache before the ack, as Cassandra's mmap'd segments do, is
  the open decision t_19e2541a.
- **Strict reader fan-in bound under full token overlap (FMEA ST-8).** Resident
  readers are pooled and digest walks stream, but the strict open-reader bound
  for fully-overlapping repair digests is still a separate acceptance gate rather
  than enforced in-engine. Land the gate so anti-entropy repair cannot blow the
  fmem cgroup.

## Next

- **Write-through follow-ups (FMEA ST-116, ST-140).** Lock a flush's index
  pages as they are written, with eviction; write `fnf` flushes through; measure
  and cut the flush write-verify read-back (t_ef98fe39).

- **Compaction cancel safety — cancellation itself (T-021,
  `compaction-cancel-safety.md`).** T-022 (durable replacement record, with
  the output generation chosen and reserved before the record is written,
  forge t_cb6fa288) and T-023 (startup reconciliation) landed and, between
  them, close every window the T-020 crash-sweep (`cancel_harness_*`/
  `cancel_crash_sweep_*`) exercises — including window E (input retirement
  stopping partway through the input list) at the sweep's per-generation
  granularity, and the `AfterPromote` sub-window of C that T-022's initial
  landing left open (a crash between promotion and a since-removed
  post-promotion `output_gen` correction). No `cancel_crash_sweep_*` case is
  feature-gated any more; the `known-open-window` feature was deleted
  2026-09-26. **Remaining scope, still open:**
  - **T-021 itself: actual cancellation.** Nothing today can interrupt an
    in-flight compaction early (shutdown still joins every worker and waits
    out the merge) — the crash-sweep only proves what a *crash* leaves
    behind, not that a *voluntary* cancel is fast or possible at all.
- **Remove index artifacts with the generation they index (FMEA ST-58).**
  T-024 now removes all sidecars during compaction. The separate
  `delete_sstable_files` eviction path and historical debris still require
  investigation; previously each retired generation left its
  `.sidecar`, `FTI-` and `VEC-` files behind (5,122 FTI sidecars against 11 live
  SSTables per node on one cluster). The query path no longer reads them, but
  they cost disk, and a one-time sweep is needed for tables that already
  accumulated them. Deleting must respect S3-evicted generations whose sidecars
  are still live.
- **Proactive disk-pressure flush throttle (FMEA ST-4).** Beyond the
  `local_disk_free_reserve_bytes` fail-closed admission gate, add an earlier
  signal that throttles/accelerates flush+upload as local NVMe usage climbs, so
  writes degrade gracefully instead of hitting the hard reserve.
- **Self-heal controller: drain + converge actions.** The control loop +
  quarantine action (the first vertical slice) are implemented; compaction-driven
  drain, anti-entropy converge, and divergence detection are marked as explicit
  follow-ups in `self_heal/mod.rs`. Each remediation must stay bounded before the
  controller runs without an operator.
- **End-to-end PITR hardening (FMEA ST-10).** Snapshot/restore + commit-log
  archiving exist, and restore-on-boot (`restore/intent.rs`) now connects a
  requested restore to an actual node start — previously nothing did, so a
  node restarted cleanly and came back with pre-restore data. Remaining:
  - Wire `POST /api/restore` to persist an intent. It still validates and
    replies `202 "restart the node to complete restore"` while persisting
    nothing, so the HTTP path is a no-op; only the env-var path works.
  - Broaden restore validation coverage.
  - Fork/branch orchestration consumed by `ferrosa-dbaas`, including whether a
    manifest may reference SSTables under another object-store prefix (the
    prerequisite for a zero-copy fork).

## Later

- **TWCS / TTL-aware compaction levels.** STCS and UCS are implemented; a
  time-window strategy (or UCS with TTL-aware levels) for time-series tables.
- **Local NVMe bit-rot detection.** Done 2026-12-12 for nodes without an
  object store and for degraded ones: the background scrub (`scrub.rs`) checks
  every local SSTable against its stored checksums. With a healthy object
  store the upload verifies each SSTable once and the scrub is opt-in
  (`scrub_with_object_store`); deciding whether it should default on there is
  open.
- **HVQ S3 spill-tier vector artifacts.** Page/range-readable `.qvec` resolver so
  vector artifacts need not fit on the compute node (per the storage topic spec's
  HVQ contract); current vector sidecars are whole-blob.
- **Grace-period GC + orphan sweep.** Confirm superseded-SSTable deletion grace
  and a periodic sweep of unreferenced S3 objects are bounded and observable.
- **No hard data caps (bound census).** The bound policy is: only streaming
  buffers (externalized tunable size, overflow SPILLS to disk) and
  concurrency/retry/timeout/backoff/log-rotation/backpressure bounds are
  allowed; any bound that REFUSES or silently truncates DATA is a bug. The
  `MAX_ENTRY_SIZE`/`OversizedEntryError` refusal, `framed_log`'s 64 MiB
  `MAX_RECORD_LEN`, `replay_set_aside`'s 256 MiB `MAX_FRAME_BYTES`, and CDC's
  single-event-over-byte-budget refusal are already removed (see the crate
  README "Bound policy" census). Still to convert — each needs a
  streaming/spill replacement, so removing the bound alone would allow
  unbounded materialization:
  - **Schema-snapshot size bound.** `schema_snapshot.rs` refuses to persist or
    load a registry document above `DEFAULT_MAX_BYTES`; externalize the bound
    and stream the document.
  - **Eviction-audit per-record cap.** `eviction_audit.rs` refuses a single
    audit record above `MAX_RECORD_BYTES`, losing that pass; the ring already
    bounds the total, so drop the per-record cap.
  - **RRD ring memory budget.** `timeseries/aggregator.rs` SKIPS a rollup ring
    when the budget is exhausted; spill rollups to disk instead of skipping.
  - **u32 staging bounds.** `write_set_spill.rs` and `external_sort.rs` refuse
    a single payload above 4 GiB; the spill format needs a `u64` length prefix.

## Recently landed

- **Row-level read set (`accord/row_read_set`, ST-WS-03).** `RowReadSet` stages a keyed
  read's resolved ROW key through the SAME `write_set_stage` spill the write-set uses (one
  spill path, one tunable), so the read set's residency is FLAT in the recorded row count;
  `PgReadSet` is the HYBRID finished view (`scan_tables` + streamed `StagedRowReads`). The
  transaction-level gate
  `ferrosa-postgres/tests/pg_full_scan_memory_bound.rs::keyed_read_set_residency_stays_flat_through_the_postgres_front_end`
  is SHOWN red under a resident read set and green under the staged one. Not done: feeding
  the ROW keys into the Accord driver without materializing them (a named residual).

- **Stale secondary index after restart (ST-85).** A compaction swap retires
  its inputs from the index tracker, failed backfills log on their edges and
  are retried by the maintenance loop's healer, and not-current indexes show
  in `ferrosa_index_not_current` and `/readyz` `stale_indexes`. Next: move
  `IndexStateTracker` off its `RwLock` onto the lock-free `ArcSwap` pattern.

- **T-012 verification test isolation.** Digest-corruption tests disable the
  structural scan for their task only, preserving concurrent cancellation checks.

- **T-023 test isolation.** The retirement crash seam is task-local and resets
  on unwind or cancellation; unrelated compactions can run concurrently.

- **Streaming writer callers (T-039).** Flush and compaction target staged
  `Data.db`; compaction shares cancellation with the pump and cleans partial
  output after writer teardown. Startup sweeps legacy `Data.raw` scratch.

- **Compaction cancel-safety test harness (T-020, 2026-09-26).** Test
  infrastructure only, no behavior change: `CancelPoint` names every step in
  the compaction lifecycle table (`compaction-cancel-safety.md`), a
  `cancel_point!` hook (compiled to nothing outside
  `cfg(any(test, feature = "test-support"))`) is wired into the executor and
  `poll_compactions`, and `assert_cancel_invariants` checks I1-I4 against a
  `WriteOracle` model. First real use: a crash-twin subprocess sweep (CS2)
  that SIGABRTs a child process at each point and asserts the invariants
  after reopening — see `README.md` § Compaction cancel-safety harness.

- **Vector CREATE INDEX live-row backfill (2026-09-17).** Dynamic HNSW and HVQ
  registration now indexes rows in the active and flushing memtables before the
  new view is published, so switching ANN execution to the new index cannot
  turn a correct pre-index query into an empty result.

- **Crash-safe schema snapshot ownership (ST-17, 2026-08-27).** The engine no
  longer writes its table array to the registry-owned `schema.json`.
  `SchemaSnapshotStore` owns the discriminated, size-bounded registry format,
  cross-process lock, verified stage/fsync/rename publication, quarantine, and
  three retained generations. Standalone engine recovery uses the separate,
  atomically published `storage-schema.json`.

- **DROP INDEX live-state cleanup + index build path fixes (2026-07-03).**
  `StorageEngine::drop_index` now unwires declared indexes from the live
  `TableStore` and `IndexStateTracker` in Direct, pair, and Raft DDL paths,
  and remains idempotent when only tracker state exists locally. Re-registering
  an already loaded table now merges missing regular secondary-index
  declarations so sidecars loaded during `schema.json` boot preload remain
  visible to declared index reads.
  Keyed partition-index reads trust an empty consult only when the local storage
  tracker is authoritative and reports the index current with no pending SSTable
  backfill; otherwise they keep the bounded partition fallback. The local index
  backend also resolves engine table-dir SSTables under
  `sstables/<keyspace>.<table>` and writes generated sidecars beside those table
  SSTables.
- **DROP TABLE index-tombstone cascade (t_ae06e925, 2026-07-01).**
  `unregister_table` — the choke point for every DDL route (Direct, pair,
  cluster/Raft, and DROP KEYSPACE per-table) — tombstones the dropped table's
  `system_schema.indexes` registrations (`write_index_tombstones_for_table`)
  and sweeps its `IndexStateTracker` entries.
  `reload_indexes_from_system_schema` now returns
  `IndexReloadOutcome { restored, skipped }` and reports unresolvable rows via
  one summary warn + the `ferrosa_storage_index_reload_skipped_rows_total`
  counter (per-orphan detail demoted to debug). Pre-existing orphans are not
  GC'd automatically (a table can be mid-registration at boot); clean up
  manually with `DROP INDEX IF EXISTS`.

## Non-goals

- Query parsing, planning, protocol framing, or transport — those belong to the
  front-ends (`ferrosa-cql`, `ferrosa-postgres`, `ferrosa-sparql`,
  `ferrosa-graph`).
- Cluster routing/consensus — owned by `ferrosa-cluster`; this crate exposes the
  `DataStore` seam it routes through.

### Pump wiring acceptance (T-045)

File-backed sharded flushes stream each shard through the aligned pump into an owned staging directory, retain only component manifests, and publish the complete reader set in one view update. Guards remove unfinished staging after workers join. Wiring acceptance covers compressed/plain flush, compaction, restart, runtime pump settings, exact component bytes, and digest readback.

T-041 tests exercise actual engine flush/compaction stalls and scoped digest
readback checkpoints. Publication, WAL discard and compaction input retirement
wait for readback; a released flush completes with compaction still gated.
Admission bounds the active memtable; the separately retained flushing memtable
must be included in total memory accounting. These counters do not prove flat
process RSS. The isolated pump benchmark reports its own heap/RSS/throughput;
engine-level E1/E2/E3 RSS and Linux dirty-page/cgroup measurements remain live
acceptance evidence to collect, not inferred passes.

### Memtable write path: no per-write allocation

The production-default `SkipListMemtable::put` re-wrote the whole partition on
every row: it loaded the partition, deep-cloned it, merged one row, and
CAS-published a fresh `Arc`. This was structural (`arc_swap` exposes no
`DerefMut`, so CAS-publishing a changed value requires building a new one), and
it walked every row twice to re-size the partition — O(rows-in-partition) per
write, so filling one partition was O(N^2). On a live node replaying a commit
log it dominated: 52% of wall time in `Arc<Partition>::drop_slow` → jemalloc
free, ~95% CPU for 18+ minutes with no progress and no CQL listener. Measured:
1000 writes into a growing partition cost 2,109,500 allocations (~2109/write),
and the per-write cost grew with the partition.

The write now merges **in place** under a per-partition `parking_lot::RwLock`
(`Arc::make_mut` + `merge_row_into_partition`, mirroring `ShardedBTreeMemtable`),
and looks the key up by reference on the hot path so the key clone is paid only
on first insert. The `SkipMap` index stays lock-free; the lock is held for one
row's merge. Measured after: **10 allocations for 4000 writes** (amortized `Vec`
growth only). Regression guard:
`ferrosa-storage/tests/memtable_write_alloc_bound.rs` asserts the per-write cost
does not grow with the partition (a load-independent form of "no allocation per
write"); the harness builds input rows outside the measured window and runs as
one `#[test]` because the allocator counter is process-wide and not
thread-aware.

The in-place merge still shifted the row `Vec`'s tail when a clustering key
landed mid-partition (t_1150572d): 21 us per insert at 200k rows. The rows are
now a byte trie keyed by the clustering sort key (`memtable/row_trie.rs`), at
1.0-1.5 us per insert. A partition of at most `[storage]
memtable_small_partition_rows` rows (default 128) stays a sorted `Vec` in a
shared `Arc<Partition>`, so whole-partition reads of the narrow partitions most
tables have share it again (t_c79b0200). Remaining (t_2bc9b809): scans and
flush still build a whole `Partition` from a trie partition (FMEA ST-143);
streaming `(sort_key, &Row)` to the BTI writer and the range merger removes
that copy.

Read-ahead config: `FERROSA_COMPACTION_READAHEAD_BYTES`, default 1 MiB,
range 1..=256 MiB, rounded up to 4096 bytes. Invalid values emit ERROR and fall back;
valid normalization emits WARN with configured/effective sizes. Shutdown can
cancel a parked producer, then joins once the outstanding device call returns.

### Completed: T-024 local input retirement

Generation directories and flat components, including secondary/full-text/vector
sidecars, retire through durable hidden paths. Failures retain their intent and
retry on startup. The remaining T-060 extension is a grace period at the single
`remove_retired` reclamation seam; current retirement removes the files immediately.

### Completed: T-025 cancellation and operator control

Completed-result delivery waits on channel readiness, cancellation, and shutdown
without sleep polling. Disk-reserve pressure cancels the largest eligible task
while keeping admission fail-closed until space recovers. A shared tracker,
invalidatable submission tickets, and async DROP/TRUNCATE wrappers drain
finalization across CQL, pair, cluster, and Raft; sync storage calls return busy.

The authenticated operator API and ferrosa-ctl compaction stop cancel all
current tasks or one table scope without disabling future scheduling.

### Completed: T-026 S3 compaction recovery

The replacement record remains the durable cursor through upload confirmation,
manifest publication, and S3 input-delete enqueue. Startup rebuilds absent upload
ledger entries from replacement records, replays the uploads, and retries deletes
after manifest publication. Enqueue failures preserve the record for another
attempt. A mock-store crash sweep covers the S3 and pinned-local boundaries.

## jsonb (T-150)

Done: type threading. Remaining: None for T-150.

### Completed mechanism: compaction allocation reduction (2026-10-23)

Row-streamed BTI compaction, reusable source/output and validating-readback
buffers, retained reconciliation vectors, direct clustering decode, private
sequential codec buffers, bounded legacy sorting and disk-spooled all-purged
fallback are implemented. Input heads hold row/cell metadata and checked logical offsets; losing cell
values are skipped without ownership, while equal-timestamp comparisons fetch
bytes through reusable buffers. Source spans remain aligned through schema
ordinal remapping. Measured
acceptance evidence is kept with `deploy/fly-compaction-probe`.

## Bounded transaction WAL checkpoint (2026-10-26)

`BatchTxn` now uses one CRC-protected WAL envelope, with all-member decode before
replay and ordered per-member CDC/checkpoint positions. Remaining shared storage
work includes transaction framing for arbitrarily large streamed write sets,
cross-protocol atomic publication, and a decision/recovery protocol that exposes
uncertain post-append I/O outcomes separately from clean preflight aborts.


### PostgreSQL table incarnation isolation (2026-10-26)

`PostgresMvccApplyObserver::acquire_postgres_apply` provides an owned lifecycle lease for the caller to retain through metadata preparation, atomic storage apply and publication. Production PostgreSQL observers validate every bound table UUID before returning a lease; all error paths release it by RAII. Storage continues to treat PostgreSQL metadata as opaque and adds no schema dependency. The default no-op hook preserves non-PostgreSQL/test observer compatibility; an observer protecting PostgreSQL incarnations must override it.


### Recovery admission prerequisite (2026-10-26)

Implemented in this bounded cycle: public table recovery admission; durable
bounded incomplete summaries; strict startup/explicit/deferred/set-aside errors;
unfinished-item retention; checkpoint protection; legacy-artifact rejection.
Focused tests cover clean recovery, exact survivor salvage, I/O failure,
repeated replay, restart, and pending ownership. No RDF migration or cluster
fencing is implemented here. Operator-authorized recovery from authoritative
history remains necessary for previously discarded data; no guessed repair or
automatic clearing/deletion is provided.

Reader rejection is also covered: CRC failures, undecodable payloads, malformed
transaction envelopes and nonempty rejected tails persist unknown-source evidence
before survivors are delivered or a source segment can retire. Such evidence
blocks admission for every table and survives restart. Normal empty padding and
torn creation headers do not create false rejection evidence. Persistence failure
returns an error and keeps the source bytes. Replay/checkpoint locking prevents
flush from crossing an unhandled replay frame.

## Disjoint flush shards (2026-12-04)

Implemented: ordinary size-tier planning avoids immediate disjoint-shard merges while retaining overlapping compaction, input bounds and legacy repair. Next: validate foreground p99, CPU/I/O burst shape, read fanout and backlog under sustained writes before changing background concurrency defaults.

## Immutable table-deletion probes

Descriptors share only successful immutable-generation deletion results, including
known absence. Active/flushing memtables remain live probes, and quarantine is
checked before memo use. The process-wide reserved key is borrowed on reads.
Recovery/quarantine irreversibly disables memos for the table-store instance;
old StoreViews consult the same flag, and an enabled probe racing invalidation
signals the existing fresh-view retry. No failure is memoized. Reconstruction
restores eligibility. S3 read-through retains the existing immutable-generation
content assumption. Tests cover cloned descriptors, live markers, quarantine,
same-generation recovery through held views and mid-probe invalidation.
Matched end-to-end performance verification remains outstanding; Criterion
component results are not a Cassandra throughput/latency comparison.

## Seeded maintenance dispersion

Server startup attaches a host-ID-derived immutable policy after new/replay/
restore construction. Soft per-table flush thresholds and routine background
phases use reproducible offsets, controlled by
`FERROSA_MAINTENANCE_JITTER_PERCENT` (default 10, zero disables) and optional
`FERROSA_MAINTENANCE_JITTER_SEED`. Existing engine config literals are unchanged.
Per-row scheduling uses only a precomputed atomic threshold. Hard memory/WAL
pressure and explicit durability operations bypass offsets; routine intervals
skip missed ticks. Offset arithmetic and pressure bypass have focused tests;
throughput, p99, backlog and memory effects require matched load validation.

### Shared OS read cache

`FERROSA_STORAGE_PAGE_CACHE` defaults to `1`: checksum-verified SSTable pages remain eligible for reuse in the OS page cache, and compaction inputs default to buffered reads. `0` restores the previous post-verification DONTNEED hint and direct-scan preference. Explicit `FERROSA_COMPACTION_DIRECT_READ` or `FERROSA_DIRECT_IO` settings override compaction input selection; the specific setting takes precedence. Checksum verification, corruption refusal, WAL sync and atomic publication are unchanged.

The cache is demand-filled and reclaimable by the kernel under host/cgroup memory pressure. It adds no private full-file cache, eager host-sized allocation, or foreground lock. This switch does not reserve headroom or enforce an exact cache byte capacity. `MemAvailable` includes reclaimable cache; it is not a target allocation. Streaming/bulk workloads can opt out when measured cache pollution outweighs reuse.


Compaction allocation follow-up: the temporary per-output-row Arc allocation is
removed and guarded. Attribute the remaining executor/setup/decode allocations
and background merge interference before claiming an allocation-free pipeline
or changing the compaction concurrency/throughput policy.

## Now

- Validate scored full-text search end-to-end: engine, CQL projection, cluster merge, and memory RRF consumption.

## Data file format per table (2026-12-12)

Done: a table's new SSTables are written as `bti` or `fnf` from the table's
`sstable_format` extension, else the node default `FERROSA_SSTABLE_FORMAT`.
The whole storage suite passes with `FERROSA_SSTABLE_FORMAT=fnf`, and real
node processes (single node with a local object store, single node with an
`fnf` default, and three nodes at replication factor three with the table
option and with the default) pass `ferrosa/tests/fnf_end_to_end_process.rs`.
The node default is behind the cluster feature gate (`fnf_gate`). Not yet run
with `fnf`: a real S3-compatible store, a node bootstrapping into a cluster
that holds `fnf` files, repair, snapshots and PITR restore, the remote index
builder (t_339e6c0f). Readers outside the cluster are not gated
(t_ac228e4d).

## New generations' mapped indexes locked before publication (2026-12-14)

Implemented (t_bdad08a4, FMEA ST-140): every `index_mapped` refusal names its
cause. The whole-index lock-ahead that shipped with it was removed on 2026-12-16
because it assumed a new index fits the free budget; pages now lock as reads
touch them. Next: read `ferrosa_sstable_index_mapped_refusals_total{cause}` in
a lab run; `cold_mapping` is the cost of locking on first read.

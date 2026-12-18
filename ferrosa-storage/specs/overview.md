---
crate: ferrosa-storage
status: implemented
last_updated: 2026-12-17
executive_summary: >
  The single-node storage engine and durable substrate of the platform:
  memtable, write-ahead commit log, flush to BTI SSTables, S3 write-behind
  upload, STCS/UCS compaction, local NVMe cache + pinning, the secondary-index
  build pipeline, snapshot/PITR, and the corruption quarantine + self-heal
  controller. Every front-end and the cluster layer read and write through it,
  through StorageEngine, behind the cluster WritePath. Local disk is a
  write-behind cache; S3 is the authoritative durable store.
---

# ferrosa-storage — Architecture Overview

## Purpose & boundary

`ferrosa-storage` owns the **complete single-node data lifecycle**. It accepts
writes into an in-memory memtable, makes them durable through a segmented
write-ahead commit log, flushes to on-disk BTI SSTables, and asynchronously
uploads SSTable components to S3 for durability. Reads merge across memtable,
flushing memtable, and SSTables with cell-level last-write-wins semantics.

Automatic maintenance is volume-driven. Time alone cannot flush a sub-16-MiB
memtable, and retained-WAL pressure is charged only to the table pinning the
oldest closed segment after a fixed byte budget. Existing SSTable backlogs are
drained by bounded maintenance rounds even when no new writes arrive.

Its upstream boundary is `StorageEngine`. Front-ends that serve both standalone
and cluster deployments hold `ferrosa-cluster`'s `WritePath`, which calls the
local engine or routes to the replicas. Its downstream
boundary is `ferrosa-sstable` (BTI I/O) and `object_store` (S3). It knows nothing
about CQL/SQL protocol framing or query planning — those belong to the front-ends.

File flush and compaction stream into staged `Data.db` through the SSTable
writer. Compaction shares its task cancellation token with the pump, and a
borrowed staging guard removes incomplete output after the writer has dropped.
Startup removes legacy `Data.raw` scratch before generation discovery.

The test-only mid-retirement crash injection uses Tokio task-local scope, so
concurrent compaction tests and synchronous recovery cannot inherit a fault.
The scope unwinds with the injected future, including panic and cancellation.
Compaction resolves structural output verification once at task entry and
passes it explicitly to the executor; tests can choose a policy per task
without changing the process environment. Digest verification is unconditional.

## Module map

| Module | Responsibility |
|--------|----------------|
| `engine` (`src/engine.rs`, ~18.8k LoC) | `StorageEngine` + `StorageEngineConfig`: composition root; write/read/range/batch API, registration, snapshot/PITR orchestration, maintenance |
| `store` (`src/store.rs`, ~9.2k LoC) | `TableStore`: lock-free `ArcSwap<StoreView>` per table; flush serialization; reader-pool wiring; index/FTI sidecar flush; callback/async streaming global secondary-index reads; fail-loud bounded partition-keyed and geo index consults; secondary indexes on regular cells AND clustering-key components (`add_clustering_index`), live index removal (`remove_index`), incl. the partition-keyed consult `read_by_index_in_partition` (t_430c4188) |
| `memtable/` | `Memtable` trait; `SkipListMemtable` (default; one skiplist walk per new-partition write, an optional token-keyed point index (`point_index`, `[storage] memtable_point_index`, default off) for point puts and gets; answers the table-tombstone probe from a flag until a truncate lands), `ShardedBTreeMemtable`; both store a `MemPartition` (`mem_partition.rs`) and write through its one `upsert`, its rows a sorted `Vec` in a shared `Arc<Partition>` up to `[storage] memtable_small_partition_rows` (default 128; whole-partition reads hand out that `Arc`, t_c79b0200) and past it a path-copying byte trie keyed by the clustering sort key (`row_trie.rs`, t_1150572d); intent-named reads (`partition_deletion`, `get_row`, `read_slice`, `scan`, `scan_sources`, `scan_owned`, `flush_rows`) are the only memtable reads `store.rs` makes (t_2bc9b809); eager-index + vector-index hooks |
| `commitlog/` | Segmented WAL: `segment` (CAS alloc), `segment_v2` (v2 slot table, table registry, packed `(slot, offset)` word), `v2_codec` (pure fnf-framed section and entry codec), `v2_entry` (`Mutation` ↔ v2 entry), `sync` (Batch/Periodic/Group), `reader` (replay of v1 and v2; `reader/v2` quarantines failed v2 sections), `archiver` (S3/PITR), `cdc`, `checkpoint`, `manifest`. `[storage] commitlog_format` = `legacy` (default) / `fnf` picks the format new segments are written in |
| `flush` | `FlushTarget` trait + `FileFlushTarget`/`InMemoryFlushTarget`; serialization-header construction |
| `merge`, `range_merger` | Read-path cell-level LWW merge; streaming range/token-range merge |
| `compaction/` | `CompactionExecutor`, STCS + UCS strategies, `CompactionGate`, validator (oracle + differential) |
| `upload/` | `UploadManager` (tokio task), `ObjectStoreConfig` (the one client + connection-pool settings), pending-upload log + replay across flat and generation-dir SSTable layouts; `download` (ranged-part component downloads, `FERROSA_S3_DOWNLOAD_PART_*`, `FERROSA_RESTORE_CONCURRENCY`); `stats` (optional `FERROSA_S3_STATS` layer, Prometheus + `system_observability.object_store_*` tables) |
| `cache`, `pin_config` | `LocalCache` LRU + pinning; NVMe `PinMode` |
| `index/` | Index state tracker (registered/pending/current completeness; compaction swaps retire inputs, failed/stalled backfills healed by `StorageEngine::heal_secondary_index_backfills`, ST-85), build scheduler, local/remote/off backends, artifact manifest, virtual table; `LocalBackend` resolves flat and engine table-dir SSTable layouts and writes sidecars beside table SSTables |
| `snapshot/`, `restore/` | S3 snapshot manager + restore manager + validation (PITR); `restore/intent.rs` carries the restore-on-boot intent (`FERROSA_RESTORE_*`) and the apply-once marker that keeps a reboot-surviving env var from re-restoring on every start |
| `quarantine`, `self_heal/` | Malformed-row quarantine sidecar; deterministic self-heal control loop + corrupt-SSTable detector |
| `accord/` | Per-shard conflict index + protocol log for Accord transactions. The protocol log's framing reader bounds a record by the FILE length, not a fixed size ceiling: a valid record of any size is recovered, never mistaken for a torn tail. The conflict index stores each key ONCE (`HashMap<Vec<u8>, KeyEntry>`): its writes buffer is seeded at capacity one and its per-key execution-timestamp HWM lives on the same entry, not a parallel map — a measured 366 B/key cut at N = 1,000,112 keys (~573 MiB -> ~224 MiB), guarded by `tests/conflict_index_residency.rs` (per-PR) and `tests/conflict_index_residency_absolute.rs` (nightly) |
| `timeseries/` | Ring aggregation, late-data, WASM aggregates, materialization |
| `spill_budget` | Process RAM-budget detection (cgroup v2/v1 → `/proc/meminfo` → floor, injectable + cached) and the ORDER BY spill threshold (50% default; `FERROSA_RANGE_SPILL_THRESHOLD_{PCT,BYTES}`) |
| `spill_pool` | The node-wide spill memory pool sized from the spill threshold: every `ExternalSorter` and SQL `ReplayBuffer` charges it in `retained_bytes`; a refused operator buffers up to its floor (default `min(1 MiB, threshold)`, counted) before spilling, and one over its fair share of an exhausted pool spills; bound `limit + operators × (floor + one row)`; edge-logged exhaustion/recovery |
| `external_sort` | Bounded-memory spilling external merge sort of CQL rows (`ExternalSorter`, cascade k-way merge, `MERGE_FANIN`) for unbounded `ORDER BY`; `SortedRows::into_disk_backed` parks a remainder on disk for CQL result cursors; fail-loud on spill/merge I/O |
| `write_set_spill` | Local temp staging for a large transaction's write-set mutation payloads (`WriteSetSpill`): `stage` drains the payloads to a temp file (reusing `TempSortTableReservation` cleanup) once they cross `WRITE_SET_SPILL_FLOOR_BYTES` (8 MiB), then MMAPS the region read-only (`memmap2`) so `entry(i)` is a borrowed slice — no seek, no read, no per-read lock — and `mutation(i)` its owned twin. The region-REFERENCE Apply wire (`ferrosa_net::protocol::encode_accord_apply_v2_region`) consumes the borrowed `entry(i)` slices directly, writing them into ONE contiguous region on the frame with no per-entry capnp struct. Keeps the coordinator's resident write-set at the KEYS + a small index instead of the payload bulk; below the floor nothing is staged. The file + mapping are released on the last drop of the `Arc<WriteSetSpill>` the driver holds |
| `write_set_stage` | A **streaming**, threshold-bounded staging area for a transaction's write-set payloads (`WriteSetStage`). Where `write_set_spill` stages payloads that are already materialized, this is driven AS THE ROWS ARRIVE: `append(payload)` holds a bounded resident prefix and spills the rest to a private temp file, so the front end that BUILDS a write-set (a `COPY` inside `BEGIN`) never holds the bulk. `finish()` mmaps the spilled region and `entry(i)` returns a borrowed slice (resident prefix or mapping) in APPEND order; an un-staged index fails loud. The resident limit is a streaming BUFFER SIZE, externalized as `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` (default 8 MiB) — never a cap; a larger write-set spills, it is not refused. Cleanup reuses `TempSortTableReservation` |
| `accord/row_read_set` | A PostgreSQL transaction's row-level read set (`RowReadSet`, `StagedRowReads`, `PgReadSet`). `RowReadSet` reuses `write_set_stage`'s threshold-plus-spill staging — one spill path, one tunable — so a keyed read's row keys never grow resident with the rows read. `PgReadSet` is HYBRID: `scan_tables` (unresolvable wide scans, schema-bounded, where a resident `Vec` is correct) plus streamed row keys (`for_each_row_key`). `resident_bytes`/`spilled_to_disk` expose the residency that the `ferrosa-postgres` OOM gate asserts stays FLAT at the transaction. A resident row-key collection is FORBIDDEN on this path |
| `metrics`, `virtual_tables`, `observer`, `subscription_observer` | Prometheus metrics; system virtual tables; write observers (CDC/SUBSCRIBE) |
| `batchlog` | Batchlog manager for atomic multi-partition batches |

## Data flow

After a successful write, synchronous observers borrow its mutation. All
asynchronous observers of that write receive handles to one immutable
`Arc<Mutation>` through bounded channels. Owned write payloads move into the
shared allocation; borrowed batch inputs clone once only when an async observer
watches the table. Queue saturation or closure runs derivation inline through
the drain's application path, with a counted backpressure event. It does not
change commit-log encoding or mutation replay IDs. The queue limit bounds
messages, not bytes in one mutation. Derived-write errors and observer panics
remain separate failure modes; sharing does not repair those paths.

**Write path** (front-end → durable): build a `Mutation` → `commit_log.append`
(CAS allocation into the active segment, durability governed by the sync
strategy) → `ArcSwap::load` the `StoreView` → `active.put` into one memtable
shard (cell-level merge-on-write). The async CQL `WritePath` applies per-table
pressure admission: in the soft zone it requests a background flush and waits
on that table's `Notify` until active-memtable capacity is released or a
bounded deadline expires; pressure is checked once more before dispatch. The
hard zone returns typed `Error::Overloaded`. Synchronous storage callers keep
the hard admission check. On flush: the request goes through the table's
rotation queue (one rotation at a time, no lock); a fresh memtable is swapped
in and the old one becomes `flushing`, its write gate is sealed and the writes
already inside it drain (new writes go to the new memtable at once). A
memtable a failed flush left in `flushing` (a list of sealed memtables) stays
there, readable, and the next rotation writes each sealed memtable to its own
SSTable, taking it out of the list in the same view change that installs it.
The flushing snapshot is serialized to a BTI SSTable via
`FlushTarget`; the new descriptor is prepended; index/FTI sidecars are built;
the SSTable components are submitted to `UploadManager` for S3 write-behind;
STCS/UCS is evaluated.

**Read path** (durable → front-end): `ArcSwap::load` (wait-free) a `StoreView` →
check active memtable → check flushing memtable → prune SSTable descriptors by
key/token bounds → open only candidate readers through the engine-wide LRU
reader pool (filling cold pages from `LocalCache`, falling back to S3) →
`merge_partitions` cell-level LWW newest-first. See [data-flow.md](data-flow.md)
for the mermaid diagrams.

Point reads publish maximum and above-threshold descriptor fanout. Above 32
SSTables the engine emits a rate-limited ERROR but continues through the fixed
reader-pool capacity, making degraded tables visible without multiplying log
volume or changing query results.

A point read on a table with no clustering and no static columns stops reading
SSTables once the sources already read prove that no older SSTable can change
the answer (2026-12-10, [point-read-early-exit.md](point-read-early-exit.md)).
SSTables that carry writer-recorded write-time bounds are visited newest-first
by their recorded maximum timestamp; one is skipped, unopened, when the newest
primary-key liveness and a simple cell for every column already read are
strictly newer than everything in it, and it holds no row or partition
deletion that the sources read do not already supersede. SSTables without
bounds (written before the bounds existed, or imported) are always read, and a
quarantined generation over the key still fails the read. A key overwritten in
N SSTables is then decoded from one. Counters:
`ferrosa_storage_read_limited_rows_sstable_skipped_by_timestamp_total`,
`..._sstable_unbounded_total`, `..._early_exit_ineligible_total`.
`FERROSA_POINT_READ_EARLY_EXIT=0` turns it off.

Every other point read still probes every in-range SSTable in the view, so the
cost of one probe is kept small (2026-12-10). A reader-pool hit allocates nothing: the pool
is looked up with a borrowed `(table key, generation)` and the owned key and
component directory are built only when a reader has to be opened. The
known-missing negative cache reads the clock only while it holds an entry.
The key is hashed and byte-comparable-encoded at most once per read
(`ferrosa_sstable::reader::PointKey`), and each admitted SSTable is asked its
bloom filter once.
Results, quarantine handling, fast-fail counters and pool recency are unchanged.

## Key invariants

1. **S3 is authoritative; local disk is a write-behind cache.** Cache eviction
   must never delete the only copy — manifest-pinned entries are never evicted.
   Uploaded-SSTable eviction is read-aware: a table read by a foreground query
   within `FERROSA_CACHE_HOT_WINDOW_SECS` (default 900; `0` disables) is never
   a candidate, and the rest go never-read first, then least recently read,
   then oldest write (FMEA ST-40). Anti-entropy repair reads do not count.
   A query over an evicted SSTable reads `Data.db` by paged ranged GETs and
   fetches only the small index components; it never downloads the whole
   generation (FMEA ST-51). Startup registers evicted generations
   remote-backed the same way (index components only; `Data.db` stays in the
   store) and a bounded background pass restores hot tables' generations while
   free disk allows. Compaction inputs and `FERROSA_RESTORE_EVICTED_MODE=full`
   still rehydrate in full.
   Local disk is always smaller than the database, so eviction and read-back
   run continuously, not only under pressure: `engine/cache_invariants.rs`
   drives an engine over an in-memory object store with a cache far smaller
   than its data and checks, after every flush+sync cycle, the cache bound (I1),
   every row through every read path (I2), identical rows across repeated
   evict/rehydrate cycles (I3), the same across restart (I4) and a loud error
   when the store has lost the objects (I5; FMEA ST-40, ST-41). It runs in
   PR CI; a larger randomized sweep is in `mod slow`.
   Periodic S3 sync skips incomplete generations before upload or manifest
   publication: all four required components (`Data.db`, `Partitions.db`,
   `Rows.db`, and `Filter.db`) must be present. This is a presence check; a
   zero-byte `Rows.db` is valid, but an ABSENT one is corruption — `Rows.db` is a
   mandatory BTI component (row index, listed in TOC.txt) — so the generation is
   withheld and never uploaded, never synthesized or worked around.
   **Exception — local `file://` backend** (`FERROSA_LOCAL_STORE_PATH` /
   `[s3].local_path`): the local disk *is* the authoritative durable store, so
   `ObjectStoreConfig::is_local()` is threaded into `LocalCache` as `durable` and
   eviction is disabled entirely (`evict_if_needed` is a no-op). The local
   backend has no conditional-PUT (CAS) support, so manifest saves use the
   unconditional path; this is safe because a single node is the sole writer.
2. **Reads are wait-free; flush never blocks reads/writes.** All view
   transitions are `ArcSwap` compare-and-swaps derived from the current view;
   rotations run one at a time through a lock-free queue, and a writer that
   meets a sealed memtable moves to the next one instead of waiting.
3. **Cell-level last-write-wins everywhere.** Memtable merge-on-write, read-path
   merge, and compaction all resolve conflicts by `(column_index, timestamp)`;
   tombstones (partition/row/cell) suppress older data by `marked_for_delete_at`.
4. **Durability is governed by the sync strategy.** `Batch` fsyncs every
   write and `Group` makes the writer wait for its fsync; the **default
   `Periodic`** acknowledges before the fsync, bounded by refusal: a write
   gets `Error::CommitLogNotDurable` instead of an ack when the sync thread
   is dead, the last fsync failed, or the oldest unsynced write is older than
   `sync_stall_deadline` (2 s). A crash therefore loses at most that window of
   acknowledged writes (`max_delay`, 10 ms, while healthy). See FMEA ST-71.
   "A crash" includes a plain process kill: the acknowledged entry is still in
   the in-process segment buffer until the timer writes it (measured 4 to
   30 ms on macOS; FMEA ST-1, decision t_19e2541a). Replay skips an entry its
   table's checkpoint dominates, so every new log generation (`CommitLog::new`
   and `open_and_replay_*` alike) starts above every segment file and
   checkpoint position on disk (FMEA ST-115).
5. **Index registration is replay-safe and complete for live rows.** Repeating
   the same index declaration preserves the active memtable index and its
   unflushed postings; a conflicting column position or index type fails loud
   instead of silently replacing it. A new declaration rotates the memtable:
   the rows written before CREATE INDEX leave with the frozen memtable, whose
   flush builds the new index's sidecar from them, so they are indexed without
   a fallback table scan and an empty ANN index is never published.
6. **Table registration is compare-and-install.** A schema replay that loses
   the table-map compare-and-swap merges declarations into the already-live
   store; it cannot replace active memtable rows or index postings.
7. **Schema updates preserve ordinal identity.** Regular columns are ordered by
   name, so `ALTER TABLE ADD` can shift a column's cell ordinal. `update_schema`
   remaps every positional index declaration (scalar, full-text, vector,
   filtered-predicate clauses) through the old schema's column name, flushes
   dirty pre-ALTER rows under their old serialization header and publishes the
   new schema in the same memtable rotation, and index backfills remap current
   column ordinals through each SSTable's stored header (ST-16). A flush that
   finds a sealed memtable whose BOUND schema cannot hold its rows (recovery
   replayed a post-ALTER commit log onto a stale persisted schema) encodes under
   the rotation's target schema instead, so recovered rows reach an SSTable
   intact; a row that fits neither schema still fails loud, naming the table and
   both column counts.
8. **Malformed data is quarantined, not dropped or crashed on.** A row that
   fails cell/clustering validation at flush/replay is written to a durable
   `quarantine/*.jsonl` and the counter `FLUSH_QUARANTINED_ROWS_TOTAL`
   increments — non-zero in steady state is an alert.
9. **Compaction correctness is gated by a validator.** Oracle + differential
   checks confirm a compaction output is row-equivalent to its inputs.
10. **Automatic flushes are volume- or retained-WAL-driven.** A maintenance
    tick alone cannot create a sub-threshold SSTable. WAL pressure is computed
    from actual retained bytes and flushes only the table pinning the oldest
    closed segment; restart replay remains the durability path for smaller
    memtables.
11. **Backlog work is bounded and self-rescheduling.** Planning uses cached
    descriptor scalars with a configurable input cap, task/result queues have
    configurable per-worker capacities, and maintenance poll batch limits are
    runtime tunable. Positive values are validated and defaults preserve the
    existing backlog and maintenance behavior. See the flush and
    compaction runtime tuning table in `README.md`; settings reject values
    outside their documented practical ranges and fall back to defaults.
12. **A generation is checked before it can be discovered.** `flush_files`
    (shared by flush and compaction promotion) never promotes staged `.tmp`
    output to a live name until length checks and an fsync of the `.tmp`
    components pass, plus, only with `[storage] publish_readback = true`, a
    digest re-read and a throwaway-reader walk over those same `.tmp` paths
    (off by default since 2026-12-12; the verified upload and the scrub check
    stored bytes instead). Any failure moves the `.tmp` set to `quarantine/` instead
    of leaving it under a name the next startup's `*-Data.db` generation scan
    would load (ST-27). Startup also sweeps stale `.tmp` sets and abandoned
    flush staging (`.sstable-staging/`, `.merge-spill/`) before that scan
    runs.
13. **No lock guards the table registry or a table's index declarations.**
    The table map is an `ArcSwap` (readers clone a table's `Arc` out before
    any callback, blocking send or long scan); a table's `IndexCatalog` is
    immutable and bound to its memtable; index DDL and `ALTER` rotate the
    memtable. Invariant: a memtable's index postings are exactly the sidecars
    its flush writes for the catalog it is bound to (ST-70).
14. **A table tombstone is a normal row, and is never purged.** A whole-table
    `TRUNCATE` is ONE reserved-partition row in the table's own LSM
    (`src/table_tombstone.rs`); every read path folds its `DeletionTime` into the
    partition it reads (`merge::apply_table_deletion`) so the table reads as empty
    *immediately* on commit, while `merge::reclaim_covers_table` drops the covered
    rows only at the next compaction — **logically immediate, physically lazy**.
    `TRUNCATE` then `VACUUM` is strictly equivalent in effect to an immediate
    truncate; the split is deliberate for client compatibility, and making
    reclamation synchronous would be a separate change. The marker's lifetime rule
    is *no resurrection*: it is EXEMPT from purge in `compaction::purge` and
    retained until the table is dropped, so a stale replica's older copy can never
    re-appear. Cluster-scope caveat: the marker is a single key, so the ordinary
    write path would route it to only that key's RF replica set — a proper subset of
    the ring when `RF < node count`. It is therefore replicated to **every node
    serving the table at `ConsistencyLevel::All`**, with the target set being the
    whole ring (not one key's RF set) and a loud failure if any node does not ack;
    `CL=ALL` alone is not sufficient because it only filters the replica slice it is
    handed.

## Concurrency

Shared state is published through `ArcSwap` and replaced by compare-and-swap
(`lockfree::update`, bounded at 1,000 lost races, then a loud error). Since
t_d938e6ae that covers the engine table map, each table's `StoreView`,
`IndexCatalog`, schema and NVMe `PinState`.

What replaced each per-table lock, and the test that pins the invariant it
protected (each goes red when its mechanism is sabotaged):

| Was | Now | Invariant / test |
|-----|-----|------------------|
| `write_barrier` (`RwLock<()>`) | `lockfree::WriteGate` per memtable: writers `fetch_add` in, a flush seals and drains | no write lands in a memtable after its flush snapshot: `no_write_lands_in_a_sealed_memtable` |
| `flush_guard` (`Mutex<()>`) | `TableStore::rotate`: a queue one caller runs for everyone, claimed by compare-and-swap; StoreView changes by CAS | one rotation at a time, queued requests coalesce: `flushes_queued_behind_a_running_flush_coalesce_into_one_rotation`; no view change lost: `sidecar_installs_and_flushes_lose_no_view_change` |
| `quarantined_sstables`, `index_unavailable_sstables` (`RwLock<HashSet>`) | `lockfree::SharedSet` | no lost insert/remove: `concurrent_set_changes_lose_no_update` |
| `vector_index_scopes` (`Mutex<HashMap>`) | `ArcSwap` of per-index `Arc` sets | no lost scope: `concurrent_vector_scope_records_lose_none` |
| `fulltext_sidecar_build_lock` (`Mutex<()>`) | per-sidecar claim in a `SharedSet`; a query that finds a build in flight scans instead of waiting | each sidecar built once: `concurrent_fts_sidecar_builds_build_each_sidecar_once` |

Locks that remain (outside this change's scope): `MissingSstableCache`
(`Mutex<HashMap>`, per table), and engine-wide `IndexStateTracker::states`,
`StorageEngine::pending_index_uploads` and the set-aside status.

Waiting that remains, by design: a flush waits (up to 30 s, then fails loud)
for the writes already inside the memtable it sealed; a rotation caller waits
for its own answer; DROP TABLE's `retire` waits for a rotation already
running on that table.

## Position in the dependency graph

A heavyweight internal hub. Depends on `ferrosa-cdc`, `ferrosa-common`,
`ferrosa-index`, `ferrosa-schema`, `ferrosa-sstable`. Depended on by `ferrosa`,
`ferrosa-cluster`, `ferrosa-cql`, `ferrosa-ctl`, `ferrosa-graph`,
`ferrosa-index-builder`, `ferrosa-loadgen`, `ferrosa-postgres`,
`ferrosa-session`, `ferrosa-sparql`. See the root crate index for the full graph.

### Pump wiring acceptance (T-045)

File-backed sharded flushes stream each shard through the aligned pump into an owned staging directory, retain only component manifests, and publish the complete reader set in one view update. Guards remove unfinished staging after workers join. Wiring acceptance covers compressed/plain flush, compaction, restart, runtime pump settings, exact component bytes, and digest readback.

Shard workers collect moved component manifests directly into the fallible output vector; there is no intermediate vector of per-shard results.

T-041 tests exercise actual engine flush/compaction stalls and scoped digest
readback checkpoints (the tests turn `publish_readback` on). Publication, WAL
discard and compaction input retirement wait for readback there; a released flush completes with compaction still gated.
Admission bounds the active memtable; the separately retained flushing memtable
must be included in total memory accounting. These counters do not prove flat
process RSS. The isolated pump benchmark reports its own heap/RSS/throughput;
engine-level E1/E2/E3 RSS and Linux dirty-page/cgroup measurements remain live
acceptance evidence to collect, not inferred passes.

Read-ahead config: `FERROSA_COMPACTION_READAHEAD_BYTES`, default 1 MiB,
range 1..=256 MiB, rounded up to 4096 bytes. Invalid values emit ERROR and fall back;
valid normalization emits WARN with configured/effective sizes. Shutdown can
cancel a parked producer, then joins once the outstanding device call returns.

### Durable input retirement (T-024)

After the committed replacement is visible, retirement hides each input before
reclaiming its files. A generation directory moves to `.retired-<generation>`;
flat layouts move Data.db first, followed by every generation-prefixed component,
including index sidecars. Directory fsyncs precede reclamation and follow removal.
Any failure retains the replacement intent and records a warning and counter.
The scoped `RetireInput` fault hook exercises failure after Data.db moved; restart
and subsequent retries finish the remaining components idempotently.

### Cancellation while delivering completed results (T-025 slice)

Result delivery uses crossbeam `select!` over the bounded result sender, the
task cancellation channel and executor shutdown. The unsent result remains owned
by the worker; cancellation drops direct-upload buffers, removes staged component
files and releases input claims. The pending-result counter is incremented inside
the selected send expression, before the receiver can observe the result.

### Disk-reserve cancellation (T-025 slice)

The write-admission reserve check requests cancellation of the largest registered
compaction by total input bytes. The same registry retains one token and size per
task; it excludes already-cancelled tasks and waits for an outstanding disk-reserve
cancellation to release before selecting another. Cancellation never substitutes
for the actual free-space check: the current write still fails closed while the
reserve is exhausted, and later writes can proceed once space recovers.

### Table DDL and compaction cancellation (T-025)

DROP TABLE, DROP KEYSPACE and TRUNCATE pause compaction admission, invalidate
submission tickets captured before input selection, cancel active tasks, and
await claim release before removing table data. The task registry and input
claims share one lock. Result publication and finalization notify async waiters;
no Tokio worker blocks on compaction completion. A committed replacement still
finishes its existing finalization before DDL proceeds. CQL, pair, cluster and
Raft application boundaries hold the pause through schema/storage changes.
Synchronous storage entry points return a busy error while work is active;
async callers use `unregister_table_and_wait` or `truncate_and_wait`.
Async APIs take `Arc<StorageEngine>` so an owned finalization job can survive a
request disconnect. TRUNCATE retains its pause through asynchronous S3 cleanup;
a dropped DDL waiter cannot strand a dequeued result or release its claim early.

### Durable S3 compaction completion (T-026)

The replacement record remains the recovery cursor after local input retirement.
It advances through `Retired`, `S3Uploaded`, `S3Manifested`, and
`S3DeletesEnqueued`; the pending-upload log carries replayable upload work and
is removed only after manifest publication. Startup reconstructs missing upload
entries from `Retired` or `S3Uploaded` records, then resumes idempotent deletes
from manifested records. A failed S3-delete enqueue is logged and leaves the
record for retry. Pinned and local-only compactions remove the record after
local retirement without attempting S3 work. Mock-store crash tests interrupt
pending-log, manifest-CAS, delete-enqueue, and pinned-retirement phases.
### Operator compaction stop (T-025)

Operator stop requests use `CancelReason::Operator` under the task registry lock.
They select all current tasks or one registered table, preserve the first recorded
cancellation reason, and leave admission enabled. Counts describe the registry at
request time; the caller does not wait for finalization or promise reclaimed disk.

### Compaction digest-failure retry

Digest or output-verification failures retry with exponential backoff (default
1 s initial, 60 s maximum). `FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS` accepts
1–60,000 ms and `FERROSA_COMPACTION_RETRY_BACKOFF_MAX_MS` accepts 1–600,000 ms;
out-of-range values clamp with a WARN, invalid integers use the default with an
ERROR, and a maximum below the initial delay is normalized up to the initial
delay. Three consecutive failures pause that table by default;
`FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT` configures the threshold (1–100,
default 3; out-of-range values clamp with a WARN, invalid integers use the
default with an ERROR). The pause and retry streak are in memory: restart clears them, or an
operator can call
`StorageEngine::resume_table_compactions_after_digest_failures(table_id)` to
resume and reset the streak.

## RRD segmented tables

A table carrying `rrd.segment_window` is stored as immutable, time-bounded
segments: one file per window, whose rows all fall inside that window. The
segments never overlap in time, so row order across them is already the read
order and there is nothing for a compaction strategy to merge.

- **Selection.** `StorageEngine::strategy_for_table` returns
  `compaction::NoCompactionStrategy` (always `Vec::new()`), and `maybe_compact`
  returns `false` before its bounded-backlog branch. The second guard is not
  redundant: the backlog branch builds a task from the smallest SSTables without
  consulting any strategy, so a table with more segments than `max_inputs`
  would still be rewritten there on every flush. Both are keyed on
  `RrdConfig::is_segmented`, which is the *presence* of `rrd.segment_window` —
  a hand-edited schema whose window no longer parses must not fall back to UCS.
- **Configuration** (`rrd::config`). `rrd.segment_window` and `rrd.retain` are
  required (no shared defaults: both are properties of the series' write rate),
  `rrd.block_bytes` defaults to `DEFAULT_BLOCK_BYTES` (1 MiB). A malformed
  duration or size, a missing companion key, a zero window or block, or a
  retention shorter than one window fails table registration, the same contract
  `consolidation.*` already has. Durations reuse
  `timeseries::config::parse_duration`; sizes use `size_units::parse_size`, the
  crate's only size parser.
- **Window arithmetic.** Microseconds, the cell-timestamp unit. A timestamp
  exactly on an edge (`k * window`) belongs to the window that starts there.
  Segment identity is derived from the window start alone, so two rows in one
  window cannot split across segments.
- **The segment writer** (`store::flush_segmented`). A flush of a segmented table
  buckets the sealed snapshot by window and writes **one generation per non-empty
  window**, so a window is always exactly the set of generations whose rows fall
  in it — which is what makes retention an unlink later. It runs *before* the
  token-range shard decision, because a shard split would cut one window across
  several files. Rows are bucketed by the first clustering component, decoded
  with `time_series_row_timestamp`. Empty windows produce no file, and an empty
  memtable produces no generation. A partition's statics and partition deletion
  ride in its earliest-window generation only; reads merge every source of a
  partition, so this stays invisible to them. The late-writer drain compares
  against the union of a partition's window generations rather than one file.
  Two tables are refused at registration rather than producing un-expirable
  files: a clustering key that is not an 8-byte timestamp, and a table declaring
  a secondary, vector or full-text index, whose memtable postings are not
  windowed and would point at rows another generation holds.
- **Not yet implemented in this slice:** retention by unlinking the oldest
  expired segment through the existing retire path, read-path reporting of an
  unlinked window as absent, and a generation → window index (retention needs one:
  `SstableDescriptor::min_timestamp`/`max_timestamp` are *write* timestamps, not
  the data timestamps a window is defined by). `rrd.block_bytes` is parsed and
  clamped by `effective_block_bytes` but still has no consumer — the writer
  landed without needing it.

## jsonb (T-150)

`external_sort` payload accounting counts the canonical jsonb bytes (T-150); a document-sized value never accounts as 0.

## Row-streamed compaction (2026-10-23)

The executor opens/validates inputs and retains publication ownership. Its
`compaction::stream` worker pulls one reusable row per input, reconciles
column/path identities with existing LWW rules, then emits the winning row
through incremental staged BTI output. Full validating readback also reuses one
row. Source and candidate scratch are local to the worker, with no shared cache
lock on sequential chunk decode. Legacy reordering spills through the existing
external sorter at 4 MiB plus one row; the all-purged safety fallback spools
rows to staging disk. Working memory still includes maximum individual row
width, input fan-in, reader metadata/read-ahead and bounded writer pumps.

Deferred clustered compaction values use checked logical `ValueSpan` offsets.
The pending cursor checks bounds first; winner and tie reads validate their own
chunks. Before advancing a source or emitting its merged row, compaction validates
every unread raw span, including schema-dropped columns. This avoids a separate
validation pass over fetched values while preserving checks on discarded bytes.
Ordinary losing values do not allocate payload buffers. Schema ordinal remapping
moves spans and their original validation indices with cell identities. The public
metadata cursor still validates spans eagerly. Large-cell, exact-tie, remapping,
and corrupt losing/dropped-value tests cover this path alongside fully decoding
output verification.

Refactor plan for the dense compaction state machine: extract header
reconciliation, candidate selection/output-slot updates, and purge/fallback
preparation/finalization as separate worker-owned phases. Retain stable source
ordering, descriptor remapping and the allocation/correctness guards during
extraction. The current new-module coverage gate uses an isolated LCOV section
and passes the 80% baseline (85.67% lines); this is not workspace coverage.

Unresolved exact metadata ties follow `task.inputs` source priority, consistent
with the existing `merge_partitions` oracle's supplied-source order. Adjacent
duplicate rows cannot change which source supplies equal-timestamp row TTLs,
delete-time metadata or otherwise equal cells; earlier duplicates from the same
source retain priority. The timestamp/value/expiry LWW comparator is unchanged.

### Cell payload boundary

Cell payloads use `CellBytes`; merge metadata stays independently owned.
Compaction and SSTable reads use caller-owned mutable scratch before publishing
immutable payloads. Commit-log and spill encodings retain their byte sequences.

Published cell bytes are shared across row copies. Readers recover only unique
scratch capacity; retained older payloads remain immutable. Memory estimates
charge the full retained backing and a conservative shared-owner allowance.


### Index sidecars across column-layout changes

A rotation captures the target schema with its target index catalog. Frozen rows
and postings retain their original schema. Before extracting sidecars, the target
catalog is mapped by column name into that frozen layout, including predicates,
full-text positions and vector positions. Missing source columns use an ordinal
outside the u16 cell-tag space and contribute no postings. Unchanged scalar index
definitions reuse their frozen postings. Ordinary flushes borrow the catalog; a
schema change clones only index metadata, without remapping or copying rows.

## Resident BatchTxn WAL framing

`apply_batch` lowers BatchOps into mutations and wraps them in a versioned
internal transaction record (`commitlog/transaction_record.rs`). Ordinary entry
CRC framing covers the entire set. The reader validates and decodes every member
before exposing one, assigning consecutive virtual offsets from the physical
record's offset. Dirty-table tracking uses the same offsets. `BatchTxn` rejects
a whole record exceeding segment capacity before append and forces fsync before
applying rows and dispatching observers. The streamed `WriteSetSource` batch
API remains separate. Callers requiring query-level atomic visibility must hold
a publication barrier across reads and the commit, as the graph engine does.


### PostgreSQL table incarnation isolation (2026-10-26)

`PostgresMvccApplyObserver::acquire_postgres_apply` provides an owned lifecycle lease for the caller to retain through metadata preparation, atomic storage apply and publication. Production PostgreSQL observers validate every bound table UUID before returning a lease; all error paths release it by RAII. Storage continues to treat PostgreSQL metadata as opaque and adds no schema dependency. The default no-op hook preserves non-PostgreSQL/test observer compatibility; an observer protecting PostgreSQL incarnations must override it.


### Storage-owned recovery admission (2026-10-26)

The public `assert_table_recovery_complete(&TableId)` checks a registered,
quiesced local table after its `open` handoff and deferred replay are drained.
A monotone per-table `recovery-incomplete/` summary is atomically published using
`schema_snapshot::persist_bounded_json` and directory fsync before a rejected row
can be treated as retained. A live table latch is set first, so a failed summary
write also prevents later flush checkpoints. The document is bounded to 256 bytes
on read, stores only version/incomplete state, and survives table-directory
lifecycle cleanup. It is never cleared by this implementation.

Startup, explicit replay, lazy registration, and set-aside reingestion use strict
application errors. Successful quarantine preserves valid-row salvage but blocks
migration; quarantine or summary persistence failures propagate and retain the
source frame. Explicit replay durably logs supplied mutations before application;
failed and unattempted items remain queued. Admission also scans existing
set-aside and quarantine artifacts and fails closed on unreadable status.
This is local recovery status, not proof of unobservable historical completeness
or distributed admission fencing. Callers must quiesce all Direct access.

Reader rejection is also covered: CRC failures, undecodable payloads, malformed
transaction envelopes and nonempty rejected tails persist unknown-source evidence
before survivors are delivered or a source segment can retire. Such evidence
blocks admission for every table and survives restart. Normal empty padding and
torn creation headers do not create false rejection evidence. Persistence failure
returns an error and keeps the source bytes. Replay/checkpoint locking prevents
flush from crossing an unhandled replay frame.

Existing WAL must be recovered via `StorageEngine::open`. Constructors using
`new` detect pre-existing WAL artifacts and refuse admission for that engine,
without decoding or reimplementing WAL recovery. Fresh `new` engines can admit
clean tables.

Set-aside replay retains the exclusive recovery checkpoint gate through its
durability flush. It uses the guarded flush body directly, avoiding recursive
read-lock acquisition while retaining the SSTable and WAL durability ordering.

## Count allocation and result-boundary regression coverage (2026-10-27)

The resident single-source count path borrows its Arc-pinned partition. It no
longer clones the unrelated Row/Cell metadata vector; table-deletion shadowing
still uses an owned filtered partition. Allocation guards vary column width and
payload size independently. Counts remain O(N); TTL, tombstone and overlap
semantics retain their existing read/merge rules.

## Single-row COUNT pushdown

`count_live_single_row_range_matching` is a separate exact liveness counter for partitions containing at most one non-clustered row and no static row. Stable primary-key liveness uses SSTable row metadata and shared resident partitions. TTL, row/partition deletions and table tombstones trigger full reads of all overlapping pinned source partitions before LWW reconciliation; this preserves value-based ties and source column mappings. Source refill happens after these reads. The callback runs after the pinned physical image is obtained. Exceptional rows can read payload bytes; this API does not promise zero payload I/O for TTL/deletion cases. Existing `count_range_matching` remains unchanged in its liveness contract.

## Immutable scalar scan values

CQL values consumed by sorting/test adapters carry shared immutable text/blob payloads. Storage cell payload ownership remains `CellBytes`; cloning it shares immutable backing. Existing external-sort, spill and read formats are unchanged by the runtime-value representation, and shared decoded values do not imply that storage metadata or final response buffers are allocation-free.


Strict pair QUORUM uses `retain_commit_log_for_archive` before admission and
`archive_commit_log_before_ack` after local WAL fsync. The barrier serializes
with background archive publication, closes/seals WAL segments, streams each in
8 MiB multipart chunks with incremental SHA256, and awaits the ordinary PITR
archive manifest before marking the segment archived. Upload/manifest failure
or cancellation never produces a successful barrier. Existing archive keys and
WAL recovery format are unchanged; no SSTable synchronization shortcut is used.
A configured S3 backend supplies the destination without requiring
`FERROSA_ARCHIVE_ENABLED`; local `file://` storage cannot satisfy this barrier.

Rotation is serialized through final flush and closed-list publication; sealed
segments reject delayed allocations, and admitted writers drain before the
final disk snapshot. A failed final sync retains the segment for a later retry.
Strict retention remains enabled until shutdown, so unarchived WAL can grow
while the follower is healthy or S3 is unavailable. Default pair mode does no
new remote work. A cancelled multipart transfer can leave an incomplete remote
upload for the bucket lifecycle policy to clean up; it has no manifest entry or
ACK. Before upload, bounded local hashing checks existing manifest entries and
conditionally creates a SHA256/size reservation for the immutable WAL key.
Conflicting reuse of an ID fails before overwrite; identical-byte retries are
safe. Claims contain only control metadata, and never satisfy an ACK or replace
the ordinary archive/manifest recovery contract. Manifest append uses bounded
CAS retries across engine instances. Backends without conditional CREATE/update
fail closed. After losing local WAL state, restore the archive or choose a fresh
node prefix before accepting new writes; reset IDs cannot overwrite old ACKs.


Keyed index lookup re-evaluates each posting against its current row using one
shared scalar predicate matcher. The matcher uses the current catalog, the same
BTree/Hash/Composite/Filtered/Phonetic/Geo encoding as index maintenance, declared
clustering/partition-key component decoding, filter predicates and live cells.
Old postings cannot return a row whose indexed value changed, expired or was
tombstoned. Cluster coordinators use the same matcher after canonical row reads.
Missing/non-scalar declarations and unsupported static-cell/complex-element
predicates fail loudly instead of guessing. The matcher performs no table scan
or persisted-index-catalog lookup.

Identity-encoded BTree/Hash/Composite/Filtered predicate comparisons borrow the
query and cell slices; they do not clone either payload merely to compare it.
Phonetic and Geo retain their required encoding transformations. The current
writer rejects empty clustered byte keys; an unsupported empty scalar posting
on a clustered table is refused before a partition-wide fallback. Ordinary
nonclustered rows with empty clustering remain supported. No accepted-write or
internode wire contract was expanded.

### Group drop recovery transactions

`StorageEngine::unregister_tables` records the group's drop timestamps in one
bounded ledger transaction, marks its pending sweeps in a second transaction,
and clears those sweeps only after every physical removal succeeds. Timestamp
updates retain the maximum existing value. A physical failure returns an error
and retains the group's recovery intents; it does not acknowledge an unfinished
drop. The caller serializes schema recreation with the shared lifecycle writer.
Single-table unregister APIs retain their existing behavior and recovery format.

### Commit-log sync markers: reserve-ahead, write-once

A segment is a chain of sections, each opened by an 8-byte head marker
(`next` u32 BE + CRC32(segment_id || next); encoding unchanged). The slot at
`HEADER_SIZE` is the first head. `Segment::flush_to_disk` is the only path to
disk, and every call closes the current section under `marker_link`: it
reserves the next head slot `S` (counted as an in-flight writer), writes the
current head with `next = S`, then claims `[planned, min(S, written))`, writes
it at its own offset and syncs. A flush with nothing allocated since the head
reserves nothing.

Flushes overlap (FMEA ST-115). The flush lock (`file_handle`) covers choosing
the range, draining the append path and the page-cache write, in claim order,
so the file is always a contiguous prefix of the buffer. The device sync runs
after the lock is released, so a writer that appends during another writer's
sync starts its own sync at once and waits for one device flush, not two.
`last_flushed` is raised to a range's end only under `flight` and only once it
equals that range's start, so durability is published in order even when a
later sync finishes first. A caller whose target already lies in a claimed
range (`planned`) joins it and issues no sync. It waits for `planned` as it was
when it joined, never for a range claimed later: its target can end in the
empty head slot just past `planned`, and that slot stops counting as covered
once a later flush moves the head (FMEA ST-146). A failed write or sync bumps
the flight epoch: every unpublished range and every joined caller fails,
`planned` rolls back to `last_flushed`, and the next flush rewrites the same
bytes (they were never durable, so the no-rewrite invariant holds).
`release_buffer` waits until no claimed range is in flight. Tests inject sync
delays and failures through `SyncFaults` (`test-support`).

`min` with the published length is what keeps a flush from publishing a range a
writer has reserved but not yet filled: `allocate`'s CAS names the bytes, and
`SegmentBuffer::publish` is what makes them exist. A writer therefore writes its
own range through `range_mut` and publishes it, and a flusher reads
`SegmentBuffer::prefix(end)` under `file_handle` after `wait_for_writers`, so two
writers' views never overlap and a flush never carries bytes that were only
reserved. That costs a slow writer one extra incremental flush; taking `S` alone
would write zeros over its range and move the watermark past it, so the entry
would never reach disk while the index said it was there. When no slot fits, or the segment is sealed for
rotation, the final head is written with `next = 0`, the chain is closed and
the segment takes no more appends.

Invariant: no byte below the durable watermark is ever written again. The
previous writer patched the PREVIOUS marker in place (below the watermark), so
a reader tailing the open segment could see one offset change from EOF to a
link (PR 648's streaming audit). `SegmentReader` reads both layouts;
`refresh()` still re-reads the current marker so old segments stay correct.
Tests: `commitlog::tests::no_durable_byte_is_rewritten_by_a_later_flush`,
`commitlog::segment::tests::{a_tailing_reader_sees_every_entry_and_no_seen_byte_changes,
concurrent_writers_and_flushers_keep_every_entry_and_never_rewrite,
a_segment_in_the_old_patched_layout_still_replays,
a_full_segment_closes_its_final_section_to_eof_and_replays}`.

### Commit-log contention test support

The `test-support` feature exposes a callback that holds the active commit-log
segment's existing file mutex. Sibling-crate progress tests use it to exercise
real flush/fsync contention with deterministic release and ordinary storage I/O.


### Bounded physical projection metadata

`StorageEngine::read_projection_rows` is a nonzero-bounded, exclusive-cursor
metadata read for serialized canonical projection writers. It merges source
metadata without deletion suppression, preserving hidden row tombstones and
physical clustering cursors; table/partition deletion watermarks remain attached.
It is not a logical query result. Existing read APIs retain their deletion
visibility rules and retry/corruption policy. Memory remains bounded by source
count times the requested page size.


### Consistent cell ties across storage paths

Read, compaction and repair cell comparison delegates to the same common ordering as the memtable. An equal-timestamp cell deletion therefore remains a deletion across a flush and cold reopen. This changes reconciliation of previously conflicting ties, not the SSTable or commit-log format.

Reader compatibility: future WAL header versions are refused before entry decoding. Version emission is unchanged; generation-aware WAL/Pair payloads require a reader-first rollout.

Deferred compaction and resident read merges share the same total cell order. The independent validation oracle states that order separately, including tombstone and TTL tie-breakers.

### Synchronization and verification update (2026-12-03)

Reader hits use immutable maps and acquisition pins; eviction must claim an idle entry before removal. Observer snapshots share retirement gates, and consolidator removal drains existing callbacks. Per-partition memtable locks are still present; reusable immutable-node publication remains outstanding.

Periodic notification is bounded and coalesced rather than guarded by a writer-side
wake mutex. Dirty-offset CAS and identity-checked removal preserve a newer mark
racing conditional discard. The file-flush, marker and rotation locks retain their
original durability responsibilities. Observer retirement completion parks on a
bounded token rather than spinning while callbacks finish.

## Overlap-aware size-tier planning (2026-12-04)

Ordinary size-tier planning sorts references within each size bucket into
connected, inclusive token-overlap runs. A run produces work when some token
in it is covered by `min_threshold` SSTables (2026-12-10: its overlap depth,
`max_overlap_depth`), not when it merely holds that many files. Disjoint
shards from one flush are retained independently; subsequent overlapping
versions remain eligible. Nested token ranges retain the complete connected
run, shared boundary tokens count as overlap, and invalid/wrapped bounds are
conservatively treated as the full ring.

Why depth and not length: a flush splits by partition count, so the shards of
two flushes of one token space have different boundaries and chain into a
single connected run. Two flushes of four shards are eight files and two
versions of any token; counting files compacted a sharded table on every
second flush. A table whose flushes are not sharded behaves as before, since
each of its files spans the flushed range and depth equals file count.

Existing input-count/byte bounds, legacy rewrites and the engine's bounded
backlog fallback remain in force. The fallback can still consolidate disjoint
files when protecting the backlog bound: it takes the smallest files once a
table holds more than `max_threshold` (32) of them, whatever their ranges, so
a host with more than eight flush shards reaches it before four versions
overlap. More physical files can remain live under the ordinary policy;
foreground reads prune their cached token bounds. The change introduces no
row materialization or new synchronization on reads.

## Publication without a read-back, verified upload, scrub (2026-12-12)

An SSTable is published on the checksums its writer computed in memory (a
CRC32 per stored chunk and a whole-file digest), the component-length check
and an fsync of every component. Nothing is read back before promotion;
`[storage] publish_readback = true` restores the read-back, which is also the
pass the optional compaction output decode runs in. What is given up is the
independent decode of the staged file before promotion.

The stored bytes are compared with those checksums by the first later pass
that reads the whole file:

| Node | Verifying pass | Commit-log position released | Compaction inputs retired |
|---|---|---|---|
| No object store | background scrub | at the flush | at the swap |
| Healthy object store | the upload's own read | when the manifest lists every generation the flush waits on | when the output's upload is confirmed |
| Object store degraded | background scrub | at the flush; what was held is released on entering | at the swap; what was held is retired on entering |

`upload_release::ReleaseLedger` (no I/O) records what each flush waits on and
the object store's health; `engine/durability.rs` acts on it. Degraded means
`object_store_down_after_failures` consecutive failed sync passes (default 3)
or an SSTable waiting longer than `upload_retention_cap_secs` (default 1800).
The mode is edge-logged at WARN and exported as
`ferrosa_storage_object_store_degraded`; the node leaves it when uploads have
caught up.

A checksum mismatch, wherever found, quarantines the generation and asks the
registered `self_heal::RepairTrigger` for `[min_token, max_token + 1)`. An
upload mismatch also keeps the commit log (a restart replays it) and uploads
nothing of the generation. `scrub.rs` reads through `DirectReadFile`, paced to
`scrub_rate_bytes_per_sec`, one pass per `scrub_interval_secs`; with a healthy
object store it is off unless `scrub_with_object_store` is set. The README
section of the same name lists the metrics and the limits.

## Whole-file read passes are counted (2026-12-10)

Before 2026-12-12 every `Data.db` was read whole three times in its life: to
verify it before a flush promoted it, as compaction input, and as the
verification of the compaction output it was merged into. The two verification
passes are gone by default (section above): `flush_verify` and
`compaction_verify` stay at 0 unless `publish_readback` is on. Compaction
input is read with direct I/O by default. The storage metrics text reports
each pass:

- `ferrosa_storage_sstable_read_pass_bytes_total{purpose}`: stored bytes read.
- `ferrosa_storage_sstable_read_passes_total{purpose}`: passes completed.

`purpose` is `flush_verify`, `compaction_verify`, `compaction_input_direct`
(always a device read) or `compaction_input_cached`. Only completed passes
count: a refused publication or a cancelled merge adds nothing, so the totals
never overstate. `FileFlushTarget::verify_read_passes`/`verify_read_bytes` and
`ExecutedCompaction::read_passes` give the same figures for one target or one
task, for callers and tests that share the process with other work.

`ferrosa_storage_compaction_scan_fetch_bytes_total{cause}` (`window`,
`sparse`, `discarded_prefetch`) reports what a direct compaction scan fetched
from the device; `window` plus `sparse` above the direct input bytes is input
fetched more than once. The scan cursor keeps the previous verified chunk
beside the current one, so the merge's step back from a row's metadata to its
value (2026-12-12) costs neither a second fetch nor a second decompression.

## Memtable size is resident bytes (2026-12-12)

`Memtable::size_bytes`, which the flush threshold and the backpressure limit
are compared with, charges what the memtable holds: per row the `Arc<Row>`
allocation, clustering bytes, cell buffer and value backing at reserved
capacity; per partition its allocation, the key once (bytes and shared
owner: the map's key and the partition's share them since t_7a1e2cc3), the
`rows` buffer and the map entry. It previously omitted every per-partition
cost and the `Arc` headers: a key-value row (12-byte key, 150-byte value) was
accounted at 350 bytes while holding 662. The estimate is within 0.5% of a
counting allocator on both backends and is held to 3% by
`tests/memtable_accounting_tracks_resident_bytes.rs`. A table flushes when it
holds the configured bytes, which for small rows is about half as many rows per
configured byte as before. Allocator size-class rounding is not included.

The defaults follow from that: flush at 128 MiB
(`DEFAULT_FLUSH_THRESHOLD_BYTES`), refuse writes at
`max(4 × flush threshold, 64 MiB)`, 512 MiB at the default. The previous 64 MiB
and 256 MiB, counted the old way, held about 121 MiB and 484 MiB. Both are
`[storage]` keys in `ferrosa.toml` (`flush_threshold_bytes`,
`memtable_backpressure_bytes`); `resolve_memtable_limits` rejects a malformed
value by name at startup.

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

`FERROSA_STORAGE_PAGE_CACHE` defaults to `1`: checksum-verified foreground SSTable pages remain eligible for reuse in the OS page cache. Compaction inputs independently default to bounded direct scans (`O_DIRECT` on Linux, `F_NOCACHE` on macOS), including when foreground caching is enabled. `FERROSA_COMPACTION_DIRECT_READ=0` explicitly selects buffered compaction inputs; otherwise the broader `FERROSA_DIRECT_IO` setting applies, with the specific setting taking precedence. Unsupported direct I/O falls back with a warning and a counter. Setting `FERROSA_STORAGE_PAGE_CACHE=0` restores post-verification DONTNEED hints without changing compaction input selection. After publishing a compacted view, removed input readers leave the reader pool; their native chunks retire when the last reader closes, while borrowed immutable buffers remain valid and charged until released. New reads populate chunks belonging to the replacement SSTables. Checksum verification, corruption refusal, WAL sync and atomic publication are unchanged. Output verification still includes buffered reads; this policy does not eliminate all background page-cache traffic. New SSTables follow the same split (ST-116): a flush writes through the page cache and the resident chunk cache (`OutputCache::WriteThrough`), so reads of just-written data and the write verify are served from memory. Compaction uses `OutputCache::DirectWriteThrough` to bypass the OS cache and retain decoded chunks in spare resident space.

The cache is demand-filled and reclaimable by the kernel under host/cgroup memory pressure. It adds no private full-file cache, eager host-sized allocation, or foreground lock. This switch does not reserve headroom or enforce an exact cache byte capacity. `MemAvailable` includes reclaimable cache; it is not a target allocation. Streaming/bulk workloads can opt out when measured cache pollution outweighs reuse.


Compaction writes its uniquely owned output row directly through the borrowed
SSTable writer API, returning that row by move for buffer reuse. It does not
allocate a temporary `Arc<Row>` or a one-row partition wrapper per output row.
Legacy regular collection blobs are expanded only when present; static rows are
expanded once at partition begin. Metadata reconciliation, loser-span checksum
validation, tombstone/purge rules and output verification remain enforced. The
public-executor guard `compaction_streams_partitions_and_large_values_with_bounded_heap`
covers compressed scalar rows, complex collection/purge output and large values.
This removes one allocation per emitted row, not all compaction allocations.

Recovery and self-heal validation open partition/clustering indexes through the
same component loader but bypass whole-index heap buffers. They retain mapped
or bounded positional access, including for components below the foreground
buffer threshold. Validation uses the existing task-owned scan cursor, bypassing
shared point-read chunk caches instead of retaining an entry for every scanned
chunk. Recovered pooled readers retain the index policy. Integrity,
checksum and truncation validation are unchanged; the recovery heap-scaling
regression guard exercises the production smoke-test entry point.

## Scored full-text search (2026-12-06)

`StorageEngine::fulltext_search_scored(table, index, query, limit)` returns
`(doc_key, BM25 score)` pairs ordered by score descending with a deterministic
doc-key tie-break. `fulltext_search` remains as the key-only compatibility
wrapper. Cross-source hits are deduplicated by doc key with the maximum score
before ordering/truncation. The key-only wrapper preserves the new order.

## Publication verification ownership

Since 2026-12-12 the data-verification gate described here runs only with
`[storage] publish_readback = true`. By default publication is staged-length
checks, component sync, the partition-count check against the opened index,
promotion and directory sync (see "Publication without a read-back").

With read-back on, file-output publication follows staged-length checks, component sync, a combined independent data-verification gate, component identity recheck, promotion and directory sync. Private verification receipts identify the reader that performed the checks; the publisher also validates deferred writer counts before assigning live names. Immutable parsed metadata is moved across the same-object rename rather than loaded by a second reader.

Optional compaction full decoding is integrated into this pre-promotion gate. It preserves clustered-row/partition tally checks and cancellation boundaries while retaining mandatory digest/framing validation when disabled. Corruption or incomplete validation cannot produce a usable publication receipt. Cancellation may still drain raw bytes to preserve digest-first error precedence. Component identity checks assume the staging generation namespace remains exclusively owned; they are not a security boundary against unrelated external filesystem writers.

### Late observer completion on inline writes

Inline eligibility is optimistic. If an observer appears before the shared
write path selects dispatch, the WAL and memtable application are retained and
a non-Clone completion owns the originating engine, mutation and watermark
admission. Completion runs on the coordinator blocking pool before local ack;
it dispatches observers once and never replays the source write. Sync derivation
and async full/closed-queue fallback both use that completion. A dropped local
join handle detaches the work; a worker panic produces failure rather than ack.

## Resident-first compaction input

**Resident-first direct compaction inputs** — direct compaction reuses an
  existing generation reader from the engine reader pool after strict component
  checks. Its private cursor borrows resident verified chunks and opens a bounded
  direct source only on a miss, without admitting scan data or promoting cache
  eviction age. Inputs absent from the pool keep private direct scan readers;
  those readers are never installed into the foreground pool. Output verification,
  publication, purge and durability rules remain unchanged. Explicit buffered
  compaction mode retains its existing scan behavior.

Input bytes are counted by source (2026-12-12): `compaction_input_resident`
for chunks taken from memory, `compaction_input_direct` for chunks read from
the device (private scan readers and the cold sources of already-open
readers), `compaction_input_cached` for the buffered mode. The cold source's
fetches are added to `ferrosa_storage_compaction_scan_fetch_bytes_total`, and
a cold already-open input is fetched about once per byte through the
read-ahead window (FMEA ST-119).

## Which caches a new generation goes through (2026-12-16)

A flush is inbound client data, likely to be read back: it is written through
the page cache, and each data chunk is admitted to the resident chunk cache as
the writer produces it (`OutputCache::WriteThrough`, chosen in
`TableStore::options_for` unless `FERROSA_SSTABLE_WARM` or the table's switch is
off). Admission evicts by LRU like a read's, so nothing assumes the data fits.
`FileFlushTarget::promote_staged` hands the chunks to the published reader
after verification, so verification reads the file. Compaction uses
`OutputCache::DirectWriteThrough`. It keeps direct file output and admits chunks
only into spare resident capacity. The executor owns that handle until the
promoted reader opens. Aborting publication drops the handle. Readers fall back
to disk for any missing chunks. `seed_reader` installs both. The
earlier pre-publication warm (read the whole file back) and index lock-ahead
(lock the whole index from free budget) are removed: both assumed a whole file
fits.

### Vector metric registration

Creation, replication and schema reload use the same metric resolver. The
metric feeds the memtable and flushed HNSW sidecars. The restart regression
uses three vectors giving three different nearest neighbors for the same query.

## Local clustering slices

The write path validates a versioned mutation before logging it. An otherwise
invalid negative TTL tag keeps its encoding distinct from ordinary clustering
keys. The admitted write and WAL replay install a content-addressed,
fsynced range record beside the table's local SSTables. Merged reads apply
the highest covering timestamp to each row before counting or returning it.
The records outlive ordinary compaction and must stay with the table directory.
A configured local file backend mirrors the records and reloads them on registration. Remote object stores and snapshot export are refused. See the storage README for operational
limits.

## Single-list IVFFlat

A vector declaration with `method=ivfflat`, `lists=1` and Euclidean distance
builds full-precision global and per-key lists on flush or backfill. For an
exact single-row SQL search, the metadata merger enumerates live keys of one
stable generation. Each live key must have one scored posting. A bounded heap
selects the keys for base reads. Missing coverage, concurrent publication,
multiple generations or pending writes require the regular scan. This first
implementation still opens each scoped posting and has linear scan cost.

## COPY batch ownership

Atomic batches check row watermarks and entry sizes during one traversal. Table
admission completes before WAL append. The existing durability barrier still
precedes memtable application and observer notification. Typed producers can start
an ordered spill using `WriteSetStage::spill_now`.

## Batch allocation behavior

Atomic batches cache the most recently used qualified table identity across visits.
Every mutation checks both names. WAL dirty tracking verifies the supplied identity
or reconstructs it from the mutation. A mixed batch keeps separate per-table
positions and retains observer order and the durability barrier.

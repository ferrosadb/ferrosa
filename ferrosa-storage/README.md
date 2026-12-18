# ferrosa-storage

Atomic resident write-sets accept a borrowed mutation slice through
`WriteSetSource`, allowing pair replication to retain its input without cloning
the complete batch before local WAL persistence.
Range-read fragments retain a configurable row bound (default 4,096), with
continuation across fragments; it is not a total query result limit. Fragment
row vectors now grow as rows are emitted instead of reserving the full bound
for every partition, avoiding oversized allocations for narrow partitions.
Fragment cursors retain immutable shared memtable partitions and pull row
metadata on demand instead of cloning the whole body. Uniquely owned rows move
into the cursor. Already ordered rows avoid sort scratch; noncanonical shared
input retains ordering through an index vector. Cell payload backing stays
shared. The ordering precheck still examines the source's clustering keys.

> The single-node storage engine: memtable → commit log → flush → SSTable →
> S3 write-behind, plus compaction, local cache, NVMe pinning, secondary-index
> pipeline, snapshot/PITR, and the corruption quarantine + self-heal controller.

## What this crate is

`ferrosa-storage` is the **storage substrate** of the platform — the largest and
most critical crate in the workspace (~73k LoC across ~95 source files). It owns
the full single-node data lifecycle: writes land in an in-memory memtable, are
made durable through a write-ahead commit log, are flushed to BTI SSTables on
local NVMe, and are then asynchronously uploaded to S3 (the durable store).
Local disk is a write-behind cache; S3 is authoritative.

Every query front-end (CQL, Postgres, SPARQL, Graph) and the cluster layer reach
data through `StorageEngine`, directly on a single node or behind
`ferrosa-cluster`'s `WritePath`, which routes to the replicas of a cluster.

## Count allocation

Single-source resident counts borrow the immutable Arc-pinned partition instead
of cloning its Row/Cell metadata. The table-deletion branch still owns its
filtered value, and overlap/TTL/tombstone handling is unchanged. The allocation
regression varies row width independently of payload size; this removes metadata
copies and does not introduce an O(1) row counter.

At baseline `5b8356172`, the 32-row allocation fixture requested 5,467 bytes for
one column and 462,427 for 256 columns. After borrowing the pinned partition,
both requested 1,083 bytes. The predicate-count fixture changed from
3,275/231,755 to 1,083/1,083 bytes. These are requested allocator bytes in a
warmed fixture, not RSS or an end-to-end latency claim. The separate payload-size
controls already passed before the fix (`tests/count_payload_alloc.rs`).


## What's implemented

- **Resident-first direct compaction inputs** — direct compaction reuses an
  existing generation reader from the engine reader pool after strict component
  checks. Its private cursor borrows resident verified chunks and opens a bounded
  direct source only on a miss, without admitting scan data or promoting cache
  eviction age. Inputs absent from the pool keep private direct scan readers;
  those readers are never installed into the foreground pool. Output verification,
  publication, purge and durability rules remain unchanged. Explicit buffered
  compaction mode retains its existing scan behavior.

- **Write observers** — synchronous derivation borrows the write's mutation;
  asynchronous queues share one `Arc<Mutation>` per write instead of copying
  rows and cells for every observer. A full or closed async queue derives inline
  on the writer. Queue capacity comes from
  `FERROSA_ASYNC_OBSERVER_QUEUE_CAPACITY`; depth, capacity and backpressure
  events are exported in storage metrics. This covers queue hand-off: derived
  write errors and observer panics retain their existing error handling.
  `tests/observer_payload_alloc.rs` measures allocation requests at the real
  write entry point and checks payload sharing plus stored/queued values.
- **Pages of a clustering range** (`range_page.rs`) — `merge_range_page` merges
  what several sources each read of a range up to a row limit. The page ends
  where the first source that hit its limit stopped, since that source has not
  said what it holds after it, and `RangePage::rest` is the range left to read.
- **Reading part of a partition** (`store/range_read.rs`, `engine/range_read.rs`)
  — `StorageEngine::read_partition_range` returns one such page of a clustering
  range, in either direction, from the memtables and SSTables, with row, range,
  partition and table deletions applied. Every page but the last holds exactly
  the number of rows asked for, so replicas with the same rows return the same
  page. An SSTable it cannot read fails it, as for a full read. CQL, Postgres and replica reads still use
  `read_limited_rows`, which has neither property (t_321e923b, t_9f9249c0).
- **Memtable** — sharded write buffer behind the `Memtable` trait. Default build
  uses `SkipListMemtable` (crossbeam skiplist, feature `skiplist-memtable`);
  `ShardedBTreeMemtable` (64 `parking_lot::RwLock` shards) is the alternative.
  `SkipListMemtable::get` answers the per-read table-tombstone probe from a
  flag, without a skiplist search, until a truncate writes the reserved key
  into that memtable. `SkipListMemtable::put` walks the skiplist once per
  write that creates a partition (`get_or_insert_with`, t_29273513). An
  optional token-keyed hash index beside the skiplist (`memtable/point_index.rs`,
  t_dc47a388; `[storage] memtable_point_index` / `FERROSA_MEMTABLE_POINT_INDEX`,
  default off, read once per new memtable) answers point puts and gets on
  existing partitions, and gets of absent keys, without a walk. Measured on
  `benches/memtable_put.rs` (200k partitions; medians of three interleaved
  runs at 1/2/4 threads): existing-partition writes -42/-31/-30%, hot-key
  writes -49/-27/-11%, point-read hits -57/-54/-45%, misses -91/-82/-75%;
  new-partition writes +19/+25/+60% and full scans +51/+43/+42% per partition
  (one more dependent load through the shared slot), and 554 -> 611 bytes per
  one-cell partition, all charged to `size_bytes`. `benches/memtable_put.rs` measures put, point
  get, scan and bytes per partition at 1, 2 and 4 threads.
  Readers outside the memtable module state what they read through
  intent-named trait methods (t_2bc9b809): `partition_deletion` (the table
  tombstone probe), `get_row` (one clustering key), `read_slice` with a
  `RowSlice` (rows after a key, up to a limit: partition and time-series
  reads), `scan` (borrowed), `scan_sources` (lazy range-merge input),
  `scan_owned` (full text) and `flush_rows`. `store.rs` calls nothing else, so
  a backing can answer them from its own row structure.
  Both backings store a memtable-internal `MemPartition` per key
  (`memtable/mem_partition.rs`) and write through its one `upsert`, so they
  cannot diverge on merge rules; the point reads (`partition_deletion`,
  `get_row`, `read_slice`, `read_range`) run on it under the partition's (skiplist) or
  shard's (sharded) read lock. A `MemPartition` holds its clustered rows two
  ways. Up to `[storage] memtable_small_partition_rows` rows (default 128,
  `0..=4096`, `FERROSA_MEMTABLE_SMALL_PARTITION_ROWS`; t_c79b0200) they are the
  stored `Arc<Partition>`'s sorted `Vec`, merged by the sorted-`Vec` merge
  (`merge_row_into_partition`), and a whole-partition read (`get`, `scan`,
  `scan_sources`) hands out that `Arc` with no allocation. Past it the
  partition converts once to a path-copying byte trie keyed by
  `ClusteringComparator::encode_sort_key` (`memtable/row_trie.rs`,
  t_1150572d): leaves of at most 128 rows in comparator order, compressed
  edges, so a write costs the same wherever its clustering key lands
  (1.0-1.5 us per mid-partition insert into 200k rows, about 21 us on the
  sorted `Vec`). It never converts back: a memtable partition never loses a
  row. Point reads seek in the trie; scans of a trie partition take an O(1)
  clone under the lock and build their `Partition` after releasing it, which
  is O(rows) (FMEA ST-143). `read_range` returns the rows between two clustering
  positions, from either end, in O(log rows + rows returned) (FMEA ST-150);
  store reads do not call it yet (t_321e923b). A proptest runs both representations against the
  sorted-`Vec` merge across the threshold; the model proof is
  `specs/lean4/Ferrosa/Storage/MemtableRowTrie.lean`.
  `benches/memtable_wide_partition.rs` times append, overwrite and
  mid-partition insert into one 200k-row partition, full scans and gets over
  20k ten-row partitions, and the write that crosses the threshold, on both
  backings.
  Per-partition merge-on-write (cell-level LWW, tombstone merge). A write's
  size accounting comes from the rows the merge touched, never a walk of the
  whole partition, so a write costs the same at any partition size
  (`tests/memtable_write_cost_scale.rs`, t_32b6670b). Two
  empty-clustering marker rows carry partition-level state through the row
  write path (and so the commit log and `Mutation`): no cells + non-LIVE
  deletion is the partition deletion, and cells on a clustered table is the
  STATIC row (cells must be static ordinals), lifted into
  `Partition::static_row`. `StorageEngine::apply_partition`
  (`partition_apply.rs`) applies a whole partition received from another
  replica — deletion, static row, rows — and `into_partition_rows` is the shared
  conversion for senders that ship a `Mutation` (P0-3, ST-76). When a legacy
  whole-value collection and path-keyed collection elements meet during replay
  or a live update, the merge expands the whole value into a deletion sentinel
  plus sorted element cells. Whole values in DIFFERENT partitions or SSTables
  are expanded at the writer boundary: every flush and compaction whose output
  is complex-framed runs `memtable::expand_collection_blobs_for_writer` (and
  widens the header minimums for the sentinel), so a simple-framed blob never
  reaches a complex writer. Every expansion is counted in
  `ferrosa_storage_collection_blob_expansions_total{table}` and WARNs once per
  (table, column). `TableStore::write` refuses a whole value that does not parse
  as its collection or whose elements are not values of the element type
  (FMEA ST-66).
- **Commit log** (`commitlog/`) — segmented WAL with CAS-based lock-free
  allocation, forward-linked sync markers, crash-recovery replay, CDC reader,
  S3 archiver for PITR, and per-table checkpoints. Sync markers are
  **reserve-ahead and write-once**: every flush reserves the next section's
  head slot, writes the current head (linked to that slot) and syncs up to but
  not including the slot, so no byte below the flush watermark is ever
  rewritten and a reader tailing the open segment never sees a marker change.
  A full or sealed segment closes its final head with `next = 0`. Segments
  from older binaries (which patched the previous marker in place) still
  replay unchanged. Forced syncs group-commit: a `force_sync` closes its
  section only once it holds the flush lock, so one fsync covers every caller
  queued behind it, and a caller whose entries an earlier flush already made
  durable returns without I/O (FMEA ST-113). Flushes overlap: the flush
  lock is held only to choose the range and write it to the page cache in
  order; the device sync runs outside it, and durability is published in
  order, so a write that arrives while another sync is in flight waits for
  one device sync, not two. A caller whose entries already sit in a claimed
  range joins that sync and returns when it is done, not when a sync that
  started meanwhile is (FMEA ST-146). A failed sync fails its own range, every later
  unpublished range and their waiters, and the next flush rewrites the
  bytes (FMEA ST-115). Three sync strategies
  (`Batch`, `Periodic`, `Group`); **default is `Periodic`** → a bounded
  durability window (see FMEA; a process kill loses it too, because an
  acknowledged entry is still in the in-process segment buffer until the
  timer writes it, ST-1). Every new log generation, `CommitLog::new` as much
  as `open_and_replay_*`, starts above every segment file and checkpoint
  position on disk, so a checkpoint from an earlier lifetime can never
  dominate a later write (restore-on-boot lost writes that way, FMEA ST-115).
  Open-time replay re-logs every mutation it
  keeps only in memory into the new log generation (`ReplayRelog`) and fsyncs
  it before deleting the old segment, so a second crash before the table
  flushes loses nothing (FMEA ST-78). Replay reports through a
  `ReplayProgress` observer (`commitlog/replay_progress.rs`): a progress line
  every 5 s (segments done/total, bytes, mutations, elapsed) and a final
  summary, which `StorageEngine::open` logs. Replayed segments are unlinked on
  the `commitlog-retire` thread, handed over only after the per-segment
  barrier; a crash before the unlink replays them again, harmlessly
  (outage 2026-10-10, F4).
  durability window: writes are refused with `CommitLogNotDurable` while the
  sync thread is dead, fsync is failing, or the oldest unsynced write is past
  `FERROSA_COMMITLOG_SYNC_STALL_DEADLINE_MS` (2000). The sync thread exposes
  `sync_health()` / `restart_sync()` for the node supervisor (FMEA ST-71).
  **A stall also says WHY** (FMEA ST-86): `unsynced_for` is time since an fsync
  last *completed*, which a slow device, an unscheduled thread and a thread
  that was never woken all produce identically — and only the last is a bug.
  `SyncHealthSnapshot` therefore carries `attempts_started`,
  `attempts_completed` (incremented on BOTH the success and failure paths: a
  failed fsync still proves the thread ran) and `attempt_elapsed`, and
  `stall_cause()` returns `StallCause::{DeviceSlow, NoAttemptIssued,
  AttemptFailed, ThreadDead}`. `started == completed` across a stall means no
  fsync was ever issued, so the thread is the suspect, not the disk. The
  ferrosa crate's `CommitLogSyncSupervisor` consumes `stall_cause()` at each
  episode's first deadline: it puts `cause=` in the stall log line and counts
  `ferrosa_commitlog_sync_stalls_total{cause}`.
  A restarted periodic sync thread syncs the dead thread's backlog at once
  (no batch window), and `restart_sync()` returns only once that backlog is
  durable or the stall deadline passes, so a node the supervisor restarted
  acknowledges writes again instead of refusing them for as long as
  scheduling takes.
  Both sync threads re-check the stop flag under their wake lock before an
  idle wait, so a `stop()` that lands between the loop's own check and the
  wait is never lost (FMEA ST-90; it used to leave `stop()` in `join()` for
  the whole idle interval).
  **The sync call is a runtime setting** (FMEA ST-87):
  `FERROSA_COMMITLOG_SYNC_MODE` = `full` (default, `F_FULLFSYNC`, power-loss
  durable) | `barrier` (`F_BARRIERFSYNC`) | `fsync` (`fsync(2)`). The weaker
  two survive a process crash and a kernel panic but not a power loss on
  macOS; on Linux every mode is `fdatasync`. An unknown value stops startup;
  the mode is logged when the commit log opens (a weaker one at WARN) and
  `ferrosa_commitlog_syncs_by_mode_total{mode}` counts the calls actually
  issued. The old `macos-standard-sync` cargo feature is gone: it used
  `File::sync_data`, which Rust implements as `F_FULLFSYNC` on Apple targets,
  so it never changed anything. For the same reason every other
  `sync_all`/`sync_data` in this crate (flush, checkpoint, compaction intent,
  eviction marker) is already `F_FULLFSYNC` on macOS.
  **Two on-disk formats; replay reads both** (FMEA ST-124..ST-128).
  `[storage] commitlog_format` in `ferrosa.toml` (env
  `FERROSA_COMMITLOG_FORMAT`) chooses what NEW segments are written in:
  `legacy` (default; descriptor version 1, the format above) or `fnf`
  (descriptor version 2; design in `ferrosa-suite/specs/commitlog-fnf/`).
  An unknown value stops startup. In `fnf`:
  - each section is an fnf LOG frame (`commitlog/v2_codec`, a pure module):
    a 38-byte prefix (sync word, length, CRC32C, kind 3, ordinal, segment
    id, `base_ts`, `entries_len`), then varint entries with a one-byte
    check, then a trailer listing the tables the entries name by index;
  - entries carry no token and no keyspace/table names: the lab KeyValue
    entry is 140 B against 233 B legacy;
  - the descriptor's flags name the partitioner (Murmur3 = 1), and replay
    refuses a segment that names another;
  - a writer gets its bytes AND a slot from one CAS on a packed
    `(slot, offset)` word (`commitlog/segment_v2.rs`), encodes, then
    publishes `(len, crc32c)` into the slot. The flusher waits only for
    its section's slots, combines them with `crc32c_combine` into the
    section CRC and never re-reads entry bytes (decision D7);
  - the trailer is the segment's table registry, frozen while the flusher
    reserves trailer and next prefix in one CAS, so a table registered later
    lands in a later section. Each immutable registry snapshot serializes
    its trailer once, on the first close that needs it; later closes reuse
    the bytes (6.8 ns a close at any table count). Registering a table is
    O(1) amortized: names go into an append-only log and a snapshot is that
    log plus a length (4096 tables in 0.93 ms);
  - the decoder's table dictionary (`v2_codec::TableDict`) is indexed by
    table index, so duplicate detection and entry resolution are constant
    time per table and per entry (indices past 4x the table count, which
    this writer never produces, go through a bounded hash map);
  - a writer that never publishes its slot is fail-stop: the flusher waits
    at most `FERROSA_COMMITLOG_V2_SLOT_WAIT_MS` (10 s), and a writer that
    panics after allocating poisons its slot from a drop guard. The section
    is never acknowledged, an ERROR names the empty slots,
    `ferrosa_commitlog_v2_section_seal_failures_total` counts it, and the
    log's fence refuses every later write and sync until restart;
  - the encoder derives non-idempotence from the cells (a list-rebind cell)
    and refuses it with a zero id; the decoder derives it again and treats a
    disagreeing flag as a corrupt section;
  - replay and CDC read one section at a time, in bounded memory: a frame
    longer than `FERROSA_COMMITLOG_V2_MAX_SECTION_BYTES` (64 MiB) is refused
    before it is read, and the writer closes a section before it would grow
    past that. An entry over the caller's payload limit is not decoded.
    Damaged runs are scanned and quarantined in 64 KiB windows;
  - replay (`commitlog/reader/v2.rs`) applies only CRC-verified sections.
    Any other non-zero run is copied byte for byte to
    `<segment>.quarantine.<offset>` with a `.report` listing the entries its
    check bytes walk (never applied), logged at ERROR and counted
    (`ferrosa_commitlog_quarantined_sections_total`, `_bytes_total`), and
    the segment is retained as one with rejected records; replay resyncs on
    the next sync word and continues. A torn final frame counts in
    `ferrosa_commitlog_v2_incomplete_tails_total` and also retains the
    segment;
  - tunables `FERROSA_COMMITLOG_V2_SLOT_BYTES` (32: one slot per 32 B of
    segment; running out rotates early, counted in
    `ferrosa_commitlog_v2_slot_exhausted_total`) and
    `FERROSA_COMMITLOG_V2_TRAILER_RESERVE_BYTES` (64 KiB kept free for the
    last trailer; a segment that cannot list another table rotates,
    `ferrosa_commitlog_v2_registry_full_total`). These and the two above are
    bridged from `[storage] commitlog_v2_slot_bytes`,
    `commitlog_v2_trailer_reserve_bytes`, `commitlog_v2_slot_wait_ms` and
    `commitlog_v2_max_section_bytes`; the max section must leave room for
    entries past the trailer reserve, or startup is refused;
  - structured mutation ids (decision D8): every id the engine mints comes
    from `ferrosa_common::mutation_id::next_mutation_id` (a UUIDv8 of a
    60-bit per-process prefix and a 62-bit counter). The segment registry
    lists each id prefix once per segment, under the same insert mutex and
    snapshot as the tables, and the trailer carries
    `index | prefix u64 | base u64` per prefix after the table list. An
    entry stores such an id as a prefix index and a zigzag counter delta
    (entry flag bit 6), 2 to 4 bytes instead of 16: the lab-mean entry is
    176 B at a prefix's first id and 178 B about 100k ids later (190 B
    before D8, 282 B legacy). Foreign ids (UUIDv4 from older builds or
    other writers) are stored whole. Past
    `FERROSA_COMMITLOG_V2_MAX_ID_PREFIXES` (`[storage]
    commitlog_v2_max_id_prefixes`, default 64, 1..=1024, malformed fails
    startup) or the trailer reserve, new prefixes are stored whole until the
    segment rotates, counted in
    `ferrosa_commitlog_v2_id_inline_fallback_total` and logged once per
    segment. A dictionary id whose record the section does not list, or
    whose delta leaves the counter field, is refused, never guessed. The
    descriptor carries the v2 revision in `config_flags` bits 8..15:
    revision 1 is this trailer; a revision-0 segment (written by a pre-D8
    build) is refused on replay and kept;
  - the v2 append path (t_30f20075): once a table and id prefix are
    registered, one registry snapshot load places the entry
    (`TableRegistry::placed`; the name index lives in the snapshot and hashes
    names with a multiply-rotate hash, a segment's few id prefixes are
    scanned). The entry is then sized, encoded and checksummed in one pass
    into a per-thread staging buffer (`v2_codec::stage_entry`, at most
    `STAGE_MAX` = 64 KiB; a larger entry is sized, then encoded in place as
    before) and copied into its reservation, so the checksum is done before
    the CAS. The entry checksum chains one hardware CRC32C pass over the body
    from the length varint's checksum, takes the length and check byte
    through a byte table, and needs one multiply. Bytes on disk are
    unchanged. `benches/commitlog_append.rs` measures the per-append cost
    (`append/*`), the id mint (`mint/*`), the checksum candidates
    (`entry_crc/*`) and each piece of the append alone (`pieces/*`).
    `benches/commitlog_append_mw.rs` runs 1-16 writers on one `CommitLog`
    per format, with no sync or with the periodic defaults, and prints ns per
    append, appends/s, the `write_entry` and `alloc` metrics per append and
    the contention counters (`contention_counters()`, also exported:
    `ferrosa_commitlog_append_cas_retries_total`,
    `ferrosa_commitlog_v2_inline_section_closes_total`,
    `ferrosa_commitlog_v2_slot_waits_total`). The append-path time metrics
    (`ferrosa_commitlog_append_{alloc,rotate,write_entry,mark_dirty,sync_notify}_seconds_{total,max}`)
    and `ferrosa_commitlog_sync_{wait_writers,file_lock_wait}_seconds_*`
    sum exact nanoseconds, so a 200 ns append adds 200 ns (they summed whole
    microseconds until t_52de2122, which counted only stalls). The fsync,
    sync write and parent-dir sync phases stay in microseconds. The
    engine's single-row write passes the table's dense `TableKey`
    (`CommitLog::table_key`, taken once per table and kept on its
    `TableState`); a segment binds it to the table's trailer index on first
    use and then places the table by array index instead of hashing and
    comparing its name. A key bound to a second table panics.
- **Flush** (`flush.rs`, `store.rs`) — `TableStore` composes active/flushing
  memtables + SSTable descriptors behind a single `ArcSwap<StoreView>`, and
  every view change is a compare-and-swap derived from the current view.
  Memtable rotations (flush, index DDL, ALTER, TRUNCATE) run one at a time
  through a lock-free queue that one caller runs for everyone; reads and
  writes are never blocked. A flush that fails or panics after its swap
  leaves its memtable in `flushing`, a list of sealed memtables (newest
  first) that reads consult row by row and posting by posting; the next
  rotation writes each one to its own SSTable, and a memtable leaves the list
  only in the view change that installs its SSTable, so it is flushed exactly
  once. Overlapping SSTables are merged by reads and compaction. Optional
  `write_verify` self-readback after every flush (off by default, and separate
  from the opt-in `publish_readback` pass described below). The durability barrier
  (`fsync_components`) fsyncs a generation's component files **concurrently** on
  a shared, bounded flush pool (`flush_executor`, a rayon `ThreadPool` whose
  width is `FERROSA_FLUSH_PARALLELISM`, default = host parallelism), then
  barriers all before the single directory fsync — the barrier ordering
  (component bytes durable before the rename entry) is preserved, and any
  component fsync failure fails loud without the directory fsync. The pool caps
  concurrency across *all* concurrent flushes, so flush parallelism is a
  capacity-aware knob rather than a per-flush thread count.

  **The table registry and index DDL take no lock (t_d938e6ae).** The engine's
  table map is `Arc<ArcSwap<HashMap<TableId, Arc<TableState>>>>`: readers
  `load()` it and clone a table's `Arc` out before any callback, blocking send
  or long scan; registration and DROP install a new map with a bounded
  compare-and-swap (`lockfree::update`, which fails loud after 1,000 lost
  races instead of spinning). It used to be a `parking_lot::RwLock`; on
  2026-10-03 an index-stream producer parked in `blocking_send` holding the read
  guard, a raft `register_table` queued for the write guard, writer preference
  parked every later reader, and node2 deadlocked. A table's index declarations
  are one immutable `IndexCatalog` bound to the memtable it was created with.
  Index DDL (`add_index*`, `remove_index`, `add_*_index`) and `ALTER`
  (`update_schema`) take `&self` and **rotate the memtable**: the frozen one is
  flushed with sidecars for the new catalog (its own postings, or postings built
  from its now-immutable rows for an index the DDL added), and the new one
  starts empty under the new catalog and schema. So a memtable's postings are
  exactly its flushed sidecars by construction
  (`index_postings_equal_flushed_sidecars_under_racing_ddl_and_flush`). Every
  store flush, rotations included, runs the engine's post-flush bookkeeping
  (`StorageEngine::finish_flush`: index tracker, pin cap, commit-log checkpoint).
  A table's NVMe pin is one `ArcSwap<PinState>`. DROP TABLE no longer waits for
  the table's readers; a reader racing it finishes or fails loud, and
  `TableStore::retire` stops any later flush of the dropped store from writing
  into the deleted directory.

  **No per-table lock either.** Writers enter a memtable through its
  `WriteGate` (one atomic word: sealed bit + writers inside); a flush publishes
  the next memtable, seals the old gate and waits only for writes already
  inside, and a writer that meets a sealed gate writes to the new memtable
  instead of waiting. Every `StoreView` change (flush install, compaction
  swap, sidecar install) is a compare-and-swap (`TableStore::update_view`), so
  a compaction swap never waits on a flush and none overwrites another; the
  sidecar install used to be a blind store that could drop a just-flushed
  SSTable from the view. Rotations go through `TableStore::rotate`: requests
  queue on a channel, whichever caller wins a compare-and-swap flag runs the
  queue in order, and requests queued together are one rotation. The
  quarantine sets, vector-index scopes and FTI build claims are `ArcSwap`
  values changed by compare-and-swap (`lockfree::SharedSet`); an FTI build is
  single-flight per sidecar, and a query that finds one in flight scans that
  SSTable instead of waiting.

  **Since 2026-12-12 the read-back steps in the next two paragraphs (the
  throwaway-reader walk and the digest re-read) run only with
  `[storage] publish_readback = true`.** By default publication is the length
  checks, the `.tmp` fsyncs, promotion and the directory fsync; stored-byte
  faults are found by the verified upload or the scrub. See "Publication
  without a read-back, verified upload, scrub" below.

  **Publication safety — verify before promote (`publication-safety.md` M2):**
  `FileFlushTarget::flush_files` (used by both flush and compaction promotion)
  renames staged output to `.tmp`, checks every component's length, fsyncs the
  `.tmp` components, then opens a THROWAWAY reader over the `.tmp` paths and
  walks every partition — only after that succeeds does it promote to live
  names and fsync the directory. A refusal at any of those steps moves the
  whole `.tmp` set into `quarantine/` (WARN, `sstable_publication_refused_total{reason}`)
  instead of returning with output under a name generation discovery would
  load. Before this ordering, a readback failure was detected only AFTER
  promoting to a live name, so a corrupt SSTable could enter the live view
  next to the WAL replay of the same rows (FMEA ST-31). Startup sweeps stale
  `.tmp` sets and abandoned `.sstable-staging`/`.merge-spill` staging into
  `quarantine/`/removed, before generation discovery runs
  (`StorageEngine::load_existing_sstables_and_sidecars_with_repair_mode` calls
  `flush::sweep_stale_flush_staging`; `FileFlushTarget::new`/`new_starting_at`
  call it too, as a safety net for callers outside table startup). Because it
  runs while writers are live, it removes only staging entries another process
  left (`{pid}-…` names not this process's) and never a dir this process is
  still staging into (FMEA ST-89). Staged components and index sidecars are
  likewise named with their owner (`{gen}-Data.db.{pid}.tmp`,
  `.fti-{gen}-{index}.{pid}.tmp`), and the sweep leaves this process's own
  alone: a compaction output dir is shared by every compaction of its table,
  so one task's constructor used to quarantine another's publish in flight
  (FMEA ST-106).

  **Digest verification on published bytes, unconditional (`publication-safety.md`
  M2 step 4 / M3, T-012, FMEA ST-32):** between the `.tmp` fsync and the
  structural readback walk above, `flush_files` recomputes `Digest.crc32` by
  reading the `.tmp` Data.db back from disk (a reused 1 MiB buffer, never a
  whole-file `Vec`; `POSIX_FADV_DONTNEED` on Linux afterward so the check does
  not refill the page cache the write pump bypasses) and compares it with the
  producer's value. A mismatch quarantines under
  `PublicationRefusedReason::DigestMismatch` and refuses publication, same as
  every other verify-before-promote failure. This closes the gap the readback
  walk alone left open: that walk proves the file *decodes*, not that it holds
  the bytes the producer actually wrote, so a length-preserving corruption (bit
  flip, swapped block, stale bytes from a segment recycled before its write
  completed) could pass it. Because compaction promotes through this same
  `flush_files`, the digest check is unconditional for compaction too —
  `FERROSA_COMPACTION_VERIFY_OUTPUT` continues to control only compaction's
  separate row/partition count walk, never this check. Checksum loading
  (`Digest.crc32`/`CRC.db`) is centralised in
  `ferrosa_sstable::reader::{load_checksums_if_present, load_checksums_for_generation}`
  and every production file-backed open path calls it: this crate's flush-open
  helpers (already did, since T-011), the compaction executor's input open, the
  local index-build backend, and `ferrosa-ctl`'s `sstable` reader (both
  previously opened readers with checksums never loaded at all). An SSTable
  predating T-011 still opens everywhere, treated as "not checked" and logged
  once per generation, never as an error.

  **Streaming writer callers (T-039):** file flush and compaction open staged
  `Data.db` directly. Compaction passes its task cancellation token into the
  writer so backpressure wakes on cancellation; a borrowed staging guard joins
  writer teardown before deleting abandoned output. Startup removes legacy
  `Data.raw` scratch along with abandoned staging directories, preserving live
  generation files.

  **Automatic-flush admission (t_889b0d9a):** maintenance cadence alone never
  creates a tiny SSTable. The age trigger requires at least 16 MiB (or the
  configured flush threshold when smaller), while the size/backpressure
  triggers are unchanged. A table may also flush to release retained WAL, but
  only after eight segment-equivalents of actual closed-log bytes are pinned
  and only when that table owns the oldest closed segment. Smaller dirty
  memtables remain WAL-backed and stream through normal replay after restart.
  The fixed 64-batch regression produced 63 SSTables before this policy and one
  afterward; no SSTable or commit-log encoding changed.

  The dominant flush cost is **SSTable encoding** (BTI trie build + serialize +
  compress) — ~97% of flush wall time, historically single-threaded per SSTable
  and the real write-throughput floor (fsync was only ~0.3%). For tables with
  **no secondary indexes**, `flush_sharded` splits the token-sorted memtable
  snapshot into contiguous token-range shards and encodes each into its own
  SSTable **in parallel** on the `flush_executor` pool, then publishes all shard
  SSTables together (they are non-overlapping by construction, so they read and
  compact like any other SSTable set). Measured ~3× sustained write throughput
  vs. single-threaded encode; the sharded flush is gated to no-index tables for
  now (per-shard index splitting is a later increment). Indexed tables keep the
  single-SSTable path. Shard count = `desired_flush_shards` (≥512 partitions per
  shard, capped at pool width).
- **Compaction** (`compaction/`) — `CompactionExecutor` on dedicated
  `std::thread` workers behind a global `CompactionGate`. STCS (default) and UCS
  (CEP-26 density-based) strategies. A compaction validator (oracle + differential
  checks) gates correctness.
  **Parallelism auto-tune (t_a0f922a3):** worker count and the concurrent-merge
  cap now derive from the node's CPU count and configured memory (cgroup v2/v1
  limit, else system RAM) — at most `cpus`, and at most `memory/2 ÷ 256 MB`
  concurrent merges (keeping peak compaction memory under half the limit),
  clamped to 8. Compaction keeps one reusable row per input plus one output row,
  worker-owned chunk buffers and the bounded writer pumps. Its payload working
  set depends on maximum row width and fan-in, rather than partition length. `FERROSA_MAX_CONCURRENT_COMPACTIONS` /
  `FERROSA_COMPACTION_WORKERS` still override; the resolved values are logged at
  startup.
  **Evicted inputs in planning (FMEA ST-100):** every maintenance pass plans
  over every SSTable. A generation whose local components are gone but whose
  `Data.db` has a remote length is evicted, not broken: it stays plannable at
  its cached verified-reader size and execution rehydrates it. Planning reports
  each generation's state on change only — evicted, local again, or
  unplannable (no remote length, skipped) — through a state shared by every
  clone of its descriptor, not once per pass.
  **Direct-read + read-ahead input (on by default):** compaction
  opens each input `Data.db` as a private cache-bypassing scan
  (`FileReadAt::open_scan`: O_DIRECT / `F_NOCACHE`) with a background read-ahead of
  `FERROSA_COMPACTION_READAHEAD_BYTES` (default 1 MiB, cap 256 MiB; two windows
  resident per input), so a compaction pass neither evicts query-hot pages nor
  issues one small `pread` per compression chunk (CASSANDRA-15452). Scan readers
  are **not** parked in the shared reader pool (the live read path does point
  reads a one-pass window cannot serve), so this mode's residency is bounded by
  `inputs × 2 windows` per task instead of the pool. Turn it off with
  `FERROSA_COMPACTION_DIRECT_READ=0`, or every direct-I/O path at once with
  `FERROSA_DIRECT_IO=0` (the specific switch wins); both are read at run time, so
  no rebuild is needed. A value that is not a boolean is ignored with a WARN and
  the default (on) applies. Watch
  `ferrosa_sstable_direct_read_fallbacks_total`: non-zero means the file system
  rejected O_DIRECT and the bypass is inactive.
  **Tombstone purge (`gc_grace_seconds`):** compaction drops a deletion marker
  (partition deletion, row deletion, cell tombstone) only when BOTH hold: its
  `local_deletion_time` is older than `now - gc_grace_seconds`, and its timestamp is
  below the minimum timestamp of any data outside the compaction that could overlap
  (SSTables not in the task whose token range overlaps the inputs, plus the active
  and flushing memtables, via `Memtable::min_timestamp`). Otherwise dropping it would
  resurrect older data. `CompactionTask::purge` carries the policy, computed by
  `StorageEngine::purge_policy_for` at submission; a schema with no `gc_grace_seconds`
  means no purge. Kill switch: `FERROSA_COMPACTION_PURGE_TOMBSTONES=0`. **Expired TTL
  data is purged the same way:** an expiring cell or an expiring row liveness (an
  `INSERT ... USING TTL` row marker) whose expiry is past `gc_before` and whose
  timestamp is below the guard is dropped (ST-105). It is dropped rather than rewritten
  as a tombstone, because the reconcile order is expiry-blind and a tombstone would win
  an equal-timestamp tie the expired cell loses. `compaction::purge::PurgedRow`
  is a borrowed, copy-free per-row view of a read result without that data, which
  the cluster read digest hashes one row at a time, and `repair_guard` plus
  `Mutation::serialize_purged_rows` give read repair a per-target, copy-free write
  without what the target can drop itself; `PurgeStats::newest_dropped` reports
  the newest timestamp a purge removed, which a replica's stripped read response
  carries to the coordinator (CL-82), so
  replicas that compacted at different times agree
  (`StorageEngine::read_purge_horizon`). A pathless
  collection tombstone is kept while element cells it shadows remain. **The
  reserved table-tombstone key is EXEMPT from purge** (see
 [Table tombstones](#table-tombstones-whole-table-truncate)): its marker is
 retained until the table itself is dropped, so a stale replica's pre-truncate
 copy can never be resurrected. If every
 partition purges away, one is written unpurged (an empty output cannot be swapped
 in) and counted. The candidate's rows spool to staging disk; only its header and
 static row are retained. No full-partition defensive clone is made. Metrics: `ferrosa_storage_compaction_purged_markers_total`,
 `..._purge_held_back_total`, `..._purge_policy_errors_total`.
  **Flush fix:** a partition holding only a partition-level delete (no rows, no static
  row) is now flushed; it used to be dropped as empty, losing the delete.
  Existing backlogs drain without waiting for another flush: every maintenance
  poll consumes at most eight results and admits at most eight table tasks, then
  schedules another round when work completes. Descriptor-cached, constant-size
  metadata selects no more than `min(max_threshold, 64)` of the smallest inputs
  without opening/decompressing the whole backlog. Per-worker task capacity is one and
  result capacity is two; saturation releases claims and leaves input files
  live for the next bounded retry.
  **Legacy-format rewrite (t_a0f922a3):** `SSTableMetadata::legacy_format` flags
  SSTables whose key bounds are not byte-comparable-decodable (older
  Cassandra-shaped files that can store a wide partition's rows out of clustering
  order). `strategy::legacy_rewrite_tasks` schedules these for a rewrite
  **regardless of size tier** (size bucketing would otherwise leave a lone legacy
  file unselected indefinitely), chunked by the same `max_threshold` /
  `max_compaction_bytes` bounds as STCS, one task per chunk; `maybe_compact`
  excludes files a strategy task already covers to avoid overlapping repairs.
  **Compaction output is always monotonic:** `compaction::stream` merges rows
  by clustering key, checks modern input ordering and uses the bounded external
  sorter for legacy inputs (4 MiB resident sort budget plus one row, bounded
  disk merge fan-in). A stable input ordinal preserves tie order across runs.
  `begin_partition` / `write_partition_row` / `end_partition` write staged BTI
  output incrementally. Streamed clustered partitions index every row, including
  small partitions, so emission needs no row-count lookahead.
  **Promote directory fsync before input eviction (T-001, FMEA ST-30):**
  `promote_compaction_output` renames the staged output into
  `sstables/<table>/<gen>` and then fsyncs `sstables/<table>/` itself, reusing
  the same barrier `flush.rs` uses for its own promoting renames
  (`FileFlushTarget::fsync_dir`, now `pub(crate)`). `poll_compactions` only
  calls `evict_local_input_sstable_files` when promotion returns `Ok`, so a
  directory-fsync failure structurally prevents input eviction — without this,
  a crash between the rename and the unlinks could persist the unlinks while
  losing the rename, destroying both the inputs and the output. On failure the
  rename is undone when the filesystem allows it; if even that fails, the
  output is left as a visible orphan (a disk leak, not data loss — swept by a
  future startup reconciliation, T-023) and the caller still sees `Err`.
  `evict_local_input_sstable_files` no longer silently discards unlink errors:
  unexpected failures are WARN-logged (a missing file is not an error). Full
  atomic, fsynced retirement of the whole input generation is T-024.
  **Cancellable compaction (T-021, `compaction-cancel-safety.md` C1):**
  `try_submit` creates one `ferrosa_common::CancelToken` per task, checked
  (unconditionally — in every build, not only tests) at every input open, the
  top of each merge-loop partition, before `finish_to_directory`, before
  `flush_files`, once per readback-verify partition, and once more in
  `poll_compactions` immediately before promoting — the last point at which
  cancelling is free (nothing has been promoted, opened, or observed yet); a
  cancelled checkpoint removes whatever this task staged so far (loud errors,
  never `let _`) and releases the input claim through the existing paths.
  **After promotion, cancellation is recorded but not honoured** — T-022 owns
  that commit point. `CompactionExecutor::shutdown` cancels every live token
  *before* joining workers (reaching both actively-merging tasks and
  completed-but-not-yet-promoted results still sitting in the result queue),
  so shutdown waits out one checkpoint interval rather than a whole merge.
  The executor's task and result queues, and the worker loop's own wait, are
  `crossbeam_channel::bounded` with a blocking `select!` against a shutdown
  channel — no `recv_timeout` poll interval, so an idle worker exits shutdown
  immediately. Metric: `compaction_cancel_latency_seconds` (cancel-call to
  observed-`Err`). The T-020 cancel-point harness
  (`compaction/cancel_harness.rs`) now also registers each task's live token
  by table-id scope, so a test's cancel-point hook can call
  `cancel_harness::cancel_now` to actually cancel — not merely record having
  reached — a `CancelPoint`.
  **Durable replacement record + startup reconciliation (T-022/T-023, FMEA ST-34):**
  `compaction::intent::CompactionIntentRecord` is a JSON file at
  `sstables/<table>/.compaction-<id>.intent` — `{task_id, output_gen,
  output_digest, inputs, phase}`, `phase` one of `Promoting → Swapped →
  Retired`. `poll_compactions` writes it (fsynced file + fsynced table dir)
  **before** promoting the staged output; that write is the commit point. A
  failure after commit but before retirement (reader-open, sidecar-merge, or
  swap) rolls back under the record — removes the promoted output directory,
  fsyncs, deletes the record — via `StorageEngine::rollback_compaction_intent`,
  leaving the inputs untouched (`compaction_intent_rollback_total`). This
  closes the gap ST-27's tombstone purge opened: retiring inputs one at a time
  with no cross-input atomicity meant a crash between two retirements could
  delete the input holding a purged tombstone while the input holding the row
  it shadowed survived, resurrecting that row. Startup reconciliation
  (`StorageEngine::reconcile_compaction_intents`, run per table before
  generation discovery, alongside the existing `.promote-*` staging sweep)
  rolls an incomplete record back if its output was never promoted,
  quarantines the output on a `Digest.crc32` mismatch (T-011 format) while
  keeping the inputs live, and otherwise rolls forward: retires every listed
  input still on disk — idempotent, since a missing component is a no-op — so
  a crash mid-retirement always finishes. This does not replace
  `upload::PendingUploadsLog`: that log still separately drives S3
  upload/manifest/delete recovery on the same path as before; the replacement
  record is the source of truth only for the local promote/swap/retire
  sequence. Metrics: `compaction_intent_rollback_total`,
  `compaction_reconcile_rolled_back_total`,
  `compaction_reconcile_rolled_forward_total`,
  `compaction_reconcile_digest_mismatch_total`,
  `compaction_reconcile_unreadable_record_total`.
- **S3 write-behind** (`upload/`) — `UploadManager` tokio task + bounded mpsc;
  SHA-256 integrity metadata; pending-upload log + replay for crash safety;
  separate flush vs. compaction upload managers. Pending-upload replay recognizes
  both legacy flat SSTable components and restored generation directories.
  Periodic sync publishes a generation only when all four required components
  (`Data.db`, `Partitions.db`, `Rows.db`, and `Filter.db`) are present; component
  presence is the invariant, so a valid zero-byte `Rows.db` is uploaded. `Rows.db`
  is a MANDATORY BTI component (row index, listed in TOC.txt), so an absent one is
  corruption, not an optional gap — the generation is withheld and never uploaded,
  never worked around (ST-91).
  **Wired into the flush path.**
  **Pending-upload ledger** (`upload/pending_log.rs`, FMEA ST-99): one JSON
  file per unconfirmed upload under `{data_dir}/pending-uploads/`, published by
  temp file + fsync + rename + directory fsync and removed by unlink. No
  mutation reads or rewrites another entry, so concurrent compaction
  finalizers and replay tasks need no lock. It replaces the single
  `pending-uploads.log`, whose in-place rewrite on every removal lost
  concurrent adds, stripped every other entry's compaction context, and left
  NUL holes that became table names (t_c14245f9). Engine constructors migrate a
  legacy log once, before the engine exists: NUL-prefixed records are salvaged
  under the name after the hole, unparseable lines are quarantined to
  `pending-uploads/quarantine/`, and the old log is kept as
  `pending-uploads.log.migrated-<unix secs>`. A corrupt entry file is
  quarantined at ERROR on read, never replayed. At replay, an entry whose files
  are not on local disk is retired if the S3 manifest lists its generation
  (upload completed, removal lost) and otherwise quarantined at ERROR (nothing
  left to upload); it no longer warns "cannot replay" on every startup.
  Metrics: `pending_upload_ledger_corrupt_entries_total`,
  `pending_upload_unreplayable_total`. A binary older than this change reads
  only the legacy log, so after a downgrade it sees no pending uploads.
- **Object-store backend** (`upload/config.rs`) — `ObjectStoreConfig` selects
  the durable backend. Default is S3-compatible (`AmazonS3Builder`, ETag CAS).
  Set `FERROSA_LOCAL_STORE_PATH` (or `[s3].local_path` in `ferrosa.toml`) to use
  a durable **local `file://` backend** (`object_store::LocalFileSystem`) for
  single-node durability without S3 — the previous "no object store" mode lost
  flushed SSTables silently. The local backend does **not** support conditional
  PUT (CAS); the startup probe (`probe_conditional_put_support`) detects this and
  manifest saves fall back to unconditional PUT. Last-writer-wins is correct
  because a single node is the only manifest writer.
  **Strict S3 (`FERROSA_S3_REQUIRED=true`):** without it, a missing
  `FERROSA_S3_ENDPOINT`/`FERROSA_S3_BUCKET` runs with local-only storage (now
  logged at WARN; it used to be silent), and a startup bucket check
  (`validate_object_store_access`: list + put + delete) that fails is a WARN plus a
  warning. With it, a missing or invalid S3 configuration, a local `file://`
  backend, or a failed bucket check stops startup with an error naming the switch.
  A value that is not a boolean is an error, not "off".
  **Unsigned requests (`FERROSA_S3_SKIP_SIGNATURE=true`, default off):** for a
  host with no credentials whose access is granted by the bucket policy alone
  (for example to a VPC endpoint and the host's private address). Building the
  store logs a WARN naming the bucket every time it is on; any value other than
  `true`/`false`, or `true` together with `FERROSA_S3_ACCESS_KEY_ID` or
  `FERROSA_S3_SECRET_ACCESS_KEY`, stops startup naming the variable.
  **Request throttling (`upload/throttle.rs`):** every path shares one object
  store, wrapped in `ThrottledStore`. `FERROSA_S3_MAX_REQUESTS_PER_SECOND` paces
  requests evenly (no burst) and `FERROSA_S3_MAX_CONCURRENT_REQUESTS` caps them
  in flight (the store's own permits; a GET body keeps its permit until it ends);
  unset means the WAN default of 64 and no rate cap, and a
  non-positive or non-integer value stops startup naming the variable. A request
  answered `429 Too Many Requests` is retried with exponential backoff (10
  attempts, 250 ms doubling to 30 s) — `object_store` retries only 5xx — and the
  log reports the start and end of a throttling episode, not every 429; the
  warning names the rate cap as the remedy and says latency is not a reason to
  lower the limits. Since the 2026-10-10 outage: a GET body that sends nothing
  for `FERROSA_S3_BODY_IDLE_TIMEOUT_SECS` (default 30) fails as retryable and
  releases its permit instead of holding it for the 900 s request timeout (every
  body consumer: whole downloads, ranged parts, `get_range`, `.bytes()`); a wait
  of more than 5 s for the pacer and a permit is logged as an edge (first slow
  wait naming both limits, then the recovery with a count); and building the
  store warns (`validate_limits`) when `rps x 0.3 s` is below the in-flight
  limit, when the in-flight limit is below the startup fetch concurrency (16),
  or when it is below 8 against a remote endpoint.
  **Downloads and pooling (`upload/download.rs`):** a component above
  `FERROSA_S3_DOWNLOAD_PART_BYTES` (16 MiB) is fetched as ranged GETs
  (`FERROSA_S3_DOWNLOAD_PART_CONCURRENCY`, default 4, through the same shared
  store) written with positional writes into a preallocated `.part` file, which is
  length-checked, fsynced and renamed; a failed part is retried alone (5
  attempts) and a 429 shrinks that object's concurrency. A smaller component is
  one GET through a 1 MiB buffered writer. Startup restore runs
  `FERROSA_RESTORE_CONCURRENCY` generations at a time, clearing each marker only
  once its generation is on disk. There is one client per process
  (`ObjectStoreConfig::client_options` holds the pool, sized from the in-flight target
  `FERROSA_S3_MAX_CONCURRENT_REQUESTS`, default 64 for a WAN, never from cores;
  `FERROSA_S3_POOL_MAX_IDLE_PER_HOST`, `FERROSA_S3_POOL_IDLE_TIMEOUT_SECS` and
  `FERROSA_S3_CONNECT_TIMEOUT_SECS` tune it; effective values are logged at
  construction),
  and `object_store_and_config` errors rather than building a second client.
  **Stats (`upload/stats.rs`, `FERROSA_S3_STATS=1`):** a `StatsStore` layer under
  the throttle records per-operation counts, bytes, latency histograms, errors,
  429s and retries, and per (table, component) bytes, object-size histogram,
  ranged vs whole GETs, download throughput and read amplification. Exposed as
  `ferrosa_s3_*` Prometheus series and the virtual tables
  `system_observability.object_store_stats` and `object_store_ops`. Off by
  default; the keyed table is capped at 4096 keys with an overflow bucket.
- **Local cache** (`cache.rs`) — LRU eviction with manifest-pinned entries that
  are never evicted. With the local `file://` backend the cache is constructed
  durable (`new_with_durability`): the local disk *is* the store of record, so
  `evict_if_needed` is a no-op — evicting a flushed SSTable would drop its only
  durable copy.
- **Uploaded-SSTable cache eviction** (`enforce_uploaded_sstable_cache_limit`) —
  under disk pressure or over `local_cache_max_bytes`, deletes the local copy of
  manifest-listed SSTables of tables that are not hot, never-read tables first,
  then least recently read (`eviction_plan::order_for_eviction`, a pure
  function). A table is hot for `FERROSA_CACHE_HOT_WINDOW_SECS` (default 900,
  `0` disables) after a foreground read; the per-table stamp is set by the
  engine's point, range, index and full-text read entry points and never by
  anti-entropy repair, compaction or self-heal. When only hot tables keep the
  cache over its limit, one WARN names `hot_bytes` and the hot tables (and one
  INFO when it clears). Startup restore of evicted SSTables logs its plan and
  progress. Before deleting, it writes and fsyncs a
  `<gen>.evicted` marker; the engine constructors restore every marked generation
  from S3 before any table registers (`restore_evicted_sstables`), because
  generation discovery reads local files only. Only marked generations are
  restored: a manifest entry without a marker may be a compacted-away input, and
  restoring it would resurrect purged rows. Retiring a generation removes its
  marker: `delete_sstable_files` (truncate/eviction) and compaction's input
  retirement (`compaction::retire::retire`, which clears it last and fails the
  retirement if it cannot, FMEA ST-61). Retirement and S3 rehydration of one
  generation exclude each other (`generation_guard`), and a retired generation
  is not rehydrated again. A live reader that reopens a
  marked generation between eviction and restart rehydrates it from S3 first
  (`flush::rehydrate_if_evicted`, called by `open_file_sstable` and
  `open_sstable_from_dir`) and then clears the marker; an unmarked missing
  restoring it would resurrect purged rows. Retiring a generation
  (`delete_sstable_files`) removes its marker. **Startup no longer bulk
  downloads** (t_6a2847c8): `register_evicted_sstables_remote_in` fetches each
  marked generation's index components (16 at a time) and the table loader
  registers it remote-backed (`remote_backed_generations`; the Data.db walk and
  smoke test are skipped, since reads verify checksums). A marked generation
  missing from the manifest or the store fails startup. Registration logs a
  progress line every 10 s (done/total generations, index bytes, rate, elapsed,
  failures, in flight) and fails with a stall error naming the requests in
  flight, the elapsed time and the last progress when no generation finishes
  for `FERROSA_STARTUP_REGISTRATION_STALL_SECS` (default 300) while fetches are
  in flight, instead of hanging (outage 2026-10-10). The pre-ST-51 behaviour
  is `FERROSA_RESTORE_EVICTED_MODE=full` or `restore_evicted_sstables()`. After
  each sync, `restore_hot_evicted_sstables` fully restores hot tables'
  generations (8 per pass, only while free disk stays above the eviction target
  and the uploaded cache under its limit; `FERROSA_RESTORE_HOT_TABLES_ON_START=0`
  disables).
  A remote-backed generation's index artifacts (`.sidecar`, full-text, vector
  files) are fetched whole with its index components (ST-59), and its eviction
  marker lists the artifacts it held, so a lost one fails the open instead of
  leaving an index with missing postings. A live QUERY that reopens a
  marked generation between eviction and restart does not download it
  (ST-51, `evicted_read.rs`): `open_file_sstable` fetches only the small index
  components (`Partitions.db`, `Rows.db`, `Filter.db`, `Statistics.db`,
  `CompressionInfo.db`, `TOC.txt`, digests) and serves `Data.db` through ranged
  GETs. Pages follow compression-chunk boundaries (else
  `FERROSA_S3_READ_PAGE_BYTES`, default 1 MiB), sit in a bounded LRU
  (`FERROSA_S3_PAGE_CACHE_BYTES`, default 256 MiB), concurrent readers of a page
  share one fetch, and adjacent misses become one ranged GET. All requests use
  the engine's one shared object-store client. The marker stays, the per-chunk
  CRC / `CRC.db` checks run on the ranged bytes, and a short or failed ranged
  read is an error (ST-41). Whole-generation rehydrate
  (the `FileReadAt` read-through hook, `rehydrate_file`) remains for
  compaction inputs; an unmarked missing
  generation still fails to open so the read path's view-retry fires. System
  keyspaces are never evicted. See FMEA ST-38.
  **The marker records why** (`eviction_marker.rs`, FMEA ST-63): one JSON
  object `{version, trigger, source, written_at_unix_ms, generation_bytes,
  total_bytes, max_bytes, min_bytes, projected_available, target_free}`.
  `trigger` is `cache_cap`, `free_space`, `cache_cap_and_free_space`, or
  `recovered` (written by a tool, not an eviction decision); `source` names the
  writer (`ferrosa-storage evictor`, or `ferrosa-ctl sstable mark-evicted`). It
  is written to a temp file, fsynced, renamed and the directory fsynced before
  any component is deleted. Restore keys on the file's presence, never its
  content: an EMPTY file is a legacy marker (evicted, reason unknown), and a
  truncated or garbage file is also honoured as reason-unknown and reported
  (`MarkerState::{Recorded, Legacy, Unreadable}`; restore logs one census line
  and a WARN when any marker is unreadable). Unknown fields are ignored.
  The evictor sizes candidates from the files on disk (never
  `ManifestEntry::size`), counts each `(table, generation)` once, and logs one
  WARN (edge only) when the manifest claims >= 1.5x and >= 16 MiB more bytes
  than the same generations occupy on disk, or lists one twice (FMEA ST-64).
  **Eviction audit** (`eviction_audit.rs`, FMEA ST-65): every pass that finds
  pressure appends one JSON line to `<data_dir>/eviction-audit/audit.current.jsonl`
  (trigger, `max_bytes`/`min_bytes`/`target_free`/`projected_available`, the
  manifest's byte claim and the real on-disk total of the same set,
  duplicate entries, generations and bytes evicted, pid, build). The files are
  bounded by construction: `FERROSA_EVICTION_AUDIT_MAX_BYTES` (default 4 MiB,
  clamped 16 KiB..32 MiB; under 0.8% of the default 512 MiB free-space reserve)
  is split into 4 ring segments after a 4 KiB reserve, a record never lands in a
  segment it does not fit, and the oldest rotated segment is deleted before the
  current one is renamed, so no more than 4 files ever exist. Identical
  consecutive passes coalesce into one record with a count. Writing it never
  fails or delays an eviction: errors are reported on the edges (WARN when
  writes start failing, INFO when they recover) and counted. The latest pass is
  exposed as `ferrosa_storage_eviction_audit_*` metrics. Retention is the ring:
  the newest segments that fit the cap. `FERROSA_EVICTION_AUDIT_OFFLOAD=true`
  (off by default) uploads rotated segments to
  `<prefix>/eviction-audit/<instance>/<segment>` through the engine's shared
  throttled store, after the eviction, one segment per sync, one attempt with a
  timeout, and removes the local copy only after the put succeeds. A failed
  upload leaves the segment; the disk bound still wins, so the ring drops the
  oldest un-uploaded segment by age if uploads keep failing.
  The marker lives in the TABLE directory; a compaction output sits in
  `<table>/<gen>/` and is reopened with that directory, so
  `rehydrate_if_evicted` looks one level up for it (without that, an evicted
  compaction output failed to reopen and was quarantined as corrupt).
  The reverse also happens: a FLUSHED generation stays registered with its
  table directory, but a restore from S3 (`download_sstables_into`, used by
  the background hot-table restore) brings it back as `<table>/<gen>/`.
  `flush::generation_files_dir` resolves where a generation's files actually
  are; the read open (`open_file_sstable`), compaction input open, and
  compaction planning's size check all go through it (ST-103).
- **Cache invariants** (`engine/cache_invariants.rs`) — an engine over an
  in-memory object store, cache far smaller than its data, several tables (plain,
  secondary-indexed, full-text), checked after every flush+sync cycle against a
  model of what was written: I1 cache bound (cap + hot-table bytes), I2 every
  row readable through every read path, I3 evict/rehydrate/evict round trips,
  I4 restart, I5 lost objects fail loud (FMEA ST-40, ST-41). Seeded, so a
  failure replays. Runs in PR CI; the longer sweep is `mod slow`
  (`--features slow-tests`, nightly).
- **Cache tunables** — `FERROSA_CACHE_MAX_BYTES`, `FERROSA_CACHE_HOT_WINDOW_SECS`
  and `FERROSA_S3_REQUEST_TIMEOUT_SECS`, also settable from the `ferrosa` TOML as
  `[storage] cache_max_bytes`, `[storage] cache_hot_window_secs` and
  `[s3] request_timeout_secs`. TOML wins over the env var, which wins over the
  default (the precedence every bridged key follows); a TOML value that is not a
  whole number aborts startup. Size the cache well below the data so eviction
  stays exercised: dev and test clusters use 1 GiB.
- **Flush, compaction, inline-read and index tunables** — the flush
  (`flush_threshold_bytes`, `flush_max_age_secs`, `flush_parallelism`) and
  compaction (`compaction_*`) knobs, the inline read budget
  (`inline_read_*`), the index ceilings (`index_buffer_max_bytes`,
  `index_mmap_max_bytes`), the index budget (`index_buffer_budget_bytes`) and
  the mapped-index page-lock switch (`index_mmap_lock_resident`), the
  memtable point-index switch (`memtable_point_index`) and the
  small-partition threshold (`memtable_small_partition_rows`) are settable under `[storage]` in the `ferrosa` TOML
  (full list with env names and defaults in `PROFILE.md`). A set-but-malformed
  value is an error naming the variable: `CompactionConfig::try_from_env`,
  `runtime_tuning::validate_env` (re-exported as `validate_tunable_env`) and the
  flush reads return it, and startup refuses to run. The compaction read-ahead
  window and the compression selectors keep their logged default.
- **NVMe pinning** (`pin_config.rs`) — `PinMode::NvMe` keeps a table local and
  skips S3 upload; pin/unpin transitions reconcile the S3 lifecycle.
  `storage.pin_max_bytes` takes the same size literals as `rrd.block_bytes`
  (`size_units::parse_size`: bare bytes, `KiB`/`MiB`/`GiB`/`TiB`; decimal `MB` is
  rejected, not guessed).
- **RRD segmented tables** (`rrd/`) — a table that sets `rrd.segment_window`
  stores one immutable segment per time window instead of letting UCS merge
  everything. UCS is the wrong mechanism for a tiny, continuously written table:
  its 100 MiB `min_sstable_size` floor puts a 2.64 MiB telemetry table in one
  density bucket, so every flush rewrites the union of the table (96x–576x write
  amplification, growing with the square of the flush count), and row TTL makes
  it worse because expiry is a tombstone a later compaction must rewrite.
  Segments never overlap in time, so row order across them is already the read
  order: `strategy_for_table` returns `NoCompactionStrategy` and `maybe_compact`
  refuses the table before its bounded-backlog branch (which builds a task
  without consulting a strategy). Configuration, parsed once in
  `rrd::config::RrdConfig` and validated at table creation:
  `rrd.segment_window` (required, no shared default), `rrd.retain` (required),
  and `rrd.block_bytes` (optional, `DEFAULT_BLOCK_BYTES` = 1 MiB).
  `block_bytes` is a ceiling, not a fixed unit: `effective_block_bytes` clamps it
  to the bytes the table holds inside its retention, so a tier whose whole
  retention is under one block is one object per segment rather than a padded
  block. Recommended per-tier starting points live in the `rrd::config` module
  docs. Window arithmetic is in microseconds (the cell-timestamp unit) and a
  timestamp exactly on an edge belongs to the window that starts there.
- **The segment writer** (`store::flush_segmented`) — a flush of a segmented
  table buckets the sealed snapshot by window and writes one generation per
  non-empty window, before the token-range shard decision (a shard split would
  cut a window across files). Rows are bucketed by the first clustering
  component via `time_series_row_timestamp`; a partition's statics and partition
  deletion ride in its earliest-window generation, which reads merge. Registration
  refuses two shapes rather than producing files that can never be expired: a
  clustering key that is not an 8-byte timestamp, and a table with a secondary,
  vector or full-text index, whose memtable postings are not windowed. Retention
  (unlink) and the generation → window index are not implemented yet.
- **Secondary-index pipeline** (`index/`, `memtable/eager_index.rs`) —
  per-index state tracker, channel-based build scheduler, local/remote/off
  backends, FTI + vector (HNSW/IVFFlat) sidecars, artifact manifest. The local
  backend classifies each generation (`GenerationState::from_files`) and reads
  an evicted one by ranged reads exactly as a query does
  (`flush::prepare_evicted_for_query` + `FileReadAt::open_evicted`); a
  generation whose object is gone fails with the typed
  `BuildError::EvictedUnavailable`, recorded by the tracker as
  `BuildFailureKind::EvictedUnavailable` with its own ERROR line (outage
  2026-10-10: backfills over evicted generations failed forever with
  `open data: No such file or directory`). `StorageEngine::open` installs the
  same read-through as `new` (the ranged evicted-read store and the whole-file
  rehydration hook), so a generation evicted while an `open`-started node runs
  stays readable by queries and backfills.
  `LocalBackend` resolves SSTable components under the engine layout
  `<data_dir>/sstables/<keyspace>.<table>` and writes local sidecars beside the
  table's SSTables; legacy flat test layouts are still accepted. Remote build
  requests carry filtered predicates and clustering-column source metadata so
  remote sidecars match local builds. Existing SSTables and flush-time eager
  builds are marked pending in `IndexStateTracker` before async build
  submission, giving read planners a real completeness signal. Flush-time
  builds run only when the flush published an SSTable
  (`FlushOutcome::Published`); a flush with nothing to write touches neither
  the tracker nor the pin accounting (ST-43).
  A compaction swap retires its inputs from the tracker
  (`IndexStateTracker::retire_sstables`); an input still pending hands that to
  the output, whose eager build completes it. A failed build is logged on its
  edges (ERROR when the index turns failed) and a build of a generation no
  longer pending is not a failure. The maintenance loop's compaction tick runs
  `StorageEngine::heal_secondary_index_backfills`: it drops pending generations
  that left the live set, resubmits a failed index after
  `scheduler::BUILD_RETRY_DELAY` (60 s) and one with no build finished for
  `INDEX_BACKFILL_STALL_AFTER` (300 s), and publishes
  `ferrosa_index_not_current{table,index}` and
  `ferrosa_index_backfill_failed{table,index}`; `/readyz` lists not-current
  indexes under `stale_indexes` (ST-85). Eager build jobs of a Filtered index
  carry its predicate.
  Registrations are dogfooded to `system_schema.indexes`; `unregister_table`
  (the DROP TABLE choke point for every DDL route) cascades tombstones over the
  dropped table's registrations via `write_index_tombstones_for_table` and
  sweeps its tracker entries (t_ae06e925). `StorageEngine::drop_index` is the
  DROP INDEX choke point for live storage state: it removes the table store's
  memtable/vector metadata, sidecar read guards, and the tracker entry
  immediately, before restart; tracker cleanup is still idempotent when the
  table is not registered in this engine process.
  Because `unregister_table` also deletes the table's SSTable directory, cluster
  snapshot install must only reach it for explicit drops, not for table-map
  absence alone; the Raft state machine now enforces that guard before calling
  this storage cleanup primitive.
  That removal is now part of the drop contract rather than best-effort
  (t_c8625592, ST-92): `unregister_table` and `truncate` record a durable,
  name-keyed **pending sweep** in `<data_dir>/pending-table-sweeps.json` BEFORE
  the removal and clear it only after the removal succeeds. A removal that fails
  returns an error (the drop is not reported as done) and leaves the sweep
  recorded, so the next `build_table_state` for that name — registration precedes
  any write, so its whole directory is a previous incarnation's rows — deletes the
  orphans before loading them instead of resurrecting a dropped table's rows.
  The intent is recorded BEFORE the step that can refuse the drop (the
  `is_drained()` compaction check), so *any* refusal — not only a failed
  `remove_dir_all` — is durably recorded and retried; and `register_table_inner`
  honours a live intent by retiring a still-registered store rather than taking
  its "already registered" shortcut, so a same-name re-create can never reach a
  previous incarnation's store. Together these keep the in-memory schema (dropped
  first on every DDL route) and the durable directory from disagreeing
  (t_c8625592, invariant "all replicas agree").
  Re-registering an already
  loaded table with index declarations merges any missing declarations into the
  existing store, keeping disk-loaded sidecars readable after local-schema
  boot preload. The registry-owned `schema.json` is a discriminated, bounded,
  crash-safe document; the engine's standalone recovery list is written to the
  separate `storage-schema.json`, so a flush can never replace registry state
  with an incompatible array. A flush rewrites `storage-schema.json` only when
  a table was registered, dropped or altered since the last completed write
  (a change generation; FMEA ST-114), so a maintenance `flush_all` no longer
  rewrites it once per table, and a table dropped during `flush_all` is
  skipped and logged instead of failing the pass. Concurrent registration is compare-and-install: a late schema
  replay merges declarations into the winning store instead of replacing its
  live memtable. Replaying an already-registered declaration is a no-op only
  when its column and index type agree; it preserves unflushed memtable
  postings (including phonetic postings) instead of replacing the live index.
  **A missing index is rebuilt, and never answers as empty (t_2c7c851e).** After
  the reload from `system_schema.indexes`, boot builds every index the schema
  lists and the engine lacks (`restore_indexes_listed_by_schema`); one index
  that fails does not stop the others. If a full-text or vector search still
  meets an index the schema lists and this engine lacks, the search starts one
  background build (`engine/missing_index.rs`, through
  `register_index_in_engine`) and is refused as `Overloaded`, naming the index,
  until the build ends. A failed build is logged, reported in the search's
  error and retried after 5 s, doubling to 5 min. An index the schema does not
  list is a plain error and starts nothing. Dropping a full-text index now
  undeclares it in the engine and deletes its live sidecars.
  A newly registered scalar or vector index streams rows already present in the
  active or flushing memtable into its in-memory index before publication;
  CREATE INDEX therefore covers pre-existing unflushed rows without exposing
  an empty index to the query planner or collecting a temporary fallback scan.
  `update_schema` (the ALTER TABLE apply) remaps every positional index
  declaration through the old schema's column name, because adding a column
  that sorts before an indexed column shifts the indexed column's cell
  ordinal (ST-16); a declaration that cannot be mapped fails loud instead of
  silently indexing the wrong cell. It also flushes dirty pre-ALTER rows under
  the old schema before swapping layouts, so their SSTable serialization header
  preserves the write-time cell ordinals; reads and index backfills remap those
  physical ordinals through the per-SSTable header instead of interpreting old
  rows against the new layout.
  A flush normally encodes a sealed memtable under the schema it was BOUND to,
  because its rows carry that schema's ordinals. Recovery is the exception:
  `open` registers tables from the persisted schema file before replaying the
  commit log, so a node that restarts with a STALE field (a pre-ALTER table
  from an older binary or a pre-persist crash) replays post-ALTER rows into a
  memtable bound to the pre-ALTER layout. When the bound schema cannot hold the
  rows' cell ordinals but the rotation's target (post-ALTER) schema can,
  `flush_sealed` encodes under the target, so the recovered rows reach an
  SSTable intact and the added column reads back. A row that fits NEITHER
  schema still fails loud (the writer's `col_idx` bounds check is kept), and
  the error names the table and both schemas' column counts. See
  `specs/implemented/bug-flush-cell-col-idx-out-of-range-audit-log.md`.
  Boot-time
  `reload_indexes_from_system_schema(&PartitionKeyColumns)` returns an
  `IndexReloadOutcome` (`restored`/`skipped`); unresolvable rows emit one
  summary warn plus the `ferrosa_storage_index_reload_skipped_rows_total`
  counter (per-row detail at debug). Pre-existing orphans are never GC'd
  automatically — clean up with `DROP INDEX IF EXISTS`. The caller supplies
  each table's partition-key column names (the storage `TableSchema` records
  only the composite key type), so an index on a partition-key column — the
  tenant index of a `((tenant_id, session_id), ..)` table — is restored and
  backfilled through `add_partition_key_index` rather than skipped (ST-20).
  That resolution now lives in `register_index_in_engine(&TableId,
  IndexToRegister)`, which the reload calls per row and `ferrosa-cluster` calls
  when a replicated `CREATE INDEX` arrives. Before it was shared, only the CQL
  router built indexes, so every node except the one whose session ran the DDL
  had the index in schema and nothing in the engine (CL-18). It returns
  Vector registrations recover their dimension from the target column type and
  their HNSW/HVQ method from the persisted options. It returns `Ok(false)`, with
  a log line saying why, for a non-scalar index on a key column or a vector
  target whose declared type carries no dimension.
  Registering a vector index also rebuilds its set of partition scopes from
  the scoped sidecar files of live generations, so `ann_search_partitions`
  (CQL `ORDER BY .. ANN OF`) still finds flushed vectors after a restart; a
  sidecar that cannot be listed, decoded or searched is an error, never a
  shorter answer, and DROP INDEX deletes the index's vector sidecars (ST-79).
  Compaction writes its output's scoped vector sidecars before the swap, and
  every generation's scoped sidecars end with a manifest; a live generation
  without a matching one (compacted before this, flushed before manifests,
  or a crashed build) makes ANN over the index refuse with retryable
  backpressure until the background vector repair rebuilds it from its rows,
  a partition at a time. Registration starts that repair, so existing data is
  re-indexed on the first start with no operator action (ST-80).
  A global index read (`read_by_index_each`) of an index the table does not
  declare returns an error naming the index, never zero rows: the planner
  chooses indexes from the CQL schema, so a consult of an undeclared index
  means schema and engine disagree, and an empty answer from one node is
  unioned by the coordinator into a short result (ST-20). The same read also
  refuses an index whose tracker is not `Current`: CREATE INDEX backfill and a
  failed sidecar publish may leave only a subset of postings available, and
  that subset must never be reported as a complete result. Callers can retry
  after the bounded background build finishes.
  Index postings are kept in row order — `(partition key, clustering)` — in
  every source: `MemtableIndex` inserts each key's postings sorted and unique,
  and sidecars are written in `(key, row)` order and re-sorted once at load,
  which normalizes files from the previous key-only writer without a format
  change. `read_by_index_each_after` k-way merges the sources
  (`OrderedPostings`), drops a row two sources hold by comparing it with the
  previous row, and resumes strictly after a cursor: memory is O(posting
  sources), never O(result); `read_by_index_stream_after` is its async form.
  A partition-key-column index is partition-granular (t_c5bccc65): every row
  of a partition shares the value, so the write path, the backfill and the
  eager builder post `(pk, [])` once per partition, and the walk streams that
  partition's rows in `rows_per_fragment` chunks through the retried
  `read_limited_rows[_from]` instead of one point read per row — one
  tenant's 101,848 entities were ~101k single-row reads. A cursor reopens its
  partition (the seek is inclusive at `(pk, [])`), and row postings left by
  sidecars written before this change are skipped once their partition has
  streamed whole.
  **Sidecars are memory-mapped (t_7ac6b0e3).** A scalar sidecar (format v2:
  sorted entries, an entry-offset table, a footer with a body CRC) is mapped,
  validated in one pass at open, and binary-searched in place; entries decode
  as borrowed `RowPositionRef`s, so a reader's heap does not grow with the
  file and mapped pages are reclaimable page cache (gauges
  `ferrosa_storage_index_sidecar_mapped_{bytes,files}`). Writers stream to a
  temp file, fsync and rename, so a mapped file is never truncated; v1 files
  are converted at open through the spilling `ExternalSorter`. Flush maps the
  sidecars it writes; compaction installs its output's sidecars by k-way
  merging the inputs' (postings are keys, so they stay valid); the index
  scheduler installs each backfilled sidecar before marking the SSTable
  indexed. Restore pulls every index artifact of a generation from S3
  completely before publishing it, and the S3 sync uploads sidecars built
  after their generation was already in the manifest.
- **Index rebuild coverage** (`rebuild_index`, `index::orphan`, FMEA ST-53) —
  a backfill walks the store's live SSTable set and classifies each generation
  by its on-disk state, never by error text: `Data.db` present is built; an
  eviction marker is rehydrated and built (restore failure fails it); `Data.db`
  gone with the TOC surviving is `Vanished` (compacted away, discounted); a
  generation with no files at all is `Failed` (stale enumeration). Completeness
  needs zero failures AND every enumerated SSTable accounted for, a sidecar that
  cannot be written, reopened or installed is a failure, and any failure leaves
  the tracker stale so index reads are refused. `RebuildOutcome` reports
  `sstables_failed`, and `add_partition_key_index` returns the same
  `RebuildOutcome` (an incomplete backfill is a stale index, not an `Err`; the
  CQL router and the startup reload log it at ERROR). A metadata-only
  generation (TOC, no `Data.db`) is still discounted on the inference that
  compaction removed it, but each one logs a WARN naming the generation and
  calling the claim unverified; nothing records a retirement yet.
  **Row-count reconciliation** (`index::orphan::ScanTally`, run inside
  `LocalBackend::build`): the build compares the partitions it read with the
  partition count the writer recorded in the SSTable footer, and, for a
  partition-key index, the entries it produced with the partitions it owed one
  to. Tolerance is zero and the cost is nil (counters on the pass the build
  already makes). A mismatch fails the build, so the index stays stale. Cell and
  clustering indexes get only the partition-walk check, because a null cell
  legitimately yields no entry; the remote backend is not reconciled. An
  entry-level check for those kinds would need a full table scan and is not done.
  `ferrosa-ctl index rebuild` prints the failed count and exits non-zero when a
  rebuild did not complete.
- **Full-text search** (`fulltext_search(table, index, query, limit)`) —
  searches the memtable FTI + the `-FTI-{index}.db` sidecar of each **live**
  SSTable, found from the store view (`TableStore::fulltext_live_sidecars`),
  never from a directory listing: compaction leaves its inputs' index
  artifacts on disk, and reading those returned keys for superseded rows and
  made every query's cost grow with the table's whole compaction history.
  **Compaction builds the output's FTI sidecar before the swap**, and a query
  that finds a live SSTable without one builds and persists it first
  (`plan_missing_fulltext_sidecars` → `FulltextSidecarBuild::run`: planned
  under the table lock, run without it, single-flight per table, atomic
  temp-file + rename). Only an SSTable whose sidecar cannot be built (logged
  at ERROR) or a non-persisting target falls back to scanning it on every
  query, so a stable row is never dropped from `fts_match` (BUG-F-007 /
  t_0455c0a1). Before this, compaction wrote no sidecar and the fallback ran
  on every query for the life of every compacted SSTable — 7–13 s per replica
  on a live cluster, past the coordinator's 3 s Bulk-lane budget (FMEA ST-58).
  A sidecar counts as covering its SSTable only once the query has read it:
  an unreadable one is logged, its SSTable scanned for that query, and the
  sidecar rebuilt (`plan_unreadable_fulltext_sidecars`, FMEA ST-147). Memory is
  bounded (t_ee98faa0 layer 2 — a broad `fts_match` used to OOM every
  replica): `limit` is the QUERY-derived `LIMIT k` pushed down by the
  coordinator (never a server cap) and bounds every per-source working set to
  a top-k; single-term queries stream postings straight off the sidecar file
  (`ferrosa_index::fulltext::stream`) without reading or deserializing the
  whole index; transient memtable/fallback FTIs are queried in place (no
  serialize→deserialize round trip) and built per-SSTable, not across all
  uncovered SSTables at once. Only the queried index's sidecars are consulted
  — orphaned registrations are never touched on the query path. Guarded by
  `tests/fulltext_replica_memory_bound.rs` (allocator-tracked peak: O(k),
  independent of matching-doc count),
  `engine::tests::fts_search_touches_only_queried_index_sidecars`,
  `fts_search_ignores_sidecars_of_generations_that_are_not_live`,
  `fts_after_compaction_uses_a_sidecar_and_sees_only_current_rows` and
  `fts_sidecar_less_live_sstable_is_tokenized_once_not_per_query`.
  The no-`LIMIT` shape has a streaming twin, **`fulltext_search_each(table,
  index, query, on_hit)`** (t_4ae47a9f layer 2b): single-term walks hand each
  matching doc key to the callback with an O(1) working set (no score map;
  `ControlFlow::Break` = consumer-paced early exit), so replica memory is
  independent of the match count even without a LIMIT — the shape that
  OOM-killed nodes in t_8fc24ce2. Keys arrive unordered and may repeat across
  sources (caller dedups); compound queries delegate to `fulltext_search`
  internally. Guarded by `tests/fulltext_streaming_each_memory_bound.rs`.
- **Snapshot / PITR** (`snapshot/`, `restore/`, `commitlog/archiver.rs`) —
  S3 snapshot manager, commit-log archiving, restore manager with validation.
- **Restore on boot** (`restore/intent.rs`) — a node started with
  `FERROSA_RESTORE_SNAPSHOT` set opens by restoring that snapshot instead of
  taking the ordinary open path. `FERROSA_RESTORE_POINT_IN_TIME` (RFC 3339 UTC)
  sets the commit-log replay cutoff; `FERROSA_RESTORE_FORCE=1` accepts a
  snapshot taken by a different node.

  The intent is applied **at most once**. An env var survives a reboot, so
  after a successful restore the node records a fingerprint of the intent in
  `{data_dir}/.restore-applied` and later boots carrying the same intent skip
  it — otherwise every restart would silently roll the database back and
  discard everything written since. A different snapshot or cutoff is a new
  request and is applied normally. The marker is written only after the engine
  opens, so a failed restore is never recorded as done.

  Timestamp parsing is deliberately strict (`parse_rfc3339_micros`): non-UTC,
  unpadded, and space-separated forms are rejected rather than coerced, and a
  cutoff with no snapshot is an error. A silently mis-parsed cutoff would
  restore to the wrong moment, which is worse than refusing. Validation happens
  at startup, before any SSTable is downloaded.

  `POST /api/restore` persists the same intent as `{data_dir}/.restore-intent`
  and replies `202`; the next boot applies it and clears the file.

  A restore replaces the node's local state (FMEA ST-116): the `sstables`
  tree, every `commitlog-*.log` and the commit-log checkpoint move to
  `{data_dir}/pre-restore-<snapshot>-<unix_ms>/` (`restore/set_aside.rs`;
  moved, not deleted, with a WARN naming the dir; nothing prunes these dirs
  yet). Without a point in time the node serves exactly the snapshot, with no
  replay; with one, it replays the archive from the snapshot boundary up to the
  cutoff.

  The snapshot's schema replaces `schema.json` too (FMEA ST-158), so an empty
  node can name its tables; the old schema files are set aside with the rest. A
  snapshot without a schema (older builds could write one) is restored under
  the node's own schema, with an ERROR. The restored engine uploads like any
  other. Before it opens, `RestoreManager::make_live` makes the live manifest
  list what the snapshot lists, or the next snapshot or cold start would bring
  the undone writes back. Files that leave the manifest are not deleted: a
  snapshot named `pre-restore-<unix_ms>` lists the manifest as it was. This
  relies on each node having an object-store prefix of its own.

  A snapshot lists every SSTable the node serves from its unpinned tables
  (FMEA ST-156). It waits for upload passes to end, with no time limit, and is
  refused, naming the cause, when a file cannot be uploaded. Its schema is the
  registry's as it is after the flush, passed in by the caller (FMEA ST-159),
  not the object store's copy, which a loop writes every 30 s; it is refused
  when that schema lacks a table whose files it lists. Files a snapshot lists outlive their
  compaction (FMEA ST-157): the delayed delete asks the live manifest and every
  snapshot first, and keeps the file if it cannot get an answer. Deleting a
  snapshot releases the files nothing else lists.
- **Quarantine + self-heal** (`quarantine.rs`, `self_heal/`) — malformed rows
  found at flush/replay are written to a durable `quarantine/*.jsonl` sidecar
  instead of crashing; the self-heal controller detects corrupt SSTables and
  quarantines them under a safety rail. A generation that fails its smoke test
  is re-checked under its generation guard, and one a concurrent compaction
  retired is logged as gone, not reported corrupt (ST-88). It also checks every vector index each
  tick (`IssueKind::InvalidVectorIndex`, ST-81): a generation with missing
  sidecars, a sidecar that does not decode, a vector/scope count that
  disagrees with the manifest, a dimension that disagrees with the column, or
  a scope set that disagrees with the sidecars on disk. An invalid generation
  is rebuilt from its rows (`Action::RebuildVectorIndexes`), at most
  `FERROSA_VECTOR_REPAIR_CONCURRENCY` (default 1) rebuilds at once; ANN over
  the index refuses (retryable) meanwhile, `/readyz` stays ready with
  `degraded_recall`, and `ferrosa_index_repairs_total{index,reason}` /
  `ferrosa_index_invalid{table,index}` report it. The check maps each sidecar
  and streams it, holding counters rather than the sidecar; the rebuild
  consumes a partition's rows as it decodes their vectors and streams the
  graph to a temp file (`FlushTarget::{map_vector_sidecar,
  write_vector_sidecar_streamed}`), so neither holds the encoded sidecar
  (ST-99). A check that passes writes a `{index}__verified` sidecar holding the
  manifest it vouched for; at registration a generation whose manifest still
  matches is marked verified without being decoded again, so a restart does not
  repeat the check. Dropping the index, clearing the generation's sidecars or
  invalidating it removes the marker. Sidecars are written in the binary FHNW
  layout and ANN searches them where they lie, over a mapping; legacy JSON
  sidecars are still read. The memtable vector index holds `Arc<[f32]>`
  vectors and `Arc<[u8]>` scopes, so a flush builds its global and scoped
  sidecars from borrowed slices instead of copies. Every vector sidecar is
  written to a temp file, fsynced, renamed, and the directory fsynced (ST-100).
- **Replay without a schema degrades instead of exiting** (`replay_set_aside.rs`,
  FMEA ST-52) — when no `schema.json`/`storage-schema.json` is usable, replay
  buffers up to `FERROSA_MAX_PENDING_REPLAY_WITHOUT_SCHEMA` mutations in memory
  and appends the overflow to `<data_dir>/commitlog-unreplayed/*.unreplayed`
  (CRC-framed, fsynced before the commit-log segment is deleted). The engine
  opens, logs table ids/count/path at ERROR, bumps
  `ferrosa_commitlog_replay_set_aside_mutations_total` and reports the unapplied
  remainder through `StorageEngine::replay_set_aside_status()`, the
  `ferrosa_commitlog_replay_set_aside_pending_mutations` gauge, and `/readyz`
  (503, `waiting_for: "set_aside_mutations"`). Set-aside mutations are durable
  but NOT visible to reads until re-ingested.
- **Set-aside re-ingest** (`replay_set_aside.rs`, `StorageEngine::finish_construction`)
  — every constructor finds `*.unreplayed` files: `StorageEngine` holds a
  `SetAsideLedger` whose only constructor scans the data dir, so a constructor
  cannot build the struct without adopting (and ends with `finish_construction`,
  which re-ingests tables registered before the engine existed, as `open`'s are).
  `every_public_constructor_adopts_a_pre_existing_set_aside_file` lists them all.
  Each table registration (startup local schema, the
  `open` schema, or DDL) re-ingests that table's frames. Frames stream one at a
  time; each is applied through a strict path (a failed row aborts the file and
  keeps it whole), the touched tables are flushed to SSTables, and only then
  does the file shrink: frames for tables still unknown are copied to
  `<file>.partial`, which atomically replaces the file, and a fully applied file
  is removed. A crash at any point leaves the original, and re-applying a frame
  rewrites identical cells, so a repeat adds no rows. Frames of a table that
  was DROPPED after they were written are never applied to a re-created table of
  the same name: `unregister_table` durably records each drop in
  `<data_dir>/dropped-tables.json` (`table_drops.rs`, written by
  `schema_snapshot::persist_bounded_json` — public, so ferrosa-graph's
  adjacency heal record uses the same staged, fsynced, renamed write; a drop
  that cannot be recorded is refused), and a file created at or before a table's drop holds only
  earlier-incarnation frames. Those are copied (fsynced) to
  `<data_dir>/commitlog-quarantine/<file>.stale`, logged at ERROR, counted in
  `replay_set_aside_stale_frames_total`, and only then leave the set-aside file.
  The engine has no stable table id (the registry's UUID never reaches storage),
  so a file created AFTER the drop that still holds pre-drop frames is not
  detected. A torn or corrupt file is
  never skipped or partly applied: it is reported (ERROR, `/readyz`
  `unreadable_files`) and kept for the operator. Offline route:
  `ferrosa-ctl commitlog set-aside <data-dir> [--apply]`
  (`StorageEngine::reingest_set_aside_offline`). Replay also
  expands legacy whole-value collection cells into element cells so the SSTable
  writer's mixed-cell check cannot refuse the next flush.
  Mutations for tables absent while a schema exists are held in memory up to
  `FERROSA_MAX_DEFERRED_REPLAY_MUTATIONS` (default 10000; invalid values fail
  `open` naming the variable) and the overflow goes to the same set-aside file,
  counted per table and logged at ERROR (FMEA ST-62).
- **Range reads fail loud on an unreadable SSTable** (`store.rs`,
  `with_retried_scan`, FMEA ST-41) — `read_range*`, `read_token_range[_bounded]`,
  `walk_token_range[_for_digest]`, the time-series cursor and the full-text
  sidecar-less scan never return a partial `Ok` when an SSTable in their view
  cannot be opened or read (e.g. an evicted file whose S3 rehydrate failed).
  They retry against a fresh view (compaction retired the input), then
  quarantine the SSTable and return a typed `Error::CorruptSstable`.
  A decode error AFTER the SSTable opened (mid-stream, in `walk_token_range[_for_digest]`
  or the bounded-merge cascade) is attributed to the `MergeReader` that raised
  it and takes the same path; a failure after the first row was delivered is
  final (a retry would deliver twice), and an error from the caller's own row
  callback is never mistaken for an SSTable failure. A generation whose open
  failed is remembered for a short TTL (5 s, at most 256 entries — the
  `MissingSstableCache` negative cache), so later reads and the eight retries
  fail fast without reopening; it still returns the typed error, never a short
  `Ok`. The entry is dropped when the generation is seeded (restored or
  rewritten), when `resolve_sstable_quarantine` is called, or when it expires.
  Counters: `missing_sstable_open_failures`, `missing_sstable_fast_fails`.
- **Quarantine contract: never skipped** (`store.rs`, FMEA ST-56) — a quarantined
  SSTable generation is not hidden from any read. Quarantine means "do not
  re-open this file on every read"; a point, clustering-row, limited-row or
  range read whose token lies in the generation's range keeps failing with the
  typed `Error::CorruptSstable` until the generation leaves the view (repair, a
  restore, compaction). A key resolved from the memtable or another SSTable does
  not suppress the error, and secondary-index reads are refused while a
  quarantined generation overlaps them. The coordinator fails over to a healthy
  replica on the typed error. A transient compaction-retired-input window still
  retries a fresh view and succeeds.
- **Startup SSTable health** (`sstable_health.rs`) — decides whether a
  generation on disk can serve reads before it is loaded. A critical component
  (`Data.db`, `Partitions.db`) that is **missing**, **zero-byte**, or
  **unreadable** withholds the generation; `Rows.db` is excluded because the
  writer legitimately emits it empty for simple partitions. The judgement is a
  pure function so it is testable without a disk or a cluster, and the log line
  names the component and the reason — a manifest entry pointing at a file that
  is gone used to surface only as `No such file or directory (os error 2)` with
  no table, generation or path, failing every read of that table.
- **Read fanout detection** — every partition-read attempt exports
  `ferrosa_storage_read_sstable_fanout_max`; reads above 32 immutable
  descriptors increment `ferrosa_storage_read_sstable_high_fanout_total` and
  emit a process-rate-limited ERROR naming the table and reader-pool capacity.
  The read still streams through the bounded pool; diagnostics never open an
  extra reader or materialize a table.
- **Accord** (`accord/`) — per-shard conflict index + protocol log for
  strict-serializable transactions. Also defines `TransactionCommitter` (ADR-021):
  the front-end-facing seam CQL/Postgres `BEGIN`/`COMMIT` call to commit a
  buffered multi-key write-set; the ferrosa-cluster Accord impl resolves replicas
  and drives the multi-key transaction. `MockTransactionCommitter` backs
  front-end unit tests without a cluster. The conflict index
  (`accord/conflict_index.rs`) is a `HashMap<Vec<u8>, KeyEntry>`: each key's bytes
  are stored ONCE, its in-flight-writes buffer is seeded at capacity one (the
  common case is a single in-flight write per key — a bare `Vec` reserved four),
  and its per-key execution-timestamp high-water-mark lives on the SAME entry
  instead of a parallel key->`Timestamp` map. That cuts the index's residency at
  N = 1,000,112 keys by a measured 366 B/key (~573 MiB -> ~224 MiB, a ~349 MiB
  cut); guarded by `tests/conflict_index_residency.rs` (per-PR, structural/ratio)
  and `tests/conflict_index_residency_absolute.rs` (the absolute projection, run
  nightly like `accord::perf`). The index treats every key as opaque bytes, so a
  PostgreSQL transaction's READ set is carried in the SAME index by reserved
  namespaces rather than a parallel structure: `POSTGRES_READ_TABLE_KEY_PREFIX`
  (a scanned table), `POSTGRES_WRITE_TABLE_KEY_PREFIX` (a whole-table WRITE
  watermark, so a scanner sees a writer that never scanned) and
  `POSTGRES_READ_KEY_PREFIX` (a READ registration, which the staleness check
  resolves to the key it READ — `postgres_read_lookup_key` — so two readers never
  conflict while a reader still sees a writer of the key it read).
- **Time-series** (`timeseries/`) — ring-buffer aggregation, late-data handling,
  WASM aggregate execution, materialization queues. A rollup names its output
  columns, so it lands in them whatever an ALTER of the target did. One that
  cannot be stored is logged and counted as a failed materialization.
- **Virtual tables / observability** (`virtual_tables.rs`, `metrics.rs`) —
  `system_observability.storage_stats`, `system_views.secondary_indexes`.
- **RAM budget + spill threshold** (`spill_budget.rs`) — detects the process
  memory budget (cgroup v2 `memory.max` → cgroup v1 `memory.limit_in_bytes` →
  `/proc/meminfo` `MemTotal` → 1 GiB floor; `"max"`/near-`i64::MAX` sentinels are
  treated as unlimited). Detection is injectable (`BudgetSources`) and cached; the
  spill threshold defaults to 50% of the budget, tunable via
  `FERROSA_RANGE_SPILL_THRESHOLD_PCT` / `FERROSA_RANGE_SPILL_THRESHOLD_BYTES`
  (`process_spill_threshold_bytes`).
- **Node-wide spill pool** (`spill_pool.rs`) — that threshold sizes ONE pool
  (`SpillPool::global`) shared by every spilling operator in the process, not one
  allowance per operator: each `ExternalSorter` (CQL ORDER BY, result cursors,
  graph ORDER BY, SQL blocking operators, sidecar conversion) and SQL's
  `ReplayBuffer` charges what it buffers. The unit is `SpillRow::retained_bytes`
  (slots plus buffer capacity, including a shared slice's whole backing; it
  omits allocator rounding and map-node overhead). An operator the pool refuses
  keeps buffering up to its FLOOR (default `min(1 MiB, threshold)`, counted in
  `forced_total`) and only then spills, so a starved operator never writes
  one-row runs; while the pool is exhausted, an operator over its fair share
  (`max(floor, limit / live operators)`) spills to make room. Total resident
  spill memory is bounded by `limit + live operators × (floor + one row)`; the
  pool logs the edges of exhaustion and recovery, and `/metrics` exports
  `ferrosa_spill_pool_{limit_bytes,used_bytes,operators,refused_total,forced_total}`.
  The per-call `threshold_bytes` still caps a single operator.
- **External merge sort** (`external_sort.rs`) — bounded-memory spilling sort of
  CQL result rows (`Vec<Option<CqlValue>>`) for the unbounded `ORDER BY` (no
  `LIMIT`) shape. `ExternalSorter` moves rows into a buffer, spills sorted runs to
  disk (length-prefixed CBOR, which keeps NaN, the infinities and -0.0; a length prefix above `MAX_SPILL_RECORD_BYTES`,
  1 GiB, is refused before anything is allocated for it) once the threshold is crossed, then
  cascade-merges runs in fixed fan-in passes (`MERGE_FANIN = 64`) into a final
  bounded k-way merge (`SortedRows`, `RowOrder`). Peak working set is
  `O(MERGE_FANIN)` — independent of the row count. Spill/merge I/O errors fail
  loud; runs live under the `TempSortTableReservation` dir (cleaned up on drop).
  `SortedRows::into_disk_backed` moves an un-spilled (in-memory) remainder to a
  run file so a CQL result cursor can be parked between pages holding only a
  merge head, not up to a spill threshold of rows. With an empty `RowOrder` the
  sorter is a spill-backed FIFO (stable runs, run-index tie-break).
- **Write-set payload staging** (`write_set_spill.rs`) — `WriteSetSpill` stages a
  large transaction's encoded mutation payloads in a local temp file and hands the
  bytes back by write-set index on demand, so the COMMIT coordinator's resident
  write-set is the KEYS (Accord's conflict ordering and per-shard participant set
  need them) plus a small offset/length index, never the payload bulk. Reuses the
  `TempSortTableReservation` cleanup guard (dropping the spill removes its staging
  dir) and gates on an absolute floor (`WRITE_SET_SPILL_FLOOR_BYTES = 8 MiB`), not
  the `spill_budget` ORDER BY threshold — that is a fraction of the *process*
  budget, the wrong scale for one transaction's write-set. Below the floor the
  write-set stays wholly resident. `stage` drains each payload as it writes; an
  un-staged index fails loud, never returning an empty mutation.
  **The staged region is MMAPPED** (`memmap2`): once written, the staging file is
  mapped read-only, so `entry(i)` returns a borrowed **slice of the mapping** — no
  `lseek`, no `read_exact`, no per-read lock, no syscall. The pre-mmap path paid one
  seek + one `read` + one mutex acquisition **per write-set entry**; at N = 1.1M the
  coordinator's Apply fan-out resolved every entry through it, ~1.1M syscalls
  serialized behind one mutex (measured as the bulk of `serialize_ms` on the
  `FERROSA_PG_COMMIT_PROFILE` fan-out line). `mutation(i)` is the owned twin
  (`entry(i)?.to_vec()`), kept for the Apply wire types, which still hold
  `Vec<u8>` — so the per-entry copy INTO the serialized frame remains.
- **Streaming write-set staging** (`write_set_stage.rs`) — `WriteSetStage` closes the
  gap `WriteSetSpill` leaves open: staging *after the fact* cannot bound a buffer that
  has already grown. The front end that BUILDS a write-set (a `COPY` inside `BEGIN`)
  pushes one row at a time; `WriteSetStage::append(payload)` is driven as those rows
  arrive, keeping a bounded resident prefix and spilling the rest to a private temp
  file. Below the threshold nothing touches the disk, so a small transaction pays
  nothing. `finish()` flushes and mmaps the spilled region; `StagedWriteSet::entry(i)`
  returns a borrowed slice — the resident prefix for entries before the first spill,
  a slice of the mapping after it — in APPEND order (the order the commit path needs).
  An index that was never staged fails loud, never a silent empty read. The resident
  limit is a streaming **BUFFER SIZE**, externalized as
  `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` (default `WRITE_SET_SPILL_FLOOR_BYTES`,
  8 MiB), the same knob `WriteSetSpill::should_stage` now reads — never a cap: a
  write-set larger than the threshold SPILLS, it is not refused. Cleanup reuses
  `TempSortTableReservation`. Tests: `write_set_stage::tests::{every_entry_round_trips_across_the_spill_boundary_and_the_last_entry,
  empty_payloads_round_trip_as_empty_not_missing,
  entries_are_readable_in_append_order_across_the_boundary,
  residency_is_flat_across_widely_separated_entry_counts,
  an_un_staged_index_fails_loud_in_both_regimes, a_small_write_set_stays_fully_resident,
  dropping_the_staged_view_removes_the_staging_directory,
  an_invalid_threshold_setting_falls_back_to_the_default}`.
- **Row-level read set** (`accord/row_read_set.rs`) — a PostgreSQL `SERIALIZABLE`
  transaction's read set used to be a `HashSet<String>` of TABLE names, so two READERS of
  one table registered the same key and collided (one refused `SnapshotStale`) even though
  neither wrote anything for the other to serialize against. `RowReadSet` stages each keyed
  read's resolved ROW key through the **SAME `WriteSetStage`** the write-set uses — a
  bounded resident prefix plus a private staging file, read back as a stream. There is
  deliberately **no second, read-set-specific buffer or constant**; the resident limit is
  the write-set's own `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`. `PgReadSet` is the finished,
  HYBRID read set: `scan_tables` (the wide scans that could not be resolved to keys, bounded
  by the schema, where a resident `Vec` is correct) plus `StagedRowReads` (the keyed reads,
  streamed one key at a time through `for_each_row_key`). Residency is the staging buffer,
  never the number of rows read: `resident_bytes` is FLAT in the recorded row count, which
  is what `ferrosa-postgres`'s
  `tests/pg_full_scan_memory_bound.rs::keyed_read_set_residency_stays_flat_through_the_postgres_front_end`
  measures end to end. **A resident `HashSet<RowKey>`/`Vec<RowKey>` read set is FORBIDDEN on
  this path** — it grows with the rows read and the node RAM is fixed at 4 GB; it is wired
  only as that gate's negative control. Tests:
  `row_read_set::tests::{every_row_key_round_trips_across_the_spill_boundary_and_the_last,
  residency_is_flat_across_widely_separated_row_counts, the_threshold_is_the_write_set_threshold,
  an_empty_read_set_is_inert_and_the_hybrid_keeps_both_granularities}`.
- **Range merger run grouping** (`range_merger.rs`) — to keep the merge heap
  small, token-disjoint SSTables are grouped into concatenated "runs"
  (`partition_into_disjoint_runs`), one heap source per run instead of one per
  SSTable. **Correctness invariant:** a run may only concatenate SSTables in
  which every partition key appears at most once, else the run re-emits a shared
  key and the heap — seeing one source per run — never routes the duplicates
  through `merge::merge_partitions`, double-counting rows (the `COUNT(*)`
  over-count on `agent_memory.typed_edges`, FMEA ST-13). Disjointness is proven
  by **decoding** each SSTable's partition-index bounds to a `DecoratedKey` and
  coloring intervals in token order; SSTables whose bounds are not
  byte-comparable (older/Cassandra-shaped encodings that fail
  `byte_comparable::decode`) are each isolated into a singleton run so they stay
  independent heap sources. `count_range` (COUNT(*)) and the row-scan paths share
  this merger, so both dedup identically. The streaming fragment path
  (`emit_fragment`) additionally **fails loud** if a source yields rows out of
  clustering order within a partition (a legacy/corrupt SSTable) rather than
  serving a silent partial — compaction's legacy-format rewrite is the at-rest
  fix.

- **`merge::ensure_rows_strictly_ordered`** puts one source's rows into strict
  clustering order, folding a repeated key by last-write-wins, and leaves rows
  that already are untouched (one comparison per row, no allocation). The
  coordinator's replica merge in `ferrosa-cluster` runs it on every fragment a
  replica sends, because a replica on a pre-clustering-order-v2 build (0.38.10)
  streams raw byte order (t_f8252859). Shares `sort_and_fold_rows` with
  `merge_partitions` and `ensure_partition_rows_sorted`. Lean model:
  `specs/lean4-rust/FerrosaRust/Link/RowOrderModel.lean`, tied by the proptest
  `merge::tests::ensure_rows_strictly_ordered_matches_the_lean_model`.

- **A range scan whose consumer stopped reading pauses and gives back its
  thread (ST-82, ST-84).** Every range producer (`range_iter`,
  `range_iter_projected` and the `*_fragmented` variants) is a `RangeScan` on
  the scheduler pool. As soon as the 4-item channel is full, the producer
  returns its pool slot, I/O permit AND blocking thread; an async supervisor
  holds the item it could not hand over, waits for room, delivers it and
  resumes the scan. There is no grace wait on the producer's thread (ST-84):
  the consumer often needs a blocking thread from the same pool to make room
  (the PG executor), so a producer waiting on its thread starves it. The scan keeps
  its merger across the pause (`OwnedMerger`: the merger plus the view,
  readers and mappings it borrows), so it resumes at its exact position with
  no re-open or re-seek. A suspended PG portal or an undrained socket
  therefore holds no thread. A run told to yield its slot at a budget
  boundary returns the same way and is re-admitted by the supervisor; no
  producer waits on its thread for anything.

## Column layouts (t_91e466cd)

Cell ordinals only mean something beside the column list they index, and
`ALTER TABLE` changes that list. `column_layout::ColumnLayout` is the list of
one schema version: names, kinds and type hashes, with a byte encoding. It maps
rows from one list to another by name and never by position.

- `StorageEngine::column_layout` returns a table's current layout, cached beside
  its schema. `read_with_layout` runs a read and returns the layout it ran
  under, repeating it if an ALTER lands in between.
- A write names the columns it was planned under (`write_planned`,
  `Mutation::planned_under`, `BatchTxn::stage_mutation`). Storage maps it by
  name inside the memtable admission, before the commit-log append, or refuses
  it with `ErrorKind::SchemaChanged` and stores nothing (t_54e2cb63).
- `read_with_layout_async` does the same for a read through the cluster. A
  caller that decodes by its own columns uses `ReadPartition::numbered_by`.
- Observers get the layout of the row they are shown.
- `Mutation::serialize_with_layout_into` and `deserialize_with_layout` put a
  layout after a mutation's rows. Older decoders stop at the last row.
- A batchlog entry keeps the layout of each mutation.
- A read renumbers a memtable that an ALTER sealed, until its SSTable is
  installed. Readers take the schema from the view they read, not the store's.
- The commit log stores none: an ALTER flushes the table first.

How nodes use it: `ferrosa-cluster/specs/row-column-layout.md`.

## Standalone clustering range deletions

A clustering slice consists of a partition key, a prefix of equality components
and optional scalar bounds on the next clustering column. Comparisons use the
schema's CQL value order. Each matching row inherits the newest applicable
deletion timestamp. Writes at or below that timestamp stay hidden, including
late writes for keys absent when the deletion ran. Newer cells survive.

The storage engine admits this operation only for local tables without archive
or observer requirements. The caller must also enforce standalone routing.
Keep the local table directory intact, including `range-deletions-v1/`.
With a file:// backend the engine also syncs a content-addressed copy under
the configured store root, scoped by prefix, keyspace and table. Registration
verifies both copies. DROP and TRUNCATE remove that table's journal.
Remote object stores and object-store snapshot export are unsupported.
Do not migrate a table with these deletions by transferring SSTables alone.
The tagged mutation must fit the commit log's 16-bit clustering length.
A checksummed record is synced before acknowledgment and loaded into a
partition-keyed memory index at registration. A malformed record fails table
registration. Reads consult memory. A limited page can require more physical
pages when the slice shadows the first rows.

Records have no automatic garbage collection. Budget disk per distinct
mutation and memory per distinct partition-and-bounds pair. Read work for a
matching partition grows with its distinct slices.

## Table tombstones — whole-table TRUNCATE

A **table tombstone** (`src/table_tombstone.rs`) is a whole-table deletion
watermark stored as an **ordinary row in the table's own LSM**: one reserved
partition (`table_tombstone_key()`, magic `\x00ferrosa/table-tombstone/v1`) whose
`deletion` is the truncate's `DeletionTime`, written through the same write seam
as any DML. Nothing about the write path knows it means "whole table" — it is the
exact partition-tombstone shape `DELETE FROM t WHERE pk = ?` produces, lifted by
the memtable into `Partition::deletion`. The only new thing is **scope**: the
per-partition predicate is applied *table-wide*.

- **Read scope.** Every read path folds the reserved partition's watermark into
  the partition it is reading, via `merge::apply_table_deletion` — the SAME
  predicate and timestamp ordering as a per-partition tombstone, at table scope.
  A row written at or after `marked_for_delete_at` survives (a later `INSERT`
  keeps its data); an older row is suppressed immediately.
- **The probe is a read, not a hard check.** Resolving the watermark opens the
  SSTables whose token range covers the reserved key. An overlapping generation
  that cannot be consulted takes the **same fresh-view retry** as the read's own
  sources — never an immediate error — and only retry exhaustion quarantines it
  and fails the read loud. So the transient compaction window (the input was
  retired and its merged output holds the rows) cannot fail a read that is
  otherwise answerable; `engine::tests::read_compaction_race_stress` pins it.
  Compaction's own caller (`TableStore::table_tombstone`) keeps the hard error,
  because it must not reclaim rows on a partial answer.
- **Immutable probe reuse.** Successfully resolved SSTable deletion values,
  including known absence, are memoized in shared descriptors. Every read still
  checks active/flushing memtables and quarantine; the reserved key is borrowed
  from one immutable process-wide value. Failures are never cached. Quarantine,
  recovery installation or quarantine resolution permanently disables these
  memos for that table-store instance, including held old views; reconstruction
  enables them again. This conservative fallback preserves same-generation
  recovery behavior. Ordinary S3 rehydration must restore the original immutable
  generation bytes, as required by existing descriptor bounds/index metadata.
- **Reclamation.** `merge::reclaim_covers_table` drops the covered rows and static
  cells at the next compaction (dropping them is what reclaims the bytes).
  Reclamation is therefore **lazy** — it happens at compaction, not at the write.
- **Logically immediate, physically lazy — deliberately.** A committed table
  tombstone makes reads return no rows at once, but reclaims bytes only later.
  `VACUUM` (flush + submit compaction) is what forces reclamation promptly, and
  `TRUNCATE` followed by `VACUUM` is strictly equivalent in effect to an immediate
  truncate. That split is deliberate for client compatibility; making reclamation
  synchronous at `TRUNCATE` would be a purposeful, separate change.
- **Lifetime rule (no resurrection).** The reserved marker may only be dropped
  once *every replica* has purged every row it covers. ferrosa does not yet track a
  per-replica purge watermark, so the marker is **never purged by compaction**: it
  is exempted in `compaction::purge` and retained until the table itself is
  dropped. Retaining it is the conservative side of the rule — dropping it while a
  stale replica still held older rows would be the silent resurrection this exists
  to prevent. `a_stale_older_copy_cannot_resurrect_a_truncated_row` pins it.
- **Cluster replication: the whole ring, at `CL=ALL`.** The tombstone is a *single*
  reserved partition key, so the ordinary write path would route it only to that
  key's RF replica set — a proper subset of the ring whenever `RF < node count`.
  The nodes outside it would never learn of the truncate and would keep serving the
  truncated rows. So the marker is replicated to **every node serving the table** at
  `ConsistencyLevel::All`; `CL=ALL` alone is not enough (it only filters the replica
  slice it is handed, i.e. that one key's RF set), so the target set is the **whole
  ring** and **every** target must acknowledge — the write **fails loud** if any
  does not. See `ferrosa-cluster`'s `WritePath::write_all_serving_nodes` and the
  `ferrosa-postgres` README.
- **Reserved-key collision.** The magic is long and namespaced (`\x00ferrosa/…`);
  a user partition key encoding to exactly those bytes would be shadowed. The
  accident is astronomically unlikely and documented rather than silently assumed.

## Legacy nanosecond timestamps (t_cf637b6e)

Timestamps a pre-fix build stamped in nanoseconds are normalised to
microseconds at every entry point, so no comparison (LWW merge, purge, repair,
PITR, the Accord read-at-`t`) sees one:

- `Mutation` decode (commit-log replay, batchlog, internode forwards, hints,
  Accord apply and read votes, PITR) normalises every stamp;
  `deserialize_from_counting_legacy_ns` also returns the count. The commit-log
  reader logs once per segment that held any; a CRC-valid entry that fails to
  decode is logged at ERROR, and a CRC-mismatch skip to the next sync marker at
  WARN (both used to be silent).
- `TableStore::write` normalises each row before the indexes and the
  memtable, whatever produced it.
- SSTables are normalised by `ferrosa-sstable` at decode; compaction rewrites
  them in microseconds, which is how legacy values leave disk.
- `ferrosa_storage_legacy_ns_timestamps_normalised_total{source}` is exported
  by `metrics::render_prometheus`; a node also logs a WARN once per SSTable
  that holds legacy stamps when it registers it.

`legacy_ns_fixtures` (feature `test-support`) builds the old on-disk state for
tests: `write_raw_sstable` writes an SSTable with raw stamps straight into a
table directory, and `seed_legacy` seeds an engine through a raw SSTable, a
replayed commit log or in-process writes.

## Result sizes on the hot path (t_6e068600)

`result_size_ratchets.rs` pins the write and commit-log `Result` sizes so a
fat error cannot push them past the 16-byte register return:
`StorageEngine::write` returns `Result<()>` of 8 B; `CommitLog::append_single_row`
returns `Result<CommitLogPosition>` of 24 B (the 16-byte position is the
oversized Ok, pinned so it cannot grow). `MutationError::Truncated` boxes its
`TruncatedRead` detail so the decode error stays under the workspace
`large-error-threshold` of 25.

## Public API (key entry points)

| Area | Items |
|------|-------|
| Engine | `StorageEngine`, `StorageEngineConfig`, `new`/`open`, `register_table[_with_indexes]`, `add_index[_with_predicate]`, `add_btree_index` (declare an ordered BTree index over one column — the declaration half of `read_by_index_exists`), `add_clustering_index` (clustering-column indexes, t_430c4188), `shutdown` |
| Write | `write`, `try_write_inline` (on `Arc<StorageEngine>`, returns `Applied`, untouched `NeedsBlockingThread { row, reason }` for known fsync/observer/rotation waits, or `NeedsObserverDispatch` if observers appeared during the write; consume that engine-bound receipt on a blocking thread before acknowledgment without repeating the source write; disk-space refresh and memtable contention remain synchronous; tests in `src/engine/inline_write_tests.rs`), `batch_write`, `write_atomic_batch`, `apply_batch`, `begin_batch`/`BatchTxn`/`BatchOp`, `replay_mutations` |
| Read | `read`, `read_point` (one of the three point-read shapes, `PointRead`), `try_read_inline` (the same read under a resident-only scope: returns `Done` when memtables, pooled readers, memory-held indexes and cached chunks suffice within the `ReadBudget`, else `NeedsBlockingThread { reason }` before any file open, device read, held-lock wait or rehydration; a refusal is never counted as an SSTable read error, never quarantines and never enters the known-missing cache; the caller reruns `read_point` on a blocking thread; tests in `src/engine/inline_read_tests.rs`), `try_read_off_worker` (for a CPU-only refusal, on the coordinator's CPU read pool: the same resident-only read with no budget, waiting for a busy memtable partition's lock instead of refusing; it still refuses anything that needs I/O, and the caller moves that read to the I/O pool), `read_range`, `read_token_range[_bounded]`, `range_iter[_projected|_fragmented]`, `count_range`, streaming `read_by_index_each`/`read_by_index_stream` (global lookups visit postings incrementally), `read_by_index_exists` (whether ANY row carries an index posting for a key — stops at the first match, one lookup, never O(result); fails loud on an undeclared/not-current index), `read_by_index_in_partition` (keyed consult restricted to one partition and fail-loud bounded), `ann_search`, `fulltext_search`, `walk_token_range[_for_digest]` |
| Write-through | A flush is written through the page cache and through the resident chunk cache: `TableStore::options_for` picks `OutputCache::WriteThrough`, the writer admits each data chunk as it produces it (evicting by LRU, never reading the file back), and `FileFlushTarget` hands the chunks to the published reader after verification (`SSTableReader::adopt_written_chunks`). Compaction uses `DirectWriteThrough` to bypass the OS page cache while admitting chunks into spare resident capacity. The executor carries the handle through verification and promotion to the live reader. Admission cannot evict existing chunks. Nothing warms a new generation by reading it back, and nothing locks its index ahead of reads (FMEA ST-116, ST-140). `FERROSA_SSTABLE_WARM` (`[storage] sstable_warm_enabled`) and `set_sstable_warm_enabled(table, bool)` turn write-through off (tests of cold reads); the retired `sstable_warm_rate_mb_s` / `_max_bytes` / `_max_millis` keys have no effect and are named in a startup WARN. |
| Maintenance | `flush`, `flush_if_needed`, `flush_all`, `poll_compactions`, `truncate`, `sync_sstables_to_s3` |
| Snapshot/PITR | `create_snapshot_with_store`, `open_from_snapshot_with_store`, `open_from_snapshot` (builds the object store from `config.object_store`; the restore-on-boot entry point), `list/delete_snapshot_with_store` |
| Restore intent | `restore::RestoreIntent` (`from_env`, `from_vars`, `point_in_time_micros`, `already_applied`, `mark_applied`), `restore::parse_rfc3339_micros`, `ENV_RESTORE_SNAPSHOT` / `ENV_RESTORE_POINT_IN_TIME` / `ENV_RESTORE_FORCE` |
| Spill/sort | `ExternalSorter`, `RowOrder`, `SortedRows`, `spill_budget::process_spill_threshold_bytes`, `reserve_order_by_temp_sort_table`/`TempSortTableReservation`, `WriteSetSpill`/`reserve_write_set_stage` (write-set payload staging) |
| Config types | `CommitLogConfig`, `SyncStrategyConfig`, `CompactionConfig`, `ObjectStoreConfig`, `Mutation`, `TableId` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-cdc`** — `CdcBus` for change-data-capture emission on the write path.
- **`ferrosa-common`** — `Token`, `DecoratedKey`, `PartitionKey`, `CellValue`,
  `TableSchema`, `Result`/`Error`, cell/clustering validation.
- **`ferrosa-index`** — secondary index builders (BTree/Hash/FullText/Vector),
  FTI sidecar merge.
- **`ferrosa-row-bridge`** — `decode_clustering` for clustering-column
  secondary indexes (t_430c4188): the write path and sidecar builds split a
  row's composite clustering-key bytes to extract the indexed component.
- **`ferrosa-schema`** — table/keyspace metadata and system schema persistence.
- **`ferrosa-sstable`** — `Partition`, `Row`, `SSTableReader`/`SSTableWriter`,
  BTI format I/O.

External: `object_store` (aws), `tokio`, `arc-swap`, `parking_lot`,
`crossbeam-skiplist`, `crossbeam-channel` (T-021: `CancelToken`'s channel, the
compaction executor's task/result queues), `crc32fast`, `sha2`, `dashmap`,
`serde`, `bytes`, `fs2`.

**Called by** (crates that depend on this):

- **`ferrosa`** (main binary), **`ferrosa-cluster`**, **`ferrosa-cql`**,
  **`ferrosa-ctl`**, **`ferrosa-graph`**, **`ferrosa-index-builder`**,
  **`ferrosa-loadgen`**, **`ferrosa-postgres`**, **`ferrosa-session`**,
  **`ferrosa-sparql`**.

**Remote index builder client**: `index::RemoteBackend` authenticates to
`ferrosa-index-builder` with `Authorization: Bearer $FERROSA_INDEX_BUILDER_TOKEN`
(logged loudly when unset, since the builder then refuses and every build falls
back to local), sends an engine-issued `job_id` instead of an S3 prefix, and
rejects an implausible `sidecar_s3_path` in the response.

## Tests

~1024 test functions across in-module `#[test]`/`#[tokio::test]` and 17
integration files (`tests/`), including proptest property suites
(`engine_property`, `compaction_property`, `commitlog_property`,
`property_tests`) and the repair fuzz harness (`repair_fuzz.rs`, gated behind
`test-generators`/`fuzz-fileio`). Live-infra tests are behind the
`live-infra-tests` feature + `FERROSA_TEST_*` env vars. No `#[ignore]`.

Slow tests (compaction soak across many seeds, high-volume ingest, concurrent
write+flush, the 2k-mutation commit-log replay PITR case) live in a `mod slow`
gated behind the `slow-tests` feature instead of `#[ignore]`. PR CI compiles
them (`--all-features`) but skips running them (`--skip ::slow::`);
`nightly-slow-tests.yml` is where they run. Run one locally with:

```bash
cargo test -p ferrosa-storage --features slow-tests -- ::slow::e4_slow_pitr_commit_log_replay_1k_plus_1k
```

The read-vs-compaction race stress (`race-stress` feature,
`read_compaction_race_stress`) has **no CI job**. It ran nightly on a throwaway
shared-cpu Fly machine until that job was removed for leaking a Fly app per run
(the runner cancels the step at the job timeout, killing the script before its
cleanup trap can destroy the app). Run it by hand on a CPU-starved host:

```bash
cargo test -p ferrosa-storage --features race-stress --release \
  read_compaction_race_stress -- --nocapture
```

Scale with `RACE_KEYS` / `RACE_READERS` / `RACE_SECS` / `RACE_FLUSH_EVERY`.

### Compaction cancel-safety and crash recovery (T-020–T-026)

The T-023 retirement crash seam is scoped to the explicitly injected Tokio
poll task. Concurrent tests and startup reconciliation do not inherit the
fault; unwinding or dropping the scoped future removes the injection.
The digest-corruption test passes a per-task structural verification policy;
it never disables the verification checkpoint for concurrent cancellation tests.

`src/compaction/cancel_harness.rs` names every step in the compaction
lifecycle (`CancelPoint`) and gives production code a `cancel_point!(...)`
hook to call at each one, behind `cfg(any(test, feature = "test-support"))`
(a no-op, compiled to nothing, otherwise). `src/compaction/cancel_oracle.rs`
is a plain model of every acknowledged write (`WriteOracle`) plus
`assert_cancel_invariants`, which checks I1 (content matches the oracle), I2
(exactly one of {inputs, output} discoverable after startup reconciliation
runs), I3 (every discoverable generation opens and walks), and I4 (no
`.promote-*`/`.retired-*`/stale-`.tmp`/staging leaks). See
`specs/sstable-write-pump/compaction-cancel-safety.md`.

**T-021 makes cancellation real**, unconditionally (in every build, not only
tests): `try_submit` creates a `CancelToken`, and every merge-time
`cancel_point!` call site is now paired with a real `token.check()` that
returns `Err` and rolls back whatever this task staged so far; `engine.rs`'s
`poll_compactions` adds one more real check immediately before promoting (the
last free cancel point). The harness now also registers each task's live
token by table-id scope (`cancel_harness::register_cancel_token` /
`cancel_now`), so a test's cancel-point hook can genuinely cancel — not
merely record having reached — a `CancelPoint`:

- `cancel_harness_*` (`cancel_harness_integration.rs`): the hook fires at
  every point during a real, uncancelled compaction, and the oracle +
  invariant checker agree on a clean flushed table.
- `cancel_token_*` (`cancel_token_tests.rs`, T-021): CS1 — cancelling at
  every honoured checkpoint (`InputOpen` through `BeforePromote`) rolls
  back with no restart needed, and I1-I4 still hold after one; CS3 — the
  cancel-to-`Err` latency is small and `compaction_cancel_latency_seconds`
  records it; CS4 — `CompactionExecutor::shutdown()` cancels a task stuck
  mid-merge promptly instead of waiting for it to finish; CS14 (folded into
  each CS1 case) — the same inputs compact again afterward with identical
  content; CD1 — a worker parked on an empty task channel exits shutdown
  immediately (crossbeam `select!`, no `recv_timeout` poll interval).
- `cancel_crash_sweep_*` (`cancel_crash_sweep_tests.rs`, CS2 in
  `test-specification.md` L10): a crash-twin subprocess harness, unrelated to
  T-021's live-process cancellation. Each test re-execs the same test binary
  filtered to itself, the child installs a hook that `std::process::abort()`s
  (SIGABRT) at one `CancelPoint`, drives a real compaction into it
  (compressed and uncompressed), and the parent asserts the child died by
  signal, reopens a fresh engine on the same data dir, and checks I1-I4.

Points strictly before the C2 commit point (input open through
`BeforePromote`) roll back cleanly, because `compaction/<table>/` staging is
unconditionally wiped at every engine open. Every point at or after the
commit (`AfterPromote` through input retirement) rolls forward cleanly onto
the promoted output: T-022 writes the durable replacement record with the
real, already-reserved output generation id before promotion runs (forge
t_cb6fa288 — `StorageEngine::reserve_compaction_promotion_target`), and
T-023's startup reconciliation retires every input the record lists,
unconditionally and idempotently, regardless of how far retirement got
before the crash. T-026 keeps the replacement record authoritative through
S3 upload, manifest publication, and input-delete enqueue. Startup rebuilds
missing upload work from the record, replays the pending-upload ledger, and
retries deletion for manifested records. Pinned and local-only compactions
finish local retirement without publishing an S3 manifest. The mock-store
crash sweep covers pending-log, manifest-CAS, delete-enqueue, and pinned
retirement interruption. All `cancel_crash_sweep_*` cases therefore run
unconditionally today; there is no `known-open-window`-gated case (the
feature that used to exist under that name was deleted 2026-09-26 once
nothing gated on it):

```bash
cargo test -p ferrosa-storage cancel_harness_
cargo test -p ferrosa-storage cancel_token_
cargo test -p ferrosa-storage cancel_crash_sweep_
cargo test -p ferrosa-common cancel
```


Unix-only (signal-based crash detection). The `RetireInput` `CancelPoint`
fires once per whole input generation, not per component file, so it cannot
exercise "one generation half-deleted mid-component-loop" (some of a single
generation's own component files gone, some not) — the remaining scope of
T-024 (C4: atomic per-generation retirement) needs a finer, per-component
hook. See [Roadmap](specs/roadmap.md).

### CQL write pressure admission

Async CQL writes use per-table pressure `max(active memtable / hard limit,
write-pump blocked-time rate)`. At pressure 0.7 they request a background flush
and wait on that table's `Notify` for a pressure-scaled deadline; they re-check
once and reject at pressure 1.0. Synchronous storage callers keep the hard
admission check. Table pressure is updated atomically; metrics registration and
scraping use a registry lock only off the write path.

Runtime settings are read when the storage engine starts:

| Variable | Default | Accepted range | Invalid value |
|---|---:|---:|---|
| `FERROSA_WRITE_SOFT_PRESSURE_THRESHOLD` | `0.7` | `0.05..=0.95` | ERROR log, use `0.7` |
| `FERROSA_WRITE_SOFT_DELAY_MAX_MS` | `50` | `1..=1000` | ERROR log, use `50` |

The pressure threshold is a ratio; the maximum delay caps the grace period.
The pump blocked-time rate is clamped to `[0, 1]`. Invalid values never prevent
startup. Prometheus exports `ferrosa_storage_write_admission_delayed_total`,
`ferrosa_storage_write_admission_delay_seconds`,
`ferrosa_storage_write_admission_rejected_total{reason}`, and the per-table
`ferrosa_storage_write_pressure_ratio` gauge.

### Flush and compaction runtime tuning

The storage engine reads these bounded `FERROSA_*` settings once, on first
flush/compaction runtime configuration. Missing values keep the defaults shown
below. Malformed, unreadable, or out-of-range values log at `ERROR` and use the
default. Values are process-wide for the lifetime of the engine.

| Setting | Default | Accepted range | Effect |
|---|---:|---:|---|
| `FERROSA_MAX_AUTOMATIC_FLUSHES_PER_POLL` | 8 | 1–1,024 | Maximum automatic flushes started per maintenance poll. |
| `FERROSA_MAX_COMPACTION_INPUTS_PER_TASK` | 64 | 2–256 | Ceiling applied to `FERROSA_COMPACTION_MAX_THRESHOLD`; bounds fan-in independently of the input-byte limit. |
| `FERROSA_MAX_SCHEDULED_TABLES_PER_POLL` | 8 | 1–1,024 | Maximum tables that receive a compaction task per maintenance poll. |
| `FERROSA_MAX_RESULTS_PER_MAINTENANCE_POLL` | 8 | 1–1,024 | Maximum compaction failures and completed results drained per poll. |
| `FERROSA_MAX_AGE_FLUSH_FLOOR_BYTES` | 16 MiB | 1 byte–1 TiB | Upper bound for the minimum memtable volume required for age-triggered flushes. |
| `FERROSA_PER_COMPACTION_MEM_BUDGET_BYTES` | 256 MiB | 1 byte–1 TiB | Per-task memory estimate used to derive concurrency from the node memory limit. |
| `FERROSA_MAX_AUTO_COMPACTION_PARALLELISM` | 8 | 1–64 | Caps auto-derived concurrency and workers, and bounds explicit compaction worker/concurrency settings. |
| `FERROSA_COMPACTION_WORKERS` | auto-derived from CPU count | 1–configured compaction ceiling | Explicit compaction worker count. |
| `FERROSA_MAX_CONCURRENT_COMPACTIONS` | auto-derived from CPU and memory | 1–configured compaction ceiling | Explicit concurrent merge cap. |
| `FERROSA_MAX_FLUSH_PARALLELISM` | 64 | 1–256 | Caps `FERROSA_FLUSH_PARALLELISM` and the shared flush pool width. |
| `FERROSA_FLUSH_PARALLELISM` | host CPU count | 1–configured flush ceiling | Shared flush/fsync pool width. |
| `FERROSA_DIGEST_READ_CHUNK_BYTES` | 1 MiB | 1 byte–64 MiB | Reused buffer size for staged SSTable digest verification. |
| `FERROSA_COMPACTION_TASK_QUEUE_CAPACITY_PER_WORKER` | 1 | 1–32 | Bounded queued tasks per compaction worker. |
| `FERROSA_COMPACTION_RESULT_QUEUE_CAPACITY_PER_WORKER` | 2 | 1–32 | Bounded completed results and failures per compaction worker. |
| `FERROSA_SSTABLE_COMPRESSION` | `lz4` | `lz4`, `zstd`, `none` | Default SSTable codec for tables whose schema selects none. Set-but-empty is treated as unset. |
| `FERROSA_SSTABLE_ZSTD_LEVEL` | 3 | −7–22 | Zstd level for that codec and for the zstd schema fallback. |
| `FERROSA_SSTABLE_FORMAT` (TOML `[storage] sstable_format`) | `bti` | `bti`, `fnf` | Data file format for tables whose schema names none. Set-but-empty is treated as unset; any other value refuses to start. |

Values outside their documented ranges, including unreadable environment
values, log at `ERROR` and use the corresponding default. These practical
ceilings keep per-poll work, thread counts, queue allocation, and digest buffers
bounded while allowing operators to tune within the supported range. The
configured compaction parallelism ceiling caps both auto-derived and explicit
worker/concurrency settings, while queue capacities remain bounded per worker.
Raising values trades more throughput headroom for greater memory and I/O pressure.
If Rayon cannot create the requested flush pool, initialization logs `ERROR` and
retries with one worker; if that also fails, engine initialization returns an
error instead of panicking.
The age-flush floor trades earlier WAL retention relief for the risk of creating
more small SSTables. Digest chunk size changes verification read granularity;
digest calculation and staged-output verification remain mandatory.

The compression codec knob trades CPU against on-disk size: a host with more CPU
than storage bandwidth can raise `FERROSA_SSTABLE_COMPRESSION` to `zstd` (and
`FERROSA_SSTABLE_ZSTD_LEVEL` with it) to write smaller SSTables and move fewer
bytes to object storage, at the cost of extra CPU per flush and per compaction
output. A per-table `compression.class` schema extension still wins over it; the
knob only supplies the default for tables that select none.

The per-table `compression.class` value is matched on its **last dotted
segment**, so a fully-qualified class name and its bare short form are
equivalent. Recognized names:

| `compression.class` | Codec |
|---|---|
| `LZ4Compressor`, `LZ4`, `lz4` | LZ4 |
| `ZstdCompressor`, `Zstd`, `zstd`, `ZSTD` | Zstd (level from `compression.compression_level`/`compression.level`, else `FERROSA_SSTABLE_ZSTD_LEVEL`) |
| `NoCompressor`, `NoopCompressor` | none |
| `SnappyCompressor` | Snappy (BTI only; a table set to `fnf` is refused by name) |
| `DeflateCompressor` | Deflate, zlib default level (BTI only, like Snappy) |
| empty, `none`, `null`, `false` | none |
| `compression.enabled` = `false`/`0` | none (checked first, wins over `compression.class`) |

`NoCompressor` is the class a Cassandra `ALTER TABLE ... WITH compression =
{...}` writes to turn compression off, so a table created uncompressed by a real
Cassandra client is read/written here uncompressed rather than failing with
`UnsupportedCompression`. Any other unrecognized name is still rejected loudly.

## Bound policy — no hard data caps

**Rule.** A bound that limits the SIZE OF DATA the engine accepts or returns,
where exceeding it either REFUSES (errors) or SILENTLY truncates / skips /
drops, is illegitimate. The only allowed bounds are (a) **streaming buffers**,
whose size is an externalized tunable and which SPILL to disk rather than
refuse, and (b) concurrency / retries / backoff / timeouts / clock skew / log
rotation / connection counts / channel capacity that applies backpressure / a
fixed chunk size in the middle of a stream — none of which can affect data
completeness.

The reference shape is the set-aside and write-set paths: a bounded resident
buffer whose overflow is written durably to disk and re-ingested automatically
(`replay_set_aside.rs`, `write_set_stage.rs`) — never refused, never truncated.

### Census

| Bound | Where | Exceeding it | Verdict |
|---|---|---|---|
| `MAX_ENTRY_SIZE` (1 MiB) + `OversizedEntryError` | `accord/oversized_entry.rs` | refused a serialized protocol entry | **REMOVED** — a dead refusal cap: `check_entry_size` had no call site outside its own file. The module and its A7.10 tests are deleted |
| `MAX_RECORD_LEN` (64 MiB) | `accord/framed_log.rs` | treated a longer record as a torn tail and dropped it | **REMOVED** — redundant with the file-length check `pos + len > bytes.len()`, which bounds allocation before it happens; red test `a_record_larger_than_the_old_reading_guard_is_recovered_not_dropped` |
| `MAX_FRAME_BYTES` (256 MiB) | `replay_set_aside.rs` | refused a longer frame as an "implausible frame length" | **REMOVED** — redundant with the remaining-bytes check, which bounds the read by the file; red test `a_frame_larger_than_the_old_guard_is_bounded_by_the_file_not_refused` |
| `MAX_DURABLE_CDC_PAGE_BYTES` single-event refusal | `commitlog/cdc.rs` | a single event over the byte budget returned `EventTooLarge`, permanently undeliverable | **FIXED** — the byte budget now bounds only how many events a page batches (backpressure); one oversized event is delivered alone in its own page. Red test `durable_cdc_page_delivers_an_event_larger_than_byte_budget` |
| `FERROSA_MAX_DEFERRED_REPLAY_MUTATIONS` (10000), `FERROSA_MAX_PENDING_REPLAY_WITHOUT_SCHEMA` | `engine.rs` | overflow is written to the set-aside file and re-ingested, not refused | **LEGITIMATE** — bounded resident buffer whose overflow SPILLS to disk; the ERROR is a log line, not a returned error |
| `MAX_DURABLE_CDC_PAGE_MUTATIONS` (128) | `commitlog/cdc.rs` | the page ends; the caller re-requests | **LEGITIMATE** — streaming page backpressure |
| `MAX_COMPACTION_CANDIDATES`, `MAX_COMBINE_ROUNDS` | `store.rs` | a batch takes fewer inputs / a round ends; the rest round | **LEGITIMATE** — work bounds |
| `MAX_CAS_RETRIES`, `MAX_CAS_ATTEMPTS`, `MAX_ATTEMPTS`, `MAX_BACKOFF` | `manifest.rs`, `lockfree.rs`, `upload/download.rs` | retry, then fail loud | **LEGITIMATE** — retries / backoff |
| upload in-flight / rate / idle-pool bounds | `upload/*` | requests queue | **LEGITIMATE** — concurrency / throttle |
| `runtime_tuning.rs` bound set | `runtime_tuning.rs` | an out-of-range value logs and uses the default | **LEGITIMATE** — parallelism / queue / backpressure / chunk / memory-budget knobs |
| `FERROSA_EVICTION_AUDIT_MAX_BYTES` | `eviction_audit.rs` | the oldest rotated segment is deleted | **LEGITIMATE** — log rotation on a diagnostics trail |

### Illegitimate caps NOT yet removed

These refuse or truncate DATA but each needs a streaming / spill replacement:
removing the bound alone would allow unbounded materialization and blow memory,
so they are deferred rather than removed unsafely. They are tracked here and in
[Roadmap](specs/roadmap.md).

| Bound | Where | Exceeding it | Needed replacement |
|---|---|---|---|
| `DEFAULT_MAX_BYTES` | `schema_snapshot.rs` | a schema-snapshot persist/load is REFUSED | externalize the bound and stream the registry document |
| `MAX_RECORD_BYTES` | `eviction_audit.rs` | one audit record is REFUSED (that pass is lost) | drop the per-record cap; the ring already bounds the total |
| RRD ring memory budget | `timeseries/aggregator.rs` | a rollup ring is SKIPPED when the budget is exhausted | spill rollups to disk instead of skipping the ring |
| u32 staging bounds | `write_set_spill.rs`, `external_sort.rs` | a payload above 4 GiB is REFUSED | a `u64` length prefix in the spill format |

## Point-read early exit

`read_limited_rows` on a table with no clustering and no static columns does
not read every SSTable that holds the key. SSTables are visited newest-first
by the maximum timestamp their writer recorded
(`ferrosa_sstable::statistics::WriteTimeBounds`), and an SSTable is skipped
without being opened when the sources already read (memtable, flushing
memtables, SSTables) hold a primary-key liveness and a simple cell for every
column that are strictly newer than everything in it, and it holds no row or
partition deletion they do not supersede. The result equals the full merge;
`early_exit_read_equals_full_merge_read` checks that on random histories.

- Not covered, and read in full as before: clustered tables, tables with
  static columns, collections, UDTs, counters, rows written only by UPDATE,
  deleted keys, resumed (`_from`) and projection reads, and SSTables written
  before the bounds existed (until compaction rewrites them).
- A quarantined generation over the key still fails the read. An SSTable that
  is skipped is not opened, so it cannot fail the read.
- `FERROSA_POINT_READ_EARLY_EXIT=0` (or `false`, `off`) disables it for the
  process; `TableStore::set_point_read_early_exit` for one store.
- Metrics: `ferrosa_storage_read_limited_rows_sstable_skipped_by_timestamp_total`,
  `ferrosa_storage_read_limited_rows_sstable_unbounded_total`,
  `ferrosa_storage_read_limited_rows_early_exit_ineligible_total`.
- Bench: `PATH_HANDOFF_OVERWRITE_DEPTH=1 cargo bench -p ferrosa-storage --bench path_handoff`.

Invariants and the proof: [specs/point-read-early-exit.md](specs/point-read-early-exit.md).

## Bench: a request crossing runtimes

`benches/runtime_hop.rs` prices a request leaving the runtime it arrived on, the
hop a client write makes from `cql-rt` to the `data-rt` lane actors. Per request
it runs a small fixed unit of work (FNV-1a over 256 bytes) inline, or spawns it
on a second multi-thread runtime and awaits a oneshot reply; the third case
sizes both runtimes to `6 × cores` workers in all (the lab's 26 workers on 4
vCPU), and `inline_oversubscribed` is its control. `path_handoff` prices the
worker-to-blocking-pool hop and is not repeated here.

```bash
cargo bench -p ferrosa-storage --bench runtime_hop                       # criterion
RUNTIME_HOP_CPU=1 RUNTIME_HOP_CORES=4 cargo bench -p ferrosa-storage --bench runtime_hop  # CPU/op
```

`RUNTIME_HOP_CORES` sizes the runtimes only; it does not restrict the CPUs the
process may use, so on a large machine the oversubscribed case measures extra
workers, not a CPU shortage.

## Read spans are DEBUG

`read_limited_rows` (`storage.read`), `read_clustering_row` and
`read_clustering_rows_batch` run once per request, so their tracing spans open at
DEBUG. At INFO, which nodes run at, the read span cost 4.5% of node CPU at
saturation: a registry span per read, the `TableId` formatted for the fmt layer,
and a Sentry transaction. `read_span_level_tests` pins both sides: no span at
INFO, all three at DEBUG.

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, position
- [Data flow](specs/data-flow.md) — write path and read path (mermaid)
- [Point-read early exit](specs/point-read-early-exit.md) — when a point read
  stops before reading every SSTable, the invariants, what is excluded
- [FMEA / known issues](specs/fmea.md) — failure modes ranked by RPN
- [Roadmap](specs/roadmap.md) — Now / Next / Later

### Pump wiring acceptance (T-045)

File-backed sharded flushes stream each shard through the aligned pump into an owned staging directory, retain only component manifests, and publish the complete reader set in one view update. Guards remove unfinished staging after workers join. Wiring acceptance covers compressed/plain flush, compaction, restart, runtime pump settings, exact component bytes, and digest readback.

Internal flush and compaction writers defer component sync to the
`FileFlushTarget` staged handoff. The target syncs every staged component,
(with `publish_readback` on) verifies digests and structure and applies the
buffered cache hint after readback, then promotes files and syncs the directory. Standalone SSTable callers keep
the normal durable finish path.

Shard workers collect moved component manifests directly into the fallible output vector; there is no intermediate vector of per-shard results.

### Backpressure verification (T-041)

Real engine tests gate flush/compaction output and digest readback by unique
temporary directory. They assert active-memtable admission reaches a plateau,
rejections do not grow it, accepted rows remain readable, a released flush can
complete while compaction stays gated, and WAL/input retirement waits for digest
verification. Shutdown cancellation is observed before releasing the controlled
device call; no cancelled output replaces the live inputs. This explicitly
accounts for the fact that cancellation cannot interrupt an arbitrary syscall.

`FERROSA_COMPACTION_READAHEAD_BYTES` defaults to 1 MiB, accepts 1 byte through
256 MiB, and rounds to a 4096-byte block. Invalid values log ERROR and use the
default; changed alignment logs configured/effective values at WARN. No startup
failure is introduced for a malformed value.

Compaction retires local inputs through durable `.retired-<generation>` renames.
Flat layouts hide Data.db first and include secondary, full-text and vector
sidecars; generation directories move atomically. Failures emit WARN, increment
`ferrosa_storage_compaction_retire_failures_total`, and retain the replacement
intent so startup reconciliation can retry. Component names stream from the
directory without collecting file contents or a component inventory.

Completed compactions wait on the bounded result sender together with cancellation
and shutdown channels. Cancellation while that queue is full wakes the worker
without a sleep interval, removes its unpromoted staging components and releases
input claims. Result accounting increments before publication so an immediate
consumer cannot underflow the pending-result counter.

When write admission observes the disk reserve exhausted, the executor cancels
the registered task with the largest total input size. One disk-pressure
cancellation remains outstanding until that task releases its claim, preventing
a burst of rejected writes from cancelling all tasks. Admission stays closed
until the existing free-space check observes recovery. The cancellation registry
now keeps one record per task instead of duplicating its token for every input.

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

Operator stop requests use `CancelReason::Operator` under the task registry lock.
They select all current tasks or one registered table, preserve the first recorded
cancellation reason, and leave admission enabled. Counts describe the registry at
request time; the caller does not wait for finalization or promise reclaimed disk.

### Compaction digest-failure retry

Output digest or verification failures retry with exponential backoff, starting
at 1 s and capped at 60 s by default. Configure
`FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS` (1–60,000 ms; default 1,000) and
`FERROSA_COMPACTION_RETRY_BACKOFF_MAX_MS` (1–600,000 ms; default 60,000).
Out-of-range values are clamped with a WARN; invalid integers use the default
with an ERROR. If the maximum is below the initial delay, it is raised to the
initial delay with a WARN.

After three consecutive failures for a table, compaction pauses by default.
`FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT` sets the pause threshold (1–100;
default 3; invalid values use the default). The in-memory pause clears on
restart, or an operator can call
`StorageEngine::resume_table_compactions_after_digest_failures(table_id)` to
clear the pause and retry streak; the next failure starts at the initial delay.

## jsonb (T-150)

`external_sort` payload accounting counts the canonical jsonb bytes (T-150); a document-sized value never accounts as 0.

## Compaction allocation contract (2026-10-23)

The merge and decode buffers belong to each worker. Sequential `scan_iter`
bypasses shared compressed/CRC chunk-cache mutexes; output verification fully
decodes rows into reusable storage and still rejects truncation and checksum
failures. Existing admission, reader-pool, I/O and publication synchronization
remain; this is not a claim that the entire storage engine is lock-free.

Modern clustered input heads retain cell metadata and bounds-checked logical
value offsets. Ordinary losing values are never owned; selected values fill
reusable output storage.
Equal-timestamp value ties use two reusable comparison buffers. Every skipped
range still validates its chunks and length. This bounds payload memory by the
output row and comparison buffers, plus per-input metadata/chunk/read-ahead
buffers. It does not claim constant memory for arbitrarily wide individual rows
or zero copying. Static rows remain owned while partition headers reconcile,
so the worst-case bound also includes static-row width times fan-in.
Legacy rewrites keep owned row heads and sort through bounded spill buffers
(4 MiB plus one row), rather than collecting complete partitions. Output index,
Bloom and validation metadata remain; whole-task heap can vary with workload.
No runtime dependency was added.

`tests/compaction_alloc.rs` guards retained reconciliation vectors and allocation-
free collection protection. `examples/compaction_allocation_probe.rs` exercises
the public executor with allocation counts, allocated bytes, peak live heap,
exact row/cell assertions, BTI point lookups and optional measured budgets.
The reproducible Fly runner and evidence contract are in
`../deploy/fly-compaction-probe/README.md`.

### Cell payload boundary

Cell payloads use `CellBytes`; merge metadata stays independently owned.
Compaction and SSTable reads use caller-owned mutable scratch before publishing
immutable payloads. Commit-log and spill encodings retain their byte sequences.

Published cell bytes are shared across row copies. Readers recover only unique
scratch capacity; retained older payloads remain immutable. Memory estimates
charge the full retained backing and a conservative shared-owner allowance.


Schema rotations build index sidecars in the frozen rows' column layout. Target
index definitions are mapped by column name once per schema change; unchanged
postings are reused, and columns absent from old rows produce no entries. Ordinary
flushes borrow the existing catalog. This preserves indexed reads when ALTER adds
a column that sorts before an indexed property, without copying the row batch.

## Bounded local transaction records

`apply_batch` / `BatchTxn::commit` now encode the complete resident mutation set
in one CRC-protected commit-log envelope and force fsync before memtable apply.
A torn envelope replays no prefix. The whole record must fit a fresh segment;
preflight rejection applies and logs nothing. Existing ordinary records remain
readable. This format uses a reserved internal keyspace marker and requires the
new reader; older binaries cannot recover these transaction records.

Replay expands a validated envelope into ordinary mutations with distinct,
ordered virtual positions inside its physical record. Per-table dirty positions
and CDC cursors use those positions, preserving checkpoints within a batch.
Live CDC emits each real mutation after durable apply, never the envelope.
Durable CDC retains the decoded envelope while paging its individual members. The separate
streaming `write_atomic_batch` path retains its existing per-mutation WAL format.
The storage primitive does not itself provide a cross-table read snapshot; the
Bolt caller supplies a graph query publication barrier. Fsync failure after
append has an uncertain durable outcome even though no memtable apply occurred.


### PostgreSQL table incarnation isolation (2026-10-26)

`PostgresMvccApplyObserver::acquire_postgres_apply` provides an owned lifecycle lease for the caller to retain through metadata preparation, atomic storage apply and publication. Production PostgreSQL observers validate every bound table UUID before returning a lease; all error paths release it by RAII. Storage continues to treat PostgreSQL metadata as opaque and adds no schema dependency. The default no-op hook preserves non-PostgreSQL/test observer compatibility; an observer protecting PostgreSQL incarnations must override it.


### Offline recovery admission (2026-10-26)

`StorageEngine::assert_table_recovery_complete(&TableId) -> ferrosa_common::Result<()>`
is the storage-owned admission check for offline migration of a registered,
quiesced local Direct table. Submit all pending mutations returned by `open` and
finish deferred registration/replay before checking. It rejects any observed
replay rejection, pending handoff/deferred/set-aside data, unreadable recovery
status, and detectable table or stale-WAL quarantine artifacts. It is not a
cluster fence: deployment must exclude old readers/writers and other nodes.

Rejected replay records one bounded atomic JSON summary per table under
`recovery-incomplete/`, outside lifecycle-managed SSTable directories. The summary
contains no row payload or event history; forensic rows remain in the existing
quarantine files. Recording precedes quarantine/checkpoint eligibility. Failed
recording or quarantine returns an error and preserves the original/relogged
frame; successful salvage can start the engine but cannot admit migration.
Explicit/deferred failures keep the failed item and unattempted suffix queued.
Incomplete tables do not advance WAL flush checkpoints, even after later valid
writes. Repeated replay/restart never clears the summary. No automatic clearing,
repair, or deletion is provided; this conservative retention can grow WAL disk
usage until an operator chooses an authoritative recovery procedure.

This contract covers recovery under this implementation plus observable older
pending/quarantine artifacts. It cannot certify data silently discarded by older
binaries with no remaining evidence; those datasets need an authoritative
checkpoint or reimport. Dependencies and dependents are unchanged; SPARQL can
use this public API without parsing storage files.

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
Resumable range-scan supervisors await scheduler admission directly through
`execute_scan`/`resume_scan`; carrier work remains on the bounded blocking pool.
Producer panics are delivered as stream errors.

### Group drop recovery transactions

`StorageEngine::unregister_tables` records the group's drop timestamps in one
bounded ledger transaction, marks its pending sweeps in a second transaction,
and clears those sweeps only after every physical removal succeeds. Timestamp
updates retain the maximum existing value. A physical failure returns an error
and retains the group's recovery intents; it does not acknowledge an unfinished
drop. The caller serializes schema recreation with the shared lifecycle writer.
Single-table unregister APIs retain their existing behavior and recovery format.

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

WAL readers reject future header versions before interpreting entries. The writer still emits the existing version; a future mutation generation requires a compatible reader rollout across WAL and Pair transport.

Deferred compaction uses canonical cell reconciliation for both current heads and duplicate-row batches, including equal-timestamp tombstones and TTL ties. Payload comparison retains the existing reusable buffers; metadata-determined losers do not fetch values.

### Checked store writer retirement

`TableStore::retire_checked(writer_deadline)` closes new row writes, propagates
rotation-barrier errors, then seals and drains admitted writers in the current
memtable. Late truncates are refused. A drain failure remains closed and returns
an error; a later retry can confirm completion after the existing writers leave.
Rows already held in the memtable remain readable. This does not flush those rows,
drain readers or compaction, or authorize replacing physical files. Recovery callers
must establish those separate boundaries before issuing an installed-content receipt.

### Unregister failure phases

`unregister_table_classified` distinguishes failed directory cleanup from failures
creating durable drop/sweep intents or retiring the writer. Only the cleanup
phase follows checked writer retirement and registry removal. The legacy
`unregister_table` surface still returns the original error. This phase result
does not certify reader drain, physical checkpoint adoption or recovery admission.

### Isolated physical checkpoint staging

`recovery_checkpoint::{stage_checkpoint, resume_checkpoint_stage}` copy an explicitly
bounded, versioned manifest into a separate fresh root. The first version supports
flat numeric-generation SSTable components under `sstables/<keyspace>.<table>/`.
Copies stream file bytes, verify length and SHA-256, sync promoted files and their
directories, and run the existing SSTable startup smoke validation. Resume requires
the same durable manifest identity and rechecks actual file contents; a persistent
exclusive writer lease prevents competing stage writers. Existing local data and
colliding destination files are preserved.

`VerifiedStagedCheckpoint` is evidence about the staged files only. The caller supplies
the anchor and table incarnation inventory; this API does not authenticate the peer,
prove the logical anchor, freeze donor writes, install files into a running engine,
or authorize leaving Raft quarantine. Live activation must separately drain owners
and reverify installed content. Changing staged files invalidates prior evidence.

### Immutable cache and observer snapshots

Reader-cache hits use published immutable maps and atomic recency. Acquisition
pins prevent eviction from racing a new active reader; the existing soft capacity
policy retains active readers. Cold insert/remove operations still serialize and
publish bounded maps. Old map/reader destruction occurs after releasing the
writer guard. In-flight cold opens can still race invalidation; callers must use
the storage generation protocol rather than treat cache removal as a cancellation.

Observer registration publishes immutable subscriber snapshots. Synchronous
callbacks and async inline fallback retain no registry read guard, so registration
can proceed during dispatch. Removal of synchronous consolidators retires shared
subscriber slots and waits for active dispatches to finish before returning;
captured older snapshots cannot activate retired slots. Async queues remain bounded
and full/closed queues retain the existing inline derivation behavior.

The memtable still uses its existing per-partition write lock. A reusable-node,
zero-allocation immutable replacement is not implemented by these cache changes.

Periodic commit-log writers now send coalesced notification tokens through a
capacity-one channel; pending counters retain the work, and pre-wait notifications
remain queued. Dirty-table tracking uses immutable map snapshots and per-entry
CAS. Conditional discard retires only the exact observed offset and removes only
that tracking identity, preserving a concurrent newer mark. Segment file/marker
and rotation synchronization remains; append/durability ordering is unchanged.

The append writer fence now covers dirty registration as well as entry bytes.
Rotation drains that fence before exposing a closed segment to reclamation, so a
different table's discard cannot erase a writer paused before registration.
Both mutation-envelope and single-row append paths have replay/value regressions.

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

An SSTable used to be read back whole before a flush or a compaction promoted
it. It is now published on what its writer already produced: a CRC32 for every
stored chunk and a digest of the whole `Data.db`, both computed from the bytes
in memory, plus the component-length check and an fsync of every component.
`FileFlushTarget::flush_files` reads nothing back. The stored bytes are
compared with those checksums later, by the first pass that reads the whole
file anyway.

**What is given up.** The read-back decoded the staged file through a second
code path, so it also caught a writer logic error in row framing. That check
no longer runs before promotion; the partition count the writer delegated is
still compared with the partition index. `[storage] publish_readback = true`
(`FERROSA_PUBLISH_READBACK`) restores the read-back for flush and compaction.
`FERROSA_COMPACTION_VERIFY_OUTPUT` selects the decode depth of that pass and
does nothing while read-back is off (a startup WARN says so).

**Node with an object store.** The upload is the verifying pass.
`UploadManager` feeds the `Data.db` bytes it reads for the PUT through
`ferrosa_sstable::stored_checksums::StoredChecksumVerifier` before they are
sent (per part for a multipart upload, and the digest before the upload is
completed). `Data.db` goes first. On a mismatch nothing of the generation is
uploaded (a multipart upload is aborted), the generation is quarantined, the
repair trigger is asked for its token range, and
`ferrosa_storage_upload_refused_corrupt_total` counts it. Until the verified
upload:

- the flush's commit-log position is not released (`upload_release::ReleaseLedger`;
  `engine/durability.rs`). It is released by the sync pass that saved the
  manifest listing every generation the flush was waiting on. A corrupt
  generation keeps its commit log, and a restart replays it;
- a compaction's inputs stay on disk. They are retired when the output's
  upload is confirmed, in `finalize_compactions` or in the sync pass that
  uploads it. Held inputs have left the view and are never uploaded. A
  restart retires them through the replacement record, as before;
- a table whose commit log is held is not flushed again for WAL pressure,
  since that would release no segment.

**Degraded mode.** The wait is bounded. The node behaves exactly like one with
no object store when either holds:

- the object store is down: `object_store_down_after_failures` (default 3)
  consecutive failed sync passes. A pass fails when the manifest cannot be
  loaded or saved or the store refuses an upload. A corrupt local file is not
  a store failure;
- the oldest SSTable still waiting for its upload is older than
  `upload_retention_cap_secs` (default 1800, 30 minutes).

On entering, held commit-log positions are released, held compaction inputs
are retired, new flushes release at once and the scrub starts. One WARN on
entering and one on leaving; `ferrosa_storage_object_store_degraded` is 1
meanwhile. Uploads keep being attempted, and the node leaves the mode when
they have caught up. Both settings fail startup when malformed.

**Node without an object store, and a degraded node.** The commit log is
released at the flush and inputs are retired at the swap, as before. The
background scrub (`scrub.rs`) is the verifying pass: it reads every live
SSTable through `DirectReadFile` (no page cache, so query-hot pages are not
evicted), checks every stored chunk and the digest, and is paced to
`scrub_rate_bytes_per_sec` (default 16 MiB/s; 0 disables). Measured from the
start of a pass it never reads more than `rate x elapsed` plus one 256 KiB
step, and a disk slower than the rate is not paused. A pass starts every
`scrub_interval_secs` (default 7 days). A mismatch quarantines the generation
(reads over its token range fail with the typed corrupt-SSTable error, so the
coordinator fails over) and asks the repair trigger for `[min_token,
max_token + 1)`. With a healthy object store the scrub is OFF unless
`scrub_with_object_store = true`.

The repair trigger is the `self_heal::RepairTrigger` port. The node binary
registers its `ClusterRepairTrigger` with `StorageEngine::set_repair_trigger`.
With none registered the quarantine still happens, an ERROR line says `NO
REPAIR TRIGGER REGISTERED`, and
`ferrosa_storage_scrub_repairs_unrouted_total` counts it.

Metrics: `ferrosa_storage_scrub_bytes_total`,
`_scrub_sstables_verified_total`, `_scrub_sstables_unverifiable_total`,
`_scrub_mismatches_total`, `_scrub_read_errors_total`,
`_scrub_full_passes_total`, `_scrub_repairs_requested_total`,
`_scrub_repairs_unrouted_total`, `_scrub_active`,
`_scrub_seconds_since_last_full_pass`; `ferrosa_storage_upload_verified_sstables_total`,
`_upload_verified_bytes_total`, `_upload_refused_corrupt_total`;
`ferrosa_storage_object_store_degraded`, `_object_store_degraded_entered_total`,
`_upload_pending_flushes`, `_upload_oldest_pending_seconds`,
`_commit_log_held_for_corrupt_sstable`, `_compaction_inputs_held_for_upload`,
`_upload_checksum_failures_total`.

Known limits: a commit log held for a corrupt SSTable is held until a restart
replays it or the generation leaves the view (t_0c4b359e); the inputs of a
compaction output that fails its checksum stay on disk but are not put back in
the view (t_3b942788); the ledger is in memory, so a restart starts healthy
and replays what was held, and a sync that settles between a compaction swap
and the ledger learning of it drops the wait on an input, with a WARN
(t_454dc4c4); a compaction output uploaded from memory (`SSTableBytes`)
verifies the uploaded bytes, not the local copy, which the scrub or a later
read covers.

## Whole-file read passes are counted (2026-12-10)

Before 2026-12-12 every `Data.db` was read whole three times in its life: once
to verify it before a flush promoted it, once as compaction input, and once
more as the verification of the compaction output it was merged into. The two
verification passes are gone by default (section above), so `flush_verify` and
`compaction_verify` stay at 0 unless `publish_readback` is on. SSTable output
is written with direct I/O, and compaction input is read with direct I/O by
default. The storage metrics text reports each pass:

- `ferrosa_storage_sstable_read_pass_bytes_total{purpose}`: stored bytes read.
- `ferrosa_storage_sstable_read_passes_total{purpose}`: passes completed.

`purpose` is `flush_verify`, `compaction_verify`, `compaction_input_direct`
(always a device read) or `compaction_input_cached`. Only completed passes
count: a refused publication or a cancelled merge adds nothing, so the totals
never overstate. `FileFlushTarget::verify_read_passes`/`verify_read_bytes` and
`ExecutedCompaction::read_passes` give the same figures for one target or one
task, for callers and tests that share the process with other work.
`benches/write_amplification.rs` prints them per payload byte beside
`/proc/self/io`.

### What the direct input scan fetches (2026-12-12)

`ferrosa_storage_compaction_scan_fetch_bytes_total{cause}` reports the device
bytes a direct compaction scan fetched: `window` (whole read-ahead windows),
`sparse` (reads around the window) and `discarded_prefetch` (windows fetched
and not used, a subset of `window`). `window` plus `sparse` above the
`compaction_input_direct` bytes is input fetched more than once.
`ExecutedCompaction::read_passes.input_fetch` carries the same per task.

The merge reads a row's metadata before its values. When the metadata ends in
the next compression chunk the value is back in the previous one, and the
cursor used to reload that chunk: a second decompression every time, and a
second device read whenever the window had moved on. The scan cursor now keeps
the previous verified chunk beside the current one (one more chunk of memory
per input), so the step back is a buffer swap.

An input whose reader is already open (the usual case for a freshly flushed
SSTable) is merged through that reader's resident-first cursor instead. Its
bytes are counted where they came from: chunks taken from memory under
`purpose="compaction_input_resident"` (no disk read; not part of device read
amplification), chunks loaded from the cursor's direct source under
`compaction_input_direct`, and that source's fetches under the same
`cause` labels. `read_passes.input_resident_bytes` carries the resident part
per task. The cursor also keeps the previous chunk, and reads consecutive cold
chunks through the read-ahead window; before 2026-12-12 it read each cold
chunk alone and fetched it again on every step back, and every input byte was
reported as a direct read wherever it came from.

## Memtable size is resident bytes (2026-12-12)

`Memtable::size_bytes` is compared with the flush threshold
(`FERROSA_FLUSH_THRESHOLD_BYTES`), the write backpressure limit and the
retained-memory metrics. It now charges what the memtable holds:

- per row: the `Arc<Row>` allocation, the clustering bytes, the cell buffer
  and each value's backing allocation, at reserved capacity;
- per partition: its own allocation, the key once (`retained_heap_bytes`: its
  bytes and shared owner; the map's key and the partition's are clones sharing
  them, t_7a1e2cc3), the `rows` buffer at reserved capacity, and the map
  entry (a skip-list node with its mean tower, or a B-tree slot at two-thirds
  fill).

Before this it charged the row struct, one cell slot and the value, and
nothing for a new partition, so a key-value table (12-byte key, 150-byte
value) was accounted at 350 bytes per row while holding 662. Measured against
a counting allocator the estimate is now within 0.5% for one-row partitions,
overwrites and wide partitions, on both backends;
`tests/memtable_accounting_tracks_resident_bytes.rs` holds it to 3%.

**This changes when a table flushes.** A threshold now means that many bytes
of memory: 64 MiB counted the old way held about 121 MiB. A key-value table
flushes after roughly half as many rows per configured byte as before.
Operators who set the threshold by observed flush volume should raise it.
Allocator size-class rounding is not included.

### Default limits (2026-12-12)

| Setting | Env / TOML `[storage]` | Default |
|---|---|---|
| Flush threshold | `FERROSA_FLUSH_THRESHOLD_BYTES` / `flush_threshold_bytes` | 128 MiB (`DEFAULT_FLUSH_THRESHOLD_BYTES`) |
| Write-refusal limit | `FERROSA_MEMTABLE_BACKPRESSURE_BYTES` / `memtable_backpressure_bytes` | `max(4 × flush threshold, 64 MiB)`: 512 MiB at the default |

The flush default was 64 MiB and the refusal limit 256 MiB. Counted the old
way those held about 121 MiB and 484 MiB, so the new defaults keep a node's
memtable memory where it was (flush 6% higher, refusal 6% higher) while the
numbers now state bytes held. Both are read by `resolve_memtable_limits`. A
value that is set but not a whole number of bytes is a startup error naming the
variable; before this change a malformed refusal limit fell back to the default
without a log line.

## Seeded automatic maintenance

The server attaches a scheduling policy using its validated persisted host ID,
including new, WAL-replay and restore startup paths. Set
`FERROSA_MAINTENANCE_JITTER_PERCENT` (0–100, default 10) to bound positive soft
flush-threshold offsets and routine timer phases. Optional
`FERROSA_MAINTENANCE_JITTER_SEED` is a run seed mixed with each node identity;
resolved seeds, timer offsets and per-table byte thresholds are logged. Zero
percent disables dispersion for controlled comparisons. Programmatic engine
users opt in through `with_maintenance_jitter`; existing config literals remain
compatible.

Thresholds are computed per table before writes and add no per-row hashing,
RNG, allocation or sleep. Jitter adds only available headroom below the hard
memory limit; hard memory/WAL pressure and explicit flush/durability APIs bypass
soft scheduling. Routine flush, compaction polling and schema-sync timers skip
missed ticks to avoid catch-up bursts; urgent polling keeps its cadence.
Compactions submitted immediately after a flush inherit its spread. This reduces
synchronized triggers, but does not guarantee nonoverlapping background work.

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

## Scored full-text search (2026-12-06)

`StorageEngine::fulltext_search_scored(table, index, query, limit)` returns
`(doc_key, BM25 score)` pairs ordered by score descending with a deterministic
doc-key tie-break. `fulltext_search` remains as the key-only compatibility
wrapper. Cross-source hits are deduplicated by doc key with the maximum score
before ordering/truncation. The key-only wrapper preserves the new order.

## Single-pass file publication validation

File-backed flushes sync staged components, independently validate the stored Data.db digest and enabled framing/decoding checks in one forward pass, then promote and sync the directory. The gate checks any writer-delegated partition count and matches the verification receipt to its reader. Staged component identities are checked again before promotion under the existing exclusive generation-namespace ownership contract. Failed validation is quarantined.

Compaction's optional full row/partition count verification runs inside that pre-promotion pass, with its cancellation checks, rather than rereading the output after promotion. Disabling the optional full decode retains mandatory digest and framing verification. Parsed metadata moves to the returned reader after the controlled rename; independent validation does not warm its shared point-read chunks. WAL synchronization, acknowledgment and cache-budget policies are unchanged.

## Data file format per table: `bti` or `fnf` (2026-12-12)

New SSTables of a table are written in the format `write_options_for_schema`
resolves (`engine.rs`, `sstable_format_for_schema`):

1. the table's `sstable_format` extension (`'bti'` or `'fnf'`), set by
   `CREATE TABLE` / `ALTER TABLE ... WITH sstable_format`;
2. otherwise the node's default, `FERROSA_SSTABLE_FORMAT` or
   `[storage] sstable_format` in the config file;
3. otherwise BTI.

A value that names no format is an error at flush and at compaction; the
table does not fall back to another format. Flush reads the format from the
schema captured at the memtable swap, so an `ALTER` applies from the next
flush. Compaction reads it from the task's schema, so a table switched to
`fnf` converges to `fnf` as it compacts, and one switched back to `bti`
converges to BTI (the export path). A table can hold files of both formats at
once: the reader tells them apart by the file's first eight bytes.

`fnf` is version 1 and a preview (`ferrosa-sstable/README.md`, "`fnf` data
files"). What that means for this crate:

- An `fnf` generation has the same component set as an uncompressed BTI one
  (`Data.db`, `Partitions.db`, `Rows.db`, `Filter.db`, `Statistics.db`,
  `Digest.crc32`, `CRC.db`, `TOC.txt`; no `CompressionInfo.db`). Upload,
  manifest, eviction, rehydration and digest checks treat it as any other
  generation.
- The table's compression codec applies to `fnf` files (per frame). Decoded
  slots live in the resident chunk cache, so cached point reads complete
  inline (`engine/inline_read`) as for BTI. `fnf` flushes are not written
  through: a new file's slots load on first read.
- A cut or damaged `fnf` file is refused at open and handled as a cut BTI
  file is (excluded at startup, quarantined, re-fetched by self-heal).
- **The whole storage suite passes with `FERROSA_SSTABLE_FORMAT=fnf`** (2,422
  tests). Three test groups name `sstable_format = 'bti'` because they assert
  BTI's own components, byte-for-byte reproducible files, or which pages a
  BTI open leaves uncached.
- The cluster feature gate is in the CQL layer: `CREATE`/`ALTER` to `'fnf'`
  is refused unless every other node advertises `CAP_FNF_READ`.
- **The node default is gated too** (`fnf_gate`). A default of `fnf` applies
  to a table that names no format only while every other node is known to
  read `fnf`. Until then the table is written as BTI, and the node logs the
  change in both directions. The engine does not know the cluster: the node
  binary reports into `fnf_gate::process_gate()` every two seconds
  (`ferrosa_cql::fnf_gate`). A node with seeds starts with the gate closed,
  before the engine opens, so files written during commit log replay are
  BTI. A node with no seeds starts with it open. Not covered: a node with no
  seeds that later gains a peer of an older build writes `fnf` until the
  next two-second check.

End to end on real node processes: `ferrosa/tests/fnf_end_to_end_process.rs`.

Tests: `engine::tests::an_fnf_table_flushes_compacts_restarts_and_reads_back`,
`changing_a_table_between_bti_and_fnf_keeps_every_row`,
`write_options_take_the_data_file_format_from_the_table_then_the_node`,
`runtime_tuning::tests::sstable_format_setting_names_bti_or_fnf_and_refuses_anything_else`.
## Projected scans judge visibility on the whole row (t_f78d3899)

`range_iter_projected` and `range_iter_projected_fragmented` return SSTable rows
whose unwanted cells keep their liveness with empty values (see ferrosa-sstable),
so a row kept alive only by an unread cell is returned, exactly as `range_iter`
returns it. Evidence: `tests/projected_visibility.rs`.

### HNSW similarity

A vector index records its similarity in the schema option `similarity_function`.
Values `euclidean`, `cosine` and `dot_product` rank by L2, cosine distance
and negative inner product respectively. An omitted option retains the L2
default. Quantized IVF accepts only L2. Rebuild legacy indexes created with a
non-L2 option on versions that always built L2 sidecars before querying them.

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

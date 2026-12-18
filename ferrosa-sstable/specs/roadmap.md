---
crate: ferrosa-sstable
doc: roadmap
last_updated: 2026-12-15
---

# ferrosa-sstable — Roadmap

Sourced from in-code deferral notes (`data.rs`, `writer.rs`), the FMEA gaps
([fmea.md](fmea.md)), the existing topic spec, and the dependency/usage review.

## Now (highest value)

- **Close the range-tombstone gap (FMEA ST-2).** The reader silently skips range
  tombstone markers and the writer never emits them, so range deletes are
  invisible through BTI. Either implement encode/decode for range tombstone
  markers, or add a **fail-loud guard** so the engine cannot route a range
  delete through this path undetected. Highest-RPN correctness item.
- **Assert token order at the writer boundary (FMEA ST-9).** `add_partition`
  documents but does not enforce its token-order precondition. Add a
  debug-assert (or cheap monotonic-key check) so out-of-order input fails loudly
  in tests instead of producing a silently corrupt trie.

## Next

- **Lock a flush's index pages as they are written (FMEA ST-27).** Lock-ahead
  is removed; a flush's index could be admitted page by page with eviction, as
  its data chunks now are, so the first reads of fresh data do not hop.
- **Write `fnf` files through the chunk cache (FMEA ST-28).** Only BTI data
  chunks are written through today.

- **Complex-column support (FMEA ST-3).** Implement collections / UDT / tuple /
  frozen cell encode+decode in the Data.db codec, or surface unsupported complex
  columns as an explicit error to any consuming crate that needs them.
- **Walk Cassandra's row-index trie for clustering seeks.** Point reads of
  row-indexed Cassandra partitions landed 2026-12-15 (t_de515fd2:
  `RowIndexFormat::Cassandra`). `get_clustering_row`,
  `get_partition_limited_rows_from` and `read_admitted_partition_range` still scan a Cassandra partition from its
  start: its trie maps block separators to blocks (payload: block offset plus
  an optional open-marker deletion flag), so seeking needs a floor lookup and
  that payload decoder, not ferrosa's exact row lookup (forge t_e6e98962).
- **Prove Cassandra reads ferrosa's Snappy / Deflate files.** Both codecs are
  read and written as of 2026-12-15, checked against independent decoders.
  Loading a ferrosa-written Snappy and Deflate SSTable into Cassandra 5.0
  (`sstabledump` or `nodetool import`) would close the loop.
- **`Lz4` chunk compression cannot reach zero allocations (T-036 finding).**
  `compress_into`'s `Lz4` arm calls `lz4_flex::block::compress_into`, which
  allocates a fresh boxed match-finding hash table every call — the pinned
  `lz4_flex = "0.11"` exposes no reusable-state entry point (the private
  `compress_internal`/`HashTable` types would need to be reused, and aren't
  `pub`). `None` and `Zstd` are zero-allocation after warm-up
  (`tests/compress_into_alloc.rs`); `Lz4` is a bounded, constant one
  allocation per call. Now that T-038's `ChunkCompressor` is in place, revisit
  when upgrading `lz4_flex` or exposing a reusable
  hash table, would close the gap) — low priority since it's a bounded,
  non-scaling cost, not a leak.
- **Bound chunk_length loaded from CompressionInfo.db.**
  The value is currently checked for being greater than zero, but
  does not have an independent maximum. The reader can therefore
  allocate a large buffer based on corrupt metadata. The bounded
  decompress fix does not address this remaining issue.
- **Bloom filter sizing.** `SSTableWriter::new` sizes the bloom filter for a
  fixed 10 000-key default with a "production would resize" note. Make the size
  derive from the actual partition count (builder pattern or post-hoc resize) so
  the FP rate holds for large tables.

## Later

- **Big-format (legacy `*-big-*`) read support.** Out of scope today (ADR-004,
  BTI-only). Revisit only if importing legacy Cassandra Big-format SSTables
  becomes a requirement; until then `open` fails loudly on Big format rather
  than misreading.
- **Broaden salvage coverage.** Extend `salvage` / `SalvageStats` with
  index-corruption recovery (today it relies on the partition-index walk for
  boundaries) so a damaged Partitions.db can still be partially recovered.

## Non-goals

- Async / S3 I/O — lives in `ferrosa-storage` behind the `ReadAt`/`WriteAt`
  traits; this crate stays synchronous and runtime-free.
- CQL planning, schema DDL, or cluster routing — belong to the calling crates.

## Component output milestone (T-040)

All component file writes now use the pump, including metadata and buffered
output from a memory writer. Byte parity is checked for every component across
both output modes and all supported compression codecs. T-081 now streams
partition/row trie nodes and CRC words, reuses row-trie scratch and emits Bloom
words without a duplicate serialized bitset. Remaining strict allocation work:
Rayon external-job injection. T-081 initializes cached Crossbeam wait storage
at open and uses one-slot abort channels solely for disconnection; unchanged
RE5 and pump allocation gates pass. No allocation allowances were added.

T-081 allocator attribution: the unchanged LZ4 and Zstd strict gates each
observe one 1,520-byte allocation across 1,000 measured partitions after 64
warm-up partitions. The allocation stack is `crossbeam_deque::Injector<JobRef>`
through `rayon_core::ThreadPool::install` from `ChunkCompressor::flush_batch`.
It belongs to external job injection, not component serialization. Scheduling
is a separate follow-up; neither strict gate is relaxed in T-081.

Test-support pump hooks are scoped by output directory and wrap each real sink
once at open. Integration tests can record effective segment/depth/mode or inject
backpressure without process environment changes; guards unregister on drop.
Production builds do not include the hook registry or its locks.

The pump also backs file-backed flush and compaction output (T-045). Storage
recomputes `Digest.crc32` from staged `Data.db` bytes before publication; this
check is unconditional and independent of the optional compaction row/partition
count walk. The local `AbortSignal`/`NeverAbort` shim remains in use on this
branch and is not yet replaced by `ferrosa_common::CancelToken` (T-021).

### Pump wiring acceptance (T-045)

Fixed component labels count pump opens by I/O mode, successful physical bytes (including padding), and sink write requests. The counters use atomics and resolve labels once per file; no per-write allocation or registry lock is added. Scoped test traces preserve real file I/O and detect known legacy component-write routes.

T-041 backpressure tests cover component byte parity, codec/sink independence,
ring bounds, real read-ahead pull bounds, fault propagation and a minute stall.
Reproduce physical-write memory/throughput observations with the
`backpressure_memory` integration target in package `ferrosa-sstable`, feature
`test-support`, and harness flag `--nocapture`.
The `BACKPRESSURE_MEASUREMENT` record reports four 15-second live-heap/RSS samples,
then identical 64 MiB ungated/resumed workloads (first three segments excluded
from throughput timing). This is a measured local comparison, not an engine
throughput SLA or Linux cache/cgroup acceptance claim. Linux `dm-delay` E1–E3
still requires the live infrastructure run with dirty-page and cgroup evidence.


Local macOS arm64 debug observation, 2026-09-27, T-041 worktree based on
`6a8c6a69` plus the scoped-hook prerequisite: after a 60-second closed gate,
live allocated bytes were `[3161094, 3161094, 3161094, 3161094]`; RSS KiB was
`[9216, 9248, 9248, 9248]`. The same pump/file workload measured 1321.409 MiB/s
ungated and 1538.203 MiB/s after release (ratio 1.164). The report can be saved
with `FERROSA_BACKPRESSURE_REPORT`; otherwise it goes to the platform temp dir.
This is **not** an old-writer versus new-writer benchmark. It demonstrates this
local pump's bounded stall and recovery; it does not establish a historical
speedup or production throughput SLA. Keep identical fixtures, codec, build
profile, segment/depth settings and filesystem for a historical comparison.

### Completed: reusable sequential compaction buffers (2026-10-23)

Added caller-owned row decode, bounded `decompress_into`, task-local scan
buffers and incremental staged partition writing. Cache-backed point reads and
the owned writer API retain their contracts. The uniform scan guard permits
only constant warm-up/growth overhead across 896 additional rows for None, LZ4
and Zstd, simple and complex columns.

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

### Completed: bounded decompression (2026-11-15)

Updated `Compression::decompress(data, uncompressed_len)` to enforce
the caller-provided output bound by delegating to `decompress_into`.
Previously, the function ignored `uncompressed_len` and could return
more bytes than the caller allowed. Regression tests now verify
oversized-output rejection for None, Lz4, and Zstd.
The change does not resolve the full Lean `Storage.Streaming` S3
obligation because `decompress` still allocates and returns a new
`Vec<u8>`. It also does not introduce a process-wide allocation
budget.

## Index memory ownership (2026-12-04)

Implemented: half-effective-memory index defaults, explicit byte overrides, bounded immutable small-index buffers, and borrowed index slices. Next: benchmark cold/warm lookups, faults and memory under concurrent flush/compaction; no end-to-end speedup is implied by the implementation alone.

## Locked resident mapped index pages (2026-12-14)

Implemented: lock-on-mark resident-page bitmap so a mapped index read whose
pages a blocking read locked runs inline (README "Resident mapped index pages
read inline"). Next: a lab run with `LimitMEMLOCK` raised, comparing
`ferrosa_coordinator_local_read_handoffs_total{reason="index_mapped"}` and the
context-switch share against lab-735c-20261214.

Implemented (2026-12-14): unlock-on-cold under budget pressure (CLOCK over an
access bitmap, drained with `read_scope::quiesce`; FMEA ST-26). Next: in that
lab run, read `ferrosa_sstable_index_page_unlocked_total{reason="budget"}`
and `..._unlock_drain_timeouts_total` (should stay 0), and measure the
scope-entry `SeqCst` store against the inline microbench on x86.

Implemented (2026-12-14, t_bdad08a4): `index_mapped` refusals counted by cause
(FMEA ST-27). The lock-ahead of a new generation's whole index that shipped with
it was removed on 2026-12-16 (ST-28): it assumed the index fits. Next: in the
next lab run, read `ferrosa_sstable_index_mapped_refusals_total{cause}`; the
`cold_mapping` share is the cost of locking on first read.

## Point-read optimization validation

Borrowed trie traversal and reusable immutable cache headers are implemented.
Next: validate direct-mapped collision/miss behavior and admission bypass under
the matched mixed read/write lab workload, with p99 and background compaction
profiles. Criterion timing and allocation tests are component evidence only.

## Native data cache validation (2026-12-05)

Implemented: shared immutable native chunk arena, half-effective-memory default,
explicit byte override, pinned byte accounting, size-class pressure eviction,
reader-close invalidation, borrowed scalar chunk slices and cache metrics.
Next: validate the actual warmed data-cache hit rate, process storage reads, p99,
CPU/RSS and flush/compaction interaction in the matched lab workload. Resolve
same-path descriptor replacement identity before claiming repair/reopen isolation.
Merged-partition row caching and counter semantics remain separate work.

### Trie-addressed native cache candidate

Implemented locally: reader-local sparse radix hit directory, budgeted nodes and
entry metadata, cold BTreeMap eviction index, 2 MiB-aligned Unix mappings and Linux
huge-page advice. Warm-hit allocation and pointer-identity tests, concurrent radix
growth, budget pressure and retirement tests accompany the change. Next: matched
Linux end-to-end run with backing-page verification, retained OS/network/profiling
metrics and final cache counters. No new database speedup is claimed from the
local microbenchmark. Disk-cache extent/layout changes remain separate work.

## `fnf` native format (2026-12-11)

Plan: `specs/proposed/fnf-format/project-plan.md`.

Done (2026-12-12): the framing layer, and version 1 of the data file: the
writer and reader produce and read `fnf` when a table selects it, with the BTI
partition encoding inside the frames and a slot directory for positions. A
table can be created as `fnf`, altered between `fnf` and `bti`, flushed,
compacted and reopened.

Next, in order of what a user of version 1 will feel first:

Done since: frame bodies compressed with the table's codec; decoded slots
in the resident chunk cache and on the inline read path; the cluster feature
gate for the table option and for the node default; end-to-end tests on
real node processes, single node and three nodes at replication factor three.

1. Run the paths not yet exercised with `fnf`: a real S3-compatible store,
   a node bootstrapping into a cluster that already holds `fnf` files,
   repair, snapshots and PITR, the remote index builder (t_339e6c0f).
   Readers outside the cluster are not gated (t_ac228e4d).
2. A salvage tool, and a windowed scan over `ReadAt` with a resync budget
   (FNF-6, FNF-7; t_42b6a92d, t_91c7c2dd).
3. One-pass `verify_integrity` (t_bbdead52); no `CRC.db` for `fnf`
   (t_f9ab0ae7).
4. The record body of ADR-022 (t_4c3d3270), which changes what a frame holds
   and so needs format version 2.

Not started: ranged reads against object storage, index components,
encryption, integrity evidence. `fnf` stays opt-in per table; BTI is the
default.

### Open work on the task board (2026-12-12)

Every open item for `fnf`, by forge task id. "Close on merge" means PR #735
does the work and the task is closed when it merges.

Version 1, built and running:

| Task | What is left |
|------|--------------|
| t_339e6c0f | Not run with `fnf`: MinIO/S3 evict and rehydrate, a node bootstrapping into a cluster that holds `fnf` files, repair, snapshots and PITR, the remote index builder (it downloads `CompressionInfo.db`, which `fnf` does not have), the `ferrosa-ctl` SSTable tools |
| t_ac228e4d | Gate gaps: readers outside the cluster (older binary on the same data, the index builder); an older-build node that joins after `fnf` files exist; a node with no seeds that gains an older-build peer writes `fnf` for up to two seconds; `FERROSA_EXPECTED_CLUSTER_SIZE` without seeds does not close the gate at startup. Also the version and compatibility policy |
| t_d7d2286b | `DESCRIBE TABLE` and `system_schema` do not print `sstable_format` |
| t_bbdead52 | `verify_integrity` reads the file twice |
| t_f9ab0ae7 | `CRC.db` is written for `fnf` and never read |
| t_298cde44 | One function for component names (format choice is done) |
| t_b47c6792 | Per-component sizes in the file and the manifest (file id is done) |
| t_42b6a92d | Salvage tool for a file with no footer or damage mid-file |
| t_91c7c2dd | Scan over `ReadAt` in bounded windows with a resync budget |
| t_e2c2fa91, t_57c62868, t_0b133aa6 | Compression, resident cache, bounded frames: close on merge |

Found while testing `fnf`, not `fnf` defects:

| Task | What |
|------|------|
| t_5615f746 | Range-stream reply dropped while a lane reconnects: fixed in PR #735, close on merge |
| t_02a1c01d | Coalescing test raced its two joiners: fixed in PR #735, close on merge |
| t_7ec94ce3 | Readiness test: fixed on the base branch, close |
| t_5ae1cb0a | A restarted node of a three-node cluster pushes a pair schema sync and waits 10 s on a refused reply |
| t_8b71f1ff | Commit log test failed once in PR CI; not investigated |
| t_d9c811ff | The base branch conflicts with `main` in four files |

Design of the rest of ADR-022, not started in code:

| Task | What |
|------|------|
| t_7c44b0eb | Decide open decisions O1 to O10, then compile the project plan |
| t_baa8ecf3 | Resolve the ADR's internal inconsistencies before acceptance |
| t_4c3d3270 | The record body inside frames (format version 2) |
| t_d334f067 | `Columns.db` value storage for object-storage scans |
| t_770d3410 | Covering reads must respect shadowing, tombstones and TTL |
| t_9eb6701b, t_41c6dcbd | Index memory model without mmap; whether full-text, vector and geo artifacts adopt `fnf` rules |
| t_5c9ab18c, t_3c26dab4, t_0d0e7d32, t_6819d7f4 | Multi-TB uploads: streamed resumable multipart, checkpointing, bounded part buffer, orphan sweep |
| t_dc14de17 | Remove full-generation rehydration as a requirement |
| t_8446d8af | Measure defaults for the S3 tunables |
| t_5eed63c7 | Scrub for multi-terabyte objects |
| t_51118af2, t_e6992f28, t_9c2e3b24, t_fc9c461a, t_534c5f3d, t_99caf3b4, t_1f44b350, t_a02e0435 | Encryption at rest: other artifacts, key lifecycle, authenticated header and manifest, index builds inside the trust boundary, key material in memory, small-record mode, ML-KEM on connections, dbaas fork and tenant model |
| t_01b80b90 | `ferrosa-ctl verify` and signed checkpoints |
| t_06bd89c2, t_a2ae2068 | Lean specs for ranged reads and encryption; regenerate the stale theorem register |

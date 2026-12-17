---
crate: ferrosa-sstable
status: implemented
last_updated: 2026-12-15
executive_summary: >
  The Cassandra-compatible BTI (Big Trie-Indexed) SSTable reader and writer —
  the engine's on-disk data layer. Reads and writes the 8-component BTI format
  over synchronous, backing-store-agnostic ReadAt/WriteAt positional I/O traits,
  with trie-indexed partition/row indexes, delta-encoded rows, LZ4/Zstd
  compression (plus Cassandra Snappy/Deflate in BTI files), a Cassandra-compatible bloom filter, and source checksums
  (Digest.crc32 for every table, CRC.db for uncompressed tables, T-011). BTI
  only; legacy Big-format reading, range tombstones, and complex columns are
  out of scope.
---

# ferrosa-sstable — Architecture Overview

## Purpose & boundary

`ferrosa-sstable` is the **on-disk format layer** of the storage engine. It is
the single place that understands the byte layout of a BTI SSTable: the trie
indexes, the delta-encoded Data.db rows, the compression chunk framing, the
bloom filter, and the Statistics.db serialization header.

Its boundary is narrow and downward-facing. It depends only on
`ferrosa-common` for the shared key/value/hash types and produces/consumes the
format-specific shapes (`Partition`, `Row`, `LivenessInfo`, `DeletionTime`)
defined in its own `types` module. It knows nothing about CQL planning, schema
DDL, cluster routing, or transports — those live in the crates that call it.

All I/O is **synchronous** and flows through the `ReadAt`/`WriteAt` traits, so
the identical reader/writer code runs over a local file or an S3 object. The
async/S3 wrapper (`S3ReadAt`) deliberately lives one layer up in
`ferrosa-storage`, keeping this crate runtime-free.

## Format scope (what BTI-only means)

| Capability | Status |
|------------|--------|
| BTI write (all 8 components) | Implemented |
| BTI read (point + streaming) | Implemented |
| Legacy Big format (`*-big-*`) read | **Out of scope** (deferred, ADR-004) |
| Range tombstone markers | **Deferred** — writer does not emit, reader skips |
| Complex columns (collections/UDT/tuple/frozen) | **Deferred** in Data.db codec |
| Compression | None / LZ4 / Zstd / Snappy / Deflate, read and written. `fnf` frames carry only LZ4 / Zstd and refuse the other two. Cassandra compaction output's trailing empty chunk is accepted and never read |
| Point lookup of a Cassandra partition with a `Rows.db` row index | Implemented (t_de515fd2) — Rows.db entries are decoded in ferrosa's fixed-width layout or Cassandra's vint `TrieIndexEntry`, chosen per SSTable from StatsMetadata (`row_index_format`). Clustering seeks in a Cassandra file scan from the partition start; its separator trie is not walked |
| Source checksums (Digest.crc32, CRC.db) | Implemented (T-011) — writer always computes, reader verification is opt-in via `load_digest`/`load_crc_table` |

## Module map

| Module | LoC (approx) | Responsibility |
|--------|------|----------------|
| `reader` (`src/reader.rs`) | ~3450 | `SSTableReader`, `PartitionIter`, point lookup, salvage, bounded token-summary seek index, CRC.db-verified chunk reads |
| `writer` (`src/writer.rs`) | ~4300 | `SSTableWriter`, `WriteOptions`, `SSTableOutput[Files]`, self-readback verify, source checksums |
| `checksum` (`src/checksum.rs`) | ~230 | `DigestCrc32`/`ChunkCrc` (write-time), `ChunkCrcTable` (read-time) — Cassandra-compatible `Digest.crc32`/`CRC.db` formats (T-011) |
| `data` (`src/data.rs`) | ~2700 | Data.db row/cell codec, delta-decode vs header |
| `io` (`src/io.rs`) | ~1200 | Shared immutable small-index buffers, demand-paged larger indexes and bounded positional fallback; defaults/byte reservations are described below. Operation-scoped descriptors retain direct I/O ownership; `read_exact_slice` borrows buffered/mapped bytes. |
| `reader::range_read` (`src/reader/range_read.rs`) | ~230 | The rows of one partition between two clustering positions, from either end, entered through the row index |
| `trie/{node,builder,walker,seek,mod}` | ~2400 | On-disk trie used by both indexes; `seek` finds the first entry from a position and the last before it |
| `statistics` (`src/statistics.rs`) | ~1006 | Statistics.db, `SerializationHeader` |
| `partition_index` / `row_index` | ~875 | Trie-backed Partitions.db / Rows.db |
| `byte_comparable` | ~347 | Byte-comparable key encoding for the index |
| `compression` | ~500 | `Compression` enum, chunk compress/decompress + CRC. `compress_bound`/`compress_into` (T-036) compress into a caller-owned buffer for the write pump's `ChunkCompressor` (T-038); `decompress_into` writes into caller-owned storage, and `decompress` delegates to it to enforce the caller's output-size bound  |
| `varint` / `marshal` | ~473 | Cassandra VInt codec, `AbstractType` marshalling |
| `bloom` | ~293 | Cassandra-compatible double-hashing bloom filter |
| `toc` | ~156 | TOC.txt read/write, standard component lists |
| `types` | ~237 | `Partition`, `Row`, `LivenessInfo`, `DeletionTime` |
| `pump` | ~3000 | `PumpConfig` (T-030); `SegmentSink` seam + `FileSink` (T-032, now also `pwritev`); `AlignedPump` — `depth = 0` synchronous (T-032, behind `direct::DirectWriter`) **and, from T-033, `depth >= 1`**: a dedicated flusher OS thread over pre-filled `crossbeam_channel::bounded` `full`/`free`/error channels, thread-local batching, coalesced `pwritev`, a non-blocking-then-watchdog-`select!` producer wait, and `write_pump_*` Prometheus metrics. **T-034**: the watchdog's first genuine wait uses `select!`'s own `default(duration)` arm instead of racing `recv(after(..))` — removes `after()`'s one-shot-channel allocation per park specifically. **T-081** initializes cached wait storage and avoids rendezvous abort packets. Pump open exercises the producer's timed park path before accepting writes; `FERROSA_SSTABLE_PUMP_WAIT_WARMUP_TIMEOUT_MS` defaults to 1 ms and accepts 1–100 ms (see FMEA ST-16). `AbortSignal`/`NeverAbort` (T-021 `CancelToken` shim, T-033). `test_support` (`RecordingSink`/`FaultySink`/`GateSink`, now `pub`); `live_flusher_threads()` test-only thread-count instrumentation (T-034) |
| `dio_align` | ~250 | `resolve_block`/`probe`/`block_for` — O_DIRECT alignment probe via a raw `SYS_statx` syscall + `STATX_DIOALIGN` against a hand-rolled kernel-UAPI `KernelStatx` (not `libc::statx`, which is gnu-only in libc 0.2.186 — see FMEA ST-13). Runs on gnu and musl Linux alike; non-Linux is the `Unsupported` stub. Wired into the write path by `pump::FileSink` (T-032) |

## Component layout

A BTI SSTable is 8 files (compressed variant uses `CompressionInfo.db`;
uncompressed additionally uses `CRC.db`; `Digest.crc32` is written for both):

```mermaid
graph TB
    subgraph API["Public API"]
        Reader[SSTableReader]
        Writer[SSTableWriter]
    end
    subgraph Comp["Components"]
        Data[Data.db &mdash; delta-encoded rows]
        Part[Partitions.db &mdash; partition trie]
        Rows[Rows.db &mdash; row trie, wide partitions]
        Filter[Filter.db &mdash; bloom]
        CI[CompressionInfo.db / CRC.db]
        Digest[Digest.crc32 &mdash; source checksum]
        Stats[Statistics.db &mdash; header]
        TOC[TOC.txt]
    end
    subgraph IO["I/O Abstraction"]
        ReadAt[ReadAt trait]
        WriteAt[WriteAt trait]
        FileImpl[FileReadAt / FileWriteAt]
    end
    Reader --> Part
    Reader --> Filter
    Reader --> Stats
    Reader --> Data
    Writer --> Data
    Writer --> Part
    Writer --> Rows
    Writer --> Filter
    Writer --> CI
    Writer --> Digest
    Writer --> Stats
    Writer --> TOC
    Reader --> ReadAt
    Writer --> WriteAt
    FileImpl -.-> ReadAt
    FileImpl -.-> WriteAt
```

## Data flow

Cell payload reads resize initialized caller-owned `CellReadBuffer` storage,
validate lengths and extents, and freeze typed decoding scratch before
publishing it in a `CellValue`. Payload scratch and collection-path vectors use
the same read implementation and bounds. This ownership seam leaves Data.db
encoding and deferred-value span semantics unchanged.

**Write path** (engine memtable/compaction → disk): flush callers add `Partition`
values in token order via `add_partition`; compaction uses the incremental
partition/row API described below. Cell timestamps, TTLs, and local
deletion times are **delta-encoded** as unsigned VInts against the baseline in
the `SerializationHeader`. The writer builds the bloom filter, the partition
trie, and — for wide clustered partitions past `ROW_INDEX_MIN_ROWS` — the row
trie alongside Data.db. `finish()` emits all components; by default
(`verify_output`) it reopens the result and asserts the partition count
(self-readback Gate B). `Digest.crc32` (every table) and `CRC.db` (uncompressed
tables) are accumulated as Data.db bytes are written — never by a separate
re-read — via `ChecksummedDataDbWriter`/`checksum::ChunkCrc`; for the
uncompressed file-backed rename path the accumulator lives on `DataBuffer`
itself, since that path never touches `ChecksummedDataDbWriter`.

**Write-time bounds.** The writer records what it encoded
(`statistics::WriteTimeBounds`): the largest timestamp of any cell,
primary-key liveness, row deletion or partition deletion, and whether it wrote
any partition deletion, row deletion or static row. It is observed in
`serialize_row` and where a partition deletion is encoded, so it describes the
file whatever header the caller passed, and is stored as a 14-byte trailer of
the SerializationHeader component (`FWTB`, version, flags, `i64` maximum) after
the `max_timestamp` and `complex_collections` extensions. A file with a
trailer always writes both of those. `SSTableReader::write_time_bounds()`
returns it, or `None` for a file without a well-formed trailer of a known
version (older ferrosa files, Cassandra files) or with legacy nanosecond
timestamps. `ferrosa-storage` uses it to skip SSTables on point reads.

**Read path** (disk → engine): `SSTableReader::open` parses the bloom filter,
compression info, and statistics header, and opens the partition trie.
`get_partition` checks the bloom filter, walks the trie to a Data.db offset, and
decodes the partition — decompressing only the needed chunks through a bounded
process-wide native immutable chunk cache (`decompressed_chunks`) when compressed, or verifying against a loaded
`CRC.db` through the parallel `verified_uncompressed_chunks` cache when
uncompressed. `partitions_iter` streams in token order with constant
per-partition memory; `seek_to_token` uses a **bounded, downsampled** token
summary so a reader's resident seek index is O(max_entries), not
O(num_partitions) — the fix for a repair-scan OOM.

**Checksum verification is opt-in, not automatic.** `SSTableReader::open`
never loads `Digest.crc32`/`CRC.db` on its own — callers that want read-time
verification call `load_digest`/`load_crc_table` after opening (as
`ferrosa-storage`'s `flush.rs` open helpers do for every generation they
control). A reader that never loads them reads exactly as before T-011:
uncompressed chunks unchecked, `verify_digest()` a no-op — logged once per
generation, never an error, so an SSTable older than T-011 (or a caller that
skips the opt-in) keeps working.

## Key invariants

1. **Byte-exact BTI compatibility.** The trie, VInt, and row encodings must
   match Cassandra 5.x exactly; verified by `tests/cassandra_compat.rs` against
   fixtures generated from the Cassandra submodule.
2. **Partitions added in token order.** `SSTableWriter::add_partition` assumes
   sorted input; out-of-order input corrupts the index.
3. **Cells delta-encoded against the header.** Read and write must share the
   same `SerializationHeader` baseline or every timestamp/TTL decodes wrong.
4. **Bounded allocation on read.** Any length-prefixed buffer over
   `MAX_VALUE_LEN` (256 MiB) is rejected as corruption before allocating.
   The compression codec also enforces a per-call output bound:
   `decompress` must not return more bytes than the caller's
   `uncompressed_len`, and `decompress_into` must not write beyond
   the destination buffer. This does not impose a process-wide
   memory limit; `chunk_length` from `CompressionInfo.db` remains
   separately constrained only to be greater than zero.
5. **No async dependency.** Positional I/O is synchronous; the S3/runtime
   wrapper lives in `ferrosa-storage`.
6. **Checksums cover on-disk bytes, not logical content.** `Digest.crc32`
   covers exactly what is on disk — compressed payload + per-chunk CRC
   trailers for a compressed table, raw bytes for an uncompressed one —
   matching Cassandra's contract. `CRC.db`'s chunk size is the table's
   `WriteOptions.chunk_size`, independent of any compression chunking.
7. **One device read per chunk at a time (t_2aa63e9e).** A resident-cache
   miss joins the reader's flight table (`resident_cache/flight.rs`): the
   first caller leads the load, the rest wait and get its bytes or its error.
   A leader that unwinds abandons the flight and one follower takes over. No
   lock spans the device read. Optional merging of adjacent misses
   (`read_coalesce_max_span_bytes`, `_max_gap_bytes`, `_window_micros`) and
   read-ahead (`read_ahead_chunks`) read one span and decode and publish each
   chunk on its own; both are off by default (see the README for the
   measurement). Waiters per load are capped (`read_coalesce_max_waiters`);
   overflow reads uncached and is counted.
8. **A new SSTable is warm before it serves (t_2aa63e9e step 4).**
   `SSTableReader::warm_resident_cache` loads every data chunk into the
   resident cache in 1 MiB reads through the same flight table, published
   speculative. It is rate-capped (`FERROSA_SSTABLE_WARM_RATE_MB_S`), waits
   while any foreground miss is loading, skips a file larger than
   `FERROSA_SSTABLE_WARM_MAX_BYTES` or than the cache's free room (never
   evicts to warm), and stops at `FERROSA_SSTABLE_WARM_MAX_MILLIS`, a refused
   admission or a failed read. Every skip and stop is returned and counted;
   `ferrosa-storage` calls it before the view install of a flushed or
   compacted generation.

## Compression into caller-owned buffers (T-036)

`Compression::compress` allocates a fresh `Vec` per call — fine for the
current whole-buffer writer, not for the streaming write pump
(`ferrosa-suite/specs/sstable-write-pump/architecture.md` § Bounded-ring
rule), which pre-allocates its `ChunkCompressor` input/output buffers once at
open and must not allocate per chunk after that. `compress_bound(len)` /
`compress_into(src, dst)` add that path without changing `compress`'s
behavior or output:

- **`None`**: `compress_bound = len`; `compress_into` is a `copy_from_slice`.
- **`Lz4`**: `compress_bound = 4 + lz4_flex::block::get_maximum_output_size(len)`;
  `compress_into` writes the 4-byte little-endian length prefix itself (the
  same on-disk shape `lz4_flex::compress_prepend_size` produces, so
  `decompress_size_prepended` reads either), then calls
  `lz4_flex::block::compress_into` for the body.
- **`Zstd { level }`**: `compress_bound = zstd_safe::compress_bound(len)`;
  `compress_into` drives `zstd_safe::CCtx` directly through
  `compress_stream`/`end_stream` — the same two calls `zstd::encode_all`
  makes underneath its `Write`-based `Encoder` — reusing one `CCtx` per
  thread. Two more obvious options were tried and rejected: `zstd::bulk::
  Compressor::compress_to_buffer` (`ZSTD_compress2`) hands zstd the whole
  buffer in one call with immediate `ZSTD_e_end`, which auto-pledges the
  exact input length and produces a *different* frame header than
  `encode_all` (confirmed empirically — a byte-for-byte diff on every fixed
  test case); `zstd::stream::write::Encoder` (the streaming wrapper
  `encode_all` itself uses) matches byte-for-byte but allocates a fresh
  32 KiB `Vec` per encoder with no public way to reclaim and reuse it across
  calls.

`compress_into`'s output is proven byte-identical to `compress`'s for every
codec, across empty/1-byte/16 KiB/64 KiB fixed cases plus a `0..=65536`-length
proptest (`compress_into_matches_compress_*`,
`ferrosa-sstable/src/compression.rs`), and `dst` shorter than
`compress_bound` always errors before writing anything.

**Allocation reality, not aspiration**: `tests/compress_into_alloc.rs` (a
separate integration-test binary with its own counting `#[global_allocator]`)
proves `None` and `Zstd` allocate nothing after one warm-up call. `Lz4` does
not reach that bar: `lz4_flex` 0.11's public `block` API allocates a fresh
match-finding hash table (`HashTable4KU16`/`HashTable4K`, boxed, 8–16 KiB) on
every call, with no reusable-state entry point exposed outside the crate. The
test measures and asserts this (a bounded, constant one allocation per call,
not scaling with chunk size) instead of a false "zero" claim — a real
regression (the count growing) still fails the test.

## Position in the dependency graph

Zstd compression requires `zstd` >= 0.14.3 with patched native bindings.
Reborrowing the thread-local compression context resets its session, discarding
input buffered by an abandoned stream. The regression test
`zstd_compress_into_discards_abandoned_stream` exercises this isolation through
`Compression::compress_into`.

A near-leaf crate: it calls only `ferrosa-common`. It is one of the most
widely-depended-on crates in the workspace — `ferrosa-cdc`, `ferrosa-cluster`,
`ferrosa-cql`, `ferrosa-ctl`, `ferrosa-graph`, `ferrosa-index-builder`,
`ferrosa-loadgen`, `ferrosa-postgres`, `ferrosa-row-bridge`, `ferrosa-schema`,
`ferrosa-sparql`, `ferrosa-storage`, and `ferrosa-worker` all consume its
reader/writer or `types`. See the [root crate index](../../specs/crates.md) for
the full graph.

## Component output through the aligned pump (T-040)

`finish_to_directory` sends every metadata component through a synchronous
`ComponentWriter` wrapping `AlignedPump`. Both direct and explicitly buffered
output follow the pump's write, sync and tail-truncate protocol, including the
Data.db path used when a memory writer is finalized to files. Component lengths
come from the pump's logical byte counter. The existing streaming Data.db pump
keeps its configurable depth; streaming CompressionInfo keeps its patched-header
depth-0 pump. The owned-byte `finish()` API remains available without file I/O.

Consumed key bounds and headers move into finalization. The partition footer is
appended to the trie builder's returned buffer instead of copying the entire
trie into a second buffer. T-081 now streams production trie nodes and CRC words
rather than returning table-sized buffers; Bloom serialization borrows its bitset.

## Streaming metadata (T-081)

`io::AppendSink` lets the same trie, Bloom and CRC encoders target owned bytes or
a component pump. `TrieBuilder<S>` emits completed branches immediately and
retains only active-depth descriptors, a shared child-pointer arena and bounded
node scratch. The arena is truncated as each branch becomes one parent pointer.
Row tries reset their **local** position after each partition while continuing
to append to Rows.db; the footer adds the global row-trie start to its root.
This preserves page padding and pointer widths byte for byte.

`ChunkCrc<S>` emits its header at open and one word per completed chunk. It
retains only the current hasher and byte count. `BloomFilter::write_to` borrows
existing words. Compatibility `finish()`/`into_bytes()` APIs explicitly return
owned bytes; production `finish_to_directory()` does not read components back.

Open allocations comprise component pump segments, trie workspaces (initial
64-byte key depth, 16,640 child entries, one page of node bytes, nine payload
bytes, two 256-entry distance buffers) and the existing fixed Bloom bitset.
Longer or more deeply branching keys may expand reusable frontier storage;
row count and total encoded component size never require retained output.

Test-support pump hooks are scoped by output directory and wrap each real sink
once at open. Integration tests can record effective segment/depth/mode or inject
backpressure without process environment changes; guards unregister on drop.
Production builds do not include the hook registry or its locks.

### Pump wiring acceptance (T-045)

Fixed component labels count pump opens by I/O mode, successful physical bytes (including padding), and sink write requests. The counters use atomics and resolve labels once per file; no per-write allocation or registry lock is added. Scoped test traces preserve real file I/O and detect known legacy component-write routes.

## Backpressure evidence (T-041)

`backpressure_test_support::WriteGate` is compiled only for tests/test-support.
It wraps real sinks, has fixed state, uses explicit permits and timeout-bounded
condition-variable waits, and releases on controller drop. It introduces no
production synchronization. Writer tests use the T-045 path-scoped open hook;
the codec checkpoint is `cfg(test)` and runs once before a full batch.

The ring contains `depth + 1` segments; one device permit admits one syscall,
which can coalesce multiple segments. Read-ahead holds one current and one
prefetched window; the producer may additionally hold its current input slice
while the pump owns its ring. Tests account for these separately.


Read-ahead now preallocates two payload windows (one without prefetch), each
bounded by the smaller of file length and configured window. The old current
buffer moves through the existing request channel as the next spare; the worker
returns that same buffer on success or error. No new lock, payload copy or
per-window payload allocation is added. Random access, failed request sends and
cancelled in-flight input reads have explicit ownership regression tests.

## Sequential cursor and incremental writer (2026-10-23)

Compaction uses `scan_iter` and `next_clustered_row_into`, which retain local
compressed/decoded chunk buffers and caller-owned row/cell/value capacities.
Compressed extents and CRCs are validated before bounded decompression into
caller storage. Point reads retain the shared caches. Incremental partition
writing validates rows as pulled and keeps only header/index metadata, writing
all clustered-row index entries without row-count lookahead. Failed/unfinished
streams cannot finalize; staged output is discarded by its owner.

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

Deferred-value metadata can seek past a read-ahead window and revisit it.
`ReadAt::read_at_sparse` preserves the byte/error contract while allowing a
source to keep its sequential window and pending prefetch. Task-owned chunk
scans use this hint for nonadjacent chunk misses. Sequential reads retain the
existing two-buffer contract; sparse reads reuse the caller's chunk buffer.
`tests/scan_cursor_io.rs` bounds physical bytes on the public pending-value
API with synchronous and background-prefetched inputs, in addition to exact
payload checks. This prevents metadata seeks from multiplying full-window I/O.

Published cell bytes are shared across row copies. Readers recover only unique
scratch capacity; retained older payloads remain immutable. Memory estimates
charge the full retained backing and a conservative shared-owner allowance.

Reusable cursor allocation guards count only the decoder thread. A controlled
foreign-thread allocation verifies attribution; the existing allocation bound
and byte/corruption assertions are retained.

## Single-row COUNT pushdown

`PartitionIter` exposes its current partition position, source serialization header and an independent read at that position. The liveness-count consumer uses these pinned-source bookmarks before iterator refill when cell values are necessary to resolve TTL/deletion visibility. `Row::is_visible_at` supplies the shared primary-key/cell TTL and row-deletion predicate used by the row bridge and exact single-row counter.

Reader compatibility: unknown cell-flag bits are refused by value and projection-skip decoders. Existing cell encoding remains unchanged; generation-aware reconciliation is not implemented by this gate.

### Synchronization and verification update (2026-12-03)

FD and chunk cache hits use immutable published maps with atomic recency; cold cache changes serialize and retain count/estimated-byte caps. Active readers retain Arcs. Concurrent cold work may still duplicate, and invalidation does not cancel an in-flight open.

### Positional I/O ownership

Index readers use their underlying `ReadAt` directly. The former `CachedReadAt`
wrapper did not cache file bytes; its unused block-size/capacity settings have
been removed. The kernel page cache remains responsible for buffered file pages.
`FdCache` bounds open file handles, not file contents. Point partition reads and
index lookups borrow one shared descriptor for their synchronous operation;
inner reads use the standard positional file-read primitive without repeated
path hashing or descriptor-cache recency updates. The borrow ends on return,
including errors. Idle readers retain no additional descriptor. An active
operation may retain an evicted descriptor until it finishes, as shared file
ownership requires. Missing components preserve ranged reads and rehydration.
Decompression and checksum verification caches remain separate database work.

`cargo bench -p ferrosa-sstable --bench positional_reads` compares per-read
lookup, one descriptor session, and `std::fs::File` on a warm local file using
identical offsets and a reusable eight-byte buffer. This measures adapter
CPU/syscall overhead, not device performance or cluster p99. No lab speedup
follows from this microbenchmark alone.

### Borrowed mapped index bytes

Exact trie lookup borrows node bytes directly from an existing index mapping.
It uses one fixed 2,560-byte scratch buffer per lookup for readers requiring
positional I/O. `ReadAt::read_exact_slice` keeps the returned bytes tied to the
reader/scratch lifetime and defaults to the existing checked positional read,
so checksum and remote adapters retain their behavior. This removes the
per-hop input-buffer allocation and the mapped-page-to-input-buffer copy;
transition/pointer decoding and owned result payloads still allocate.
No data-file mapping or durability policy is changed by this step.

`cargo bench -p ferrosa-sstable --bench mapped_trie` measures identical
16-hop lookups through mapped and positional readers. Run the same benchmark
source at the preceding revision for a whole-lookup comparison.

## Index ownership and OS residency (2026-12-04)

Small immutable index components are loaded once into a shared buffer, up to
`FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES` (default 16 MiB). The bytes move into
an `Arc` owner and `read_exact_slice` returns borrowed slices. All resident
index buffers share `FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES`, defaulting to
half the effective physical/cgroup memory limit. Reservations stay live until
the final buffer owner drops; concurrent opens cannot exceed that byte budget.

Larger indexes use normal read-only, demand-paged mappings up to
`FERROSA_SSTABLE_INDEX_MMAP_MAX_BYTES`, also defaulting to half effective
memory. The kernel can reclaim file-backed pages it has not been asked to
lock (see "Locked resident mapped index pages" below). An explicit zero
disables the corresponding path.
Exhausted buffer reservations fall back to mapping; files above the mapping
limit, or mapping failures, use bounded positional I/O. Data.db remains on its
existing I/O path. Memory discovery is memoized; lookup does not query the OS.
Linux honors cgroup v1/v2 membership and ancestor limits, bounded by physical
memory; macOS reads total memory once. If discovery is unavailable, automatic
memory limits resolve to zero and explicit byte overrides remain available.

## Locked resident mapped index pages (2026-12-14)

`index_residency::MappedIndex` pairs a mapping with `ResidentPages`, one atomic
bit per OS page. `FileReadAt`'s mapped arms call `admit` before touching a range
(inside a read scope: refuse with `IndexMapped` unless every page bit is set;
outside: pass) and `touched` after (outside a scope only: `mlock` the pages the
read spanned, reserve their bytes from the shared index budget, then set the
bits). Lock-then-mark makes a set bit a guarantee that the page cannot fault;
the inline check is atomic loads only. The blocking path serialises marking on
a per-mapping mutex so a page is reserved once. Refusals (`disabled`, `budget`,
`memlock_limit`, `permission`, `other`) leave the bits clear, are counted in
`ferrosa_sstable_index_page_lock_refused_total{reason}` and WARNed on edges.
Field order drops the mapping (unlocking it) before the reservation is
released. Switch: `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT` (TOML `[storage]
index_mmap_lock_resident`, default on), validated by `io::validate_index_env`.

Unlock under budget pressure (`index_residency::eviction`): every
`MappedIndex` registers a `Weak` with the evictor. When a lock is refused for
budget, the blocking reader releases its ledger and evicts from the live
mappings on the same budget, one evictor at a time, starting at a moving
hand. A locked page whose access bit is set (the inline gate sets it with a
relaxed store) loses the bit and is spared; one whose bit is clear is a
victim; two passes at most. Under the victim mapping's ledger (`try_lock`,
skipped when busy), the victims' bits are cleared (`SeqCst`), then
`read_scope::quiesce` waits for every inline reader in a scope, then
`munlock` runs and the reservation is released in part. On a drain timeout
(`FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS`, default 1000) the bits are
set again and nothing is unlocked. The lock is then tried once more.

Refusal causes and lock-ahead (t_bdad08a4): `ResidentPages` also keeps an
`ever_locked` and a `refused` bit per page, a per-mapping `lock_failed` code and
an `any_locked` flag that `ReadAt::opened` clears once the reader has finished
opening the component. `MappedIndex::admit` names the cause of a read's first
refusal (`refusal_cause`, loads only, refusal path only) and counts it in
`ferrosa_sstable_index_mapped_refusals_total{cause}`. `ReadAt::lock_ahead`
(a mapped `FileReadAt` only) reserves the whole mapping's missing pages from
free budget, never evicting, and locks them with access bits clear;
`SSTableReader::lock_index_ahead` applies it to `Partitions.db` and `Rows.db`.

## Point-read ownership

Trie traversal uses validated borrowed node views, including packed 12-bit
pointers, while the on-disk encoding and prefix-payload behavior remain unchanged.
`lookup_payload` returns decoded scalars without a transient vector. Chunk caches
preallocate slots and reuse an evicted header only when `Arc::get_mut` proves
exclusive ownership. Payloads remain shared immutable Arcs; no whole-map clone
or cache-writer mutex participates in admission. Direct mapping changes collision
behavior relative to LRU; measure workload hit rates before throughput claims.

## Point-read probe cost (2026-12-10)

Data.db and Partitions.db extents are captured when the immutable reader opens.
Point reads, scans and clustering reads reuse those extents; mapping a reader
preserves them. Every chunk extent remains bounds-checked. Truncated backing
reads still fail even when the cached extent is larger than the current file.
Restoring the original bytes lets a fresh read succeed without another metadata
probe. Mutating a published generation in place is not a supported update path.

End of file is judged against the captured extent, so a Data.db cut short after
open fails a scan, an iterator or a clustering read instead of ending it early,
including a cut that falls on a partition boundary. The partition-offsets walk
(`partition_offsets`, used by `skip_to_next_partition` in the range merger)
stops at the first read error; the reader then marks the list incomplete and
logs one error line. A skip past the last walked partition decodes forward
instead of jumping to end of file, so the read error reaches the caller and no
later partition is dropped. The token-summary walk logs the same condition; a
seek already decodes forward from an earlier sample.

A read that probes several SSTables prepares its key once as a
`reader::PointKey`. The key's Murmur3 filter hash and its byte-comparable
encoding depend only on the key, so each is computed at most once per read, on
first use, and shared by every SSTable: `may_contain_point_key` (bloom filter,
then key bounds) and `read_admitted_partition` /
`read_admitted_partition_from` (partition index walk and hash-byte check, with
no second bloom probe). `may_contain_key`, `get_partition*` and
`PartitionIndex::lookup` keep their behaviour and are now thin wrappers. The
bloom filter only prunes, so skipping the second probe cannot change a result.

The data decoder reads a partition as many small `read_exact_at` calls (lengths,
flags, varints). A point read's data source now resolves the first chunk it
touches once and holds it until the read returns, the same operation-scoped
hold `read_exact_slice` already used; later small reads inside that chunk borrow
it with no cache lookup and no extra reference count. A partition that spills
into further chunks resolves those per read, as before. Scans and iterators do
not hold a chunk. The hold lasts for one `get_partition*` call, so it does not
change what the caches admit or evict beyond that call.

## Native data cache (2026-12-05)

The shared data cache uses lazily mapped reusable arenas, bounded sampled-LRU
entry eviction and immutable reader pins. Its default native capacity is half the
effective physical/cgroup memory, configurable with `FERROSA_STORAGE_CACHE_BYTES`
(`0` disables). It stores decompressed or CRC-verified bytes, rather than copies
of compressed files. Metadata and decoded result materialization are separate.
Reader identities isolate cache entries; operation-scoped pins support safe slices
for scalar reads. Bounded scans retain their own buffers. No traditional key cache
or partition-index summary is introduced for BTI point reads. See README for legacy
override precedence and metrics. A merged row cache is not implemented here.

### Reader-local radix addressing and aligned native slabs

Warm native chunk hits now resolve directly through each immutable reader's sparse
six-bit radix directory. Atomic root publication preserves lower address spaces
during growth; published child nodes remain stable until reader retirement.
Eviction clears slots and payload leases, with immutable outstanding pins preserved.
Only cold admission/eviction uses the policy mutex, released before I/O. The cold
policy index is a BTreeMap; the crate no longer depends on crossbeam-skiplist.
Radix nodes and conservative per-entry metadata reservations share the native
payload budget; retained empty address nodes remain charged until reader close.
Unix mappings trim alignment padding and retain only charged native-page-rounded
bytes at 2 MiB-aligned starts. Slabs normally use 2 MiB, subdivided by chunk class.
Linux MADV_HUGEPAGE is a request, not evidence of huge-page backing. No disk-format
change or forced 2 MiB point-read/decompression is introduced. Metrics expose
used_bytes and metadata_bytes alongside mapped_bytes. Local Criterion measures
directory hits; database throughput and Linux huge-page realization require live
validation of this candidate.

## Resident-first compaction input

**Resident-first compaction cursor** — `compaction_scan_iter` borrows verified
  native-arena or legacy shared chunks without copying their payload or changing
  their eviction age. A miss lazily opens the same generation's bounded direct
  source, validates/decompresses into reusable cursor-owned buffers, and does not
  admit scan data into the shared cache. Deferred value spans use this cursor too.
  Requested decoder/writer spans still copy through the existing `ReadAt` API.

An `fnf` input (2026-12-13) uses the same cursor, with the slots of its
directory as the units in place of fixed chunks: a resident slot is borrowed,
and a cold one is read through the task's read-ahead source and verified by
`Directory::decode_slot`.

The cursor holds two chunks, current and previous (2026-12-12): the compaction
merge reads row metadata ahead of values and steps back one chunk at each
boundary, which used to fetch that chunk from the direct source again. Cold
chunks that follow one another are read through the read-ahead window; the
first cold chunk after a run of resident ones is read alone, so the window
does not prefetch bytes already in memory. `CompactionInputCounters` reports
stored bytes taken from memory, stored bytes loaded cold, and what the cold
source fetched.

## Checking stored checksums in a stream

`stored_checksums::StoredChecksumVerifier` (2026-12-12) is fed a `Data.db`'s
bytes in file order and compares every chunk with its CRC32 (the big-endian
trailer of a compressed chunk, or the `CRC.db` entry of an uncompressed one)
and the whole file with `Digest.crc32`. It exists so that a pass which
already reads the file (the upload to the object store, the background scrub)
verifies it with no second read. It holds one chunk's running hash, never the
chunk; an error is sticky, and an I/O failure cannot be confused with a
mismatch because the verifier does no I/O. The writer computes these
checksums from the bytes in memory before they reach the file, so a pass that
matches proves the stored bytes are the bytes the writer produced. It proves
nothing about the writer's own logic (row framing, partition count): that is
what `verify_integrity` reads back for.

## Immutable generation extent and verification contracts

Data and partition-index extents are established when opening a sealed SSTable and reused by lookup adapters. File descriptor acquisition and remote rehydration remain the backing reader's responsibility. Growing raw files use the existing dynamic `FileReadAt` contract.

Independent integrity verification uses a forward physical stream and task-private decoding state. Digest calculation covers every raw byte once, including skipped payloads and the final tail; chunk CRC and enabled framing/full-decoding checks operate on the same stream. Bounded logical replay handles legacy parser probes without a physical reread. Digest failures retain precedence over parse or cancellation failures, so a failed parse still drains the raw tail for the digest check.

A successful receipt has private fields, borrows the exact reader and reports verified counts. A publisher must match its owner and discharge any writer-delegated partition count. Full decoding counts clustered rows; framing counts static and clustered rows according to the existing parser. Scratch is per attempt and reused across chunks, never a whole-file materialization or a shared mutable row payload.

The receipt also reports `raw_bytes()`, the stored bytes the forward stream read from the backing file, which equals the file length for a completed pass. The storage engine exports it as read I/O per purpose.

Compaction cache peeks export separate relaxed-atomic hit/miss counters and
logical resident bytes. They do not inflate foreground cache-hit totals. These
are logical chunk observations, not physical device reads or compressed bytes.

The sequential scan cursor keeps the previous verified chunk beside the current one (2026-12-12), so a one-chunk step back is a buffer swap. `ScanReadStats` reports what a `ReadAheadReader` fetched from its file by cause (whole windows, reads around the window, discarded prefetches); a one-pass scan fetches each stored byte about once.

## `fnf` framing layer (2026-12-11)

`src/fnf/` holds version 1 of the data file of the format in ADR-022. The
writer and the reader above use it when a table selects it (2026-12-12):

- **Write.** `SSTableWriter` sends its partition stream through
  `fnf::framer::Framer` when `WriteOptions.format` is `Fnf`. The framer wraps
  the stream in frames, ends each partition's chain where the writer ends the
  partition, and finishes the file with the slot directory and the footer.
  The table's compression codec is applied to each frame body.
- **Read.** `SSTableReader::open` sniffs the first eight bytes of `Data.db`.
  For an `fnf` file it loads the slot directory (a file whose footer or
  directory does not verify is refused) and serves every read through `reader::fnf_source::FnfData`, which
  presents the frames as the partition stream the BTI decoder already reads.
  Point reads, partition iteration, scans, the compaction scan and
  `verify_integrity` all go through it.
- **Positions.** The partition index and the row index hold positions in the
  partition stream, as for BTI. They are byte-identical to those of an
  uncompressed BTI table holding the same data.

```text
fnf data file
  header (48 B)   magic | version | flags | generation | count hint | file id | crc32c
  data region     partition*
    partition     frame+                      a chain, written back to back
    frame         sync | len | crc32c | kind | flags | seq | head_off | body
  ...index, not yet built...
  footer (64 B)   magic | count | min/max token | data crc | index off/len/crc | crc32c
```

Invariants:

- **Verified before use.** `decode_frame`, `Header::decode` and `Footer::decode`
  return bytes only after the CRC32C over them matches.
- **Bounded by the reader.** `decode_frame` takes the reader's frame limit and
  refuses a larger declared length before touching the body.
- **A chain is whole or refused.** `reassemble` and `Scanner` accept a partition
  only if its frames run from position 0 with no gap, all point at the same
  head, and end with a frame marked last.
- **Damage is reported.** `Scanner` yields `Damaged` for every byte that is not
  part of a whole partition. It resumes after damage only at two consecutive
  verified frames.
- **Three states.** `state_of` returns `Torn` for a bad header, `Complete` only
  when a valid footer's count equals what the scan verified, and `Recoverable`
  otherwise.

The scan works on an in-memory region. A scan over `ReadAt` in bounded windows
is the next step before any file of real size is read.

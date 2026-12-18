# ferrosa-sstable

> The Cassandra-compatible **BTI SSTable** reader/writer — the crate's on-disk
> data layer. Reads and writes the 8-component BTI (Big Trie-Indexed) format
> over backing-store-agnostic positional I/O traits.

## What this crate is

`ferrosa-sstable` owns the binary, on-disk SSTable format. It reads and writes
the **BTI (Big Trie-Indexed)** format that is the default in Apache Cassandra
5.x — trie-indexed partition/row indexes, delta-encoded rows against a
serialization header, LZ4/Zstd compression (plus Cassandra's Snappy and Deflate,
in BTI files only), and a Cassandra-compatible bloom
filter. All I/O is synchronous and routes through the `ReadAt`/`WriteAt` traits,
so the same reader/writer logic runs over a local file (`FileReadAt`) or an S3
object (`S3ReadAt`, which lives in `ferrosa-storage`) without a runtime
dependency in this crate.

The crate is deliberately format-only: it knows about partitions, rows, cells,
liveness, and deletion markers, but nothing about CQL planning, schema
resolution beyond the serialization header, or cluster routing.

## What's implemented

- **Resident-first compaction cursor** — `compaction_scan_iter` borrows verified
  native-arena or legacy shared chunks without copying their payload or changing
  their eviction age. A miss lazily opens the same generation's bounded direct
  source, validates/decompresses into reusable cursor-owned buffers, and does not
  admit scan data into the shared cache. Deferred value spans use this cursor too.
  Requested decoder/writer spans still copy through the existing `ReadAt` API.
  The cursor holds the current chunk and the one before it, so the merge's
  one-chunk step back is a swap, not a second fetch. A miss that follows the
  last cold chunk is read through the read-ahead window; a miss after a gap of
  resident chunks reads only that chunk. `compaction_scan_iter_counted` adds
  what the cursor read to a `CompactionInputCounters`: stored bytes taken from
  memory, stored bytes loaded cold, and the cold source's fetches by cause.
  An `fnf` input goes through the same cursor with its directory's slots as
  the units (before 2026-12-13 it fell back to `scan_iter`, which re-read
  resident slots and bypassed the read-ahead window); each cold slot is
  verified frame by frame, chain included, as it decodes.

- **Stored-checksum verifier** (`stored_checksums`) — `StoredChecksumVerifier`
  checks a `Data.db`'s chunk CRC32s and `Digest.crc32` as its bytes stream
  past, for a caller that is already reading the file front to back (an
  upload, a background scrub). It does no I/O and no decompression: a
  compressed chunk's trailer covers the compressed payload, `CRC.db` covers an
  uncompressed file. `for_generation` builds one from the SSTable's own
  components; a component that exists but cannot be parsed is an error, and a
  file with no checksums at all yields a report whose `verified_anything()` is
  false. It checks stored bytes against the checksums the writer computed in
  memory; it does not check row framing or partition counts.

- **Payload ownership boundary** — cell decoding uses caller-owned
  `CellBytesMut` scratch and publishes immutable `CellBytes`. Deferred-value
  readers accept `CellReadBuffer`, retaining the same corrupt-length checks for
  both scratch and legacy vectors. Unique scratch can be recovered and reused
  between cells without exposing mutation through published payloads.

- **BTI write** — `SSTableWriter` accepts partitions in token order and emits
  all components (Data.db, Partitions.db, Rows.db, Filter.db,
  CompressionInfo.db / CRC.db, Statistics.db, Digest.crc32, TOC.txt) either as
  in-memory buffers (`SSTableOutput`) or staged files (`SSTableOutputFiles`). A
  self-readback verification pass (`WriteOptions::verify_output`, default on)
  reopens the finished table and checks the partition count.
- **BTI read** — `SSTableReader` opens a table from component handles and serves
  point lookups (`get_partition`, `get_partition_limited_rows`,
  `get_clustering_row`), bloom/bounds pre-checks (`may_contain_key`), the
  prepared-key forms that hash and encode a key once for a multi-SSTable read
  (`PointKey`, `may_contain_point_key`, `read_admitted_partition`), and
  streaming iteration in token order (`partitions_iter` → `PartitionIter`) with
  token-seek (`seek_to_token`) and projection variants. `Partition.rows` is
  `Vec<Arc<Row>>`: rows are shared, not copied, between the reader, the
  memtable and every consumer; a merge copies a row only to change one that is
  still shared.
- **Component output (T-040)** — every physical SSTable component write uses
  `AlignedPump`, including metadata and buffered Data.db output from the memory
  writer. Metadata uses depth 0: one aligned segment, exact logical-length
  truncation and sync before completion. Direct mode follows the same runtime
  switch as Data.db; `DirectWriter` honors the configured segment size while
  remaining synchronous. The streaming CompressionInfo header retains its existing
  buffered depth-0 path. `finish()` still returns owned component bytes for
  memory callers. T-081 streams completed partition/row trie nodes and CRC
  words directly to component pumps, reuses the row trie across partitions,
  and emits Bloom words from its existing bitset without a serialized copy.
- **Deferred component sync** — `finish_to_directory` returns individually
  durable files. The internal deferred-sync finish path is only for file-backed
  outputs immediately handed to a `FlushTarget::flush_deferred_files` target;
  that transaction owns staged-file sync and publication durability. Do not
  publish or retain deferred outputs as independently durable SSTables.
- **Source checksums (T-011)** — `Digest.crc32` (a single CRC32 over the final
  on-disk Data.db bytes) is written for every table; `CRC.db` (a per-chunk
  CRC32 table, Cassandra-compatible layout) is written for uncompressed
  tables. Both are computed while Data.db is written, never by a separate
  re-read. A caller opts a reader into verification with
  `SSTableReader::load_digest` / `load_crc_table`; once loaded,
  `verify_digest()` checks the whole file and every uncompressed chunk read
  is checked against `CRC.db`, naming the failing chunk's byte offset on
  mismatch. An SSTable without these components (older than T-011, or opened
  without loading them) reads exactly as before — "not checked", logged once
  per generation, never an error. `load_checksums_if_present` treats only a
  missing file as absent: a checksum file that exists but cannot be read
  still leaves the generation unverified, and logs a warning naming the path
  rather than passing silently as "absent". See `checksum` module docs for
  the exact on-disk formats.
- **Complex (non-frozen collection) columns** — `list`/`set`/`map` columns
  read and write Cassandra's per-element cell layout: `uvint(cell-count)` then
  one cell per element, each with a length-prefixed cell path (list → TimeUUID,
  set → element, map → key). Read, write, and the projection/skip paths handle
  it; the element value uses the collection's element/value type. `marshal`
  detects multicell-ness from the type string (`ListType(..)` vs
  `FrozenType(..)`). The writer validates each partition's cell layout before
  writing it (`validate_row_cells`) and refuses a violation, such as a live
  path-less cell on a complex column, with `Error::InvalidData` naming the
  column, partition key and row, instead of panicking the calling thread
  (FMEA ST-17).
- **Range read of a partition** (`reader/range_read.rs`) —
  `read_admitted_partition_range` returns the rows between two clustering
  positions (`ferrosa_common::RowRange`), first to last or last to first, up to
  a row limit, and says whether the range may hold more. It enters the partition
  at the range's first row through the row index (`trie/seek.rs`) and stops at
  the first row outside it, so 20 rows cost the same bytes in a partition of
  1,000 rows as in one of 10,000. Partitions without a row index, Cassandra row
  indexes and version 1 files that need re-sorting are decoded from their first
  row. `ferrosa-storage` does not call it yet (t_321e923b).

- **Trie index** — on-disk trie walker + builder (`trie/`) backing the partition
  index (Partitions.db) and the row index (Rows.db) for wide clustered
  partitions.
- **Resident-only reads** — under `ferrosa_common::read_scope`, `FileReadAt`
  serves memory-held index buffers and refuses file-backed reads (`file_io`)
  and mapped indexes (`index_mapped`); a data chunk absent from the resident
  cache refuses (`chunk_not_resident`) before any device read, and each
  distinct chunk resolved is charged to the read's budget. Index components
  opened under their staged name (`{gen}-Partitions.db.{pid}.tmp`, the reader
  flush and compaction publish) are memory-held like any other; before this
  they were opened as plain files, so lookups through a freshly flushed reader
  did positional file reads until the reader was reopened.
- **Compression** — `Compression::{None, Lz4, Zstd { level }, Snappy, Deflate}` with per-chunk
  CRC32 validation on read. `compress_bound(len)` / `compress_into(src, dst)`
  (T-036) compress into a caller-owned buffer instead of returning a fresh
  `Vec`, for the streaming writer's `ChunkCompressor` to reuse per chunk.
  Into-buffer API per codec: `None` is a plain
  `copy_from_slice`; `Lz4` uses `lz4_flex::block::{compress_into,
  get_maximum_output_size}` with a manually-written 4-byte length prefix
  (matching `compress_prepend_size`'s on-disk format); `Zstd` drives
  `zstd_safe::CCtx` directly through `compress_stream`/`end_stream` (the
  same calls `zstd::encode_all` makes under its `Write`-based `Encoder`),
  reusing one `CCtx` per thread — `zstd::bulk::Compressor::compress_to_buffer`
  (`ZSTD_compress2`) was tried first but produces a different frame header
  (it auto-pledges the input length; `encode_all` never does), and the
  streaming `write::Encoder` wrapper matches byte-for-byte but allocates a
  fresh 32 KiB `Vec` per call with no way to reuse it. `compress_into`'s
  output is proven byte-identical to `compress`'s for every codec
  (`compress_into_matches_compress_*`, `ferrosa-sstable/src/compression.rs`).

  `decompress(data, uncompressed_len)` is the allocating counterpart of
  `decompress_into` and enforces the caller-provided output bound.
  If a compressed payload requires more output space than the caller allows,
  decompression returns an error rather than an oversized buffer.
  Regression tests cover None, Lz4, and Zstd:
  `decompress_none_refuses_more_than_the_caller_allowed`,
  `decompress_refuses_a_payload_that_declares_more_than_the_caller_allowed`,
  and `decompress_zstd_refuses_more_than_the_caller_allowed`.

  `Compression::{Snappy, Deflate}` decode Cassandra's `SnappyCompressor`
  (one raw Snappy block per chunk, `snap::raw`) and `DeflateCompressor` (one
  zlib stream per chunk, `flate2`) chunks, and encode them the same way:
  Deflate at `java.util.zip.Deflater`'s default level, each chunk its own
  stream. Both encoders reuse one per-thread context, and an independent
  decoder (`snap::raw::Decoder`, `flate2::read::ZlibDecoder`) reads what they
  write (`snappy_and_deflate_encode_what_cassandra_reads`,
  `write_with_snappy_and_deflate_reads_back_every_partition`). `fnf` frames
  cannot carry either: an `fnf` framer refuses both before writing a header,
  and `ferrosa-storage` refuses a Snappy or Deflate table set to `fnf`. A
  Snappy block whose declared length exceeds the destination, and a Deflate
  stream that does not end inside it, are refused before or instead of being
  truncated (`snappy_decodes_a_raw_block_and_refuses_one_larger_than_the_chunk`,
  `deflate_decodes_a_zlib_stream_and_refuses_one_that_does_not_end`). Real
  Cassandra 5.0 files for both, plus a compacted LZ4 file, are committed under
  `tests/fixtures/cassandra_{snappy,deflate,lz4_compacted}` and read in
  `tests/cassandra_compat.rs`.

  This is a per-call output bound, not a process-wide memory budget.
  The caller still determines the initial allocation size, and
  `chunk_length` loaded from `CompressionInfo.db` remains a separate
  potential source of large allocations.



  **`Lz4` is not fully allocation-free**: `lz4_flex` 0.11's public block API
  always allocates a fresh match-finding hash table per call (no reusable
  state is exposed); `tests/compress_into_alloc.rs` measures and documents
  this rather than hiding it — `None` and `Zstd` are zero-allocation after
  one warm-up call, `Lz4` is a bounded one allocation per call.
- **Bloom filter** — Cassandra-compatible double-hashing over the Murmur3
  `h1`/`h2` pair from `ferrosa-common`.
- **Corruption resilience** — `validate_data_extent` (index-vs-data truncation
  check), `salvage` (best-effort per-partition recovery that streams each row to a callback, with `SalvageStats` naming why the walk stopped),
  and a hard `MAX_VALUE_LEN` ceiling that rejects bogus on-disk lengths before
  they drive a pathological allocation. The full row decoder checks every
  decoded row body against its declared `row_size` and refuses a row where the
  two disagree, rather than decoding the next row from leftover cell bytes
  (t_78c7f689, fmea ST-21). Both `row_size` conventions are accepted:
  Cassandra's, which counts the prev-size varint, and ferrosa's, which does not.
- **Tooling binaries** — `ferrosa-sstable-dump` and `ferrosa-sstable-import`.

## Runtime tuning

Writer and reader settings are read when the component opens. Compression pool
settings are read once per process. Invalid or unreadable values log `ERROR`
and use the documented default. Maximum settings default to the historical
ceilings and can be raised after budgeting the added memory.

### Write pump

| Setting | Default | Behavior |
|---|---:|---|
| `FERROSA_SSTABLE_WRITE_SEGMENT_BYTES` | 1 MiB | 1 byte to configured maximum; rounds up to a direct-I/O block multiple with a one-time `WARN`. |
| `FERROSA_SSTABLE_MAX_WRITE_SEGMENT_BYTES` | 16 MiB | Minimum accepted maximum is 1 MiB; safety ceiling is `1 GiB - 256 bytes - 4 KiB` for block rounding and metadata. |
| `FERROSA_SSTABLE_WRITE_QUEUE_DEPTH` | 3 | 0 to configured maximum; 0 selects synchronous writes. |
| `FERROSA_SSTABLE_MAX_WRITE_QUEUE_DEPTH` | 16 | Minimum accepted maximum is 3; hard safety ceiling is `floor(1 GiB / 257 bytes) - 1`. |

An asynchronous pump holds up to `queue_depth + 1` aligned segments, or about
`(queue_depth + 1) * rounded_segment_bytes` per active component writer. It
also creates reusable segment-descriptor and iovec vectors once when the pump
opens. These two metadata allocations replace the former fixed stack iovec;
the allocation regression test checks that they do not grow per batch, segment,
or write. Larger batches are split at the OS `pwritev` vector limit. The
`DirectWriter` honors the segment setting but always uses queue depth zero.
The pump rejects an actual segment/queue combination above 1 GiB, counting
rounded segment bytes plus a conservative 256-byte descriptor allowance per
segment, with an ERROR and both defaults. This is a per-pump allocation safety
guard; lower queue depths can use larger segments within the same budget.

### Compression and row index

| Setting | Default | Accepted range |
|---|---:|---|
| `FERROSA_SSTABLE_COMPRESSION_THREADS` | Available parallelism capped at 4 | 1 to configured maximum |
| `FERROSA_SSTABLE_MAX_COMPRESSION_THREADS` | 4 | 4 to 64 threads |
| `FERROSA_SSTABLE_COMPRESSION_BATCH_CHUNKS` | 16 | 1 to configured maximum |
| `FERROSA_SSTABLE_MAX_COMPRESSION_BATCH_CHUNKS` | 64 | 16 to `usize::MAX`, subject to the 1 GiB working-set guard |
| `FERROSA_SSTABLE_COMPRESSION_CHUNK_BYTES` | 16 KiB | 1 KiB to configured maximum |
| `FERROSA_SSTABLE_MAX_COMPRESSION_CHUNK_BYTES` | 1 MiB | 16 KiB to `usize::MAX`, subject to the 1 GiB working-set guard |
| `FERROSA_SSTABLE_ROW_INDEX_MIN_ROWS` | 32 | 1 to configured maximum |
| `FERROSA_SSTABLE_MAX_ROW_INDEX_MIN_ROWS` | 4096 | 4096 to `usize::MAX` |

Increasing compression chunk and batch sizes increases working memory. Each
batch uses input buffers of about `batch_chunks * chunk_bytes`, plus output
buffers up to `batch_chunks * compress_bound(chunk_bytes)`. Their checked sum
may not exceed 1 GiB; an oversized combination logs ERROR and uses default
chunk and batch sizes before allocation. Thread count adds concurrent work
and codec state; its MAX setting is capped at 64 to bound native thread stack
and scheduler overhead. `WriteOptions::chunk_size` defaults to 16 KiB;
the chunk-bytes environment setting supplies that default when using
`WriteOptions::default()`. Explicit values are preserved when they fit the
working-set budget.

### Reader chunk cache

Point reads share a process-wide cache of immutable decompressed or CRC-verified
Data.db chunks, backed by reusable native anonymous-memory arenas. The default
`FERROSA_STORAGE_CACHE_BYTES` budget is 50% of physical RAM or the lower effective
cgroup limit; an explicit byte count overrides it and `0` disables admissions.
Invalid or above-memory values fail reader initialization. Allocation is lazy.
The shared budget includes active readers, cached chunks, reusable native capacity,
radix nodes and conservative per-entry policy metadata reservations. Fixed reader/
cache objects, arena/free-list bookkeeping, allocator overhead beyond reservations
and decoded results remain
outside that byte budget.
Index buffering has its own separately configured budget.

Each immutable reader holds a sparse, six-bit radix directory. Warm hits borrow
published slots without policy locks, heap allocations or row-byte copies; the
path uses one level per six chunk-number bits (at most 11 on 64-bit hosts).
No global reader-identity lookup or skip-list search occurs on hits.
Atomic recency stamps and bounded
rotating samples approximate LRU during admission; policy mutations use a cold-path
mutex. This is not Cassandra's Caffeine eviction policy. Under native pool
pressure a bounded eviction pass can reclaim other size classes; pinned chunks
remain charged and unchanged. If no buffer is available, reads use bounded
uncached decoding. Compressed bytes are read into reusable scratch when available
and decompressed directly into native output; CRC validation precedes publication.
Each reader incarnation has a separate cache identity. Closing it invalidates
its resident entries and releases directory nodes; held read leases remain valid.
Eviction clears payload and entry metadata immediately. Sparse address nodes stay
charged until reader close; exhausting their shared budget refuses new admission.

On Unix, arena starts are 2 MiB aligned, normally using 2 MiB slabs with
smaller suballocated chunks; small budgets may use smaller slabs, and oversized
chunks use dedicated larger mappings. Linux requests transparent huge pages for
large slabs, but backing depends on kernel policy and availability. Address
alignment does not prove huge-page backing. Small misses retain native compression/
checksum granularity; on-disk BTI layout and disk-cache extents are unchanged.

Scalar decoders can borrow slices from one operation-pinned chunk. Cross-chunk
reads and decoded result cells may still copy/materialize; this is not a claim
of zero allocations for complete queries. Scans retain their separate bounded
streaming buffers. This chunk cache does not implement a merged-partition row
cache or a counter cache, and does not add a BTI key cache or index summary.

`ferrosa_sstable_data_cache_*` metrics report capacity, total reserved bytes, metadata reservations,
native mapped bytes, resident payload capacity, hits/misses, loads/bytes loaded, evictions and
admission refusals. These differ from the local S3 disk-cache metrics.

#### Chunk-load coalescing (t_2aa63e9e)

A miss goes through a per-reader flight table (`resident_cache/flight.rs`):
one load per chunk at a time (**single-flight**, always on). Concurrent misses
on the same chunk wait for the leader's load and get its bytes, or its error,
never empty data. A leader that unwinds abandons its flight, and one follower
takes over. The table mutex covers only the map; a flight's mutex and condvar
exist only once a follower arrives, so an uncontended miss allocates nothing
extra. No lock is held across the device read. Grouped loads recheck
the cache after taking ownership. Followers whose chunks arrived during
the handoff reuse those bytes, and reads split at resident gaps.

Optional, configured once per process (TOML `[storage]`, bridged to env):

| Key | Meaning | Default |
|---|---|---|
| `read_coalesce_max_waiters` | callers per in-flight load; more read uncached, counted (`waiter_overflows_total`) and logged at the edges | `1024` |
| `read_coalesce_max_span_bytes` | largest merged read of adjacent misses (`0`: merging off) | `0` |
| `read_coalesce_max_gap_bytes` | unrequested bytes a merged read may cover; they are published, not refetched; ≤ span | `0` |
| `read_coalesce_window_micros` | how long a leading miss waits for neighbours to join (≤ 10 ms) | `0` |
| `read_ahead_chunks` | chunks after a miss loaded in the same read, published unread | `0` |

Merging is off by default because it measured slower: with 16 concurrent
misses on adjacent 16 KiB chunks and a 200 µs device on the Mac, a 256 KiB span
cut device reads per burst from 16 to 13.2 but raised p99 from 409 µs to
978 µs, because one leader decodes and publishes the whole run while unmerged
readers fill in parallel.

New counters: `device_reads`, `coalesced_waits`, `merged_reads`,
`merged_chunks`, `read_ahead_chunks`, `waiter_overflows`, `duplicate_loads`
(and bytes), `used_loaded_bytes`, `unused_dropped_bytes`, `load_seconds`, all
`ferrosa_sstable_data_cache_*_total`. Tests: `resident_cache::chunks::coalesce_tests`
(including a proptest against a reference read), the `loom` model
`tests/coalesce_loom.rs` (`--release --features test-support,loom`), and
`reader::tests::merged_chunk_reads_decode_each_chunk_exactly_and_isolate_a_corrupt_one`.
Bench: `benches/chunk_cache.rs` (`concurrent_misses`, allocations per op).

#### Which caches a new SSTable goes through

`WriteOptions::output_cache` (`OutputCache`) says, per write, which caches the
new file's bytes go through:

| `OutputCache` | Used by | OS page cache | Resident chunk cache |
|---|---|---|---|
| `Plain` (default) | tools, tests | through it | nothing admitted |
| `WriteThrough` | flush (inbound client data) | through it | every data chunk admitted as the writer produces it |
| `Bypass` | direct output without admission | around it (`O_DIRECT` / `F_NOCACHE`) | nothing admitted |
| `DirectWriteThrough` | compaction | around it (`O_DIRECT` / `F_NOCACHE`) | spare capacity only |

Write-through admits each chunk's decoded bytes from the writer's own buffers:
the compressor's input for a compressed file, a one-chunk staging buffer cut
at `CRC.db` boundaries for an uncompressed one. Nothing is read back. An
admission evicts by the cache's sampled LRU like any read's, so nothing assumes
a file, or the data set, fits in memory
(`written_chunks_beyond_the_budget_evict_and_stay_within_it`). Admitted chunks
are speculative until a read takes them, so `unused_dropped_bytes` shows what
no read ever used. The chunks travel in `SSTableOutputFiles` as
`WrittenChunks`; the publisher hands them to the reader of the published file
(`SSTableReader::adopt_written_chunks`) after any verification, so the
verification reads the file, not the writer's copy. A refused publication drops
them, which evicts them. `fnf` files are not written through. Counters:
`ferrosa_sstable_data_cache_written_chunks_total` and `_written_bytes_total`.
`SSTableReader::data_chunks_loaded_from_file()` counts the chunks a reader
loaded from `Data.db` rather than had written through. Tests:
`write_through_admits_every_{compressed,crc_checked}_chunk`.

Compaction uses `DirectWriteThrough` to write around the OS page cache. It
admits decoded chunks only when it can reserve both metadata and buffer space
without evicting another entry. The final reader adopts the handle after
verification. Refusals leave the normal file read path available.
Compaction itself still reuses chunks its inputs have resident
(`peek_for_compaction`, no promotion) and reads the rest around the page cache.

| Key (TOML `[storage]`) | Env | Meaning | Default |
|---|---|---|---|
| `sstable_warm_enabled` | `FERROSA_SSTABLE_WARM` | flushes write through the resident chunk cache | `true` |

The pre-publication warm that read each new file back whole is gone: in the lab
it loaded 6.40 GB to keep 1.35 GB, and it read every compaction output into
memory. Its settings (`sstable_warm_rate_mb_s`, `sstable_warm_max_bytes`,
`sstable_warm_max_millis` and their `FERROSA_SSTABLE_WARM_*` variables) have no
effect; a set one is named in a startup WARN.

Explicit legacy `FERROSA_SSTABLE_CHUNK_CACHE_ENTRIES` or
`FERROSA_SSTABLE_CHUNK_CACHE_BYTES` retain the per-reader direct-mapped policy
unless `FERROSA_STORAGE_CACHE_BYTES` is also set. Legacy defaults are 128 entries
and 8,396,800 bytes, with the prior 1 GiB per-reader safety limit.
Native-cache benchmarks and allocation checks are separate from legacy probes;
local evidence does not establish an end-to-end throughput improvement.


## What is NOT implemented (honest scope)

- **Big-format (legacy `*-big-*`) reading** — out of scope; the crate targets
  BTI only. There is no Big-format read path (deferred per ADR-004).
- **Range tombstone markers** — not encoded by the writer; the reader skips
  them. Documented in `data.rs` / `writer.rs` as deferred.
- **Non-frozen collections and UDTs** are supported (see above). A non-frozen
  UDT is a complex column whose per-field cell path is a 2-byte big-endian field
  position (`marshal::is_nonfrozen_udt`); field values assemble via
  `ferrosa_row_bridge::collection::assemble_udt`. A complex `DeletionTime` (from a
  collection/UDT overwrite) is now captured as a `path=None` tombstone sentinel,
  round-trips writer↔reader, and is applied at assembly. Complex framing is gated
  on `SerializationHeader.complex_collections`, default `false` = Ferrosa's legacy
  whole-value storage; Cassandra import sets it `true`. Living on the header, it
  flows to every `DataReader`/`SSTableWriter` uniformly (a per-SSTable format
  switch), and is **persisted** in Statistics.db (a trailing byte after the
  `max_timestamp` Ferrosa extension; a Cassandra header lacks it → `false`), so a
  complex SSTable round-trips across reopen (`verify_output` included). The
  writer also appends its observed **write-time bounds**
  (`statistics::WriteTimeBounds`: largest timestamp written, and whether any
  partition deletion, row deletion or static row was written) as a trailer
  after that byte; `SSTableReader::write_time_bounds()` returns `None` for a
  file without it, and point reads in `ferrosa-storage` skip SSTables by it. Still
  deferred: **tuple** complex columns; the engine setting it `true` on flush
  (D-write emits per-element cells); and deriving `true` when importing a
  Cassandra *BTI* SSTable with collections via `SSTableReader` (its header has no
  Ferrosa byte — today collection/UDT imports read `Data.db` directly through
  `DataReader` with an explicit header). Tracked in t_83c4f093 / t_b7cec413.
- **Snappy / Deflate in `fnf`** — both are read and written in BTI files,
  but no `fnf` frame header flag names them, so an `fnf` framer refuses both.
  Files ferrosa writes with them are checked with independent decoders, not
  yet by loading them into Cassandra.
- **Seeking through a Cassandra row-index trie** — point reads of real
  Cassandra 5.0 partitions that carry a `Rows.db` row index work (forge
  t_de515fd2: `row_index::RowIndexFormat::Cassandra` decodes Cassandra's
  vint `TrieIndexEntry`, chosen per SSTable by
  `StatsMetadata::row_index_format`), but the Cassandra trie itself (block
  separators, not rows) is not walked: `get_clustering_row` and
  `get_partition_limited_rows_from` scan the partition from its start, as they
  do for a ferrosa file without a row index.

## How it works

| Module | Responsibility |
|--------|----------------|
| `checksum` | `DigestCrc32` / `ChunkCrc` (writer-side streaming checksums), `ChunkCrcTable` (reader-side CRC.db parse + verify state) — `Digest.crc32` and `CRC.db` formats |
| `io` | Shared immutable small-index buffers, demand-paged larger indexes and bounded positional fallback; defaults/byte reservations are described below. Operation-scoped descriptors retain direct I/O ownership; `read_exact_slice` borrows buffered/mapped bytes. |
| `direct` | `DirectWriter` — page-cache-bypassing sequential writer (O_DIRECT/`F_NOCACHE`) for immutable component output. Used only when the write asks for it with `OutputCache::Bypass` (compaction output); every other write goes through the page cache. Allowed by default; `FERROSA_SSTABLE_DIRECT_IO=0` (or the master `FERROSA_DIRECT_IO=0`, which the specific switch overrides) selects the buffered writer, read at run time. A file system that rejects O_DIRECT falls back to buffered, WARN-logged and counted; byte-identical to the buffered path (see `data_db_writer_direct_matches_buffered_bytes_and_offsets`). **T-032: `DirectWriter` is now a thin wrapper over `pump::AlignedPump` at `depth = 0`.** Its public API (`create`/`mode`/`position`/`write_all`/`finish`) and on-disk behavior are unchanged — same tests pass unchanged — but the block it aligns to now comes from the real T-031 `dio_align` probe instead of a hardcoded `MIN_BLOCK` (4096), so Linux hosts whose true device alignment exceeds 4096 now write to it correctly instead of silently over-aligning |
| `direct` (read side) | `DirectReadFile` — cache-bypassing positional reader (O_DIRECT / `F_NOCACHE`, aligned bounce buffer, any offset/length). Fallback to buffered reads + `POSIX_FADV_DONTNEED` is WARN-logged and counted in `direct_read_fallbacks_total` |
| `dio_align` | `resolve_block`/`probe`/`block_for` — probes the true O_DIRECT alignment for a file via a raw `SYS_statx` syscall with `STATX_DIOALIGN` (D4), floor `MIN_BLOCK` (4096), ceiling `MAX_BLOCK` (64 KiB). Works on **gnu and musl** (the shipped `make build-musl` binary included): rather than call `libc::statx` — which `libc` 0.2.186 only compiles for `target_env = "gnu"` (the `stx_dio_*` fields, the FFI decl, and `STATX_DIOALIGN` are gated on a build-script-detected `musl_v1_2_3` cfg the crate doesn't control) — `probe` defines its own `#[repr(C)]` `KernelStatx` mirroring the stable kernel UAPI struct (compile-time size/offset asserts) and calls it through `libc::syscall(libc::SYS_statx, …)`, using only `libc::syscall`/`SYS_statx`/`AT_EMPTY_PATH`, which compile unconditionally on every Linux target. An `Unsupported` probe (old kernel, `ENOSYS`, or a filesystem reporting nothing usable) counts in `dio_align_probe_fallbacks_total` (rendered by `direct::render_prometheus`) and falls back to `MIN_BLOCK`; a probed value above `MAX_BLOCK` is `block_for`'s `Err(TooLarge)`, meaning the caller must not open that file with O_DIRECT at all. Logged once per device (`st_dev`) at INFO, bounded to 64 devices. **T-032 consumes this**: `pump::FileSink::create` calls `block_for` and, on `TooLarge`, falls back to buffered I/O (loud + counted in `direct_write_fallbacks_total`, the same counter `direct::open_bypassing`'s own O_DIRECT-rejection fallback uses) |
| `pump` | `PumpConfig` is read when each writer opens. Segment size defaults to 1 MiB and queue depth to 3 (0 is synchronous). Their default maximums are 16 MiB and depth 16; operators can raise them with `FERROSA_SSTABLE_MAX_WRITE_SEGMENT_BYTES` and `FERROSA_SSTABLE_MAX_WRITE_QUEUE_DEPTH`. Invalid settings log ERROR once per process and use defaults; segment size rounds up to a block multiple with a WARN. An async pump holds approximately `(depth + 1) * rounded segment bytes` of aligned buffers per component writer and allocates reusable iovec metadata once per pump. Larger batches split at the OS `pwritev` vector limit. `DirectWriter` uses the configured segment size at depth zero. `SegmentSink` is the seam every SSTable component write uses; `FileSink` is the production implementation. For depth ≥1, `AlignedPump::open_with_depth` starts a dedicated OS flusher thread and coalesces queued segments into `pwritev` calls. On backpressure, a nonblocking select runs first; a genuine wait uses `select!`'s deadline-based `default(duration)` arm for a one-time 10s stall watchdog. Once it fires, the pump blocks on data or abort without periodic wakeups. A stall logs WARN and increments `write_pump_stalls_total`, then logs once on recovery. Flusher errors and panics reach the producer; `finish` and `Drop` join the flusher. Thread-spawn failure falls back to synchronous mode and increments `write_pump_sync_fallbacks_total`. `write_pump_inflight_segments` counts segments sent to a flusher and not yet written back, summed over open pumps (at most `depth + 1` per pump); each sent segment carries an RAII token that releases it exactly once, and a release below zero holds the gauge at 0 and logs ERROR once instead of wrapping (FMEA ST-19). The pump still uses its local `AbortSignal`/`NeverAbort` shim; it does not yet consume `ferrosa_common::CancelToken` on this branch (T-021). `AlignedPump`, `SegmentSink` and `FileSink` are wired into file-backed writer, flush and compaction output (T-038–T-045). |
| `scan` | `ReadAheadReader<R>` — one bounded window plus a background prefetch of the next window (≤ 2 windows resident, ≤ 1 read in flight). `FileReadAt::open_scan` composes it over `DirectReadFile` for compaction input; `parse_scan_window` validates `FERROSA_COMPACTION_READAHEAD_BYTES` |
| `reader` | `SSTableReader`, `PartitionIter`, point lookup, salvage, token-summary seek index |
| `writer` | `SSTableWriter`, `WriteOptions`, `SSTableOutput[Files]` |
| `data` | Data.db row/cell codec (delta-encoded against the header) |
| `trie` | On-disk trie node, walker, builder |
| `partition_index` / `row_index` | Trie-backed Partitions.db / Rows.db |
| `compression` | `Compression` enum, chunk compress/decompress |
| `bloom` | Cassandra-compatible bloom filter |
| `statistics` | Statistics.db + `SerializationHeader` |
| `byte_comparable` | Byte-comparable key encoding for the index |
| `varint` / `marshal` | VInt codec + Cassandra `AbstractType` marshalling |
| `toc` | TOC.txt read/write + standard component lists |
| `types` | `Partition`, `Row`, `CellValue` shapes, `LivenessInfo`, `DeletionTime` |

**Write path**: caller adds `Partition`s in token order → cells delta-encoded
against the `SerializationHeader` → Data.db, with bloom + partition trie +
(for wide partitions) row trie built alongside → `finish()` emits all components
and (by default) self-verifies.

**Read path**: `get_partition` checks the bloom filter, walks the partition trie
to a Data.db offset, then decodes the partition (decompressing chunks through a
bounded immutable chunk cache when compressed). Streaming reads walk Data.db directly with
constant per-partition memory. The reader measures the immutable Data.db once,
when it opens; point reads, scans and clustering reads all use that length and
never measure the file again, so a file cut short afterwards fails the read
instead of ending it early (`specs/overview.md`, "Point-read probe cost").

## Legacy nanosecond timestamps (t_cf637b6e)

SSTables written before t_cf637b6e can hold Accord timestamps in
nanoseconds. `DataReader` normalises every decoded timestamp (cell, liveness,
row, complex and partition deletion) with `ferrosa_common::normalize_cell_ts`,
so readers only ever see microseconds. Two headers are kept:

- `SSTableReader::stored_header()` is Statistics.db as written: its
  `min_timestamp` is the delta base, and a `DataReader` must be built from it.
- `SSTableReader::header()` has normalised bounds (exact for ns-only files,
  widened for mixed or unknown-max files) and is what compaction, purge and
  metadata use.

`may_hold_legacy_ns_timestamps()` reports a file whose stored bounds show
legacy values; `count_legacy_ns_timestamps()` decodes the file once and
counts them. Each `DataReader` adds what it normalised to the
`sstable` source of the counter when dropped.

## Error size

`resident_cache::flight::FlightError` carries its message as `Box<str>`
(24 B, was 32) to stay under the `large-error-threshold` of 25 set in
`clippy.toml` (t_6e068600).

## Public API (key entry points)

| Area | Items |
|------|-------|
| I/O traits | `ReadAt`, `WriteAt`, `FileReadAt`, `FileWriteAt` |
| Direct I/O | `direct::DirectWriter` (page-cache-bypassing sequential writer: O_DIRECT/`F_NOCACHE`), `direct::DirectReadFile`, `DirectMode`, `direct_write_{fallbacks,files,bytes}_total`, `direct_read_{fallbacks,files,bytes}_total` |
| DIO alignment probe | `dio_align::{resolve_block, probe, block_for, ProbeResult, TooLarge, MAX_BLOCK}`, `dio_align::dio_align_probe_fallbacks_total` |
| Write pump | `pump::PumpConfig` (`from_env`, `effective_segment`), `pump::{SEGMENT_BYTES_ENV, QUEUE_DEPTH_ENV}`; `pump::{AlignedPump, SegmentSink, FileSink, AbortSignal, NeverAbort}` (T-033, `pub`); metrics `pump::write_pump_{blocked_seconds_total_free, inflight_segments, stalls_total, aborts_total, sync_fallbacks_total}` |
| Scan / read-ahead | `scan::ReadAheadReader::{new, with_prefetch}`, `FileReadAt::{open_scan, is_scan}`, `scan::parse_scan_window` |
| Reader | `SSTableReader::{open, get_partition, get_clustering_row, may_contain_key, partitions_iter, seek_to_token, salvage, validate_data_extent, load_crc_table, load_digest, verify_digest}`, `SSTableComponents` |
| Writer | `SSTableWriter::{new, new_file_backed, add_partition, finish, finish_to_directory}`, `WriteOptions`, `SSTableOutput`, `SSTableOutputFiles` |
| Checksums | `checksum::{DigestCrc32, ChunkCrc, ChunkCrcTable, digest_bytes, format_digest, parse_digest, compute_chunk_crc}` |
| Types | `Partition`, `Row`, `LivenessInfo`, `DeletionTime`, `Compression` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-common`** — `Token`, `DecoratedKey`, `PartitionKey`, `CellValue`,
  Murmur3 hashing, `Error`/`Result` (the shared types the format encodes).

External: `crc32fast`, `crossbeam-channel` (the `depth >= 1` write pump's
`full`/`free`/error channels and stall-watchdog `select!`, T-033 — D7), `libc`
(O_DIRECT/`F_NOCACHE`/`posix_fadvise`/`pwritev` for `direct::DirectWriter` and
`pump::FileSink`), `arc-swap` (published immutable cache slots), `flate2`
(decodes Cassandra Deflate chunks), `lru`, `lz4_flex`, `memmap2`, `rayon`,
`snap` (decodes Cassandra Snappy chunks), `tracing` (loud
fallback logging), `zstd` (>= 0.14.3, resets reused stream contexts so an
abandoned compression cannot leak into the next chunk). **No async runtime** — positional I/O is
synchronous; S3 wrappers live in `ferrosa-storage`.

**Called by** (crates that depend on this):

- `ferrosa-cdc`, `ferrosa-cluster`, `ferrosa-cql`, `ferrosa-ctl`, `ferrosa-graph`,
  `ferrosa-index-builder`, `ferrosa-loadgen`, `ferrosa-postgres`,
  `ferrosa-row-bridge`, `ferrosa-schema`, `ferrosa-sparql`, `ferrosa-storage`,
  `ferrosa-worker`.

## Tests

In-crate unit tests across every module (trie, data codec, varint, bloom,
byte-comparable, statistics, reader/writer round-trips) plus integration suites:
`tests/cassandra_compat.rs` (binary-exact oracle vs Cassandra fixtures),
`tests/property_tests.rs` (proptest round-trips), and
`tests/p0_production_disk_replay.rs` (real on-disk replay regression).

### Write pump tests (`pump_sync_`, `pump_async_`, `pump_loom_`, `pump_stress_`)

`pump_sync_*` (depth 0, T-032) and `pump_async_*` (depth ≥ 1, T-033/T-034)
live in `src/pump.rs` under `#[cfg(test)]`, plus `tests/pump_sync_alloc.rs`,
`tests/pump_async_alloc.rs`, `tests/pump_loom.rs` and `tests/pump_stress.rs`
(all require `--features test-support`). The `pump_async_` suite covers: the
full 11-`Fault` `FaultySink` matrix (5 hard failures — `Eio`, `Enospc`,
`Panic`, `FsyncFail`, `SetLenFail` — and the 6 silent corruptions) at depth
1–4 (T-034 completed the matrix; T-033 covered a subset); mode/depth parity
(0..=4 byte-identical to the same `RecordingSink`); bounded-in-flight-then-
blocks and one-permit-at-a-time resume (BP1/BP2/BP4 — 25 randomized gate
schedules by default, 10 000 under `--release`, all byte-identical; see
below); failure and abort while parked, both returning promptly with no
leaked thread (BP5/BP6/CD1); the stall watchdog firing exactly once past
`STALL_THRESHOLD` (shrunk to 50 ms under `cfg(test)`) with one WARN and one
recovery INFO (CD2/BP8); `pwritev` coalescing ≥ 3 contiguous segments into one
call, deterministically (5 segments split any way between at most two
flusher sweeps always leaves the larger sweep ≥ 3 — CD3); and an L6 park-count
contention budget via a `thread_local!` counter (CD4).

**Allocation (`pump_async_alloc.rs`).** Separates a fully deterministic
zero-allocation proof (writing exactly `depth` more never-recycled segments
after a one-segment channel warm-up) from two measurements under a real,
concurrently-running producer/flusher handoff: an unthrottled sink (small,
scheduler-jitter-bounded residue) and a permit-gated sink forcing a genuine
park on almost every write. T-034 replaced the stall watchdog's
`crossbeam_channel::after()` (ST-16: allocated a fresh one-shot timer channel
on every genuine park) with `select!`'s own `default(duration)` arm, which
removes that specific allocation — but **does not** make a genuine park
allocation-free outright: isolated measurement against bare
`crossbeam_channel` found that `select!` itself, and a plain non-`select!`
`Receiver::recv()` alike, cost roughly one allocation of their own on every
genuine park (most likely a fresh wait-queue node, since a parked waiter
needs a stable heap address the wake side can find and the previous park's
node cannot be reused). This is a property of `crossbeam_channel` itself,
independent of `after()`, and out of scope here (decisions.md D2 already
names the fix — a hand-rolled SPSC ring — and defers it, "gated on data, not
done up front"). `pump_async_alloc.rs`'s module doc has the exact numbers;
its tests assert a tight, park-count-proportional bound, not a literal zero,
under sustained backpressure.

**Concurrency model (`tests/pump_loom.rs`, `--features loom`-only).** A
`loom` model of the producer/flusher protocol (decisions.md D2/D7): one
producer, one flusher, `depth` ∈ {1, 2}, with a flusher error and a flusher
panic injected at every segment index across every interleaving
`loom::model` explores. Since loom cannot instrument `crossbeam_channel`'s
own internals, the model runs against a small `loom::sync`-based channel
shim (`send`/`recv`/`try_recv`/`select2`), not the real crossbeam-backed
pump — see the file's module doc for why that is still a faithful test of
the *protocol's* liveness and exactly-once-accounting properties. `loom` is
an *optional* dependency gated by this crate's own `loom` Cargo feature, not
the `RUSTFLAGS="--cfg loom"` + unconditional-dev-dependency convention loom's
own docs usually recommend: this crate depends on `ferrosa-common`, which
depends on `tokio`, and `tokio` has its own internal `#[cfg(loom)]`-gated
code that only compiles correctly under tokio's OWN loom test harness setup
— a global `RUSTFLAGS` cfg reaches `tokio` too and breaks its build
(confirmed directly: `unresolved import crate::sync::AtomicWaker` in
`tokio::task::local`). The Cargo feature scopes cleanly to this crate alone.
Run with `cargo test -p ferrosa-sstable --release --features
test-support,loom pump_loom_`.

**Stress (`tests/pump_stress.rs`).** 64 concurrently open pumps, each with an
independently randomized segment size, queue depth, byte count and (for
about half of them) one injected `Fault`, inside a 60 s wall budget enforced
by `Receiver::recv_timeout` against a shrinking deadline (never an unbounded
`join()`). Asserts every pump reports an outcome, `pump::live_flusher_threads()`
(new T-034 test-only instrumentation — a `Drop` guard around each flusher
thread's body) returns to `0` once every pump is dropped, and a process-wide
peak-tracking allocator's high-water mark stays within a generous multiple of
`sum over pumps of (depth + 1) * segment`. Uses `StressSink`, a fault-capable
sink that folds bytes into a running CRC32 instead of retaining them like
`RecordingSink` does, so the test double's own memory doesn't dominate the
measurement. Run with `cargo test -p ferrosa-sstable --release --features
test-support pump_stress_`.

### Writer test oracle (T-035) and the golden SSTable corpus

`tests/oracle.rs` freezes today's `SSTableWriter` output as a byte-exact
oracle, ahead of later write-pump packets (T-030-series,
`ferrosa-suite/specs/sstable-write-pump/`) rewriting how `writer.rs` produces
`Data.db`. It drives the writer's existing public API (`SSTableWriter::new` +
`finish`, and `new_file_backed` + `finish_to_directory`) rather than a copied
implementation — see the module doc in
`tests/support/legacy_writer.rs` for why a verbatim internals copy wasn't
worth it at this commit.

- `tests/support/generators.rs` — proptest generators for synthetic
  `(schema, WriteOptions, partitions)` inputs: 0-5 clustering columns (fixed-
  and variable-length CQL types), static rows, row/partition deletions,
  TTL/expiring cells, simple and complex (non-frozen collection) columns,
  empty values, and row bodies from 0 B up to ~256 KiB. Reuses
  `ferrosa_common::test_generators::arb_decorated_key` (the `test-generators`
  feature) for partition keys rather than hand-rolling one.
- `tests/support/legacy_writer.rs` — `ComponentBytes`, `legacy_write`/
  `legacy_write_file_backed` (the two writer entry points, captured into one
  shape), and `assert_components_identical` (names the first differing
  component and byte offset).
- `tests/support/golden.rs` — the `CASES` table (~20 small SSTables:
  uncompressed and every supported codec, chunk sizes 4K/16K/64K, file-backed
  and in-memory, plus deliberate large-row and chunk-straddling cases) and
  the read/write helpers for `tests/golden/<case name>/`.
- `tests/golden/` — the checked-in corpus: one directory per case
  (`Data.db`, `Partitions.db`, `Rows.db`, `Filter.db`, `Statistics.db`,
  `CompressionInfo.db` when compressed, `TOC.txt`) plus `manifest.txt`
  (seed, options, and a SHA-256 per component).
- `tests/golden_regen.rs` — regenerates the corpus. **Never runs
  destructively in normal `cargo test`/CI**: only
  `FERROSA_REGEN_GOLDEN=1 cargo test -p ferrosa-sstable --test golden_regen
  -- --nocapture` rewrites `tests/golden/`. Without the env var it still
  checks the manifest matches `CASES`, so it's a real assertion either way,
  never a silent no-op.

`oracle_*` tests (`tests/oracle.rs`): `oracle_golden_reproduction` (today's
writer reproduces every golden file byte-for-byte),
`oracle_file_backed_matches_in_memory` (the two writer entry points agree,
1000 proptest cases), and `oracle_golden_reads_back_through_reader` (golden
files read back through `SSTableReader` with the expected partition/row
counts).

### `compress_into` (T-036)

`compress_into_*` tests in `src/compression.rs` (`compress_into_matches_compress_{none,lz4,zstd}`
plus their `_prop_*` proptest siblings over input lengths `0..=65536`, and
`compress_into_dst_too_small_errs`) prove `compress_into`'s output is
byte-identical to `compress`'s and that an undersized `dst` errors without
writing anything. `tests/compress_into_alloc.rs` is a separate integration
test binary with its own counting `#[global_allocator]`
(`compress_into_alloc_{none,zstd}_is_zero_after_warmup`,
`compress_into_alloc_lz4_is_one_bounded_allocation_per_call_not_zero`) that
proves `None`/`Zstd` allocate nothing after their first call and documents
`Lz4`'s one-allocation-per-call floor (see "What's implemented" above).

### Row encoding tests (T-037)

`row_encode_*` tests: `tests/row_encode.rs` has
`row_encode_size_counter_matches_written` (1000-case proptest: the size
computed by `SizeCounter` always equals the bytes the write pass actually
produces — enforced live by `encode_row_body`'s `debug_assert_eq!`) and
`row_encode_out_of_order_complex_cells_match_sorted_output` (shuffled
complex-column cell input still serializes identically to already-sorted
input). `tests/row_encode_alloc.rs` uses a counting `#[global_allocator]`
to assert zero allocations serializing rows into an already-warm writer, for
single-column clustering, multi-column clustering, and a complex column —
driven through `SSTableWriter::serialize_rows_for_test` (`#[doc(hidden)]`),
which isolates row-body encoding from `add_partition`'s Partitions.db
key-trie/bloom-filter insert (real, but not this packet's scope, and not a
constant cost per call — see the module doc for the measurement it took to
rule that path out).

### Row encoding: size-then-write, no per-row allocation (T-037)

`SSTableWriter::serialize_row` no longer builds a `row_body: Vec<u8>` scratch
buffer per row. The row-body serializers (`push_unsigned_vint_to`,
`write_columns_subset`, `write_complex_deletion`, `serialize_cell`) are
generic over a `RowSink` trait (`put`/`put_byte`); `encode_row_body` runs
once against a `SizeCounter` (counts bytes, allocates nothing) to learn the
row body's length, writes the size vints, then runs the identical function
again against the real `DataBuffer`. A `debug_assert_eq!` catches any
divergence between the two passes. `split_u16_prefixed` (multi-column
clustering) is an iterator, not a `Vec<&[u8]>`.

**Complex-column element order.** Cassandra requires a complex column's
element cells in cell-path order. Two of ferrosa-storage's cell-producing
paths already guarantee this — `merge.rs::merge_rows` (cross-source/
compaction merge) explicitly re-sorts by `(col_idx, path)`, and
`memtable/sharded.rs::merge_row_into_partition` (read-modify-write) inserts
via a `(col_idx, path)`-keyed binary search — but a **freshly inserted**
row's cells come from `ferrosa-row-bridge::collection::build_collection_cells`,
which emits elements in the CQL value's wire order (relying on the driver to
have pre-sorted a `Set`, and doing no path-order sort at all for a `Map` or
`List`) and can reach a brand-new partition (`rows: vec![row]`) without going
through either merge path. So `encode_row_body` does not trust the input:
it clears and refills the writer's reusable `complex_order_scratch: Vec<usize>`
(indices into `row.cells`, sorted by path) for each complex-column run instead
of assuming order and `debug_assert`-ing it — the scratch is allocated once
and reused across rows and runs, never per row.

This work also fixed a real allocation bug it exposed: `crate::marshal::
collection_value_type` built a throwaway `Vec<&str>` (via `top_level_args`)
on every call; since `encode_row_body` runs twice per row, that doubled an
existing per-row allocation into two. `top_level_args` is now an
allocation-free iterator (`ferrosa-sstable/tests/row_encode_alloc.rs`
`RE3` caught this via a counting `#[global_allocator]`).

## Specs

- [Architecture overview](specs/overview.md) — module map, data flow, invariants
- [FMEA / known issues](specs/fmea.md) — failure modes + scope gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later

## Metadata allocation bounds (T-081)

File-backed writers retain one aligned segment for each Partitions.db, Rows.db
and uncompressed CRC.db output. They never accumulate complete encoded indexes
or CRC tables. The trie keeps only its active key frontier: branch descriptors,
completed sibling pointers, the previous key, and at most one page of encoded
node scratch. The initial frontier covers 64-byte keys (65 descriptors and
16,640 child slots); longer keys can grow depth/key storage, and unusually deep
branching can grow the child arena. These allocations depend on live key shape,
not completed table output, and remain reusable. Key bounds and row-column
scratch similarly retain their largest observed shape. Bloom's existing fixed
10,000-key estimate allocates its bitset once; this packet changes serialization,
not Bloom sizing or false-positive semantics.

Open initializes Crossbeam's cached Context and selector capacity on both pump
threads. It also exercises the producer's real timed park path before writes
begin, because a zero-duration select does not initialize that path. The
`FERROSA_SSTABLE_PUMP_WAIT_WARMUP_TIMEOUT_MS` setting bounds this one-time
startup wait (default 1 ms, valid 1–100 ms); invalid values log an error and
fall back to the default. Built-in abort signals only disconnect a one-slot
channel, avoiding rendezvous select packets while preserving wakeups for every
receiver. The unchanged 64 MiB row test measures zero allocations; existing
pump allocation and cancellation gates remain unchanged. The compressed
steady-state gate still detects one Rayon external-job injection allocation
per measured run; that scheduling issue remains separate from metadata
serialization.

`CompressionInfo::read` rejects negative signed fields, non-positive chunk
lengths, inconsistent chunk counts, and offset lists that are not zero-based
and strictly increasing. One extra offset is accepted: Cassandra's compaction
writer ends with an empty chunk (no payload, CRC32 of nothing) that its own
reader never addresses. The offset is kept as the end of the last data chunk,
and `CompressionInfo::data_chunk_count()` (used for write-through and
residency) excludes it. It validates the encoded option/offset extents before
walking them or allocating the offset vector. The `fuzz/` package keeps
`sstable_offsets` and `checksum_parsing` targets seeded from the checked-in
golden SSTables; the offset target pairs mutated metadata with the golden
Data.db and compares any accepted chunk reads with the golden decoded bytes.

The process-start writer tuning variables, configurable maxima, defaults, and
allocation guards are listed in [Runtime tuning](#runtime-tuning).

A schema's explicit `compression.chunk_length_kb` setting takes precedence over
the chunk-size environment variable. Larger chunks reduce chunk and index
operations while increasing read amplification. File-format values such as
CRC width, offset encoding, chunk ordering, and row serialization flags remain
fixed for compatibility.
Test-support pump hooks are scoped by output directory and wrap each real sink
once at open. Integration tests can record effective segment/depth/mode or inject
backpressure without process environment changes; guards unregister on drop.
Production builds do not include the hook registry or its locks.

### Pump wiring acceptance (T-045)

Fixed component labels count pump opens by I/O mode, successful physical bytes (including padding), and sink write requests. The counters use atomics and resolve labels once per file; no per-write allocation or registry lock is added. Scoped test traces preserve real file I/O and detect known legacy component-write routes.

File-backed flush and compaction publication compare the producer's `Digest.crc32`
with a digest recomputed from staged `Data.db` bytes before promotion. This check
is unconditional; `FERROSA_COMPACTION_VERIFY_OUTPUT` controls only the separate
row/partition count walk.

## Backpressure coverage (T-041)

A path-scoped test sink wraps the actual file writer. The bounded `WriteGate`
fixture retains counters and permits, never payload bytes. Tests gate each
component for all three codecs and compare all output bytes against the
ungated writer, gate compression independently of Data.db, pin the ring at
`depth + 1` owned segments, and check the final CompressionInfo header patch.
A gated file source through the real `ReadAheadReader` proves a blocked
producer stops pulling after its current window plus one prefetch. A deliberate
60-second stall is in `::slow::`; release resumes progress without loss/reorder.

Invalid pump environment settings log ERROR once and retain safe defaults.
Valid alignment normalization logs configured/effective sizes at WARN. A
flusher I/O failure observed through a disconnected free channel now preserves
the original device cause. Cancellation cannot interrupt an arbitrary device
syscall: shutdown joins after that call returns or the controlled gate releases.

The isolated `backpressure_memory` integration binary measures live heap, RSS,
and ungated/resumed real-file throughput. Its measurements apply to the pump;
queue/memtable counters alone are not evidence of engine-wide RSS or throughput.

Read-ahead payload buffers are now reused by moving the old window through the
existing request channel. Two buffers support current data plus one prefetch;
both are bounded at open, including random-seek/error/cancel paths.

The strict repeated-backpressure gate measured 96 free-segment waits across 32
three-segment submissions into a two-segment ring: zero allocation events and
zero allocated bytes (0 bytes/wait). This supersedes the earlier T-034 residual
park-allocation claim for the measured built-in `NeverAbort` path. Custom abort
implementations and transport/read-ahead allocation surfaces remain separate.

## Incremental compaction cursors (2026-10-23)

`SSTableWriter::begin_partition`, `write_partition_row` and `end_partition`
accept a partition header followed by individually validated rows, writing
directly to the existing staging sinks. A failed row poisons the writer; an
unfinished or failed streamed partition cannot finish. Streamed clustered
partitions index every row; the existing owned `add_partition` path keeps its
row-index threshold and golden encoding.

`SSTableReader::scan_iter` owns reusable compressed and decompressed/CRC buffers
and bypasses shared chunk-cache locks. `next_clustered_row_into` reuses caller-
owned clustering, cell, path and value storage. It fully decodes and validates
values; EOF before the partition end marker is an error. New maxima and varying
row shapes may grow buffers, while fixed-shape steady scans reuse them.

`next_clustered_row_metadata_into` exposes liveness/identity plus `ValueSpan`
offsets for compaction. Its value slots describe presence and contain empty
placeholders until `read_value_span` fetches the selected opaque bytes. Skipping
still traverses/validates every checksum chunk through `ReadAt::validate_range`;
this is not permission to ignore corrupt losing values. Read-ahead readers
support bounded refills when a descriptor revisits an earlier value.
`next_clustered_row_pending_into` checks bounds first and requires its caller to
fetch or validate every span before advancing or publishing the row. Compaction
uses this contract to validate winners during fetch and unread values, including
schema-dropped columns, before source advancement.

The cache-backed point-read APIs remain available. No dependency was added.
`tests/scan_cursor.rs` checks Data.db encoding parity, exact values, BTI point
lookups, pull-driven reads, steady allocation budgets, codec variants, and
unfinished/failed-writer and truncation errors.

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

Both cell materialization and projection skipping reject unknown cell-flag bits before interpreting payloads. Writers retain the existing cell encoding; this reader gate does not add sequence-first reconciliation or a new generation field.

### Point-read cache synchronization

File-descriptor and verified/decompressed chunk hits read immutable published
maps, share the existing Arc payloads and update atomic recency. Cold insertions
and invalidations still serialize; chunk count/estimated-byte budgets and FD
capacity remain enforced. Decompression, CRC checks and positional I/O retain
their existing semantics. Old published entries are released outside writer
guards. Snapshots and caller-held Arcs can retain evicted resources; cache
budgets describe cache ownership, not process RSS. Cold duplicate opens/decodes
and an open racing invalidation are not canceled by these snapshots.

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

## Index memory policy (2026-12-04)

Small immutable index components are loaded once into a shared buffer, up to
`FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES` (default 16 MiB). The bytes move into
an `Arc` owner and `read_exact_slice` returns borrowed slices. All resident
index buffers share `FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES`, defaulting to
half the effective physical/cgroup memory limit. Reservations stay live until
the final buffer owner drops; concurrent opens cannot exceed that byte budget.

Larger indexes use normal read-only, demand-paged mappings up to
`FERROSA_SSTABLE_INDEX_MMAP_MAX_BYTES`, also defaulting to half effective
memory. The kernel can reclaim file-backed pages; the mapping does not lock
them into physical RAM. An explicit zero disables the corresponding path.
Exhausted buffer reservations fall back to mapping; files above the mapping
limit, or mapping failures, use bounded positional I/O. Data.db remains on its
existing I/O path. Memory discovery is memoized; lookup does not query the OS.
Linux honors cgroup v1/v2 membership and ancestor limits, bounded by physical
memory; macOS reads total memory once. If discovery is unavailable, automatic
memory limits resolve to zero and explicit byte overrides remain available.

Recovery and integrity-validation opens bypass whole-index heap buffering,
including for small components: they use read-only mappings within the configured
mapping limit, or bounded positional reads. A reader retained in the recovery
pool keeps that policy when reused by queries. Ordinary query opens retain the
small-index buffer policy above. Bloom/compression/checksum metadata retain their
existing representations; this does not claim constant memory for all metadata.

## Immutable extents and independent verification

SSTable readers capture the generation's data and partition-index lengths once. Point-read adapters reuse those logical extents, including after local-file rehydration; generic `FileReadAt` length queries retain their dynamic behavior.

`SSTableReader::verify_integrity` hashes independently read stored bytes while validating chunk checksums and framing or full row decoding. It bypasses shared chunk caches, traverses skipped bytes, reuses chunk scratch, and retains at most 19 bytes of parser lookbehind in addition to the current decoded chunk. Supported chunk sizes remain bounded by the writer's working-unit limit and codec output bound. Successful validation returns a private-constructor receipt borrowed from the exact reader; it cannot outlive that owner. Explicit legacy digest-only APIs remain available.

File-backed writers can use `finish_for_publication` to delegate their enabled partition-count check to the publisher's mandatory independent pass. The output retains that required count. Standalone finish methods keep their existing immediate check. `map_readers` moves parsed metadata and caches when the caller preserves component bytes, such as a controlled rename; it does not validate different replacement data.

The receipt also reports `raw_bytes()`, the stored `Data.db` bytes the pass read from the backing file. A completed pass reads each stored byte once, so the value equals the file length; the storage engine reports it as read I/O per purpose (`ferrosa_storage_sstable_read_pass_bytes_total`).

A sequential scan cursor (`PartitionIter` over a scan source) holds two verified chunks: the current one and the one before it. A consumer that reads a row's metadata ahead of its values, as the compaction merge does, steps back one chunk whenever the metadata ends in the next chunk; that step is a buffer swap, not a second read and decompression. `ReadAheadReader::read_stats` (`ScanReadStats`: `window_bytes`, `sparse_bytes`, `discarded_prefetch_bytes`) and `FileReadAt::scan_read_stats` report what a scan reader fetched from its file, and `SSTableReader::data_source_file` gives a caller access to that accounting.

Compaction cache peeks export separate relaxed-atomic hit/miss counters and
logical resident bytes. They do not inflate foreground cache-hit totals. These
are logical chunk observations, not physical device reads or compressed bytes.

## Index buffer and mapping ceilings

`FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES` (default 16 MiB; TOML `[storage] index_buffer_max_bytes`) is the largest index component loaded once into a shared heap buffer. `FERROSA_SSTABLE_INDEX_MMAP_MAX_BYTES` (default half of effective memory; TOML `[storage] index_mmap_max_bytes`) is the largest served from a whole-file map. `FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES` (default half of effective memory; TOML `[storage] index_buffer_budget_bytes`) is the budget shared by buffered indexes and locked mapped index pages. `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT` (default on; TOML `[storage] index_mmap_lock_resident`) is the page-lock switch below. A value that is set but malformed is an error naming the variable: `io::validate_index_env` reports it at startup and an index open returns it as `InvalidData`. It is never replaced by the default. (Before 2026-12-14 a malformed budget value silently fell back to the default.)

## Resident mapped index pages read inline (2026-12-14)

A resident-only read (`ferrosa_common::read_scope`) used to refuse every read of a
mapped index with `ReadRefusal::IndexMapped`, because a demand-paged mapping can
fault to the device. The coordinator then handed the read to a blocking thread.
In lab run lab-735c-20261214 that was about 39% of all local reads, while
data-cache misses were under 0.1%: the pages were resident, and the hop guarded
against a fault that almost never happened.

`index_residency` makes residency a guarantee instead of a guess. Each mapping
carries a bitmap with one atomic bit per OS page. When a read on the blocking
path (outside any read scope) has touched a range, the pages it spans are
`mlock`ed, their bytes are reserved from the shared index budget, and only then
are their bits set. A locked page cannot be evicted, so a resident-only read
whose whole range has its bits set is served from the mapping inline with no
syscall; any other mapped read is refused as before. A `mincore` probe was not
used: it races with eviction.

When the lock cannot be taken (budget exhausted, `RLIMIT_MEMLOCK`, `EPERM`) or
the switch is off, the bits stay clear and the behaviour is the old hop. Each
refusal is counted in `ferrosa_sstable_index_page_lock_refused_total{reason}`
(`disabled`, `budget`, `memlock_limit`, `permission`, `other`), the locked bytes
are the gauge `ferrosa_sstable_index_locked_bytes`, and a WARN is logged on the
edges only (started failing, reason changed, recovered). A `memlock_limit` or
`permission` WARN names the fix: raise `LimitMEMLOCK` (systemd) or `ulimit -l`.
Pages stay locked until the mapping is dropped (unmapping unlocks them, and
the reservation is released after that), or until the budget needs room. When
a lock is refused for budget, the coldest locked pages on that budget are
unlocked and the lock is retried once. Coldness is CLOCK over an access bit per
page, which an inline read sets with a relaxed store. Unlocking clears the
page's bit, waits with `read_scope::quiesce` until every inline reader that
could have seen the bit set has left its scope, then calls `munlock` and
releases the bytes. An inline read therefore never touches an unlocked page.
An unlocked page hops on its next read and is locked again. Unlocks are counted
in `ferrosa_sstable_index_page_unlocked_total{reason}`. The drain is bounded
by `FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS` (TOML `[storage]
index_unlock_drain_timeout_ms`, default 1000). Past it, the unlock is abandoned
with the pages still locked, and
`ferrosa_sstable_index_page_unlock_drain_timeouts_total` counts it, with a WARN
on the edges.

### Why a mapped read was refused, and locking new generations ahead (t_bdad08a4)

Every resident-only read whose first refusal is a mapped index read is counted
in `ferrosa_sstable_index_mapped_refusals_total{cause}`. The cause is read from
the refused pages' history on the refusal path only (the gate stays loads):

| cause | meaning |
|---|---|
| `cold_mapping` | no read has locked a page of this generation yet (the footer and root its opener read do not count) |
| `first_touch` | other pages are locked; these never were |
| `refused_before` | an inline read was refused on these pages and nothing locked them since |
| `unlocked` | these pages were locked and cold-page eviction unlocked them |
| `lock_refused` | the last lock of this mapping's pages was refused (budget, `RLIMIT_MEMLOCK`, permission) |
| `lock_disabled` | page locking is off |

After #743 the remaining ~2% of `index_mapped` hand-offs had no lock refusal
behind them: they were the first reads of new generations, whose index no read
had locked yet. An earlier fix locked each new generation's whole index ahead
of publication from free budget. It is removed: it assumed a new index fits,
and filled the budget with whole files whether or not reads used them. A new
generation's index pages now lock as reads touch them, and cold pages are
evicted for room (`cold_mapping` counts the first refusal of a generation no
read has used). Locking a flush's index pages as they are written, with the
same eviction, is the open alternative.

The `memlock_limit` and `permission` refusals are tested against the real
kernel: `index_residency::memlock_tests` re-runs the test binary as a child
that lowers its own `RLIMIT_MEMLOCK`. A limit below the range gives `ENOMEM`
(Linux) or `EAGAIN` (macOS), both `memlock_limit`; a limit of zero gives
`EPERM` (`permission`) on Linux and `EAGAIN` on macOS, which has no
"not permitted" errno for `mlock`.

`cargo bench -p ferrosa-sstable --bench mapped_index_inline` compares one 4 KiB
locked mapped read on a tokio worker inline against a `spawn_blocking` round
trip.

## `fnf` data files (2026-12-12)

`src/fnf/` is version 1 of the Ferrosa native format proposed in ADR-022
(`specs/decisions/022-ferrosa-native-sstable-format.md`). **It is a preview.**
`SSTableWriter` writes it when `WriteOptions.format` is `SstableFormat::Fnf`,
and `SSTableReader::open` reads it, telling the two formats apart by the first
eight bytes of `Data.db`. BTI is the default; nothing changes for a table that
does not select `fnf`.

How version 1 works:

- A frame body holds the bytes of a partition **in the BTI encoding**. The
  frames of a file, with their heads removed, are exactly the bytes an
  uncompressed BTI `Data.db` would hold. So `Partitions.db`, `Rows.db`,
  `Filter.db` and `Statistics.db` are byte-identical to those of an
  uncompressed BTI table, and every position in them means the same thing.
- A partition is a chain of frames of at most 32 KiB of body each. Each frame
  carries a CRC32C, checked on every read.
- A slot directory after the last frame maps a position in the partition
  stream to a frame: one 16-byte entry per slot, a slot being at least 32 KiB
  of stream starting at a frame boundary. A point read fetches and verifies
  one slot.
- A file whose footer or directory is missing or damaged is **refused by the
  reader**, so the engine excludes it and re-fetches it as it does a cut BTI
  file. `Directory::open` and `Directory::rebuild` can still walk its frames
  and report the whole partitions before the first frame that does not
  verify; that is for a salvage tool, which is not built.

What it shares with BTI, so a table can be swapped between the two:

- **Compression.** The table's codec (LZ4, Zstd, none) is applied to each
  frame body (`fnf::pack`). The header names the codec; a frame that does not
  shrink is stored as written. There is no `CompressionInfo.db`.
- **Caching.** A decoded slot is cached as a decompressed BTI chunk is: in the
  process-wide resident cache, so a cached point read completes on the
  storage engine's inline path. `fnf` files are not written through: a new
  one's slots load on first read.
- **Every read path.** Point reads, partition iteration, scans, the
  compaction scan, digest and integrity verification.

Limits of version 1:

- **`CRC.db` is written but not used** for reads; the frames' own CRC32C is.
  `Digest.crc32` covers the stored file as for BTI.
- **`verify_integrity` reads the file twice** (digest pass, decode pass).
- A damaged frame fails the reads of its own slot only; a scan stops there.
- An `fnf` file is not byte-reproducible: its header carries a random file id.
- The record body of ADR-022, the in-file index, ranged-read chunk
  directory, encryption and integrity evidence are not built.

What exists:

| Module | What it does |
|---|---|
| `fnf::header` | 48-byte file header: magic, version, generation, partition-count hint, random 16-byte file id, CRC32C. |
| `fnf::footer` | 64-byte file footer: partition count, token range, data and index checksums, index location, CRC32C. |
| `fnf::frame` | One frame: sync word, length, CRC32C, kind, flags, chain position, back-pointer to the chain's head, opaque body. |
| `fnf::chain` | `ChainWriter` frames a partition as a chain of bounded frames; `reassemble` refuses a chain with a gap, no last frame, or no head. `ChainState::advance` is the same check one frame at a time, for a reader that starts mid-file. |
| `fnf::scan` | `Scanner` walks a data region with no index and yields whole partitions, damaged regions and an unfinished tail; `state_of` decides `Complete`, `Recoverable` or `Torn`. |
| `fnf::sniff_format` | Tells `fnf` from BTI by the header magic. |
| `fnf::framer` | `Framer` turns the partition stream into frames, then writes the slot directory and the footer. Full bodies wait in a batch of `FERROSA_SSTABLE_COMPRESSION_BATCH_CHUNKS` (the BTI chunk batch size); a full batch is compressed in parallel on the shared SSTable compression pool, then framed in the order written, so the file is byte for byte what one frame at a time produces. Memory is bounded by the batch. |
| `fnf::pack` | `FrameCodec` (the codec a header names) and `Packer`: compresses a frame body into a buffer of its own (`pack_owned`, callable from many threads), decompresses one into a bounded buffer. |
| `fnf::directory` | `Directory` maps stream positions to frames, reads and verifies one slot, opens a file (`Complete`) or rebuilds from its frames (`Recoverable`). Each entry (format `FRSSTD02`, 28 bytes) records the chain state at its slot's first frame; a slot is served only if its frames walk the chain from that state to the next slot's, so a frame with a valid CRC32C but a wrong position, back-pointer or LAST flag is refused, inside a slot and across a slot boundary. A rebuild stops at the first broken chain, and costs the same per partition however large the file is: it records where the last whole partition ended and cuts the directory back once at the end. |
| `reader::fnf_source` | Presents an `fnf` file to the BTI decoder as the partition stream. |

Rules the code holds:

- No frame, header or footer is returned before its CRC32C passes.
- A frame's length is bounded by a limit the reader supplies, before any byte
  past the 12-byte prefix is read. A length from the file never sizes a read.
- After a frame that does not verify, the scan resumes only where two
  consecutive frames verify. A lone frame after damage, including the last
  frame of a file, is not trusted.
- A partition with a frame missing is reported as damage. It is never returned
  as a shorter partition.

All integers are little-endian. The format version is 1 and may change.

Tests: `tests/fnf_framing.rs` (33 tests, two of them properties) for the
framing layer; each names the ADR-022 property or the Lean theorem it checks
(`specs/lean4/Ferrosa/Storage/Format.lean`, `ObjectFormat.lean`).
`tests/fnf_table.rs` (19 tests, three of them properties) for whole tables:
the oracle is the BTI writer with compression off, which must produce the
same index components and the same partitions for any generated table, in
memory and file-backed; plus damage, missing-footer and cut-file cases.

New dependency: `crc32c` (CRC32C, Castagnoli). BTI keeps CRC32 through
`crc32fast`, which is what Cassandra writes.
## Projected reads keep every cell's liveness (t_f78d3899)

`next_partition_projected` decodes the cells in `wanted` whole. Every other cell
is decoded for its metadata only (flags, timestamp, TTL, local deletion time,
complex path) and its value bytes are skipped (`DataReader::read_cell_elided`);
the row holds it with an empty value. A projected row therefore merges and
answers `Row::is_visible_at` exactly as the full row does. Consumers must decode
only the wanted ordinals (`ferrosa_row_bridge::projected_storage_to_table`).

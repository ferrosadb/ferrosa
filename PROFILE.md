# Profiling Ferrosa

This guide is for testing an optimized Ferrosa process and tuning its profiling
at runtime. The diagnostic build keeps full DWARF symbols and compiles jemalloc
with heap profiling support. Heap profiling is opt-in at process startup through
`_RJEM_MALLOC_CONF`; changing its settings does not require recompiling.
The `profiling` Cargo profile and the `ferrosa/profiling` Cargo feature are
build-time choices. They provide optimized DWARF symbols and jemalloc profiler
support; they do not force a sampling rate or begin heap dumps by themselves.

## Build

Use the curated shippable feature set plus the diagnostic allocator feature:

```bash
cargo build --locked --profile profiling \
  --target x86_64-unknown-linux-musl \
  -p ferrosa --bin ferrosa \
  --features ferrosa/full,ferrosa/profiling
```

`profiling` inherits release optimizations and retains full debug information.
`ferrosa/profiling` compiles jemalloc's heap profiler into the binary. Normal
release builds do not enable that feature and continue to use the optimized,
stripped release path. Do not use `--all-features`: it includes test-only and
unfinished features.

The installer publishes the OCI archive separately for amd64 and arm64. Choose
the architecture-specific download link from the profiling-image workflow
summary, then load it with `podman load -i oci.tar` (or the OCI tool used by your
test host).

## Test runtime heap profiling

Run a short process with `_RJEM_MALLOC_CONF` set. `prof_final:true` writes a heap
profile when the process exits:

```bash
mkdir -p /tmp/ferrosa-profiles
_RJEM_MALLOC_CONF='dirty_decay_ms:0,muzzy_decay_ms:0,prof:true,prof_active:true,prof_final:true,prof_prefix:/tmp/ferrosa-profiles/ferrosa' \
  ./target/x86_64-unknown-linux-musl/profiling/ferrosa --version
ls -l /tmp/ferrosa-profiles
```

This is also a build smoke test: a profiling binary should create a `.heap`
file. The installer image job runs this check before publishing each OCI image.

For a workload test, set the same environment on the Ferrosa process, run the
representative workload, then stop it cleanly to request the final dump. In a
container, pass the value with `podman run --env _RJEM_MALLOC_CONF='...' ...`. Mount a
writable host directory at the chosen `prof_prefix` location to retain the dump
outside the container.

The build prefixes jemalloc symbols with `_rjem_`, so its environment variable
is `_RJEM_MALLOC_CONF`. Jemalloc processes environment options after Ferrosa's
link-time defaults; include `dirty_decay_ms:0,muzzy_decay_ms:0` explicitly when
you want those values to remain obvious alongside other settings.

## Runtime tunables

The settings below can be changed for another process, request, or host run
without rebuilding the binary. Jemalloc environment options apply when a new
process starts.

| Setting | What it changes | Example or default |
|---|---|---|
| `_RJEM_MALLOC_CONF` | jemalloc options; profiling support must be compiled into this diagnostic binary | `prof:true,prof_active:true,prof_final:true,prof_prefix:/tmp/ferrosa-profiles/ferrosa` |
| `prof_active` | Turns heap sampling on or off for the process | `true` |
| `lg_prof_sample` | Heap allocation sampling interval as a base-2 exponent; smaller values collect more samples and add more overhead | jemalloc default is `19` (about 512 KiB) |
| `prof_prefix` | Prefix and directory for jemalloc `.heap` files | Use a writable mounted directory |
| `prof_final` | Writes a final heap profile when the process exits | `true` for short test runs |
| `prof_gdump` | Requests additional heap dumps as allocated memory grows | Enable for growth investigations |
| `dirty_decay_ms`, `muzzy_decay_ms` | Controls how quickly freed pages are returned to the operating system | Ferrosa's link-time defaults are both `0` |
| `FERROSA_TELEMETRY_SAMPLE_RATE` | Fraction of tracing spans sampled by Ferrosa telemetry | Default `0.01` (1%); set per process |
| `/api/debug/flamechart?seconds=N` | Duration of the authenticated tracing activity chart | Default `5` seconds, capped at `60` |
| `RUST_LOG` | Runtime tracing log filter | For example, `info` or `ferrosa=debug` |

### Internode reconnect (ferrosa-net)

A lane whose peer connection drops retries quickly, then slowly and
indefinitely, until the peer returns or the peer is removed. A peer whose pool
could not be replaced is re-dialed by the heartbeat loop on the same schedule.
These are read when a retry cycle or probe is scheduled, so a changed value
applies to the next one. A value that is not a positive integer is ignored with
one warning per setting and the default is used.

| Environment variable | What it changes | Default |
|---|---|---:|
| `FERROSA_NET_RECONNECT_FAST_ATTEMPTS` | Connect attempts per fast-phase cycle (exponential backoff 1 s doubling to 30 s). After three exhausted cycles the lane enters slow-retry | `10` |
| `FERROSA_CONNECT_TIMEOUT_MS` | Bound on DNS resolution and on the TCP connect, each, for every outbound dial (fast reconnect, slow-retry probe, peer re-dial). The handshake keeps its own `FERROSA_HANDSHAKE_TIMEOUT_SECS`. One lane dial is therefore bounded by 2 x this + the handshake timeout (15 s at defaults), below the 30 s slow interval; the next probe is scheduled only after the previous dial ends, so cadence is interval + dial time, never stuck behind a hung connect | `5000` ms |
| `FERROSA_NET_RECONNECT_SLOW_INTERVAL_MS` | Interval between single-attempt probes in slow-retry, and the cap on a pool-less peer's re-dial backoff. Up to 25% random jitter is added so nodes do not dial in lockstep | `30000` ms |

Logging is edge-only: one line when a lane drops into slow-retry and one when
it reconnects, however long the outage. Per-attempt detail is DEBUG, and every
attempt is counted by `ferrosa_net::reconnect::total_reconnect_attempts`.

### CQL Accord transaction bounds

These per-node CQL settings bound open Accord transaction state. They take effect
when Ferrosa starts; invalid, zero, or inconsistent values log an error and use
the defaults without stopping startup. The maximum staged-statement count includes both reads
and writes. `USING TIMEOUT` may choose a transaction deadline up to the configured
maximum.

| Environment variable | What it bounds | Default |
|---|---|---:|
| `FERROSA_CQL_TRANSACTION_MAX_OPEN` | Concurrent open CQL Accord transactions per node | `10000` |
| `FERROSA_CQL_TRANSACTION_MAX_STATEMENTS` | Staged reads plus writes in one transaction | `10000` |
| `FERROSA_CQL_TRANSACTION_DEFAULT_TIMEOUT_MS` | Open transaction lifetime when no override is supplied | `10000` ms |
| `FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS` | Largest `BEGIN ... USING TIMEOUT` override | `600000` ms |
| `FERROSA_CQL_TRANSACTION_REAPER_INTERVAL_MS` | How often expired open transactions are evicted | `1000` ms |

These are CQL/Accord controls. They do not configure PostgreSQL transactions or
PostgreSQL MVCC history.

### Accord phase timing

The PreAccept fast-path wait is read once per process when the Accord driver is
first constructed. If the final fast-path vote does not arrive in this window,
the coordinator may switch to ballot-1 Accept only after it has actual votes
from a slow quorum; a timeout is never treated as a vote. Invalid or zero values
log an error and use the default. PostgreSQL writes also require a slow quorum
from the transaction marker key's replicas before this cutoff can advance the
protocol, so the combined multi-key replica set cannot bypass snapshot freshness.

| Environment variable | What it changes | Default |
|---|---|---:|
| `FERROSA_ACCORD_PREACCEPT_FAST_PATH_TIMEOUT_MS` | Maximum wait for a possible final fast-path PreAccept response before using an already-collected slow quorum | `1000` ms |

The default leaves time for Accept and local dependency application within the
barrier abstain bound (`FERROSA_ACCORD_BARRIER_TIMEOUT_SECS`, 5 s by default)
while allowing ordinary sub-second replica responses to retain the one-round fast
path. Increase it when healthy replica response latency regularly exceeds one
second; decrease it only when the extra Accept round is preferable to waiting for
the final fast-path vote.

### Accord dependency-wait bounds

Two bounds govern how long an Accord transaction waits on the replicas that
ordered before it. They are separate settings on purpose, because the two waits
have opposite costs, and both are per-process values read once and cached in a
lock-free atomic — changing them needs a restart, not a rebuild.

- **Apply bound.** How long the coordinator waits for its ordered dependencies to
  reach `Applied` before it abandons the transaction. Abandoning rolls the
  transaction back (it is never applied), releases any successor parked behind
  it, and tells the client the transaction was not committed and may be retried
  (PostgreSQL SQLSTATE `40001`; CQL a retryable server error). Raise this for a
  slow mutator: a client updating many rows in one transaction legitimately needs
  a longer window than a benchmark burst. It is single-sourced from the epoch
  drain period's `DEFAULT_TXN_TIMEOUT` (10 s) because the drain is sized as
  `SkewMax + DEFAULT_TXN_TIMEOUT` — raising this without raising the drain would
  let a drain cut off a transaction still inside its bound.
- **Barrier abstain bound.** How long the PostgreSQL snapshot-barrier read-vote,
  and every inbound `ReadVote`, waits for its conflicting transactions to reach
  `Applied` before it abstains. Deliberately tighter than the apply bound:
  raising it only makes a *failing* transaction slower. An abstain is fail-loud
  and the client retries, so there is nothing to wait longer for. Keep it at or
  below the apply bound.

| Environment variable | What it bounds | Default |
|---|---|---:|
| `FERROSA_ACCORD_TXN_TIMEOUT_SECS` | Apply bound: how long a transaction may wait for its dependencies before it is abandoned (rolled back, client told to retry) | `10` s |
| `FERROSA_ACCORD_BARRIER_TIMEOUT_SECS` | Barrier bound: how long the snapshot-barrier read-vote and inbound `ReadVote` wait before abstaining | `5` s |
| `FERROSA_ACCORD_PARKED_APPLY_RECLAIM_SECS` | Parked-apply reclamation: how long the dep-wait apply engine may retain a **parked** write-set whose dependency has not arrived before it releases it. This is a TIME bound on residency, never a hard cap on how much may be parked: the park is reclaimed only once its dependency has had far longer than the protocol allows it to arrive. Reclamation is fail-loud (logged at ERROR with the unresolved dependency set; the coordinator abandons the transaction and the client retries), never a silent drop. Keep it **above** the apply bound above | `60` s |
| `FERROSA_LWT_DEADLINE_CLOCK_UNCERTAINTY_MS` | How far a replica's clock may be behind true time when it judges a `USING DEADLINE`. A conditional write is refused once `clock + uncertainty` reaches its deadline, so a larger value is safer and shortens the usable time before a deadline. Zero is accepted (perfectly synchronised clocks). An invalid value logs an error and uses the default. Set it to the same value on every node | `500` ms |
| `FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES` (`[accord] wait_search_warn_edges`) | Slow dependency-registration REPORTING bound, in edges the cycle search examined for one parking transaction. Crossing it logs one WARN naming the transaction, its dependency count, the work, the parked backlog and the time under the graph lock; coming back under logs one INFO with the episode's count and worst case (edges, not per event). Never a cap: the search always completes. A malformed or zero value refuses startup | `100000` |

A non-numeric, zero, or negative value logs one warning and uses the default.
Zero is refused rather than clamped: it would fail every transaction the instant
it parked.

The parked-apply reclamation bound must stay **strictly above**
`FERROSA_ACCORD_TXN_TIMEOUT_SECS` and the barrier bound: a park is reclaimed only
after its dependency has had far longer to arrive than the coordinator will wait,
so an about-to-resolve park is never released out from under its transaction.

### SSTable write, compression, and reader buffers

These process-start settings tune SSTable output buffering, compression working
sets, and decompressed chunk-cache residency. Invalid, unreadable, or
out-of-range values log `ERROR` and fall back to defaults. Raising a limit can
increase memory use per active writer, compressor, or reader; budget it against
the number of concurrent operations.

The **codec** itself is a separate, coarser trade: it buys on-disk size (and so
bytes moved to object storage) with CPU on every flush and compaction output.
A host with more CPU than storage bandwidth should compress harder; a
bandwidth-rich, CPU-poor host should not.

| Setting | What it changes | Default and accepted range |
|---|---|---|
| `FERROSA_SSTABLE_COMPRESSION` | Default codec for tables whose schema selects none. Set-but-empty is treated as unset, so `fly machine update --env KEY=` clears it | `lz4`; one of `lz4`, `zstd`, `none` |
| `FERROSA_SSTABLE_ZSTD_LEVEL` | Zstd level for that codec and for the zstd schema fallback | `3`; `-7`–`22` |
| `FERROSA_SSTABLE_FORMAT` (TOML `[storage] sstable_format`) | Data file format for tables whose schema names none. `fnf` is a preview (ADR-022). In a cluster it takes effect only while every other node advertises that it reads `fnf`; until then such tables are written as `bti` and the node logs it | `bti`; one of `bti`, `fnf` |

A per-table `compression.class` schema extension always wins over these; the
knobs only supply the fallback. The extension is matched on its **last dotted
segment**, so `org.apache.cassandra.io.compress.ZstdCompressor` and
`ZstdCompressor` are equivalent:

| `compression.class` | Codec |
|---|---|
| `LZ4Compressor`, `LZ4`, `lz4` | LZ4 |
| `ZstdCompressor`, `Zstd`, `zstd`, `ZSTD` | Zstd (level from `compression.compression_level`/`compression.level`, else `FERROSA_SSTABLE_ZSTD_LEVEL`) |
| `NoCompressor`, `NoopCompressor` | none |
| empty, `none`, `null`, `false` | none |
| `compression.enabled` = `false`/`0` | none (checked first, wins over `compression.class`) |

`NoCompressor` is the class a Cassandra `ALTER TABLE ... WITH compression =
{...}` writes to disable compression, so a table a real Cassandra client created
uncompressed stays uncompressed here instead of failing with
`UnsupportedCompression`. Any other unrecognized name is still rejected loudly.

| Setting | What it changes | Default and accepted range |
|---|---|---|
| `FERROSA_SSTABLE_WRITE_SEGMENT_BYTES` | Aligned segment size used by each component writer | `1 MiB`; positive up to `FERROSA_SSTABLE_MAX_WRITE_SEGMENT_BYTES`; rounded up to a direct-I/O block multiple with a one-time `WARN` |
| `FERROSA_SSTABLE_MAX_WRITE_SEGMENT_BYTES` | Maximum requested segment size | `16 MiB`; minimum `1 MiB`, maximum `1 GiB - 256 bytes - 4 KiB` for the per-pump safety budget and block rounding |
| `FERROSA_SSTABLE_WRITE_QUEUE_DEPTH` | Segments queued ahead of the writer | `3`; `0` selects synchronous writes; upper bound is the configured queue maximum and actual segment/depth combination must fit the 1 GiB per-pump budget |
| `FERROSA_SSTABLE_MAX_WRITE_QUEUE_DEPTH` | Maximum queue depth | `16`; minimum `3`, safety ceiling `floor(1 GiB / 257 bytes) - 1`; the active segment/depth combination has a stricter checked budget |
| `FERROSA_SSTABLE_PUMP_WAIT_WARMUP_TIMEOUT_MS` | Maximum time pump open waits to initialize the producer thread's timed blocking-wait path before writes begin | `1 ms`; `1`–`100 ms`; invalid values log an error and use the default. The free-segment channel is empty during warmup, so this normally costs up to the configured duration once per pump open |
| `FERROSA_SSTABLE_COMPRESSION_THREADS` | Compression worker count | Available parallelism capped at `4`; from `1` to the configured maximum |
| `FERROSA_SSTABLE_MAX_COMPRESSION_THREADS` | Maximum compression workers | `4`; from `4` to `64` (bounds thread stack and scheduler overhead) |
| `FERROSA_SSTABLE_COMPRESSION_BATCH_CHUNKS` | Chunks held in one compression batch | `16`; from `1` to the configured maximum; combined input and `compress_bound` output buffers per compressor must fit within `1 GiB` |
| `FERROSA_SSTABLE_MAX_COMPRESSION_BATCH_CHUNKS` | Maximum batch size | `64`; minimum `16`; also limited by the checked 1 GiB per-compressor working-set budget |
| `FERROSA_SSTABLE_COMPRESSION_CHUNK_BYTES` | Default compression chunk size | `16 KiB`; from `1 KiB` to the configured maximum |
| `FERROSA_SSTABLE_MAX_COMPRESSION_CHUNK_BYTES` | Maximum compression chunk size | `1 MiB`; minimum `16 KiB`; also limited by the checked 1 GiB per-compressor working-set budget |
| `FERROSA_SSTABLE_ROW_INDEX_MIN_ROWS` | Rows per row-index entry for wide partitions | `32`; from `1` to the configured maximum |
| `FERROSA_SSTABLE_MAX_ROW_INDEX_MIN_ROWS` | Maximum row-index spacing | `4096`; minimum `4096`; larger values are accepted and reduce index density |
| `FERROSA_SSTABLE_CHUNK_CACHE_ENTRIES` | Maximum decompressed chunks retained by one reader | `128`; any positive count, with no eager reservation |
| `FERROSA_SSTABLE_CHUNK_CACHE_BYTES` | Maximum decompressed chunk bytes retained by one reader | `8,396,800` bytes (128 × (64 KiB + 64 bytes)); from `1` byte to `1 GiB`, with no eager reservation |

The pump checks `(queue depth + 1) × (rounded segment bytes + 256 bytes)` before
allocating and falls back to defaults if the per-pump total exceeds 1 GiB.
Compression checks the input plus worst-case output buffers before allocating;
if the requested batch/chunk combination exceeds 1 GiB per compressor, it uses
the default 16 KiB chunks and 16-chunk batch. The chunk cache evicts least
recently used entries when either its byte or entry limit is reached. These are
allocation safety guards; ordinary performance tuning remains available through
the settings above.

### Storage and query throughput

These storage settings affect memory limits, write batching, read working sets,
or background concurrency. Set them in the Ferrosa container environment and
restart the process; they are read during startup or when the corresponding
worker is initialized. Byte values are bytes unless the name says otherwise.
The three cache and object-store timeout settings also have a TOML key (shown
in the table); the file wins over the environment variable, which wins over the
default, and a TOML value that is not a whole number aborts startup.

| Setting | What it changes | Default |
|---|---|---|
| `FERROSA_FLUSH_THRESHOLD_BYTES` | Resident memtable size that triggers a flush | `134217728` (128 MiB) |
| `FERROSA_MEMTABLE_BACKPRESSURE_BYTES` (TOML `[storage] memtable_backpressure_bytes`) | Active memtable limit before writes are backpressured/rejected; defaults to `max(4 × flush threshold, 64 MiB)`. A malformed value is a startup error | `536870912` (512 MiB with the default flush threshold) |
| `FERROSA_MEMTABLE_NUM_SHARDS` | Number of memtable shards | `64` |
| `FERROSA_FLUSH_MAX_AGE_SECS` | Maximum age before a memtable is flushed | `30` |
| `FERROSA_MAX_DEFERRED_REPLAY_MUTATIONS` | Startup commit-log replay: most mutations held in memory for tables that are absent while a schema exists. Overflow is written to `<data_dir>/commitlog-unreplayed/` and logged at ERROR with table ids and counts. Must be a positive integer; an invalid value fails startup. | `10000` |
| `FERROSA_FLUSH_PARALLELISM` | Shared flush worker count | Host available parallelism, clamped to `1..64` |
| `FERROSA_CACHE_MAX_BYTES` (TOML `[storage] cache_max_bytes`) | Maximum local SSTable cache size. Local disk is a cache over the object store: size it well below the data, never to hold it all. CI and dev clusters run with 1 GiB so eviction and read-back are always under test, and the cache invariant suite (`ferrosa-storage/src/engine/cache_invariants.rs`) exercises that path on every PR. | `10737418240` (10 GiB) |
| `FERROSA_CACHE_HOT_WINDOW_SECS` (TOML `[storage] cache_hot_window_secs`) | Seconds after a foreground read during which a table's uploaded SSTables are never evicted from the local cache. `0` disables hotness. | `900` |
| `FERROSA_S3_REQUEST_TIMEOUT_SECS` (TOML `[s3] request_timeout_secs`) | Per-request object-store timeout, covering the whole response body; must fit the largest SSTable component download | `900` |
| `FERROSA_S3_BODY_IDLE_TIMEOUT_SECS` | Longest a GET response body may send nothing before it fails as retryable and releases its request slot (instead of holding it for the whole request timeout). Positive integer | `30` |
| `FERROSA_S3_MAX_CONCURRENT_REQUESTS` | The in-flight target: the cap on concurrent object-store requests (one permit pool in `ThrottledStore` shared by uploads, deletes, restore and reads; a wait over 5 s for a permit is logged naming this variable) and the floor for the connection pool. It is a property of the link, not of this machine: in-flight data to fill a wire is bandwidth x round-trip time, so `requests = bandwidth x RTT / request size`. Never derived from cores or worker counts. Positive integer | `64` (WAN: assumes 1 Gbit/s to R2/S3 at 100 ms RTT = 12.5 MB in flight / ~256 KiB per request ~ 50, rounded up). Counted in requests, not bytes, because `object_store` exposes no byte limiter; convert with the formula. Read observed RTT and throughput from `ferrosa_s3_request_duration_seconds` and `system_observability.object_store_stats` (`FERROSA_S3_STATS=1`) to tune it. **Raising this alone does nothing for downloads:** they put at most `FERROSA_S3_DOWNLOAD_PART_CONCURRENCY` x `FERROSA_RESTORE_CONCURRENCY` (default 4 x 4 = 16) requests in flight, so the target is unreachable until those two are raised too |
| `FERROSA_S3_POOL_MAX_IDLE_PER_HOST` | Idle connections kept per host. Overrides the derived value, which is the in-flight target above. Rejected at startup if below the in-flight target (a smaller pool reconnects on every burst). Effective value is logged at store construction ("object store client built") and exported as `ferrosa_s3_pool_max_idle_per_host` and `ferrosa_s3_max_in_flight` when `FERROSA_S3_STATS=1` | the in-flight target (`64`) |
| `FERROSA_S3_POOL_IDLE_TIMEOUT_SECS` | How long an idle pooled connection is kept | `90` |
| `FERROSA_READ_INLINE` (TOML `[storage] inline_read_enabled`) | Kill switch for inline local point reads on the coordinator. `false` sends every local read to the blocking pool. Boolean (`true/false`, `1/0`, `on/off`, `yes/no`) | `true` |
| `FERROSA_READ_INLINE_MAX_CHUNKS` (TOML `[storage] inline_read_max_chunks`) | Most resident data chunks one inline read may resolve before it is handed off. `1..=4096` | `8` |
| `FERROSA_READ_INLINE_MAX_SSTABLES` (TOML `[storage] inline_read_max_sstables`) | Most SSTable readers one inline read may take from the pool. `1..=4096` | `32` |
| `FERROSA_READ_INLINE_MAX_MEMTABLE_ROWS` (TOML `[storage] inline_read_max_memtable_rows`) | Most rows of one memtable partition an inline read may copy. `1..=1000000` | `1024` |
| `FERROSA_READ_IO_POOL_THREADS` (TOML `[storage] read_io_pool_threads`) | Threads for local reads an inline read handed off because they need the disk (pool `coordinator-local-read-io`). A read there may block on I/O; it blocks only itself. Wait time: `ferrosa_blocking_pool_wait_seconds_total` / `_max`. `1..=1024` | `32` |
| `FERROSA_READ_CPU_POOL_THREADS` (TOML `[storage] read_cpu_pool_threads`) | Threads for handed-off local reads that need no I/O (busy memtable partition, inline budget used up), pool `coordinator-local-read-cpu`, so they never queue behind disk reads. One that turns out to need the disk moves to the I/O pool, counted in `ferrosa_coordinator_local_read_cpu_to_io_total{reason}`. `1..=1024` | cores, at least 2 |
| `FERROSA_READ_COALESCE_MAX_WAITERS` (TOML `[storage] read_coalesce_max_waiters`) | Data-cache single-flight: callers that may wait on one in-flight chunk load (one device read per chunk at a time, always on). More read uncached, counted in `ferrosa_sstable_data_cache_waiter_overflows_total`, logged at the first overflow and at recovery. `1..=1000000` | `1024` |
| `FERROSA_READ_COALESCE_MAX_SPAN_BYTES` (TOML `[storage] read_coalesce_max_span_bytes`) | Largest merged read of adjacent chunk misses (memory bound per merged read). `0` turns merging off. Merging measured slower at p99 on the Mac (one leader decodes the whole run), so it is off. `0..=67108864` | `0` |
| `FERROSA_READ_COALESCE_MAX_GAP_BYTES` (TOML `[storage] read_coalesce_max_gap_bytes`) | Unrequested bytes one merged read may cover between two requested chunks; they are published, never fetched twice. Must not exceed the span. `0..=67108864` | `0` |
| `FERROSA_READ_COALESCE_WINDOW_MICROS` (TOML `[storage] read_coalesce_window_micros`) | How long a leading chunk miss waits for adjacent misses to join its merged read. Only matters with a span > one chunk. `0..=10000` | `0` |
| `FERROSA_READ_AHEAD_CHUNKS` (TOML `[storage] read_ahead_chunks`) | Chunks after a missed one loaded in the same device read (published unread; bytes dropped unread are counted in `ferrosa_sstable_data_cache_unused_dropped_bytes_total`). `0..=1024` | `0` |
| `FERROSA_SSTABLE_WARM` (TOML `[storage] sstable_warm_enabled`) | Load a flushed or compacted SSTable's data chunks into the resident cache before the view install publishes it, so its first reads do not miss to the device (its files were written `O_DIRECT`). Rate-capped and paused while any foreground miss loads. Delays publication of the new generation (the ones it replaces keep serving). Bool | `true` |
| `FERROSA_SSTABLE_WARM_RATE_MB_S` (TOML `[storage] sstable_warm_rate_mb_s`) | Warming I/O cap, decoded MB/s. `1..=100000` | `400` |
| `FERROSA_SSTABLE_WARM_MAX_BYTES` (TOML `[storage] sstable_warm_max_bytes`) | Largest SSTable warmed; larger, or larger than the cache's free room, is skipped (`ferrosa_sstable_data_cache_warm_skipped_total`, warn log). Bytes | `4294967296` (4 GiB) |
| `FERROSA_SSTABLE_WARM_MAX_MILLIS` (TOML `[storage] sstable_warm_max_millis`) | Longest one warm may delay publication; past it the SSTable is published partly warm (`ferrosa_sstable_data_cache_warm_incomplete_total`, warn log). `1..=600000` | `10000` |
| `FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES` (TOML `[storage] index_buffer_max_bytes`) | Largest index component loaded once into a shared heap buffer; bigger ones are mapped. Bytes | `16777216` (16 MiB) |
| `FERROSA_SSTABLE_INDEX_MMAP_MAX_BYTES` (TOML `[storage] index_mmap_max_bytes`) | Largest index component served from a whole-file map; bigger ones use positional reads. Bytes | half of effective memory |
| `FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES` (TOML `[storage] index_buffer_budget_bytes`) | Budget shared by buffered indexes and locked mapped index pages. Bytes | half of effective memory |
| `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT` (TOML `[storage] index_mmap_lock_resident`) | After a blocking read of a mapped index, `mlock` the pages it touched (reserved from the index budget) so later reads of them run inline instead of hopping to a blocking thread. Needs `RLIMIT_MEMLOCK` (systemd `LimitMEMLOCK`) above the locked bytes; refusals are counted in `ferrosa_sstable_index_page_lock_refused_total{reason}`. Bool | `true` |
| `FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS` (TOML `[storage] index_unlock_drain_timeout_ms`) | When the index budget is full, cold locked pages are unlocked (`ferrosa_sstable_index_page_unlocked_total{reason}`) once every inline reader that might be using them has left its read scope. This bounds that wait; past it the unlock is abandoned, the pages stay locked, and `ferrosa_sstable_index_page_unlock_drain_timeouts_total` counts it. Milliseconds, `1..=60000` | `1000` |
| `FERROSA_MEMTABLE_POINT_INDEX` (TOML `[storage] memtable_point_index`) | Build each new skiplist memtable with a token-keyed hash index beside the skiplist, so a point write to an existing partition and a point read (hit or miss) skip the skiplist walk. Read when a memtable is created; a live memtable never changes mode. Measured on `ferrosa-storage/benches/memtable_put.rs` (200k partitions, 1/2/4 threads): existing-partition writes -30 to -42%, point-read hits -45 to -57%, misses -75 to -91%; new-partition writes +19 to +60%, full scans +42 to +51% per partition, +57 bytes per partition (554 -> 611). Bool | `false` |
| `FERROSA_MEMTABLE_SMALL_PARTITION_ROWS` (TOML `[storage] memtable_small_partition_rows`) | Clustered rows a memtable partition holds as a sorted `Vec` before converting, once, to the row trie. Below it a whole-partition read (`get`, scans) shares the stored partition with no allocation; above it a write costs the same wherever its clustering key lands. `0` keeps every partition in the trie. Read when a memtable is created. Count, `0..=4096` | `128` |
| `FERROSA_FLUSH_THRESHOLD_BYTES` / `FERROSA_FLUSH_MAX_AGE_SECS` / `FERROSA_FLUSH_PARALLELISM` (TOML `[storage] flush_threshold_bytes`, `flush_max_age_secs`, `flush_parallelism`) | The flush rows above, settable from the file. Bytes, seconds, count (`1..=256`) | as above |
| `FERROSA_COMPACTION_MIN_THRESHOLD` / `_MAX_THRESHOLD` (TOML `[storage] compaction_min_threshold`, `compaction_max_threshold`) | SSTables per bucket that trigger a compaction, and the most per task. `1..=1024` | `4` / `32` |
| `FERROSA_COMPACTION_MAX_BYTES` (TOML `[storage] compaction_max_bytes`) | Most input bytes for one compaction task | `536870912` (512 MiB) |
| `FERROSA_COMPACTION_BUCKET_LOW` / `_HIGH` (TOML `[storage] compaction_bucket_low`, `compaction_bucket_high`) | Size-ratio bounds for bucket membership. Finite, non-negative decimals | `0.5` / `1.5` |
| `FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS` / `_MAX_MS` (TOML `[storage] compaction_retry_backoff_initial_ms`, `compaction_retry_backoff_max_ms`) | Delay before retrying a digest or verification failure, and its cap. Out-of-range values are clamped and logged | `1000` / `60000` |
| `FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT` (TOML `[storage] compaction_digest_failure_limit`) | Consecutive digest or verification failures that pause a table's compaction. Clamped to `1..=100` | `3` |
| `FERROSA_COMPACTION_WORKERS` (TOML `[storage] compaction_workers`) | Compaction worker threads | auto from CPU count |
| `FERROSA_COMPACTION_TASK_QUEUE_CAPACITY_PER_WORKER` / `_RESULT_QUEUE_CAPACITY_PER_WORKER` (TOML `[storage] compaction_task_queue_capacity_per_worker`, `compaction_result_queue_capacity_per_worker`) | Compaction pipeline queue depth per worker. `1..=32` | `1` / `2` |
| `FERROSA_COMPACTION_BACKPRESSURE_PRESSURE` (TOML `[storage] compaction_backpressure_pressure`) | Pipeline saturation at which the planner skips a round. `0.0..=1.0`; `0` disables the gate | `1.0` |
| `FERROSA_COMPACTION_READAHEAD_BYTES` (TOML `[storage] compaction_readahead_bytes`) | Direct-scan read-ahead window for compaction inputs. An invalid value is logged at ERROR and the default window is used | `4194304` |
| `FERROSA_NET_WRITE_BATCH_MAX_FRAMES` / `_MAX_BYTES` (TOML `[internode] write_batch_max_frames`, `write_batch_max_bytes`) | Frames and bytes one internode socket write carries. `1..=4096`; `1024..=67108864` | `64` / `65536` |
| `FERROSA_NET_READ_CHUNK_BYTES` / `_MIN_READ_ROOM_BYTES` (TOML `[internode] read_chunk_bytes`, `min_read_room_bytes`) | Room an internode read buffer is refilled to, and the least room offered to a read (at most the chunk). `1024..=16777216` | `65536` / a quarter of the chunk |
| `FERROSA_NET_KEEPALIVE_IDLE_SECS` / `_INTERVAL_SECS` / `_PROBES` (TOML `[internode] keepalive_idle_secs`, `keepalive_interval_secs`, `keepalive_probes`) | Dead-peer keepalive: idle seconds before the first probe, seconds between probes, unanswered probes before close | `30` / `10` / `3` |
| `FERROSA_NET_UNACKED_SEND_DEADLINE_SECS` (TOML `[internode] unacked_send_deadline_secs`) | Seconds sent data may stay unacknowledged before the kernel closes the connection (Linux `TCP_USER_TIMEOUT`) | `30` |
| `FERROSA_CQL_WRITE_BATCH_MAX_RESPONSES` / `_MAX_BYTES` (TOML `[cql] write_batch_max_responses`, `write_batch_max_bytes`) | Responses and bytes one client socket write carries. `1..=4096`; `1024..=67108864` | `64` / `65536` |
| `FERROSA_CQL_WRITE_BATCH_YIELDS` (TOML `[cql] write_batch_yields`) | Times a client response batch requeues behind its worker's queued handlers before flushing, only while other requests on the connection are in flight. `0` flushes as soon as nothing is queued. `0..=64` | `1` |
| `FERROSA_CQL_READ_CHUNK_BYTES` / `_MIN_READ_ROOM_BYTES` (TOML `[cql] read_chunk_bytes`, `min_read_room_bytes`) | Room a client read buffer is refilled to, and the least room offered to a read. `1024..=16777216` | `32768` / a quarter of the chunk |

Every key above follows the bridge rules: the TOML value wins over the environment variable (a differing environment value is logged at WARN), and a value that is set but malformed aborts startup with the key or variable named. It is never replaced by the default. A blank environment value counts as unset.
| `FERROSA_S3_CONNECT_TIMEOUT_SECS` | Object-store TCP+TLS dial timeout. This is NOT `FERROSA_CONNECT_TIMEOUT_MS`, which governs internode connections; the two are unrelated | `10` |
| `FERROSA_S3_DOWNLOAD_PART_BYTES` | Size of one ranged GET when downloading a component; objects at or below it use a single GET. Positive integer; invalid values stop startup | `16777216` (16 MiB) |
| `FERROSA_S3_DOWNLOAD_PART_CONCURRENCY` | Ranged parts in flight per object. All parts share the one store, so `FERROSA_S3_MAX_*` caps still apply. A 429 shrinks that object's concurrency by one slot | `4` |
| `FERROSA_RESTORE_CONCURRENCY` | SSTable generations restored at once at startup | `4` |
| `FERROSA_S3_STATS` | `1`/`true` collects object-store stats (per-operation counts, bytes, latency, 429s; per-table/component bytes, object sizes, throughput, read amplification) and exposes them as `ferrosa_s3_*` Prometheus series and `system_observability.object_store_stats` / `object_store_ops`. Per-table labels exist only when on | off |
| `FERROSA_S3_STATS_MAX_KEYS` | Distinct `(table, component)` label pairs the stats layer tracks. This bounds metric label CARDINALITY, not query results: further pairs fold into `component=overflow` (logged once) so no observation is dropped, and a read of `system_observability.object_store_stats` still returns every tracked row. Raise it if a tenant has more than ~4,000 table/component pairs and the overflow bucket is in use. Read once at first use; a non-positive or malformed value warns and uses the default | `4096` |
| `FERROSA_S3_READ_PAGE_BYTES` | Page size for ranged reads of an evicted SSTable's `Data.db` (compressed tables round up to whole chunks). Minimum 4096; an invalid value logs a warning and uses the default. Larger pages mean fewer requests and more bytes per point read. | `1048576` |
| `FERROSA_S3_PAGE_CACHE_BYTES` | Memory the evicted-SSTable page cache may hold. `0` disables caching (every read refetches). | `268435456` |
| `FERROSA_RESTORE_EVICTED_MODE` | Startup handling of evicted SSTables: `remote` registers them with index components only and reads `Data.db` by ranged GETs; `full` downloads every component first. | `remote` |
| `FERROSA_RESTORE_HOT_TABLES_ON_START` | `0` disables the background pass that fully restores recently read tables' evicted SSTables (it stops before free disk drops under the eviction target). | `1` |
| `FERROSA_LOCAL_DISK_FREE_RESERVE_BYTES` | Free space reserved on the data filesystem; writes fail closed below it | `536870912` (512 MiB) |
| `FERROSA_CACHE_MIN_BYTES` | Minimum local cache target | `0` |
| `FERROSA_EVICTION_AUDIT_MAX_BYTES` | Hard cap on the on-disk eviction audit (`<data_dir>/eviction-audit/`), split into 4 ring segments after a 4 KiB reserve; clamped to 16 KiB..32 MiB. Under 0.8% of the default free-space reserve | `4194304` (4 MiB) |
| `FERROSA_EVICTION_AUDIT_OFFLOAD` | `true` uploads rotated audit segments to `<prefix>/eviction-audit/<instance>/` through the throttled object store: one segment per sync, one attempt, local copy removed only after the upload succeeds | off |
| `FERROSA_LOCAL_DISK_EVICTION_LOW_WATER_BYTES` | Free-space point that starts local SSTable eviction | `2 × FERROSA_LOCAL_DISK_FREE_RESERVE_BYTES` |
| `FERROSA_LOCAL_DISK_EVICTION_TARGET_FREE_BYTES` | Free-space target after eviction | `max(low water, 3 × reserve)` |
| `FERROSA_SSTABLE_READER_CACHE_CAP` | Maximum idle SSTable readers retained in the shared LRU pool | `256` |
| `FERROSA_READ_MERGE_FANIN` | SSTable readers opened at once for a staged token-range merge | `32` |
| `FERROSA_RANGE_READ_ROWS_PER_FRAGMENT` | Rows retained/emitted per range-read fragment | `4096` |
| `FERROSA_RANGE_SPILL_THRESHOLD_BYTES` | Absolute memory threshold before a range result spills to local disk; overrides the percentage threshold | No absolute override |
| `FERROSA_RANGE_SPILL_THRESHOLD_PCT` | Memory percentage threshold before range-result spill | Runtime memory budget default |
| `FERROSA_COMMITLOG_BATCH_TARGET_BYTES` | Pending WAL bytes that trigger a group sync | `65536` (64 KiB) |
| `FERROSA_COMMITLOG_BATCH_MAX_DELAY_MICROS` | Maximum time a dirty WAL batch waits before sync | `10000` (10 ms) |
| `FERROSA_COMPACTION_WORKERS` | Compaction worker threads | Host CPU count, bounded by implementation limits |
| `FERROSA_MAX_CONCURRENT_COMPACTIONS` | Number of compactions allowed to execute concurrently | Auto-tuned from CPU and memory limits |
| `FERROSA_COMPACTION_READAHEAD_BYTES` | Read-ahead window for direct compaction scans | SSTable scan default |
| `FERROSA_INDEX_SIDECAR_TIMEOUT_MS` | Timeout for a remote index-sidecar request | `30000` (30 s) |
| `FERROSA_RAFT_RUNTIME_THREADS` (TOML `[runtime] raft_worker_threads`) | Raft runtime worker threads. Its blocking pool is deliberately not capped | `8` |
| `FERROSA_DATA_RUNTIME_THREADS` (TOML `[runtime] data_worker_threads`) | Data runtime worker threads (internode lanes, forwarding, streaming, repair) | Host CPU count |
| `FERROSA_CQL_RUNTIME_THREADS` (TOML `[runtime] cql_worker_threads`) | CQL runtime worker threads (accept loop, connections, request dispatch) | Host CPU count |
| `FERROSA_BACKGROUND_RUNTIME_THREADS` (TOML `[runtime] background_worker_threads`) | Background runtime worker threads | `2` |
| `FERROSA_DATA_MAX_BLOCKING` (TOML `[runtime] data_max_blocking_threads`) | Blocking-task thread cap for the data runtime | `max(cores × 8, 8)` |
| `FERROSA_CQL_MAX_BLOCKING` (TOML `[runtime] cql_max_blocking_threads`) | Blocking-task thread cap for the CQL runtime (bcrypt logins run here) | `max(cores × 2, 4)` |
| `FERROSA_BACKGROUND_MAX_BLOCKING` (TOML `[runtime] background_max_blocking_threads`) | Blocking-task thread cap for the background runtime | `max(cores × 2, 4)` |
| `FERROSA_CQL_BLOCKING_KEEP_ALIVE_SECS` (TOML `[runtime] cql_blocking_keep_alive_secs`) | Seconds an idle CQL blocking-pool thread is kept for reuse | `10` |

The eight runtime keys above follow the bridge rules: TOML wins over the environment
(a differing environment value is logged at WARN), and a value that is zero, negative or
not a whole number aborts startup naming the key or variable. They used to fall back to
the default silently, so a typo ran the node with a thread count nobody chose. The
resolved sizes are logged once at startup (`subsystem runtime sizes`). With the defaults a
node runs 26 runtime workers whatever its core count; on a 4-vCPU host, set them
explicitly. `ferrosa-storage/benches/runtime_hop.rs` prices a request crossing from one
runtime to another, with and without that oversubscription.
| `FERROSA_CQL_MAX_CONNECTIONS` | Maximum concurrent CQL client connections accepted (`[cql] max_connections`) | `1024` |
| `FERROSA_CQL_MAX_CONNECTIONS_PER_IP` | Maximum concurrent CQL connections from one peer address (`[cql] max_connections_per_ip`) | `64` |
| `FERROSA_CQL_MAX_IN_FLIGHT_PER_CONNECTION` | Concurrent CQL requests admitted per client connection before the node replies `Overloaded` (`"request backpressure"`). Also settable as `[cql] max_in_flight_per_connection`. **Raise only alongside a latency win:** sustained throughput is bounded by `in-flight ÷ service time`, so exceeding this valve converts a clean shed into unbounded queueing and tail latency. Values must be positive integers; an unparsable or zero value stops startup rather than silently defaulting | `128` |

The three `FERROSA_CQL_*` limits above were previously only reachable by editing the
source — `max_in_flight_per_connection` in particular was hardcoded and appeared nowhere
in the config surface, so an operator could not raise the valve that causes
`Overloaded("request backpressure")` under high concurrency. All three now accept TOML
(which wins) or env. Precedence matches every other tunable here: `[cql] <key>` overrides
`FERROSA_<KEY>`, which overrides the default.

The eviction audit answers "why did the cache evict?" after the log has rotated.
Each eviction pass that finds pressure appends one JSON line: trigger, cache cap,
floor, free-space target, projected free space, the manifest's byte claim and the
real on-disk total of the same generations (the gap is the signal), how many
generations were evicted and their size, and the writer's pid and build.
Identical consecutive passes coalesce into one record with a count. The latest
pass is on `/metrics` as `ferrosa_storage_eviction_audit_*` gauges. Retention is
the ring itself: the newest segments that fit the cap, oldest dropped first;
offload is the only way to keep more.

Direct I/O has separate switches for SSTable writes and compaction input scans.
`FERROSA_SSTABLE_DIRECT_IO` controls immutable `Data.db` writes. Compaction input
scans use `FERROSA_COMPACTION_DIRECT_READ`; `FERROSA_DIRECT_IO` is its fallback
when the compaction-specific switch is unset. Both paths are on by default;
set the relevant value to `0` to use buffered I/O. An unsupported filesystem
falls back to buffered I/O for SSTable writes and records a fallback metric.
These switches do not change write durability. Benchmark each mode on the same
device and workload because bypassing the page cache can reduce cache pollution
while changing repeated-read performance.

For write throughput, compare commit-log batch size/delay and flush parallelism
one change at a time. For memory pressure, watch memtable backpressure, reader
pool pressure, local cache size, and range spill together. Raising a buffer or
worker limit can move pressure to the page cache, local disk, or cgroup rather
than remove it. Keep the profiling workload and resource limits fixed between
runs.

### jemalloc page decay

The binary ships a compile-time `malloc_conf` of `dirty_decay_ms:0,
muzzy_decay_ms:0`, which returns freed pages to the OS as soon as they are
released — the right default under a memory cap, but a trade against
allocation throughput: in the 2026-12-11 lab profile (KeyValue 50/50, RF3) 2.9%
of node CPU was `madvise` from the decay purge, run inline on request threads.
`malloc_conf` is consumed by jemalloc **before `main` runs**, so the config file
cannot reach it. These knobs are applied through jemalloc's runtime control API
(`mallctl`) once the config file has been read and validated, to the default
for new arenas and to every arena already initialized.

| Config file | Env var | What it changes | Default |
|---|---|---|---|
| `[memory] jemalloc_dirty_decay_ms` | `FERROSA_JEMALLOC_DIRTY_DECAY_MS` | how long a freed dirty page is retained for reuse before being purged | unset — keeps the `malloc_conf` value (`0` on Linux) |
| `[memory] jemalloc_muzzy_decay_ms` | `FERROSA_JEMALLOC_MUZZY_DECAY_MS` | the same for muzzy pages | unset — keeps the `malloc_conf` value (`0` on Linux) |

The config file wins over the env var. `-1` means **never purge** (favours
throughput and retains RSS); `0` purges immediately. A value that is not a
whole number of `-1` or more refuses startup, by name. Each write is read back
per arena and logged; a mismatch refuses startup. The root `opt.*` mallctl
names are read-only and return `EPERM`. On macOS jemalloc is built prefixed,
so `malloc_conf` is not read there and the arenas start at jemalloc's own
default (10 s). `background_thread` (purging off request threads) is not
exposed yet.

### PostgreSQL MVCC and SQL

PostgreSQL MVCC and SQL resource bounds can be tuned at process startup without
rebuilding Ferrosa:

| Environment variable | What it bounds | Default |
|---|---|---:|
| `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES` | Resident buffer size, in bytes, a transaction's write-set payloads may hold before they spill to a local temp file (both the streaming `WriteSetStage` and the coordinator's `WriteSetSpill::should_stage` read it). A streaming BUFFER SIZE, not a cap: a write-set larger than it SPILLS, it is never refused. Absolute bytes on purpose — a fraction of RAM is the wrong scale on a dataset larger than RAM | `8388608` (8 MiB) |
| `FERROSA_PG_COMMIT_PROFILE` | Per-phase attribution for a PostgreSQL commit (prepare, Accord order/gate, apply fan-out, MVCC observer, prune, WAL) on the coordinator. Unset = zero cost | unset |
| `FERROSA_ACCORD_COMPRESSION` | Codec for the Accord apply **region** body: `none` (default), `lz4`, `snappy`, `zstd`. Opt-in: compression costs CPU and only pays when the transport term is byte-bound rather than deserialize-bound | `none` |
| `FERROSA_ACCORD_COMPRESSION_LEVEL` | Codec level where the codec has one (zstd); ignored by the fixed-level codecs | `3` |
| `FERROSA_ACCORD_COMPRESSION_BLOCK_BYTES` | Block size the region is compressed in — the knob that moves the ratio/CPU/memory trade | `262144` (256 KiB) |
| `FERROSA_ACCORD_COMPRESSION_MIN_BYTES` | Frames below this size are sent uncompressed (headers + CPU lose to just sending them) | `65536` (64 KiB) |
| `FERROSA_POSTGRES_SCAN_BUFFER_ROWS` | Rows buffered between a storage scan producer and the synchronous SQL executor | `64` |
| `FERROSA_POSTGRES_MVCC_MAX_SNAPSHOT_AGE_MS` | Maximum lifetime of an active PostgreSQL snapshot/transaction; later use fails with SQLSTATE `40001` | `600000` ms |
| `FERROSA_POSTGRES_MVCC_SNAPSHOT_REAPER_INTERVAL_MS` | Background cadence for expiring old snapshots and pruning history they retain | `1000` ms |

`FERROSA_POSTGRES_MAX_TXN_WRITES` is **gone** (with its constant, config field and
accessor): the front end's write-set SPILLS, so the write-count knob bounded
nothing and was removed. See the cap census in
[`ferrosa-postgres/README.md`](ferrosa-postgres/README.md).

Every value must be a positive integer. If any PostgreSQL override is invalid,
Ferrosa logs an error and uses the complete default set without stopping
startup. The scan buffer bounds rows in flight from storage; it does not limit
the number of rows returned by a query. Query results are streamed to the client
in small fixed batches with socket backpressure, so response memory does not grow
with result size; increasing this buffer only changes the storage-side producer
window. A portal suspended by `Execute` with `max_rows` keeps one blocking
executor thread until it resumes or is closed.

#### Accord apply-region compression: measured

`FERROSA_ACCORD_COMPRESSION` is opt-in and default-`none`; this is the first
measurement of it. Every row is a 3-node **loopback** cluster receiving ONE
transactional `COPY` of **exactly N = 100,000 rows** and its COMMIT. N is verified
per row from the logs: the follower applies total 100,000 mutations
(31,798 + 35,180 + 33,022 across the three nodes). `serialize_ms` is the
coordinator's frame build (region copy + capnp header + codec), so the codec's own
cost is its delta against `none`. `frame_bytes` is the largest per-peer wire frame.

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

What the numbers say:

* **`zstd` wins on both axes** — the lowest build cost (+115–131 ms) *and* the best
  ratio (10.2–10.8x). `lz4` is the worst here on both: 5.7x for the most expensive
  build of all (+472–501 ms). `snappy` matches `lz4`'s ratio (5.1x) for a sixth of
  its CPU.
* **Block size barely moves the result.** `zstd` is 10.2–10.8x from 64 KiB to 1 MiB
  and `lz4` is 5.7x at every block; the 256 KiB default is fine. The smallest block
  was marginally best for `zstd` (10.79x) with no measured CPU penalty.
* **RSS is flat across codecs** (peaks within ~40 MB of `none`): compression does not
  materially change coordinator or peer memory — the compressed frame is transient.
* **On this loopback cluster, compression LOSES on latency.** `fanout_ms` rises from
  1086 ms (`none`) to 1154–1615 ms, because every node is on one host: the transport
  term is ~free, so the only effect of a codec is added CPU on the critical path.
  The byte saving can only pay for itself when the transport is byte-bound, i.e.
  across a real network — which this measurement does NOT exercise.

> **Two honesty caveats.**
> (1) The ratio is a **benchmark artifact, not a general claim**: the pgbench/pgcopy
> `accounts` filler column is one repeated character, near-ideal input for any LZ
> codec. Expect far less than 5–11x on real payloads.
> (2) This is a **3-node loopback** run. It characterises the codec's CPU / ratio /
> memory cost, NOT its benefit on the wire. Do not read it as "enable compression
> for throughput".
#### Residency attribution (`alloc-probe`)

`FERROSA_PG_COMMIT_PROFILE=1` also emits `phase=... live_mib=...` residency lines
at each COMMIT phase boundary, but only in a binary built with the `alloc-probe`
feature:

```bash
cargo build -p ferrosa --features alloc-probe     # diagnostic build
FERROSA_PG_COMMIT_PROFILE=1 ./target/debug/ferrosa
```

`alloc-probe` installs a counting global allocator (`ferrosa::counting_alloc`)
that feeds `ferrosa_common::mem_probe` with live-heap bytes, so a line reads the
exact resident heap at that boundary (`pg commit residency`,
`accord apply residency`, `accord drive residency`). A production build does not
enable the feature: it uses jemalloc directly, pays no allocation-path cost, and
the lines are absent (not zero-valued). Comparing live_MiB with the same
instant's process RSS splits a COMMIT peak into the heap it holds and the
non-heap around it (the spill file's mapped pages, allocator metadata, page
cache).

What the probe found on a 1.1 M-row transactional `COPY` (see
`ferrosa-cluster/specs/fmea.md` CL-53/CL-54 and `ferrosa-postgres/specs/fmea.md`
PG-ACC-03): the dominant APPLY term is the DECODED APPLY path — ~2.4 KB per
decoded op, a ratio stable across an 11x range — NOT the MVCC version store,
which the same log reports at ~157 MB (`history_kib`/`dist_kib` 160766 each).
`EngineStorageApplier::apply_writeset` now consumes its input write-set as it
decodes instead of pinning every payload next to the decoded `Vec<BatchOp>`
(the guard is `ferrosa-cluster/tests/accord_apply_decode_residency.rs`): live-heap
peak at N=1 100 000 fell 3650.7 -> 3452.3 MiB and RSS peak 5235 -> 4687 MB. The
peak is still NOT flat across N — the front-end `mutations` clone, the
per-key/participant maps, the version history, and the two per-peer Apply frames
are all still O(N) resident.


The maximum snapshot age bounds how long an abandoned or long-running
transaction can retain old row versions. Once expired, its next query or commit
fails with `40001`; the reaper removes its active lease and allows history
pruning. Choose an age that accommodates legitimate transaction duration and
tune the sweep interval separately if reclamation latency matters.
In cluster mode, PostgreSQL commits submit the snapshot and read/write table set
through Accord, and replica apply carries row-version metadata to support active
snapshots on other nodes. The opt-in native-driver Jepsen workload records
transfers, register updates, exact-key reads of two doctor rows plus an absent
phantom key, and write-skew transactions. It does not check general SQL range
predicates. Its single-replica pause schedule checks the history
and final state on the active quorum. It does not verify catch-up of the resumed
replica or serializability across concurrent CQL and PostgreSQL operations.

Use a lower `lg_prof_sample` value to capture more allocation events. Start with
the default when measuring workload latency, since heavier sampling can change
the result. jemalloc accepts `_RJEM_MALLOC_CONF` at startup; changes apply to a new
process and do not need a new binary.

The debug flamechart endpoint samples Ferrosa activity and renders active query
and connection labels. It is not an instruction-level CPU profile. Use Linux
`perf` for CPU samples; the host kernel and permissions control whether the test
host can collect them:

```bash
sudo perf record -F 99 --call-graph dwarf -p "$FERROSA_PID" -- sleep 60
sudo perf report
```

`-F 99` changes the CPU sampling frequency without recompiling. The profiling
binary's DWARF information lets `perf` resolve native stack frames.

## Before sharing a result

Record the OCI architecture, Ferrosa source revision shown in the workflow
summary, exact runtime environment values, workload and duration. Compare against
the same workload on the normal release image; the profiling build is meant for
diagnostics, not as a production image.

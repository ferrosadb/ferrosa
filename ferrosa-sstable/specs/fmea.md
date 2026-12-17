---
crate: ferrosa-sstable
doc: fmea
last_updated: 2026-12-14 (locked resident mapped index pages)
---

# ferrosa-sstable — FMEA / Known Issues

Failure modes ranked by **RPN = Severity × Occurrence × Detection** (1–10 each;
higher = worse). This crate is the on-disk format layer on the engine's
critical read/write path, so corruption and compatibility failures carry high
severity — a wrong byte here is silent, durable data loss.

| ID | Failure mode | Effect | S | O | D | RPN | Mitigation / status |
|----|--------------|--------|---|---|---|-----|---------------------|
| ST-PV (t_f78d3899) | **A projected read dropped the cells it did not decode**, so a row kept alive only by an unread cell (its primary-key TTL expired, or a row deletion superseded by that cell) looked dead. | A projected scan or COUNT silently missed live rows | 8 | 4 | 6 | 192 → 16 | **Fixed.** `read_projected_cells` decodes every cell's flags, timestamp, TTL, local deletion time and path, and skips only the VALUE bytes of an unwanted cell (`read_cell_elided`); the row carries an empty value for it (`Row::elide_values_outside`). Merges and `Row::is_visible_at` see the whole row. Tests: `next_partition_projected_filters_cells_to_wanted_set`, `future_cell_flags_are_refused_by_value_and_skip_readers`; end to end in ferrosa-storage `tests/projected_visibility.rs`. Upgrade note: a coordinator older than this build would try to decode an elided (empty) fixed-width value and fail loud, so upgrade all nodes together. |
| ST-20 | **SSTables written before t_cf637b6e hold nanosecond Accord timestamps**, and a mixed file's normalised legacy cells sit below its stored header minimum. | Raw decode lets legacy stamps win every LWW comparison; normalising cells without the header made compaction abort ("below output header min") and the purge guard use a too-high minimum. | 9 | 8 | 6 | 432 → 12 | **Fixed:** `DataReader::decode_timestamp` / `normalise_timestamp` normalise at all nine decode sites (liveness and row deletion in `read_row`, `read_row_metadata`, `read_row_projected`; complex deletion; partition deletion; cell). `SSTableReader::header()` returns normalised bounds; `stored_header()` is the delta base `DataReader` must use. `count_legacy_ns_timestamps()` counts what a file still holds; `DataReader` adds its count to the counter once on drop. Tests: `legacy_ns_tests::*`; removing any one call turns its path's test red. |
| ST-1 | BTI encoding diverges from Cassandra 5.x byte layout | SSTables written here are unreadable by Cassandra (or vice-versa); silent corruption across the compat boundary | 10 | 2 | 6 | 120 | `tests/cassandra_compat.rs` is a binary-exact oracle against fixtures generated from the Cassandra submodule; trie/VInt/byte-comparable have dense unit tests. |
| ST-2 | Range tombstone markers in a Data.db row stream | Reader silently skips them; deletes within a range are not reflected on read (incorrect results) | 9 | 3 | 7 | 189 | **Known scope gap.** Writer never emits them; reader skips. Documented in `data.rs`/`writer.rs`. Must be tracked so the engine does not rely on range deletes through this path. See roadmap. |
| ST-3 | Complex columns (collections, UDT, tuple, frozen) written/read | Deferred codec mishandles or drops complex cell data | 8 | 3 | 6 | 144 | **Known scope gap.** Data.db codec handles simple cells only; complex columns deferred. Surface to callers that need them rather than silently degrading. |
| ST-4 | Big-format (legacy `*-big-*`) SSTable presented to the reader | No Big-format read path exists; the table cannot be opened | 6 | 2 | 3 | 36 | **Out of scope by design** (ADR-004, BTI-only). Open fails loudly rather than misreading; not a silent corruption. |
| ST-5 | Corrupt on-disk length prefix drives a huge allocation | A bogus multi-TB varint length OOMs the process | 9 | 2 | 2 | 36 | `MAX_VALUE_LEN` (256 MiB) hard ceiling rejects oversized buffers before allocating; covered in `data.rs`. |
| ST-6 | Data.db truncated by a non-atomic flush (index claims N, fewer reachable) | Partitions silently missing on read | 9 | 2 | 4 | 72 | `validate_data_extent` compares index `key_count` vs walkable partitions and errors loudly; `verify_output` self-readback (default on) catches the count mismatch at write time. |
| ST-7 | Intra-partition parse drift / bitmap under-count corruption | One bad row cascades and loses the rest of the table | 9 | 2 | 4 | 72 | `salvage` decodes each partition independently at its indexed offset (no cross-partition cascade), streams each recovered row to a callback from one reused buffer (offsets walked lazily, nothing collected), and returns `SalvageStats` with partial/complete counts plus `walk_stopped`, `first_partial` and `first_failure`. A `Data.db` that ends at a clean EOF before the index's key count is reported as truncated, not healthy. |
| ST-8 | Compressed metadata contains negative lengths/counts, oversized offset extents, non-monotonic offsets, or a chunk CRC mismatch | Panic/OOM, wrong chunk, or silent bit-rot read as valid data | 9 | 2 | 3 | 54 | `CompressionInfo::read` rejects negative signed fields and bounds count-driven walks/allocations by encoded input length; offsets must start at zero and increase strictly. The reader bounds each chunk extent by `Data.db` and the declared compressed maximum, checks LZ4 output length before decompression, and validates per-chunk CRC. `fuzz/sstable_offsets` and `fuzz/checksum_parsing` exercise metadata/data pairs and checksum parsers from golden seeds. |
| ST-9 | Partitions added out of token order to the writer | Corrupt partition trie → wrong/missing lookups | 9 | 2 | 6 | 108 | Documented precondition (`add_partition` requires token order). Not currently asserted at the API boundary — a debug-assert on monotonic keys would lower detection cost. |
| ST-10 | `seek_to_token` resident index scales with partition count | Repair Merkle scan over a multi-GB table OOMs | 8 | 2 | 3 | 48 | Fixed: `build_token_summary` downsamples to a hard `PARTITION_TOKEN_SUMMARY_MAX_ENTRIES` (65 536) ceiling; small tables keep a full stride-1 index. |
| ST-11 | Bloom filter false-positive / hash mismatch vs Cassandra | Extra Data.db reads (perf) or, if hashes diverge, missed keys | 7 | 2 | 5 | 70 | Cassandra-compatible double-hashing over Murmur3 `h1`/`h2` from `ferrosa-common`; FP rate tunable via `WriteOptions::bloom_fp_chance`. |
| ST-12 | Uncompressed Data.db had no checksum at all (stale bytes / hole / bit flip with the right length reads as valid) | Silent bit-rot or stale-segment corruption undetectable until a decode error, or never | 9 | 3 | 8 | 216 → 30 | **Fixed (T-011, then T-012).** `Digest.crc32` (every table) and `CRC.db` (uncompressed tables, per-chunk CRC32) are computed while Data.db is written (`checksum` module). T-011 wired loading into `ferrosa-storage`'s flush-open helpers only, ad hoc, one copy of the load-and-warn logic per call site. **T-012 closed the opt-in gap**: loading is centralised in `reader::{load_checksums_if_present, load_checksums_for_generation}` and every production file-backed open path now calls it — `ferrosa-storage`'s `flush.rs::open_file_sstable`, `engine.rs::open_sstable_from_dir`, the compaction executor's input open, the local index-build backend, and `ferrosa-ctl`'s `sstable` reader. `flush_files` also recomputes `Digest.crc32` from the published `.tmp` Data.db unconditionally before promote, closing the "content check can be skipped" half of this gap (`publication-safety.md` M2/M3). **Residual:** the R5 background scrub pass that would catch corruption discovered *after* publication (not at open time) does not exist yet; a caller that builds `SSTableComponents` from bytes already in memory (S3 downloads, ephemeral merge output) rather than from files still has no file to load a digest from. |
| ST-13 | `dio_align::probe` risked compiling to the always-`Unsupported` stub on ferrosa's production musl binary | A `*-unknown-linux-musl` build (`make build-musl`, the shipped Linux target) would never get a real `STATX_DIOALIGN` reading, so the write pump would always use the safe `MIN_BLOCK` (4096) floor even on hardware with a larger true alignment — never wrong, only unable to use the probed value | 3 | 10 | 2 | 60 | **Resolved: raw syscall (T-031).** `libc` 0.2.186 gates the typed `statx` struct's `stx_dio_*` fields, the `statx` FFI declaration, and `STATX_DIOALIGN` behind `cfg(any(gnu, android, all(musl, musl_v1_2_3)))`, where `musl_v1_2_3` depends on the *building* machine's detected musl version, not the target triple — so a `libc::statx`-based probe would have been gnu-only in practice. `dio_align::probe` instead defines its own `#[repr(C)]` `KernelStatx` matching the stable kernel UAPI (`include/uapi/linux/stat.h`, compile-time size/offset asserts) and calls it via a raw `libc::syscall(libc::SYS_statx, …)`, using only the unconditionally-available `libc::syscall`, `libc::SYS_statx` (per-arch), and `libc::AT_EMPTY_PATH`. The probe now runs identically on gnu and musl; `Unsupported` (old kernel, `ENOSYS`) is still counted in `dio_align_probe_fallbacks_total`, so a real gap stays observable rather than silent. |
| ST-21 (t_78c7f689) | A row body disagrees with its own `row_size`: the April 2026 writer bugs (`bda1e257` unsorted cells; duplicate col_idx under-counting the bitmap) wrote a correct `row_size` around more cells than the bitmap named, and the full decoder ignored `row_size` | The reader stopped one cell short and decoded the next "row" from leftover cell bytes, so a tenant UUID became `co_occurs_with.entity_b`. Compaction re-encoded that garbage into well-framed files: ~400 bad rows persist on the live memory cluster today and pass every check | 10 | 3 | 9 | 270 → 30 | **Fixed:** `read_row_into` checks the decoded body length against `row_size` (`check_row_framing`) and returns `Error::InvalidData` ("row framing: …") on any disagreement. It accepts both conventions: Cassandra counts the prev-size varint inside `row_size`, ferrosa's writer does not (divergence tracked as t_dcdeec03). Every full-decode path goes through it (`read_partition`, scans, the startup/self-heal smoke test, compaction input), so a misframed input is excluded at boot and aborts compaction with its inputs preserved instead of persisting. Measured 2026-10-28: 0 of all live generations on the three memory-cluster nodes are refused; 233 of 234 archived drifted generations are now refused at their first misframed row (previously each yielded 2-3 partitions of garbage before failing on a stray DeletionTime byte). Tests: `a_row_whose_cells_overrun_its_column_bitmap_is_refused_not_misframed`, `a_row_size_that_overstates_the_decoded_body_is_refused` (formerly asserted the defect as the contract), `a_row_size_that_counts_the_prev_size_varint_is_accepted`, `correctly_framed_rows_with_and_without_a_column_subset_read_back`. **Residual:** (1) a misread whose cell widths happen to sum to `row_size` (1 of the 234 archived gens) is invisible to framing; (2) the projected/key-only paths skip by `row_size` without decoding cells, so they cannot detect the disagreement; (3) rows already re-encoded by compaction are well-framed garbage and need data repair, not a reader check. |
| ST-17 (t_e0445d4b) | A row violates the writer's cell layout: col_idx out of range or unsorted, duplicate col_idx on a simple column, a path on a simple column, or a LIVE `path == None` cell on a complex column | Enforced with `assert!`: one bad row killed the calling thread for good (node2's `storage-flush`, node1's compaction executors, 2026-10-03) | 9 | 4 | 2 | 72 -> 8 | **Fixed:** `validate_row_cells` checks every row of a partition before its first byte is written and returns `Error::InvalidData` naming the column, partition key and row; the invariant is unchanged. Tests: `live_pathless_cell_on_complex_column_is_an_error_not_a_panic`, `path_on_simple_column_is_an_error_not_a_panic`, `sentinel_and_elements_on_complex_column_are_written`. Producers are fixed upstream (ferrosa-storage ST-66, ferrosa-cluster CL-32). |
| ST-14 | A `SegmentSink` that silently violates its whole-buffer-or-error contract (a short write not retried, a dropped/duplicated/misplaced/bit-flipped segment) | `AlignedPump::write_all`/`finish` see `Ok(())` and report success; the file's actual on-disk bytes diverge from what the producer digested | 9 | 2 | 6 | 108 | **Mitigated on file-backed publication (T-012, T-038–T-045).** The pump computes `Digest.crc32` on the producer side; `flush_files` recomputes it from staged `Data.db` bytes before promotion and refuses publication on mismatch, for both flush and compaction. This digest check is unconditional; `FERROSA_COMPACTION_VERIFY_OUTPUT` gates only the separate row/partition count walk. The production `FileSink` retries short writes and errors on a direct-I/O short count that violates block alignment. Faulty-sink tests still prove the digest detects silent byte divergence. Residual: this verifies Data.db bytes, not unrelated components or corruption introduced after publication; the latter is covered by the separate scrub follow-up. |
| ST-15 | The `depth >= 1` flusher thread panics or reports an I/O error while the producer is blocked waiting for a returned segment, or is never joined | A wedged producer thread (hang) if the disconnect signal were ever missed; or a leaked OS thread if `finish`/`Drop` failed to join | 8 | 2 | 3 | 48 | **Mitigated by design (T-033).** The flusher's stack unwinds through `run_flusher`'s return (not a bare panic across the thread boundary uncaught) — `JoinHandle::join()` in `AsyncBackend::shutdown` observes a panic as `Err`, surfaced as a pump error by `finish`, and WARNed by `Drop`; a plain I/O error is sent once on the one-slot error channel AND is the flusher's own return value, so it is visible from whichever side notices first. Dropping `full_tx` (in `shutdown`, called by both `finish` and `Drop`) always disconnects the flusher's blocking `recv()`, so a join can only be slow (bounded by however long the flusher's current device call takes), never indefinite. Covered by `pump_async_failure_while_parked_returns_err_promptly_no_leaked_thread` and the `pump_sync_faulty_sink_panic_propagates`-equivalent async fault-matrix rows. **Residual gap:** no test forces a genuine panic *while the producer is concurrently parked on `free`* (only a hard I/O error is exercised in that interleaving) — the panic path is exercised only via the depth-agnostic fault matrix, not specifically against a parked producer. |
| ST-16 | First-use Crossbeam Context/selector storage and rendezvous abort select packets allocate during pump waits | Backpressure creates allocator traffic | 3 | 2 | 2 | 12 | T-081 primes cached TLS Context and selector capacity at open on producer and flusher, before accepting writes. The producer warmup now enters the actual timed park path before accepting writes; `FERROSA_SSTABLE_PUMP_WAIT_WARMUP_TIMEOUT_MS` bounds this startup wait (default 1 ms, valid 1–100 ms; invalid values log and fall back). Built-in abort signals use a fixed one-slot channel solely for disconnection, avoiding zero-channel packets. The unchanged RE5 64 MiB row gate measures zero allocations. Existing async allocation and cancellation gates remain intact; custom AbortSignal implementations retain their own allocation behavior. T-034 already removed per-wait `after()` timer channels. |
| ST-18 | The file-read hook registries (`register_file_read_{range,len,rehydration}_hook`) held their `RwLock` read guard while CALLING a hook. Hooks do network I/O: the storage engine's rehydration hook downloads whole components (minutes for a large `Data.db`), the range hook a ranged GET | A registration arriving during that call queued as a writer and, `RwLock` writers blocking new readers, every evicted read in the process waited behind it until the download finished. The storage engine registers hooks on every engine open | 7 | 2 | 6 | 84 → 14 | **Fixed:** `snapshot_hooks` copies the `Arc`s out under the guard and the hooks run with no lock held (one small clone, on the NotFound path only). Tests: `io::tests::a_hook_call_in_flight_does_not_block_hook_registration`, `a_rehydration_in_flight_does_not_block_hook_registration` (each red with its path's guard held across the call). Residual: hooks are never unregistered, so each engine open in one process appends another set, and the first matching hook wins even if its engine is gone. |
| ST-19 | `write_pump_inflight_segments` accounting paired by hand (t_a594d4ee) | The gauge counted each of the `depth + 1` buffers pre-filled into `free` at open as a "return", and never counted down segments sent but not received back after `finish`; every async pump drifted it negative and the `u64` wrapped (observed 2026-10-03 on the native memory cluster as 18446744073709551508). Monitoring read a nonsense in-flight count; no data effect | 3 | 9 | 6 | 162 | **Fixed.** Each `Filled` carries an `InflightSegment` RAII token: increment on construction (just before the send), decrement exactly once on drop — after the flusher writes the segment (released before the buffer goes back to `free`, so the gauge stays `<= depth + 1` per pump), when a failed send drops it, or when a failing flusher exits with segments still queued. The decrement is checked (`release_inflight`): an unmatched release holds the gauge at 0 instead of wrapping, logs one ERROR per process, and trips a `debug_assert`. Covered by `tests/pump_inflight_gauge.rs` (small/multi-segment finish, drop without finish, flusher EIO, mid-stream bound) and `release_inflight_never_wraps_below_zero`. |
| ST-22 | Compression::decompress ignored the caller-provided uncompressed_len bound and allocated based on compressed payload metadata. | A caller could receive more decompressed bytes than permitted, violating the output-size contract. | 6 | 2 | 5 | 60 → 12 | Fixed: decompress now delegates to decompress_into and rejects output exceeding the caller's bound. Regression tests cover None, Lz4, and Zstd. Residual risk: callers can still request large allocations, and chunk_length metadata lacks an independent upper bound. |
| ST-23 | **Stored bytes differ from what the writer produced** (a write the device corrupted, or a byte that rots later). Since 2026-12-12 `ferrosa-storage` publishes an SSTable without reading it back, so the writer's own checksums are the only record of what the bytes should be. | A read that reaches the bad chunk fails its per-chunk CRC (never wrong data); until then the fault is latent and the commit log or compaction inputs that could rebuild it may already be gone. | 8 | 2 | 4 | 64 | The writer hashes every chunk and the whole file from the bytes in memory (`the_writer_stores_a_crc_for_every_compressed_chunk_and_a_file_digest`, `..._uncompressed_...`), and `stored_checksums::StoredChecksumVerifier` compares stored bytes with them in a stream, so the upload and the background scrub in `ferrosa-storage` verify the file with the read they already make. A flipped byte is reported with its chunk index; a missing chunk, a short file and a digest mismatch are distinct errors; an unparseable checksum component is an error, never "no checksums" (`stored_checksums::tests`). Residual: a file with neither chunk CRCs nor a digest (older formats) cannot be verified and is reported as such; a writer logic error is not detected by a checksum match. |

## Top risks to act on

1. **ST-2 (RPN 189) — range tombstone skip.** The reader silently drops range
   tombstone markers, so range deletes are invisible through this path. This is
   the highest-RPN item because the effect is *incorrect query results*, not a
   loud failure. Either implement range tombstones or make the engine guarantee
   it never routes range deletes through BTI, and add a fail-loud guard.
2. **ST-3 (RPN 144) — complex columns.** Collections/UDT/tuple are deferred;
   any consumer that needs them must not silently get degraded data.
3. **ST-1 (RPN 120) — BTI byte compatibility.** Severe but well-mitigated by the
   binary-exact Cassandra oracle; keep the fixture suite green on every change.

## Detection assets

- `tests/cassandra_compat.rs` — binary-exact round-trip vs Cassandra fixtures.
- `tests/property_tests.rs` — proptest round-trips over the codec surface.
- `tests/p0_production_disk_replay.rs` — real on-disk replay regression.
- `validate_data_extent` + `WriteOptions::verify_output` — truncation/partial-write guards.
- `salvage` / `SalvageStats` — best-effort recovery + observability on corrupt tables.
- `tests/oracle.rs` + `tests/golden/` (T-035) — a checked-in golden corpus
  froze today's writer output byte-for-byte, ahead of the write-pump rewrite
  (`ferrosa-suite/specs/sstable-write-pump/`) that changes how `writer.rs`
  produces `Data.db`. `oracle_golden_reproduction` catches any byte drift
  that rewrite introduces; `oracle_file_backed_matches_in_memory` (1000
  proptest cases) catches the writer's two entry points diverging from each
  other.
- `checksum_` prefixed tests in `checksum.rs`, `writer.rs`, `reader.rs` (T-011) —
  digest/CRC.db format proptests, writer↔`crc32fast` cross-checks across chunk
  boundaries, a flipped-bit-in-Data.db regression naming the failing chunk
  offset, and an old-SSTable-without-components-still-reads regression.
- `pump_sync_` prefixed tests in `pump.rs` + `tests/pump_sync_alloc.rs` (T-032) —
  block/offset/address alignment and write-count bounds across probed blocks
  {4096, 8192, 65536} × configured segments {1, 4095, 4097, 1 MiB, 1 MiB+1};
  byte identity against a real `FileSink`-backed `DirectWriter`; the ST-14
  digest-divergence property over all six silent-corruption `FaultySink`
  faults; hard-failure faults (`Eio`/`Enospc`/`FsyncFail`/`SetLenFail`/`Panic`)
  surfacing as `Err`/panic naming the path; `Drop`-without-`finish` safety; and
  a counting-allocator regression for zero allocations in the write hot path
  after warm-up.
- `pump_async_` prefixed tests in `pump.rs` + `tests/pump_async_alloc.rs`
  (T-033, completed T-034) — the ST-14 fault matrix, now the FULL 11 `Fault`
  variants (5 hard: `Eio`/`Enospc`/`Panic`/`FsyncFail`/`SetLenFail`; 6 silent)
  at depths 1–4; depth 0..=4 mode parity; BP1/BP2 bounded-in-flight-then-
  blocks; BP4 resume with 25 randomized gate schedules by default, 10 000
  under `--release`, byte-identical every time; BP5/ST-15 failure-while-parked
  and BP6/CD1 abort-while-parked, both prompt with no leaked thread; CD2/BP8
  exactly-one-stall-edge watchdog; CD3 deterministic ≥ 3-segment `pwritev`
  coalescing; CD4 park-count contention budget (`thread_local!`, isolated
  from concurrently-running tests); and the ST-16 deterministic-vs-sustained-
  vs-sustained-backpressure allocation split in `tests/pump_async_alloc.rs`
  (see ST-16's own row for what T-034 did and did not resolve there).
- `tests/pump_loom.rs` (T-034, `--features loom`-only — NOT
  `RUSTFLAGS="--cfg loom"`, which breaks `tokio`'s own `cfg(loom)`-gated code
  since this crate pulls tokio in transitively via `ferrosa-common`; found by
  running it, not assumed) — a `loom` model of the producer/flusher protocol
  (decisions.md D2/D7) behind a `loom::sync`-based channel shim (loom cannot
  instrument `crossbeam_channel`'s own internals): one producer, one flusher,
  `depth` ∈ {1, 2}, a flusher error and a flusher panic injected at every
  segment index across every interleaving `loom::model` explores (the
  injected panic is caught inside the modeled flusher's own closure, not left
  to cross loom's scheduler as a real unwind — loom does not propagate a
  cross-thread panic through `JoinHandle::join()` the way `std::thread` does,
  found by running it). Proves no deadlock, every segment token returned-to-
  `free` or dropped exactly once, and the producer always terminates. Run
  with `cargo test -p ferrosa-sstable --release --features
  test-support,loom pump_loom_`.
- `tests/pump_stress.rs` (T-034) — 64 concurrently open pumps, independently
  randomized segment/depth/byte-count/fault, inside a 60 s enforced wall
  budget. Proves every pump reports an outcome, no flusher thread outlives
  its pump (`pump::live_flusher_threads()`, new T-034 test-only
  instrumentation), and peak process allocation stays within a generous
  multiple of the sum of each pump's own `(depth + 1) * segment` — the
  bounded-ring rule under real concurrency, not just one pump at a time.
- `tests/pump_inflight_gauge.rs` (ST-17, t_a594d4ee) — the process-wide
  `write_pump_inflight_segments` gauge returns exactly to its starting value
  after every async-pump exit path and stays `<= depth + 1` mid-stream. Its
  own binary, with its tests serialized on a mutex, so no other pump in the
  process perturbs the global gauge.

## Component output coverage (T-040)

`component_pump_` tests exercise every component with direct and buffered sinks
under None/LZ4/Zstd, and check partial-tail truncation, empty components, sync
completion and surfaced sync errors. Metadata now receives the same pump I/O
failure handling as Data.db. Golden oracle tests guard format identity. The
T-081 change removes table-sized trie/Rows/CRC output buffers from production.
`metadata_stream_` tests cover 100,000 keys without workspace growth and
multiple clustered partitions with local trie padding preserved, across every
codec. CRC and Bloom use the same encoder for memory and streamed output.
Long-key frontier growth and existing Bloom sizing remain explicit bounds;
Rayon injection remains under unchanged strict tests. Crossbeam wait storage
is initialized at open, and abort-only channels avoid rendezvous packet
allocation; payload channels and cancellation semantics are unchanged.

Test-support pump hooks are scoped by output directory and wrap each real sink
once at open. Integration tests can record effective segment/depth/mode or inject
backpressure without process environment changes; guards unregister on drop.
Production builds do not include the hook registry or its locks.

### Pump wiring acceptance (T-045)

Fixed component labels count pump opens by I/O mode, successful physical bytes (including padding), and sink write requests. The counters use atomics and resolve labels once per file; no per-write allocation or registry lock is added. Scoped test traces preserve real file I/O and detect known legacy component-write routes.

T-041 adds deterministic closed-gate evidence across writer components and
codec/pump/read-ahead boundaries, device-error wakeup and final-header ordering.
A disconnected free channel consults the already-published one-slot error
channel so a device failure keeps its original cause. Producer cancellation
still cannot interrupt a kernel/device call; flusher join waits for its return.
The minute-stall test checks progress and byte identity, not a throughput SLA.

T-041 also resolves the per-prefetch payload allocation: current and spare
windows are allocated at open, each at most `min(file_length, window)` bytes.
Requests move the spare Vec to the worker; responses move it back even on read
failure, and refill moves the former current Vec into the next request. Random
seeks drain/reuse the irrelevant prefetch; failed sends return the owned spare.
A controlled cancelled input proves reader drop joins and releases ownership.
Two buffers allow one current window and one asynchronous prefetch. There is no
third payload allocation or payload copy in this hand-back. Existing transport
channel and underlying direct-I/O scratch allocations are separate surfaces.

### Incremental cursor validation (2026-10-23)

Sequential scans avoid shared chunk-cache locks but retain CRC, length and
full row/cell decoding checks. Reusable-row reads reject missing partition end
markers. Incremental writer state prevents finalization after a failed row or
before `end_partition`; no partly streamed output is publishable. The tests
in `scan_cursor.rs` cover codecs, exact values, lookup indexes, byte parity,
pull rate, allocation count and failure states. The maximum row/cell width
remains part of the memory bound.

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

## Index memory ownership (2026-12-04)

Resident index allocations use atomic byte reservations; a reservation outlives every shared buffer clone. On reservation/allocation failure the reader uses a mapping, and mapping failure uses positional I/O. This is a bound on owned index bytes, not a hard process-RSS guarantee. Tests cover concurrent reservations, final-owner release, nested cgroup limits and both buffered/mapped slice lifetimes.

## Locked resident mapped index pages (2026-12-14)

| ID | Failure mode | Effect | S | O | D | RPN | Mitigation / status |
|----|--------------|--------|---|---|---|-----|---------------------|
| ST-24 | A mapped index page an inline read uses is evicted between a residency check and the access | A runtime worker page-faults to the device: every task on that worker waits on I/O | 7 | 1 | 7 | 49 | **By construction.** No probe is used. A page's bit is set only after `mlock` locked it and its bytes were reserved (`index_residency::ResidentPages::lock_after_read`); bits are never cleared while the mapping lives, and unmapping (which unlocks) happens before the reservation is released. Tests: `a_range_read_on_the_blocking_path_is_served_inline_afterwards`, `a_range_spanning_a_locked_and_an_unlocked_page_is_refused`, `locked_page_bytes_are_reserved_once_and_released_when_the_mapping_drops`. Residual: an external truncation of a mapped index (never done by ferrosa) would SIGBUS any mapped read, locked or not. |
| ST-25 | The page lock is refused: budget exhausted, `RLIMIT_MEMLOCK` (systemd's default `LimitMEMLOCK` is 8 MiB), or `EPERM` | Bits stay clear, so mapped index reads keep the old hand-off to a blocking thread (the lab's ~39% of local reads): a throughput loss, never a wrong answer | 4 | 6 | 2 | 48 | **Designed fallback, observable.** `ferrosa_sstable_index_page_lock_refused_total{reason}` counts each refusal; `ferrosa_sstable_index_locked_bytes` is the locked total; a WARN fires on the edges only (started failing, reason changed, recovered) and, for `memlock_limit`/`permission`, names `LimitMEMLOCK`/`ulimit -l` as the fix. A refused lock holds no budget. Tests: `a_page_lock_the_budget_refuses_leaves_the_range_refused_and_counted`, `with_page_locking_off_mapped_reads_are_refused_and_counted`, and, with a real lowered `RLIMIT_MEMLOCK` in a child process (`index_residency::memlock_tests`), `a_page_lock_over_rlimit_memlock_is_refused_counted_warned_once_and_recovers` (ENOMEM on Linux, EAGAIN on macOS) and `a_page_lock_with_rlimit_memlock_zero_is_refused_as_the_platform_reports` (EPERM, `permission`, on Linux only; macOS returns EAGAIN). Both assert one WARN per episode naming LimitMEMLOCK, no budget held, and the recovered edge; red under a wrong classifier and under a per-event WARN. |
| ST-26 | Locked pages pin memory the OS can no longer reclaim | Up to the shared index budget (`FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES`, default half of effective memory) of index pages stays resident until its SSTable is dropped | 5 | 3 | 3 | 45 | Locked bytes are reserved from the same budget as buffered indexes, so the two together stay within it; only pages a read touched are locked, not whole files. `index_mmap_lock_resident = false` turns locking off. **Mitigated (2026-12-14):** a lock refused for budget unlocks the coldest locked pages on that budget (CLOCK over a per-page access bit the inline path sets with a relaxed store) and retries once. Unlock order: clear the bits (`SeqCst`), `read_scope::quiesce` (ferrosa-common FC-13), then `munlock` and release; a drain past `FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS` re-sets the bits and unlocks nothing (`ferrosa_sstable_index_page_unlock_drain_timeouts_total`, edge WARN). Unlocks are counted in `ferrosa_sstable_index_page_unlocked_total{reason}`; an unlocked page hops again and relocks. Tests: `a_full_budget_releases_cold_pages_so_a_new_mapping_reads_inline` (red before: "left: None"), `eviction_waits_for_an_inline_reader_that_saw_the_page_before_unlocking_it` (red under munlock-before-clear and no-drain mutations), `a_reader_stuck_in_its_scope_abandons_the_unlock_and_keeps_the_page_locked`, `inline_readers_racing_eviction_always_read_correct_bytes`. Residual: no eviction runs without budget pressure, so cold pages stay locked while the budget has room (by design: they cost nothing the budget did not allow); a failed `munlock` keeps its bytes reserved (over-counts, logged at ERROR). |
| ST-27 | A generation this node just wrote is published with its mapped index unlocked | Its first reads, all of them in a steady write load, are handed to a blocking thread as `index_mapped` (the lab's residual ~2% of local reads after #743, with no lock refusal) | 3 | 6 | 3 | 54 | **Mitigation superseded (2026-12-16): lock-ahead removed (ST-28).** A new generation's index pages lock as reads touch them and cold pages are evicted for room, so its first reads may hop once (`cause="cold_mapping"`); locking a flush's index pages as they are written, with eviction, is the open alternative. History: **Mitigated (2026-12-14, t_bdad08a4).** Observable first: `ferrosa_sstable_index_mapped_refusals_total{cause}` names every refused read's cause (`cold_mapping`, `first_touch`, `refused_before`, `unlocked`, `lock_refused`, `lock_disabled`), counted on the refusal path only. Fix: the pre-publication warm locks a demand-paged `Partitions.db`/`Rows.db` whole (`SSTableReader::lock_index_ahead`), from free budget only: a short budget locks and evicts nothing and the first reads keep the hop (`ferrosa_sstable_index_lock_ahead_total{outcome="budget"}`). Tests: `index_residency::lock_ahead_tests` (each cause; `locking_ahead_lets_the_first_inline_reads_of_every_page_run`; control `a_short_budget_locks_nothing_ahead_evicts_nothing_and_keeps_the_hop`), and in ferrosa-storage `inline_read_fresh_sstable_index` (red before: 4,887 of 5,000 first reads handed off). Residual: a generation larger than the free budget, or published with warming off, still hops on first touch; `mlock` of pages not in page cache faults them in on the flush/compaction thread. |
| ST-28 | Every SSTable write bypassed the page cache, flush included, and every new SSTable was warmed by reading it back whole (2026-12-16) | A flush output was read straight back from the device by the write verify and the warm, so reads of just-written data could not be served from memory; a compaction output, written around the page cache, was then warmed through it and landed 100% resident in both caches, evicting query-hot data; the warm assumed a whole file fits the free room (lab: 6.40 GB loaded to keep 1.35 GB) and lock-ahead assumed a whole new index fits the index budget | 5 | 8 | 6 | 240 → 30 | **Fixed:** `WriteOptions::output_cache` chooses per write. `WriteThrough` (flush): through the page cache, and each data chunk admitted to the resident cache from the writer's bytes, evicting by LRU like any admission; adopted by the published reader after verification. `Bypass` (compaction): around the page cache (`FERROSA_SSTABLE_DIRECT_IO=0` vetoes it) and into no chunk cache. The whole-file warm and index lock-ahead are removed. Tests: `write_through_admits_every_{compressed,crc_checked}_chunk` (control: no raw-path admission fails it), `written_chunks_beyond_the_budget_evict_and_stay_within_it` (control: non-evicting admission fails it); in ferrosa-storage (`mincore` and the cache's own counts) `a_flushed_sstable_is_in_the_page_cache` (RED: 3% resident), `a_flush_fills_the_chunk_cache_without_reading_its_file_back` (RED: 76 of 76 chunks read back; control: no admission → 0 of 76 resident), `a_compaction_output_is_not_in_the_page_cache` (RED: 100% page-cache resident; RED: 151 of 151 chunks loaded into the chunk cache). Residual: compaction output starts cold, so its first reads miss; `fnf` files are not written through. |
| ST-29 | A seek into a partition lands after the range's first row, or a reverse read stops early | Rows missing from a range read, silently | 9 | 2 | 2 | 36 | Every range between tested bounds, both directions, paged and whole, is compared with a full read: typed and text keys, two clustering columns, no row index, compressed and `fnf` files, version 1 files and real Cassandra files (`tests/partition_range_read.rs`, `reader/range_read.rs`). The trie seeks are compared with a sorted list (`trie/seek.rs`), and a child pointer that does not go backwards is an error |

## Borrowed point reads and immutable cache slots

Malformed node headers are validated in full before selecting a transition;
owned/borrowed differential and truncation tests cover every node type. Cache
headers must never be mutated while held by a reader: exclusive ownership is
checked with `Arc::get_mut`, otherwise admission is bypassed. Atomic reservations
include unpublished admissions and cap resident byte charges. Concurrent tests
check key/byte integrity and exact quiescent accounting. Direct-mapped collisions
and contention bypass can lower hit rates; local microbenchmarks do not establish
end-to-end speedup or cache-policy equivalence.

## Native immutable data cache (2026-12-05)

Native capacity is charged until the final mapping owner drops, including pinned
readers after eviction; tests include native page rounding and concurrent leases.
Publish only after CRC/decompression/length validation. Bounded pressure eviction
prevents permanent exclusion of larger size classes. Owner-close invalidation
visits only that reader’s resident directory range rather than retaining historical keys. Optional
scratch mapping failure uses bounded heap scratch; failed data verification never
publishes. Heap metadata, result cells and separately budgeted index buffers can
raise total RSS beyond the native payload budget. Same-path replacement through
path-keyed file-descriptor caching needs separate identity validation; unique
cache-reader identities alone do not fix that existing descriptor limitation.
Local tests and Miri are not a measured lab speedup or a lock-free cache claim.

### Radix/aligned-cache risks and guards

- Stale generation or recycled slab bytes: reader-local directories, slot clearing
  before reclamation and immutable read pins retain mapping ownership. Concurrent
  eviction/retirement tests verify held bytes and unrelated owners.
- Sparse directory growth bypasses memory bounds: every radix node reserves from
  the payload budget before allocation; conservative entry/index charges also
  apply. Empty nodes remain budgeted until reader retirement. Admission can refuse
  when metadata fills the budget; bounded uncached reads remain available.
- Alignment padding silently consumes RAM or leaks mappings: Unix trims prefix/
  suffix mappings, validates native-page lengths, and owns the exact retained
  range. Small-budget and 2 MiB alignment tests cover the mapping boundary; Miri
  exercises lease aliases/reuse with an initialized substitute mapping.
- Linux huge-page promotion introduces pauses or fails to materialize: advice is
  opportunistic. Verify actual backing and fault/tail behavior in live runs; local
  alignment/Miri results do not prove physical huge-page allocation.

### Chunk-load coalescing (t_2aa63e9e, 2026-12-11)

| Failure mode | Effect | Guard / detection |
|---|---|---|
| Concurrent misses on one chunk each read the device | duplicate device reads, wasted cache churn (lab: 6.4 GB loaded for 1.35 GB cached) | single-flight flight table; `duplicate_loads_total` must stay 0; `concurrent_misses_on_one_chunk_cause_one_device_read` (RED on the old code: loader ran more than once) |
| A failed load hands waiters empty or stale bytes | wrong query result | a failed load resolves every covered waiter with an error, nothing is published; `a_failed_load_fails_every_waiter_and_is_not_cached`, loom `a_failed_load_reaches_every_waiter_as_an_error` |
| Leader unwinds (panic) and followers hang | stuck reads | `Lead` drop abandons owned flights; followers retry (≤ 8 takeovers, then error); `a_leader_that_panics_is_taken_over_by_a_follower`; loom model deadlocks when abandonment is removed (negative control) |
| A lock held across the device read | one slow read stalls others | flight/table mutexes never span the read; `a_stalled_device_read_holds_no_lock_other_reads_need` stalls a single and a merged read (negative control: holding the policy mutex across the merged read fails it) |
| Unbounded waiters per load | memory and wake storms | `read_coalesce_max_waiters`; overflow reads uncached, counted (`waiter_overflows_total`), logged at edges |
| Unbounded merged buffer | memory spike | `read_coalesce_max_span_bytes` caps a merged read (off by default); proptest asserts no read exceeds span |
| Merged read hands a reader another chunk's bytes | silent corruption | per-chunk extent slicing, per-chunk CRC/decompress before publish; proptest compares each reader against a reference; reader test with a corrupt chunk in the run |
| Merging raises tail latency | p99 regression | measured (p99 409 → 978 µs at 16 adjacent misses), so merging defaults off; leader-serial decode is the cause to fix before turning it on |
| Write-through evicts hot data | hit rate drops after a flush | admission is the cache's ordinary sampled-LRU admission, so a flush displaces the least recently used chunks, by design (a just-written chunk is presumed hot); admitted chunks are speculative, so `unused_dropped_bytes_total` shows write-through no read used; `written_chunks_beyond_the_budget_evict_and_stay_within_it` |
| Write-through caches wrong bytes | silent corruption | the chunk admitted is the exact decoded input the writer compressed or checksummed; `write_through_admits_every_*_chunk` reads every value back from the written-through chunks with no file load |
| Write-through outlives a refused publication | chunks of a file nobody reads hold memory | the chunks belong to one cache owner; a refused publication drops it, and dropping an owner removes its entries |

## `fnf` framing layer (2026-12-11)

The design-level analysis for the whole format is in
`specs/proposed/fnf-format/fmea.md`. These rows cover the code that exists.

| ID | Failure mode | Effect | S | O | D | RPN | Control |
|---|---|---|---|---|---|---|---|
| FNF-1 | A frame with a damaged byte is decoded | Wrong data returned | 10 | 2 | 2 | 40 | CRC32C over frame head and body, checked before the body is returned; `a_frame_with_any_flipped_byte_is_refused`, and the property `damage_never_produces_a_partition_that_was_not_written` |
| FNF-2 | A length read from the file sizes a read or allocation | Memory exhaustion from a tampered or damaged file | 7 | 3 | 2 | 42 | The reader's limit bounds `len` before the body is touched; `a_declared_length_over_the_readers_limit_is_refused_before_the_body_is_touched` |
| FNF-3 | A chain with a frame missing is returned as a shorter partition | Rows and tombstones in the lost frame vanish; older data reappears | 9 | 3 | 2 | 54 | Position and back-pointer checked in `reassemble` and in `Scanner`; `a_chain_with_a_frame_missing_is_refused`, `the_scan_does_not_report_a_chain_with_a_frame_cut_out`, `the_scan_does_not_join_a_frame_from_another_partition` |
| FNF-4 | Resync lands inside a body that contains the sync word | Garbage decoded as a partition | 10 | 2 | 2 | 40 | Two consecutive verified frames required; `a_sync_word_inside_a_body_does_not_fool_the_resync`, `a_single_frame_after_damage_is_not_trusted` |
| FNF-5 | A valid footer with a wrong count is trusted | A file missing partitions is treated as complete | 9 | 2 | 2 | 36 | `state_of` compares the footer's count with the scan; `file_state_follows_the_model` |
| FNF-6 | Resync cost on adversarial data | A region dense with sync words and plausible lengths makes resync compute a checksum per candidate | 4 | 2 | 6 | 48 | None yet. Bounded by region size times frame limit. Needs a budget before the scan is exposed to untrusted files. |
| FNF-7 | The scan needs the whole region in memory | Cannot be used on a large file | 6 | 9 | 1 | 54 | Not wired to any caller. A windowed scan over `ReadAt` is on the roadmap. |
| FNF-8 | A slot directory entry points at the wrong frame | Bytes of another partition are decoded at a position | 10 | 2 | 2 | 40 | The directory is covered by a CRC32C in the footer; `Directory::decode` refuses entries that are out of order or outside the file; `read_slot` refuses a slot whose verified frames do not add up to the length the directory gives. `a_slot_pointing_at_the_wrong_frame_is_refused`, `a_directory_that_does_not_describe_a_file_is_refused` |
| FNF-9 | An `fnf` file is read by the BTI path, or a BTI file by the `fnf` path | Garbage decoded | 9 | 2 | 3 | 54 | The format is taken from the file's own first eight bytes at open, never from the table option. An `fnf` data file with a `CompressionInfo.db` is refused. `fnf_reads_back_what_bti_reads_back`, `changing_a_table_between_bti_and_fnf_keeps_every_row` (storage) |
| FNF-10 | The writer ends a file inside a partition, or frames a partition without its last frame | A partition missing rows is published | 10 | 2 | 2 | 40 | `Framer::finish` refuses while a partition is open; the writer's own gate refuses an unfinished streamed partition; the read-back check after every write counts partitions. `the_framer_refuses_misuse` |
| FNF-11 | A file with no footer is served with fewer partitions than were written | Missing rows, silently | 9 | 2 | 2 | 36 | `SSTableReader::open` refuses an `fnf` file whose footer or directory does not verify, so the engine excludes it at startup and self-heal re-fetches it. `a_file_with_no_footer_is_refused_by_the_reader_and_walkable_by_a_tool`, `a_damaged_stored_directory_is_not_trusted`; in storage, the truncated-file startup and self-heal tests pass with `FERROSA_SSTABLE_FORMAT=fnf`. |
| FNF-12 | Salvage of a file damaged in the middle | A tool walking the frames recovers only the partitions before the damage | 4 | 2 | 4 | 32 | Stated limit of version 1: positions count from the start of the stream. Needs the windowed scan with resync, or frames that carry their stream position. No salvage tool exists yet. |
| FNF-13 | A packed frame declares a length it does not hold, or is decoded with another codec | Memory exhaustion, or wrong bytes | 9 | 2 | 2 | 36 | The declared length is covered by the frame CRC32C, bounded by the reader's frame limit and by the slot buffer before it sizes anything, and the decoded length must equal it; the codec comes from the checksummed header. `a_compressed_file_refuses_damage_and_a_codec_it_was_not_written_with`, `a_frame_that_does_not_shrink_is_stored_as_written` |
| FNF-14 | A node that predates `fnf` opens an `fnf` file | It parses the file as BTI and fails, or decodes garbage | 9 | 2 | 4 | 72 | `CREATE`/`ALTER` to `'fnf'` is refused unless every other node advertises `CAP_FNF_READ` (`fnf_is_refused_until_every_other_node_advertises_it`; over real handshakes in `ferrosa-cql/tests/fnf_cluster_gate.rs`). A node default of `fnf` is in force only while every other node advertises it; until then tables that name no format are written as BTI and the node logs it (`ferrosa_storage::fnf_gate`). Three real nodes: `ferrosa/tests/fnf_end_to_end_process.rs`. Not covered: an older binary or the index builder pointed at the data, and a node of an older build that joins after `fnf` files exist (t_ac228e4d). |
| FNF-15 | The directory grows with the file | 28 bytes of memory per 32 KiB of data in the writer and in every open reader | 4 | 5 | 3 | 60 | Same order as BTI's chunk offsets (8 bytes per 16 KiB). A directory over 1 GiB is refused at open. |
| FNF-16 | A frame that passes its CRC32C sits in the wrong place in its chain (wrong position, back-pointer into another partition, LAST flag dropped or added, a head inside an open chain) | Bytes of another partition, or a cut partition, decoded as if whole; a lost frame can hold a tombstone | 10 | 2 | 2 | 40 | Each directory entry records the chain state at its slot's first frame (`FRSSTD02`). `Directory::decode_slot` walks every frame with `ChainState::advance` from that state and refuses the slot unless it ends in the state the next slot starts in, so a slot read alone is checked across both boundaries; `Directory::decode` refuses a first slot that does not start between partitions and an open-chain entry whose head is not before it; `Directory::rebuild` stops at the first broken transition. Before 2026-12-13 only each frame's CRC was checked (review finding P1). `a_sequence_gap_inside_a_slot_is_refused`, `a_back_pointer_to_another_partition_inside_a_slot_is_refused`, `a_head_frame_inside_an_open_chain_is_refused`, `a_sequence_gap_at_a_slot_boundary_is_refused`, `a_chain_left_open_at_a_slot_boundary_is_refused`, `a_continuation_opening_a_slot_after_a_closed_chain_is_refused`, `rebuilding_a_directory_stops_at_a_broken_chain` |

Each control was checked by breaking it and confirming the named test fails.

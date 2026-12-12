# 022 — Ferrosa-native SSTable format (`fnf`) with recoverable framing, beside a BTI export path

- Status: proposed
- Date: 2026-10-29
- Supersedes: none
- Related: ADR-004 (BTI-only, Big format deferred), `specs/lean4/Ferrosa/Storage/{Recovery,Tombstone}.lean`,
  `specs/lean4/Ferrosa/Storage/ObjectFormat.lean` (object storage, indexes, encryption, tunables),
  [blueprint: decisions, architecture, threat model, FMEA, plan](../proposed/fnf-format/),
  [`fnf` vs Vortex vs BTI comparison](../proposed/fnf-vs-vortex-vs-bti.md)

## Context

`ferrosa-sstable` writes and reads the Cassandra 5.x **BTI** format. That choice buys
compatibility and a very compact, very fast index, and it also inherits three properties that
are invisible until a machine dies:

1. **No checksum over any index structure.** The only CRCs in the format are per compressed
   chunk and `CRC.db` over the data extent. `Partitions.db`, `Rows.db` and the trie blocks
   have none. A flipped byte in an internal trie node does not fail to parse; it redirects
   every key under that subtree, and the walker still returns `Ok`.
2. **The index is an authority, not an accelerator.** `sstable-verify` compares the footer's
   `key_count` against a linear walk of `Data.db`, but only in one direction
   (`reachable < expected` errors). A trie that lost entries while `Data.db` stayed intact
   passes, and lookups then silently miss partitions. Cassandra's own answer is
   `sstablescrub`, an offline O(N) tool (CASSANDRA-9591 made it work with `Index.db` *missing*,
   on the argument that data is the authority and the index only an accelerator — a property
   the format does not enforce and the reader does not have).
3. **A torn file yields nothing.** The trie's root and footer are written at close, so a
   partially written `Partitions.db` does not open. Data is still salvageable only because
   `salvage` enumerates by walking `Data.db` (`next_partition_count`) rather than consulting
   the index — a deliberate exception in the reader, not a property of the file.

Two related findings from the Lean specs: the commitlog records carry no CRC either
(`Storage/Recovery.no_checksum_detects_only_truncation`), and a cell's `i32` local-deletion-time
wraps past 2038 (`Storage/Tombstone.ldt_overflows_before_2038_reachable_now`) — a bug class
Cassandra ships an `sstablescrub --reinsert-overflowed-ttl` flag for (CASSANDRA-14092).

## Implementation status (2026-12-12)

Version 1 of the data file is built and can be selected. It is a **preview**: it implements
the framing of this record and not yet the rest. It is swappable with BTI in the engine:
`ferrosa/tests/fnf_end_to_end_process.rs` runs real node processes (one node with the table
option and a local object store, one node whose default is `fnf`, and three-node clusters at
replication factor three with the table option and with the default)
and requires an `fnf` table to answer every query as an identical BTI table does, across
flush, deletes, restart and a switch back to BTI.

| Part of this record | Status |
|---|---|
| Opt-in per table, BTI the default | Built. `CREATE TABLE` / `ALTER TABLE ... WITH sstable_format = 'fnf'`, or `[storage] sstable_format = "fnf"` in the node's config file as the default for tables that name no format. The table option wins. |
| Header, footer, frames, partition as a chain of frames | Built (`ferrosa-sstable/src/fnf/`). |
| Body: a hand-rolled layout | **Not built.** A version 1 frame holds the partition's bytes in the BTI encoding. The partition index, row index, filter and statistics are those of a BTI table. |
| Trie index inside the file | Not built. Version 1 keeps `Partitions.db` and `Rows.db` as separate components and adds a slot directory after the last frame (16 bytes per 32 KiB), which maps a position in the partition stream to a frame. |
| Recovery of a file with no footer | The reader refuses such a file, so the engine excludes and re-fetches it. The frame walk that finds its whole partitions is built (`Directory::rebuild`); a salvage tool that uses it, and reading past damage in the middle of a file, are not. |
| Compression | Built. The table's codec (LZ4, Zstd) is applied to each frame body; the header names the codec and a frame that does not shrink is stored as written. |
| Object-storage ranged reads, very large objects | Not built. An `fnf` generation is uploaded, evicted and rehydrated as a BTI generation is. |
| Secondary index components and links | Not built. Existing sidecar indexes work unchanged. |
| Encryption at rest | Not built. |
| Integrity evidence | Not built. |
| Cluster feature gate | Built for the table option: `CREATE`/`ALTER` to `'fnf'` is refused unless every other node advertises the handshake capability `CAP_FNF_READ`; a node not yet heard from counts as one that does not. Built for the node default: it is in force only while every other node advertises the capability, and until then tables that name no format are written as BTI (logged). **Not gated:** readers outside the cluster (an older binary reattached to the data, the remote index builder), and a node of an older build that joins after `fnf` files exist. |
| Export to Cassandra | Works as described: switch the table to `'bti'` and compact. |

The format version is 1 and may change. A later version that builds the hand-rolled body
will not read version 1 frames as its own; version 1 files are rewritten by compaction.

## Decision

Add a second on-disk format, **`fnf` (Ferrosa native format)**, which is **opt-in per table.
The default stays `bti`.** (Decided 2026-12-11, replacing the earlier "default from day one":
an older binary cannot read `fnf`, so default-on would remove the rollback path.) A table is
created with or altered to `fnf` only once a cluster feature gate reports every node at a
version that reads it. `bti` also remains the export format (switch the table, compact, hand
the output to Cassandra) and the ingest format. It keeps
BTI's data encoding and trie index — the fast path is the reason the trie exists and it stays —
and changes the *framing*:

| | BTI | fnf |
|---|---|---|
| Data records | unframed, back-to-back | a chain of bounded frames per partition, each `len:u32 \| crc32c:u32 \| frame head \| body` |
| Index integrity | none | `crc32c` per 4 KiB trie block |
| Index authority | required to open | accelerator; `Data.db` is the authority |
| Torn tail | file does not open | **prefix is servable**, state is named |
| Completeness | footer present or not | `COMPLETE` / `RECOVERABLE(n)` / `TORN` |
| Resume a flush | impossible (trie is finalized) | truncate at the last verified record, continue |
| One damaged record | costs every partition after it | **costs only itself**: scan to the next `sync` word, require two consecutive accepted candidates |
| Default | **default for new tables**; also export and ingest | opt-in per table, behind a cluster feature gate |

Backward compatibility in the *write* direction is explicitly **not** a requirement. A table
that must be readable by Cassandra is switched to `bti` and compacted; the compaction output is
BTI and Cassandra reads it. The reader accepts both formats simultaneously, dispatched on a
magic sniff, so migration and ingest work per table with no cluster-wide flag day.

### Layout

```text
All integers are little-endian.

fnf header  (48 B)
  magic:8 = "FRSSTB01" | version:u16 | flags:u16 | generation:u64
  | partition_count_hint:u64 | file_id:16 (random) | header_crc32c:u32

data region
  partition* = frame+                                (a chain; see "Frame chain" below)
  frame      = sync:u32 | len:u32 | crc32c:u32 | kind:u8 | flags:u8 | seq:u32 | head_off:u64 | frame body
    sync  = 0x464E4601; crc32c covers the `len` bytes after it (frame head and body)
    kind  = HEAD (body begins key_len:u16 | key | partition-level deletion) or CONT
    flags = LAST on the final frame of the chain
    seq   = position in the chain, from 0
    head_off = file offset of the chain's HEAD frame (0 in the HEAD itself)

trie index  (Partitions.db, Rows.db)
  trie blocks, each: payload | crc32c:u32          (4 KiB target block size)

fnf footer  (64 B, written last, fsync'd before publish)
  magic:8 = "FRSSTF01" | partition_count:u64 | min_token:i64 | max_token:i64
  | data_rolling_crc32c:u32 | index_off:u64 | index_len:u64
  | index_crc32c:u32 | reserved:u32 | footer_crc32c:u32
```

**Frame chain** (decided 2026-12-11). A partition is one or more frames, written
back-to-back. A frame is bounded by the frame ceiling (a tunable; default 2 MiB, the same as
the unit ceiling), so the writer holds one frame at a time and its memory does not depend on
the partition's size. A small partition is a single frame that is both HEAD and LAST, at a cost
of 26 bytes in all (12 of sync, length and checksum; 14 of frame head). Each frame holds whole rows and is
self-contained: its own meta block and value arena. A value larger than a frame keeps its
chunk directory. The row trie points at a frame offset and a row ordinal. A scanner that lands
on a CONT frame finds its partition through `head_off`.

A reader puts a chain together by `seq` and refuses one that does not start at 0, has a gap,
or has no LAST frame (`a_chain_reads_back_as_the_partition`, `a_gap_in_a_chain_is_refused`,
`a_chain_with_no_last_frame_is_refused` in `ObjectFormat.lean`). A missing frame is reported
as damage to that partition, never served as if its rows had not been written: a lost frame
can hold a tombstone. In a `RECOVERABLE` file the last partition's chain may be unfinished;
its verified frames are kept and the rest comes from commit-log replay, as for a torn record.
The unit of damage becomes the frame; the unit of refusal stays the partition.

Corrections made when the framing was implemented (`ferrosa-sstable/src/fnf/`): the sync word
is in the layout, as the resync rule always required; the footer is 64 bytes, because the
fields listed add up to 60 and not 48; the header's padding became a random file id, since
generation numbers are not unique across nodes; the footer has its own magic so that a header
cannot be read as a footer. After damage the scan trusts only two consecutive verified
frames, so a lone frame after damage, including the last frame of a file, is not recovered.

The record body is unchanged BTI, so the data codec, the bloom filter and the statistics file
are shared. `len` is redundant with the body's internal lengths **on purpose**: it is what lets
a scanner skip a damaged record without trusting anything inside it, and what lets a reader
detect a short tail (`actual < declared`) that BTI currently discovers only via
`validate_data_extent` after the fact.

### Why each property holds

- **Prefix recovery.** Nothing in a record points forward. Scanning stops at the first record
  whose `len` overruns EOF or whose CRC mismatches; everything before it is intact and
  decodable. Spec: `Format.scan_is_a_prefix`, `Format.corruption_stops_the_scan`.
- **Blast radius one partition.** The CRC covers exactly one record, so one damaged byte costs
  the record it is in. Accepted: this is the performance/robustness trade chosen deliberately.
- **The trie can never return a wrong value.** Every lookup re-reads the record at the offset
  the trie proposed, and that record carries its own key. A mis-resolution lands on a record
  whose key differs, and the lookup returns *absent* — fail-closed, not fail-wrong. Spec:
  `Format.trie_cannot_produce_a_wrong_value`. This is what makes it safe to keep the trie on
  the fast path even though its bytes are only block-level checksummed.
- **The trie is only a speed-up.** Every answer the trie gives appears in a linear scan of the
  verified prefix (`Format.trie_answer_agrees_with_the_scan`), so a damaged or missing index is
  rebuildable in O(N) rather than fatal.
- **Three states.** `COMPLETE` (footer + all CRCs), `RECOVERABLE n` (no footer, `n` verified
  records), `TORN` (header bad). `RECOVERABLE` is servable; `TORN` is quarantined, never
  deleted.
- **Flush resumption.** Because nothing is positional, a writer can reopen a partial file,
  truncate to the last verified record, and continue.

### Performance contract

The framing is designed so the fast path pays for bytes it already has:

- CRC32C over one record, computed on the buffer that is already being read into the block
  cache. With compression on, a CRC was already being computed per chunk; the record CRC
  covers the *logical* record and the chunk CRC the compressed bytes. Estimated <1% for
  typical records; **this is a claim to be measured, not asserted.**
- The key comparison needs no extra I/O: the BTI partition body already begins with
  `key_len | key`, so the check is a `memcmp` on a slice already in hand.
- Trie block CRCs are verified once when a block is first touched — the same point a
  decompression CRC is verified — so steady-state lookups pay nothing.
- No alignment padding, no per-record fsync, no change to the compaction write pattern
  (still one sequential pass).

**Gate:** point-read p99 on `fnf` must be within 5% of BTI on the same data, and compaction
throughput within 3%. If the record CRC cannot be made to fit that budget, the fallback is one
CRC per 64-partition block (blast radius 64) rather than dropping integrity.

### Streaming

Partition-based, with explicit stream **boundaries**: a sender emits bounded partition ranges
and the receiver fsyncs and acknowledges per boundary. The on-disk format never crosses the
wire, so `fnf` is free to change between versions without a rolling-upgrade protocol.

### Export to Cassandra

```
ALTER TABLE ks.t WITH sstable_format = 'bti';
nodetool compact ks t;
```

The compaction writer takes the format from table metadata; output is BTI, which Cassandra
reads. This requires `SSTableWriter` to select a format per table rather than being BTI-only —
the only structural change to the existing writer.

## Body: a hand-rolled layout

The body is **hand-rolled, not generated**. A codegen's byte output depends on its version and
on how a Builder happened to set fields; a storage format needs the opposite — the same
partition always producing the same bytes, and the layout owned by this repository. Cap'n
Proto's *layout discipline* is adopted (fixed stride, field ids, dense struct arrays, no
pointers), not its runtime. What that buys, and what is proved in `Format.lean`:

| Property | Theorem |
|---|---|
| The bytes determine the cell; no layout ambiguity | `encode_injective` |
| Metadata scans never decompress a value | `meta_reads_do_not_touch_the_arena` |
| A pruned partition never held a match | `zone_map_prune_is_sound` |
| A row lookup is bounded by its group, not the row count | `row_lookup_is_bounded_by_the_group` |
| Adding a column never renumbers existing cells | `column_ids_survive_a_new_column` |
| Every value reference lies inside the arena | `well_formed_bounds_every_value` |

### Record layout

```text
partition record
  meta block      (uncompressed, self-contained)
    key_len:u16 | key
    deletion: { markedForDeleteAt:i64, localDeletionTime:u64 }
    row_count:u32 | cell_count:u32
    zone: { minClustering:8B, maxClustering:8B, minTs:8B, maxTs:8B, nullCount:u32 }
    row_offsets: u32[]              one per 16 rows, into the cell list
  bitmap          u32 per 32 cells; bit n set iff cell n is an exception
  cells           cell_count × 12 B, fixed stride   (the common cell)
  exceptions      exception_count × 16 B, in cell order
  values          value arena (compressed as one block; LZ4/Zstd)
```

**The common cell, 12 bytes**, in this exact order, no padding:

```text
col:u16 | flags:u8 | reserved:u8 | valOff:u32 | valLen:u32
```

**The exception, 16 bytes**, only for cells that deviate from the row baseline:

```text
ts:i64 | ttl:u32 | ldt:u32
```

`flags` carries tombstone / expiring / empty-value. `valLen == 0xFFFFFFFF` marks a tombstone
with no value. The row's own timestamp and `ldt` live once, in the meta block; a cell that
inherits them (every cell written by the same statement — the overwhelming majority) costs 12
bytes, and a cell's exception slot is `popcountUpTo bitmap n`, one `popcount` per lookup
(`Format.popcountUpTo_monotone` — the slot map is order-preserving, so slots never collide).

A flat fixed-width cell would have to carry `ts:i64` in every cell, paying 8 bytes for a value
that is identical across the row: 28 bytes against 12. `Format.two_tier_never_costs_more` is
the exact comparison — `12c + 16e ≤ 28c` precisely when `e ≤ c`, so two tiers are never worse
and are strictly cheaper as soon as one cell shares its row's timestamp. For a ten-cell row of
64-byte values that is ~120 B of cells against ~100 B delta-encoded, rather than ~280 B.

Fixed stride is still the whole point: cell *n* is at `cells + n * 12`, so a one-column
projection out of a fifty-column row touches one cell instead of decoding fifty
(`projection_beats_sequential_for_wide_rows`). A hand layout is also 12 bytes where a generated
struct rounds up to its word size.

### Meta/values split

The meta block is uncompressed and self-contained: column ids, timestamps, liveness, row
offsets and the zone map. Only the value arena is compressed. So a scan that only needs
timestamps, a liveness check, a tombstone test, or a zone-map prune pays no decompression at
all (`meta_reads_do_not_touch_the_arena`). The record CRC covers the whole logical record,
compressed or not, so the recovery properties in the first half of this ADR are unaffected.

### Row offsets every 16 rows

4 bytes per 16 rows is a quarter-byte per row rather than 4, and a clustering lookup scans at
most 16 cells (`row_lookup_is_bounded_by_the_group`). Above ~16 rows this replaces `Rows.db`;
the row trie is kept only for very wide partitions, where a linear group scan would stop being
a constant.

### Schema component

`Schema.db` holds the table's field ids and types, versioned, and the file header records a
**schema fingerprint** so a file written under a different schema is refused rather than
misread. Cells carry field ids, not positions, so adding a column is additive and never rewrites
an existing SSTable (`column_ids_survive_a_new_column`). This is the biggest structural
improvement over `SerializationHeader`, whose positional column indices force a cluster-wide
schema agreement before a new column can be written.

### Columnar sidecar (`Columns.db`)

Built at compaction for tables that ask for it. Per column chunk: dictionary-encoded values,
min/max, null count, distinct-count-by-dictionary, and per-chunk statistics. It exists to serve
the aggregate surface from metadata instead of by walking rows:

- `COUNT(*)` from row-group counts, not from counting rows.
- `MIN`/`MAX`/`COUNT(col)` from chunk statistics.
- `COUNT(DISTINCT col)` exactly, when the dictionary is not truncated — which turns the
  exact/estimate split from `Storage/Cql/Aggregate.lean` into a *choice* the planner can make
  from the file's own metadata.
- Projection pruning for analytical scans, complementing the row-oriented fast path.

It is a **sidecar, not a second copy of the data**: column chunks reference the same arena, so
the added disk cost is the dictionary encoding plus statistics, not the values. Cost: extra
compaction work and a second write pass for tables that opt in.



## Object-storage reads

S3 is the durable store and local disk is a write-behind cache (ADR-001), so an `fnf` file must
be readable **in place in the object store, by byte range, without downloading it**. This is a
format requirement, not a reader optimisation: the evictor removes uploaded SSTables from local
disk, and a point read of one key must not wait for a whole generation (ST-51: a 479 MB SSTable
fetched to serve one key).

Nothing in this section is implemented or measured. It describes how `fnf` fits the read path
that exists today for BTI (`ferrosa-storage/src/evicted_read.rs`) and what the format must add.

### What already exists and is kept

- One object per component. The upload manager writes each component as its own object, and
  `EvictedReadStore` downloads the small ones whole (`Partitions.db`, `Rows.db`, `Filter.db`,
  `Statistics.db`) and serves `Data.db` by ranged GET through the `ferrosa_sstable::io` range
  and length hooks.
- Pages of `FERROSA_S3_READ_PAGE_BYTES` (default 1 MiB) in a bounded in-memory LRU
  (`FERROSA_S3_PAGE_CACHE_BYTES`, default 256 MiB); up to 8 adjacent missing pages per GET;
  concurrent readers of one page share a fetch.
- A short or failed page is an error, never a short read.
- Full-generation rehydration still owns startup restore and compaction inputs.

`fnf` adds `Schema.db` and, when encryption is on, `Encryption.db` to the set of small components
fetched whole.

Two parts of that mechanism are **not** kept. "Small components are fetched whole" is an
assumption about size, not a guarantee: a large generation has a trie and bloom filter of
megabytes to gigabytes. And full-generation rehydration cannot be a requirement when one object
may be 50 TB. Both are replaced below.

### Read plans

| Operation | Requests against the object store | Notes |
|---|---|---|
| Open an evicted generation | Components at or under 2 MiB whole; for larger ones the trailer and chunk directory only; `Data.db` header and footer by range | Needs the size of each component object. The manifest entry holds one `size` per SSTable today, so it must gain per-component sizes; until then each open costs a `HEAD` per component |
| Point read | One ranged GET in the common case | Bloom and trie are local; the trie yields a byte offset into `Data.db` |
| Clustering slice in a wide partition | Record head, then only the arena chunks the slice touches | Needs the chunked arena below |
| Metadata-only read (liveness, timestamps, zone prune) | Record head only | The meta block is at the front of the record |
| Full scan / compaction input | Sequential ranged GETs with bounded read-ahead; never a full download | Records are self-delimiting and nothing points forward, so a scan needs no index |

A point read fetches the page containing the trie's offset. The frame's `len` is in the first
bytes of that page, so the reader knows at once whether the record ends inside the page or how
many more pages it needs, and fetches the remainder in one further GET.

### What the format must add

1. **Chunked value arena.** "One compressed block per partition" makes a single-row read of a
   wide partition fetch and decompress the whole partition. The arena is therefore split into
   chunks of a bounded uncompressed size (target 64 KiB, to be tuned), each compressed
   independently, and the meta block carries a chunk table: `chunk_off:u32 | chunk_len:u32 |
   crc32c:u32` per chunk. A cell's `valOff` resolves to a chunk and an offset inside it. A
   partition whose arena fits one chunk pays for one table entry. The entry format and the hard
   2 MiB ceiling are defined under "the 2 MiB rule" below, and supersede the 12-byte form here.
2. **Checksums that match the fetch units.** The record CRC covers the whole record, so it can
   only be verified by a reader that has the whole record. A partial read needs its own
   evidence: the meta block gets its own `crc32c`, and each arena chunk has the one in the chunk
   table. The whole-record CRC stays, and is what the recovery scan and `sstable-verify` use.
   Rule: **no bytes fetched by range are decoded before a checksum covering exactly those bytes
   has passed.**
3. **The key check survives partial reads.** The partition key is at the head of the meta block,
   so the "trie cannot return a wrong value" comparison needs only the record head.
4. **Only `COMPLETE` files are uploaded.** An object-store PUT or multipart completion is
   atomic, so a torn object cannot exist there. `RECOVERABLE` and `TORN` are local-only states:
   a `RECOVERABLE` file is finished (index rebuilt, footer written, fsynced) before it is
   handed to the upload manager. A remote `fnf` object without a valid footer is corruption and
   is reported as such, not served as a prefix.
5. **Physical offsets everywhere.** Trie payloads, the chunk table and `row_offsets` hold
   offsets into the bytes as stored. There is no `CompressionInfo.db` chunk map to consult
   before a ranged read, which removes one dependency BTI's ranged read has.

### Very large objects: up to the store's maximum

An `fnf` component may be as large as the object store allows. On AWS S3 that is 48.8 TiB: a
multipart upload of up to 10,000 parts of 5 MiB to 5 GiB each, with no minimum on the last part
([S3 multipart limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html)).
This document writes "50 TB" for that limit. The requirement is the same at
every size: **a read inside a 50 TB object fetches the few units it needs and never the
object.** The cost of a read must not depend on the size of the file it lands in.

What the format guarantees so that this holds:

- **Every offset that addresses a file is 64-bit**: trie payloads, the footer's `index_off`,
  chunk-directory entries, component trailers. Offsets relative to the start of one record may
  stay 32-bit.
- **Opening is a tail read.** The manifest records the object size; the footer or trailer is at
  a fixed distance from the end. No listing, no `HEAD`, no scan.
- **Every index is itself read by range.** At this size the indexes are large objects in their
  own right: a 50 TB `Data.db` has a trie and a bloom filter measured in gigabytes. The trie is
  read block by block with its root end cached; the bloom filter is read one segment per lookup.
  See the 2 MiB rule below, which is the mechanism for all of this.
- **Part boundaries do not affect correctness.** A ranged GET crosses them freely, and records
  and chunks need not align to them. They do matter for throughput on large sequential reads;
  see "Request behaviour on S3" below. The part size used for an upload is recorded in the
  manifest entry so a reader can align to it.
- **Nothing ever requires the whole file locally.** This is a change from the BTI path, where
  full-generation rehydration owns startup restore and compaction inputs. For `fnf`:
  compaction reads its inputs as sequential ranged streams with bounded read-ahead, startup
  opens generations by tail read, and scrub and verify stream. A node's local disk can be far
  smaller than its largest SSTable.

What writing a very large object requires:

- **Parts are uploaded while the file is being written.** `fnf` is append-only and nothing
  points forward, so a part can ship as soon as its bytes are verified and fsynced; the footer
  and index go last. Local disk then holds the in-flight parts, not the file. Without this, a
  50 TB compaction output needs 50 TB of local disk, which contradicts the cache premise.
- **Part size is chosen from the expected size**, not fixed. The upload manager uses a constant
  8 MiB part today (`S3_UPLOAD_PART_BYTES`), which caps an object at about 78 GiB
  (`a_fixed_8MiB_part_caps_an_object_under_79_GiB`). Reaching 50 TB needs 5 GiB parts.
- **The upload is resumable per part.** A multi-day upload that restarts from zero on one
  failed part never finishes. Completed parts are recorded durably and not re-sent.
- **Resume never rewrites uploaded bytes.** A resumed flush truncates to the last verified
  record; that point is always at or after the last uploaded part, because only verified,
  fsynced bytes are uploaded.
- **The object does not exist until the multipart upload completes**, so the "only `COMPLETE`
  files are uploaded" rule is unchanged, and so is the durability window: until completion the
  commit log and the inputs of the compaction are what make the data durable, and they are not
  released before it.

Whether files *should* be this large is a compaction-policy question, not a format one, and
the format does not answer it. The trade, stated so the policy can be set deliberately:

| Larger objects | Smaller objects |
|---|---|
| Fewer objects, manifest entries and opens; less per-object overhead | Each compaction rewrites less; a failed one costs less to retry |
| Fewer requests for range scans that cross file boundaries | Finer-grained deletion, retention and tombstone purge |
| | Damage or a lost object is contained to less data |
| | Server-side copy for fork and PITR is one request up to 5 GiB; above that it is a multipart copy |
| | Read load spreads over more objects and key prefixes. S3 scales request rate per prefix, and a sustained rate above about 5,000 requests per second against a small number of objects can draw `503 Slow Down` |

Object size is therefore a **tunable**, not a constant of the format: the format supports
anything up to the store's maximum, the default target stays with the UCS sharding policy, and
an operator moves it per table on the strength of measurement. See "Tunables" below.

Stores other than AWS S3 have lower limits. The maximum object and part size are configuration,
and a writer that would exceed them rolls to a new generation; it does not fail the write.

### Request behaviour on S3

The format decides what a reader asks for; AWS's published guidance decides how it should ask.
These follow the S3
[performance guidelines](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html)
and
[design patterns](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html).
None of it has been measured against Ferrosa.

| AWS guidance | What it means for `fnf` |
|---|---|
| Use byte-range fetches on concurrent connections; smaller ranges retry faster | Already the read model. Units of at most 2 MiB keep every point-read request small |
| For multipart objects, GET in the original part sizes or aligned to part boundaries; a part is addressable as `?partNumber=N` | Applies to large sequential reads: compaction inputs, scans, scrub. Those read part by part, in parallel, using the recorded part size. Point reads are far smaller than a part and cannot align; whether that costs anything is to be measured |
| No limit on connections per bucket; scale horizontally; reuse pooled connections | Range requests for one read plan are issued concurrently over a shared pool. No connection per request |
| Small requests (under 512 KB): retry after 2 s, then after a further 4 s. Large requests (over 128 MB): track throughput and retry the slowest 5%. Retry on a new connection with a fresh DNS lookup | Point reads use the small-request policy; part-sized sequential reads use the throughput policy. Every retry is logged and counted, retries are capped, and exhaustion is an error returned to the query |
| At least 3,500 PUT/COPY/POST/DELETE or 11,000 GET/HEAD per second per partitioned prefix; add hash entropy to prefixes | Object keys already carry a hash prefix (`hex_prefix_for`). The limit argues against concentrating a table's reads on a few very large objects |
| `503 Slow Down` is a signal to back off; SDKs default to 3 attempts | Backoff is honoured and surfaced in metrics. A read that still fails is an error, never an empty result |
| Consider multipart from about 100 MB | The upload manager already switches to multipart at 8 MiB |
| Access from the same Region | Deployment requirement, unchanged |
| For KMS-encrypted workloads, mind KMS quotas | With the `kms` source the DEK cache bounds `unwrap` calls to one per file opened, not one per read. The `env` source makes no call |

### Tunables

How large the objects are, how large the chunks inside them are, and how a reader asks for
them are settings, because the right values depend on the workload and on what the store
charges for. Three rules make them safe to change:

1. **Every file describes itself.** Any setting that shaped a file is recorded in that file or
   its manifest entry. A reader never needs to know the writer's configuration, so a setting
   can change at any time and old and new files are read side by side.
2. **A change applies to files written afterwards.** Existing files converge by compaction, as
   with `compression`. Read-side settings apply at once.
3. **Out-of-range values are refused when set**, with the bound named. A setting is never
   silently clamped.

Names below are proposals. Defaults marked "to measure" are starting points, not findings.

**Write side: what gets stored**

| Tunable | Scope | Default | Bounds | Larger means |
|---|---|---|---|---|
| Target object size ("S3 file size") | per table | current UCS target | up to the store's max object size | fewer objects, PUTs and opens; costlier compactions; read load concentrated on fewer objects |
| Chunk size ("S3 chunk size"): arena chunk, cell page, column chunk | per table | 64 KiB, to measure | 4 KiB to the unit ceiling | better compression ratio and fewer directory entries; more bytes fetched and decompressed per point read |
| Unit ceiling | per table | 2 MiB | up to 4 GiB (`stored_len:u32`) | the most a single read may have to fetch for one unit |
| Frame ceiling | per table | 2 MiB | 64 KiB to the unit ceiling | writer memory per partition, and how much of a partition one damaged frame costs |
| Index block size (trie, secondary index) | per table | 4 KiB | 4 KiB to the unit ceiling | fewer requests per descent on object storage; more bytes per request |
| Bloom segment size and false-positive rate | per table | 2 MiB; existing rate | — | fewer wasted `Data.db` requests on misses; larger filter to store and fetch |
| Compression class and level | per table | existing | — | fewer stored and transferred bytes; more CPU |
| Upload part size | node, derived per object | from expected size; 8 MiB floor | store's part limits (S3: 5 MiB to 5 GiB) | fewer part requests; more to resend on a failed part; more local disk held in flight |
| Upload part concurrency | node | to measure | — | faster uploads; more memory and bandwidth in use |
| Store limits: max object size, max part size, max parts | node, per store | S3: 48.8 TiB, 5 GiB, 10,000 | — | declares what the store accepts; the writer rolls to a new generation at the limit |

**Read side: how it is fetched**

| Tunable | Scope | Default | Larger means |
|---|---|---|---|
| Read page size (`FERROSA_S3_READ_PAGE_BYTES`, exists) | node | 1 MiB | fewer requests; more bytes fetched that are not used |
| Page cache budget (`FERROSA_S3_PAGE_CACHE_BYTES`, exists) | node | 256 MiB | fewer repeat requests; more memory |
| Adjacent pages per request (constant `MAX_RUN_PAGES` today) | node | 8 | fewer requests on scans; larger individual requests |
| Coalesce gap: largest gap between two wanted ranges that is still fetched as one request | node | to measure | fewer requests; more unused bytes transferred |
| Whole-fetch threshold: components at or under this size are fetched whole | node | 2 MiB | fewer requests at open; more bytes for components only partly used |
| Sequential read-ahead (compaction inputs, scans) | node | one part | higher scan throughput; more memory |
| Request concurrency per read plan | node | to measure | lower latency for multi-range reads; more connections |
| Retry delays and attempt cap | node | 2 s, then 4 s; 3 attempts | fewer failed reads under throttling; longer worst-case latency |
| DEK cache lifetime (`kms` key source only) | node | to measure | fewer key-service calls; slower effect of key revocation |

Not tunable: checksums, the nonce and tag sizes, the 1 GiB subkey span and the rule that a
range is verified before it is decoded. These are correctness and security properties.

**What each setting spends.** An object store bills along separate axes, and the settings
trade one for another:

| Axis | Driven mainly by |
|---|---|
| Write requests | object count (target object size), part count (part size), index and sidecar components per generation |
| Read requests | page size, coalesce gap, chunk size, index block size, bloom false-positive rate, cache budget |
| Bytes transferred | chunk size, page size, coalesce gap, whole-fetch threshold, compression |
| Bytes stored | compression, chunk size, covering postings, columnar sidecar, framing and encryption overhead per unit |
| Compaction rewrite volume | target object size, compaction policy |
| Key-service requests (`kms` key source only) | DEK cache lifetime, files opened |

Storage class and lifecycle policy belong on this list as cost levers, with one constraint:
a class that requires a restore before reading cannot hold a file the read path may touch. No
storage-class setting is designed here.

**Tuning needs evidence.** A setting is only tunable in practice if its effect is visible, so
these are reported per table, alongside the object-store operation counters that already exist
as a virtual table: requests by kind, requests per read, bytes fetched against bytes actually
used, page-cache hit rate, retries, `503` responses, parts uploaded and parts resent. Bytes
fetched against bytes used is the direct measure of whether page size, chunk size and coalesce
gap are set well.

### Units of at most 2 MiB: the chunk directory

**No read fetches a stored unit larger than 2 MiB, and no read fetches a unit it does not need.**
(2 MiB is the default unit ceiling; it is a per-table tunable, recorded in the file header.)
Any object, record or value larger than 2 MiB is stored as a sequence of chunks, each compressed
and then encrypted on its own, and is reached through an index of pointers to those chunks.
Reading 2 MiB out of a 40 GiB object costs the index entries plus the chunks that cover the
requested bytes.

The index is one structure, the **chunk directory**, used everywhere:

```text
chunk directory
  entry* = stored_off:u64 | stored_len:u32 | plain_len:u32 | crc32c:u32     (20 B)
  directory_crc32c:u32
```

- `stored_off` and `stored_len` locate the chunk as stored: after compression, including its
  nonce and tag when encrypted. They are exactly the byte range to request.
- `plain_len` gives the uncompressed size, so the plaintext position of every chunk is a prefix
  sum and a reader can turn "bytes 900 MiB to 902 MiB of this value" into chunk numbers without
  fetching anything else.
- `crc32c` is over the stored bytes, so a fetched chunk is verified before it is decrypted or
  decompressed, and without the key.
- The directory is plaintext. It holds only offsets and sizes, which a reader of the bucket can
  already infer, and keeping it plaintext lets `sstable-verify` walk a file keyless. A tampered
  entry cannot redirect a read, because each chunk is authenticated as a named chunk of a named
  record and the reader states which one it wants (see "Order and units"). Binding a chunk to
  its offset would not be enough: a tampered entry could point at a different genuine chunk,
  which is valid at its own offset.
- 20 bytes per chunk means a 2 MiB directory indexes about 200 GiB at the maximum chunk size.
  A directory that would itself exceed 2 MiB is split the same way, with a one-level root.
  Deeper nesting is not provided for.

Where it applies:

| Stored thing | Chunking | Where the directory lives |
|---|---|---|
| Value arena of a partition | Target 64 KiB, never over 2 MiB | Record head (this is the chunk table from item 1 above, in this entry format) |
| A single value larger than a chunk | Spans consecutive arena chunks; it is never stored as one unit | Same directory; `valOff`/`valLen` select the chunks |
| Cell list and exceptions of a wide partition | Pages of at most 2 MiB | Record head; `row_offsets` resolve to a page |
| Trie index (`Partitions.db`, `Rows.db`) | Already 4 KiB blocks, each checksummed and encrypted alone | None needed: trie pointers are block offsets |
| Bloom filter (`Filter.db`) | Segments of at most 2 MiB; the key's hash selects one segment | Component trailer |
| `Columns.db` | Column chunks of at most 2 MiB | Component trailer |
| `Statistics.db`, `Schema.db`, `Encryption.db` | None; these are small and fetched whole. A writer that would exceed 2 MiB fails loudly | n/a |

A chunked component ends with a fixed trailer, `dir_off:u64 | dir_len:u32 | trailer_crc32c:u32`,
so it opens with one read of the tail. The manifest's object size gives the tail position.

How reads change:

- **Record head.** The fixed-size start of a record is bounded: key, deletion, counts, zone map
  and the directories. Everything unbounded (cells, exceptions, values) is behind a directory.
  A point read into a 10 GiB partition fetches the head, one cell page and one arena chunk.
- **Partial value reads.** A 5 GiB value is readable by byte range. A client that wants a slice
  gets the covering chunks; a client that wants all of it gets a sequential stream of chunks,
  with bounded memory.
- **Trie.** The root end of the trie is fetched once and cached; a lookup that leaves the cached
  region fetches the leaf blocks it lands in, in one coalesced request where they are adjacent.
- **Bloom.** A segmented filter makes a lookup touch one segment. This is a change from the
  Cassandra-compatible filter, whose probes spread across the whole bit array; `fnf` therefore
  shares the bloom *hashing* with BTI but not the file layout once a filter exceeds 2 MiB.
- **Page cache.** Pages follow chunk boundaries from the directory, as the BTI path already
  does with compression chunks, so a cached page is always a whole verifiable unit.

Sizes above 4 GiB: `valOff:u32`, `valLen:u32` and the `u32` row offsets in the record layout cap
a partition's arena and a single value at 4 GiB. Supporting larger ones means widening those
fields or addressing values as chunk number plus offset. Not decided here; until it is, a writer
that would overflow them fails the write.

### Cost model to be measured

The gate for this section, alongside the existing local gates: on an evicted generation, a
cold point read issues **at most two `Data.db` requests** for a partition under one page, and a
single-row read of a wide partition fetches no more than the record head plus one arena chunk.
Request count and bytes fetched per read are the measured quantities; latency follows from the
store. For large objects the bound is on bytes, independent of object size: **no single request
for one unit exceeds 2 MiB, and a read of `n` plaintext bytes fetches at most the chunks
covering them plus the directory entries that locate them.**

### Open points

- **`Columns.db` on object storage.** The sidecar references values in per-partition arenas, so
  an analytical scan of one column turns into one ranged read per partition. That defeats the
  purpose on S3. Either the sidecar holds its own copy of the values for the columns it covers
  (self-contained, sequentially readable, costs disk), or it is restricted to answering from
  statistics and dictionaries alone. Undecided.
- **Header and footer placement.** The footer's `index_off`/`index_len` read as if the trie were
  inside one file, while the rest of the ADR and the upload path use one object per component.
  This section assumes components. If `fnf` becomes a single object, the open plan becomes: one
  tail read of the footer, then one ranged read of the index.

## Secondary indexes and links

The file format should make graph and SQL reads cheaper and simpler, not only CQL key reads.
Those reads have one thing in common: they find a row by something other than its primary key,
then fetch it. Today that is two separate mechanisms sitting beside the SSTable, and the format
knows about neither:

- **Secondary indexes (2i)** are per-SSTable sidecar files (`FXSI` v3,
  `ferrosa-storage/src/index/sidecar.rs`). A posting is `(partition key, clustering)` in typed
  order. The sidecar is read through a memory map, which presumes the file is local.
- **Graph adjacency** is an ordinary table, `system_graph_<ks>.adjacency`, partitioned by
  vertex with clustering `(direction, edge_label, neighbor_id)`. A hop reads the adjacency
  partition, then does one key lookup per neighbor in the vertex table.
- **SQL** resolves a non-key `WHERE` through an index or a filtering scan, and a join through
  one key lookup per outer row.

`fnf` makes scalar secondary indexes part of the format, and defines a **link** as the one
primitive graph edges and SQL foreign keys both reduce to. Nothing here is implemented.

### Index components

A scalar secondary index is a component of the generation, `Index-<index_id>.db`, with the same
rules as every other component: framed and checksummed blocks, the chunk directory above 2 MiB,
encryption per unit, ranged reads on object storage, and no need for the file to be local. It
is listed in the generation's table of contents with the fingerprint of the index definition
it was built for.

**Minimum scope: the scalar family** (B-tree, hash, composite, phonetic, filtered). Full-text,
vector and geo keep their own artifact formats for now; see the open points.

### Postings carry a locator

```text
posting = indexed_value | partition_key | clustering | record_off:u64 | row_ord:u32
```

- The **key** part is what it is today, in the same typed posting order, so merging postings
  across generations and resuming a paged read are unchanged.
- The **locator** is new: the byte offset of the partition record in this generation's
  `Data.db` and the row's ordinal inside it. An index hit becomes one ranged read. Today it is
  a bloom probe, a trie descent and then the read.
- A locator is valid only inside its own generation. Files are immutable, the index is built
  with the file (at flush, at compaction, or by the remote index builder), and compaction
  writes new locators. It never points into another file.

### The index is an accelerator, not an authority

The same principle as the trie, with the same consequence:

- **A posting cannot return a wrong row.** The reader checks the partition key at the record
  head, and the indexed value in the row, against the posting. A locator that lands on the
  wrong record or a stale value yields *absent*, not a wrong answer.
- **A missing or damaged index is rebuildable** by scanning the generation's verified records.
- **Index state is named per generation**: `BUILT`, `BUILDING`, `ABSENT`, `DAMAGED`. A query
  that would use an index on a generation where it is not `BUILT` either scans that generation
  or fails, according to the query's settings. It never returns the indexed generations'
  matches as if they were the whole answer.
- Shadowing is unchanged: a posting in an older generation may be superseded by a newer write
  or tombstone, and the read path reconciles by timestamp as it does now. The locator saves the
  lookup inside one generation; it does not replace the merge across generations.

### Links

A **link** is a cell whose value is a reference to a row: `(table_id, partition_key,
clustering?)`. It is declared in `Schema.db` as a column kind, so the storage layer knows which
cells are references instead of each query layer inferring it.

| Layer | What a link is | Forward traversal | Reverse traversal |
|---|---|---|---|
| Graph | An edge endpoint (`neighbor_id`) | Read the target vertex by key | The secondary index on the link column: "which rows point at this vertex" |
| SQL | A foreign key | Read the referenced row by key (the inner side of a join) | The same index: "which rows reference this key" |

What the format does for links:

- **Stores the target's token with the link.** A traversal does not rehash keys, and a batch
  of links can be sorted by target token before it is resolved.
- **Lets a batch resolve in one pass.** Sorted by token, the lookups for a hop or a join walk
  the trie once and coalesce adjacent ranged reads, instead of issuing one independent lookup
  per neighbor. On object storage this is the difference between requests proportional to the
  number of neighbors and requests proportional to the number of distinct pages touched.
- **Makes the reverse direction an index, not a second table.** A link column with a
  secondary index answers the reverse traversal. The graph layer today maintains two adjacency
  rows per edge, OUT and IN, synchronously; with an indexed link the IN direction can be
  derived from the OUT row. Whether the graph layer moves to that is its own decision.

What the format does **not** do: store a physical pointer from one file into another.
Compaction rewrites the target and the pointer is stale at once; keeping such pointers correct
would mean rewriting every referring file when a target moves. A cross-file link is always the
logical key, resolved through the target's trie. Physical locators exist only within one
generation, where immutability makes them permanently valid.

### Covering postings

An index definition may name columns to carry in the posting. A query that needs only the
indexed value and the covered columns is answered from the index component and never touches
`Data.db`. This is the main lever for SQL: a selective `WHERE` with a narrow projection
becomes a ranged read of index blocks. The covered values are still subject to shadowing, so a
covering read consults newer generations the way any index read does.

### Open points

- **Full-text, vector and geo.** They have their own artifact formats, some memory-mapped,
  some JSON. Bringing them under the same component rules (framing, chunk directory,
  encryption, ranged reads) is desirable and is not designed here.
- **Row ordinals in very wide partitions.** `row_ord:u32` and the 16-row offset groups locate a
  row cheaply; for partitions that keep a row trie the locator may need to be a row-trie
  position instead.
- **Link kinds.** One-to-one and many-to-one links fit a cell. A many-valued link (a set of
  references in one row) needs the collection encoding to be link-aware.

## Encryption at rest with a customer-held key

**Encryption is opt-in.** It is off by default, no table requires it, and an `fnf` table
without it is a fully supported configuration: framing, checksums, ranged reads, indexes and
integrity evidence all work without a key. Nothing in this section applies to a table that
has not set the option, and a cluster with no encrypted table needs no key source at all.

A table can be encrypted with a key the customer controls. It is configured the way
compression is, per table, and applied at the same point in the writer:

```
ALTER TABLE ks.t WITH encryption = {
  'class': 'AES256GCM',
  'key_source': 'kms',          -- or 'env'
  'key_id': 'arn:aws:kms:...'   -- or the id of a supplied key
};
```

Like `compression`, the option affects SSTables written after the change; existing ones are
converted by compaction. This closes threat T19 (`specs/security/threat-model.md`): today the
only protection for SSTables in S3 is bucket-side SSE, which does nothing against a principal
that can read the bucket.

Nothing in this section is implemented.

### Algorithm policy: post-quantum only

Only algorithms that hold against an attacker with a large quantum computer are supported.
There is no classical option to select, and none to fall back to.

"Post-quantum" means different things for the two kinds of cryptography involved:

- **Symmetric ciphers and hashes** are weakened by a quantum computer, not broken: the best
  known attack (Grover) halves the effective key length. A 256-bit key keeps 128-bit security.
  AES-256 is therefore the post-quantum choice for bulk encryption, and is what CNSA 2.0
  requires. AES-128 drops to 64 bits and is excluded.
- **Public-key cryptography** based on factoring or elliptic curves (RSA, ECDH, ECDSA) is
  broken outright (Shor). The replacements are the NIST lattice standards: ML-KEM (FIPS 203)
  for key establishment and ML-DSA (FIPS 204) for signatures.

| Use | Allowed | Refused |
|---|---|---|
| Unit encryption | AES-256-GCM | AES-128, AES-192, anything with a key under 256 bits |
| Key derivation, fingerprints | HKDF-SHA-384, SHA-384 | SHA-1, MD5, SHA-256 for key derivation |
| Wrapping the DEK | A 256-bit symmetric key in the customer's key-management service, or AES-256-GCM in process under a 256-bit key supplied to the node | Any public-key wrap (RSA, ECDH, ECIES); any key under 256 bits |
| Signatures, if any are added | ML-DSA-87 | RSA, ECDSA, Ed25519 |
| Key exchange on every connection that carries a key or plaintext | TLS 1.3 with ML-KEM in the key exchange | Classical-only key exchange |

How the policy is enforced:

- **The allow-list is compiled in, not configured.** It is not a tunable. A setting that names a
  refused algorithm is rejected when it is set.
- **A file names its algorithms, and the reader checks them against the same list.** A file or
  `Encryption.db` that declares a refused algorithm is not opened. There is no "read old
  ciphers" mode, so a downgrade cannot be induced by tampering with the declared algorithm
  (`a_file_declaring_a_refused_algorithm_is_not_opened`).
- **A key is checked before it is used.** A supplied key that is not exactly 256 bits is
  refused at start by name; a service-held key of a refused kind is rejected when the table
  option is set.

The transport matters as much as the storage. With the `kms` source the unwrapped DEK returns
from the service over TLS, and in every case partitions cross between nodes in plaintext
inside TLS. An attacker who records that traffic today and has a quantum computer later
recovers the DEK or the data if the key exchange was classical, whatever cipher protects the
file. So the requirement covers the key-service connection, internode connections and the
object-store connection. How a supplied secret reaches the node is the secrets manager's
transport, outside this format. For a connection that carries an encrypted table's keys or
data, one that cannot negotiate ML-KEM fails; it does not continue with a classical
exchange. A cluster with no encrypted table is not held to this requirement.

One decision is open here: whether a **hybrid** exchange (ML-KEM combined with X25519, the form
most services deploy) is acceptable, or only pure ML-KEM. Hybrid is no weaker than ML-KEM
alone, since breaking it requires breaking both parts; it does contain a classical algorithm.
This document assumes hybrid is acceptable.

Limits, stated plainly:

- **TLS certificates** are still signed with classical algorithms almost everywhere, because
  public certificate authorities do not yet issue ML-DSA certificates. That affects
  authentication of a live connection, not the confidentiality of recorded traffic, so it is
  not a store-now-decrypt-later risk. It is not post-quantum.
- **Whether a given endpoint offers ML-KEM** has to be established per provider and Region. Where
  it does not, production mode refuses to serve an encrypted table against it.
- **On reports that language models have broken particular ciphers:** no such break is known to
  this document, and the design does not depend on the question. The defence against any
  future break, by any means, is the same: every file names its algorithms, the allow-list is
  one place in the code, and removing an algorithm from it makes the affected files
  unreadable by name until they are re-encrypted by compaction.

### Key hierarchy

Decided 2026-12-12: the master key comes from one of two sources, chosen per table. Both end
in the same wrap record and the same per-file keys.

| Source | Where the key is | How a file key is wrapped | Use |
|---|---|---|---|
| `kms` | In the customer's key-management service. The node never holds it. | A `wrap` or `unwrap` call to the service | When the key must not leave the service, or each use must be audited there |
| `env` | Supplied to the node at start, through `SecretsProvider` (ADR-009): `FERROSA_ENCRYPTION_KEY_<ID>` (base64 of 32 bytes), or `FERROSA_ENCRYPTION_KEY_<ID>_FILE` naming a file with the same value for a secrets manager that mounts files | AES-256-GCM in process; no network call | When no key service is available or wanted, and in development |

```
ALTER TABLE ks.t WITH encryption = {'class': 'AES256GCM', 'key_source': 'kms', 'key_id': 'arn:aws:kms:...'};
ALTER TABLE ks.t WITH encryption = {'class': 'AES256GCM', 'key_source': 'env', 'key_id': 'orders-2026'};
```

- **Master key**: the customer's key, 256 bits, symmetric. The table option names it by source
  and id, never by value.
- **DEK** (data-encryption key): a random 256-bit key generated per SSTable file. All
  components of that file use it. It is wrapped under the master key.
- **Wrap record** (`Encryption.db`): a small plaintext component holding the key source, the
  key id, the key version or a key check value, the wrapped DEK and the cipher id. Wrap
  records are immutable and versioned: a re-wrap adds a record and never overwrites one.

A `KeyProvider` trait carries `wrap(key_id, dek)` and `unwrap(key_id, wrapped)`, with two
kinds of implementation: service-backed (AWS KMS first) and the in-process one backed by
`SecretsProvider`. The rest of the engine does not know which is in use.

Rules for a key supplied by `env`:

- It must decode to exactly 32 bytes. Anything else is refused at start, by name.
- It is read once, held in memory that is zeroed on drop and excluded from core dumps, and
  never logged. An environment variable is removed from the process environment after it is
  read, before any thread or child process starts.
- The wrap record holds a key check value, derived from the master key with HKDF-SHA-384. It
  reveals nothing about the key and lets a node say "the key supplied for `orders-2026` is
  not the key this file was written under" instead of failing every authentication tag.
- Several key ids can be supplied at once, which is how rotation works: files written under
  the old id stay readable for as long as its secret is still supplied.

Rules for a key held by `kms`:

- The key must be a 256-bit symmetric key. A key of a refused kind (for example RSA) is
  rejected when the table option is set.
- Unwrapped DEKs are cached in memory with a bounded lifetime, so revocation in the service
  takes effect within that lifetime.
- The connection to the service must use a post-quantum key exchange, since the unwrapped
  DEK returns over it; see the algorithm policy.

For either source: a table whose key cannot be obtained is reported unavailable by name. It
is never treated as empty, and the node never falls back to another key or another source.

The DEK is not used directly. Each fixed span of a component's stored bytes (1 GiB) is
encrypted under a subkey derived from the DEK, the component id and the span number
(HKDF-SHA-384).
AES-GCM with random nonces is safe for a bounded number of encryptions under one key (2^32),
and a 50 TB file of small records has far more units than that. Deriving per span keeps every
key orders of magnitude under the bound at any file size, and costs no stored bytes: the span
number follows from the unit's offset.

Consequences of the hierarchy:

- **Rotating the master key rewrites no data.** Each file gets a new wrap record under the new
  key or key version; `Data.db` is untouched.
- **DEK rotation is compaction.** Outputs always get a fresh DEK.
- **Revoking the key makes the data unreadable**, including every copy in S3 and on local
  disk. With `kms` this takes effect when the DEK cache expires; with `env`, when the node
  restarts without the secret.
- **Changing a table's source** is a re-wrap of each file's DEK, with both keys available.

How the two sources differ in what they protect:

| | `kms` | `env` |
|---|---|---|
| Master key in node memory | No | Yes |
| Exposure through the process environment, child processes, crash reports | No | Yes for the variable form; largely avoided by the file form |
| Audit record per key use | In the service | None |
| Needed at start and on opening a file | The service, reachable | Nothing beyond the secret |
| Cost | One call per file opened, amortised by the DEK cache; subject to the service's quotas | None |
| Recovery if the key is deleted | The service's deletion waiting period | Only the secrets manager's own versioning |

### Order and units

Compress, then encrypt. Encryption is applied to the same units that carry checksums, so every
unit that can be fetched by range can also be decrypted alone:

| Unit | Encrypted | Notes |
|---|---|---|
| `fnf` header, footer | no | magic, version, flags, counts, token range, offsets |
| Frame `len`, `crc32c` | no | the CRC is over the **ciphertext** |
| Record meta block | yes | contains the partition key and clustering bounds |
| Arena chunk, cell page, bloom segment, column chunk, index block | yes | after compression; each is its own unit |
| Chunk directory, component trailer | no | offsets and sizes only; CRC-protected |
| Trie block | yes | contains key prefixes |
| `Filter.db`, `Statistics.db`, `Schema.db`, `Columns.db` | yes | whole-component for those fetched whole |
| `Encryption.db` | no | holds only the wrapped DEK |

Each unit is AES-256-GCM with a 96-bit random nonce stored beside it and a 128-bit tag: 28 bytes
per unit. The associated data binds the unit to **what it is a part of**: generation, component
id, schema fingerprint, the offset of the record that owns it, the kind of unit (meta block,
cell page, arena chunk, index block) and its ordinal within that owner. The reader supplies
these from the question it is asking, not from the directory.

An earlier draft bound a unit to its own byte offset. The formal model showed that is not
enough (`binding_to_the_offset_alone_admits_a_redirect`): the directory is plaintext, so someone
with write access to the bucket can repoint an entry at a different genuine unit, which
authenticates at its own offset and is returned as the value. Bound to its owner and ordinal, a
unit opens only as the chunk it was written as
(`binding_to_the_identity_refuses_a_redirect`). This extends "the trie cannot return a wrong
value" from accidental damage to deliberate substitution.

The nonce is random and stored, not derived from the offset, because of flush resumption: a
resumed writer truncates and rewrites offsets under the same DEK, and a derived nonce would then
be used twice.

### What stays true

- **Recovery works without the key.** Framing and CRCs are over ciphertext, so the prefix scan,
  resync, the three-state decision, `sstable-verify` and index rebuild-by-scan of frame
  boundaries all run keyless. Rebuilding the *trie* needs partition keys and therefore the DEK.
- **Ranged reads are unchanged.** Ciphertext length is plaintext length plus a fixed 28 bytes,
  and all stored offsets are offsets into the stored bytes.
- **Metadata reads still skip the arena.** The meta block and the arena chunks are separate
  units; a liveness check decrypts the meta block and nothing else.
- **Local disk holds ciphertext too**, since encryption happens in the writer, before the bytes
  reach the cache or the upload manager.

### Failure behaviour

- The key cannot be obtained (service unreachable and the DEK not cached, no secret supplied
  for the key id, or the supplied key fails the key check value): the read **fails with a
  named error**. It never returns empty and never falls back to another key.
- A tag failure is corruption of that unit, reported with generation, component and offset, and
  handled like a CRC failure (blast radius one unit).
- A table with `encryption` set never writes a plaintext SSTable. If a DEK cannot be wrapped at
  flush, the flush fails and the commit log retains the data.
- Startup without a table's key, or with the key service unreachable: the table is reported
  unavailable by name; the node does not treat it as empty. A malformed supplied key refuses
  the start.

### Interactions

- **Compaction** decrypts inputs and encrypts outputs under a new DEK.
- **Streaming** is partition-based, so partitions cross the wire decrypted inside internode TLS
  and the receiver encrypts under its own DEK. No DEK is ever sent between nodes.
- **BTI export** produces plaintext, because Cassandra cannot read this encryption. Switching an
  encrypted table to `sstable_format = 'bti'` is refused unless `encryption` is removed in the
  same statement, so the downgrade is explicit and auditable.
- **Fork and PITR** copy objects server-side, so `Encryption.db` travels with the data and a
  fork is readable by exactly the nodes that can use or are supplied the source's key.

### What a reader of the bucket still learns

Object sizes and counts, partition counts, the token range of each generation, the size of every
record and arena chunk, and write and compaction timing. Keys, values, clustering bounds, column
ids, timestamps and statistics are not visible.

### Scope limit

This section covers SSTable components only. Plaintext still exists at rest in the commit log
(its descriptor reserves `config_flags` for this), hints, spill files, index artifacts such as
`.qvec` and full-text segments, and PITR commit-log archives. A table is not encrypted at rest
in the full sense until those follow; until then ADR-010's encrypted-filesystem requirement
remains the control for local disk.

### Cost

- 28 bytes per encrypted unit, on top of the framing overhead. For small records this is
  larger than the framing itself and is the main cost of the feature.
- One unwrap per file opened: a call to the service with the `kms` source, amortised by the
  DEK cache, or an in-process AES-256-GCM operation with the `env` source.
- AES-GCM on every unit read, including meta-only reads that today pay no transform at all.
- **Gate:** with encryption on, point-read p99 within 10% and compaction throughput within 10%
  of unencrypted `fnf`. Unmeasured. If per-record units miss the gate, the fallback matches the
  CRC fallback above: one encrypted unit per 64-partition block.

## Integrity evidence

Decided 2026-12-11: the manifest, and each file's header and footer, are authenticated, and
the format must let an operator or an auditor *show* that stored data has not been altered.
Checksums cannot do that: a CRC is recomputed by whoever alters the bytes. This section is
independent of encryption and applies to an unencrypted `fnf` table as well.

### What is recorded

| Level | Content | Purpose |
|---|---|---|
| Unit | SHA-384 over the stored bytes of each unit (after compression and encryption) and the unit's identity | A leaf. Computed over stored bytes so that checking needs no data key. |
| Component | A Merkle tree over the unit digests in file order; the root and unit count sit in the component trailer | One unit can be checked against the root with a path of about `log2(units)` digests, without reading the component. |
| File | A digest over the header, the footer fields, the file id and every component root | Binds the fields that drive pruning (token range, counts, sizes) to the content. |
| Manifest version | The file digests of every live file, per-component sizes, a version number, and the digest of the previous version | The set of files, and the order in which it changed. |
| Signature | ML-DSA-87 over each manifest version | Shows who published it. |
| Anchor | The latest version number and digest, in Raft-replicated metadata | Lets the cluster refuse an older manifest that is otherwise valid. |

A manifest change (flush, compaction, deletion of a retired file) is a new signed version that
names its predecessor, so the history of a table's file set is an append-only chain. A
compaction's version records which file ids it consumed and which it produced.

### What a verifier can show

- **A unit is the one that was published**: its digest and Merkle path lead to a root that a
  signed manifest names. This is cheap enough to do on reads; whether it is done on every
  ranged read or by sampling is a tunable and a gate to measure.
- **A file is complete and unmodified**: recompute the component roots. This reads the file,
  and can be done one upload part at a time.
- **The set of files is the current one**: the manifest's version and digest equal the anchor.
  A rolled-back, truncated or edited manifest fails (`a_rolled_back_manifest_is_refused`,
  `an_altered_manifest_is_refused`).
- **History was not rewritten**: each version's signature verifies and names the digest of the
  one before it.
- **To a third party**: a signed manifest version is a checkpoint that can be exported and
  held outside the system. Anyone holding a later checkpoint can detect that the cluster and
  the bucket were both restored to an earlier state, which the anchor alone cannot.

Verification needs the signing public key and the bucket. It does not need the data key, so
an auditor can be given the ability to check integrity without the ability to read.

`ferrosa-ctl` gains a verify command that walks the chain and the files and reports bytes
verified against bytes stored; scrub uses the same roots, which replaces the whole-file CRC as
the scrub target for large objects.

### What this does not show

- That the engine stored what the client sent. The evidence starts where a file is published;
  a compromised engine holding the signing key can publish false data with a valid signature.
- That a compaction preserved content. The chain records inputs and outputs; checking the
  merge means re-running it against the inputs while they are still retained.
- That a row is absent. A Merkle path proves inclusion of a unit, not the absence of a key.
- Anything about the commit log, hints or spill files, which are outside this format.

### Open

- **Where the signing key lives.** With a customer-held key, the customer's key service signs
  (it never releases the key), which separates "can write to the bucket" from "can publish".
  Without one, a cluster key from the secrets provider (ADR-009) signs, which shows tampering
  by anyone outside the cluster and nothing about the cluster itself. Recommended: the
  customer's key service where one is configured, the cluster key otherwise. One signature per
  manifest version; the request rate against the key service is a cost to measure.
- **Hashing cost.** SHA-384 over every stored byte at write time is slower than CRC32C. It is
  a gate: compaction throughput with integrity on, against `fnf` without it.
- **Retention of the chain.** Old versions can be dropped behind a signed checkpoint; the
  policy is not set.

## Known sharp edges

A design review of this ADR (`specs/proposed/fnf-format/`) found 27 failure modes and 18
threats. Those that contradict or qualify text above:

- **A partition larger than one frame.** *Decided: a chain of bounded frames; see Layout.*
  `len:u32` caps a single frame at 4 GiB, and its length and CRC precede the body.
- **A streamed upload cannot resume as described.** Parts of an incomplete multipart upload
  cannot be read back, so after a crash the trie, bloom filter and statistics under
  construction are lost unless they were checkpointed durably before each part shipped.
- **The file key must be durable before the data.** Otherwise a crash leaves a verified prefix
  that nobody can decrypt.
- **Indexes can no longer be memory-mapped** once they are encrypted or chunked. The index
  memory model and the point-read gate both depend on this.
- **Per-file encryption does not protect the set of files.** Someone with write access to the
  bucket can roll a table back, or narrow a footer's token range so reads skip a file.
  *Decided: signed, chained, anchored manifest and per-file Merkle roots; see Integrity
  evidence.*
- **A covering index read must respect shadowing**, or it returns deleted and overwritten data.
- **Re-wrapping must not overwrite `Encryption.db`**, or a restore to an earlier point fails
  after the old key is withdrawn. *Decided: wrap records are immutable and versioned.*
- **Default-on removes the rollback path**, since an older binary cannot read `fnf`.
  *Decided: `fnf` is opt-in per table and the default is `bti`.*
- **Small partitions pay about 102 bytes** of framing, directory and encryption overhead each.
- **Generation numbers are not unique across nodes**, so key binding, cache keys and index
  binding need a random file id.

## Formal model

`specs/lean4/Ferrosa/Storage/ObjectFormat.lean` models the object-storage, index, encryption and
tunable sections above. It is checked by `lake build`, uses Lean core only, and has no `sorry`
or `axiom`. Every theorem is about the model; none is a claim about shipping code, because none
of this is built. The module's ledger lists 28 proved design rows and 11 red rows.

| Property in this ADR | Theorem |
|---|---|
| A chunk directory locates every byte, correctly | `every_byte_is_located`, `locate_is_correct` |
| A ranged read fetches at most the bytes asked for plus two chunks, whatever the file size | `ranged_read_cost_is_independent_of_file_size` |
| A ranged read fetches every chunk it needs | `every_needed_chunk_is_fetched` |
| No range-fetched bytes are decoded before their checksum passes | `only_verified_units_are_decoded`, `a_short_response_is_refused` |
| Damage to one chunk costs only reads of that chunk | `damage_elsewhere_does_not_change_a_read` |
| The key check needs only the record head | `a_wrong_record_is_refused_at_the_head` |
| File offsets must be 64-bit; the largest object is just under 49 TiB | `a_file_offset_needs_64_bits`, `the_largest_object_is_just_under_49_TiB` |
| A part size chosen from the object size always fits the store's limits | `the_chosen_part_size_always_fits` |
| One directory root level covers the largest object | `one_root_level_covers_the_largest_object` |
| A chain of frames reads back as the partition; a gap or a missing last frame is refused | `a_chain_reads_back_as_the_partition`, `a_gap_in_a_chain_is_refused`, `a_chain_with_no_last_frame_is_refused`, `a_chain_missing_its_first_frame_is_refused` |
| A rolled-back or altered manifest is refused | `a_rolled_back_manifest_is_refused`, `an_altered_manifest_is_refused` |
| 32-bit value fields cap a value at 4 GiB | `u32_value_fields_cannot_describe_a_5_GiB_value` |
| A resumed writer never rewrites an uploaded byte, provided only synced bytes are shipped | `resume_never_rewrites_shipped_bytes`, `shipping_unsynced_bytes_breaks_resume` |
| A remote object is never a servable prefix | `a_remote_object_is_never_a_prefix` |
| A posting cannot return a wrong row; a built index returns what a scan returns | `a_posting_cannot_return_a_wrong_row`, `index_answer_agrees_with_the_scan`, `a_built_index_finds_every_matching_row` |
| A locator is valid only in its own file | `a_locator_from_another_file_misses` |
| Partial index coverage is never presented as the whole answer | `an_answer_is_the_whole_answer`, `skipping_unbuilt_files_loses_rows` |
| A sorted batch of links coalesces its requests | `coalesced_requests_never_exceed_links`, `sorting_a_batch_coalesces_it` |
| An encrypted unit must be bound to its owner and ordinal | `binding_to_the_offset_alone_admits_a_redirect`, `binding_to_the_identity_refuses_a_redirect` |
| An offset-derived nonce repeats on resume; a fresh one does not | `an_offset_derived_nonce_repeats_on_resume`, `fresh_nonces_never_repeat` |
| A key per 1 GiB span stays under the nonce bound; one key per file does not | `a_key_per_span_stays_under_the_bound`, `one_key_over_the_largest_file_exceeds_the_bound` |
| An unavailable key is an error, never an empty result | `an_unavailable_key_is_never_an_empty_result` |
| Only post-quantum algorithms are accepted, at configuration and at open | `an_accepted_algorithm_is_post_quantum`, `a_file_declaring_a_refused_algorithm_is_not_opened`, `every_classical_public_key_algorithm_is_refused` |
| Recovery runs without the key | `recovery_needs_no_key` |
| A reader never needs the writer's settings; a bad setting is refused, not clamped | `a_reader_never_needs_the_writers_setting`, `an_accepted_setting_is_what_was_asked`, `clamping_runs_with_a_value_nobody_set` |

What the model changed in this ADR: the encryption binding (above), and the object-size cap of
the current upload path, which is about 78 GiB and not 80.

What the model does not cover: the cryptography itself (a unit either opens or does not), the
probability that random nonces collide (freshness is assumed, which is why the per-key bound is
stated), compression, the trie's internal structure, and every performance gate. The gates are
measurements.

## Consequences

- `ferrosa-sstable` gains a format dimension: `Format::{Bti, Fnf}` on read (sniffed) and on
  write (per table). `SSTableWriter` and `SSTableReader` become format-generic behind the
  existing traits; the data codec, bloom filter and statistics stay shared.
- ~8 bytes, 4–6% per record, plus 4 bytes per 4 KiB of trie. Accepted: the space is cheaper
  than the recovery.
- `salvage` stops being a special case — it becomes the normal scan path, since it is already
  index-independent.
- Startup gains a three-state decision instead of open/fail.
- `sstable_format` is per table and recorded in schema; changing it affects new SSTables only,
  so the transition is per table plus a compaction. Default is `bti`; `fnf` is opt-in.
- Because a table on `fnf` has no other way out, the BTI **export** path (compaction writes BTI) and the
  BTI **ingest** path are load-bearing from the start rather than nice-to-have: without export
  there is no escape hatch to Cassandra, and without ingest there is no way to adopt an
  existing dataset. Both are red items in `Format.lean`.

## Alternatives rejected

- **Fix BTI in place.** Would require the bytes to change; the whole point of keeping BTI is
  that Cassandra reads it. And the fixes are format-level (framing, footer), not reader-level.
- **One file per format, no trie (sparse index only).** Rejected: the trie is the fast path, and
  the record-key comparison already makes a corrupt trie fail closed, so the trie's risk is
  bounded without giving up its speed.
- **Checksum only the data extent (`CRC.db`-style).** Detects corruption but names no record,
  so the blast radius is the whole file and the prefix is unservable. Worse than nothing for
  the recovery case.
- **Full per-leaf trie verification on the read path.** O(depth) extra reads per lookup to
  re-derive keys; the record-key comparison achieves the same guarantee for free.
- **One key source only.** A key-management service alone excludes deployments without one;
  a supplied key alone puts the key in node memory for everyone. Both are offered, per table,
  behind one `KeyProvider` interface.
- **Bucket-side encryption only (SSE-S3, SSE-KMS, SSE-C).** Protects the provider's disks, not
  the bucket: anyone who can `GetObject` reads plaintext. SSE-C also leaves the local cache in
  plaintext and is not offered by every S3-compatible store.
- **Encrypt each component as one stream.** A ranged read would need the whole object, and a
  torn local file would have no servable prefix. Both properties this ADR exists for are lost.
- **Encrypt before compressing.** Ciphertext does not compress.
- **Offer classical algorithms alongside post-quantum ones.** Every optional weaker algorithm
  is a downgrade path and a second thing to audit. RSA or elliptic-curve wrapping of the DEK
  in particular would expose every file to an attacker who keeps a copy of `Encryption.db`.
- **A newer or non-standard symmetric cipher in place of AES-256.** No standardised
  "post-quantum symmetric cipher" exists because none is needed: 256-bit AES already meets
  the bar. A less-studied cipher would be a larger risk, not a smaller one.
- **Nonce derived from the unit's offset.** Saves 12 bytes per unit, but flush resumption
  rewrites offsets under the same key, and a repeated GCM nonce is a key-recovery break.
- **Physical pointers between files** (a link stored as generation plus offset). Stale after
  the first compaction of the target, and keeping them fresh couples every compaction to every
  referring file. Within one generation the same pointer is safe, and is used.
- **Leave secondary indexes outside the format.** Then they inherit none of the framing,
  ranged-read, encryption or recovery properties, and each has to be solved again per index
  kind.
- **One compressed arena per partition.** Simplest layout, but a single-row read of a wide
  partition on object storage fetches the whole partition.

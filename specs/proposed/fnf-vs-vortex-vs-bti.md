# `fnf` vs Vortex vs BTI SSTables — format comparison

- Status: analysis, not a decision
- Date: 2026-12-11
- Related: [ADR-022](../decisions/022-ferrosa-native-sstable-format.md) (the `fnf` proposal, read at
  commit `2957e85`), forge task `t_baa8ecf3` (ADR-022 inconsistencies)

## Summary

`fnf` and Vortex solve different problems. `fnf` is a crash-recoverable, keyed row store with
write-time semantics (timestamps, TTL, tombstones) and an optional columnar sidecar. Vortex is an
immutable analytical columnar format with no notion of keys, tombstones or timestamps. Vortex is a
candidate for the `Columns.db` sidecar, not for the primary format.

## Sources and limits

- **`fnf`**: ADR-022 as proposed, including its object-storage and encryption sections added
  2026-12-11. Nothing is implemented or measured.
- **SSTable**: Cassandra 5.x BTI, which is what `ferrosa-sstable` writes today.
- **Vortex**: the [repository README](https://github.com/vortex-data/vortex) and these pages on
  docs.vortex.dev: `concepts/file-format`, `specs/file-format`, `concepts/layouts`,
  `specs/versioning`, `concepts/scanning`, `concepts/dtypes`. The encodings, stats-pruning and I/O
  pages were not read.
- A Vortex cell marked "not documented" means those pages do not state it. It does not mean the
  feature is absent. This applies to checksums, bloom filters, memory mapping, damage blast radius
  and partial-write resumption.
- Vortex's performance figures are README claims with no benchmark setup given.

## Matrix

| Dimension | `fnf` (ADR-022, proposed) | Vortex | SSTable (BTI) |
|---|---|---|---|
| **Primary purpose** | OLTP storage for an LSM engine, with recovery as the design driver | Analytical scans and random access over columnar data | OLTP storage for an LSM engine, Cassandra-compatible |
| **Orientation** | Row-oriented partition records; optional columnar sidecar (`Columns.db`) | Columnar throughout | Row-oriented |
| **Unit of storage** | Partition as a chain of bounded frames (default 2 MiB each): uncompressed meta block, fixed 12 B cells, 16 B exceptions, value arena | Layout tree over segments (Struct, Chunked, Zoned, Dictionary, Flat) | Unframed partitions, back to back, in compressed chunks |
| **Key lookup** | Trie index (`Partitions.db`), bloom filter, row offsets every 16 rows | None; access is by row position and zone-map pruning | Trie index (`Partitions.db`, `Rows.db`), bloom filter |
| **Secondary indexes / links** | Scalar 2i as a format component; postings carry an in-file locator; typed link cells for graph edges and SQL foreign keys | None; no keys to index | Not in BTI itself; Ferrosa keeps per-SSTable sidecar files beside it |
| **Sort order** | Token, then clustering | None required by the format | Token, then clustering |
| **Write-time semantics** | Per-cell timestamp, TTL, tombstones, partition deletion | None documented; files are immutable snapshots | Per-cell timestamp, TTL, tombstones, range tombstones |
| **Merge / compaction** | One sequential pass, same as BTI | Not a format concept | One sequential pass |
| **Data checksums** | CRC32C per record | Not documented | CRC per compressed chunk, plus `CRC.db` over the data extent |
| **Index / metadata checksums** | CRC32C per 4 KiB trie block; header and footer CRCs | Not documented | None |
| **Torn file** | Prefix is servable; states are `COMPLETE`, `RECOVERABLE(n)`, `TORN` | Postscript is at the end of the file, so a torn file has no entry point | Does not open; data is salvageable only by walking `Data.db` |
| **Damage blast radius** | One frame of a partition (the partition is reported damaged, not silently served short) | Not documented | Every partition after the damage |
| **Index authority** | Accelerator; a lookup re-checks the record's own key, so a bad trie returns absent, not wrong | Layout tree is required to read | Required to open; a corrupt trie can silently misdirect |
| **Resume a partial write** | Truncate at last verified record and continue | Not documented | Impossible |
| **Compression** | LZ4/Zstd over the value arena only; meta stays uncompressed | Cascading lightweight encodings (FastLanes, FSST, ALP, dictionary, RLE); optional Zstd/PCodec "Compact" strategy | LZ4/Zstd/Snappy per chunk over everything |
| **Compute on compressed data** | Metadata-only reads skip decompression; values do not | Yes, for many operations | No |
| **Statistics / pruning** | Per-partition zone map (clustering, timestamp, null count); per-chunk stats in the sidecar | Zone maps every 8k rows by default; file-level stats; filter and projection pushdown | `Statistics.db` per file; bloom filter; no zone maps |
| **Projection** | Fixed-stride cells: one column from a 50-column row touches one cell | Reads only the requested columns | Decodes the row sequentially |
| **Aggregates from metadata** | `COUNT`, `MIN`/`MAX`, exact `COUNT(DISTINCT)` from the sidecar | Supported by stats and encodings | No |
| **Schema evolution** | Field ids in cells, `Schema.db` plus a fingerprint in the header; adding a column is additive | Struct dtype stored in the file; evolution is left to the table format above it | Positional column indices in `SerializationHeader` |
| **Type system** | CQL types | Arrow-compatible logical dtypes, including nested, union, variant, extension | CQL types |
| **Object-storage reads** | Ranged reads in place, in objects up to the store's maximum (48.8 TiB on S3), at a cost independent of file size: small components fetched whole, `Data.db` by page; anything over 2 MiB is chunked behind a directory of pointers to compressed, encrypted chunks, so no read fetches a whole large object; per-unit checksums; only `COMPLETE` files are uploaded | Designed for it: footer in two round trips, lazy segment fetch | Not designed for it |
| **Encryption** | Opt-in per table, off by default; customer-held key: per-SSTable data key wrapped under a master key that is either held in a key-management service or supplied as an environment variable or injected secret; post-quantum algorithms only (AES-256-GCM per unit, after compression; no RSA or elliptic-curve key wrapping); recovery scan works without the key | Listed as a goal; the spec's `EncryptionSpec` is empty | Via Cassandra's transparent data encryption, outside the format |
| **Tamper evidence** | SHA-384 Merkle root per component; file digest binds header and footer; every manifest version signed (ML-DSA-87), chained to its predecessor and anchored in Raft metadata; verifiable without the data key | None in the format | None; CRCs and digests detect accidents, not alteration |
| **Format stability** | Free to change; never crosses the wire | Backward-compatible reads since 0.36.0 (edition `core2025.05.0`) | Fixed by Cassandra compatibility |
| **Ecosystem** | Ferrosa only; BTI is the export and ingest path | Arrow, DataFusion, DuckDB, Spark, Polars, others; LF AI & Data incubation, Apache-2.0 | Cassandra tooling |
| **Formal backing** | Lean theorems named for each property | None documented | None |
| **Stated performance** | Gates: point-read p99 within 5% of BTI, compaction within 3%; unmeasured | README claims vs Parquet: 100x random access, 10–20x scans, 5x writes | Baseline |

## Compare and contrast

- **`fnf` vs SSTable.** `fnf` keeps the trie, the sort order and the write-time semantics, and
  changes framing and body layout. The gains are integrity and recovery. The cost is 26 B per
  frame (one frame for a small partition) plus 4 B per trie block, and losing direct Cassandra readability (BTI stays as the export
  and ingest path).
- **`fnf` vs Vortex.** They overlap only in the sidecar. Vortex has far richer encodings and
  pushdown, but nothing for keys, tombstones, timestamps or torn writes. Using it as the primary
  LSM file would need an extra layer carrying all of that.
- **Vortex vs SSTable.** Nearly disjoint. One is built for scans over immutable columns, the other
  for keyed reads and merges over rows with write-time semantics.

## Where Vortex could fit

`Columns.db` reimplements a small part of Vortex: dictionary encoding, chunk statistics, min/max.
Writing the sidecar as a Vortex file would bring the encodings and existing DataFusion/DuckDB
readers. The price is a second copy of the values, which the ADR's sidecar avoids by pointing into
the record's value arena. This is an option to evaluate, not a recommendation; no measurement backs
either choice.

## ADR-022 inconsistencies that affect this comparison

Tracked in forge task `t_baa8ecf3`. They change how the `fnf` column should be read:

- **Sync word.** The decision table frames records with a `sync:u32`; the layout section omits it,
  and the resync rule depends on it.
- **Body.** The first half says the record body is unchanged BTI; the second half defines a new
  hand-rolled body.
- **2038.** The cell exception keeps `ldt:u32`, which moves the wrap to 2106 instead of removing it.
- **Zone map.** Clustering min/max are a fixed 8 B each, undefined for composite or variable-length
  clustering keys.
- **Sidecar addressing.** Column chunks "reference the same arena", but arenas are per-partition
  compressed blocks.
- **Row timestamp.** It is said to live once in the meta block, but the meta block shows only
  partition-level fields.

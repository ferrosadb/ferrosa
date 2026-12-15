# Cassandra compressed-SSTable fixtures

`cassandra_snappy/`, `cassandra_deflate/` and `cassandra_lz4_compacted/` are
real Cassandra 5.0 BTI SSTables (`da` format), written on 2026-12-15 by the
`cassandra:5.0` image with two settings changed in `cassandra.yaml`:

```yaml
storage_compatibility_mode: NONE   # BTI is refused in CASSANDRA_4 mode
sstable:
  selected_format: bti
```

Each directory holds one table with the same rows:

```sql
CREATE KEYSPACE test WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE test.<t> (pk text, ck int, val text, PRIMARY KEY (pk, ck))
  WITH compression = {'class': '<Compressor>', 'chunk_length_in_kb': 4};
-- for pk in alpha, bravo, charlie, delta, echo; ck in 0..199:
INSERT INTO test.<t> (pk, ck, val)
  VALUES ('<pk>', <ck>, '<pk>:<ck>:' || 'lorem ipsum dolor sit amet ' x (ck % 5 + 1));
```

`compressed_fixture_value` in `tests/cassandra_compat.rs` rebuilds each value.

| Directory | Compressor | How it was written | Chunk offsets |
|---|---|---|---|
| `cassandra_snappy` | `SnappyCompressor` | `nodetool flush` | 26 for 26 data chunks |
| `cassandra_deflate` | `DeflateCompressor` | `nodetool flush`, then `nodetool compact` | 27 for 26 data chunks |
| `cassandra_lz4_compacted` | `LZ4Compressor` | `nodetool flush`, then `nodetool compact` | 27 for 26 data chunks |

Two Cassandra behaviours the fixtures pin:

- **Deflate is only ever written by compaction.** With the default
  `flush_compression: fast`, Cassandra flushes a Deflate table with LZ4; only
  compaction rewrites it with Deflate. The test checks that each
  `CompressionInfo.db` names the compressor it claims, so a flush-only Deflate
  fixture cannot pass silently.
- **Compaction output ends with an empty chunk.** Its last offset starts a
  4-byte chunk: no payload, then the CRC32 of nothing (`00000000`). Cassandra
  finds chunks by position, so it never reads that chunk.

Each partition is about 20 KiB, so each carries a `Rows.db` row index in
Cassandra's layout. The tests read these fixtures by full scan and by point
reads through that index (forge t_de515fd2).

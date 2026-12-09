# Bug: signed numeric clustering keys sort by raw bytes, not numerically

Board task t_8f93be9a. Found 2026-12-03 while following up ferrosa PR #699
(`CLUSTERING ORDER BY ... DESC` on read). **Confirmed RED; not fixed.** Every
fix changes the order rows are kept in on disk, and the brief for this work
said to stop and report before changing an on-disk format.

## Symptom

Storage orders a partition's rows by the raw clustering-key bytes everywhere:
memtable insert (`ferrosa-storage/src/memtable/sharded.rs:494`), merge
(`ferrosa-storage/src/merge.rs:111`), range merger, compaction, repair, and
the coordinator merge. `encode_value` writes int/bigint/smallint/timestamp as
big-endian two's complement and float/double as IEEE bits, so every negative
value sorts after every positive one. varint and decimal sort by their
variable-length encodings. Cassandra compares these columns with type-aware
comparators (`Int32Type`, `LongType`, `DecimalType`, ...), so `ck ASC` reads
`-1, 0, 1`.

## Proof (2026-12-03, branch `fix/clustering-order-followups` on #699 head ad47f0c75)

Test `router::tests::clustering_numeric_order::signed_numeric_clustering_keys_read_in_numeric_order`
goes through `route_select_raw`. For each type it creates an ASC table and a
DESC table, inserts literals out of order, flushes half way, and reads the
partition. The test is parked as
`~/src/ferrosa-suite/handoff/ferrosa-desc-followups/t_8f93be9a-red-test.patch`
(apply it, and add `mod clustering_numeric_order;` next to
`mod clustering_order;` in `ferrosa-cql/src/router.rs`). It is not committed
because it is red and the gate has no waivers.

```
int ASC: got [0, 1, 300, 2147483647, -2147483648, -300, -1]
int DESC: got [-1, -300, -2147483648, 2147483647, 300, 1, 0]
bigint ASC: got [0, 1, 70000, -9.22e18, -70000, -1]
smallint ASC: got [0, 1, 5, 32767, -32768, -5, -1]
varint ASC: got [0, 128, 1, 127, 9.22e18, -9.22e18, -1, -256]
decimal ASC: got [0, 1, -1, 1.5, 12.5, -12.5, 0.25, -0.25]
timestamp ASC: got [0, 1, 86400000, -86400000, -1]
float ASC: got [0.0, 0.5, 1.5, 1000.5, -0.5, -1.5, -1000.5]
double ASC: got [0.0, 0.5, 1.5, 1000.5, -0.5, -1.5, -1000.5]
```

All 16 cases (8 types, ASC and DESC) are wrong. DESC is the exact reverse of
the wrong ASC order, so #699's read-side reorder is consistent with storage.
That means this is a storage-order defect, not a #699 defect.

## Related defects seen (not verified further)

- **Clustering range predicates** (`ck > -5`, slices, paging cursors) also
  compare bytes. If any of them is evaluated in storage order, the defect
  returns wrong rows, not only rows in the wrong order. This needs its own
  red test.
- **Multi-column clustering keys** are `[u16 len][bytes]` per component, so
  variable-length components (text, blob, varint) compare length first: in
  `(a text, b int)`, `'b'` sorts before `'aa'`.
- **Parser:** the integer literals `-9223372036854775808` (i64::MIN) and any
  integer beyond i64 are parsed as float literals, so they are rejected for
  bigint and varint (`type mismatch: expected bigint, got float literal`).
  Cassandra accepts them.

## Fix options (both change on-disk row order, so they need a decision)

1. **A type-aware clustering comparator in storage, defined once.** Storage
   gets per-table clustering component types (`TableSchema` from
   `to_storage_schema`), and every `clustering.cmp` site goes through one
   comparator (around 16 sites today, in storage, cluster and graph).
   `ClusteringReadOrder::compare` then composes it with each column's
   direction. This matches Cassandra's model and keeps SSTable bytes
   Cassandra-compatible. Existing SSTables hold rows in byte order, so they
   need a versioned marker (sstable metadata or table option) and a
   data-preserving rewrite. One way: treat an unmarked SSTable as
   byte-ordered, re-sort it on read or compaction, and mark it once
   rewritten.
2. **An order-preserving clustering byte encoding** (flip the sign bit,
   IEEE total-order transform, a sortable varint/decimal form). This
   changes the stored bytes, breaks SSTable compatibility with Cassandra,
   and needs a versioned migration of every existing clustering key.

Option 1 is the recommended one.

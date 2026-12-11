# Bug: `CLUSTERING ORDER BY (... DESC)` is recorded but not applied to reads

Filed 2026-12-03 from ferrosa-memory PR #277 (`ferrosadb/ferrosa-memory-private`,
branch `integration/2026-12-02`), where the test
`application_classification_live::needs_cluster::the_classification_tables_round_trip_on_a_migrated_keyspace`
fails because of it.

## Symptom

A table created `WITH CLUSTERING ORDER BY (t DESC)` returns the rows of a single
partition in ASCENDING clustering order. `system_schema.columns` reports
`clustering_order = 'desc'` for the column, so the schema is recorded correctly;
the read path ignores it.

Cassandra and Scylla return the rows of a partition in the table's declared
clustering order when the SELECT has no `ORDER BY`. Applications rely on that,
for example to read "newest first" from a history table without sorting.

## Minimal reproduction

```sql
CREATE KEYSPACE probe_desc WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE probe_desc.i (a int, t int, v text, PRIMARY KEY (a, t)) WITH CLUSTERING ORDER BY (t DESC);
INSERT INTO probe_desc.i (a, t, v) VALUES (1, 100, 'v');
INSERT INTO probe_desc.i (a, t, v) VALUES (1, 300, 'v');
INSERT INTO probe_desc.i (a, t, v) VALUES (1, 200, 'v');
SELECT t FROM probe_desc.i WHERE a = 1;
-- expected: 300, 200, 100
-- actual:   100, 200, 300

SELECT table_name, column_name, clustering_order FROM system_schema.columns
 WHERE keyspace_name = 'probe_desc';
-- ('i', 't', 'desc')  <- recorded correctly
```

It reproduces the same way with a `timestamp` clustering column and a composite
partition key: `PRIMARY KEY ((a, r), t) WITH CLUSTERING ORDER BY (t DESC)`,
inserted with t = 100, 300, 200, reads back as 100, 200, 300.

## Where it was seen

- A standalone native node, `ferrosa 0.38.4-nightly` (release
  v2026.12.01.0056) on macOS arm64, 2026-12-03. Each statement was sent through
  the scylla 0.15 Rust driver: `query_unpaged`, unprepared, at the default
  consistency.
- ferrosa-memory CI on 2026-12-03 (run 47168328974, job 144480344740), against
  `ghcr.io/ferrosadb/ferrosa-test-node` from ferrosa main that day. Same
  symptom: the history rows came back 100, 200, 300 where the table declares
  `classified_at DESC`.

## Impact

The bug is silent: the query succeeds with the right rows in the wrong order.
ferrosa-memory's `application_classification_history` (ddl/090) declares
`classified_at DESC` so that a resource's decision history reads newest first,
and the Applications screen shows it in that order. On Ferrosa it shows oldest
first.

ferrosa-memory will not sort client-side to hide this. Its CLAUDE.md forbids
working around Ferrosa bugs in the app. The test stays red until the engine
honors the declared order.

## Expected fix

Apply each clustering column's declared order on read: in single-partition
slices, in multi-partition scans (within each partition), and in paging, so
that page boundaries follow the declared order. Add an engine test that
creates a DESC table, inserts out of order and asserts the read order, and one
that mixes ASC and DESC across two clustering columns.

## Proof (2026-12-03, against ferrosa PR #698 head 945860f7d)

#698 does not fix this. The red tests are in
`ferrosa-cql/src/router/tests/clustering_order.rs`. Each one goes through
`route` / `route_select_raw` (the CQL entry point the router tests use) and
asserts clustering VALUES in order. Table:
`(pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)`.

| Test | Path | Result on 945860f7d |
|---|---|---|
| `desc_table_reads_descending_from_the_memtable` | memtable only | `left: [1, 2, 3]  right: [3, 2, 1]` |
| `desc_table_reads_descending_from_a_flushed_sstable` | after flush | `left: [1, 2, 3]  right: [3, 2, 1]` |
| `desc_table_reads_descending_across_a_memtable_and_sstable_merge` | memtable + SSTable | `left: [1, 2, 3, 4]  right: [4, 3, 2, 1]` |
| `desc_table_reads_descending_within_each_partition_of_a_scan` | full scan | rows `[[1, 10], [1, 20], [1, 30], [0, 1], [0, 2], [0, 3]]` |
| `desc_table_keeps_descending_order_across_page_boundaries` | page size 2 | `left: [1, 2, 3, 4, 5]  right: [5, 4, 3, 2, 1]` |
| `mixed_asc_desc_clustering_columns_order_each_column_its_own_way` | `(a ASC, b DESC)` | `left: [[1,1],[1,2],[2,1],[2,2]]  right: [[1,2],[1,1],[2,2],[2,1]]` |
| `desc_table_honours_an_explicit_order_by` | `ORDER BY ck ASC/DESC` | passes (control) |
| `asc_table_stays_ascending` | ASC table | passes (control) |

Added with the fix, and red against the reverted production code:
`desc_table_reads_descending_for_each_partition_of_an_in_list` (`pk IN (...)`)
and `prepared_partition_read_of_a_desc_table_is_never_ascending` (the prepared
`WHERE pk = ?` fast path that drivers use).

The order is wrong in every storage path, memtable included, so it is not a
flush, merge or schema-reload defect. The restart / schema-reload case was not
run as its own CQL test: a full engine-and-schema reopen is not available in
the router harness. The order is read from `TableMetadata.clustering_key`,
which the schema snapshot (`schema.json`) round-trips through serde, and
`system_schema.columns` already reported `desc`.

### Layer at fault

Nothing on the read path consumed `ClusteringOrder`. Storage keeps a
partition's rows ascending by raw clustering bytes (for example
`ferrosa-storage/src/merge.rs:111`, `rows.sort_by(|a, b| a.clustering.cmp(&b.clustering))`).
That is correct and stays that way: flush, the SSTable row index, compaction,
replica merges and resume cursors all depend on it, and Cassandra also stores a
`DESC` column's bytes unchanged. The CQL read path turned partitions into rows
in that storage order and never applied the declared order. At 945860f7d:

- `ferrosa-cql/src/router.rs:7283-7293`: the single-partition SELECT converts
  `partitions` as stored.
- `ferrosa-cql/src/router.rs:645` (`safe_partition_key_filter_row_limit`):
  pushes `LIMIT` into storage, which caps rows from the ascending end, so
  `LIMIT 1` returned the smallest key.
- `ferrosa-cql/src/router.rs:5913` (`route_prepared_select_fast_inner`): the
  prepared fast path does the same and emits rows as stored.
- `ferrosa-cql/src/router.rs:2547` (`collect_page_from_partition_stream`) and
  the filtered collector: page resume skips rows `<=` the cursor in byte order.
  Storage applies the same skip (`ScanResume.clustering`).

The only reader of the order was `order_by_matches_clustering_order`
(router.rs:201), which decides whether an explicit `ORDER BY` needs a sort.

## Fix

`ferrosa-cql/src/clustering_read_order.rs`: `ClusteringReadOrder` is derived
once per SELECT from `TableMetadata.clustering_key`, and every source of
partitions on the SELECT path uses it before rows are built:

- partition vectors and streams are reordered per component (bytes compared as
  storage does, reversed for a `DESC` component); stream fragments of one wide
  partition are folded first;
- no read caps rows inside a partition for a non-ascending table
  (`safe_partition_key_filter_row_limit`, and the prepared fast path declines
  such tables);
- page cursors are compared in the declared order, and storage-side clustering
  resume is used only for ascending tables.

For an all-ascending table every step is a no-op, so behaviour and cost are
unchanged.

Designed cost: for a `DESC` table, a wide partition is held whole before it is
emitted, and a resumed page re-reads the partition it stopped in and skips the
delivered prefix. Removing that needs a reverse-order storage read (a reversed
slice in the SSTable row index); that is follow-up work.

Not covered by this fix: geo reads are unchanged.

## Follow-ups (branch `fix/clustering-order-followups`)

- Secondary-index reads (t_9d61cfdc): the single-index, intersection and
  keyed in-partition arms apply the declared order. A non-ascending table's
  index page resumes by reopening the cursor's partition
  (`ClusteringReadOrder::index_resume_position`). Tests are in
  `ferrosa-cql/src/router/tests/clustering_order_index.rs`.
- Restart (t_25bab77a): `clustering_order_restart.rs` covers write, flush,
  shutdown, reopen from `schema.json` and commit-log replay, then a
  newest-first read.
- Signed numeric clustering keys sort by bytes: see
  `bug-signed-clustering-keys-sort-bytewise.md` (t_8f93be9a). It is red and
  not fixed, because the fix changes on-disk order.

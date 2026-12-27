---
title: "ferrosa-storage"
executive_summary:
  purpose: >-
    The storage engine reconciles live writes with immutable files and manages
    recovery.
  critical_items:
    - >-
      A replica acknowledgement can precede an object upload.
---

# ferrosa-storage

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Reading a row during a flush

Write 21 at tick 7, flush, then correct the reading to 22 with a later cell
timestamp. The immutable file still contains 21. The memtable holds 22. A read
has to reconcile versions, because a third write might have changed a different
column or left a deletion marker. Returning the first matching partition would
lose information.

```mermaid
flowchart TD
    N0["Write"] --> N1["Commit log"] --> N2["Memtable"] --> N3["Local SSTable"]
    N3 --> N4["Object upload"]
    N2 --> N5["Reconciliation"]
    N3 --> N5
```

Trace [`StorageEngine::write`](src/engine/write.rs) and [`read`](src/engine.rs), then
inspect [merge.rs](src/merge.rs). The [commit log](src/commitlog/) gives
recovery a way to replay unflushed mutations. The [flush path](src/flush.rs)
produces immutable components and the [upload path](src/upload/) moves data to
object storage when configured. Losing the process with the log intact and
losing the disk before upload are different recovery cases.

Schema changes remap index positions through column names. If a column is
absent from an intermediate schema during recovery, its positional index
declaration is removed. A later replayed `CREATE INDEX` rebuilds that declaration
against the restored column's current position. Existing SSTable rows retain
their write-time layouts; a different target or index type under an already
registered name is still rejected.

For a wide scan, count the readers and buffered partitions as well as the bytes
returned. [Reader pooling](src/reader_pool.rs) limits open handles. [Range
merging](src/range_merger.rs) has to advance overlapping inputs in key order. A
one-row aggregate can still make this path visit many partitions.

## Following a memtable update

Start with [the skiplist write path](src/memtable/skiplist.rs) and follow
[the stored row merge](src/memtable/sharded.rs). When either row is shared,
the memtable can retain the incoming row by reference if it supplies every
scalar cell, wins reconciliation for every value, and preserves the winning
liveness and deletion information. Partial writes and collection elements
use the general merge. Readers holding an older image keep that version.

For tables without clustering or static columns, the default
[partition representation](src/memtable/mem_partition.rs) holds one optional
row. Writers serialize per partition in the skiplist. A point reader takes
a snapshot under the lock and releases it before reading the image.
The first request for a shared full partition builds a row list and charges
the view to the memtable. Later scans reuse that view until the image changes.
Setting `memtable_small_partition_rows` to zero still forces trie storage.

The write epoch advances even if the memory charge stays the same.
An older write can still lower the minimum timestamp.

## Resolving equal timestamps

Consider three versions of the same cell. The times below are mutation
timestamps. File names and upload order have no bearing on the winner.

| Source | Timestamp | Contents |
| --- | ---: | --- |
| First file | 100 | 21 |
| Second file | 110 | 22 |
| Memory | 110 | Deletion marker |

The first comparison removes 21 from contention. The second is a tie.
[`cell_supersedes`](src/merge.rs) calls [`reconcile_cmp`](../ferrosa-common/src/complex_cell.rs),
which gives the deletion marker priority. The cell has no visible value.
If a compactor used a different comparison, a read could change its answer
just because the server rewrote a file.

## An empty page can have a successor

A range of physical rows can contain only deleted data. In
[`read_partition_range`](src/engine/range_read.rs), follow
[`RangePage::rest`](src/range_page.rs). The continuation tells you whether
there is more work. Stopping at the first empty page can lose live readings
farther along the same partition.

## What can be released after a flush?

With object storage enabled, the [release ledger](src/upload_release.rs) can
retain log segments and compaction inputs until uploads verify. If failures or
age exceed the configured bounds, degraded mode allows local release while
uploads retry. Inspect [durability gauges](src/engine/durability.rs) before
relying on a remote copy.

Flush and compaction both offer their output to the resident chunk cache.
Compaction uses spare capacity so a large rewrite cannot evict hot chunks
during admission. A cache miss falls back to the published SSTable.

## Workspace connections

- **Direct dependencies** · [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-sched](../ferrosa-sched/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md)
- **Additional test dependencies** · [ferrosa-jsonb](../ferrosa-jsonb/README.md), [ferrosa-alloc-count](../tools/alloc-count/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-ctl](../ferrosa-ctl/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-index-builder](../ferrosa-index-builder/README.md), [ferrosa-loadgen](../ferrosa-loadgen/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-sql](../ferrosa-sql/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Transactional CREATE recovery

The optional private CREATE journal binds the Accord identity before ordering and seals the
bounded recovery record before replica apply. Ordinary writes use the existing commit path.

---

Previous · [Peer traffic and timeouts](../ferrosa-net/README.md)

Next · [Finding tick 7 in a sorted file](../ferrosa-sstable/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Mutation names

Mutation keyspace and table fields use `compact_str::CompactString`. Short
names fit inside the mutation. Larger identifiers retain their full spelling
and count toward the staging heap budget. `Mutation::new` still accepts owned
strings. `Mutation::from_names` also accepts borrowed names. Rust callers using
struct literals can convert names with `.into()`. The commit log still encodes
the same length-prefixed UTF-8 bytes.


## Mutation and skiplist ownership

`Mutation::rows` stores one `Arc<Row>` inline in a `SmallVec`. Use `Mutation::from_names`
with `[row]` to avoid a temporary vector. Existing `Mutation::new` callers can pass vectors.
Struct literals must supply the inline container or convert with `.into()`. The commit-log
encoding is unchanged. The default skiplist stores the partition lock inside the node.
Enabling the point index shares the lock through an Arc between both indexes. In both modes
readers retain immutable partition snapshots.

## Scoped vector reads

The first eligible search streams visible rows into a disposable, compressed
projection of clustering keys and vectors. The shared SSTable resident cache
admits individual pages. An evicted page can be reloaded from the anonymous
file without reading the base partition again. Searches pin one page at a
time and batch-read the winning keys. There is no partition byte cutoff.

Writes queue changed keys only for the affected partitions. Reads reconcile
those keys with the table and merge the sorted changes during scoring.
The delta folds into a fresh compressed stream at 256 KiB. Writers share a
publication lock until notification completes. Readers validate after fetching
winners.

A new table view or table deletion invalidates the mapping. Partition and
range deletions invalidate only the affected partition. Each table tracks
up to 256 scopes. Over 1,024 queued keys or 256 KiB of queued key metadata
forces a rebuild of the affected scope. Expiring vectors and flushing
memtables use ordinary reads. The projections hold no full row payloads or
SSTable readers and are rebuilt after a restart.

The scoped row index counts vectors scored in `ferrosa_ann_index_rows_total`
and time spent selecting winners in `ferrosa_ann_index_ranking_microseconds_total`.
These include work done for other coordinators. Generation-local HNSW offsets
do not identify clustering keys. The row index keeps keys paired with vectors
through reconciliation.

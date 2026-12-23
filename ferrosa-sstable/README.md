---
title: "ferrosa-sstable"
executive_summary:
  purpose: >-
    The file reader and writer turn sorted partitions into addressable bytes.
  critical_items:
    - >-
      A Bloom filter hit still requires an index lookup.
---

# ferrosa-sstable

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Finding tick 7 in a sorted file

For sensor `west` at tick 7, a negative [Bloom filter](src/bloom.rs)
result rules out the file. On a positive result, the reader searches the
[partition index](src/partition_index.rs) for `west`. In a large partition,
the [row index](src/row_index.rs) narrows the search to the block containing
tick 7.

```mermaid
flowchart TD
    N0["Partition key"] --> N1["Bloom filter"] --> N2["Partition trie"] --> N3["Data offset"] --> N4["Rows"]
    N2 --> N5["Row index"] --> N4
```

The [reader](src/reader.rs) asks for bytes at offsets through [positional
I/O](src/io.rs). A local read and a remote range request can satisfy the same
interface at very different cost. The
[collection](tests/fixtures/cassandra_collections/README.md) and
[UDT](tests/fixtures/cassandra_udt/README.md) examples start deeper in the
stack, at the data bytes. Decoding those bytes alone does not exercise a legacy
Big index.

## Reading a compressed file

An index points into the logical sequence of partition bytes. The file on
disk contains compressed chunks. [Compression metadata](src/compression.rs)
connects the logical position to a chunk offset. The reader can fetch the
chunk, check its integrity and decompress it before indexing into the result.

That extra translation explains a common measurement. A query returning a
few bytes can cause a much larger physical read. Compare the returned cell
size with the chunk size and the number of overlapping files before treating
the difference as a cache failure.

Compaction uses `DirectWriteThrough` to bypass the OS page cache while
writing. It admits decoded chunks only when metadata and buffers fit without
evicting existing entries. After verification the final reader adopts the
cache handle. If admission fails, the reader can still use the file.

## Which file format is this?

BTI is the default. The preview [Ferrosa native format](src/fnf/mod.rs) wraps
BTI partition bytes in checksummed frames and uses a directory to locate them.
It lacks ranged object reads. The [compressed
fixtures](tests/fixtures/cassandra_snappy/README.md) exercise Cassandra BTI
files by scan and point lookup.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md)
- **Additional test dependencies** · [ferrosa-alloc-count](../tools/alloc-count/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-ctl](../ferrosa-ctl/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-index-builder](../ferrosa-index-builder/README.md), [ferrosa-loadgen](../ferrosa-loadgen/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-worker](../ferrosa-worker/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Reading a row during a flush](../ferrosa-storage/README.md)

Next · [Who runs the next scan?](../ferrosa-sched/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Derived index pages

`projection::Projection` stores immutable pages in an anonymous file using
the SSTable LZ4 codec, CRC32 checks and the node's native resident cache.
A miss loads one page through the shared cache. If admission fails, the
visitor uses a reusable scratch buffer. The file disappears on close and
does not change the persisted SSTable or vector sidecar formats.

---
title: "ferrosa-row-bridge"
executive_summary:
  purpose: >-
    The row bridge turns a stored partition into typed columns for several
    query engines.
  critical_items:
    - >-
      Invalid bytes and a missing value require different results.
---

# ferrosa-row-bridge

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Reassembling a result row

Ask for `value, sensor, tick` in that order. Only the first item is a regular
cell. The second comes from the partition key and the third from clustering
bytes. Reading cells in physical order would put a plausible value in the wrong
result column.

```mermaid
flowchart LR
    N0["Partition key"] --> N1["Row decoder"]
    N2["Clustering bytes"] --> N1
    N3["Live cells"] --> N1
    N1 --> N4["Projected columns"]
```

Start at `partition_to_rows` in [row.rs](src/row.rs) and follow a typed cell
into [codec.rs](src/codec.rs). A missing value can occupy a null slot. Invalid
bytes for the declared type must produce a decode error. Keeping this
distinction in one place prevents CQL and PostgreSQL from giving different
explanations for the same damaged row.

[Collection decoding](src/collection.rs) adds another step. A logical column can
be made up of multiple cells. Compare the [Cassandra collection
fixture](../ferrosa-sstable/tests/fixtures/cassandra_collections/README.md) with
the final column the client receives.

## Sharing repeated cells during a bulk insert

[Row construction](src/row.rs) can reuse the preceding row’s immutable cell
bytes when both the column index and encoded value match. The new row owns
its timestamps, TTLs and tombstones. A different value goes through the
regular encoder.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-jsonb](../ferrosa-jsonb/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md)
- **Used by** · [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-storage](../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [When counting can skip row construction](../ferrosa-sql/README.md)

Next · [Why 1.00 can equal 1](../ferrosa-jsonb/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Immutable row construction

The row builder can reuse equal cells from the previous immutable row. It matches by column
index and encoded value, retaining independent timestamps and deletion metadata. Validated
text cells can share their owner with SQL images.

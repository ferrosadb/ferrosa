---
title: "ferrosa-common"
executive_summary:
  purpose: >-
    Shared Rust types define how Ferrosa represents keys, values and time
    across subsystems.
  critical_items:
    - >-
      Different partition keys can have the same token.
---

# ferrosa-common

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Why a row needs two keys

For `PRIMARY KEY (sensor, tick)`, the samples `('west', 7)` and `('west', 8)`
travel together. Only the bytes of `west` enter the partition hash. Within that
partition the clustering column `tick` distinguishes the rows. Putting both
fields inside a composite partition key would change the distribution and the
cost of reading a sensor’s history.

```mermaid
flowchart LR
    N0["Partition bytes"] --> N1["Murmur3"] --> N2["Token"]
    N2 --> N3["Decorated key"]
    N0 --> N3
```

Open [key.rs](src/key.rs) at `DecoratedKey::new`. It retains the original
partition key alongside the [Murmur3](src/murmur3.rs) token. Two different
inputs can collide in a finite hash space. The token locates a position on the
ring and the bytes break ties. Watch for both again in the [SSTable
reader](../ferrosa-sstable/README.md).

Compare the [clustering order tests](tests/clustering_order_alloc.rs) with a
signed integer example. In two’s complement, the bytes for −1 sort after the
bytes for 2 in unsigned byte order. A merge must respect the column’s declared
order.

## Blocking pool counters

[TaskPool](src/task_pool.rs) publishes its registry when a pool first registers.
Metrics readers borrow the published map and sample each pool’s counters.
A snapshot includes jobs holding permits and callers waiting for a permit.
Registration can proceed concurrently. Individual counters may change
between samples.

## Workspace connections

- **Direct dependencies** · [ferrosa-jsonb](../ferrosa-jsonb/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-ctl](../ferrosa-ctl/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-index-builder](../ferrosa-index-builder/README.md), [ferrosa-jepsen](../ferrosa-jepsen/README.md), [ferrosa-loadgen](../ferrosa-loadgen/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sim](../ferrosa-sim/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-sql](../ferrosa-sql/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-udf](../ferrosa-udf/README.md), [ferrosa-worker](../ferrosa-worker/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Giving a column name meaning](../ferrosa-schema/README.md)

Next · [When two replies suffice](../ferrosa-cluster/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Validated text ownership

A partial frame field detaches once into an exact UTF-8 owner when stored. Later SQL images
share that owner. An exact frame can be shared immediately. This prevents a short field from
pinning its entire input frame.

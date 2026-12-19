---
title: "ferrosa-index"
executive_summary:
  purpose: >-
    Secondary indexes narrow a search to candidate positions in stored data.
  critical_items:
    - >-
      A sidecar identifies rows in a particular file generation.
---

# ferrosa-index

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Filtering stale index hits

Ask for all readings equal to 21 after correcting tick 7 to 22. An index built
for the earlier immutable file can still point to the old value. The position is
meaningful relative to that file. The query path must account for newer versions
and deletions before it returns a row.

```mermaid
flowchart LR
    N0["Indexed value"] --> N1["Row position"] --> N2["Base row"] --> N3["Visible result"]
    N4["Newer mutation"] --> N3
```

Compare an equality lookup in [hash.rs](src/hash.rs) with a range lookup in
[btree.rs](src/btree.rs). Both need a way back to the underlying data. When
compaction rewrites the file, even unchanged values can occupy different
positions. Follow [storage’s index code](../ferrosa-storage/src/index/) to see
where that file lifetime enters the design.

## Stopping at a page boundary

The engine’s [index read interface](../ferrosa-storage/src/engine/index_read.rs)
visits one partition at a time. A visitor can stop when a page fills.
Compare `read_by_index_each` with `read_by_index_each_after` to find the
resume boundary. When investigating duplicates, check the last position of
one page against the first of the next before rebuilding an index.

## When a search has many matches

A full-text query also has to rank candidates. See [the top-k memory
test](tests/fulltext_topk_memory_bound.rs) for why the number of matches and the
number of results retained at once matter separately.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md)
- **Used by** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-index-builder](../ferrosa-index-builder/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-worker](../ferrosa-worker/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Who runs the next scan?](../ferrosa-sched/README.md)

Next · [Building beside the object store](../ferrosa-index-builder/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

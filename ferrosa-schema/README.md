---
title: "ferrosa-schema"
executive_summary:
  purpose: >-
    The schema registry tells a query what a name means and who can use it.
  critical_items:
    - >-
      A table can disappear and a new table can inherit its name.
---

# ferrosa-schema

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Giving a column name meaning

The literal `21` in an insert has no storage width on its own. Change the
declaration of `value` from `int` to `bigint` and the same text requires
different bytes. Start in [metadata](src/metadata/) and distinguish a column’s
type from its role. Moving a column into the partition key changes where a write
goes, even when its type stays the same.

```mermaid
flowchart TD
    N0["Statement"] --> N1["Table metadata"] --> N2["Column type"] --> N3["Encoded cell"]
    N4["Role"] --> N5["Permission check"] --> N0
```

Dropping and recreating a table reuses its name. A delayed operation
identified only by name could modify the replacement. See [schema lifecycle](src/lifecycle.rs)
and [drop tracking](../ferrosa-storage/src/table_drops.rs).

Follow a permission check through [auth](src/auth/) and compare [the
authorization tests](tests/auth_integration.rs). If a system table has no storage files, check the
[virtual table registry](src/virtual_registry.rs).

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-loadgen](../ferrosa-loadgen/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-view](../ferrosa-view/README.md), [ferrosa-search](../ferrosa-search/README.md)
- **Used in tests by** · [ferrosa-ctl](../ferrosa-ctl/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Transactional CREATE recovery

The private CREATE projection lets recovery locate a reservation by table UUID. Its metadata
can include encoded pending rows. Keep it out of catalog results, logs and public snapshots.

---

Previous · [Routing before and after cluster formation](../ferrosa-session/README.md)

Next · [Why a row needs two keys](../ferrosa-common/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

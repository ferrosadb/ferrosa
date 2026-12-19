---
title: "ferrosa-graph"
executive_summary:
  purpose: >-
    The graph engine follows relationships stored in ordinary Ferrosa tables.
  critical_items:
    - >-
      A traversal depends on the adjacency lookup tracking changes to edges.
---

# ferrosa-graph

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Finding the next neighbor

To find which station owns sensor west, begin with a single vertex and follow an
outgoing edge. Without a way to look up edges by endpoint, every hop could
require a scan. The [adjacency schema](src/adjacency/schema.rs) gives the engine
a place to look up neighbors in ordinary tables.

```mermaid
flowchart LR
    N0["Start vertex"] --> N1["Adjacency lookup"] --> N2["Candidate edges"] --> N3["Next vertices"]
```

When a deleted edge still appears in a traversal, check the
[observer](src/adjacency/observer.rs) that updates adjacency entries on
mutation and the [reconciliation code](src/adjacency/reconcile.rs) that
repairs stale entries.

## A relationship visible to one connection

Inside a Bolt transaction, create an edge and immediately follow it.
A read that consulted only committed adjacency data would miss the edge.
[Transaction state](src/transaction.rs) keeps mutations on the connection
and reconciles them with committed data for reads. A rollback discards
those changes. At commit the server turns the write set into a shared batch.
This is why a transaction can see a relationship before a storage observer
has seen an edge insertion.

## Checking an adjacency repair

Trace [replication tests](tests/adjacency_replication.rs) and [healing
tests](tests/adjacency_deploy_heal.rs) before assuming a missing neighbor is a
parser problem. For explicit Bolt transactions start with [transaction
state](src/transaction.rs).

## Sharing the HTTP listener

When [document search](../ferrosa-search/README.md) is enabled, the server
mounts its routes behind the same Basic authentication middleware and TLS
configuration. The graph routes take precedence. Search checks superuser
access separately.

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Additional test dependencies** · [ferrosa-alloc-count](../tools/alloc-count/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Converting CQL rows to Arrow arrays](../ferrosa-flight/README.md)

Next · [From a document to a ranked hit](../ferrosa-search/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Transaction overlay ownership

When merging an overlay into a partition, the graph layer converts the mutation’s inline row
list into the partition vector. It moves shared row handles and reuses any spilled row
buffer.

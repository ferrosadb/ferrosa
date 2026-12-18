---
title: "ferrosa-session"
executive_summary:
  purpose: >-
    SessionCore gives query handlers access to the same engine and changing
    cluster routes.
  critical_items:
    - >-
      A connection can outlive the route that was active when it opened.
---

# ferrosa-session

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Routing before and after cluster formation

PostgreSQL can start listening while the node is standalone. Caching the
startup route would prevent existing connections from using Accord after
cluster formation. Caching the cluster route would let those connections
keep requesting a committer after quorum loss.

```mermaid
flowchart TD
    N0["Listener"] --> N1["SessionCore"] --> N2["Live write path"]
    N2 --> N3["Standalone"]
    N2 --> N4["Cluster"]
    N2 --> N5["Unavailable"]
```

Read [the test `committer_gate_follows_the_live_write_path`](src/lib.rs). It
keeps one session, replaces the write path and observes the committer appear and
disappear. The `Arc` keeps the shared object alive while `ArcSwap` lets the
controller publish a new route. The [PostgreSQL
adapter](../ferrosa-postgres/README.md) can therefore obtain a committer using
the live route without reinitializing its listener.

The core also exposes `register_postgres_mvcc_observer`. CQL keeps its prepared
statements and connection state outside this shared object. Compare the handles
in [the core](src/lib.rs) with [CQL routing](../ferrosa-cql/src/router.rs).

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-udf](../ferrosa-udf/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-search](../ferrosa-search/README.md)
- **Used in tests by** · [ferrosa-ctl](../ferrosa-ctl/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Shared handles

| Field | Type | Purpose |
|-------|------|---------|
| `engine` | `Arc<StorageEngine>` | local read/write path (memtable, SSTable, S3) |
| `schema` | `Arc<Schema>` | keyspace/table/role metadata + authorization |
| `node_config` | `Arc<NodeConfig>` | node identity, replication policy, cluster settings |
| `cluster_state` | `Arc<ArcSwap<ClusterStateHolder>>` | Standalone / Pair / Cluster topology |
| `write_path` | `Arc<ArcSwap<WritePath>>` | direct vs Accord-coordinated write routing |
| `ddl_path` | `Arc<ArcSwap<DdlPath>>` | direct / pair / Raft DDL replication routing |
| `udf_executor` | `Arc<UdfExecutor>` | WASM UDF execution |
| `mode_controller` | `Arc<ModeController>` | pair-mode HA readiness |
| `auth_warn` | `bool` | soak mode: log+allow permission failures instead of deny |
| `peer_manager` | `Option<Arc<PeerManager>>` | peer transport, present even on a standalone server |
| `accord_clock` | `Option<Arc<HybridLogicalClock>>` | hybrid logical clock, also present before cluster formation |
| `accord_state` | `AccordStateSlot` | shared slot the controller fills at formation with this node's live `AccordState`; the transaction committer reads it so the coordinator votes its own PreAccept locally (a node is never in its own peer map). Empty in standalone/tests |

The server supplies both the clock and peer manager at startup. The controller
can replace the routing handles without rebuilding the session. The committer
checks for a live `WritePath::Cluster` on each call.

---

Previous · [From a stream number to a statement](../ferrosa-cql/README.md)

Next · [Giving a column name meaning](../ferrosa-schema/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

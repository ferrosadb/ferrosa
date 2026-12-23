---
title: "The Ferrosa server"
executive_summary:
  purpose: >-
    The server connects the storage engine, cluster controller and query
    listeners in one process.
  critical_items:
    - >-
      Check listener and topology readiness separately when startup stalls.
---

# The Ferrosa server

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Before the first connection

A node can accept connections before it joins the cluster. In
[main](src/main.rs), `set_cdc_bus` attaches the change bus to the storage
engine. `SessionCore` gives the listeners access to that engine and the
current cluster routes.

```mermaid
flowchart LR
    N0["Configuration"] --> N1["Local engine"] --> N2["Shared session"] --> N3["Listeners"]
    N1 --> N4["Maintenance"]
```

To trace a write, check which route the listener selected. If the client
received a reply but the file is missing from object storage, inspect
[maintenance](src/maintenance.rs) for pending flushes and uploads. The
[operator CLI](../ferrosa-ctl/README.md) reports storage activity.

[Listener status](src/listener_status.rs) records the health of individual
services. The web endpoint can report a failed listener while other protocols
still accept connections. Check [supervision](src/supervisor.rs) if maintenance
stops making progress.

## Search workers

The server passes the graph listener's authentication mode to
[search](../ferrosa-search/README.md#run-a-wasm-batch). A listener that
skips authentication cannot run WASM jobs. Background reindexing uses the
existing search coordinator and persists its result for lookup by task ID.

## Workspace connections

- **Direct dependencies** · [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-jsonb](../ferrosa-jsonb/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-sched](../ferrosa-sched/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-udf](../ferrosa-udf/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

[Authenticated cluster control](../ferrosa-ctl/README.md#add-a-replica-to-an-existing-node)
uses the web admin listener. The server allocates the first replica’s UUID
above the existing host ID so the existing node remains primary.

## Listeners & ports

Ports are resolved as **TOML (`/etc/ferrosa/ferrosa.toml`) → env var → built-in
default**. The config file is authoritative when it sets a value. Defaults below
apply when neither source sets the listener.

| Listener | Default bind | Owning crate | Enable / config |
|----------|--------------|--------------|-----------------|
| Internode RPC | `0.0.0.0:17000` | `ferrosa-net` | bind: `FERROSA_INTERNODE_BIND` / `[internode].bind`; advertised endpoint: `FERROSA_INTERNODE_BROADCAST` / `[internode].broadcast`. The exact advertised host/port is preserved for peer handshakes, including same-host clusters whose nodes use different ports. Note **17000**, not Cassandra's 7000 (BUG-001: 7000 collides with macOS ControlCenter). |
| CQL native v3/v4/v5 | `127.0.0.1:9042` | `ferrosa-cql` | `FERROSA_CQL_BIND` / `[cql].bind` |
| Postgres wire | `127.0.0.1:5432` | `ferrosa-postgres` | `FERROSA_POSTGRES_BIND` / `[postgres].bind` · [SQL execution](../ferrosa-sql/README.md) |
| Arrow Flight (gRPC) | `127.0.0.1:8815` | `ferrosa-flight` | **`--features flight`** (in release `full` builds) + `FERROSA_FLIGHT_BIND` / `[flight].bind`; `[flight] enabled` (default on); per-RPC signed bearer tokens; TLS from `[flight] tls_cert/tls_key/require_tls` |
| Graph HTTP | `127.0.0.1:7474` | `ferrosa-graph` | only if graph enabled; `FERROSA_GRAPH_BIND` / `[graph].bind` |
| Search HTTP | shares Graph HTTP | [ferrosa-search](../ferrosa-search/README.md) | standalone, pair or cluster. Opt in with `FERROSA_SEARCH_ENABLED=true` or `[search].enabled` |
| Bolt v5 | `127.0.0.1:7687` | `ferrosa-graph` | only if graph enabled; `FERROSA_BOLT_PORT` / `[graph].bolt_port`; uses the host resolved for Graph HTTP |
| SPARQL HTTP | `127.0.0.1:8080` | `ferrosa-sparql` | enabled by default; `FERROSA_SPARQL_BIND` / `[sparql].bind` |
| Web console and metrics | `127.0.0.1:9090` | [Web service](src/web/) | `FERROSA_WEB_BIND` / `[web].bind` |

### Why a listening server can still be unready

Check the response body on `/readyz`. A node can wait for the declared
topology, a missing listener or a supervised task. A ready node can also
report stale indexes or degraded vector recall. In that case, look at the
affected table and generation before retrying an indexed query.

---

Next · [From a stream number to a statement](../ferrosa-cql/README.md)

## Transactional CREATE recovery

The PostgreSQL recovery test kills and restarts the coordinating process at six commit
boundaries. Run it with `cargo test -p ferrosa --features full,pg-recovery-test --test
pg_select_cluster_read_process -- --test-threads=1`. Only the test harness sets the fault
directory.

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

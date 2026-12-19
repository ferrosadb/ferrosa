---
title: "ferrosa-ctl"
executive_summary:
  purpose: >-
    The operator tool inspects live nodes and local storage files.
  critical_items:
    - >-
      The available evidence depends on which endpoint or file you inspect.
---

# ferrosa-ctl

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Diagnosing a failed CQL connection

If CQL refuses connections, check `/readyz` on the web port. It can report
a failed listener or a node waiting for peers. If both endpoints are down,
offline inspection can still identify which rows a local SSTable contains.

```mermaid
flowchart LR
    N0["Operator"] --> N1["CQL diagnostics"]
    N0 --> N2["Admin HTTP"]
    N0 --> N3["Offline files"]
```

Trace the command from [main](src/main.rs) into [command
dispatch](src/commands.rs) before interpreting an error. For live queries check
which endpoint and identity the command uses. For offline inspection record the
source file and generation. The [server’s listener table](../ferrosa/README.md)
maps those endpoints to their owners.

## Add a replica to an existing node

Run the following commands on the existing node. The CLI prompts for the
password of a superuser, admin or operator. For automation, pass
`--password-stdin` and supply one line from your secret manager.

```bash
ferrosa-ctl --username ferrosa_admin cluster status
replica_id=$(ferrosa-ctl --username ferrosa_admin add-node) || exit 1
printf '%s\n' "$replica_id"
```

The [admin client](src/control.rs) verifies that the server authenticated
the request. It refuses an open development endpoint. For remote access,
use `--admin-url https://db.example.org:9090` with a trusted certificate.
Plain HTTP works only on a loopback IP.

`add-node` approves a host ID and prints only the UUID. It does not launch a
server. On a **fresh** replica, set `FERROSA_HOST_ID` to that UUID and
`FERROSA_SEED` to the existing node’s internode address before first boot.
Keep each node’s data directory and identity together.

The [pair controller](../ferrosa-cluster/src/controller/pair.rs) assigns
initial authority to the lower UUID. The [allocation handler](../ferrosa/src/web/api.rs)
generates a higher ID for the first replica so the populated node stays
primary. If you supply an existing UUID with `add-node UUID`, the server
rejects an ID that would reverse the first pair’s roles. Never change
the identity of a populated node to resolve a conflict.

Check `cluster status` on each endpoint. The existing node should report
`primary` and the new one `secondary`. Wait for catch-up before a handoff.
[Search replication](../ferrosa-search/README.md#replication) shows how a
write reaches both copies.

| Operation | Run on | Command after `ferrosa-ctl --username ferrosa_admin` |
| --- | --- | --- |
| Planned handoff | Current primary | `cluster switchover` |
| Recovery after fencing the failed primary | Surviving replica | `cluster promote --primary-fenced` |

The flag confirms that the old primary cannot serve writes. The CLI does
not fence it for you. The controller rejects promotion while the peer
is connected. Promotion retains RF 2, so `ALL` still needs a second copy.
Raft clusters elect their own leaders.

## Starting with a slow request

The commands below query the running node over CQL. Check the configured
host and port if the node uses a different bind address.

```bash
ferrosa-ctl --host 127.0.0.1:9042 status
ferrosa-ctl --host 127.0.0.1:9042 connections
ferrosa-ctl --host 127.0.0.1:9042 queries
ferrosa-ctl --host 127.0.0.1:9042 storage
```

Trace `run_queries` in [commands.rs](src/commands.rs) to see which virtual
table supplies the rows. A short query can finish between samples. An empty
sample cannot exclude a brief burst of work.

## Sampling the node

The [terminal interface](src/tui.rs) presents repeated observations. Compare a
single [integration test](tests/integration.rs) with the corresponding command
to see which calls are needed to populate it.

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Additional test dependencies** · [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-udf](../ferrosa-udf/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [An aggregate with no row buffer](../examples/timeseries-rrd/wasm-rust/README.md)

Next · [Separating fast writes from correct reads](../ferrosa-loadgen/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

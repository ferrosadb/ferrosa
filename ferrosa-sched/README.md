---
title: "ferrosa-sched"
executive_summary:
  purpose: >-
    The scheduler limits concurrent scans so the server can still run
    coordination work.
  critical_items:
    - >-
      Waiting for a slot should leave a thread available for other work.
---

# ferrosa-sched

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Who runs the next scan?

On four cores with one reserved, three scan slots are available. A fourth scan
can wait as an async task. If it occupied a blocking worker while waiting,
adding clients would create more runnable work precisely when the server was
busiest. A separate Raft runtime still needs CPU time to send heartbeats.

```mermaid
flowchart TD
    N0["Waiting scans"] --> N1["Fair admission"] --> N2["Bounded pool"] --> N3["Scan slice"]
    N3 --> N4["Yield"] --> N1
```

Read [fair_admit.rs](src/fair_admit.rs) at the handoff between a released slot
and the next waiter. Weighted virtual runtime accounts for service already
received. A continuation can yield and compete again. A slot limits concurrency,
while the [I/O permits](src/io_permits.rs) account for a different resource.

Use the [fairness properties](tests/fairness_proptest.rs) to explore competing
priorities. Weight changes how quickly a scan accrues virtual runtime. It cannot
guarantee a particular latency when a storage operation itself stalls.

## Workspace connections

- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Used in tests by** · [ferrosa-postgres](../ferrosa-postgres/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Finding tick 7 in a sorted file](../ferrosa-sstable/README.md)

Next · [Filtering stale index hits](../ferrosa-index/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

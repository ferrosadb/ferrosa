---
title: "ferrosa-sim"
executive_summary:
  purpose: >-
    The simulator lets you repeat a cluster event ordering without starting
    real nodes.
  critical_items:
    - >-
      The model covers selected protocol transitions.
---

# ferrosa-sim

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Replaying a lost heartbeat

The simulator controls whether a heartbeat arrives before or after an
election timeout. Save the seed and configuration to replay a failing trace.

```mermaid
flowchart LR
    N0["Seed"] --> N1["Event queue"] --> N2["Node transition"] --> N3["Trace"] --> N4["Invariant check"]
```

Start at [the simulated cluster](src/cluster.rs), then inspect [the
invariants](src/spec.rs) and [refinement checks](src/refinement.rs). The checker
compares abstract transitions such as changes in term and role. Protocol
mistakes can surface here even though no real socket, disk or production Raft
runtime participates.

[Fault injection](src/nemesis.rs) changes which events can occur. The
[trace](src/trace.rs) preserves the transitions for comparison with the [Raft
model](../verification/tla/raft.tla).

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md)
- **Used by** · [ferrosa-jepsen](../ferrosa-jepsen/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Finding a cycle in observed transactions](../ferrosa-jepsen/elle-checker/README.md)

Next · [Matching proof assumptions to code](../verification/lean4/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

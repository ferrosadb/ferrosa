---
title: "ferrosa-elle-check"
executive_summary:
  purpose: >-
    Elle checks whether observed transactions admit a valid serial order.
  critical_items:
    - >-
      A timeout at commit can leave the outcome unknown.
---

# ferrosa-elle-check

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Finding a cycle in observed transactions

Give each append a unique value. When a read returns that value, the checker can
identify the transaction that supplied it. Combining observations across keys
can force contradictory orderings even when every individual list looks
reasonable.

```mermaid
flowchart LR
    N0["List appends"] --> N1["EDN history"] --> N2["Elle"] --> N3["Verdict"]
```

Follow [the generator](../examples/elle_list_append.rs) into [the
checker](src/). Keep uncertain commits in the history. Elle returns `:unknown` when the history cannot establish a verdict and
`false` when it detects a violation.

## Elle dependencies

Standalone [Elle](https://github.com/jepsen-io/elle) strict-serializability
checker for Ferrosa's Accord transactions (t_d7ffb5b7).

Isolated from the main `../jepsen` harness so it depends **only** on `jepsen`
(which bundles Elle) — avoiding that project's CQL-driver deps (`alia`/`hayt`).

## Pipeline

1. **Generate** a history against a running cluster (RF ≥ 3 so reads route
   through Accord) with the Rust generator:

   ```bash
   cargo run -p ferrosa-jepsen --example elle_list_append -- \
     <host:port> <out.edn> [keys] [ops-per-worker] [workers] [rf]
   ```

   Each op is `append(k,v)` = `BEGIN; UPDATE la SET v = v + [v] WHERE k=?; COMMIT`
   (unique `v`) or `read(k)` = `SELECT v ... WHERE k=?` at **SERIAL**. Outcome
   classification is sound: a failed `BEGIN`/`UPDATE` is `:fail` (definitely not
   applied); a failed/timed-out `COMMIT` is `:info` (indeterminate — never
   `:fail`, so a write that did land can't masquerade as a failed op).

2. **Check** the history for strict-serializability violations:

   ```bash
   lein run <history.edn> [out-dir]
   ```

   Prints `valid?` and `anomaly-types`. Exit `0` **only** on a definitive
   `:valid? true`; `false` (real violation) and `:unknown` (indeterminate, e.g.
   too many `:info` ops) both exit non-zero (fail-loud). Pass an `out-dir` to
   render anomaly graphs — this requires `graphviz` (`dot`) and `gnuplot`;
   without a dir the verdict is reported with no external-tool dependency.

## Driven from Rust

`ferrosa-jepsen`'s `checker::elle::ElleChecker` runs this project the same way
(`lein run <history.edn>`) and takes the verdict from the exit code only; it
reads anomaly types from `<history.edn>.anomalies.edn`, never from stdout. Its
test `elle_verdict_comes_from_the_exit_code` runs both control histories below.

## Validated

- Known-valid history → `valid? true`.
- Known-invalid history (append 1,2 then read `[2 1]`) → `valid? false`,
  `anomaly-types (:G0-realtime)`.

Both histories are committed under `test/histories/` and asserted by
`test/checker-control.sh`, which proves on a given machine that the checker can
still say **no** before anyone trusts a `valid? true` from it:

```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17 ferrosa-jepsen/elle-checker/test/checker-control.sh
# negative control: valid? false, :G0-realtime, exit 1
# positive control: valid? true, exit 0
```

## Running the cluster check

The [nightly workflow](../../.github/workflows/elle-strict-serializable-nightly.yml)
runs the checker on a three-node cluster, first without faults and then
with network partitions and latency. Its verdict applies to the CQL
list-append history from that run.

---

Previous · [What happened while a node was unreachable?](../README.md)

Next · [Replaying a lost heartbeat](../../ferrosa-sim/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

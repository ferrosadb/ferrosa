---
title: "Ferrosa in Lean 4"
executive_summary:
  purpose: >-
    The Lean models specify the conditions under which database properties
    hold.
  critical_items:
    - >-
      Check the assumptions against the Rust implementation.
---

# Ferrosa in Lean 4

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Matching proof assumptions to code

Consider a write acknowledged before a flush. A proof can show what follows from
the model’s ordering of append, sync and acknowledgement. To rely on that result
in the server, check that the selected sync mode and the actual write path
satisfy the same assumptions.

```mermaid
flowchart LR
    N0["Assumptions"] --> N1["Model"] --> N2["Proved property"]
    N1 --> N3["Ledger"] --> N4["Rust evidence"]
```

Read [the write model](Ferrosa/WritePath.lean) beside [the
engine](../../ferrosa-storage/src/engine/write.rs). Then inspect [the
ledger](Ferrosa/Ledger.lean) to see where a claim still needs implementation
evidence. A theorem about a model and a failing regression test can coexist.

## Building the models

```bash
cd verification/lean4
lake build
lake env lean --run Ferrosa/Accord/RunCheck.lean
```

The [checker](Ferrosa/Accord/RunCheck.lean) reads a [recorded history](fixtures/list-append.edn)
and searches the first four and five committed transactions for a serial
order. Its verdict only covers those prefixes.

To check the generated Rust ledger, run the following from the repository root.

```bash
make -C verification/lean4 data
python3 scripts/red_ledger.py --check
```

See the [build targets](Makefile), [extraction checks](../lean4-rust/SYNC.md) and [findings](FINDINGS.md).

---

Previous · [Replaying a lost heartbeat](../../ferrosa-sim/README.md)

Next · [Tracking unverified claims](../../red-ledger/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

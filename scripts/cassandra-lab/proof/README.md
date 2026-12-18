---
title: "Generic token-assignment proof"
executive_summary:
  purpose: >-
    The proof checks unique ownership across the entire token ring.
  critical_items:
    - >-
      The number of slots must fit the token space.
---

# Generic token-assignment proof

[Ferrosa internals](../../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Who owns the end of a range?

Put a key exactly on a token boundary. If both adjacent ranges include the key
it has two primary owners. If both exclude it the key has none. Cassandra’s
open-left, closed-right convention resolves the ambiguity even where the ring
wraps.

```mermaid
flowchart LR
    N0["Position"] --> N1["Previous boundary excluded"] --> N2["Current boundary included"] --> N3["Owner"]
```

Follow the endpoint argument in [TokenRanges.lean](TokenRanges.lean) and then
inspect [the proof checker](../verify-token-proof.py). The model reasons about
valid inputs. The [lab helper](../README.md) must also reject inputs outside
that domain.

## Bounds and ownership guarantees

The model accepts positive N nodes and positive V vnodes per node. Endpoint bounds
and injectivity require N*V≤2^64. No theorem is specialized to three nodes.

`TokenRanges.lean` proves complete and unique primary-range ownership of every
signed64-bit position, Cassandra `(previous,current]` endpoints and wraparound,
a bijection between slots and valid node/vnode coordinates, V assignments per
node, distinct signed64-bit endpoints, and range widths differing by at most one.

`../verify-token-proof.py` embeds actual Python-generated vectors and kernel-checks
their equality with the model using `decide`. CI checks3×16,5×7 and2×1 fixtures in
addition to the universal theorems. Warnings and `sorryAx` fail verification.
Reports contain exact source hashes and axiom output. Only standard Lean axioms
are used; concrete emitted-vector equality uses none.

This does not formally verify the Python interpreter, Cassandra's implementation,
live cluster convergence, replication, crash recovery, or load balance under skewed
keys. It concerns primary ranges, not the number of replicas. The initializer is
for fresh empty clusters; resizing populated rings requires normal streaming.

---

Previous · [Giving each lab node its share](../README.md)

Next · [Testing a rolling upgrade one frame at a time](../../../ferrosa-net/tests/fixtures/capnp/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../../LICENSE). See [NOTICE](../../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

---
title: "ferrosa-jsonb"
executive_summary:
  purpose: >-
    The JSONB library defines how a document is parsed, compared and stored.
  critical_items:
    - >-
      Numeric equality and the printed decimal scale serve different purposes.
---

# ferrosa-jsonb

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Why 1.00 can equal 1

Consider a sensor payload containing `1.00`. Printing it as `1` loses scale, yet
putting the two values in different hash buckets would break equality lookups.
[Number](src/number.rs) keeps scale available for display. Compare the [equality
and hash implementation](src/eq_hash.rs) with the [printer](src/print.rs).

```mermaid
flowchart LR
    N0["Number text"] --> N1["Exact decimal"] --> N2["Comparison"]
    N1 --> N3["Printed scale"]
    N1 --> N4["Variant encoding"]
```

The parser can reject an oversized input before constructing a large integer. A
reader has a different obligation. Lowering an ingest limit tomorrow should
leave yesterday’s valid rows readable. [Limits](src/limits.rs) separates
configurable admission policy from compiled ceilings used to protect decoding.

The [golden corpus](tests/golden_v1.rs) pins encoded examples. [Ordering
tests](tests/order.rs) check comparison semantics separately. A change can
preserve the bytes while changing which values compare equal.

## Workspace connections

- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-sql](../ferrosa-sql/README.md)
- **Used in tests by** · [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-storage](../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Reassembling a result row](../ferrosa-row-bridge/README.md)

Next · [Testing the metadata offset width](../ferrosa-jsonb-conformance/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

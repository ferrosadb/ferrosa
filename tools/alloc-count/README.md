---
title: "ferrosa-alloc-count"
executive_summary:
  purpose: >-
    This test helper measures allocation requests inside one operation.
  critical_items:
    - >-
      The byte counter is thread-local and cumulative.
---

# ferrosa-alloc-count

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## How many bytes did this call request?

A loop that allocates and frees the same size buffer a thousand times can have a
small peak footprint and still make a thousand allocations. Use this helper to
measure the work done by the allocator on a particular thread.

```mermaid
flowchart LR
    N0["Current thread"] --> N1["CountingAllocator"] --> N2["System allocator"]
    N1 --> N3["Requested bytes"]
```

Read [allocated_bytes](src/lib.rs) before choosing the measured closure. Build
fixtures outside it and keep the work on the calling thread. Allocations made by
another worker fall outside the counter. The result gives you the operation’s
return value and the requested byte count, so the test can check correctness and
allocation together.

The [graph crate](../../ferrosa-graph/README.md) can use this helper in tests
while keeping its own ban on unsafe code. The implementation of the global
allocator stays isolated in this development dependency.

## Workspace connections

- **Used in tests by** · [ferrosa-flight](../../ferrosa-flight/README.md), [ferrosa-graph](../../ferrosa-graph/README.md), [ferrosa-sstable](../../ferrosa-sstable/README.md), [ferrosa-storage](../../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Spotting a scan that collects everything](../../xtask/README.md)

[Ferrosa internals](../../README.md#contents)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

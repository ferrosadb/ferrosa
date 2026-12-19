---
title: "ferrosa-udf"
executive_summary:
  purpose: >-
    The function runtime executes user code in a WebAssembly sandbox.
  critical_items:
    - >-
      Each call needs its own resource limits even when compiled code is
      cached.
---

# ferrosa-udf

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Sandbox limits on guest code

The [executor](src/executor.rs) reuses compiled WebAssembly code and
creates a separate store for each call. Check [argument conversion](src/convert.rs)
for type errors and [sandbox limits](src/sandbox.rs) for resource failures.

```mermaid
flowchart LR
    N0["Typed arguments"] --> N1["Host conversion"] --> N2["Guest store"] --> N3["Result"]
    N4["Resource limits"] --> N2
```

Fuel limits computation. Store limits bound memory growth.
The [scalar guest](../examples/advanced-aggregation/guest/README.md) returns
one result per call. A [streaming aggregate](../examples/timeseries-rrd/wasm-rust/README.md)
retains state between updates.

The [component adapter](src/component.rs) handles a different interface from
[CQL’s streaming aggregate](../ferrosa-cql/src/wasm_aggregate.rs). Check the
guest export and calling convention before investigating the query planner.

## One-off job ABI

[Job invocation](src/executor/job.rs) uses a fresh Wasmtime store for a
core module. Export `memory`, `alloc(i32) -> i32` and
`run(i32, i32) -> (i32, i32)`. The host calls alloc with the input length,
writes the JSON batch at the returned offset and passes the offset and
length to run. The guest returns the offset and length of the output.
The host checks both ranges and copies the output before dropping the store.

The module, input, connector data and output each have a 16 KiB limit.
The store enforces fuel, memory and epoch limits. The only host import is
`ferrosa.connector_read(offset, capacity) -> length`. A single call can read
a preauthorized metadata projection. Missing grants, a second read and a
short destination buffer trap. No WASI imports are linked.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-plpgsql](../ferrosa-plpgsql/README.md)
- **Used by** · [ferrosa-search](../ferrosa-search/README.md), [ferrosa](../ferrosa/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-session](../ferrosa-session/README.md)
- **Used in tests by** · [ferrosa-ctl](../ferrosa-ctl/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [From a triple pattern to bindings](../ferrosa-sparql/README.md)

Next · [Two calls through one export](../examples/advanced-aggregation/guest/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

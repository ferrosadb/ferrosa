---
title: "ferrosa-flight"
executive_summary:
  purpose: >-
    Arrow Flight serves columnar data over gRPC using the CQL query path.
  critical_items:
    - >-
      A record batch represents part of a result and carries a schema.
---

# ferrosa-flight

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

Build the server with `cargo build -p ferrosa --features flight` to include the
listener. Clients authenticate in the Flight handshake and send the bearer
token on subsequent calls.

## Converting CQL rows to Arrow arrays

The converter builds one Arrow array per CQL column. If a reading is
missing at row 7, the value array needs a null at that position. Skipping
the entry would pair each subsequent value with the wrong sensor.

```mermaid
flowchart LR
    N0["Flight ticket"] --> N1["CQL page"] --> N2["Arrow arrays"] --> N3["Record batch"]
    N1 --> N4["Paging state"]
```

Trace `DoGet` in [service.rs](src/service.rs) and compare
[conversion](src/convert.rs) with [CQL paging](../ferrosa-cql/src/paging.rs).
The next page advances a finite query. A client waiting for future inserts needs
the [change stream](../ferrosa-cdc/README.md), which has a different lifetime
and different failure modes.

For parallel readers, [the planner](src/plan.rs) splits a query into token
ranges and returns tickets with replica locations. The [endpoint
tests](tests/distributed_endpoints.rs) check the boundaries that keep adjacent
ranges from counting a row twice.

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-schema](../ferrosa-schema/README.md)
- **Additional test dependencies** · [ferrosa-alloc-count](../tools/alloc-count/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Testing the metadata offset width](../ferrosa-jsonb-conformance/README.md)

Next · [Finding the next neighbor](../ferrosa-graph/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

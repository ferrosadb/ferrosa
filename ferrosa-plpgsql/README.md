---
title: "ferrosa-plpgsql"
executive_summary:
  purpose: >-
    The procedural language library runs supported PostgreSQL blocks and
    trigger bodies.
  critical_items:
    - >-
      SQL issued by a function uses the caller’s transaction.
---

# ferrosa-plpgsql

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Trigger writes and rollback

A trigger inserts an audit row and the outer statement fails. If the
trigger opened an independent connection, the audit row could survive a change
that never happened. The [host interface](src/host.rs) keeps SQL execution
inside the caller’s transaction.

```mermaid
flowchart TD
    N0["Trigger"] --> N1["Procedure"] --> N2["Host"] --> N3["Calling transaction"]
    N2 --> N4["Cursor"] --> N5["Batch"]
```

Read the [interpreter](src/interp.rs) alongside the [AssemblyScript
converter](src/assemblyscript.rs). The host gives them a common way to execute a
statement, open a cursor and fetch a batch. A loop over a query can consume
batches without loading the entire result into a guest variable.

Compare [interpreter tests](tests/interp.rs) and [conversion
tests](tests/assemblyscript.rs). They cover different stages. The [compiled
execution test](../ferrosa-udf/tests/plpgsql_compiled.rs) crosses the boundary
into the sandbox.

## Workspace connections

- **Used by** · [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-udf](../ferrosa-udf/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Portals and transaction snapshots](../ferrosa-postgres/README.md)

Next · [When counting can skip row construction](../ferrosa-sql/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

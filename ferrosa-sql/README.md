---
title: "ferrosa-sql"
executive_summary:
  purpose: >-
    The relational engine turns SQL into operators that consume typed rows.
  critical_items:
    - >-
      A count shortcut must give the same answer as scanning the visible rows.
---

# ferrosa-sql

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## When counting can skip row construction

Compare `SELECT count(*) FROM readings` with `SELECT count(value) FROM
readings`. If one of ten rows has a null reading, the first answer is ten and
the second is nine. A provider that knows the visible row count has enough
information for only one of those answers.

```mermaid
flowchart LR
    N0["SQL"] --> N1["Plan"] --> N2["Count"]
    N2 --> N3["Provider count"]
    N2 --> N4["Scan and aggregate"]
```

Look at `TableProvider::count_all` in [provider.rs](src/provider.rs). The outer
option lets a provider decline the shortcut. An error inside the result means
the attempted count failed. Treating either case as zero would silently corrupt
the answer. Compare [planning](src/plan.rs) and [execution](src/exec.rs) with
the [Postgres provider](../ferrosa-postgres/src/storage_provider.rs).

## Why a filter changes the plan

Now ask for `count(*) WHERE value > 20`. Even if the table provider knows
there are ten visible rows, that number says nothing about how many pass
the filter. In the general case the executor must inspect values before
incrementing the aggregate. Compare this with the earlier unfiltered count
when interpreting a benchmark. Two one-row replies can represent very
different amounts of work.

## Memory use during execution

Check [count pushdown](tests/count_pushdown.rs) and [aggregate memory
use](tests/aggregate_memory_bound.rs). A sort or hash aggregate can need more
state than a simple filter. [Spill handling](src/spill.rs) moves work to disk
while preserving comparison and grouping rules.

## Session-level statements

The parser also accepts the PostgreSQL wire-protocol session commands the
[ferrosa-postgres](../ferrosa-postgres/README.md) front end executes — `SET`,
`SHOW`, `RESET`, and `DEALLOCATE` (which drops a connection's server-side
prepared statements). See `Statement` in [ast.rs](src/ast.rs).

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-jsonb](../ferrosa-jsonb/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Used by** · [ferrosa-postgres](../ferrosa-postgres/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Trigger writes and rollback](../ferrosa-plpgsql/README.md)

Next · [Reassembling a result row](../ferrosa-row-bridge/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

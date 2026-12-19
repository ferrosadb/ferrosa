---
title: "ferrosa-postgres"
executive_summary:
  purpose: >-
    The PostgreSQL listener gives standard clients access to Ferrosa tables and
    transactions.
  critical_items:
    - >-
      The lifetime of a portal differs from the lifetime of a snapshot.
---

# ferrosa-postgres

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Portals and transaction snapshots

A PostgreSQL client can bind the same prepared statement twice and fetch a
different number of rows each time. The bound execution is called a portal.
Follow [extended query handling](src/extended.rs) into [result
streaming](src/result_stream.rs). A suspended portal needs a position to resume
from even though its SQL text has not changed.

```mermaid
flowchart TD
    N0["Client"] --> N1["Portal"] --> N2["SQL plan"] --> N3["Storage provider"]
    N4["Snapshot"] --> N3
    N3 --> N5["Result stream"]
```

Now let a second connection update tick 7 while a snapshot is active. The [MVCC
manager](src/mvcc.rs) tracks versions so an older snapshot can still see the
appropriate value. In cluster mode [Accord access](src/accord_access.rs) handles
distributed ordering. Keeping a local version readable and deciding where a
commit fits among other commits are separate parts of the transaction.

A driver that prepares statements server-side closes them with `DEALLOCATE
<name>` or `DEALLOCATE ALL` (psycopg 3 does this on older libpq). Follow the
[prepared-statement store](src/extended.rs) `Session::on_deallocate`: one name
answers the `DEALLOCATE` tag, an unregistered name is `26000`
`invalid_sql_statement_name` (and aborts the transaction block if one is open),
and `ALL` clears the connection's registry. It is session state, so it is
allowed inside a transaction block and is not undone by `ROLLBACK`.

## Why a bulk load needs disk space before commit

A client sends rows with `COPY FROM STDIN`. Parsing a row cannot make it
visible to another transaction yet. The client might send a malformed row
at the end or issue a rollback. Follow the [COPY handler](src/copy_stdin.rs)
into the [transaction write set](src/txn_write_set.rs).

For a table with a declared storage key, COPY and INSERT both reject a
duplicate. The statement holds single-column keys inline and reuses their
SQL values when checking earlier writes in the transaction.

The write set keeps a bounded amount of data resident and can spill to a
private staging file. A large load can therefore run short of scratch space
even when the server has room for another input batch. The staging file is
temporary transaction state. Recovery after commit is a separate
[storage responsibility](../ferrosa-storage/README.md).

For a trigger fired by the load, cross into the [procedural language
host](../ferrosa-plpgsql/README.md). Its SQL runs in the caller’s transaction.

## Tracking down a different query result

[Differential tests](tests/differential_oracle.rs) run cases against PostgreSQL.
For a mismatch, check [wire encoding](src/codec.rs), [the
catalog](src/catalog.rs) and [row conversion](../ferrosa-row-bridge/README.md)
before changing a relational operator. Protocol compatibility alone cannot
promise identical SQL behavior.

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-jsonb](../ferrosa-jsonb/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-plpgsql](../ferrosa-plpgsql/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sql](../ferrosa-sql/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-udf](../ferrosa-udf/README.md)
- **Additional test dependencies** · [ferrosa-sched](../ferrosa-sched/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Subscription connections](../drivers/README.md)

Next · [Trigger writes and rollback](../ferrosa-plpgsql/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

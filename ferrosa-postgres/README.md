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

Standalone SQL commits record their WAL segment and offset after appending.
If a sync is running, concurrent writers can share the next flush. A lone
writer starts immediately. Each commit waits for its own durable offset before
applying rows or reporting success. Cluster transactions still use Accord.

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

## Transactional CREATE recovery

A transaction that creates one table and writes its initial rows requires all members of a
single Raft group online. The table stays private while Accord orders the writes. The leader
can cancel an undecided reservation or replay a sealed decision after the coordinator dies.
A lost commit reply leaves the client uncertain. Check the table before retrying. The binary
recovery record is limited to 4 MiB before base64 encoding. Load larger batches after
creating the table.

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

Simple queries pass one parsed statement through authorization and execution.
A serialization retry parses a fresh statement for the new attempt.

## COPY staging

COPY decodes plain text directly into SQL literals in reusable frame storage.
Row boundaries select borrowed slices for INSERT. The decoder releases frame
owners after staging each batch of input. CSV, escapes and split rows still use
the stateful parser. A plain INSERT encodes its partition key once for writer
ownership, duplicate checks and the storage mutation.

Autocommit COPY and local read-committed transactions retain the original
mutations within the staging budget. Commit can replay those rows without
decoding them. If the budget fills, staging writes the buffered rows to disk
in order and streams subsequent rows to the same file. Reading pending writes
inside an open transaction still materializes the write set.

Point reads use a persistent set. Each local commit builds one immutable hash
set of write keys shared by its reservation and the snapshot's read dependencies.
A subsequent attempt on that snapshot retains the earlier dependencies.

## COPY keys and snapshot history

Local commits decode a scalar SQL key directly into an immutable `Arc<[Value]>`. The
overlay, change set and version tree share this key. The private overlay fills a second
shared slice for the typed values and publishes it directly. Scans borrow these slices
until the executor requests an owned row. Counts only inspect presence. A pending
Accord barrier tracks the keys whose history it pins. When the earliest
barrier advances, those keys release superseded images while preserving the predecessor
needed by the next barrier and any newer unresolved images. Established readers retain their
visible version. Execution timestamps determine visibility and transaction IDs identify
writers.

For a batch of distinct new keys in one relation, the reservation masks
uncommitted physical writes. The scan directory lists the keys immediately.
The successful commit publishes the final versions once. A failed apply
keeps explicit absence records so partially applied storage rows stay hidden.
Mixed writes and existing keys still use before-images.

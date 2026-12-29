# Ferrosa Database

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Status: Developer Preview](https://img.shields.io/badge/status-developer%20preview-orange)](#project-status)

<pre>
█▀▀ █▀▀ █▀█ █▀█ █▀█ █▀▀ ▄▀▄
█▀  █▀  █▀▄ █▀▄ █ █ ▀▀█ █▀█
▀   ▀▀▀ ▀ ▀ ▀ ▀ ▀▀▀ ▀▀▀ ▀ ▀
      D A T A B A S E
</pre>

**One database. Keep the clients you already use.**

Ferrosa is a distributed database written in Rust. One storage engine serves
CQL, SQL, Graph over Bolt or HTTP, SPARQL over HTTP, and Apache
Arrow Flight over gRPC. Standalone nodes can also serve
[document search over HTTP](ferrosa-search/README.md).

Your application keeps writing sensor readings through its PostgreSQL®
driver. A monitoring service reads the latest values over CQL. A Python
notebook pulls a month of readings through Arrow Flight. All three use
the same table, without an export job or a second database.

[**Quick start**](#quick-start) · [Examples](https://www.ferrosa.ai/database/examples/) · [Protocols](#protocols) · [How-to guides](#how-to-guides) · [Internals](#contents) · [Build from source](#build-and-test) · [Discord](https://discord.gg/BTpKMp9HRM) · [Report a bug](#report-a-compatibility-bug)

## Quick start

You need macOS on Apple silicon, or Linux on x86-64 or arm64 with `systemd`.
Install the database and start it as a service of your user account:

<!-- step: getting-started#install -->
```bash
curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --service --no-password
```

It accepts connections from this computer only. Put its programs on your `PATH`:

<!-- step: getting-started#path -->
```bash
export PATH="$HOME/.ferrosa/bin:$PATH"
```

Wait until it is ready:

<!-- step: getting-started#ready -->
```bash
curl -fs --retry 30 --retry-delay 1 --retry-connrefused -w '\n' http://127.0.0.1:9090/readyz
```

You should see:

<!-- output: getting-started#ready.txt -->
```text
{"ready":true}
```

Ask for its status. A new database has the user `ferrosa_admin` with the password
`ferrosa_admin`.

<!-- step: getting-started#status -->
```bash
printf 'ferrosa_admin\n' | ferrosa-ctl --username ferrosa_admin --password-stdin status
```

You should see:

<!-- output: getting-started#status.txt -->
```text
Ferrosa node at 127.0.0.1:9042
Status: UP
Active connections: 1
```

Next, [create a table and read it from CQL, SQL, Python and Node.js](https://www.ferrosa.ai/productdocs/database/getting-started.html#connect).
[Look after a node](https://www.ferrosa.ai/productdocs/database/operate.html) covers upgrades, backups, passwords and
uninstalling. [Settings, ports and commands](https://www.ferrosa.ai/productdocs/database/reference.html) is there to look
things up. With Homebrew, use `brew install ferrosadb/tap/ferrosa` instead, and
[start the server yourself](https://www.ferrosa.ai/productdocs/database/getting-started.html#run).

## Protocols

| Client interface | Write | Read |
| --- | --- | --- |
| [SQL](ferrosa-postgres/README.md) | Insert rows or load a file with `COPY FROM STDIN` | Join tables and aggregate results with SQL |
| [CQL](ferrosa-cql/README.md) | Insert and update partitioned rows | Fetch a key range or [subscribe to changes](drivers/README.md) |
| [Graph over Bolt or HTTP](ferrosa-graph/README.md) | Create nodes and relationships | Traverse paths with `MATCH` |
| [Search over HTTP](ferrosa-search/README.md) · preview | Index JSON documents and send bulk writes | Rank text matches, filter and aggregate results |
| [SPARQL over HTTP](ferrosa-sparql/README.md) | Add or remove RDF triples | Match triple patterns and return JSON, XML, CSV or TSV |
| [Arrow Flight over gRPC](ferrosa-flight/README.md) | Send record batches with `DoPut` | Stream a CQL query as Arrow batches with `DoGet` |

CQL, SQL and Flight can access the same table. Graph uses a property
graph and SPARQL uses RDF triples. Search stores JSON documents in its own
catalog.
See [listener ports and build options](ferrosa/README.md#listeners--ports)
to enable the interfaces you need.

## How-to guides

| Task | Guides |
| --- | --- |
| Start a node | [Install Ferrosa](https://www.ferrosa.ai/productdocs/database/getting-started.html) · [Configure a node](https://www.ferrosa.ai/productdocs/database/reference.html#_change_a_setting) · [Upgrade, back up and restore](https://www.ferrosa.ai/productdocs/database/operate.html) |
| Connect a client | [CQL drivers](https://www.ferrosa.ai/productdocs/database/getting-started.html#connect) · [SQL clients](https://www.ferrosa.ai/productdocs/database/postgres.html#protocol) |
| Query data | [CQL](https://www.ferrosa.ai/productdocs/database/cql-compatibility.html#dml) · [SQL](https://www.ferrosa.ai/productdocs/database/postgres.html#select) · [Graph](https://www.ferrosa.ai/productdocs/database/cypher.html#match) · [SPARQL](https://www.ferrosa.ai/productdocs/database/sparql.html) |
| Search and stream | [Index and search JSON documents](ferrosa-search/README.md#first-request) · [Query a background job](ferrosa-search/README.md#query-a-one-off-task) · [Build a vector index](https://www.ferrosa.ai/productdocs/database/vector-indexes.html#example) · [Subscribe to changes](https://www.ferrosa.ai/productdocs/database/cql-compatibility.html#subscribe) |
| Deploy a cluster | [Add a replica with ferrosa-ctl](ferrosa-ctl/README.md#add-a-replica-to-an-existing-node) · [Configure S3](https://www.ferrosa.ai/productdocs/database/reference.html#_object_storage) · [Join three nodes](https://www.ferrosa.ai/productdocs/database/clustering.html#formation) · [Verify membership](https://www.ferrosa.ai/productdocs/database/clustering.html#verify) |
| Migrate from Apache Cassandra | [Check compatibility](https://www.ferrosa.ai/productdocs/database/migration.html#compatibility) · [Move the data](https://www.ferrosa.ai/productdocs/database/migration.html#steps) · [Compare reads](https://www.ferrosa.ai/productdocs/database/migration.html#dual-read) |

## Document search over HTTP

Enable `[graph].enabled` and `[search].enabled`.
Search shares the graph HTTP listener on port `7474`. Use `PUT /books/_doc/42`
to store a document in an existing index and `POST /books/_search` to rank
matches, filter by price or aggregate by category. [Page through a stable index](ferrosa-search/README.md#page-through-a-stable-index) while other clients write.

Start with one node. In a pair, write to the primary and read from either
node. In a Raft cluster, send a request to any coordinator. [Accord](ferrosa-search/README.md#replication)
commits the document and any new field mappings together.

The [search preview](ferrosa-search/README.md) implements a subset of the
Elasticsearch REST API. The [78 conformance cases](bench/nmbrs/README.md#search-http-conformance)
compare Ferrosa replies with Elasticsearch 8.17.0. The [v8 API inventory](bench/nmbrs/README.md#elasticsearch-v8-api-inventory)
tests one request per documented operation against an 8.19.0 reference.
See the [remaining gaps](bench/nmbrs/elastic_gaps.txt) before choosing a
client. Clients that check for Elasticsearch product identity may reject
the connection.

## Report a compatibility bug

**If your application works against its usual database but fails against
Ferrosa, that’s a bug.** I welcome reports on [Discord](https://discord.gg/BTpKMp9HRM)
or [GitHub Issues](https://github.com/ferrosadb/ferrosa/issues/new).

Include the Ferrosa version, client and driver versions, the smallest query
or request that reproduces the problem, and what you expected it to return.
Remove credentials and private data. [Report security issues privately](SECURITY.md).

## Project status

**Developer preview.** Check [SQL support](https://www.ferrosa.ai/productdocs/database/postgres.html#select)
and [CQL differences](https://www.ferrosa.ai/productdocs/database/cql-compatibility.html#behavioral-differences)
before migrating. On-disk formats can change.

## How a write reaches object storage

In a cluster, [SQL](ferrosa-postgres/README.md) and
[CQL](ferrosa-cql/README.md) transactions use [Accord](ferrosa-cluster/src/accord/transaction_commit.rs)
to coordinate writes across replicas. SQL autocommit sends one
statement through Accord. An explicit transaction sends its accumulated
changes at `COMMIT`.

**Dotted arrows carry data. Solid arrows show acknowledgements.**

```mermaid
flowchart TD
    F["Arrow Flight"] -.->|one INSERT per row| C["Ordinary CQL insert"]
    C -.-> W["Replicated row writes"]
    G["Graph over Bolt or HTTP"] -.->|nodes and relationships| W
    S["SPARQL Update over HTTP"] -.->|RDF triples| W
    P["SQL"] -.-> T["Accord transaction"]
    Q["CQL transaction"] -.-> T
    H["Search HTTP"] -.->|mapping and documents| T
    W -.-> R["Replicas for each partition key"]
    T -.-> R
```

An ordinary CQL insert uses the client’s consistency level.
[Arrow Flight](ferrosa-flight/src/service.rs) uses `ONE` for each insert,
so earlier rows can succeed even if a later row fails.
[Graph](ferrosa-graph/README.md) stores nodes and relationships in graph tables.
[SPARQL](ferrosa-sparql/README.md) stores RDF triples in a separate table.

### A transaction on three nodes

A PostgreSQL client connects to node A and records a reading of 21 for
sensor `west`. The `lab` keyspace has a **replication factor of three**,
so A, B and C all store this partition. A coordinates the transaction
and also holds a copy of the row.

```mermaid
flowchart TD
    P["PostgreSQL client"] -.->|INSERT| A["Node A · Accord coordinator"]
    A -.-> RA["Node A · local replica"]
    A -.-> RB["Node B · replica"]
    A -.-> RC["Node C · replica"]
    RB -->|applied| Q["Node A · quorum confirmed"]
    RC -->|applied| Q
    Q -->|commit succeeded| P
    RA -.->|flush| SA["SSTable on A"]
    RB -.->|flush| SB["SSTable on B"]
    RC -.->|flush| SC["SSTable on C"]
    SA -.-> O["S3-compatible object storage"]
    SB -.-> O
    SC -.-> O
```

In this example, B and C confirm that they applied the write. Those two
replies form a quorum for the partition. If a transaction spans several
shards, [Accord checks each shard separately](ferrosa-cluster/src/accord/shard_quorum.rs).

Each replica’s [storage engine](ferrosa-storage/README.md) records the write
in its commit log and memtable. A flush writes the memtable to an immutable
SSTable. With background uploads enabled, the client can receive a commit
acknowledgement before any SSTable reaches the bucket. A restore from the
bucket alone can therefore miss acknowledged writes.

## Reading an update after a flush

The table `lab.readings` has the primary key `(sensor, tick)`. An `INSERT` sets
`value` to 21 for sensor `west` at tick 7. After that write has flushed, the
operator corrects the reading with an `UPDATE` that sets `value` to 22. A
`SELECT` of that row must now return 22.

The [CQL handler](ferrosa-cql/README.md) uses the [schema](ferrosa-schema/README.md)
to separate the partition key, `sensor`, from the row’s position, `tick`.
The partition key tells the [coordinator](ferrosa-cluster/README.md) which
replicas own the data. Each replica has its own [storage engine](ferrosa-storage/README.md).

The [file reader](ferrosa-sstable/README.md) finds 21 in a sorted file
(the SSTable). The in-memory buffer (the memtable) holds 22. The [merge code](ferrosa-storage/src/merge.rs)
returns 22 because its cell timestamp is later. Compaction can remove the
older version when it rewrites the file.

## Troubleshooting

- **A node starts but clients fail to connect.** Check [listener health](ferrosa/README.md),
  then [live routing](ferrosa-session/README.md) and [peer connections](ferrosa-net/README.md).
- **A scan slows down the cluster.** Follow [scan admission](ferrosa-sched/README.md),
  [storage reads](ferrosa-storage/README.md) and [load generation](ferrosa-loadgen/README.md).
- **Two clients disagree about a row.** Compare [SQL snapshots](ferrosa-postgres/README.md),
  [SQL execution](ferrosa-sql/README.md) and [shared decoding](ferrosa-row-bridge/README.md).
- **A write timed out.** Start with [replica acknowledgements](ferrosa-cluster/README.md)
  and [the history checker](ferrosa-jepsen/README.md) before assuming the write failed.

## Contents

### Following a write

- [Before the first connection](ferrosa/README.md) · `ferrosa`
- [From a stream number to a statement](ferrosa-cql/README.md) · `ferrosa-cql`
- [Routing before and after cluster formation](ferrosa-session/README.md) · `ferrosa-session`
- [Giving a column name meaning](ferrosa-schema/README.md) · `ferrosa-schema`
- [Why a row needs two keys](ferrosa-common/README.md) · `ferrosa-common`
- [When two replies suffice](ferrosa-cluster/README.md) · `ferrosa-cluster`
- [Peer traffic and timeouts](ferrosa-net/README.md) · `ferrosa-net`
- [Reading a row during a flush](ferrosa-storage/README.md) · `ferrosa-storage`
- [Finding tick 7 in a sorted file](ferrosa-sstable/README.md) · `ferrosa-sstable`

### Serving and maintaining reads

- [Who runs the next scan?](ferrosa-sched/README.md) · `ferrosa-sched`
- [Filtering stale index hits](ferrosa-index/README.md) · `ferrosa-index`
- [Building beside the object store](ferrosa-index-builder/README.md) · `ferrosa-index-builder`
- [Why IndexBuild returns a failure](ferrosa-worker/README.md) · `ferrosa-worker`
- [Moving a row between groups](ferrosa-view/README.md) · `ferrosa-view`
- [Which event did the subscriber see?](ferrosa-cdc/README.md) · `ferrosa-cdc`
- [Subscription connections](drivers/README.md) · `drivers`

### One store, several query languages

- [Portals and transaction snapshots](ferrosa-postgres/README.md) · `ferrosa-postgres`
- [Trigger writes and rollback](ferrosa-plpgsql/README.md) · `ferrosa-plpgsql`
- [When counting can skip row construction](ferrosa-sql/README.md) · `ferrosa-sql`
- [Reassembling a result row](ferrosa-row-bridge/README.md) · `ferrosa-row-bridge`
- [Why 1.00 can equal 1](ferrosa-jsonb/README.md) · `ferrosa-jsonb`
- [Testing the metadata offset width](ferrosa-jsonb-conformance/README.md) · `ferrosa-jsonb-conformance`
- [Converting CQL rows to Arrow arrays](ferrosa-flight/README.md) · `ferrosa-flight`
- [Finding the next neighbor](ferrosa-graph/README.md) · `ferrosa-graph`
- [From a document to a ranked hit](ferrosa-search/README.md) · `ferrosa-search`
- [From a triple pattern to bindings](ferrosa-sparql/README.md) · `ferrosa-sparql`
- [Sandbox limits on guest code](ferrosa-udf/README.md) · `ferrosa-udf`
- [Two calls through one export](examples/advanced-aggregation/guest/README.md) · `guest`
- [An aggregate with no row buffer](examples/timeseries-rrd/wasm-rust/README.md) · `wasm-rust`

### Diagnosing a running system

- [Diagnosing a failed CQL connection](ferrosa-ctl/README.md) · `ferrosa-ctl`
- [Separating fast writes from correct reads](ferrosa-loadgen/README.md) · `ferrosa-loadgen`

### Checking the evidence

- [Which tests ran in CI](scripts/README.md) · `scripts`
- [Why the builder matters on an older host](.github/images/README.md) · `images`
- [Where the expected reply comes from](bench/nmbrs/README.md) · `nmbrs`
- [Reading an upstream example as a test](cassandra/README.md) · `cassandra`
- [Giving each lab node its share](scripts/cassandra-lab/README.md) · `cassandra-lab`
- [Who owns the end of a range?](scripts/cassandra-lab/proof/README.md) · `proof`
- [Testing a rolling upgrade one frame at a time](ferrosa-net/tests/fixtures/capnp/README.md) · `capnp`
- [Collection replacement and tombstones](ferrosa-sstable/tests/fixtures/cassandra_collections/README.md) · `cassandra_collections`
- [Finding a field by position](ferrosa-sstable/tests/fixtures/cassandra_udt/README.md) · `cassandra_udt`
- [Why a file has one more offset than expected](ferrosa-sstable/tests/fixtures/cassandra_snappy/README.md) · `cassandra_snappy`
- [What happened while a node was unreachable?](ferrosa-jepsen/README.md) · `ferrosa-jepsen`
- [Finding a cycle in observed transactions](ferrosa-jepsen/elle-checker/README.md) · `elle-checker`
- [Replaying a lost heartbeat](ferrosa-sim/README.md) · `ferrosa-sim`
- [Matching proof assumptions to code](verification/lean4/README.md) · `lean4`
- [Tracking unverified claims](red-ledger/README.md) · `red-ledger`
- [Spotting a scan that collects everything](xtask/README.md) · `xtask`
- [How many bytes did this call request?](tools/alloc-count/README.md) · `ferrosa-alloc-count`

## Build and test

The [contribution guide](CONTRIBUTING.md) lists the commands that build, test and
lint the workspace. Some [integration tests](scripts/README.md) require external
services.

See [profiling](PROFILE.md) for optimized builds and allocator settings.
The [workspace manifest](Cargo.toml) lists the build targets. The
[JSONB conformance suite](ferrosa-jsonb-conformance/README.md) runs separately.

## Contributing

Read the [contribution guide](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

[Third-party trademarks](https://www.ferrosa.ai/productdocs/database/getting-started.html#trademarks)

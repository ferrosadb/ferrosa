# Ferrosa

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Status: Developer Preview](https://img.shields.io/badge/status-developer%20preview-orange)](#project-status)

Ferrosa is a distributed database written in Rust. One node can serve
wide-column data over **CQL**, relational queries over the **PostgreSQL wire
protocol**, property graphs over **Bolt and HTTP**, and RDF over **SPARQL**.
An optional **Apache Arrow Flight** endpoint streams columnar data to analytics
clients.

## Project status

Ferrosa is in **developer preview**. Use it to evaluate a workload with your
own driver, queries and data. Keep a recoverable copy of any data you care
about. Configuration, storage formats and client behavior can change before 1.0.

The protocols share a storage engine. Each has its own query language, type
mapping and transaction rules. A successful handshake tells you the client
can connect. Before migrating, test the statements your application sends,
including driver discovery, migrations, paging, retries and error handling.

## Choose a client

These are loopback defaults. Check the effective configuration when using a
package, container or remote cluster.

| Interface | Default address | Typical use | Configuration |
| --- | --- | --- | --- |
| [CQL](ferrosa-cql/README.md) | `127.0.0.1:9042` | Cassandra drivers, prepared writes, partition reads, conditional updates | `[cql] bind` |
| [PostgreSQL v3](ferrosa-postgres/README.md) | `127.0.0.1:5432` | SQL, prepared statements, transactions, bulk loads with `COPY FROM STDIN` | `[postgres] bind` |
| [Bolt](ferrosa-graph/README.md) | `bolt://127.0.0.1:7687` | Cypher through a Neo4j driver | `[graph] bolt_port` and the graph bind IP |
| [Graph HTTP](ferrosa-graph/src/http.rs) | `http://127.0.0.1:7474/graph/query` | Parameterized Cypher requests using JSON | `[graph] bind` |
| [SPARQL HTTP](ferrosa-sparql/README.md) | `http://127.0.0.1:8080/sparql` | RDF queries and updates | `[sparql] bind` |
| [Arrow Flight](ferrosa-flight/README.md) | `127.0.0.1:8815` | Arrow record batches over gRPC | `[flight] bind`, requires the `flight` build feature |

The web console and readiness endpoint use `[web] bind` on port `9090`.
Keep the internode port separate from client traffic.

### How the data models fit together

- **CQL** supports native protocol versions 3, 4 and 5. Design around partition
  keys and clustering order. For vector search, choose one similarity function
  per indexed column for `ANN OF` queries. Float vector indexes support
  Euclidean distance, cosine similarity and dot product.
- **SQL** uses the [SQL engine](ferrosa-sql/README.md) and shares row encoding
  with CQL. Both simple queries and Parse/Bind/Execute are supported. The
  default schema maps to the `public` keyspace. **SQL scans read local
  replicas.** For a complete scan, the connected node must hold every
  partition being scanned. Check replication for custom keyspaces and after
  topology changes. Test your ORM's catalog queries, types and extensions
  individually.
- **Property graphs** use a keyspace with vertex and edge tables plus a
  managed adjacency index. Bolt and Graph HTTP both accept Cypher. Use a
  direct Bolt connection. Graph HTTP takes a JSON object with `keyspace`,
  `query` and optional `params`. Check [Cypher coverage](ferrosa-graph/README.md)
  for supported traversal patterns and indexing behavior before importing a
  Neo4j workload.
- **RDF** stores triples separately from property graphs. SPARQL uses the
  `rdf` keyspace by default. Set `X-Keyspace` to select another one. Send
  queries to `/sparql` and updates to `/sparql/update`. The endpoint supports
  SPARQL 1.2 JSON results for supported queries. Full SPARQL 1.2 conformance
  remains incomplete. For example, `LOAD` is unsupported.
- **Flight** takes a CQL command in a Flight ticket or descriptor. For reads,
  a CQL `SELECT` produces Arrow record batches. Use the Flight handshake to
  obtain a bearer token. Check [type mappings](ferrosa-flight/README.md)
  before choosing an export format.

## Run a local node

The installer supports macOS and Linux. It installs binaries under
`~/.ferrosa/bin/` and configuration under `~/.ferrosa/config/`.

```bash
curl -fsSL https://www.ferrosa.ai/install.sh | bash
```

To build from source, use the [pinned Rust toolchain](rust-toolchain.toml).
Run these commands from the repository root with the default ports available.
If you already have an installation, copy the example file and set a fresh
`[storage] data_dir` before starting the node. For a new data directory,
set `FERROSA_SEED_ADMIN_PASSWORD` in the server environment to choose the
initial password for `ferrosa_admin`. This does not reset an existing role.

```bash
cargo build --release -p ferrosa --bin ferrosa
FERROSA_CONFIG="$PWD/config/ferrosa.example.toml" ./target/release/ferrosa
```

Add `--features flight` to the build command to include Arrow Flight.
The [example configuration](config/ferrosa.example.toml) starts a local node
with data under `~/.ferrosa/data`. Copy the file before changing paths or
listener addresses. Graph and SPARQL are enabled by default. Use
`[graph] enabled = false` or `[sparql] enabled = false` to disable them.

**Keep development nodes on loopback.** Development mode can seed roles with
well-known passwords. Before exposing a node, configure unique credentials,
TLS for clients and peers, and network access controls. The example file
documents the startup checks for `FERROSA_MODE=production`.

### Check the connection

From a second terminal, check that the node reports `ready: true` and then
run a small query through the interface your application uses. These commands
assume a local development node. Substitute your login role and use the
password prompt.

```bash
curl -fsS http://127.0.0.1:9090/readyz
export FERROSA_USER=ferrosa_admin

cqlsh 127.0.0.1 9042 -u "$FERROSA_USER" -e 'SELECT release_version FROM system.local;'
psql -X -h 127.0.0.1 -p 5432 -U "$FERROSA_USER" -d postgres -c 'SELECT 1 AS ok;'
cypher-shell -a bolt://127.0.0.1:7687 -u "$FERROSA_USER" -d public 'RETURN 1 AS ok'
```

To try the HTTP endpoints with the same role, use HTTP Basic authentication.
The graph query returns a constant and the RDF query checks whether the
dataset contains any triples. A successful `false` result is normal on an
empty dataset.

```bash
curl -fsS -u "$FERROSA_USER" http://127.0.0.1:7474/graph/query \
  -H 'Content-Type: application/json' \
  -d '{"keyspace":"public","query":"RETURN 1 AS ok"}'

curl -fsS -u "$FERROSA_USER" -G http://127.0.0.1:8080/sparql \
  -H 'Accept: application/sparql-results+json' \
  --data-urlencode 'query=ASK { ?s ?p ?o }'
```

### Write once and read through three clients

On a disposable node, create a new table and insert one row in `cqlsh`.

```cql
CREATE TABLE public.readme_probe (id int PRIMARY KEY, value text);
INSERT INTO public.readme_probe (id, value) VALUES (1, 'readme');
```

Run this query in both `cqlsh` and `psql` against that node. Each should
return the row `1, readme`.

```sql
SELECT id, value FROM public.readme_probe WHERE id = 1;
```

With Flight enabled, send the same query as a UTF-8 `DoGet` ticket. The
first record batch should contain `id = 1` and `value = 'readme'`. The
handshake accepts the username and password separated by a zero byte.
Pass the returned token as `authorization: Bearer <token>` on the request.
Use a stored table for this check. The CQL virtual table `system.local`
is unavailable through Flight.

After checking the results, remove the example table in `cqlsh` if you
created it for this exercise.

```cql
DROP TABLE public.readme_probe;
```

## Architecture

```mermaid
flowchart TD
    C[Cassandra drivers] --> CQL[CQL]
    F[Arrow Flight] --> CQL
    P[PostgreSQL clients] --> SQL[SQL engine]
    B[Bolt and Graph HTTP] --> G[Cypher engine]
    R[SPARQL HTTP] --> RDF[RDF engine]
    SQL --> S[Storage engine]
    CQL --> S
    G --> S
    RDF --> S
    S --> L[Local commit log and memtables]
    L --> T[Local SSTables]
    T -.-> O[Optional S3 storage]
```

The diagram shows how each interface reaches storage. Clustered nodes also
exchange replica requests over the [internode protocol](ferrosa-net/README.md).
Raft coordinates schema and topology changes. A client connecting through
one listener should use that listener's transaction and consistency rules.
Do not assume that requests sent through different protocols participate
in a single transaction.

### Storage and recovery

The example configuration uses **local disk only**. The
[storage engine](ferrosa-storage/README.md) records mutations in a commit
log, serves recent writes from memtables and flushes immutable SSTables.
Compaction merges [SSTables](ferrosa-sstable/README.md) in the background. Reads reconcile in-memory and
persisted versions, including deletions.

In a [cluster](ferrosa-cluster/README.md), replication determines which
nodes own the data. For CQL, the requested consistency level determines how
many replica responses a write needs. A single-node installation has no
second replica to take over after disk loss.

S3-compatible storage is optional. When enabled, uploads happen
asynchronously. A successful write can precede the upload of its log segment
or SSTable. Keep local storage persistent and test recovery from the loss of
a node and from backups before relying on a recovery target.

### What to validate before deployment

1. Run your driver's schema discovery, migrations and representative queries.
   Check returned types, sort order, page boundaries and error codes.
2. Exercise node loss and recovery at your intended replication and consistency
   settings. Verify a restore against known data.
3. Measure sustained load through flushes and compaction. Record the build,
   hardware, dataset, client concurrency, error rate and tail latency alongside
   throughput. See [Profiling](#profiling) for capture instructions.

## Community and support

Join the [Ferrosa Discord](https://discord.gg/BTpKMp9HRM) to discuss deployments
and report issues. Include the server revision, client version, protocol and
a minimal reproduction. Remove credentials and private data before sharing logs.

## Testing

```bash
cargo test                        # Workspace tests
cargo test -p ferrosa-storage     # Single crate
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

## Profiling

See [PROFILE.md](PROFILE.md) for optimized profiling builds, runtime allocator
settings, CPU profiling, and how to test or tune a profiling image.

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for the development
workflow, hygiene checklist, and what we accept. By contributing, you agree to the
[Code of Conduct](CODE_OF_CONDUCT.md).

Security issues should be reported privately — see [SECURITY.md](SECURITY.md).

## License

Ferrosa is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) and
[NOTICE](NOTICE) for details.

Copyright 2026 Ferrosa, Inc.

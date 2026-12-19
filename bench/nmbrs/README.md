---
title: "Protocol checks with nmbrs"
executive_summary:
  purpose: >-
    The nmbrs checks compare server replies with recorded protocol cases.
  critical_items:
    - >-
      Missing cycles invalidate a comparison.
---

# Protocol checks with nmbrs

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Where the expected reply comes from

A protocol comparison is only useful if every expected operation ran. If a
client silently skips one cycle, all the remaining replies can match. The
[gate](gate.py) checks coverage as well as values.

```mermaid
flowchart LR
    N0["Fixture"] --> N1["Isolated node"] --> N2["Observed reply"]
    N3["Expected reply"] --> N4["Comparison"]
    N2 --> N4
```

Trace one case from [fixtures](fixtures.json) to [expected
output](expected.json) and check the revision of the server under test. For a
mismatch, keep the request, expected value and observed value together. That
gives the [protocol handler](../../ferrosa-cql/README.md) maintainer something
reproducible.

## Protocol checks in CI

The public [CI workflow](../../.github/workflows/ci.yml) runs **nmbrs protocol conformance** for pull requests, merge groups and pushes to main. It checks that the Linux release binary and the fixtures have the same Ferrosa revision, builds the pinned [nmbrs fork](https://github.com/ferrosadb/nmbrs), then starts one isolated node. Each operation and cycle must be present exactly once and match the reference. The job needs no cloud credentials or live reference databases.

## Local run

From the Ferrosa repository root, use Python 3.11 or later, a Rust toolchain and the normal Ferrosa build dependencies. The driver needs zlib and a C toolchain. The Linux build uses clang.

```sh
python3 -m venv target/nmbrs-venv
. target/nmbrs-venv/bin/activate
python -m pip install PyYAML==6.0.3
git clone --no-checkout https://github.com/ferrosadb/nmbrs.git target/nmbrs-source
git -C target/nmbrs-source checkout --detach ab0af885ea6fcbc4a51ee2d8c8969efde146df7b
(
  cd target/nmbrs-source
  RUSTFLAGS="-C force-frame-pointers=yes -C link-arg=-lz" cargo build --locked -p nmbrs --bin nmbrs
)
cargo build --locked -p ferrosa --bin ferrosa
```

Run the following with the virtual environment active. If you set `CARGO_TARGET_DIR`, substitute your actual binary paths.

```sh
(cd bench/nmbrs && python -m unittest -v test_gate)
python bench/nmbrs/gate.py \
  --ferrosa-bin target/debug/ferrosa \
  --nmbrs-bin target/nmbrs-source/target/debug/nmbrs \
  --offset 17500
```

Append `--protocols cql`, `--protocols pg`, `--protocols bolt` or `--protocols sparql` to select one protocol. Change the offset if local ports are busy. Each run creates a fresh temporary data directory and password and removes both on exit. Work from `bench/nmbrs` when adding a case.

## Add a case

1. Add a unique operation to a phase of the appropriate YAML under `workloads/`. Use the existing adapter request shape. For mutations add a follow-up read that checks their effect. Keep independent tests in separate reset scopes.
2. Run the same workload on the reference with concurrency one and write its JSONL result into `references/<protocol>.jsonl`. Keep setup and cycle order identical. The original recordings were made on 2026-12-15 using PostgreSQL 17 with pgvector, Neo4j 5, Oxigraph 0.4.11 and Cassandra 5.0. Review the query, response, and changes to other cycles. Never copy the candidate response into a reference.
3. For documented dialect differences use an independently reviewed assertion in `expected.json`, with an explicit reason. Do not turn an implementation error into an expected failure. Run `python3 manifest.py > fixtures.json` only after review. The manifest detects accidental fixture drift.
4. Run the new case with the affected protocol and then run all four. Check that the old reference cases still run. Keep real credentials, generated node directories and diagnostic logs out of git.

The comparison uses a fixed reference, not a live database on each PR. Refresh it when changing workload semantics or reference versions. This checks query behavior. It does not check throughput, durability under faults, distributed races or subscription delivery. A prior-phase setup error can explain many subsequent differences. The current comparison treats two query refusals as matching and does not verify identical error codes.

### Bolt order

The original Neo4j capture is retained unmodified. Two unordered projections compare the nested property keys and director names as multisets. Missing values, extra duplicates, other properties and ordered lists remain significant. For the movie round trip the workload now sorts the unwound titles before taking three rows. The existing capture returned Movies 01–03, also the first three titles in lexical order in this fixture. The original query sliced an unspecified traversal order first. Re-record that query against Neo4j on the next reference refresh.

### Protocol differences

The SPARQL update must report one insertion and one deletion. Its subsequent
readback is compared independently. The CQL schema inventory includes the
UCS table that the pinned Cassandra version refused to create. Ordinary SQL
and CQL IDs are compared, including generated serial IDs.

The CQL comparison checks the non-frozen UDT field update and the entire
row read back, including both address columns. There are no UDT exclusions.

## Search scale

[search_scale.py](search_scale.py) starts a disposable standalone node and
loads two million documents by default. Use the same pinned nmbrs binary
as the compatibility suite.

```sh
python3 bench/nmbrs/search_scale.py --ferrosa-bin target/debug/ferrosa --nmbrs-bin target/nmbrs-source/target/debug/nmbrs
```

The runner generates 25,000 documents at a time, sends 500 per bulk request
and checks each item's ID, sequence number and status. It verifies the
last document in each chunk, then checks the exact count, maximum and sum.
JSON lines report elapsed seconds and sampled server RSS in KiB. RSS includes
storage caches, memtables and compaction. Sampling can miss brief peaks.
Set `--max-rss-kib` for a measured host budget or `--batch` to vary request size.

CI uses `--rows 12000 --rewrite` to cross the former catalog limit and check
reindex, deletion, point-in-time isolation and index recreation. The larger
load runs separately from the PR gate.

## Elasticsearch v8 API inventory

The [nmbrs fork](https://github.com/ferrosadb/nmbrs/tree/ab0af885ea6fcbc4a51ee2d8c8969efde146df7b/workloads/elasticsearch)
pairs each operation in the [v8 OpenAPI document](https://www.elastic.co/docs/api/doc/elasticsearch/v8.json)
with a concrete request. Its reference came from a single Elasticsearch
8.19.0 node with security and ML disabled. The 540 operations span 422 paths.

| Reference result | Requests | Ferrosa matches |
| --- | ---: | ---: |
| Success | 134 | 76 |
| Validation, missing resources and disabled features | 369 | 369 |
| Deliberately invalid parameters on disruptive operations | 37 | 37 |

A match covers one request. Error matches establish rejection behavior.
They say nothing about successful use of a feature. The comparison checks
the HTTP status, response keys and selected values, including search results,
write counts and SQL rows. CAT arrays and text reports have type checks only.

Follow the setup above to build the pinned driver. Run from the Ferrosa root.

```sh
python bench/nmbrs/elastic_api.py --ferrosa-bin target/debug/ferrosa \
  --source target/nmbrs-source --nmbrs-bin target/nmbrs-source/target/debug/nmbrs \
  --report target/elastic-api.json
```

The [runner](elastic_api.py) starts a fresh loopback node and writes the
operation IDs and mismatch reasons to the report. CI publishes it as
`elastic-api`. The job fails on transport failures, server errors, missing
cycles or a change to the [58 known gaps](elastic_gaps.txt). Use `--strict`
to fail on every mismatch. After fixing a route, remove its ID from the gap
list and rerun the workload. The separate 78-case suite below must stay green.

### Query regressions

The [reference capture tools](elastic/README.md) verify that all three native YAML workloads match the recorded requests.
The same runner replays [138 queries](https://github.com/ferrosadb/nmbrs/blob/ab0af885ea6fcbc4a51ee2d8c8969efde146df7b/workloads/elasticsearch/README.md#query-regressions)
after 14 setup requests against a separate index. It compares each total,
the complete set of hit IDs including duplicates, and individual scores for
constant-score queries. A different tie order is allowed. Every regression
must pass. The API gap list applies only to the 540-operation inventory.
The CI artifact records differences under `behavior_failures`.

### Application workloads

The [124 example requests](https://github.com/ferrosadb/nmbrs/blob/ab0af885ea6fcbc4a51ee2d8c8969efde146df7b/workloads/elasticsearch/README.md#application-examples)
cover recipe search, public datasets, transactions, log analysis and dashboard
data. The runner checks each bulk item, document source, explicit hit order
and aggregation against Elasticsearch 8.19. The transaction history checks
that `track_total_hits: false` omits the total and preserves sorted results.
Time windows use fixed timestamps.
The report includes these differences in `behavior_failures`.

### Python client checks

[client_search.py](client_search.py) starts a disposable authenticated node.
Pass a directory containing the stock 8.19.0 client and its async dependencies,
then a separate directory containing the installed Ferrosa client wheel.
The distributions share the same import name. The harness starts separate
processes to avoid loading both versions into one interpreter.

```sh
python3 -B bench/nmbrs/client_search.py "$PWD" "$STOCK" "$FORK"
```

Both stock clients must reject the server identity after authentication.
The fork must preserve the anonymous 401 and pass the [document checks](search_contract.py).
Both sync and async clients also compare request counter deltas, verify real and missing pool names, check discovery and traverse 41 documents
in pages of seven while the current index changes. The synchronous check
holds 1, 16 and 32 simultaneous views and verifies that the next open
returns 429 at capacity.

[client_security.py](client_security.py) checks TLS trust, document
durability across restart, stale handles, principal isolation and role
revocation. Run from the repository root with OpenSSL on PATH and the
Cassandra Python driver installed. Use the same client directories as above.

```sh
PYTHONPATH="$FORK:$STOCK" python3 -B bench/nmbrs/client_security.py
```

## Search HTTP conformance

The [search workload](workloads/search_coverage.yaml) defines the first
HTTP contract for `ferrosa-search`. It runs 78 operations in order on a
single node. The [reference](references/search.jsonl) was recorded against
[Elasticsearch 8.17.0](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/rest-apis.html)
with one primary shard and no replicas.

| Area | What the suite checks |
| --- | --- |
| Index lifecycle | Create, inspect, extend and reject mappings, inspect field capabilities, add and remove an alias, delete the index |
| Documents | Create, replace, read, project fields, update, upsert, reject a stale write, delete and verify absence |
| Batch requests | Multi-get, multi-search and NDJSON bulk operations with per-item successes and conflicts |
| Search | Text analysis, matching, phrases, ranges, Boolean filters, query strings, ranking, sorting, highlighting, pagination and aggregations |

The [mock](mock_search.py) listens on a temporary loopback port. It checks
the method, path, query string, request body and payload type before returning
each recorded reply. CI runs this check without a database. A passing replay
verifies the driver and fixtures. Only a live run tests the server.

Run these commands from the repository root after building nmbrs and Ferrosa above.

```sh
# Offline replay
python bench/nmbrs/mock_search.py --nmbrs-bin target/nmbrs-source/target/debug/nmbrs

# Start an isolated Ferrosa node, compare all replies, then test restart and access
python bench/nmbrs/live_search.py --ferrosa-bin target/debug/ferrosa --nmbrs-bin target/nmbrs-source/target/debug/nmbrs

# Live comparison against a disposable, unauthenticated HTTP node on loopback
python bench/nmbrs/search.py --nmbrs-bin target/nmbrs-source/target/debug/nmbrs --port 9200
```

The standalone `search.py` run creates a random index and deletes it at the end. If interrupted,
check the printed index name before cleaning up. To capture a new baseline,
run the live command against Elasticsearch 8.17.0 with `--record /tmp/search.jsonl`.
Review the differences before replacing the reference and regenerating
`fixtures.json` with `python manifest.py > fixtures.json` from this directory.

The [comparator](search.py) checks every operation and cycle, exact HTTP
status, document values, hit order, error types and bulk item outcomes.
It allows timing, generated IDs, sequence numbers, numeric relevance scores
and error wording to vary. It checks that the server reports a version
without requiring a particular product identity.

The [authenticated CLI test](ctl_pair.py) starts a populated node with a
high UUID, allocates the replica ID through the admin API and checks that
the original node remains primary. It verifies an authenticated handoff
and manual recovery. Missing credentials, a wrong password and an open
development endpoint must all fail.

```sh
python bench/nmbrs/ctl_pair.py --ferrosa-bin target/debug/ferrosa --ctl-bin target/debug/ferrosa-ctl
```

Both cluster tests check every node’s listener ports before starting the
first process. The pair starts at offset 1200 and the upgrade at 2200.
If any port is occupied, the runner checks the next block below 32768,
where Linux’s default ephemeral range begins. An explicit `--offset` stays fixed.

The [upgrade test](cluster_search.py) starts with one document on a single
node. It adds a read replica, checks primary-only writes, then adds a third
node. Two coordinators race to replace the same version. Exactly one must
succeed. It repeats the race through one coordinator and reads the winner
from another replica. The test repeats all 78 operations, changing only the expected node
count. It then stops the Raft leader, checks a write after the next election
and verifies that one remaining node cannot commit.

```sh
python bench/nmbrs/cluster_search.py --ferrosa-bin target/debug/ferrosa --nmbrs-bin target/nmbrs-source/target/debug/nmbrs
python bench/nmbrs/cluster_search.py --promotion --ferrosa-bin target/debug/ferrosa --nmbrs-bin target/nmbrs-source/target/debug/nmbrs
```

The second run stops the primary and checks that the follower stays read-only.
It restarts the survivor to clear the old connection before manual promotion.
A write with `ALL` must still fail. An explicit `ONE` can succeed.

For the six-node test, install `cassandra-driver` in the test environment.
The driver creates the search keyspace with three replicas in each data
center. The test races conditional writes from both sites, checks the
winner on all six nodes and compares the local and global quorum sizes.

```sh
python bench/nmbrs/cluster_search.py --multi-dc --ferrosa-bin target/debug/ferrosa --nmbrs-bin target/nmbrs-source/target/debug/nmbrs
```

The [live test](live_search.py) also checks Basic authentication and the default-off configuration. TLS,
client product checks, distributed ranking, scrolling, snapshots and
cluster administration remain outside this suite. Ferrosa's
[graph HTTP router](../../ferrosa-graph/src/http.rs) shows how the server
currently handles Axum routing, Basic authentication and TLS.

## Local dashboard and retained results

Start the native service with `nmbrs web --bind 127.0.0.1 --port 8080` and open
[the dashboard](http://127.0.0.1:8080/) before starting the gate. Add
`--dashboard 8080 --results target/protocol-run-01` to the gate command.
Use a new results directory for each run. The standalone dashboard has no
history. Open the saved index.html after the run, or use `--results` alone
to skip the web service. Only loopback metrics are sent.

For the conformance gate, Total Cycles counts recorded answers as phases
finish. Errors counts comparison mismatches after each protocol finishes.
Expected query refusals can pass. P99 is the latest available phase interval
from cycles_responsetime. The one-second rate reflects phase completion
bursts and includes process startup. Do not use it to compare capacity.

## Load testing

These workloads reset benchmark data. The local mode creates an isolated
node and stops it on exit. Run from the Ferrosa root with the binaries built
above. Raw results contain logs and metrics databases. Serve only the separate
review directory.

```sh
python bench/nmbrs/load_test.py \
  --ferrosa-bin target/debug/ferrosa \
  --nmbrs-bin target/nmbrs-source/target/debug/nmbrs \
  --rows 24 --concurrency 4 --cycles 100 --nmbrs-source target/nmbrs-source \
  --out target/load-private/run01
python bench/nmbrs/review_load.py target/load-private/run01 target/load-review/run01
python -m http.server 8789 --bind 127.0.0.1 --directory target/load-review
```

Select workloads with `--cases keyvalue iot pg_vector_knn benchrow_graph sparql_benchrow`.
The fixed-cycle example checks for 100 main-phase cycles in each workload.
The pinned nmbrs source supplies the SPARQL driver template. Omit `--cycles`
and use `--seconds 600 --iot-cycles 10000000` for a sustained trial.
Record actual phase durations. The time estimator extrapolates from the first
chunk and can substantially overshoot on slow or changing workloads. Use
`--main-chunk` to specify its initial size. Prefer fixed work when comparing
two binaries. Use `--reps` for repetitions. A repeated run on the same server can reuse warm
state. IoT is cycle-bounded. The time-bounded workloads can finish later than
requested while chunks and in-flight requests drain. Use observed duration.
The PostgreSQL vector workload verifies keyed values by zero L2 distance.
It does not cover direct vector equality or text casts.

The remote client option replaces `--ferrosa-bin` with
`--disposable-lab /path/to/private.json`. It requires a dedicated, already
provisioned lab and private connectivity from the load client. It never
creates or destroys infrastructure. Set `environment` to `ferrosa-lab`,
`dedicated` to true, `host` to the lab endpoint, `ports` to an object with
cql, pg, bolt and sparql port numbers, `rf` to the desired CQL replication
factor, `password_file` to the client-side admin password file and
`server_sha256` to the independently verified deployed binary digest.
Use fresh benchmark keyspaces for each topology. Check cluster readiness,
replica placement, schema support and hardware separately. A single
standalone smoke run cannot establish replicated feature support.

### Loading an LDBC snapshot over Bolt

Generate bounded YAML batches with the nmbrs reference benchmark loader.
On a fresh Ferrosa instance create an empty CQL keyspace (for example
`ldbc`) with replication appropriate to the cluster. Pass `database=ldbc`
on **every** Bolt command, including readbacks. Run the numbered YAML files
in lexical order, with concurrency one. Stop on the first error or failed
row check. A successful connection alone does not establish that endpoints
were found. Each batch filters its returned count against its source row
count and requires a result row. After loading, compare counts by label
against the original snapshot, counting posts and comments once each in
the Message total. This checks import behavior only and does not establish
full query compatibility or an audited benchmark result.

## Paired load experiments

Use the pinned nmbrs build above. For a local smoke test, put two arms in
`/tmp/arms.json`. Use the same binary to isolate a codec change, or the same
codec to isolate a binary change. Supported codecs are lz4, zstd and none.

```json
{
  "A": {"binary": "target/release/ferrosa", "codec": "lz4"},
  "B": {"binary": "target/release/ferrosa", "codec": "zstd"}
}
```

Run from the repository root with a new output directory.

```sh
python3 bench/nmbrs/ab.py --arms /tmp/arms.json --out target/ab-run \
  --nmbrs-bin target/nmbrs-source/target/debug/nmbrs \
  --nmbrs-source target/nmbrs-source --rows 24 --cycles 100 --reps 1 \
  --queries 2 --k 5 --dims 768 --concurrency 4 --flush-bytes 8192
```

This deliberately small flush threshold exercises the compression reader.
Omit it for representative runs. Use at least three repetitions, increase
cycles until measurement overhead is small, and compare identical hardware,
data, concurrency and replication. Order alternates AB, BA. Each local trial
gets a new node. Default cases cover CQL (keyvalue, iot), PostgreSQL
(pg_vector_knn), Bolt (benchrow_graph) and SPARQL (sparql_benchrow).
Select a subset with `--cases`. Graph HTTP is not a separate workload here.

For an existing dedicated lab, replace **both** local arms with objects of
the following form. List every database process. This example uses one node.

```json
{
  "environment": "ferrosa-lab", "dedicated": true,
  "host": "db-a", "ports": {"pg": 5432, "cql": 9042, "bolt": 7687, "sparql": 8080},
  "rf": 1, "server_sha256": "REPLACE_WITH_RUNNING_BINARY_SHA256",
  "password_file": "/private/a.pw", "codec": "lz4",
  "nodes": [{"ssh": "user@db-a", "pid": 1234, "data_dir": "/srv/ferrosa/data"}]
}
```

Use isolated test data. The driver writes schemas and records. Remote
deployments, resets, server compression settings and teardown are operator
controlled. Match initial state across arms and account for warm data on
repeated runs. SSH needs noninteractive access, Python 3.11+, permission to
read the data directory and /proc/PID/exe, and Linux perf access for counters.
The runner checks the running executable digest before load.

Read index.html and summary.json in the output directory. Keep the raw
artifacts private. Inspect run.json and the host samples for hardware flags,
binary identities and counter availability. Capability flags alone cannot
establish which instructions a process executed.

* Hardware events cover database processes during the main invocation.
  Per-operation values sum across servers and divide by completed operations.
  Startup overhead can dominate short windows. Missing events, excessive
  multiplexing or window mismatch produce nulls. Use
  `--events cycles instructions --require-counters` to reject incomplete runs.
* Compression is logical Data.db bytes divided by stored bytes across newly
  observed SSTables, including setup. It excludes WAL and index costs. No
  flush can leave the ratio unavailable. Use `--require-compression` to require
  observations on every host. Concurrent compaction can change this sample.
* Before mixed vector load, recall@k compares L2 and cosine results with an
  independent exhaustive search of the ramp corpus. Inspect neighbor IDs and
  set `--min-recall` (default 0.95). Correct neighbors alone do not prove index use.

### Linux CPU and storage cost

The collector samples /proc/PID/stat and /proc/PID/io at the two boundaries
of the main invocation. These counters work independently of perf. CPU µs/op
sums user and system time across the database processes and divides by the
completed operation count. It includes background threads. It is unavailable
if any process accrues fewer than 100 clock ticks. Increase the cycle count
for short workloads. Hardware cycles/op remains a separate measurement.

Storage read and write bytes/op are kernel process accounting deltas. They
include background activity and can reflect buffered writes charged before
writeback. Use device statistics separately for physical IOPS. Missing or
decreasing counters are unavailable. Process and perf windows each have
their own 5% duration check. Raw host samples record both durations.

---

Previous · [Why the builder matters on an older host](../../.github/images/README.md)

Next · [Reading an upstream example as a test](../../cassandra/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

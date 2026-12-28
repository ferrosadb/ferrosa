---
title: "ferrosa-jepsen"
executive_summary:
  purpose: >-
    The fault harness records operations and checks what clients could observe
    during failures.
  critical_items:
    - >-
      An uncertain commit must remain uncertain in the history.
---

# ferrosa-jepsen

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## What happened while a node was unreachable?

A commit timeout leaves the transfer’s outcome unknown. Recording it as
a failure can make a later read of the transferred funds look inconsistent.

```mermaid
flowchart LR
    N0["Concurrent clients"] --> N1["History"] --> N2["Checker"]
    N3["Fault schedule"] --> N4["Cluster"] --> N1
```

The [orchestrator](src/orchestrator.rs) runs a workload and a fault schedule.
[History recording](src/history.rs) captures client observations for the
[checkers](src/checker/). The [list-append checker](elle-checker/README.md)
uses unique values to reconstruct transaction order. To reproduce a specific
ordering without running a cluster, use the [simulator](../ferrosa-sim/README.md).

### What a verdict covers

`setup` runs before the history begins and is not recorded in it. A workload that seeds its
rows declares the value in `Workload::initial_register_value`, and the register check starts
from it. Judged from "never written", a correct first read of the seed is a violation.

The checkers accept an operation that errored in any state. Each result therefore carries
`operation_errors`, the count and the first message; a run in which every operation failed is
a setup failure, and the smoke test allows none on a healthy cluster. A Docker cluster that
cannot be started fails the run.

The nodes of `tests/docker/jepsen-cluster.yml` declare `FERROSA_EXPECTED_CLUSTER_SIZE`. They
refuse CQL until all three voters are in, so a completed CQL handshake means the cluster has
formed. An undeclared node serves clients alone as soon as it boots.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-sim](../ferrosa-sim/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## CLI

```bash
ferrosa-jepsen run --tier smoke                 # run a tier
ferrosa-jepsen run --tier multi-dc --output json
ferrosa-jepsen tier-endurance-sim --smoke       # sim endurance (<1s)
ferrosa-jepsen report list                       # (report subcommands are stubs)
```

## Tests

- **244** in-crate unit tests (checker correctness, registries, config
  resolution, the endurance-sim smoke + tri-DC headline runs, etc.) — these run
  under default `cargo test -p ferrosa-jepsen`.
- **64** integration test functions across `tests/`. The live-infra ones
  (Docker mini-Jepsen, smoke tier, topology invariants, nemesis correctness)
  are gated behind the `live-infra-tests` feature and `panic!` with setup
  instructions when their `FERROSA_TEST_*` prerequisite is absent —
  `live_infra_contract.rs` pins that contract. Zero `#[ignore]`.
  The `jepsen-docker-tests` job of `nightly-slow-tests.yml` runs the ones that
  need a Docker cluster started from `tests/docker/`.

The scheduled T3 workflow additionally opens every host-mapped CQL socket and
requires a native-protocol v4 `OPTIONS` → `SUPPORTED` exchange before starting
a workload. It then probes every node through its distinct HTTP port: each
process must report its configured host ID and `mode=cluster`, and every
`/api/cluster/ring` view must contain exactly the three `Normal` members
expected for its DC. The identity check deliberately does not use `cqlsh`,
whose topology-aware driver can execute a query on a peer instead of the
contact endpoint, or require schema UUID agreement before the workload has
created any schema.

PostgreSQL strict-serializability workload (external cluster):

```bash
# CQL nodes create the backing table used by the PostgreSQL transaction test.
export FERROSA_TEST_CQL_URLS='127.0.0.1:29042;127.0.0.1:29043;127.0.0.1:29044'

# Start the bundled cluster once (all three nodes use the one built image):
docker compose -f tests/docker/jepsen-cluster.yml build node1
docker compose -f tests/docker/jepsen-cluster.yml up -d --no-build

# Use a disposable test cluster and a SCRAM-enabled CQL role visible to all
# nodes. For the compose cluster below, create the test-only role with:
docker run --rm --network host cassandra:5.0 cqlsh 127.0.0.1 29042 \
  -e "CREATE ROLE ferrosa_pg_jepsen WITH PASSWORD = 'ferrosa-jepsen-test' AND LOGIN = true AND SUPERUSER = true;"

FERROSA_TEST_POSTGRES_URLS='postgresql://ferrosa_pg_jepsen:ferrosa-jepsen-test@127.0.0.1:29052/postgres;postgresql://ferrosa_pg_jepsen:ferrosa-jepsen-test@127.0.0.1:29053/postgres;postgresql://ferrosa_pg_jepsen:ferrosa-jepsen-test@127.0.0.1:29054/postgres' \
  cargo test -p ferrosa-jepsen --features postgres-jepsen \
  --test postgres_strict_serializable -- --nocapture
```

The test creates a backing table through CQL because PostgreSQL DDL is not part
of the gateway's supported SQL surface. Native PostgreSQL sessions then run
concurrent explicit `SERIALIZABLE` transactions for two-row transfers, a
read/modify/write register, exact primary-key reads of two doctor rows plus one
known absent phantom key, and a synchronized two-row write-skew invariant. This
fixed workload does not check general SQL range predicates. Each
transaction records its invocation/completion interval and observed
reads/writes. The bounded checker
requires a serial order that reproduces those observations and preserves
real-time order. Normal runs also wait for every supplied node to expose the
same final state. At least three reachable PostgreSQL URLs using the same
CQL-backed role are required. The test fails loudly when the feature is enabled
without its cluster variables.

### Serialization refusals are retried, paced, and recorded

A `SERIALIZABLE` client MUST retry a serialization refusal. The engine refuses a
commit whose read set went stale under a conflicting commit and reports it as
SQLSTATE `40001`; the engine log names the class (`finalizing it as a no-write` /
`PostgreSQL MVCC snapshot is stale`). A refusal applies NOTHING, so the only
correct response is to run the transaction again under a new instant.

Every operation kind the workload invokes — the two-row transfer, the register
read/modify/write, the exact-key predicate read, the phantom insert and the
write-skew pair — goes through ONE retry policy (`retry_serializable_transactions`)
bounded by `SERIALIZATION_RETRIES` (8, unchanged). Routing only the transfer and
write-skew paths through it once meant a refused register RMW was recorded as a
lost update: the history held exactly one record per invocation while 1–9 of the
10 attempts were refused, silently abandoning most of the register's and
predicate's work. Every attempt is now recorded (`record_attempts`), refusals
included, and the history-length assertion is reconciled against the
per-operation-kind retry counts (`expected_history_length(OperationRetryCounts)`),
so "every invoked operation has a recorded completion" holds however many
retries it needed.

A retry that re-enters in the same instant is not a retry. Because a refusal
changes no state, an immediate retry re-reads exactly what lost, re-enters the
same conflict window and loses again until the budget is spent — the measured
shape of the `native write-skew workload must commit at least one doctor update`
progress assertion (13, 7 and 7 consecutive refusals in three recorded runs,
against the usual one). Retries are therefore paced with bounded exponential
backoff (`RETRY_BASE_DELAY` 10 ms, `RETRY_MAX_DELAY` 160 ms, five-step cap) and
jitter drawn from the refused attempt's OWN invocation sequence, which differs
between writers and between attempts: the retry lands in a different conflict
window instead of replaying the schedule that lost. The pacing bounds WHEN a
retry is issued, never how many — the retry budget and every timeout are
unchanged.

The teardown `DROP TABLE` travels the cluster's Raft log, so with a replica
paused it can be refused in the driver's not-applied class (`Unavailable`,
0x1000). That class, and only that class, is re-issued by `drop_workload_table`,
again under `SERIALIZATION_RETRIES` and the same pacing. A bad query and the
driver's own client timeout are reported where they stand: a `RequestTimeout`
outcome is UNKNOWN, which is exactly why it is not retryable and is never
re-issued. The bounded DDL proposal in `ferrosa-cluster` is what turns a stuck
leader into this retryable class instead of a 30 s hang — see its specs.

The `postgres-jepsen-fault` job in `.github/workflows/ci.yml` runs this history
against the bundled three-node cluster while pausing node 3. It reuses the node
image built earlier in CI and coordinates the pause through marker files. The
actors connect only to nodes 1 and 2 during the pause. The history checker and
final-state convergence check cover the active quorum; the resumed node's
Accord catch-up is a separate recovery property and is not part of this gate.
This schedule does not claim network-partition, process-crash, ambiguous-commit,
or cross-protocol CQL/PostgreSQL serializability coverage.

Local live-infra form:

```bash
FERROSA_TEST_CONTAINERS=1 cargo test -p ferrosa-jepsen \
  --features live-infra-tests --test docker_mini_jepsen -- --nocapture
```

### Write-deadline probe

`examples/lwt_deadline_probe.rs` checks `USING DEADLINE` through the Rust driver
against a running cluster: every reply of 720 racing conditional batches is
compared with the rows all three nodes hold. `scripts/lwt-deadline-cluster.sh`
starts the cluster, stalls a write past its deadline, and removes everything.
The seeded protocol schedules (skewed clocks, loss, duplication, a dead
coordinator) are in `ferrosa-cluster/src/accord/deadline_tests.rs`.

---

Previous · [Why a file has one more offset than expected](../ferrosa-sstable/tests/fixtures/cassandra_snappy/README.md)

Next · [Finding a cycle in observed transactions](elle-checker/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

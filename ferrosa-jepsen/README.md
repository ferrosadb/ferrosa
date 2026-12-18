# ferrosa-jepsen

> Jepsen-style distributed correctness harness for Ferrosa: generate
> concurrent workloads, inject faults (nemeses), record a history, and check
> it for linearizability and membership-invariant violations.

## What this crate is

`ferrosa-jepsen` is a **test-harness crate** (library + `ferrosa-jepsen` binary),
not part of the shipped database. It drives a real or simulated Ferrosa cluster
through workload + fault-injection combinations, records an operation history,
and runs correctness checkers over it. It is the home of the `tier-*` runs the
project uses as correctness evidence.

Nothing in the workspace depends on this crate — it is a leaf in the dependency
graph. It calls `ferrosa-sim` for the simulator-backed endurance path.

## What's implemented

- **Orchestrator** (`orchestrator.rs`) — the run loop: for each topology it
  provisions a cluster (Docker, see below), then iterates
  topology × concurrency × driver × nemesis × workload, runs each combination,
  records history, checks linearizability + workload invariants, and emits a
  `RunReport` (JSON + HTML).
- **Tiers / config** (`config.rs`) — `Tier` (`Smoke`, `Standard`, `Full`,
  `Endurance`, `MultiDc`), `Topology` (T1 3-node, T2 5-node, T3 3+3 dual-DC,
  T4 3+3+3 tri-DC), `Concurrency` (Low/Medium/High). Each tier resolves to a
  topology set, concurrency set, and run duration.
- **Workloads** (`workload/`) — `register` (single-value register),
  `bank` (conservation-of-money), 16 `lwt-*` LWT patterns, plus the Sprint 2
  membership/forwarding workloads `forward-probe`, `membership-churn`,
  `late-join-flood`, and the durability workload `set`. 22 workloads in the
  `phase1` registry.
- **`set` workload** (`workload/set.rs`, decisions D7–D9 of
  `specs/jepsen-evidence`) — inserts unique integers (`nonce << 32 | n`, so a
  run's values never collide with an earlier run's rows) into
  `jepsen.set (bucket int, v bigint, PRIMARY KEY (bucket, v))` across
  `SET_BUCKETS` partitions, at the profile's write level. Each INSERT is
  acknowledged, indeterminate (timeout or error after send — the default for any
  error not recognised), or a definite refusal (`Unavailable`, `Overloaded`,
  invalid/unauthorised, or a driver error raised before sending), recorded in the
  history. After the workload and nemesis end, `Workload::final_read` waits
  `FINAL_READ_SETTLE`, then pages every bucket at the profile's read level with a
  clustering-range query of `FINAL_READ_PAGE` rows, retrying a failing page up to
  `FINAL_READ_RETRIES` times with logged, doubling backoff. A bucket that still
  fails is a run failure (`setup_error` "final read failed: bucket N"), never a
  verdict. The verdict is the durability book's, combined with the history
  checkers'; the book summary is written to
  `<topology>-<nemesis>-set.book.json` beside the history. Parameters parse like
  the consistency profile: unset takes the default (16 buckets, 10 s, 1,000
  rows, 5 retries), unparseable is refused naming the variable.
- **Nemeses / fault injection** (`chaos/`) — `NemesisAction` trait
  (`inject`/`heal`). Network (partition halves/ring/one, slow, jitter, packet
  loss — via `iptables`/`tc` over SSH), process (kill minority/majority, pause),
  clock (skew small/large, strobe), disk (slow/fail), WAN/cross-DC (`wan_bridge`),
  and `composed` multi-fault nemeses. Registries: `phase1` (7), `phase2` (18),
  `full` (25+ incl. WAN + composed).
  On a Docker cluster, `kill-minority` and `partition-halves` act from the host
  (`docker kill`/`start`, `docker network disconnect`/`connect`), so the node
  image needs no extra tools. The other process, network, clock and disk faults
  still need SSH. A fault command that exits non-zero fails the run.
- **Checkers** (`checker/`):
  - **Linearizability** — a native Rust WGL-style backtracking checker
    (`check_linearizability`) with a single-value register model
    (read/write/CAS/serial-read), a 100k-node search bound, and minimal
    counterexamples. This is the checker that actually runs in unit tests and CI.
    It only applies to workloads whose history is a set of single-key register
    ops: a workload opts in/out via `Workload::register_linearizable()` (default
    `true`). Transactional workloads such as `bank` return `false` — their writes
    record transfer *deltas* and their reads are multi-key snapshots
    (`CurrentValues`), which a single-value register model cannot represent, so
    the orchestrator would otherwise false-report every conserved bank run as
    non-linearizable. Bank's safety is judged by conservation
    (`check_invariant`); strict serializability of the Accord path is a separate
    (Elle) check. Per-key linearizability is deliberately *not* asserted over the
    eventually-consistent base.
  - **Membership invariants** (`checker/membership.rs`) — structural checks
    I-06–I-10, I-13 over per-node membership snapshots.
  - **Knossos** (`checker/knossos.rs`) — shells out to Clojure/`lein`; only runs
    when a `jepsen_dir` *and* a written history file are both supplied.
  - **Elle** (`checker/elle.rs`) — `ElleChecker::check` runs the
    [`elle-checker`](elle-checker/) project (`lein run <history.edn>`) on an
    Elle-native EDN history. The verdict is the **exit code** alone: 0 valid,
    1 invalid or `:unknown`. Any other exit, a missing or unparseable
    `<history>.anomalies.edn`, or a `lein` that cannot start is a checker
    error, never a verdict. Anomaly types are the top-level keys of the
    anomalies file, in Elle's own spelling (`G0-realtime`, `G-single`); stdout
    is never read (`specs/jepsen-evidence` D3). The project directory comes
    from `ELLE_CHECKER_DIR` (unset → `ferrosa-jepsen/elle-checker`, relative to
    the repository root; blank → refused naming the variable). The checker
    still hard-codes Elle's `list-append` model, so a `rw-register` workload
    needs a checker change first (JE-7).
  - **Required checkers.** A workload declares that only the transactional
    checker can judge its history with `Workload::requires_transactional_checker()`
    (default `false`; no in-tree workload declares it yet) and exports that
    history with `Workload::elle_history_edn` (default: refuses). The
    orchestrator then writes `<combination>.edn` beside the JSONL history and
    runs Elle on it; Elle's verdict and anomaly types land in
    `CombinationResult::elle`. If the checker does not run or reaches no
    verdict, `AllCheckResults::all_passed` refuses the absent result and the
    orchestrator records a `setup_error`, so the combination — and the run's
    exit status — fails (D2). A setup failure is always counted as failed in
    `RunReport`, never as not tested.
  - **Running the Elle tests.** `checker::elle` and the orchestrator's
    transactional tests run the real checker and fail loudly without `lein`
    and a JDK 17+ (`brew install leiningen openjdk@17`, then `lein deps` in
    `elle-checker/`). The CI Jepsen smoke tier installs a checksum-pinned
    `lein` 2.11.2 for them.
  - **Durability book** (`checker/book.rs`) — four multisets kept as
    value→count maps: `attempted`, `acknowledged`, `indeterminate` (timed out or
    failed after send) and `recovered` (the final read). It derives
    `lost = acknowledged − recovered`, `unexpected = recovered − acknowledged`,
    `fabricated = unexpected − indeterminate` and
    `recovered_indeterminate = unexpected − fabricated`. Only `lost` and
    `fabricated` refute, each reported separately and never summed; a run with no
    acknowledged write is `NotTested("no acknowledged writes")`. Each Lean witness
    in `specs/lean4/Ferrosa/Testing/Histories.lean` has a test of the same name.
- **Drivers** (`driver/`) — `rust_driver` connects to a real cluster via the
  `scylla` driver (`phase1`, the only wired driver). Its single-coordinator
  policy first lets the workload session discover topology, selects a stable
  host ID from that same session's metadata, then remaps that session's
  execution profile to the selected coordinator. This preserves transaction
  affinity without handing a possibly absent node identity across sessions.
  `ContainerDriver` shells out to per-language Docker images
  (Python/Go/Node/Java/C#) — `phase2`, not used by the default tier resolution.
- **Cluster backends**:
  - **Docker Compose / external contacts** (`docker_provision.rs`) — the
    orchestrator provisions a 3-node cluster when `FERROSA_TEST_CONTAINERS` is
    set. A caller can instead provide `FERROSA_TEST_CLUSTER_NODES` (including
    six T3 endpoints); those endpoints are always dialed as a real CQL cluster
    and are never torn down by the driver. The multi-DC tier rejects a missing
    live cluster rather than silently using `MockCqlSession`. Uses
    `container_runtime()` (docker→podman). `FERROSA_NIGHTLY_IMAGE` names a node
    image to run as it is; without it compose builds one from the checkout.
  - **Firecracker** (`firecracker.rs`, `cluster.rs`) — microVM provisioning
    primitives exist but are **not wired** into the orchestrator/run path;
    `cluster.rs` is the only consumer and is itself unreferenced.
  - **Fly.io** (`flyio.rs`, `chaos/`) — machine-management primitives and a
    Fly-SSH nemesis transport for T3/T4. Set `FERROSA_JEPSEN_FLY_APP` plus
    ordered `FERROSA_JEPSEN_FLY_MACHINE_IDS` to execute WAN chaos on real Fly
    machines; the same WAN actions use `container_runtime exec` for the local
    T3 compose topology. In container mode the DC-partition nemesis targets each
    node's **WAN-network IP** (resolved via `container_runtime inspect`), not the
    host-mapped `localhost` CQL contacts — otherwise the injected `iptables`
    DROP rules would hit loopback and silently sever nothing.
- **Endurance sim** (`endurance_sim.rs`) — the **sim-equivalent endurance run**
  (W8.9, ADR-016). Drives `ferrosa_sim::multi_dc::DualDcBankSim` (voters +
  per-DC learners) over a 24-simulated-hour horizon with periodic rolling-window
  conservation + learner-divergence checks. This is the **headline acceptance
  gate** used when Fly.io is unavailable, and it runs under default `cargo test`.
- **History** (`history.rs`) — `Operation`/`Op`/`OpResult`, JSONL serialization,
  per-key filtering. **CLI** (`main.rs`) — `run`, `report`, `tier-endurance-sim`.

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
or cross-protocol CQL/PostgreSQL serializability coverage. Because the workload
now actually performs the operations it previously abandoned, it exercises the
engine harder than the runs that passed while dropping them, so a higher failure
rate on this test is the expected consequence of the fix, not a regression.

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

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-sim`** — `multi_dc::DualDcBankSim`, the deterministic dual-DC bank
  simulator that backs the sim-equivalent endurance run (`endurance_sim.rs`).

External: `tokio`, `scylla` (CQL driver), `russh` (SSH for fault injection),
`reqwest`, `clap`, `serde`/`serde_json`, `tracing`, `anyhow`.

**Called by** (crates that depend on this):

- **NONE** — this is a test-harness crate at the leaf of the dependency graph.

## Specs

- [Architecture overview](specs/overview.md) — module map, run pipeline, data flow
- [FMEA](specs/fmea.md) — live-cluster, driver-routing, and WAN-nemesis failure controls
- [Roadmap](specs/roadmap.md) — Now / Next / Later

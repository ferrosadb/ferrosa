---
title: "Test and development scripts"
executive_summary:
  purpose: >-
    These scripts prepare test environments and check CI assumptions.
  critical_items:
    - >-
      Use isolated test data and ports.
---

# Test and development scripts

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Which tests ran in CI

Before reproducing a cluster failure, check which tests the command selected and
which services it started. A test can compile with a feature enabled and still
skip its live assertions when the required environment is missing.

```mermaid
flowchart LR
    N0["Test selection"] --> N1["Environment"] --> N2["Cluster startup"] --> N3["Assertions"] --> N4["Cleanup"]
```

Read [the cluster wrapper](test-with-cluster.sh) alongside
[startup](test-cluster-up.sh) and [teardown](test-cluster-down.sh). Check ports
and data directories before starting anything. For an inexpensive first pass at
a suspected protocol difference, see the [fixture
checks](../bench/nmbrs/README.md).

## CI lane guards (`scripts/ci/`)

* `scripts/ci/guard-all-features-lane-live-infra.py` runs in CI (job
  `all-features-lane-live-infra`) and as the nightly fuzz job's first step. It
  scans every crate's `tests/*.rs` for the `live-infra-tests` gate and requires
  each `--all-features --workspace` lane (`.github/workflows/ci.yml`,
  `.github/workflows/nightly-fuzz.yml`, `scripts/pre-push-mirror-ci.sh`) to
  cover every such test — by `--skip` substring, `--exclude <crate>` or (nextest)
  `-E 'not binary(<target>)'`. A lane file that stops matching its parser is
  reported, not skipped. Tests: `tests/ci/test_guard_all_features_lane_live_infra.py`.
  Why: those tests panic without their prerequisites by policy, and the three
  hand-maintained skip lists drifted — nightly-fuzz was red for 18 days from one
  missing `--skip`.

## Policy: scripts never touch production data

Scripts here are **reference and test material**. They are never the supported
way to recover, repair or otherwise mutate a node's data directory. That path
belongs in the product (`ferrosa-ctl`), where it is tested, dry-run by default
and refuses a live node.

Why: on 2026-09-29 `recover-evicted-sstables.py` wrote eviction markers
straight into live node data directories. It and the evictor both wrote an
empty `<gen>.evicted` file, so afterwards nobody could tell a real eviction
from the script's own marking.

* `scripts/guard-no-python-data-writes.py` runs in CI (job
  `no-python-data-writes`). It fails when a tracked `scripts/**/*.py` declares a
  data-directory argument (`--data-dir`, `--data-root`, ...) and contains a
  mutating filesystem call. A deliberate exception carries
  `# data-dir-write-ok: <reason>` on the mutating line (or on the argument line
  to waive the file). It is a heuristic: it does not follow paths through
  variables, so review any new script that takes a data directory.
* The two current exceptions: `rf_evidence.py` (a test harness that owns the
  scratch `--data-root` it creates for throwaway nodes) and
  `recover-evicted-sstables.py` (unsupported, refuses to run without
  `--i-understand-this-is-unsupported`).

| Python script | Kind |
|---------------|------|
| `check-unbounded-reads.py` | Read-only CI lint over source files. |
| `inject-nightly-image.py` | Rewrites the Compose files named on its command line; takes no data dir. |
| `rf_evidence.py` | Test harness; starts throwaway nodes in a scratch `--data-root` it owns. |
| `recover-evicted-sstables.py` | UNSUPPORTED reference. Use `ferrosa-ctl sstable mark-evicted`. |

## Local cluster scripts

Scripts for bringing up a 3-node Ferrosa test cluster and running cluster-dependent tests.

## Quick Start

```bash
# Run all cluster tests (local Podman, ports 30042-30044)
scripts/test-with-cluster.sh

# Run all cluster tests in CI (Docker, default ports 9042-9044)
scripts/test-with-cluster.sh --ci
```

## Scripts

### Static I/O Audit

These read-only scanners create a review queue for redundant byte copies,
materialized streams, and filesystem/page-cache boundaries. They do not make a
performance claim; classify each result by its full production call path before
changing it.

```bash
scripts/audit-io-copy-candidates.sh
scripts/audit-page-cache-boundaries.sh
```

Add `--include-tests` when test and benchmark code is relevant, or pass a
different Ferrosa checkout path as the final argument.

### Production Compose overlay (TLS + auth)

`docker-compose.secure.yml` runs the 3-node `docker-compose.yml` stack with
`FERROSA_MODE=production`, auth on and TLS on every listener and internode.
It needs certificates, so:

```bash
scripts/gen-compose-test-certs.sh            # throwaway CA + node1..3 certs -> .compose-tls/ (gitignored)
scripts/secure-compose-smoke.sh              # up, HTTPS /readyz on all nodes, CQL over TLS, down
FERROSA_CONTAINER_RUNTIME=podman scripts/secure-compose-smoke.sh
```

`secure-compose-smoke.sh` does not build: the node image
(`FERROSA_SMOKE_IMAGE`, default `ferrosa-smoke:latest`) must exist and contain
`curl`. It checks that
plaintext HTTP and plaintext CQL are refused, runs one authenticated
`cqlsh --ssl` query validated against the test CA, and always tears down
(`FERROSA_SECURE_KEEP=1` keeps the cluster for debugging). CI runs it as the
`secure-compose` job (t_3422ae92). The certificates are for tests only.

### `test-cluster-up.sh` — Local (Podman)

Brings up a 3-node cluster via `podman compose` on ports **30042–30044** (CQL) and
**30000/30001** (RustFS S3). Uses project name `ferrosa-test-w1` so containers are
isolated from the live ferrosa-memory cluster.

```bash
# Bring up, wait for healthy, print env vars, tear down on Ctrl-C
scripts/test-cluster-up.sh

# Bring up and keep running (no auto-teardown)
scripts/test-cluster-up.sh --keep

# Source the env vars into your shell
source <(scripts/test-cluster-up.sh --keep)
```

### `lwt-deadline-cluster.sh` — `USING DEADLINE` on a real cluster

Starts three nodes from a binary you built, in their own podman network with no
host ports, and runs `ferrosa-jepsen/examples/lwt_deadline_probe.rs` against
them through the Rust driver: prepared statements, batches, racing writers whose
deadlines land around the write, and a write stalled past its deadline by paused
replicas. With `OLD_IMAGE` it also checks that a cluster with an older node
refuses a deadline. It removes everything it started.

### `test-cluster-up-ci.sh` — CI (Docker)

Brings up a 3-node cluster via `docker compose` on the default ports (**9042–9044**).
CI runners are ephemeral and isolated, so no port offset is needed.

```bash
# Bring up and capture the env var
export FERROSA_TEST_CLUSTER_NODES=$(scripts/test-cluster-up-ci.sh | grep FERROSA | cut -d= -f2-)
```

### `test-cluster-down.sh` — Tear Down

Tears down the test cluster. Detects Podman or Docker automatically.

```bash
scripts/test-cluster-down.sh        # local Podman
scripts/test-cluster-down.sh --ci   # CI Docker
```

### `test-with-cluster.sh` — End-to-End Wrapper

Brings up the cluster, runs `cargo test -- --ignored`, tears down.

```bash
scripts/test-with-cluster.sh              # Podman
scripts/test-with-cluster.sh --ci         # Docker
scripts/test-with-cluster.sh -- --test-threads=1  # extra cargo flags
```

## Port Ranges

| Cluster | Purpose | Port Range |
|---------|---------|------------|
| Local Podman test (ferrosa-test-w1) | Test cluster | 30000–30099 |
| CI Docker (ferrosa-test-ci) | Test cluster | 9000–9044 |
| Live fmem cluster | DO NOT TOUCH | 19000–19092, 17000–18200 |

The Podman override file `tests/docker-compose.cluster.podman.yml` remaps ports to
the 30000–30099 range when used alongside `tests/docker-compose.cluster.yml`.

## Running Cluster Tests Manually

```bash
# 1. Start the cluster
scripts/test-cluster-up.sh --keep &
export FERROSA_TEST_CLUSTER_NODES=127.0.0.1:30042,127.0.0.1:30043,127.0.0.1:30044

# 2. Run the ignored tests
cargo test -p ferrosa-cluster -- --ignored

# 3. Tear down
scripts/test-cluster-down.sh
```

## Compose Files

| File | Purpose |
|------|---------|
| `tests/docker-compose.cluster.yml` | Base cluster definition (trio/quint profiles) |
| `tests/docker-compose.cluster.podman.yml` | Port overrides for local Podman (30000–30099) |
| `tests/cluster/docker-compose.cql-integration.yml` | CQL integration tests |

---

Previous · [Separating fast writes from correct reads](../ferrosa-loadgen/README.md)

Next · [Why the builder matters on an older host](../.github/images/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

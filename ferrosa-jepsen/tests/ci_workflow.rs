// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Sprint 2 W2.13 — CI workflow assertions.
//!
//! Pins the existence and shape of the `jepsen-smoke` CI job so a future
//! refactor of `.github/workflows/ci.yml` doesn't accidentally drop the
//! Jepsen smoke run. We don't validate the YAML syntax (that's CI's job)
//! — we just assert the keywords are present.

mod support;

use std::path::PathBuf;

use support::repo_root;

fn ci_yaml_path() -> PathBuf {
    repo_root().join(".github/workflows/ci.yml")
}

fn multi_dc_nightly_yaml_path() -> PathBuf {
    repo_root().join(".github/workflows/jepsen-multi-dc-nightly.yml")
}

fn postgres_jepsen_compose_path() -> PathBuf {
    repo_root().join("ferrosa-jepsen/tests/docker/jepsen-cluster.yml")
}

fn step_body<'a>(yaml: &'a str, step_name: &str) -> &'a str {
    let marker = format!("- name: {step_name}");
    let start = yaml
        .find(&marker)
        .unwrap_or_else(|| panic!("workflow step `{step_name}` not found"));
    let rest = &yaml[start..];
    let end = rest.find("\n      - name:").unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn jepsen_smoke_job_exists_in_ci_yaml() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));

    assert!(
        yaml.contains("jepsen-smoke"),
        ".github/workflows/ci.yml must define a `jepsen-smoke` job (Sprint 2 W2.13). \
         Without it, every PR would still skip ferrosa-jepsen and the structural-invariant \
         check could regress unnoticed."
    );

    // The job must run with FERROSA_TEST_CONTAINERS=1 so the Docker-backed
    // path is exercised. The test_policy in CLAUDE.md panics for missing
    // infra, which prevents accidental green runs without the env var.
    assert!(
        yaml.contains("FERROSA_TEST_CONTAINERS"),
        "jepsen-smoke job must export FERROSA_TEST_CONTAINERS=1 so ferrosa-jepsen \
         tests panic loudly instead of silently no-oping"
    );
}

/// JE-2: the smoke tier runs the Elle checker tests (`checker::elle`, the orchestrator's
/// transactional path), which drive the real elle-checker under `lein` and panic without it.
/// The job must install a pinned, checksum-verified `lein` and prefetch the checker's deps
/// BEFORE the test step, or every PR goes red on missing setup rather than on a verdict.
#[test]
fn the_smoke_tier_installs_a_checksum_verified_lein_before_its_tests() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));

    let install_step = "Install Leiningen (pinned, checksum-verified) and prefetch Elle deps";
    let install = step_body(&yaml, install_step);
    for needle in [
        "LEIN_VERSION: \"2.11.2\"",
        "LEIN_SHA256:",
        "sha256sum -c",
        "lein deps",
    ] {
        assert!(
            install.contains(needle),
            "the lein install step must contain `{needle}`:\n{install}"
        );
    }
    let install_at = yaml.find(&format!("- name: {install_step}")).unwrap();
    let tests_at = yaml
        .find("- name: Run Jepsen smoke tier")
        .expect("the smoke tier test step exists");
    assert!(
        install_at < tests_at,
        "lein must be installed before the smoke tier tests run"
    );
}

/// W2.13 negative companion: the legacy `--exclude ferrosa-jepsen` flag
/// must remain in the *general-purpose* `test` job (so the Docker-free
/// stages don't try to spin Docker). Asserts both behaviors.
#[test]
fn legacy_test_job_still_excludes_ferrosa_jepsen() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));

    assert!(
        yaml.contains("--exclude ferrosa-jepsen"),
        "the general-purpose `test` job must keep `--exclude ferrosa-jepsen` so it \
         doesn't try to spin Docker. The new jepsen-smoke job runs the suite separately."
    );
}

#[test]
fn postgres_jepsen_compose_advertises_host_reachable_cql_ports() {
    let path = postgres_jepsen_compose_path();
    let compose =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let docs = yaml_rust2::YamlLoader::load_from_str(&compose)
        .expect("parse PostgreSQL Jepsen compose YAML");
    let services = docs
        .first()
        .and_then(|doc| doc["services"].as_hash())
        .expect("services mapping");

    for (node, port) in [("node1", 29042), ("node2", 29043), ("node3", 29044)] {
        let service = services
            .get(&yaml_rust2::Yaml::String(node.into()))
            .unwrap_or_else(|| panic!("service {node} missing"));
        let environment = service["environment"]
            .as_hash()
            .unwrap_or_else(|| panic!("{node} missing environment"));
        let actual = environment
            .get(&yaml_rust2::Yaml::String("FERROSA_CQL_BROADCAST".into()))
            .and_then(yaml_rust2::Yaml::as_str);

        assert_eq!(
            actual,
            Some(format!("127.0.0.1:{port}").as_str()),
            "{node} must advertise the CQL endpoint reachable by the host workload driver"
        );
    }
}

#[test]
fn postgres_fault_workflow_waits_for_all_nodes_to_form_before_creating_role() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let readiness = step_body(&yaml, "Wait for PostgreSQL cluster formation");
    let readiness_position = yaml
        .find("- name: Wait for PostgreSQL cluster formation")
        .expect("PostgreSQL cluster readiness step exists");
    let role_position = yaml
        .find("- name: Create the test CQL role")
        .expect("test CQL role setup step exists");

    assert!(
        readiness.contains("/api/cluster/ring")
            && readiness.contains("Normal")
            && readiness.contains("SECONDS + 120"),
        "PostgreSQL fault setup must wait for the three-node ring to form; step was:\n{readiness}"
    );
    assert!(
        readiness_position < role_position,
        "the test role must be created only after cluster formation is verified"
    );
}

/// CQL-T467ci-01: `mode == "cluster"` and a Normal ring do not mean DDL is
/// cluster-routed: the node keeps `DdlPath::Direct` until Raft has a leader,
/// and `ALTER KEYSPACE system_auth` on that path is refused. The readiness wait
/// must therefore also require the live DDL path to be `cluster`.
#[test]
fn postgres_fault_workflow_waits_for_cluster_ddl_path_before_system_auth_alter() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let readiness = step_body(&yaml, "Wait for PostgreSQL cluster formation");

    assert!(
        readiness.contains(".ddl_path == \"cluster\""),
        "the wait must require every node's DDL path to be cluster; step was:\n{readiness}"
    );
}

#[test]
fn postgres_fault_workflow_replicates_system_auth_before_role_creation() {
    let path = ci_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let auth_setup = step_body(&yaml, "Replicate PostgreSQL roles to all nodes");
    let auth_position = yaml
        .find("- name: Replicate PostgreSQL roles to all nodes")
        .expect("system_auth replication setup step exists");
    let role_position = yaml
        .find("- name: Create the test CQL role")
        .expect("test CQL role setup step exists");

    assert!(
        auth_setup.contains("ALTER KEYSPACE system_auth")
            && auth_setup.contains("'replication_factor': 3"),
        "PostgreSQL role lookup must find the test user on every node; step was:\n{auth_setup}"
    );
    assert!(
        auth_position < role_position,
        "system_auth replication must be configured before creating the test role"
    );
}

#[test]
fn multi_dc_nightly_workload_invokes_current_run_subcommand() {
    let path = multi_dc_nightly_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let step = step_body(&yaml, "Run tier-multi-dc 1h bank workload");

    // 12-factor: the run job executes the PREBUILT driver binary (downloaded as
    // an artifact from the build-driver job), via the `run` subcommand. It must
    // NOT compile (`cargo run`) — nothing is built in the Docker/run job.
    assert!(
        step.contains(
            "./driver/ferrosa-jepsen \\\n            run \\\n            --tier multi-dc"
        ),
        "nightly multi-DC workload must run the prebuilt ./driver/ferrosa-jepsen via \
         the `run` subcommand; step was:\n{step}"
    );
    assert!(
        !step.contains("cargo run"),
        "nightly multi-DC run job must NOT compile (no `cargo run`); it runs the \
         prebuilt driver artifact. step was:\n{step}"
    );
    assert!(
        !step.contains("--run-id"),
        "ferrosa-jepsen no longer accepts --run-id on the run command"
    );

    // This is one bounded, named correctness experiment—not the entire
    // workload × nemesis matrix. Without these filters each combination gets
    // the full JEPSEN_RUN_DURATION_SECS budget and a nominal 10-minute nightly
    // cannot complete in its 45-minute job window.
    assert!(
        step.contains("--pattern bank"),
        "nightly multi-DC must run only the bank workload; step was:\n{step}"
    );
    assert!(
        step.contains("--nemesis dc-partition+dc-slow"),
        "nightly multi-DC must run its named WAN nemesis; step was:\n{step}"
    );
    assert!(
        step.contains("FERROSA_TEST_CLUSTER_NODES"),
        "nightly multi-DC must provide the six already-running T3 CQL endpoints so \
         the driver cannot fall back to MockCqlSession; step was:\n{step}"
    );
}

#[test]
fn multi_dc_nightly_workload_pipeline_fails_loudly_with_tee() {
    let path = multi_dc_nightly_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let step = step_body(&yaml, "Run tier-multi-dc 1h bank workload");

    assert!(
        step.contains("set -o pipefail"),
        "workload step pipes cargo output through tee and must set pipefail so \
         cargo failures are not hidden; step was:\n{step}"
    );
    assert!(
        step.contains("2>&1 | tee tier-multi-dc.log"),
        "workload step must preserve tier-multi-dc.log artifact capture"
    );
}

#[test]
fn multi_dc_nightly_preflights_each_node_directly_over_cql_and_http() {
    let path = multi_dc_nightly_yaml_path();
    let yaml =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let step = step_body(&yaml, "Bring up T3 (3+3 dual-DC) topology");

    assert!(
        !yaml.contains("- name: Install cqlsh")
            && !step.contains("cqlsh --")
            && !step.contains("pip install cqlsh"),
        "the topology preflight must use socket-pinned checks; cqlsh discovers and load-balances across peers"
    );
    assert!(
        step.contains("29042|29090|")
            && step.contains("29043|29091|")
            && step.contains("29044|29092|")
            && step.contains("29142|29190|")
            && step.contains("29143|29191|")
            && step.contains("29144|29192|"),
        "the topology step must pair every node's host-mapped CQL and HTTP endpoints; step was:\n{step}"
    );
    assert!(
        step.contains("socket.create_connection")
            && step.contains("OPTIONS_OPCODE = 0x05")
            && step.contains("SUPPORTED_OPCODE = 0x06")
            && step.contains("response_version != 0x84")
            && step.contains("supported_key_count"),
        "each direct CQL socket must complete a native-protocol v4 OPTIONS/SUPPORTED handshake; step was:\n{step}"
    );
    assert!(
        step.contains("/api/cluster/status")
            && step.contains("expected_host_id")
            && step.contains("mode")
            && step.contains("cluster"),
        "each direct endpoint must report its configured host ID and cluster mode; step was:\n{step}"
    );
    assert!(
        step.contains("/api/cluster/ring")
            && step.contains("expected_ring_ids")
            && step.contains("Normal"),
        "each node must see exactly its three expected DC ring members in Normal state; step was:\n{step}"
    );
    assert!(
        step.contains("preflight_deadline=$((SECONDS + 120))")
            && step.contains("while (( SECONDS < preflight_deadline )); do")
            && step.contains("T3 topology did not converge within 120s"),
        "direct status and ring validation must share a bounded convergence retry; step was:\n{step}"
    );
    assert!(
        !step.contains("schema_version"),
        "pre-DDL schema UUIDs are process-local and must not gate topology readiness; step was:\n{step}"
    );
}

/// A redacted credential is not a redaction: it is the three-character string
/// `***` used AS the password, and SCRAM answers it with `ProofMismatch`.
///
/// Observed 2026-10-13 on PR #557's first CI run. Moving these URLs' PORTS sent
/// the credential back through a tool output that had redacted it, so the
/// fault-schedule job reached every node and then died in
/// "Run native PostgreSQL history while node 3 is paused":
///
/// ```text
/// ferrosa_postgres::store: PostgreSQL login failed user=ferrosa_pg_jepsen
/// ferrosa_postgres::server: PostgreSQL connection refused during startup
///   error=Handshake(Scram(ProofMismatch))
/// ```
///
/// The ports are a moving target; the credential is not. A URL with no `@` is
/// not asserting a credential and is skipped; a URL that DOES carry userinfo
/// must carry a real password.
#[test]
fn no_harness_credential_is_a_redaction_placeholder() {
    let mut checked = 0usize;
    for (path, label) in [
        (ci_yaml_path(), "the CI workflow"),
        (
            repo_root().join("ferrosa-jepsen/README.md"),
            "the harness README",
        ),
    ] {
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        for token in text.split(|c: char| c.is_whitespace() || c == '\'' || c == ';' || c == '\\') {
            let Some(rest) = token.strip_prefix("postgresql://") else {
                continue;
            };
            let Some(userinfo) = rest.split('@').next() else {
                continue;
            };
            if !rest.contains('@') {
                continue;
            }
            let password = userinfo
                .split_once(':')
                .map(|(_, password)| password)
                .unwrap_or_else(|| {
                    panic!("{label}: {token} dials a role with no password; it has no `user:password@` userinfo")
                });
            checked += 1;
            assert!(
                !password.is_empty() && password != "***",
                "{label} ({path:?}) dials {rest:.40}... with a redaction placeholder instead of a \
                 credential; SCRAM answers `***` with ProofMismatch and the job fails at the \
                 workload step, not at the cluster. Ports move; credentials must not be rewritten."
            );
        }
    }
    assert!(
        checked >= 6,
        "expected the workflow's three PostgreSQL URLs and the README's three, found {checked}: \
         this guard is measuring nothing, so its silence means nothing either"
    );
}

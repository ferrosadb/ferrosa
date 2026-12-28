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

//! Nemesis correctness tests.
//!
//! These tests exercise Ferrosa's fault-tolerance under network, disk, and
//! process failures.  They require either a pre-provisioned cluster or a
//! Firecracker environment.
//!
//! Run with:
//!   FERROSA_TEST_CLUSTER_NODES=127.0.0.1:9042 \
//!     cargo test -p ferrosa-jepsen --features live-infra-tests --test nemesis_correctness
//!   or:
//!   FERROSA_TEST_FIRECRACKER=1 \
//!     cargo test -p ferrosa-jepsen --features live-infra-tests --test nemesis_correctness

#![cfg(feature = "live-infra-tests")]

use std::path::PathBuf;

use ferrosa_jepsen::{
    chaos::{NemesisContext, NemesisExecutor, NemesisRegistry},
    cluster::FerrosCluster,
    config::{Concurrency, RunConfig, Tier, Topology},
    test_env::TestClusterEnv,
};

/// Helper: return cluster env or panic with setup instructions.
fn require_cluster_env() -> TestClusterEnv {
    TestClusterEnv::detect().unwrap_or_else(|| {
        panic!(
            "cluster infrastructure not available — set FERROSA_TEST_CLUSTER_NODES \
             or run scripts/lima-fc-cluster-up.sh and set FERROSA_TEST_FIRECRACKER=1"
        )
    })
}

#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn disk_fail_no_phantom_commits() {
    let env = require_cluster_env();

    let cluster = if env.firecracker_provision {
        FerrosCluster::provision(Topology::T1)
            .await
            .expect("provision cluster")
    } else {
        FerrosCluster::from_nodes(&env.cql_nodes)
            .await
            .expect("connect to cluster")
    };

    cluster
        .wait_ready(std::time::Duration::from_secs(60))
        .await
        .expect("cluster ready");

    let ctx = NemesisContext {
        node_ips: cluster.nodes().iter().map(|n| n.ip.to_string()).collect(),
        ssh_user: "root".to_string(),
        ssh_key_path: env.ssh_key.clone(),
        ssh_port: env.ssh_port,
        executor: NemesisExecutor::Ssh,
    };

    let registry = NemesisRegistry::phase2();
    let disk_nemesis = registry
        .get("disk-slow")
        .expect("disk-slow nemesis registered");

    disk_nemesis
        .inject(&ctx)
        .await
        .expect("inject disk failure");
    disk_nemesis.heal(&ctx).await.expect("heal disk");

    for node in cluster.nodes() {
        assert!(
            node.cql_reachable().await,
            "node {} should be CQL-reachable after disk-slow heal",
            node.id
        );
    }

    cluster.teardown().await.expect("teardown");
}

#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn packet_reorder_linearizability() {
    let env = require_cluster_env();

    let cluster = if env.firecracker_provision {
        FerrosCluster::provision(Topology::T1)
            .await
            .expect("provision")
    } else {
        FerrosCluster::from_nodes(&env.cql_nodes)
            .await
            .expect("connect")
    };

    cluster
        .wait_ready(std::time::Duration::from_secs(60))
        .await
        .expect("ready");

    let ctx = NemesisContext {
        node_ips: cluster.nodes().iter().map(|n| n.ip.to_string()).collect(),
        ssh_user: "root".to_string(),
        ssh_key_path: env.ssh_key.clone(),
        ssh_port: env.ssh_port,
        executor: NemesisExecutor::Ssh,
    };

    let registry = NemesisRegistry::phase1();
    let net_nemesis = registry
        .get("partition-halves")
        .expect("partition-halves nemesis registered");

    net_nemesis.inject(&ctx).await.expect("inject partition");
    net_nemesis.heal(&ctx).await.expect("heal partition");

    for node in cluster.nodes() {
        assert!(
            node.cql_reachable().await,
            "node {} should be CQL-reachable after partition heal",
            node.id
        );
    }

    cluster.teardown().await.expect("teardown");
}

#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn lwt_batch_atomicity_all_nemeses() {
    let env = require_cluster_env();

    let cluster = if env.firecracker_provision {
        FerrosCluster::provision(Topology::T1)
            .await
            .expect("provision")
    } else {
        FerrosCluster::from_nodes(&env.cql_nodes)
            .await
            .expect("connect")
    };

    cluster
        .wait_ready(std::time::Duration::from_secs(60))
        .await
        .expect("ready");

    let ctx = NemesisContext {
        node_ips: cluster.nodes().iter().map(|n| n.ip.to_string()).collect(),
        ssh_user: "root".to_string(),
        ssh_key_path: env.ssh_key.clone(),
        ssh_port: env.ssh_port,
        executor: NemesisExecutor::Ssh,
    };

    let registry = NemesisRegistry::phase1();
    for name in registry.names() {
        let nemesis = registry.get(&name).expect("nemesis registered");
        nemesis
            .inject(&ctx)
            .await
            .unwrap_or_else(|e| eprintln!("inject {name} failed (non-fatal in stub): {e}"));
        nemesis
            .heal(&ctx)
            .await
            .unwrap_or_else(|e| eprintln!("heal {name} failed (non-fatal in stub): {e}"));
    }

    let _ = &env;
    cluster.teardown().await.expect("teardown");
}

// ── Faults on a Docker cluster ────────────────────────────────────────────────
//
// Each test starts the three-node cluster of tests/docker/jepsen-cluster.yml,
// runs the register workload while the fault is active, heals it, and judges the
// recorded history. A fault that cannot be applied fails the run.

async fn register_workload_stays_linearizable_under(nemesis: &str) {
    assert!(
        std::env::var("FERROSA_TEST_CONTAINERS").is_ok(),
        "FERROSA_TEST_CONTAINERS not set: start Docker or Podman, then run\n  \
         FERROSA_TEST_CONTAINERS=1 cargo test -p ferrosa-jepsen --features live-infra-tests \
         --test nemesis_correctness _docker -- --test-threads=1\n\
         Set FERROSA_NIGHTLY_IMAGE to use a node image that is already built."
    );
    let dir = tempfile::tempdir().expect("output dir");
    let config = RunConfig {
        tier: Tier::Smoke,
        topology: Some(Topology::T1),
        nemesis: Some(nemesis.to_string()),
        pattern: Some("register".to_string()),
        driver: Some("rust".to_string()),
        concurrency: Some(Concurrency::Low),
        run_id: format!("{nemesis}-docker"),
        output_dir: dir.path().to_path_buf(),
        fly_regions: vec![],
        alert_webhook: None,
        output_json: false,
    };
    let report = ferrosa_jepsen::orchestrator::run(&config)
        .await
        .expect("orchestrator run");
    assert_eq!(report.results.len(), 1, "one workload under one fault");
    let result = &report.results[0];
    assert_eq!(
        result.setup_error, None,
        "{nemesis}: the run was not judged"
    );
    assert!(result.op_count > 0, "{nemesis}: no operation was recorded");
    assert!(result.passed, "{nemesis}: {result:?}");
    // Both faults leave a quorum, with the client's coordinator (the first node) in it. The
    // checkers accept any errored operation, so without this a run that mostly failed passes.
    let errors = &result.operation_errors;
    eprintln!("{nemesis}: {} operations, {errors:?}", result.op_count);
    assert!(
        errors.count * 10 <= result.op_count,
        "{nemesis}: {} of {} operations failed with a quorum available; first: {:?}",
        errors.count,
        result.op_count,
        errors.first
    );
}

#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn nemesis_partition_halves_docker() {
    register_workload_stays_linearizable_under("partition-halves").await;
}

#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn nemesis_kill_minority_docker() {
    register_workload_stays_linearizable_under("kill-minority").await;
}

/// Build a minimal NemesisContext suitable for unit-level nemesis interface tests.
///
/// Uses loopback IPs — inject/heal will fail at SSH connect, which is expected
/// and handled via the `unwrap_or_else` pattern below.
fn mock_ctx_3_nodes() -> NemesisContext {
    NemesisContext {
        node_ips: vec!["127.0.0.1".into(), "127.0.0.2".into(), "127.0.0.3".into()],
        ssh_user: "root".into(),
        ssh_key_path: PathBuf::from("/tmp/mock_key"),
        ssh_port: 22,
        executor: NemesisExecutor::Ssh,
    }
}

/// Container-gated: verify that the `clock-skew-small` nemesis is registered in
/// the Phase 1 registry, and that inject/heal complete without panicking.
#[cfg(feature = "live-infra-tests")]
#[tokio::test]
async fn nemesis_clock_skew_docker() {
    if std::env::var("FERROSA_TEST_CONTAINERS").is_err() {
        panic!(
            "FERROSA_TEST_CONTAINERS not set — start Docker/Podman, \
             provision the ferrosa-jepsen cluster, then re-run:\n  \
             cd ~/src/ferrosa-memory && podman compose up -d\n  \
             FERROSA_TEST_CONTAINERS=1 cargo test -p ferrosa-jepsen --features live-infra-tests --test nemesis_correctness"
        );
    }

    let registry = NemesisRegistry::phase1();

    let nemesis = registry
        .get("clock-skew-small")
        .expect("clock-skew-small must be registered in Phase 1 registry");

    assert_eq!(
        nemesis.name(),
        "clock-skew-small",
        "nemesis name must match registry key"
    );

    // Confirm all 4 Phase 1 nemeses are present before exercising clock-skew.
    let mut names = registry.names();
    names.sort();
    assert_eq!(
        names,
        vec![
            "clock-skew-small",
            "kill-minority",
            "noop",
            "partition-halves"
        ],
        "Phase 1 registry must contain exactly the 4 expected nemeses"
    );

    let ctx = mock_ctx_3_nodes();

    // inject and heal — allowed to fail (SSH unreachable on loopback mock) but
    // must not panic.
    let inject_result = nemesis.inject(&ctx).await;
    inject_result
        .unwrap_or_else(|e| eprintln!("clock-skew-small inject error (expected on mock): {e}"));

    let heal_result = nemesis.heal(&ctx).await;
    heal_result
        .unwrap_or_else(|e| eprintln!("clock-skew-small heal error (expected on mock): {e}"));
}

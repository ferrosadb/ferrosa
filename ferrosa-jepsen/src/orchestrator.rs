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

use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::chaos::{NemesisAction, NemesisContext, NemesisRegistry};
use crate::checker::elle::{ElleChecker, ElleResult};
use crate::checker::profile::Assurance;
use crate::checker::{check_linearizability_from, CheckResult};
use crate::config::{Concurrency, RunConfig, Tier, Topology};
use crate::cql_session::ScyllaCqlSession;
use crate::docker_provision::{provision_docker_cluster, teardown_docker_cluster, ClusterInfo};
use crate::driver::DriverRegistry;
use crate::history::{History, HistoryRecorder, OpResult};
use crate::report::RunReport;
use crate::workload::{CqlSession, DurabilityVerdict, MockCqlSession, WorkloadRegistry};

/// Where the CQL session for a single combination came from.
///
/// Used by the orchestrator to decide whether to dial the real cluster or
/// the in-process mock. The variant is exposed for unit tests so they can
/// assert the wiring without spinning a Docker cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SessionSource {
    /// In-process mock — no I/O. Used when no cluster has been provisioned
    /// or when running unit-style combinations.
    Mock,
    /// Real CQL session against the contact points listed.
    Real(Vec<String>),
}

/// Resolve the session source for a single combination.
///
/// When a real cluster has been provisioned (`cluster.is_some()`), we route
/// queries through `ScyllaCqlSession` against the cluster's contact points.
/// Otherwise (unit-level invocations, in-process orchestrator runs without
/// containers), we fall back to `MockCqlSession`.
///
/// Prior to Sprint 2, this function did not exist: `run_single_combination`
/// took an `Option<&ClusterInfo>` argument that it ignored, so the real
/// cluster path was unreachable. See `specs/in-process/sprint-02-jepsen-reactivation.md`
/// W2.1 / W2.2.
pub(crate) fn resolve_session_source(cluster: Option<&ClusterInfo>) -> SessionSource {
    match cluster {
        Some(c) => {
            let addrs: Vec<String> = c.nodes.iter().map(|n| n.cql_address()).collect();
            SessionSource::Real(addrs)
        }
        None => SessionSource::Mock,
    }
}

/// Build a non-owning cluster description from caller-provisioned CQL contact
/// points. This is the live path for Fly: the workload runner may dial the
/// machines but must never create or tear down their lifecycle.
fn cluster_from_preprovisioned_nodes(
    topology: Topology,
    contact_points: &str,
) -> Result<ClusterInfo> {
    let nodes = contact_points
        .split(',')
        .map(str::trim)
        .filter(|point| !point.is_empty())
        .map(|point| {
            let (host, port) = point
                .rsplit_once(':')
                .ok_or_else(|| anyhow::anyhow!("CQL contact point `{point}` must be host:port"))?;
            let host = host.trim_matches(['[', ']']);
            if host.is_empty() {
                bail!("CQL contact point `{point}` has an empty host");
            }
            let cql_port = port.parse::<u16>().map_err(|e| {
                anyhow::anyhow!("CQL contact point `{point}` has invalid port: {e}")
            })?;
            Ok(crate::docker_provision::NodeInfo {
                host: host.to_string(),
                cql_port,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    if nodes.len() != topology.node_count() {
        bail!(
            "{:?} requires exactly {} CQL contact points, got {}",
            topology,
            topology.node_count(),
            nodes.len()
        );
    }
    Ok(ClusterInfo::external(nodes))
}

/// Build the command transport for a live nemesis run. Fly machine IDs are
/// required when the caller selects the Fly transport; otherwise this retains
/// the direct-SSH path used by Firecracker-based tests.
fn nemesis_context_for_cluster(cluster: &ClusterInfo) -> Result<NemesisContext> {
    let node_ips = cluster.nodes.iter().map(|node| node.host.clone()).collect();
    if let Ok(app_name) = std::env::var("FERROSA_JEPSEN_FLY_APP") {
        let machine_ids = std::env::var("FERROSA_JEPSEN_FLY_MACHINE_IDS")
            .map_err(|_| {
                anyhow::anyhow!(
                    "FERROSA_JEPSEN_FLY_APP is set but FERROSA_JEPSEN_FLY_MACHINE_IDS is missing"
                )
            })?
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .collect();
        return NemesisContext::fly(node_ips, app_name, machine_ids);
    }

    if std::env::var("FERROSA_TEST_CONTAINERS").is_ok() {
        let container_names = docker_container_names(cluster.nodes.len())?;
        // The DC-partition nemesis installs iptables DROP rules *inside* the
        // containers, so it must target each node's real cross-DC (WAN) network
        // address. The outer `node_ips` come from the host-mapped CQL contacts
        // (`localhost:2904x`); using those would make the partition drop
        // loopback and silently sever nothing. Resolve the container WAN IPs.
        let node_ips = resolve_container_wan_ips(&container_names)?;
        return Ok(NemesisContext {
            node_ips,
            ssh_user: "root".to_string(),
            ssh_key_path: std::path::PathBuf::new(),
            ssh_port: 0,
            executor: crate::chaos::NemesisExecutor::Docker { container_names },
        });
    }

    Ok(NemesisContext {
        node_ips,
        ssh_user: std::env::var("FERROSA_SSH_USER").unwrap_or_else(|_| "root".to_string()),
        ssh_key_path: std::env::var("FERROSA_SSH_KEY")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| std::path::PathBuf::from("rootfs/test_key")),
        ssh_port: std::env::var("FERROSA_SSH_PORT")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(22),
        executor: crate::chaos::NemesisExecutor::Ssh,
    })
}

/// The containers the compose file for a `node_count`-node cluster starts, in
/// the order of its CQL contact points.
fn docker_container_names(node_count: usize) -> Result<Vec<String>> {
    let names: &[&str] = match node_count {
        3 => &[
            "ferrosa-jepsen-node1",
            "ferrosa-jepsen-node2",
            "ferrosa-jepsen-node3",
        ],
        6 => &[
            "ferrosa-jepsen-t3-dc1-node1",
            "ferrosa-jepsen-t3-dc1-node2",
            "ferrosa-jepsen-t3-dc1-node3",
            "ferrosa-jepsen-t3-dc2-node1",
            "ferrosa-jepsen-t3-dc2-node2",
            "ferrosa-jepsen-t3-dc2-node3",
        ],
        _ => bail!("no Docker compose file starts a {node_count}-node cluster"),
    };
    Ok(names.iter().map(|name| name.to_string()).collect())
}

/// Resolve each container's WAN-network IP (the address cross-DC peers actually
/// use), in the same order as `containers`. Container mode otherwise has no
/// route to the internal IPs — the CQL contacts are host-mapped `localhost`
/// ports — so the DC-partition nemesis needs this to drop real inter-DC traffic
/// instead of loopback.
fn resolve_container_wan_ips(containers: &[String]) -> Result<Vec<String>> {
    let runtime = crate::docker_provision::container_runtime();
    containers
        .iter()
        .map(|c| {
            let out = std::process::Command::new(runtime)
                .args([
                    "inspect",
                    c,
                    "--format",
                    "{{json .NetworkSettings.Networks}}",
                ])
                .output()
                .with_context(|| format!("failed to inspect container {c}"))?;
            if !out.status.success() {
                bail!(
                    "{runtime} inspect {c} failed: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            }
            let networks: serde_json::Value = serde_json::from_slice(&out.stdout)
                .with_context(|| format!("parsing networks JSON for {c}"))?;
            let obj = networks
                .as_object()
                .with_context(|| format!("networks for {c} not a JSON object"))?;
            // Prefer the shared WAN network (the only one spanning both DCs);
            // fall back to the first network if the naming differs.
            let ip = obj
                .iter()
                .find(|(name, _)| name.contains("wan"))
                .or_else(|| obj.iter().next())
                .and_then(|(_, v)| v.get("IPAddress"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .with_context(|| format!("no IPAddress for container {c}"))?;
            Ok(ip.to_string())
        })
        .collect()
}

/// Inject one fault window and always heal it before returning. The workload
/// runs concurrently with this cycle, so a named Jepsen nemesis is evidence,
/// not merely a label in the final report.
async fn run_nemesis_cycle(
    nemesis: &dyn NemesisAction,
    ctx: &NemesisContext,
    inject_duration: Duration,
) -> Result<()> {
    nemesis.inject(ctx).await?;
    tokio::time::sleep(inject_duration).await;
    nemesis.heal(ctx).await
}

/// Result of a single test combination (one workload + one nemesis).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombinationResult {
    pub workload: String,
    pub nemesis: String,
    pub topology: String,
    pub concurrency: String,
    pub driver: String,
    pub passed: bool,
    pub linearizability: Vec<CheckResult>,
    pub invariant_passed: bool,
    pub invariant_error: Option<String>,
    /// Set when the combination never RAN to completion — cluster provisioning,
    /// DDL, or driver setup failed — so no history was produced and no invariant
    /// was ever evaluated.
    ///
    /// This is deliberately distinct from `invariant_error`. Both used to be
    /// reported as "violated an invariant", which announced a flaky harness or
    /// infrastructure failure as a CORRECTNESS regression (see issue #303: a
    /// schema-agreement timeout at `CREATE KEYSPACE` was reported that way, and
    /// the bank invariant it named had never been tested).
    #[serde(default)]
    pub setup_error: Option<String>,
    /// The transactional checker's verdict and anomaly types, for a workload that requires it
    /// and whose checker reached a verdict. `None` otherwise.
    #[serde(default)]
    pub elle: Option<ElleResult>,
    pub duration_secs: f64,
    pub op_count: usize,
    /// How many of those operations errored; the verdict does not cover them.
    #[serde(default)]
    pub operation_errors: OperationErrors,
    /// The consistency configuration these assertions are scoped to. A verdict without it is not a
    /// verdict: the same history is confirmed under QUORUM/QUORUM and inconclusive under ONE/ONE.
    #[serde(default)]
    pub profile: crate::checker::profile::ConsistencyProfile,
    /// What the profile licenses from the observation.
    #[serde(default)]
    pub assurance: crate::checker::profile::Assurance,
}

impl CombinationResult {
    /// True only when the run observed nothing *and* its profile could have observed something.
    pub fn claims_pass(&self) -> bool {
        self.assurance.is_confirmed()
    }

    /// True when the profile cannot support either claim — the run neither proves nor disproves.
    ///
    /// A setup failure is never inconclusive: it carries the default `NotTested` assurance
    /// because nothing judged it, but a run that could not be judged is a failed run, not a
    /// deliberate configuration that cannot convict.
    pub fn is_inconclusive(&self) -> bool {
        !self.is_setup_failure() && self.assurance.is_not_tested()
    }

    /// True when this combination failed before producing any history — the
    /// failure says nothing about the database's correctness.
    pub fn is_setup_failure(&self) -> bool {
        self.setup_error.is_some()
    }
}

/// Run the full test suite per the config.
pub async fn run(config: &RunConfig) -> Result<RunReport> {
    // The profile scopes every verdict, so a declaration that does not parse stops the run before
    // any cluster is provisioned rather than after it has produced verdicts under the wrong one.
    let profile =
        crate::checker::profile::ConsistencyProfile::from_env().map_err(anyhow::Error::msg)?;
    let topologies = config.topologies();
    let concurrency_levels = config.concurrency_levels();

    let nemesis_reg = resolve_nemesis_registry(config.tier);
    let nemesis_names: Vec<String> = match &config.nemesis {
        Some(n) => vec![n.clone()],
        None => nemesis_reg.names(),
    };

    let workload_names: Vec<String> = match &config.pattern {
        Some(p) => vec![p.clone()],
        None => {
            let wr = crate::workload::WorkloadRegistry::phase1();
            wr.names()
        }
    };

    let driver_reg = resolve_driver_registry(config.tier);
    let driver_names: Vec<String> = match &config.driver {
        Some(d) => vec![d.clone()],
        None => driver_reg.names(),
    };

    let mut results = Vec::new();

    for topology in &topologies {
        tracing::info!(?topology, "Provisioning cluster");

        // Provision the cluster for this topology.
        // For single-DC topologies (T1/T2) we use Docker Compose when
        // FERROSA_TEST_CONTAINERS is set; otherwise we fall back to a
        // no-op cluster (placeholder) so the orchestrator can still run
        // unit-level combinations without container infrastructure.
        let cluster_opt: Option<ClusterInfo> = if let Ok(contact_points) =
            std::env::var("FERROSA_TEST_CLUSTER_NODES")
        {
            Some(cluster_from_preprovisioned_nodes(
                *topology,
                &contact_points,
            )?)
        } else if std::env::var("FERROSA_TEST_CONTAINERS").is_ok() && topology.node_count() <= 3 {
            // A topology that was asked for and could not be started fails the run. Skipping it
            // left a report with no results, which reads as "nothing failed".
            let cluster = provision_docker_cluster(*topology)
                .await
                .with_context(|| format!("provisioning the Docker cluster for {topology:?}"))?;
            Some(cluster)
        } else {
            None
        };

        if matches!(config.tier, Tier::MultiDc) && cluster_opt.is_none() {
            bail!(
                "tier multi-dc requires a preprovisioned six-node cluster; set \
                 FERROSA_TEST_CLUSTER_NODES=host1:9042,...,host6:9042"
            );
        }

        for concurrency in &concurrency_levels {
            for driver_name in &driver_names {
                for nemesis_name in &nemesis_names {
                    for workload_name in &workload_names {
                        let result = run_single_combination(
                            *topology,
                            nemesis_name,
                            workload_name,
                            driver_name,
                            *concurrency,
                            config,
                            cluster_opt.as_ref(),
                        )
                        .await;

                        match result {
                            Ok(r) => results.push(r),
                            Err(e) => {
                                tracing::error!(
                                    workload = workload_name.as_str(),
                                    nemesis = nemesis_name.as_str(),
                                    driver = driver_name.as_str(),
                                    error = %e,
                                    "Combination failed to run (setup/execution error — no \
                                     invariant was evaluated)"
                                );
                                results.push(CombinationResult {
                                    workload: workload_name.clone(),
                                    nemesis: nemesis_name.clone(),
                                    topology: format!("{topology:?}"),
                                    concurrency: format!("{concurrency:?}"),
                                    driver: driver_name.clone(),
                                    passed: false,
                                    linearizability: vec![],
                                    // The combination never ran, so no invariant
                                    // was checked — do NOT claim one was violated.
                                    invariant_passed: false,
                                    invariant_error: None,
                                    setup_error: Some(e.to_string()),
                                    elle: None,
                                    duration_secs: 0.0,
                                    op_count: 0,
                                    operation_errors: Default::default(),
                                    profile,
                                    assurance: Default::default(),
                                });
                            }
                        }
                    }
                }
            }
        }

        // Tear down the cluster after all combinations for this topology.
        if let Some(cluster) = cluster_opt {
            if let Err(e) = teardown_docker_cluster(cluster).await {
                tracing::warn!(?topology, error = %e, "cluster teardown failed");
            }
        }
    }

    let report = RunReport::from_results(&config.run_id, results);

    // Write report
    let report_dir = config.output_dir.join(&config.run_id);
    std::fs::create_dir_all(&report_dir)?;
    report.write_json(&report_dir.join("results.json"))?;
    report.write_html(&report_dir.join("report.html"))?;

    Ok(report)
}

/// Resolve nemesis registry based on tier.
fn resolve_nemesis_registry(tier: Tier) -> NemesisRegistry {
    match tier {
        Tier::Smoke => NemesisRegistry::phase1(),
        Tier::Standard => NemesisRegistry::phase2(),
        Tier::Full | Tier::Endurance => NemesisRegistry::full(),
        // Sprint 7 W7.11: tier-multi-dc uses the full registry
        // which includes the W7.11 dc-partition+dc-slow composed
        // nemesis required by the headline run.
        Tier::MultiDc => NemesisRegistry::full(),
    }
}

/// Resolve driver registry based on tier.
fn resolve_driver_registry(tier: Tier) -> DriverRegistry {
    match tier {
        Tier::Smoke => DriverRegistry::phase1(),
        _ => DriverRegistry::phase1(), // Phase 2: switch to phase2() once drivers are ready
    }
}

/// Run a single workload+nemesis combination.
///
/// Wires the full pipeline:
/// 1. Resolve workload from registry.
/// 2. Set up schema via CQL session.
/// 3. Run workload, recording history.
/// 4. Check linearizability.
/// 5. Check workload-specific invariants.
///
/// Uses `MockCqlSession` when no real cluster contact points are provided.
/// `cluster` is `Some` when a real Docker cluster has been provisioned.
async fn run_single_combination(
    topology: Topology,
    nemesis_name: &str,
    workload_name: &str,
    driver_name: &str,
    concurrency: Concurrency,
    config: &RunConfig,
    cluster: Option<&crate::docker_provision::ClusterInfo>,
) -> Result<CombinationResult> {
    let start = Instant::now();

    tracing::info!(
        workload = workload_name,
        nemesis = nemesis_name,
        driver = driver_name,
        ?concurrency,
        ?topology,
        "Running combination"
    );

    // Resolve workload.
    let registry = WorkloadRegistry::phase1();
    let workload = registry
        .get(workload_name)
        .ok_or_else(|| anyhow::anyhow!("unknown workload: {workload_name}"))?;

    // Resolve session source: real cluster when provisioned, mock otherwise.
    // Sprint 2 W2.2 — formerly the cluster argument was discarded and
    // `MockCqlSession` was used unconditionally.
    let session: Box<dyn CqlSession> = match resolve_session_source(cluster) {
        SessionSource::Real(addrs) => {
            tracing::info!(?addrs, "dialing real CQL cluster");
            Box::new(ScyllaCqlSession::connect(&addrs).await?)
        }
        SessionSource::Mock => {
            tracing::debug!("using MockCqlSession (no cluster provisioned)");
            Box::new(MockCqlSession)
        }
    };

    // Set up schema.
    workload.setup(session.as_ref()).await?;

    // Run the workload while the selected fault is actually active. `noop`
    // remains the control case; every other name must execute and heal rather
    // than merely appearing in the report label.
    let run_duration = Duration::from_secs(config.run_duration_secs());
    let mut recorder = HistoryRecorder::new(&format!("{driver_name}-{workload_name}"));
    if nemesis_name == "noop" {
        workload
            .run(session.as_ref(), &mut recorder, run_duration)
            .await?;
    } else {
        let cluster = cluster.ok_or_else(|| {
            anyhow::anyhow!(
                "nemesis `{nemesis_name}` requires a live cluster; refusing to label a mock run as faulted"
            )
        })?;
        let nemesis_registry = resolve_nemesis_registry(config.tier);
        let nemesis = nemesis_registry
            .get(nemesis_name)
            .ok_or_else(|| anyhow::anyhow!("unknown nemesis `{nemesis_name}`"))?;
        let context = nemesis_context_for_cluster(cluster)?;
        let inject_duration = run_duration.min(Duration::from_secs(60));
        let (workload_result, nemesis_result) = tokio::join!(
            workload.run(session.as_ref(), &mut recorder, run_duration),
            run_nemesis_cycle(nemesis, &context, inject_duration),
        );
        workload_result?;
        nemesis_result?;
    }
    let history = recorder.finish();

    // Write history JSONL to output directory.
    let run_dir = config.output_dir.join(&config.run_id);
    std::fs::create_dir_all(&run_dir)?;
    let history_path = run_dir.join(format!("{topology:?}-{nemesis_name}-{workload_name}.jsonl"));
    history.to_jsonl(&history_path)?;

    // `run` has already parsed the same variables and refused a bad one, so this cannot fail
    // differently; it is re-read rather than passed to stay under clippy's argument limit.
    let profile =
        crate::checker::profile::ConsistencyProfile::from_env().map_err(anyhow::Error::msg)?;

    // D7/D8: a durability workload's final read, issued now that the workload and the nemesis
    // have both ended (the nemesis cycle heals before it returns). A final read that fails is a
    // run failure (`?`), never a verdict.
    let durability = workload
        .final_read(session.as_ref(), &history, &profile)
        .await?;
    if let Some(d) = &durability {
        write_book_summary(
            &run_dir.join(format!(
                "{topology:?}-{nemesis_name}-{workload_name}.book.json"
            )),
            d,
        )?;
    }

    let elle = workload.requires_transactional_checker().then(|| {
        run_transactional_checker(
            ElleChecker::from_env(),
            workload,
            &history,
            &history_path.with_extension("edn"),
        )
    });
    let judgement = judge_history(workload, &history, profile, elle, durability.as_ref());
    let operation_errors = OperationErrors::of(&history);
    if let Some(first) = &operation_errors.first {
        tracing::warn!(
            workload = workload_name,
            nemesis = nemesis_name,
            errors = operation_errors.count,
            operations = history.len(),
            first,
            "operations failed during the run; the verdict does not cover them"
        );
    }

    Ok(CombinationResult {
        workload: workload_name.into(),
        nemesis: nemesis_name.into(),
        topology: format!("{topology:?}"),
        concurrency: format!("{concurrency:?}"),
        driver: driver_name.into(),
        passed: judgement.passed,
        linearizability: judgement.linearizability,
        invariant_passed: judgement.invariant_passed,
        invariant_error: judgement.invariant_error,
        setup_error: judgement.setup_error,
        elle: judgement.elle,
        duration_secs: start.elapsed().as_secs_f64(),
        op_count: history.len(),
        operation_errors,
        profile,
        assurance: judgement.assurance,
    })
}

/// The verdict on one combination's recorded history, before it is labelled with the
/// combination's names and timings.
#[derive(Debug)]
struct Judgement {
    passed: bool,
    linearizability: Vec<CheckResult>,
    invariant_passed: bool,
    invariant_error: Option<String>,
    /// Set when a checker the workload requires could not produce a verdict. The history
    /// exists, but nothing was decided about it, so the run fails without claiming a violation.
    setup_error: Option<String>,
    elle: Option<ElleResult>,
    assurance: crate::checker::profile::Assurance,
}

/// Judge a recorded history by every checker the workload's declarations call for, together
/// with the durability verdict of a workload that keeps a book (`None` for one that does not).
fn judge_history(
    workload: &dyn crate::workload::Workload,
    history: &crate::history::History,
    profile: crate::checker::profile::ConsistencyProfile,
    elle: Option<Result<ElleResult>>,
    durability: Option<&DurabilityVerdict>,
) -> Judgement {
    // Check linearizability — only for workloads whose history is a set of
    // single-value register operations (register/LWT). Transactional workloads
    // like `bank` opt out (`register_linearizable() == false`): their delta
    // writes and multi-key snapshot reads cannot be modelled as a single-value
    // register, and per-key linearizability is not a guarantee the
    // eventually-consistent base makes. Their safety is judged by
    // `check_invariant` (conservation) ONLY: bank does not require the
    // transactional checker (its history carries deltas, not the values written)
    // and `checker::strict_serializable` is not called — so a green bank run
    // does not establish strict serializability. An empty result vector is
    // vacuously all-linear.
    let linearizability = if workload.register_linearizable() {
        check_linearizability_from(history, workload.initial_register_value())
    } else {
        Vec::new()
    };

    // Check workload-specific invariants; a durability anomaly (lost or fabricated values, each
    // named) is a failed invariant too.
    let invariant_result = fold_durability(workload.check_invariant(history), durability);
    let invariant_passed = invariant_result.is_ok();
    let invariant_error = invariant_result.err().map(|e| e.to_string());

    let (elle, checker_error) = transactional_outcome(workload, elle);
    let setup_error = checker_error.or_else(|| nothing_succeeded(history));
    let checks = crate::checker::AllCheckResults {
        linearizability,
        knossos: None,
        elle,
        membership_violations: Vec::new(),
        transactional_checker_required: workload.requires_transactional_checker(),
    };
    if setup_error.is_some() {
        // A run nothing judged is neither confirmed nor refuted: it fails as a setup failure
        // and keeps the default `NotTested` assurance, as the provisioning-failure path does.
        return Judgement {
            passed: false,
            linearizability: checks.linearizability,
            invariant_passed,
            invariant_error,
            setup_error,
            elle: checks.elle,
            assurance: Default::default(),
        };
    }

    let observed_clean = checks.all_passed() && invariant_passed;
    Judgement {
        passed: observed_clean,
        linearizability: checks.linearizability,
        invariant_passed,
        invariant_error,
        setup_error: None,
        elle: checks.elle,
        assurance: combine_assurance(
            profile.classify(observed_clean),
            durability.map(|d| d.assurance),
        ),
    }
}

/// Operations of one combination that returned an error or timed out.
///
/// The checkers accept such an operation in any state, so a verdict says nothing about them:
/// the count shows how much of the history the verdict really covers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationErrors {
    pub count: usize,
    /// The first of them, as the driver reported it.
    pub first: Option<String>,
}

impl OperationErrors {
    fn of(history: &History) -> Self {
        let mut errors = history.operations.iter().filter_map(|op| match &op.result {
            OpResult::Err(e) => Some(e.as_str()),
            OpResult::Timeout => Some("timeout"),
            _ => None,
        });
        let first = errors.next().map(str::to_string);
        Self {
            count: usize::from(first.is_some()) + errors.count(),
            first,
        }
    }
}

/// The setup error of a history in which every operation failed. Such a history satisfies every
/// checker without having tested anything, so it must not pass.
fn nothing_succeeded(history: &History) -> Option<String> {
    let errors = OperationErrors::of(history);
    if history.is_empty() || errors.count < history.len() {
        return None;
    }
    let message = format!(
        "all {} operations failed, so nothing was tested; the first error: {}",
        errors.count,
        errors.first.unwrap_or_default()
    );
    tracing::error!("{message}");
    Some(message)
}

/// Split the transactional checker's outcome into a verdict and a setup error. A required
/// checker that did not run, or ran without reaching a verdict, is a setup error (D2), logged
/// where it is decided.
fn transactional_outcome(
    workload: &dyn crate::workload::Workload,
    elle: Option<Result<ElleResult>>,
) -> (Option<ElleResult>, Option<String>) {
    let required = workload.requires_transactional_checker();
    let failure = match elle {
        Some(Ok(result)) => return (Some(result), None),
        Some(Err(e)) => format!("could not run: {e:#}"),
        None if required => "did not run".to_string(),
        None => return (None, None),
    };
    let message = format!(
        "workload `{}`: the transactional checker (Elle) {failure}; nothing judged this history",
        workload.name()
    );
    tracing::error!("{message}");
    (None, Some(message))
}

/// Run elle-checker on the workload's exported history, written beside the JSONL history.
/// `Err` means no verdict was reached: the checker is misconfigured, the workload cannot export
/// its history, or the checker itself failed (D2).
fn run_transactional_checker(
    checker: Result<ElleChecker, String>,
    workload: &dyn crate::workload::Workload,
    history: &crate::history::History,
    edn_path: &std::path::Path,
) -> Result<ElleResult> {
    let checker = checker.map_err(anyhow::Error::msg)?;
    let edn = workload.elle_history_edn(history)?;
    std::fs::write(edn_path, edn)
        .with_context(|| format!("cannot write Elle history {}", edn_path.display()))?;
    checker.check(edn_path)
}

/// Persist a durability workload's book summary beside its history.
fn write_book_summary(path: &std::path::Path, verdict: &DurabilityVerdict) -> Result<()> {
    let json = serde_json::to_vec_pretty(verdict).context("serializing the book summary")?;
    std::fs::write(path, json).with_context(|| format!("writing {}", path.display()))
}

/// A durability anomaly fails the invariant, named, alongside any invariant failure the workload
/// reported; neither message hides the other.
fn fold_durability(invariant: Result<()>, durability: Option<&DurabilityVerdict>) -> Result<()> {
    let anomaly = durability.and_then(|d| d.summary.anomaly_message());
    match (invariant, anomaly) {
        (Ok(()), None) => Ok(()),
        (Ok(()), Some(a)) => Err(anyhow::anyhow!(a)),
        (Err(e), None) => Err(e),
        (Err(e), Some(a)) => Err(anyhow::anyhow!("{e:#}; {a}")),
    }
}

/// The combination's assurance: the history checkers' and, when the workload keeps a book, the
/// book's. A refutation from either refutes; otherwise any reason the run could not decide wins
/// over a confirmation, so a write-free durability run is never confirmed (D9).
fn combine_assurance(history: Assurance, durability: Option<Assurance>) -> Assurance {
    match (history, durability) {
        (h, None) => h,
        (Assurance::Refuted, _) | (_, Some(Assurance::Refuted)) => Assurance::Refuted,
        (Assurance::NotTested(why), _) | (_, Some(Assurance::NotTested(why))) => {
            Assurance::NotTested(why)
        }
        (Assurance::Confirmed, Some(Assurance::Confirmed)) => Assurance::Confirmed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_book_refutation_or_blind_spot_overrides_a_clean_history() {
        use crate::checker::profile::NotTested;
        let no_acks = Assurance::NotTested(NotTested::NoAcknowledgedWrites);
        assert_eq!(
            combine_assurance(Assurance::Confirmed, None),
            Assurance::Confirmed
        );
        assert_eq!(
            combine_assurance(Assurance::Confirmed, Some(Assurance::Refuted)),
            Assurance::Refuted
        );
        assert_eq!(
            combine_assurance(Assurance::Confirmed, Some(no_acks)),
            no_acks
        );
        assert_eq!(
            combine_assurance(Assurance::Refuted, Some(no_acks)),
            Assurance::Refuted
        );
        assert_eq!(
            combine_assurance(Assurance::Confirmed, Some(Assurance::Confirmed)),
            Assurance::Confirmed
        );
    }

    /// The set workload on the mock: the mock stores nothing, so every acknowledged insert is
    /// read back as missing. The orchestrator must run the final read and refute, naming the loss
    /// and writing the book beside the history — not pass the run on an empty invariant.
    #[tokio::test]
    async fn the_set_workload_is_judged_by_its_final_read() {
        let dir = tempfile::tempdir().unwrap();
        let config = RunConfig {
            tier: Tier::Smoke,
            topology: None,
            nemesis: None,
            pattern: None,
            driver: None,
            concurrency: None,
            run_id: "set-run".into(),
            output_dir: dir.path().to_path_buf(),
            fly_regions: vec![],
            alert_webhook: None,
            output_json: false,
        };
        let result = run_single_combination(
            Topology::T1,
            "noop",
            "set",
            "rust",
            Concurrency::Low,
            &config,
            None,
        )
        .await
        .expect("the mock run completes");
        assert!(!result.passed);
        assert_eq!(result.assurance, Assurance::Refuted);
        let error = result.invariant_error.expect("a loss is reported");
        assert!(error.starts_with("lost "), "{error}");
        assert!(dir
            .path()
            .join("set-run")
            .join("T1-noop-set.book.json")
            .exists());
    }

    #[test]
    fn combination_result_serialization() {
        let r = CombinationResult {
            workload: "register".into(),
            nemesis: "partition-halves".into(),
            topology: "T1".into(),
            concurrency: "low".into(),
            driver: "rust".into(),
            passed: true,
            linearizability: vec![],
            invariant_passed: true,
            invariant_error: None,
            setup_error: None,
            elle: None,
            duration_secs: 1.5,
            op_count: 42,
            operation_errors: Default::default(),
            profile: Default::default(),
            assurance: Default::default(),
        };
        let json = serde_json::to_string(&r).unwrap();
        let back: CombinationResult = serde_json::from_str(&json).unwrap();
        assert_eq!(back.workload, "register");
        assert!(back.passed);
    }

    #[test]
    fn workload_names_from_registry() {
        let wr = crate::workload::WorkloadRegistry::phase1();
        let names = wr.names();
        assert!(!names.is_empty());
        assert!(names.contains(&"register".to_string()));
        assert!(names.contains(&"bank".to_string()));
    }

    // -----------------------------------------------------------------------
    // W2.1 / W2.2 — orchestrator must wire the real cluster when one is provided.
    //
    // Before Sprint 2 the orchestrator discarded its `_cluster` argument and
    // always used `MockCqlSession`, even when callers had spun up a real
    // Docker cluster. The bug lived at `orchestrator.rs:203`. The two tests
    // below pin the resolution helper that drives the wiring.
    // -----------------------------------------------------------------------

    /// W2.2: when a cluster is provided, the orchestrator must dial it.
    #[test]
    fn orchestrator_uses_real_cluster_when_provided() {
        use crate::docker_provision::NodeInfo as JepsenNodeInfo;

        let cluster = ClusterInfo {
            nodes: vec![
                JepsenNodeInfo {
                    host: "localhost".to_string(),
                    cql_port: 29042,
                },
                JepsenNodeInfo {
                    host: "localhost".to_string(),
                    cql_port: 29043,
                },
                JepsenNodeInfo {
                    host: "localhost".to_string(),
                    cql_port: 29044,
                },
            ],
            compose_file: Some(std::path::PathBuf::from("/tmp/fake.yml")),
        };

        let source = resolve_session_source(Some(&cluster));
        match source {
            SessionSource::Real(addrs) => {
                assert_eq!(
                    addrs,
                    vec![
                        "localhost:29042".to_string(),
                        "localhost:29043".to_string(),
                        "localhost:29044".to_string(),
                    ],
                    "real session must use the cluster's CQL contact points"
                );
            }
            SessionSource::Mock => panic!(
                "orchestrator must NOT use MockCqlSession when a real cluster is provided \
                 (Sprint 2 W2.2 — see specs/in-process/sprint-02-jepsen-reactivation.md)"
            ),
        }
    }

    /// Faults must reach the containers the compose file really starts. The
    /// three-node cluster used to be given the six-node cluster's names.
    #[test]
    fn faults_target_the_containers_of_the_compose_file_in_use() {
        for (nodes, file) in [
            (3, "tests/docker/jepsen-cluster.yml"),
            (6, "tests/docker/jepsen-cluster-t3.yml"),
        ] {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
            let compose = std::fs::read_to_string(&path).expect("read compose file");
            let started: Vec<&str> = compose
                .lines()
                .filter_map(|line| line.trim().strip_prefix("container_name: "))
                .filter(|name| name.contains("node"))
                .collect();
            assert_eq!(
                docker_container_names(nodes).expect("names"),
                started,
                "{file}"
            );
        }
        assert!(docker_container_names(5).is_err(), "no 5-node compose file");
    }

    /// W2.1: when no cluster is provided, the orchestrator falls back to mock.
    #[test]
    fn orchestrator_uses_mock_when_no_cluster_provided() {
        let source = resolve_session_source(None);
        assert_eq!(source, SessionSource::Mock);
    }

    #[test]
    fn multi_dc_uses_preprovisioned_fly_nodes_as_real_cql_contacts() {
        let cluster = cluster_from_preprovisioned_nodes(
            Topology::T3,
            "fdaa:0:abcd::1:9042,fdaa:0:abcd::2:9042,fdaa:0:abcd::3:9042,\
             fdaa:0:dcba::1:9042,fdaa:0:dcba::2:9042,fdaa:0:dcba::3:9042",
        )
        .expect("six Fly nodes are a valid T3 cluster");

        assert_eq!(cluster.nodes.len(), 6);
        assert_eq!(
            resolve_session_source(Some(&cluster)),
            SessionSource::Real(vec![
                "[fdaa:0:abcd::1]:9042".to_string(),
                "[fdaa:0:abcd::2]:9042".to_string(),
                "[fdaa:0:abcd::3]:9042".to_string(),
                "[fdaa:0:dcba::1]:9042".to_string(),
                "[fdaa:0:dcba::2]:9042".to_string(),
                "[fdaa:0:dcba::3]:9042".to_string(),
            ]),
            "multi-DC runs must dial the supplied Fly cluster rather than use MockCqlSession"
        );
    }

    #[tokio::test]
    async fn run_single_combination_completes() {
        // Verify that run_single_combination runs the full pipeline (workload setup,
        // run, linearizability check, invariant check) without panicking.
        //
        // Uses MockCqlSession so no real cluster is needed. The mock returns empty
        // rows for all queries, which means reads return Value(None). This is
        // consistent with a never-written register (model starts at None), so a
        // history with only reads would be linearizable. With writes also present,
        // the mock history may not be linearizable — the important invariant is
        // that the pipeline runs end-to-end without error, not that it passes.
        let dir = tempfile::tempdir().unwrap();
        let config = RunConfig {
            tier: Tier::Smoke,
            topology: None,
            nemesis: None,
            pattern: None,
            driver: None,
            concurrency: None,
            run_id: "test-run".into(),
            output_dir: dir.path().to_path_buf(),
            fly_regions: vec![],
            alert_webhook: None,
            output_json: false,
        };

        let result = run_single_combination(
            Topology::T1,
            "noop",
            "register",
            "rust",
            Concurrency::Low,
            &config,
            None,
        )
        .await
        .unwrap();

        assert_eq!(result.workload, "register");
        assert_eq!(result.nemesis, "noop");
        assert_eq!(result.driver, "rust");
        // History file should exist.
        let history_path = dir.path().join("test-run").join("T1-noop-register.jsonl");
        assert!(history_path.exists(), "history JSONL must be written");
    }

    #[tokio::test]
    async fn selected_nemesis_is_injected_and_healed() {
        use std::sync::{Arc, Mutex};

        struct RecordingNemesis(Arc<Mutex<Vec<&'static str>>>);

        #[async_trait::async_trait]
        impl crate::chaos::NemesisAction for RecordingNemesis {
            fn name(&self) -> &str {
                "recording"
            }

            async fn inject(&self, _ctx: &crate::chaos::NemesisContext) -> anyhow::Result<()> {
                self.0.lock().unwrap().push("inject");
                Ok(())
            }

            async fn heal(&self, _ctx: &crate::chaos::NemesisContext) -> anyhow::Result<()> {
                self.0.lock().unwrap().push("heal");
                Ok(())
            }
        }

        let events = Arc::new(Mutex::new(Vec::new()));
        let nemesis = RecordingNemesis(Arc::clone(&events));
        let ctx = crate::chaos::NemesisContext {
            node_ips: vec!["127.0.0.1".into()],
            ssh_user: "root".into(),
            ssh_key_path: std::path::PathBuf::from("/tmp/not-used"),
            ssh_port: 22,
            executor: crate::chaos::NemesisExecutor::Ssh,
        };

        run_nemesis_cycle(&nemesis, &ctx, Duration::ZERO)
            .await
            .expect("nemesis cycle succeeds");
        assert_eq!(*events.lock().unwrap(), ["inject", "heal"]);
    }

    fn one_op_history(
        op: crate::history::Op,
        result: crate::history::OpResult,
    ) -> crate::history::History {
        crate::history::History {
            operations: vec![crate::history::Operation {
                client_id: "c1".into(),
                invoke_us: 1,
                complete_us: 2,
                op,
                result,
            }],
        }
    }

    /// Every workload that seeds 0 and records register reads is judged from 0 by the whole
    /// verdict, not only by its own invariant.
    #[test]
    fn seeded_workloads_are_judged_from_the_value_their_setup_wrote() {
        use crate::history::{Op, OpResult};
        let registry = WorkloadRegistry::phase1();
        for (name, key) in [
            ("register", "0"),
            ("lwt-12-counter", "pk-0"),
            ("lwt-15-serial-read", "pk-0"),
            ("forward-probe", "0"),
        ] {
            let workload = registry.get(name).expect(name);
            let judge = |value| {
                let read = Op::Read { key: key.into() };
                let history = one_op_history(read, OpResult::Value(value));
                judge_history(workload, &history, Default::default(), None, None)
            };
            assert!(judge(Some(0)).passed, "{name}: reading the seed is correct");
            assert!(
                !judge(None).passed,
                "{name}: losing the seed is a violation"
            );
        }
    }

    /// The checkers accept an errored operation in any state, so a run in which every
    /// operation failed is vacuously clean. It judged nothing and must not pass.
    #[test]
    fn a_run_in_which_every_operation_failed_does_not_pass() {
        use crate::history::{Op, OpResult};
        let registry = WorkloadRegistry::phase1();
        let history = one_op_history(
            Op::Read { key: "0".into() },
            OpResult::Err("LWT requires cluster mode".into()),
        );
        let judgement = judge_history(
            registry.get("register").expect("register"),
            &history,
            Default::default(),
            None,
            None,
        );
        assert!(!judgement.passed);
        let error = judgement.setup_error.expect("the empty verdict is named");
        assert!(error.contains("LWT requires cluster mode"), "{error}");
    }

    /// A workload whose history only the transactional checker can judge, and which is clean
    /// by every other measure: linearizability is off and its invariant always holds.
    struct RequiresTransactionalChecker;

    #[async_trait::async_trait]
    impl crate::workload::Workload for RequiresTransactionalChecker {
        fn name(&self) -> &str {
            "requires-transactional-checker"
        }

        async fn setup(&self, _session: &dyn CqlSession) -> Result<()> {
            Ok(())
        }

        async fn run(
            &self,
            _session: &dyn CqlSession,
            _recorder: &mut HistoryRecorder,
            _duration: Duration,
        ) -> Result<()> {
            Ok(())
        }

        fn check_invariant(&self, _history: &crate::history::History) -> Result<()> {
            Ok(())
        }

        fn register_linearizable(&self) -> bool {
            false
        }

        fn requires_transactional_checker(&self) -> bool {
            true
        }
    }

    /// JE-1 (D2): a run whose required checker produced no verdict is a failed run with a
    /// setup error, never a pass. Every other check on this workload is clean, so before the
    /// fix the run was green on linearizability (skipped) and the invariant (vacuous) alone.
    #[test]
    fn a_required_checker_that_did_not_run_fails_the_run() {
        let history = crate::history::History { operations: vec![] };
        let judgement = judge_history(
            &RequiresTransactionalChecker,
            &history,
            crate::checker::profile::ConsistencyProfile::default(),
            None,
            None,
        );
        assert!(
            !judgement.passed,
            "a run whose required transactional checker did not run must not pass"
        );
        let setup = judgement
            .setup_error
            .expect("the missing checker must be recorded as a setup error");
        assert!(
            setup.contains("transactional checker"),
            "the setup error must name the checker that did not run: {setup}"
        );
        assert!(
            !judgement.assurance.is_confirmed(),
            "a run nothing judged must never be confirmed"
        );
    }

    /// The same history on a workload that does not require the checker stays green: the
    /// requirement, not the checker's absence, is what fails the run.
    #[test]
    fn an_optional_checker_that_did_not_run_leaves_the_run_to_the_other_checks() {
        struct Optional;
        #[async_trait::async_trait]
        impl crate::workload::Workload for Optional {
            fn name(&self) -> &str {
                "optional"
            }
            async fn setup(&self, _session: &dyn CqlSession) -> Result<()> {
                Ok(())
            }
            async fn run(
                &self,
                _session: &dyn CqlSession,
                _recorder: &mut HistoryRecorder,
                _duration: Duration,
            ) -> Result<()> {
                Ok(())
            }
            fn check_invariant(&self, _history: &crate::history::History) -> Result<()> {
                Ok(())
            }
        }
        let judgement = judge_history(
            &Optional,
            &crate::history::History { operations: vec![] },
            crate::checker::profile::ConsistencyProfile::default(),
            None,
            None,
        );
        assert!(judgement.passed);
        assert!(judgement.setup_error.is_none());
    }

    /// A workload that requires the checker and exports one of elle-checker's committed control
    /// histories as its Elle history, so the real checker decides the run.
    struct ExportsControlHistory(&'static str);

    #[async_trait::async_trait]
    impl crate::workload::Workload for ExportsControlHistory {
        fn name(&self) -> &str {
            self.0
        }
        async fn setup(&self, _session: &dyn CqlSession) -> Result<()> {
            Ok(())
        }
        async fn run(
            &self,
            _session: &dyn CqlSession,
            _recorder: &mut HistoryRecorder,
            _duration: Duration,
        ) -> Result<()> {
            Ok(())
        }
        fn check_invariant(&self, _history: &crate::history::History) -> Result<()> {
            Ok(())
        }
        fn register_linearizable(&self) -> bool {
            false
        }
        fn requires_transactional_checker(&self) -> bool {
            true
        }
        fn elle_history_edn(&self, _history: &crate::history::History) -> Result<String> {
            let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("elle-checker/test/histories")
                .join(self.0);
            std::fs::read_to_string(&path)
                .with_context(|| format!("read control history {}", path.display()))
        }
    }

    /// Run the real elle-checker for `workload` and judge the run by its outcome.
    fn judge_with_elle(workload: &dyn crate::workload::Workload) -> Judgement {
        let dir = tempfile::tempdir().unwrap();
        let history = crate::history::History { operations: vec![] };
        let checker = Ok(ElleChecker::new(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("elle-checker"),
        ));
        let elle =
            run_transactional_checker(checker, workload, &history, &dir.path().join("h.edn"));
        judge_history(
            workload,
            &history,
            crate::checker::profile::ConsistencyProfile::default(),
            Some(elle),
            None,
        )
    }

    /// JE-2: the orchestrator's verdict for a requiring workload is Elle's, both ways round.
    #[test]
    fn the_transactional_checker_decides_a_run_that_requires_it() {
        let valid = judge_with_elle(&ExportsControlHistory("known-valid.edn"));
        assert!(valid.setup_error.is_none(), "{:?}", valid.setup_error);
        assert!(valid.passed, "Elle found the control history valid");
        assert!(valid.assurance.is_confirmed());

        let invalid = judge_with_elle(&ExportsControlHistory("known-invalid-realtime.edn"));
        assert!(invalid.setup_error.is_none(), "{:?}", invalid.setup_error);
        assert!(!invalid.passed, "Elle found the control history invalid");
        let elle = invalid.elle.expect("the verdict is kept for the report");
        assert_eq!(elle.anomaly_types, vec!["G0-realtime".to_string()]);
    }

    /// D2: a requiring workload with no Elle export is a setup failure naming why.
    #[test]
    fn a_required_checker_that_could_not_run_is_a_setup_failure() {
        let judgement = judge_with_elle(&RequiresTransactionalChecker);
        assert!(!judgement.passed);
        let setup = judgement.setup_error.expect("a setup error");
        assert!(setup.contains("no Elle history export"), "{setup}");
    }

    /// D2: a checker directory that does not parse is a setup failure, never a skipped check.
    #[test]
    fn an_unparseable_checker_directory_is_a_setup_failure() {
        let dir = tempfile::tempdir().unwrap();
        let history = crate::history::History { operations: vec![] };
        let checker = ElleChecker::from_vars(|_| Some(String::new()));
        let elle = run_transactional_checker(
            checker,
            &ExportsControlHistory("known-valid.edn"),
            &history,
            &dir.path().join("h.edn"),
        );
        let judgement = judge_history(
            &ExportsControlHistory("known-valid.edn"),
            &history,
            crate::checker::profile::ConsistencyProfile::default(),
            Some(elle),
            None,
        );
        assert!(!judgement.passed);
        let setup = judgement.setup_error.expect("a setup error");
        assert!(setup.contains(crate::checker::elle::DIR_VAR), "{setup}");
    }

    #[tokio::test]
    async fn named_nemesis_refuses_to_run_against_the_mock_cluster() {
        let dir = tempfile::tempdir().unwrap();
        let config = RunConfig {
            tier: Tier::Smoke,
            topology: None,
            nemesis: None,
            pattern: None,
            driver: None,
            concurrency: None,
            run_id: "mock-fault".into(),
            output_dir: dir.path().to_path_buf(),
            fly_regions: vec![],
            alert_webhook: None,
            output_json: false,
        };

        let error = run_single_combination(
            Topology::T1,
            "partition-halves",
            "register",
            "rust",
            Concurrency::Low,
            &config,
            None,
        )
        .await
        .expect_err("a named fault must never silently run against MockCqlSession");
        assert!(error.to_string().contains("requires a live cluster"));
    }
}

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

//! Subsystem runtime manager.
//!
//! Each subsystem gets its own tokio runtime so work on one path cannot
//! starve another.  The main runtime is supervisor-only.
//! Correctness: a consensus panic is recorded before unwinding continues; the
//! process remains alive and client-facing gates fail closed.
//! Last revised: 2026-12-14
//! Last changed: CQL and data runtimes default to one worker per core instead of 8.

use std::sync::Arc;
use std::time::Duration;

/// Resolve a positive-`usize` runtime tunable: `default` when unset, the value
/// when it is a whole number of at least one, and an error naming `env_key`
/// otherwise.
///
/// A zero, negative or non-numeric value used to fall back to the default
/// silently, so a typo left a node running with a thread count nobody chose.
/// Pure (the lookup happens at the call site) so it is testable without racy
/// `set_var` in parallel tests.
fn resolve_positive_usize(
    env_key: &str,
    env_val: Option<String>,
    default: usize,
) -> Result<usize, String> {
    let Some(raw) = env_val else {
        return Ok(default);
    };
    match raw.trim().parse::<usize>() {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(format!(
            "{env_key} = {raw:?} is not a whole number of at least one"
        )),
    }
}

/// Worker-thread and blocking-pool sizes for every subsystem runtime.
///
/// Each value comes from its `FERROSA_*` environment variable, which the
/// `[runtime]` section of `ferrosa.toml` pins at startup (TOML wins). Unset
/// values keep the defaults below; a malformed one is an error naming its
/// variable, so startup refuses it instead of running with a guess.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// `FERROSA_RAFT_RUNTIME_THREADS`, default 8.
    pub raft_threads: usize,
    /// `FERROSA_DATA_RUNTIME_THREADS`, default one per detected core.
    pub data_threads: usize,
    /// `FERROSA_CQL_RUNTIME_THREADS`, default one per detected core.
    pub cql_threads: usize,
    /// `FERROSA_BACKGROUND_RUNTIME_THREADS`, default 2.
    pub background_threads: usize,
    /// `FERROSA_DATA_MAX_BLOCKING`, default `max(cores * 8, 8)`.
    pub data_max_blocking: usize,
    /// `FERROSA_CQL_MAX_BLOCKING`, default `max(cores * 2, 4)`.
    pub cql_max_blocking: usize,
    /// `FERROSA_BACKGROUND_MAX_BLOCKING`, default `max(cores * 2, 4)`.
    pub background_max_blocking: usize,
    /// `FERROSA_CQL_BLOCKING_KEEP_ALIVE_SECS`, default 10 s (tokio's own).
    pub cql_blocking_keep_alive: Duration,
}

impl RuntimeConfig {
    /// Resolve every runtime tunable through `lookup` (an env reader in
    /// production, a map in tests). `cores` sizes the CQL and data worker
    /// defaults and the blocking-pool defaults.
    pub fn resolve(lookup: impl Fn(&str) -> Option<String>, cores: usize) -> Result<Self, String> {
        assert!(cores > 0, "detected core count must be at least one");
        let get = |key: &str, default: usize| resolve_positive_usize(key, lookup(key), default);
        // Explicit blocking-pool ceilings (t_88223ad0). Left unset, tokio
        // defaults to 512 blocking threads per runtime; a full-table ALLOW
        // FILTERING scan then admits hundreds of blocking producers that
        // oversubscribe the cores and starve raft heartbeats into a CheckQuorum
        // step-down. These ceilings are a cores-derived BACKSTOP; the tight
        // per-scan CPU bound is the ferrosa-sched pool (cores - reserved),
        // which scan producers route through (T0.3). The raft runtime is
        // intentionally NOT capped — consensus must never be throttled.
        //
        // cql IS capped. CQL login offloads cost-12 bcrypt (~200 ms of pure
        // CPU) to this pool via `connection.rs::authenticate_off_runtime`, so
        // a burst of concurrent logins would otherwise admit up to 512
        // CPU-bound threads that starve the very workers serving them.
        //
        // The request-path runtimes (CQL and data) default to one worker per
        // core, tokio's own default. A fixed 8 each oversubscribed small hosts:
        // on 4 vCPUs the lab profile spent 13.8% of CPU switching and waking
        // those workers (t_a3a1bea4). Raft stays fixed; it is isolation, not
        // throughput.
        Ok(Self {
            raft_threads: get("FERROSA_RAFT_RUNTIME_THREADS", 8)?,
            data_threads: get("FERROSA_DATA_RUNTIME_THREADS", cores)?,
            cql_threads: get("FERROSA_CQL_RUNTIME_THREADS", cores)?,
            background_threads: get("FERROSA_BACKGROUND_RUNTIME_THREADS", 2)?,
            data_max_blocking: get("FERROSA_DATA_MAX_BLOCKING", (cores * 8).max(8))?,
            cql_max_blocking: get("FERROSA_CQL_MAX_BLOCKING", (cores * 2).max(4))?,
            background_max_blocking: get("FERROSA_BACKGROUND_MAX_BLOCKING", (cores * 2).max(4))?,
            // Tokio's default is 10 s, so the default here is a no-op unless
            // the knob is set — but it makes the reuse window tunable. A bursty
            // blocking workload (CQL auth's bcrypt) reuses its threads across a
            // shorter gap instead of re-creating them after every one.
            cql_blocking_keep_alive: Duration::from_secs(get(
                "FERROSA_CQL_BLOCKING_KEEP_ALIVE_SECS",
                10,
            )? as u64),
        })
    }

    /// Resolve from the process environment and the detected core count.
    pub fn from_env() -> Result<Self, String> {
        Self::resolve(|key| std::env::var(key).ok(), detected_cores())
    }
}

/// Detected CPU parallelism, falling back to a single core.
fn detected_cores() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// Holds dedicated tokio runtimes for each subsystem.
///
/// Created once at startup and threaded through the initialization sequence.
/// Each runtime is `Arc`-wrapped so handles can be cheaply cloned into
/// subsystem components.
pub struct RuntimeManager {
    /// Raft consensus: openraft tasks, Raft lane IO, vote/heartbeat handlers.
    /// Must NEVER run bootstrap streaming, S3 sync, or data-path handlers.
    pub raft: Arc<tokio::runtime::Runtime>,
    /// Internode data path: read/write forwarding, bootstrap streaming, repair.
    pub data: Arc<tokio::runtime::Runtime>,
    /// Client CQL protocol path: accept loop, connection handlers, request dispatch.
    pub cql: Arc<tokio::runtime::Runtime>,
    /// Low-priority service work: seed retries, web/graph/sparql listeners,
    /// periodic maintenance coordinators, and one-shot warnings.
    pub background: Arc<tokio::runtime::Runtime>,
}

/// Build the CQL client-protocol runtime.
///
/// Extracted so the blocking-pool ceiling — the fix that keeps a burst of
/// cost-12 bcrypt logins from admitting hundreds of CPU-bound threads — is
/// functionally verifiable rather than only observable at process start.
///
/// Worker threads serve the accept loop, per-connection handlers and request
/// dispatch. The *blocking* pool is what CQL login offloads bcrypt onto via
/// `ferrosa-cql`'s `authenticate_off_runtime`; left unbounded it admits up to
/// tokio's default 512 threads, so `max_blocking` caps it and `keep_alive`
/// tunes how long an idle thread is reused before it exits.
fn build_cql_runtime(
    worker_threads: usize,
    max_blocking: usize,
    keep_alive: std::time::Duration,
) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(max_blocking)
        .thread_keep_alive(keep_alive)
        .thread_name("cql-rt")
        .enable_all()
        .build()
        .expect("cql runtime")
}

impl RuntimeManager {
    /// Build all subsystem runtimes from a resolved [`RuntimeConfig`].
    pub fn new(config: &RuntimeConfig) -> Self {
        let raft = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(config.raft_threads)
                .thread_name("raft-rt")
                .enable_all()
                .build()
                .expect("raft runtime"),
        );

        let data = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(config.data_threads)
                .max_blocking_threads(config.data_max_blocking)
                .thread_name("data-rt")
                .enable_all()
                .build()
                .expect("data runtime"),
        );

        let cql = Arc::new(build_cql_runtime(
            config.cql_threads,
            config.cql_max_blocking,
            config.cql_blocking_keep_alive,
        ));

        let background = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(config.background_threads)
                .max_blocking_threads(config.background_max_blocking)
                .thread_name("background-rt")
                .enable_all()
                .build()
                .expect("background runtime"),
        );

        Self {
            raft,
            data,
            cql,
            background,
        }
    }

    /// Pin the subsystem runtimes to the process lifetime so they are never
    /// dropped on the `#[tokio::main]` async stack.
    ///
    /// Dropping a tokio `Runtime` from within an async context panics
    /// ("Cannot drop a runtime in a context where blocking is not allowed").
    /// `main` holds this `RuntimeManager` (and its `Arc<Runtime>` clones flow
    /// into `ModeController`, `PeerManager`, spawned tasks, …) as locals on the
    /// async stack. On *any* early-error return — a listener bind failing, a
    /// startup step returning `Err(_)` — those locals unwind and the last
    /// surviving `Arc<Runtime>` clone drops in async context, firing that panic
    /// *before* the real error is reported and masking it (issue #172, which
    /// fixed the same trap for the S3 upload runtime).
    ///
    /// Leaking one extra `Arc` clone of each runtime keeps every strong count
    /// ≥ 1 for the life of the process, so no `Runtime::drop` ever runs on the
    /// async stack. The runtimes must live until exit anyway; the OS reclaims
    /// them. Call this once, immediately after [`RuntimeManager::new`].
    pub fn leak_for_process_lifetime(&self) {
        std::mem::forget(self.raft.clone());
        std::mem::forget(self.data.clone());
        std::mem::forget(self.cql.clone());
        std::mem::forget(self.background.clone());
    }

    /// Graceful shutdown in reverse dependency order.
    #[allow(dead_code)] // Will be called from shutdown path.
    pub fn shutdown_all(self, timeout: Duration) {
        if let Ok(rt) = Arc::try_unwrap(self.data) {
            rt.shutdown_timeout(timeout);
        }
        if let Ok(rt) = Arc::try_unwrap(self.cql) {
            rt.shutdown_timeout(timeout);
        }
        if let Ok(rt) = Arc::try_unwrap(self.background) {
            rt.shutdown_timeout(timeout);
        }
        if let Ok(rt) = Arc::try_unwrap(self.raft) {
            rt.shutdown_timeout(timeout);
        }
    }
}

/// The runtime whose panic means this node can no longer be a cluster member.
const CONSENSUS_RUNTIME_THREAD: &str = "raft-rt";

/// Did a panic originate on the dedicated consensus runtime?
///
/// A Rust panic unwinds one thread. For most of them that is the right scope —
/// CQL already wraps request handling in `catch_unwind` so a bad request kills
/// a connection, not a node. For consensus it is exactly wrong: when the raft
/// runtime dies the node stops replicating, loses its RaftAppendEntries
/// handler, and keeps answering CQL with whatever stale state it holds.
///
/// That happened here (2026-08-20, node1): a panic inside openraft left the
/// process alive for hours, logging `no handler registered` every 3.5 seconds
/// while serving `keyspace 'agent_memory' not found` to every client. launchd's
/// `KeepAlive { Crashed = true }` never fired because nothing crashed.
///
/// Matching is exact. `raft-log-store` is the sled blocking pool and has its
/// own error path.
pub(crate) fn is_consensus_runtime(thread_name: Option<&str>) -> bool {
    thread_name == Some(CONSENSUS_RUNTIME_THREAD)
}

/// Record a consensus panic in bounded shared state and return to the caller.
///
/// Kept separate from the process-global hook so the survival contract can be
/// tested without racing other tests' panic hooks.
fn record_consensus_panic(
    health: &ferrosa_cluster::ConsensusHealth,
    thread_name: Option<&str>,
    payload: &str,
    location: Option<(&str, u32, u32)>,
) -> bool {
    if !is_consensus_runtime(thread_name) {
        return false;
    }
    match location {
        Some((file, line, column)) => health.fail(
            "raft-runtime-panic",
            format_args!(
                "thread={} at {file}:{line}:{column}: {payload}",
                thread_name.unwrap_or("unnamed")
            ),
        ),
        None => health.fail(
            "raft-runtime-panic",
            format_args!(
                "thread={} at <unknown>: {payload}",
                thread_name.unwrap_or("unnamed")
            ),
        ),
    }
}

/// Install bounded supervision for a consensus-runtime panic.
///
/// The process deliberately remains alive: readiness closes, new and existing
/// CQL data operations return typed retriable errors, while protocol health
/// remains responsive for diagnosis. Consensus output is deliberately capped;
/// the prior hook is chained only for unrelated panics whose normal handling
/// this supervisor must not change.
pub fn install_consensus_panic_hook(health: Arc<ferrosa_cluster::ConsensusHealth>) {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let current = std::thread::current();
        let name = current.name();
        let payload = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        let location = info
            .location()
            .map(|location| (location.file(), location.line(), location.column()));
        let consensus_thread = is_consensus_runtime(name);
        let first_failure = record_consensus_panic(&health, name, payload, location);
        if consensus_thread {
            if !first_failure {
                return;
            }
            let detail = health
                .failure()
                .map(ferrosa_cluster::ConsensusFailure::detail)
                .unwrap_or("consensus failure detail unavailable");
            // Synchronous, so the line reaches the log file even if the
            // process dies before the buffered writer drains.
            crate::lifecycle::write_line(&format!(
                "FATAL: consensus runtime failed; process remains alive in fail-closed mode; \
readiness=503; CQL data operations=OVERLOADED; detail={detail}"
            ));
        } else {
            previous(info);
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic on the consensus runtime must fail the consensus health gate
    /// without terminating the process.
    ///
    /// Observed on node1 of the local three-node cluster, 2026-08-20. The raft
    /// thread panicked inside openraft:
    ///
    ///     thread 'raft-rt' panicked at raft_core.rs:769:35:
    ///     index out of bounds: the len is 0 but the index is 18446744073709551615
    ///
    /// A panic unwinds only its own thread, so the process stayed alive. What
    /// died with that thread was the node's participation in the cluster: the
    /// RaftAppendEntries handler went with it, and the leader logged
    ///
    ///     WARN no handler registered msg_type=RaftAppendEntries
    ///
    /// every 3.5 seconds for hours, into a file nobody was reading. The node
    /// kept accepting CQL connections the whole time and answered every query
    /// with `keyspace 'agent_memory' not found`, because it could no longer
    /// receive schema. A live endpoint returning a wrong answer is worse than a
    /// dead one: clients cannot fail over from it.
    ///
    /// The corrected contract keeps the diagnostic surface alive but makes
    /// readiness and CQL data operations fail closed from shared health state.
    #[test]
    fn a_panic_on_the_consensus_runtime_fails_health_and_returns() {
        let health = std::sync::Arc::new(ferrosa_cluster::ConsensusHealth::new());

        let first_failure = record_consensus_panic(
            &health,
            Some("raft-rt"),
            "index out of bounds: len is 0",
            Some(("raft_core.rs", 769, 35)),
        );

        assert!(
            first_failure,
            "the exact consensus runtime must be supervised"
        );
        assert!(
            !record_consensus_panic(&health, Some("raft-rt"), "repeat", None),
            "repeat panics must not own another FATAL emission"
        );
        assert!(!health.is_healthy());
        let failure = health.failure().expect("bounded diagnostic is retained");
        assert!(failure.detail().contains("raft_core.rs:769:35"));
        assert!(failure.detail().contains("len is 0"));
        assert!(failure.detail().len() <= 1024, "diagnostic must be bounded");
        // Reaching this assertion is the process-survival contract: the
        // recorder returns instead of aborting or panicking.
        assert_eq!(health.failure_count(), 2);
    }

    /// Exercise the real process-global hook in a child test process. The old
    /// implementation aborted here; the child now joins the panicked Raft
    /// worker, observes failed health, and exits successfully.
    #[test]
    fn consensus_panic_hook_keeps_child_process_alive() {
        const CHILD_ENV: &str = "FERROSA_TEST_CONSENSUS_PANIC_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            let health = Arc::new(ferrosa_cluster::ConsensusHealth::new());
            install_consensus_panic_hook(health.clone());
            for attempt in 0..2 {
                let result = std::thread::Builder::new()
                    .name(CONSENSUS_RUNTIME_THREAD.into())
                    .spawn(move || panic!("synthetic bounded consensus failure {attempt}"))
                    .expect("spawn named consensus worker")
                    .join();
                assert!(
                    result.is_err(),
                    "the worker panic must still unwind its thread"
                );
            }
            assert!(!health.is_healthy(), "the hook must close shared health");
            assert_eq!(health.failure_count(), 2);
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::tests::consensus_panic_hook_keeps_child_process_alive",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .output()
            .expect("launch isolated panic-hook test process");
        assert!(
            output.status.success(),
            "consensus panic must not abort the process: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            stderr.matches("FATAL: consensus runtime failed").count(),
            1,
            "only the first failure source may emit the bounded operator diagnostic: {stderr}"
        );
        assert!(
            stderr.len() <= 1_280,
            "the isolated operator diagnostic must remain bounded: {} bytes",
            stderr.len()
        );
    }

    /// Runtimes whose panic is survivable must NOT take the node down.
    ///
    /// CQL already wraps request handling in catch_unwind, so one bad request
    /// kills a connection rather than a process. Aborting on those would turn a
    /// contained fault into an outage — the opposite mistake, and an easy one
    /// to make while fixing the first.
    #[test]
    fn a_panic_on_a_request_runtime_is_not_fatal() {
        assert!(!is_consensus_runtime(Some("cql-rt")));
        assert!(!is_consensus_runtime(Some("data-rt")));
        assert!(!is_consensus_runtime(Some("background-rt")));
    }

    /// An unnamed thread is not assumed fatal. Tokio names its workers, so an
    /// unnamed panic is something else entirely, and guessing would make every
    /// unrelated library panic an outage.
    #[test]
    fn an_unnamed_thread_is_not_fatal() {
        assert!(!is_consensus_runtime(None));
        assert!(!is_consensus_runtime(Some("")));
    }

    /// Matching must be exact. A substring match on "raft" would catch
    /// "raft-log-store", which is a blocking pool for sled IO -- a panic there
    /// is a storage error, not a consensus failure.
    #[test]
    fn matching_is_exact_not_a_substring() {
        assert!(
            !is_consensus_runtime(Some("raft-log-store")),
            "the sled blocking pool is not the consensus runtime"
        );
        assert!(!is_consensus_runtime(Some("raft-rt-something-else")));
    }

    /// T0.2 (t_88223ad0): the runtime tunable parser prefers a valid env value
    /// over the default, uses the default only when unset, and refuses a
    /// zero, negative or non-numeric value with the variable named (it used
    /// to fall back to the default silently). Pure — no `set_var`.
    #[test]
    fn resolve_positive_usize_takes_a_valid_value_and_refuses_a_malformed_one() {
        const KEY: &str = "FERROSA_CQL_RUNTIME_THREADS";
        assert_eq!(resolve_positive_usize(KEY, Some("16".into()), 8), Ok(16));
        assert_eq!(resolve_positive_usize(KEY, None, 8), Ok(8), "unset");
        assert_eq!(
            resolve_positive_usize(KEY, Some("  4  ".into()), 8),
            Ok(4),
            "surrounding whitespace is trimmed"
        );
        for bad in ["0", "-1", "garbage", "1.5", ""] {
            let err = resolve_positive_usize(KEY, Some(bad.into()), 8).unwrap_err();
            assert!(err.contains(KEY), "{bad:?}: {err}");
        }
    }

    /// Every runtime variable is checked, not only the worker counts: a
    /// malformed value anywhere fails the whole resolve with its name.
    #[test]
    fn runtime_config_refuses_a_malformed_value_in_any_variable() {
        const KEYS: [&str; 8] = [
            "FERROSA_RAFT_RUNTIME_THREADS",
            "FERROSA_DATA_RUNTIME_THREADS",
            "FERROSA_CQL_RUNTIME_THREADS",
            "FERROSA_BACKGROUND_RUNTIME_THREADS",
            "FERROSA_DATA_MAX_BLOCKING",
            "FERROSA_CQL_MAX_BLOCKING",
            "FERROSA_BACKGROUND_MAX_BLOCKING",
            "FERROSA_CQL_BLOCKING_KEEP_ALIVE_SECS",
        ];
        for key in KEYS {
            let err =
                RuntimeConfig::resolve(|k| (k == key).then(|| "0".to_string()), 4).unwrap_err();
            assert!(err.contains(key), "{key}: {err}");
        }
        // Positive control: the same lookup with a valid value resolves.
        for key in KEYS {
            assert!(RuntimeConfig::resolve(|k| (k == key).then(|| "3".to_string()), 4).is_ok());
        }
    }

    /// The defaults on a 4-core node, the lab's DB host shape.
    #[test]
    fn runtime_config_defaults_on_four_cores() {
        let config = RuntimeConfig::resolve(|_| None, 4).unwrap();
        assert_eq!(
            config,
            RuntimeConfig {
                raft_threads: 8,
                data_threads: 4,
                cql_threads: 4,
                background_threads: 2,
                data_max_blocking: 32,
                cql_max_blocking: 8,
                background_max_blocking: 8,
                cql_blocking_keep_alive: Duration::from_secs(10),
            }
        );
    }

    /// The request-path runtimes (CQL and data) default to one worker per
    /// detected core, tokio's own default. A fixed 8 each put 16 request-path
    /// workers on a 4-vCPU host, and the lab profile (lab-3way-20261213,
    /// t_a3a1bea4) spent 13.8% of CPU in context switches and wakeups on those
    /// two runtimes. An explicit `FERROSA_{CQL,DATA}_RUNTIME_THREADS` still wins.
    #[test]
    fn request_path_runtimes_default_to_one_worker_per_core() {
        for cores in [1usize, 2, 4, 8, 16, 64] {
            let config = RuntimeConfig::resolve(|_| None, cores).unwrap();
            assert_eq!(
                (config.cql_threads, config.data_threads),
                (cores, cores),
                "cores={cores}"
            );
            // Raft stays fixed: consensus is isolated, not sized to load.
            assert_eq!(config.raft_threads, 8, "cores={cores}");
        }
        let pinned = RuntimeConfig::resolve(
            |k| {
                matches!(
                    k,
                    "FERROSA_CQL_RUNTIME_THREADS" | "FERROSA_DATA_RUNTIME_THREADS"
                )
                .then(|| "8".to_string())
            },
            4,
        )
        .unwrap();
        assert_eq!((pinned.cql_threads, pinned.data_threads), (8, 8));
    }

    /// The data/background blocking ceilings scale with cores and never collapse
    /// below their floors, so a small node still admits enough blocking I/O.
    #[test]
    fn blocking_ceilings_scale_with_cores_and_have_floors() {
        for cores in [1usize, 2, 4, 8, 16] {
            let config = RuntimeConfig::resolve(|_| None, cores).unwrap();
            let data = config.data_max_blocking;
            let background = config.background_max_blocking;
            assert!(data >= 8, "data ceiling floors at 8 (cores={cores})");
            assert!(
                background >= 4,
                "background ceiling floors at 4 (cores={cores})"
            );
            assert!(
                data < 512,
                "data ceiling must be well below tokio's 512 default"
            );
            assert!(
                data >= background,
                "data path needs at least as much as background"
            );
        }
        assert_eq!(
            detected_cores().max(1),
            detected_cores(),
            "detected cores is >= 1"
        );
    }

    /// Regression (issue #172): dropping a `RuntimeManager` — and therefore its
    /// `Arc<Runtime>` fields — inside an async context must NOT panic once the
    /// runtimes have been pinned for the process lifetime. Before the fix, an
    /// early-error return from the async `#[tokio::main]` dropped the last
    /// `Arc<Runtime>` on the async stack, firing "Cannot drop a runtime in a
    /// context where blocking is not allowed" and masking the real error.
    ///
    /// This test runs on the default current-thread test runtime (an async
    /// context); the `drop(rm)` below would panic without
    /// `leak_for_process_lifetime`.
    #[tokio::test]
    async fn dropping_manager_in_async_context_does_not_panic_after_leak() {
        // Keep the runtimes tiny — we only care about the drop behavior.
        let config = RuntimeConfig::resolve(|_| Some("1".to_string()), 1).unwrap();
        let rm = RuntimeManager::new(&config);
        rm.leak_for_process_lifetime();
        // Would panic in this async context if the leak did not keep a strong
        // ref alive; reaching the assertion means no panic occurred.
        drop(rm);
    }

    /// The CQL blocking pool honors its ceiling. CQL login runs cost-12 bcrypt
    /// on it (`authenticate_off_runtime`); uncapped, a burst of concurrent logins
    /// admits up to tokio's default 512 CPU-bound threads. With a ceiling of 2,
    /// 32 blocking jobs must never run more than 2 concurrently.
    #[test]
    fn cql_blocking_pool_respects_its_ceiling() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let rt = build_cql_runtime(2, 2, std::time::Duration::from_secs(1));
        let concurrent = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));

        let handles: Vec<_> = (0..32)
            .map(|_| {
                let concurrent = Arc::clone(&concurrent);
                let peak = Arc::clone(&peak);
                rt.spawn_blocking(move || {
                    let now = concurrent.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(now, Ordering::AcqRel);
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    concurrent.fetch_sub(1, Ordering::AcqRel);
                })
            })
            .collect();

        rt.block_on(async {
            for h in handles {
                h.await.expect("blocking job panicked");
            }
        });

        let observed = peak.load(Ordering::Acquire);
        assert!(
            observed <= 2,
            "CQL blocking pool exceeded its ceiling of 2 (observed peak {observed})"
        );
        assert!(
            observed == 2,
            "expected the pool to actually reach its ceiling (observed peak {observed}) — \
             the test may not be exercising real concurrency"
        );
    }
}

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

//! Module: Export Raft consensus liveness (term, leadership, election-storm
//!   counter) as Prometheus metrics.
//! Correctness: Correct when `render_prometheus` emits the four series in
//!   text-exposition format, and `run_consensus_metrics_poller` publishes the
//!   term/leadership derived from `raft.current_leader()` (the same source
//!   `/readyz` trusts), not the raw `metrics().state` snapshot.
//! Last revised: 2026-08-27
//! Last changed: The dedicated poller now watches OpenRaft metrics changes and
//!   publishes Fatal/channel-closed state before any leader query.
//!
//! # Why `current_leader()` not `metrics().state`
//!
//! `/readyz` gates on `raft.current_leader().await.is_some()` and is reliable.
//! The raw `RaftMetrics.state`/`current_term` snapshot did not reflect
//! leadership in ferrosa's formation path (is-leader read 0 on the leader), so
//! the poller compares `current_leader()` against this node's own id
//! (`metrics().id`) instead.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use openraft::{Raft, RaftTypeConfig};
use tokio_util::sync::CancellationToken;

/// Latest Raft `current_term` observed by the poller (0 before the first poll).
static RAFT_CURRENT_TERM: AtomicU64 = AtomicU64::new(0);
/// `1` if this node was the Raft leader at the last poll, else `0`.
static RAFT_IS_LEADER: AtomicU64 = AtomicU64::new(0);
/// `1` if a Raft leader was known cluster-wide at the last poll, else `0`.
static RAFT_HAS_LEADER: AtomicU64 = AtomicU64::new(0);

/// How often the poller samples leadership.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

fn record_fatal_state<E: std::fmt::Display>(
    health: &crate::consensus_health::ConsensusHealth,
    running_state: &Result<(), E>,
) -> Option<bool> {
    let Err(fatal) = running_state else {
        return None;
    };
    Some(health.fail("openraft-fatal", format_args!("{fatal}")))
}

/// Publish the latest Raft liveness sample. Cheap; `Relaxed` because each field
/// is an independent last-writer-wins sample.
pub fn record_raft_state(current_term: u64, is_leader: bool, has_leader: bool) {
    RAFT_CURRENT_TERM.store(current_term, Ordering::Relaxed);
    RAFT_IS_LEADER.store(u64::from(is_leader), Ordering::Relaxed);
    RAFT_HAS_LEADER.store(u64::from(has_leader), Ordering::Relaxed);
}

/// Latest observed Raft `current_term` (0 before the first poll).
pub fn raft_current_term() -> u64 {
    RAFT_CURRENT_TERM.load(Ordering::Relaxed)
}

/// Whether this node was the Raft leader at the last poll.
pub fn raft_is_leader() -> bool {
    RAFT_IS_LEADER.load(Ordering::Relaxed) != 0
}

/// Whether a Raft leader was known at the last poll.
pub fn raft_has_leader() -> bool {
    RAFT_HAS_LEADER.load(Ordering::Relaxed) != 0
}

/// Pure leadership decision: this node leads iff `current_leader()` names it.
/// Separated so the mapping is unit-testable without a live Raft.
pub fn is_self_leader(current_leader: Option<u64>, my_id: u64) -> bool {
    current_leader == Some(my_id)
}

/// Poll Raft leadership once per second (`POLL_INTERVAL`) and publish it, until
/// cancelled. Spawned per cluster-mode node alongside — but independent of — the
/// election guard, so the metric surface outlives the ADR-012 guard.
///
/// Leadership comes from `current_leader()` (the reliable `/readyz` source);
/// the term comes from the metrics snapshot.
pub async fn run_consensus_metrics_poller<C>(
    raft: Arc<Raft<C>>,
    cancel: CancellationToken,
    health: Arc<crate::consensus_health::ConsensusHealth>,
) where
    C: RaftTypeConfig<NodeId = u64>,
{
    let mut metrics_rx = raft.metrics();
    loop {
        let metrics = metrics_rx.borrow().clone();
        if let Some(first_failure) = record_fatal_state(&health, &metrics.running_state) {
            let fatal = metrics
                .running_state
                .as_ref()
                .expect_err("record_fatal_state only succeeds for Err");
            if first_failure {
                tracing::error!(
                    error = %fatal,
                    "FATAL: OpenRaft stopped; readiness and CQL data operations are disabled"
                );
            }
            return;
        }
        let leader = raft.current_leader().await;
        let is_leader = is_self_leader(leader, metrics.id);
        record_raft_state(metrics.current_term, is_leader, leader.is_some());

        tokio::select! {
            _ = cancel.cancelled() => return,
            changed = metrics_rx.changed() => {
                if changed.is_err() {
                    if cancel.is_cancelled() {
                        return;
                    }
                    let first_failure = health.fail(
                        "openraft-metrics-closed",
                        format_args!("OpenRaft metrics channel closed without a healthy shutdown signal"),
                    );
                    if first_failure {
                        tracing::error!(
                            "FATAL: OpenRaft metrics channel closed; readiness and CQL data operations are disabled"
                        );
                    }
                    return;
                }
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }
}

/// Render the Raft consensus metrics in Prometheus text-exposition format.
///
/// The storm counter is read through
/// [`super::election_guard::election_storm_term_jumps_total`]; the term/leader
/// gauges reflect the last [`run_consensus_metrics_poller`] sample.
pub fn render_prometheus() -> String {
    format_metrics(
        raft_current_term(),
        raft_is_leader(),
        raft_has_leader(),
        super::election_guard::election_storm_term_jumps_total(),
    )
}

/// Pure formatter — separated from the atomics so it can be unit-tested against
/// exact output without racing the process globals.
fn format_metrics(
    current_term: u64,
    is_leader: bool,
    has_leader: bool,
    storm_jumps: u64,
) -> String {
    let leader = u64::from(is_leader);
    let has = u64::from(has_leader);
    format!(
        "# HELP ferrosa_raft_current_term Latest observed Raft current_term on this node.\n\
         # TYPE ferrosa_raft_current_term gauge\n\
         ferrosa_raft_current_term {current_term}\n\
         # HELP ferrosa_raft_is_leader 1 if this node was the Raft leader at the last poll, else 0.\n\
         # TYPE ferrosa_raft_is_leader gauge\n\
         ferrosa_raft_is_leader {leader}\n\
         # HELP ferrosa_raft_has_leader 1 if a Raft leader was known at the last poll, else 0.\n\
         # TYPE ferrosa_raft_has_leader gauge\n\
         ferrosa_raft_has_leader {has}\n\
         # HELP ferrosa_raft_election_storm_term_jumps_total Election-storm detections (P0-17/P0-19 watchdog); non-zero should alert.\n\
         # TYPE ferrosa_raft_election_storm_term_jumps_total counter\n\
         ferrosa_raft_election_storm_term_jumps_total {storm_jumps}\n"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openraft_fatal_state_closes_health_without_panicking() {
        let health = crate::consensus_health::ConsensusHealth::new();
        assert_eq!(
            record_fatal_state(&health, &Err::<(), _>("storage apply failed")),
            Some(true)
        );
        assert_eq!(
            record_fatal_state(&health, &Err::<(), _>("second source")),
            Some(false),
            "only the first fatal source owns operator output"
        );
        assert!(!health.is_healthy());
        assert_eq!(health.failure().unwrap().kind(), "openraft-fatal");
        assert_eq!(health.failure().unwrap().detail(), "storage apply failed");
        assert_eq!(health.failure_count(), 2);
    }

    #[test]
    fn is_self_leader_matches_only_own_id() {
        assert!(is_self_leader(Some(7), 7));
        assert!(!is_self_leader(Some(7), 9));
        assert!(!is_self_leader(None, 7));
    }

    #[test]
    fn format_metrics_emits_all_series() {
        let out = format_metrics(5, true, true, 0);
        assert!(out.contains("\nferrosa_raft_current_term 5\n"), "{out}");
        assert!(out.contains("\nferrosa_raft_is_leader 1\n"), "{out}");
        assert!(out.contains("\nferrosa_raft_has_leader 1\n"), "{out}");
        assert!(
            out.contains("\nferrosa_raft_election_storm_term_jumps_total 0\n"),
            "{out}"
        );
        assert!(out.contains("# TYPE ferrosa_raft_is_leader gauge"), "{out}");
    }

    #[test]
    fn format_metrics_follower_with_known_leader() {
        // A follower: is_leader 0 but has_leader 1.
        let out = format_metrics(3, false, true, 2);
        assert!(out.contains("\nferrosa_raft_is_leader 0\n"), "{out}");
        assert!(out.contains("\nferrosa_raft_has_leader 1\n"), "{out}");
        assert!(
            out.contains("\nferrosa_raft_election_storm_term_jumps_total 2\n"),
            "{out}"
        );
    }

    #[test]
    fn record_and_render_round_trip() {
        // Only test that writes the process globals — no sibling races it.
        record_raft_state(42, true, true);
        assert_eq!(raft_current_term(), 42);
        assert!(raft_is_leader());
        assert!(raft_has_leader());
        let out = render_prometheus();
        assert!(out.contains("\nferrosa_raft_current_term 42\n"), "{out}");
        assert!(out.contains("\nferrosa_raft_is_leader 1\n"), "{out}");
    }
}

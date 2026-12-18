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

//! Action execution: the quarantine remediation and the FMEA #1 safety rail.
//!
//! The pure [`decide`](super::decide::decide) core already refuses to *select*
//! a quarantine when no healthy replica can refill (it returns
//! [`Action::Escalate`] instead). This module performs the side effects for a
//! chosen action and **re-checks the safety invariant at the point of the
//! move** — defence in depth: even a mis-built snapshot cannot cause data
//! loss, because the executor independently verifies the posture before it
//! moves a single byte (FMEA #1).

use crate::engine::StorageEngine;

use super::decide::{Action, EscalateReason};
use super::metrics;
use super::snapshot::{ReplicaPosture, TableKey};

/// Outcome of executing one action — fed back into the controller's ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionOutcome {
    /// Quarantine succeeded: these generations were moved to `quarantine/`.
    /// A refill from a healthy replica is scheduled (hook, see below).
    Quarantined {
        table: TableKey,
        generations: Vec<u64>,
    },
    /// The action could not be performed safely or hit an error. The issue
    /// is escalated: health = degraded, files left in place.
    Escalated { table: TableKey, reason: String },
    /// A remediation the controller had to run itself (and could not) failed
    /// before it changed anything. Files are left in place.
    Failed { table: TableKey, reason: String },
    /// Rebuilds of `indexes` of the table's vector indexes were started; the
    /// next ticks verify they cleared.
    VectorRebuildStarted { table: TableKey, indexes: usize },
    /// The object store's copies of these generations passed the loader's own
    /// validation, were promoted into place, and the generations are live again.
    /// The corrupt files they replaced are preserved under `quarantine/`.
    Recovered {
        table: TableKey,
        generations: Vec<u64>,
    },
    /// No generation of the table could be re-admitted from the object store.
    /// `reasons` names, per generation, why not. The corrupt files are exactly as
    /// they were; the issue is retried until its attempts run out, then escalated.
    RecoveryRefused {
        table: TableKey,
        reasons: Vec<(u64, String)>,
    },
}

/// Resolve the on-disk table directory for an action. Injected so unit tests
/// can point at a fixture dir without a full cluster.
pub trait TableDirResolver {
    fn table_dir(&self, table: &TableKey) -> std::path::PathBuf;
}

/// Hook invoked after a successful quarantine to refill the lost rows from a
/// healthy replica. The repair (converge) action is a follow-up; for this
/// slice the hook is a logged no-op extension point so the wiring exists and
/// the contract is visible.
pub trait RefillScheduler {
    /// Schedule a refill of `table`'s affected ranges from a healthy replica.
    fn schedule_refill(&self, table: &TableKey, generations: &[u64]);
}

/// The placeholder scheduler: there is no converge (anti-entropy repair)
/// implementation yet, so it cannot refill anything.
///
/// It used to log at INFO that a refill had been "scheduled ... recorded as
/// pending", which reads like work is queued. Nothing was queued and nothing
/// would run. On 2026-08-20 node2 quarantined a corrupt generation of
/// `agent_memory.session_task_focus_stack`, logged that line, and over an hour
/// later the table still failed every read on that node -- the files having
/// been moved out from under a live view with nothing to restore them.
///
/// `execute_action` moves files only when `posture.can_refill()` says a
/// healthy replica could supply them (FMEA #1). That precondition is checked
/// and the action it authorises never happens, so the node must not go on
/// reporting healthy: it marks itself degraded and says plainly that an
/// operator repair is required.
pub struct LoggingRefillScheduler;

impl RefillScheduler for LoggingRefillScheduler {
    fn schedule_refill(&self, table: &TableKey, generations: &[u64]) {
        metrics::set_degraded(true);
        tracing::error!(
            keyspace = %table.keyspace,
            table = %table.table,
            generations = ?generations,
            "self-heal: quarantined generations CANNOT be refilled automatically — no \
             converge (anti-entropy repair) implementation exists. The rows in these \
             generations are not present on this node and nothing will restore them. \
             Health=degraded; run a repair against a healthy replica."
        );
    }
}

/// Execute one decided action against the engine's on-disk state.
///
/// `posture` is the *current* replica posture for the table — re-verified here
/// as the FMEA #1 last line of defence. `dirs` resolves the table directory;
/// `refill` schedules the post-quarantine repair.
pub fn execute_action(
    action: Action,
    posture: ReplicaPosture,
    dirs: &dyn TableDirResolver,
    refill: &dyn RefillScheduler,
) -> ActionOutcome {
    match action {
        Action::QuarantineCorrupt { table, generations } => {
            // FMEA #1 defence in depth: never move files unless a healthy
            // replica can refill. If the snapshot said "quarantine" but the
            // live posture disagrees, refuse loudly — never lose data.
            if !posture.can_refill() {
                metrics::inc_quarantine_refused_no_replica();
                metrics::set_degraded(true);
                tracing::error!(
                    keyspace = %table.keyspace,
                    table = %table.table,
                    posture = ?posture,
                    "self-heal: REFUSING to quarantine corrupt generations — no healthy \
                     replica to refill; files left in place. Health=degraded. (FMEA #1)"
                );
                return ActionOutcome::Escalated {
                    table,
                    reason: "no healthy replica to refill quarantined data".to_string(),
                };
            }

            let table_dir = dirs.table_dir(&table);
            let mut moved = Vec::new();
            for &gen in &generations {
                match StorageEngine::quarantine_corrupt_generation(&table_dir, gen) {
                    Ok(quarantine_dir) => {
                        tracing::info!(
                            keyspace = %table.keyspace,
                            table = %table.table,
                            generation = gen,
                            quarantine_dir = %quarantine_dir.display(),
                            "self-heal: quarantined corrupt generation (files moved, not deleted)"
                        );
                        metrics::inc_quarantined(1);
                        moved.push(gen);
                    }
                    Err(e) => {
                        tracing::error!(
                            keyspace = %table.keyspace,
                            table = %table.table,
                            generation = gen,
                            %e,
                            "self-heal: failed to quarantine corrupt generation; left in place"
                        );
                    }
                }
            }

            if moved.is_empty() {
                metrics::set_degraded(true);
                return ActionOutcome::Escalated {
                    table,
                    reason: "quarantine moved no files (all moves failed)".to_string(),
                };
            }

            metrics::inc_actions_executed();
            refill.schedule_refill(&table, &moved);
            ActionOutcome::Quarantined {
                table,
                generations: moved,
            }
        }
        // Executed by the controller, which holds the engine; reaching here
        // means a caller bypassed it. Refuse loudly rather than drop it.
        Action::RecoverCorrupt { table, .. } => {
            let reason = "object-store recovery dispatched to the wrong executor".to_string();
            tracing::error!(
                keyspace = %table.keyspace,
                table = %table.table,
                reason = %reason,
                "self-heal: an object-store recovery reached execute_action, which cannot run it"
            );
            ActionOutcome::Failed { table, reason }
        }
        Action::RebuildVectorIndexes { table } => {
            tracing::error!(
                keyspace = %table.keyspace,
                table = %table.table,
                "self-heal: a vector rebuild reached execute_action, which cannot run it"
            );
            ActionOutcome::Escalated {
                table,
                reason: "vector rebuild dispatched to the wrong executor".to_string(),
            }
        }
        Action::Escalate { table, reason, .. } => {
            metrics::set_degraded(true);
            if matches!(reason, EscalateReason::MaxAttemptsExhausted) {
                metrics::inc_escalated_max_attempts();
            } else {
                metrics::inc_quarantine_refused_no_replica();
            }
            let reason_str = match reason {
                EscalateReason::NoHealthyReplica => {
                    "no healthy replica to refill — quarantine refused"
                }
                EscalateReason::MaxAttemptsExhausted => {
                    "remediation exhausted max attempts without resolving"
                }
            };
            tracing::error!(
                keyspace = %table.keyspace,
                table = %table.table,
                reason = reason_str,
                "self-heal: ESCALATING issue to degraded; controller will stop retrying"
            );
            ActionOutcome::Escalated {
                table,
                reason: reason_str.to_string(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::self_heal::test_fixtures::{corrupt_one_generation, table_dir_with_n_generations};
    use serial_test::serial;
    use std::path::PathBuf;

    struct FixedDir(PathBuf);
    impl TableDirResolver for FixedDir {
        fn table_dir(&self, _t: &TableKey) -> PathBuf {
            self.0.clone()
        }
    }

    struct RecordingRefill {
        called: std::sync::atomic::AtomicBool,
    }
    impl RefillScheduler for RecordingRefill {
        fn schedule_refill(&self, _t: &TableKey, _g: &[u64]) {
            self.called.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Quarantine is licensed by a promise the shipped code does not keep.
    ///
    /// `execute_action` refuses to move files unless `posture.can_refill()` --
    /// FMEA #1, never lose data -- and then hands the repair to
    /// `LoggingRefillScheduler`, which only logs. The one implementation wired
    /// in production performs no refill, so the precondition is checked and the
    /// action it authorises never happens.
    ///
    /// Observed on node2, 2026-08-20: gen 1787264767139613 quarantined at
    /// 22:26:37 with `scheduled refill-from-replica ... recorded as pending`
    /// logged at INFO. Over an hour later nothing had refilled, and
    /// `agent_memory.session_task_focus_stack` still failed every read on that
    /// node with `No such file or directory` -- the quarantine having moved the
    /// files out from under a live view.
    ///
    /// Until a converge implementation exists, moving the files must leave the
    /// node visibly degraded. Reporting healthy after relocating data that
    /// nothing will restore is the "never fake success" failure: the log reads
    /// like self-healing while the table is unreadable.
    #[test]
    #[serial]
    fn the_shipped_refill_scheduler_must_not_leave_the_node_looking_healthy() {
        metrics::_reset_self_heal_metrics_for_tests();
        let (_engine, _dir, table_dir) = table_dir_with_n_generations(2);
        let gen = corrupt_one_generation(&table_dir);

        let dirs = FixedDir(table_dir.clone());
        let action = Action::QuarantineCorrupt {
            table: TableKey::new("test_ks", "test_table"),
            generations: vec![gen],
        };

        // The scheduler that actually ships.
        let outcome = execute_action(
            action,
            ReplicaPosture::HealthyReplicaAvailable,
            &dirs,
            &LoggingRefillScheduler,
        );

        assert!(
            matches!(outcome, ActionOutcome::Quarantined { .. }),
            "the files were moved, so the outcome is a quarantine"
        );
        assert!(
            metrics::self_heal_metrics().degraded,
            "the node moved data on the promise of a refill that the shipped \
             scheduler does not perform; it must not go on reporting healthy"
        );
    }

    #[test]
    #[serial]
    fn quarantine_with_healthy_replica_moves_files_and_schedules_refill() {
        metrics::_reset_self_heal_metrics_for_tests();
        let (_engine, _dir, table_dir) = table_dir_with_n_generations(2);
        let gen = corrupt_one_generation(&table_dir);

        let dirs = FixedDir(table_dir.clone());
        let refill = RecordingRefill {
            called: std::sync::atomic::AtomicBool::new(false),
        };
        let action = Action::QuarantineCorrupt {
            table: TableKey::new("test_ks", "test_table"),
            generations: vec![gen],
        };
        let outcome = execute_action(
            action,
            ReplicaPosture::HealthyReplicaAvailable,
            &dirs,
            &refill,
        );

        match outcome {
            ActionOutcome::Quarantined { generations, .. } => {
                assert_eq!(generations, vec![gen]);
            }
            other => panic!("expected quarantine, got {other:?}"),
        }
        // Files MOVED, not deleted: quarantine dir holds the gen's Data.db.
        let quarantine_dir = table_dir.join("quarantine");
        assert!(quarantine_dir.exists());
        let names: Vec<String> = std::fs::read_dir(&quarantine_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            names.iter().any(|n| n.ends_with("-Data.db")),
            "corrupt gen files must be preserved in quarantine, got {names:?}"
        );
        assert!(
            refill.called.load(std::sync::atomic::Ordering::SeqCst),
            "refill from replica must be scheduled"
        );
        assert_eq!(
            metrics::self_heal_metrics().quarantined_generations_total,
            1
        );
        assert!(!metrics::self_heal_metrics().degraded);
    }

    #[test]
    #[serial]
    fn quarantine_refused_when_no_healthy_replica_leaves_files_and_degrades() {
        metrics::_reset_self_heal_metrics_for_tests();
        let (_engine, _dir, table_dir) = table_dir_with_n_generations(2);
        let gen = corrupt_one_generation(&table_dir);

        let dirs = FixedDir(table_dir.clone());
        let refill = RecordingRefill {
            called: std::sync::atomic::AtomicBool::new(false),
        };
        let action = Action::QuarantineCorrupt {
            table: TableKey::new("test_ks", "test_table"),
            generations: vec![gen],
        };
        // Live posture says no healthy replica → executor must REFUSE even
        // though it was handed a quarantine action (defence in depth).
        let outcome = execute_action(action, ReplicaPosture::SingleNode, &dirs, &refill);

        assert!(matches!(outcome, ActionOutcome::Escalated { .. }));
        assert!(
            !table_dir.join("quarantine").exists(),
            "no files may be moved when refusing for safety"
        );
        // Corrupt gen's Data.db is still in place for salvage.
        assert!(
            StorageEngine::generation_component_path_for_test(&table_dir, gen, "Data.db").is_some()
        );
        assert!(!refill.called.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(
            metrics::self_heal_metrics().quarantined_generations_total,
            0
        );
        assert_eq!(
            metrics::self_heal_metrics().quarantine_refused_no_replica_total,
            1
        );
        assert!(metrics::self_heal_metrics().degraded);
    }
}

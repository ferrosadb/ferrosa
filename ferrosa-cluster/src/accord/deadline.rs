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

//! Module: write deadlines (`USING DEADLINE`) for conditional Accord writes.
//! Correctness: a transaction with a deadline is applied only if its agreed
//! execution time is before the deadline AND a quorum durably committed it
//! while every one of those replicas' clocks, plus the clock uncertainty, were
//! still before the deadline.
//! Last revised: 2026-12-16
//! Last changed: New.
//!
//! # The rule
//!
//! The deadline travels in every voting step (PreAccept, Accept, Commit), so no
//! replica has to remember it: one that restarted, or that never saw the
//! PreAccept, still enforces it. A replica refuses a step once
//! `clock + uncertainty >= deadline`, or when the proposed execution time is
//! not before the deadline. It refuses rather than pushing the timestamp: a
//! pushed timestamp would move the key's conflict high-water mark, and with it
//! every later write's cell timestamp, into the future for a write that never
//! happens.
//!
//! One refusal of a PreAccept ends the transaction. A refused Accept or Commit
//! is a missing vote, and without a quorum the coordinator never sends Apply.
//! Only the coordinator that owns a transaction sends its Apply, and replicas
//! do not replay the protocol log, so a coordinator that dies leaves nothing
//! that could apply the write later.
//!
//! The coordinator checks its own clock before each step and once more after
//! the commit quorum, so one replica with a slow clock cannot complete, after
//! the deadline, a quorum that others joined in time. For the same reason it
//! stops waiting for Accept and Commit votes at the deadline: nothing that
//! arrives later can change the result, and the key is free at once.
//!
//! # Clock assumption
//!
//! At most a minority of replicas (one of three) may have a clock further than
//! `uncertainty` behind true time; the coordinator and the rest of any quorum
//! then still refuse. A clock that runs ahead refuses early, which is safe.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId, TxnPhase, WriteDeadline};

use crate::accord::finalized::DecidedBy;
use crate::accord::state_machine::{AccordStateMachine, SmResponse};

/// Environment variable: how far a replica's clock may be behind true time, in
/// milliseconds, when it judges a write deadline.
pub const DEADLINE_UNCERTAINTY_ENV: &str = "FERROSA_LWT_DEADLINE_CLOCK_UNCERTAINTY_MS";

/// Default uncertainty: the drift the node's hybrid logical clock tolerates
/// from a peer before it ignores that peer's timestamps.
pub const DEFAULT_DEADLINE_UNCERTAINTY: Duration =
    Duration::from_nanos(crate::accord::clock_validation::DEFAULT_MAX_CLOCK_DRIFT_NS);

/// The wall clock a replica judges deadlines by, with its uncertainty.
#[derive(Clone)]
pub struct DeadlineClock {
    now_ns: Arc<dyn Fn() -> u64 + Send + Sync>,
    uncertainty: Duration,
}

impl std::fmt::Debug for DeadlineClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeadlineClock")
            .field("uncertainty", &self.uncertainty)
            .finish_non_exhaustive()
    }
}

impl DeadlineClock {
    /// The system clock with the operator-configured uncertainty.
    pub fn configured() -> Self {
        Self::new(system_now_ns, configured_uncertainty())
    }

    /// A clock reading `now_ns` (nanoseconds since the Unix epoch).
    pub fn new(now_ns: impl Fn() -> u64 + Send + Sync + 'static, uncertainty: Duration) -> Self {
        Self {
            now_ns: Arc::new(now_ns),
            uncertainty,
        }
    }

    /// The configured uncertainty.
    pub fn uncertainty(&self) -> Duration {
        self.uncertainty
    }

    /// Whether true time may already have reached `deadline`.
    pub fn reached(&self, deadline: WriteDeadline) -> bool {
        self.left(deadline).is_zero()
    }

    /// Time until [`Self::reached`].
    fn left(&self, deadline: WriteDeadline) -> Duration {
        let uncertainty = u64::try_from(self.uncertainty.as_nanos()).unwrap_or(u64::MAX);
        let latest = (self.now_ns)().saturating_add(uncertainty);
        Duration::from_nanos(deadline.epoch_ns().saturating_sub(latest))
    }

    /// Return once [`Self::reached`] holds.
    pub(crate) async fn wait_until_reached(&self, deadline: WriteDeadline) {
        // The wall clock can be set back during the sleep, so it decides.
        while !self.reached(deadline) {
            let left = self.left(deadline);
            tokio::time::sleep(left.max(Duration::from_millis(1))).await;
        }
    }

    /// Whether a write executing at `t` may still be voted for.
    pub fn allows(&self, deadline: WriteDeadline, t: &Timestamp) -> bool {
        deadline.admits(t) && !self.reached(deadline)
    }
}

/// A clock before 1970 is broken, so no deadline can be shown to be open.
fn system_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(u64::MAX, |d| {
            u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
        })
}

/// Parse [`DEADLINE_UNCERTAINTY_ENV`]. An unusable value keeps the default and
/// is logged as an error: guessing a smaller bound would weaken the guarantee.
fn resolve_uncertainty(raw: Option<&str>) -> Duration {
    let Some(value) = raw else {
        return DEFAULT_DEADLINE_UNCERTAINTY;
    };
    match value.trim().parse::<u64>() {
        Ok(ms) => Duration::from_millis(ms),
        Err(error) => {
            tracing::error!(
                value = %value, %error, env = DEADLINE_UNCERTAINTY_ENV,
                default = ?DEFAULT_DEADLINE_UNCERTAINTY,
                "accord: invalid deadline clock uncertainty; using the default"
            );
            DEFAULT_DEADLINE_UNCERTAINTY
        }
    }
}

fn configured_uncertainty() -> Duration {
    static UNCERTAINTY: OnceLock<Duration> = OnceLock::new();
    *UNCERTAINTY.get_or_init(|| {
        resolve_uncertainty(std::env::var(DEADLINE_UNCERTAINTY_ENV).ok().as_deref())
    })
}

impl AccordStateMachine {
    /// [`Self::handle_preaccept`] for a write that must execute before
    /// `deadline`. A late one registers nothing, even when this replica voted
    /// for it earlier: withholding a vote is always safe.
    pub fn handle_preaccept_with_deadline(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        key: &[u8],
        ballot: BallotNumber,
        deadline: WriteDeadline,
    ) -> SmResponse {
        if !self.deadline_clock().allows(deadline, &t0) {
            return SmResponse::DeadlineExceeded;
        }
        let response = self.handle_preaccept(txn_id, t0, key, ballot, 0);
        self.remember_deadline(&txn_id, deadline);
        response
    }

    /// [`Self::handle_accept`] for a write that must execute before `deadline`.
    pub fn handle_accept_with_deadline(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        t: Timestamp,
        deps: Vec<TxnId>,
        ballot: BallotNumber,
        deadline: WriteDeadline,
    ) -> SmResponse {
        if self.finalized_here(&txn_id) || !self.deadline_clock().allows(deadline, &t) {
            return SmResponse::DeadlineExceeded;
        }
        let response = self.handle_accept(txn_id, t0, t, deps, ballot);
        self.remember_deadline(&txn_id, deadline);
        response
    }

    /// [`Self::handle_commit`] for a write that must execute before `deadline`.
    ///
    /// The clock is read AFTER the commit is durable, so an acknowledgement
    /// proves the decision was durable here before the deadline. A late commit
    /// is still recorded: when a quorum of others committed in time this
    /// replica has to apply it too, and when none did the coordinator's
    /// no-write finalize clears it. `key` is registered as a conflict so a read
    /// here waits for the write even if the PreAccept never arrived.
    pub fn handle_commit_with_deadline(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        t: Timestamp,
        deps: Vec<TxnId>,
        key: &[u8],
        deadline: WriteDeadline,
    ) -> SmResponse {
        if self.finalized_here(&txn_id) || !deadline.admits(&t) {
            return SmResponse::DeadlineExceeded;
        }
        self.handle_commit(txn_id, t0, t, deps);
        match self.get_state(&txn_id).map(|state| state.phase) {
            Some(TxnPhase::Committed) => {
                self.register_committed_conflicts(txn_id, t0, &[key], t);
                self.remember_deadline(&txn_id, deadline);
            }
            // A duplicate of a commit this replica already applied.
            Some(TxnPhase::Applied) => {}
            // The commit did not reach the protocol log (already logged).
            Some(TxnPhase::PreAccepted | TxnPhase::Accepted) | None => return SmResponse::None,
        }
        if self.deadline_clock().reached(deadline) {
            return SmResponse::DeadlineExceeded;
        }
        SmResponse::CommitOK { txn_id }
    }

    /// A no-write finalize already landed here. A step delayed past it must not
    /// bring the transaction back as a conflict nothing will clear.
    fn finalized_here(&self, txn_id: &TxnId) -> bool {
        self.decided_by(txn_id) == Some(DecidedBy::Tombstone)
    }
}

#[cfg(test)]
#[path = "deadline_tests.rs"]
mod tests;

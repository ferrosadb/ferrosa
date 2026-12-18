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

//! Bootstrap phase decomposition.
//!
//! `transition_to_cluster` (in `controller/cluster.rs`) historically ran
//! ~700 lines of imperative orchestration to bring a Forming cluster up
//! to its first leader-elected, schema-replayed steady state. This module
//! decomposes that work into eight typed phases, each with explicit
//! `precondition` and `postcondition` checks. Errors carry the
//! offending [`BootstrapPhase`], so a caller (today only the spawned
//! bootstrap task; tomorrow a coordinator-driven phase runner) can log
//! and recover at the right granularity.
//!
//! ## Why a separate module
//!
//! A future multi-DC topology will extend `transition_to_cluster` for
//! multiple Raft groups (one Raft group per DC). For now, the existing
//! in-place implementation stays operational while this module exposes
//! the phase types and pure helpers. A subsequent refactor will rewire
//! the imperative path to
//! consume the typed phases. The decomposition is therefore additive
//! today: every phase is unit-testable in isolation, the
//! pre/post-condition signature is fixed, and `controller/cluster.rs`
//! continues to drive the live cluster.
//!
//! ## Phase ordering
//!
//! | # | Phase             | Purpose                                            |
//! |--:|-------------------|----------------------------------------------------|
//! | 1 | `DeliverInvites`  | Multicast `ClusterInvite` to every peer           |
//! | 2 | `EstablishPools`  | Ensure outbound pools live on `Lane::Raft`/`Data` |
//! | 3 | `CreateRaft`      | Construct `FerrosRaft`; publish to three sinks    |
//! | 4 | `WaitLeader`      | Block until any node sees a `current_leader`      |
//! | 5 | `ReplaySchema`    | Drive `state.schema_version` to leader's value    |
//! | 6 | `BootstrapStream` | Stream owning replicas of joining tokens          |
//! | 7 | `Promote`         | Mark every peer `NodeState::Normal`               |
//! | 8 | `DrainQueue`      | Replay queued DDL operations through cluster path |
//!
//! The matrix in `specs/raft-failure-mode-matrix.md` indexes failure
//! modes that touch each phase; the integration tests exercise those
//! scenarios against the live `transition_to_cluster`.

pub mod bootstrap_stream;
pub mod create_raft;
pub mod deliver_invites;
pub mod drain_queue;
pub mod establish_pools;
pub mod phase;
pub mod promote;
pub mod replay_objects;
pub mod replay_schema;
pub mod retirement_gate;
pub mod runner;
pub mod util;
pub mod wait_leader;

pub use phase::{BootstrapError, BootstrapPhase};

#[cfg(test)]
mod tests {
    use super::{runner::BootstrapPhaseRunner, BootstrapPhase};

    #[test]
    fn phase_runner_exposes_canonical_transition_order() {
        assert_eq!(
            BootstrapPhaseRunner::canonical().phase_order(),
            BootstrapPhase::all(),
            "transition_to_cluster should consume a named phase-runner seam rather than relying on prose-only ordering"
        );
    }
}

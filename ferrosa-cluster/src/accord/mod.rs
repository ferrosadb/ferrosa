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

//! Accord consensus protocol support for Ferrosa.
//!
//! This module contains the deterministic test harness ([`TestCluster`]) for
//! protocol-level testing of the Accord (EPaxos-family) consensus protocol.

#[cfg(test)]
mod abandon_durability;
/// The durability journal's `Applied` marker: the one entry point that writes the
/// marker and decides the apply ack (finding G1's seam).
pub(crate) mod applied_journal;
pub mod apply;
pub mod chaos_minority_kill;
pub mod clock;
pub mod clock_validation;
pub mod compression;
pub mod coordinator;
pub mod cross_dc_adapter;
/// Cross-DC delivery: exactly one copy per remote DC, retried.
pub mod cross_dc_dispatch;
pub mod cross_shard;
pub mod ddl_drain;
pub mod deadline;
pub mod dep_wait;
#[cfg(test)]
mod driver_cross_shard_e2e;
pub mod durability;
pub mod electorate;
pub mod epoch;
pub mod epoch_drain;
pub mod finalized;
/// RPC handlers for inbound Accord consensus messages.
pub mod handlers;
mod jepsen_bank;
pub mod jepsen_nemesis;
pub mod leaseholder;
pub mod linearizable_read;
pub mod local_commit;
pub mod metrics;
// Wall-clock benchmarks: opt-in via `perf-tests` (see the feature's note in Cargo.toml).
#[cfg(feature = "perf-tests")]
pub mod perf;
#[cfg(feature = "perf-tests")]
pub mod perf_regression;
// Load-independent measurement primitive (same-run CPU reference loop) shared
// by the benchmarks above. Available to any unit-test build (cross_shard uses
// it) and to the `perf-tests` benchmarks.
#[cfg(any(test, feature = "perf-tests"))]
pub mod perf_support;
pub mod proptests;
#[cfg(test)]
mod quorum_availability;
pub mod recovery;
pub mod recovery_scenarios;
pub mod reorder_buffer;
pub mod shard_quorum;
pub mod state_machine;
pub mod test_cluster;
pub mod transaction_commit;
pub mod transport;
pub mod two_phase_ddl;
pub mod uda_integration;
pub mod wait_log;
pub(crate) mod wire;

pub use apply::{
    ApplyError, ApplyMutation, DepWaitApplier, EngineStorageApplier, EngineStorageReader,
    MutationView, NoopStorageApplier, RowReadError, StorageApplier, StorageReader,
};
pub use clock::{ClockError, ClockValidator};
pub use clock_validation::{
    validate_timestamp_drift, ClockDriftRejection, DEFAULT_MAX_CLOCK_DRIFT_NS,
};
pub use coordinator::{
    fast_quorum_size, slow_quorum_size, AccordCoordinator, AccordCoordinatorDriver,
    AccordDriverError, ConditionGate, CoordinatorDecision, CoordinatorPhase, CurrentRow,
};
pub use cross_dc_adapter::{
    cross_dc_vote_commit_count, CrossDcAccordAdapter, CROSS_DC_VOTE_COMMITS,
};
pub use cross_shard::{CrossShardCoordinator, CrossShardOutcome, ShardId, ShardResult};
pub use ddl_drain::{DdlDrainGuard, DrainError};
pub use deadline::{DeadlineClock, DEADLINE_UNCERTAINTY_ENV, DEFAULT_DEADLINE_UNCERTAINTY};
pub use dep_wait::{DepWaitError, DepWaitGraph};
pub use durability::{DurabilityHealth, DurabilityService, ExclusiveSyncPoint, ShardProgress};
pub use electorate::{Electorate, ElectorateError, JoinGate, MemberStatus, ProtocolHistory};
pub use epoch::{EpochDecision, EpochMessage, EpochTracker, MessageKind, QuorumEpochCheck};
pub use epoch_drain::{DrainCheckResult, EpochDrain, TxnDrainStatus};
pub use handlers::{
    await_conflicting_deps_applied, empty_accord_state_slot, publish_accord_state, AccordHandler,
    AccordState, AccordStateSlot,
};
pub use leaseholder::{LeaseAssignment, LeaseError, LeaseholderManager};
pub use linearizable_read::{LinearizableReadManager, ReadError, ReadResult};
pub use metrics::AccordMetrics;
pub use recovery::{
    AccordNodeState, AccordPhase, AccordTxn, InflightResolution, NodeId, NodeRecoveryCoordinator,
    RecoverOKResponse, RecoveryCoordinator, RecoveryDecision,
};
pub use reorder_buffer::ReorderBuffer;
pub use state_machine::{AccordStateMachine, SmResponse};
pub use test_cluster::{TestCluster, TestMessage, TestMessagePayload, TestReplica};
pub use transaction_commit::{
    AccordTransactionCommitter, AllServingMarkerWriter, ReplicaResolver, ReplicaRowReader,
};
pub use two_phase_ddl::{DdlMarker, DdlOperation, DdlPhase, TwoPhaseDdlError, TwoPhaseDdlManager};
pub use wire::{ReadPredicate, RowRead};

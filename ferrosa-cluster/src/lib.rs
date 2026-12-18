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

//! Ferrosa cluster coordination, replication, consistency, and health gates.
//! Correctness: exported controllers fail closed when consensus is unavailable.
//! Last revised: 2026-08-27
//! Last changed: Exported bounded consensus health supervision.

#![forbid(unsafe_code)]

pub mod accord;
pub mod addr_cache;
pub mod bulk_streaming;
pub mod config;
pub mod consensus_health;
pub mod consistency;
pub mod controller;
pub mod coordinator;
#[cfg(test)]
mod ddl_layout_tests;
pub mod ddl_path;
pub mod error;
mod hex;
pub mod hints;
pub mod index_coordination;
pub mod membership;
pub mod mode;
pub mod pair;
#[cfg(test)]
pub(crate) mod partition_state_fixture;
pub mod raft;
pub mod raft_forward;
pub mod raft_forward_codec;
pub mod raft_forward_encoding;
pub mod rebalance;
pub mod repair;
#[cfg(test)]
mod result_size_ratchets;
pub mod ring;
pub(crate) mod row_layout;
pub mod state;
pub mod streaming;
pub mod system_table_loader;
pub mod system_table_writer;
pub mod telemetry;
#[cfg(test)]
mod test_tracing;
pub mod txn_fence;
pub mod write_path;

pub use config::{ClusterConfig, PerDcOverride};
pub use consensus_health::{ConsensusFailure, ConsensusHealth, CONSENSUS_DIAGNOSTIC_CAPACITY};
pub use consistency::ConsistencyLevel;
pub use controller::{
    bootstrap_silent_failure_counts, cluster_rejoin_attempts_total, cluster_rejoin_failures_total,
    ClusterStateHolder, ModeController, ModeControllerHandles, CLUSTER_REJOIN_ATTEMPTS_TOTAL,
    CLUSTER_REJOIN_FAILURES_TOTAL,
};
pub use coordinator::batch::{
    BatchlogDeleteHandler, BatchlogReplayHandler, BatchlogReplayTask, BatchlogWriteHandler,
};
pub use coordinator::{
    ClusterCoordinator, MutationForwardHandler, RepairWriteHandler, TruncateForwardHandler,
};
pub use ddl_path::DdlPath;
pub use error::{ClusterError, Result};
pub use mode::DeploymentMode;
pub use pair::{PairCoordinator, PairNode, PairRole};
pub use repair::{
    AutoRepairConfig, AutoRepairScheduler, InMemoryRepairStore, LocalRepairExecutor,
    RemoteRepairStore, RepairApplyHandler, RepairContext, RepairCoordinator, RepairFetchHandler,
    RepairMerkleHandler, RepairStore, SessionExecutor, SessionStats, StorageEngineRepairStore,
};
pub use state::{PairClusterState, RaftClusterState, SingleNodeClusterState};
pub use write_path::{WritePath, WritePathAllServingMarkerWriter, WritePathReplicaRowReader};

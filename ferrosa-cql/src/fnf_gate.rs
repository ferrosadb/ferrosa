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

//! Keeps the storage engine's gate on an `fnf` node default up to date
//! (ADR-022, `ferrosa_storage::fnf_gate`).
//!
//! The table option is checked when its statement runs. The node default is
//! a setting, so nothing runs when it takes effect; this watcher asks the
//! same question on a timer and reports the answer to the storage engine.

use std::sync::Arc;
use std::time::Duration;

use ferrosa_storage::fnf_gate::ClusterFnfGate;

use crate::router::{fnf_unreadable_nodes, SharedState};

/// How often the cluster is asked again.
pub const WATCH_PERIOD: Duration = Duration::from_secs(2);

/// Asks once whether every other node reads `fnf` and records the answer in
/// `gate`. A change is logged: closing is a fallback to BTI and names the
/// nodes it waits for; opening says the default is in force again.
pub async fn observe(state: &SharedState, gate: &ClusterFnfGate) -> bool {
    let unreadable = fnf_unreadable_nodes(state).await;
    let reads_fnf = unreadable.is_none();
    if gate.set(reads_fnf) {
        match unreadable {
            Some(why) => tracing::warn!(
                "the node default sstable_format = fnf is not in force: {why}. Tables with no \
                 sstable_format option are written as bti until every node reads fnf"
            ),
            None => tracing::info!(
                "every node of the cluster reads fnf; the node default sstable_format = fnf is \
                 in force"
            ),
        }
    }
    reads_fnf
}

/// Runs [`observe`] on this process's gate every [`WATCH_PERIOD`] for the
/// life of the node. The task ends when its runtime shuts down.
pub fn spawn_node_default_watcher(state: Arc<SharedState>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(WATCH_PERIOD);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            observe(&state, ferrosa_storage::fnf_gate::process_gate()).await;
        }
    })
}

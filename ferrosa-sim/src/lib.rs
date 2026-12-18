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

//! Deterministic Raft simulator + TLA+ refinement check.
//!
//! Sprint 5 (ADR-017).  This crate provides a single-threaded
//! discrete-event simulator for the Ferrosa Raft layer plus a small
//! interpreter that checks observed simulator transitions against the
//! TLA+ spec at `verification/tla/raft.tla`.
//!
//! See `specs/in-process/sprint-05-sim-tla.md` for the work-item plan
//! and `specs/in-process/sprint-05-progress.md` for the rationale
//! behind the in-house (vs Madsim) choice.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod bootstrap;
pub mod cluster;
pub mod deployment;
pub mod multi_dc;
pub mod nemesis;
pub mod node;
pub mod refinement;
pub mod rng;
pub mod spec;
pub mod trace;

pub use cluster::{Event, SimulatedCluster, Tick};
pub use deployment::DeploymentMode;
pub use node::{NodeId, Role, SimulatedNode};
pub use rng::SeededRng;
pub use trace::{TlaAction, Trace, TraceEntry};

#[cfg(test)]
mod smoke {
    /// W5.1 RED → GREEN: the crate compiles and `cargo test` reports
    /// at least one passing test.
    #[test]
    fn crate_compiles_and_runs_empty_test() {
        assert_eq!(2 + 2, 4);
    }
}

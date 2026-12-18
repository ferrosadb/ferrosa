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

//! Load testing infrastructure for UCS compaction end-to-end verification.
//!
//! Provides property-based load generators with three profiles (read-heavy,
//! balanced, write-heavy), a thread-safe ground truth tracker, stats collection,
//! integrity verification, and orchestration.

// load generator tool, never on a server request path.
#![allow(clippy::result_large_err)]

pub mod cluster;
pub mod generator;
pub mod ground_truth;
pub mod integrity;
pub mod orchestrator;
pub mod profile;
pub mod resource_monitor;
pub mod scan_storm;
pub mod stats;
pub mod tui;

pub use ground_truth::GroundTruth;
pub use integrity::{IntegrityReport, IntegrityVerifier};
pub use orchestrator::{run_load_test, run_load_test_with_tui};
pub use profile::LoadProfile;
pub use resource_monitor::{ResourceMonitor, ResourceSummary};
pub use stats::{LoadStats, StatsCollector, StatsSnapshot};

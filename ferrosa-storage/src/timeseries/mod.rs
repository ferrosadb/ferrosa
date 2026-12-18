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

//! Cascading time-series aggregation (RRD-style).
//!
//! Provides automatic consolidation of high-frequency time-series data into
//! coarser-grained tables using configurable aggregation functions. Consolidation
//! is driven by data timestamps, not wall clock.
//!
//! # Observability
//!
//! [`ConsolidationMetrics`] tracks windows consolidated, late arrivals, and
//! dropped tasks. Use [`ConsolidationMetrics::snapshot()`] to read a
//! point-in-time copy for Prometheus export or virtual table display.

pub mod aggregator;
pub mod config;
pub mod consolidation;
pub mod late_data;
pub mod materialization;
pub mod ring;

// Re-export key types for convenience.
pub use aggregator::{
    ConsolidationMetrics, ConsolidationTask, ConsolidationWorker, MetricsSnapshot,
    TimeSeriesAggregator,
};
pub use config::{ConsolidationConfig, TimeSeriesRuntimeSettings};
pub use consolidation::{emit_streaming_results, ConsolidationFn, StreamingConsolidationError};
pub use materialization::{
    LateWindowClassification, MaterializationQueue, MaterializationQueueMetrics,
    MaterializationQueueSnapshot, MaterializationRequest, MaterializationTarget,
    MaterializationTaskKind, MaterializedRollup, TimeSeriesTimestampUnit,
};

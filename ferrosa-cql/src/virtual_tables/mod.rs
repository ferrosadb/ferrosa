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

//! Virtual table implementations for `ferrosa-cql`.
//!
//! Each submodule provides a concrete `VirtualTable` implementation backed
//! by live runtime state. Tables are registered in the `VirtualTableRegistry`
//! during server startup so they are visible to CQL `SELECT` queries.

pub mod active_queries;
pub mod alerts;
pub mod billing;
pub mod connections;
pub mod consolidation_status;
pub mod full_scan_reasons;
pub mod index_usage;
pub mod materialization;
pub mod peers_v2;
pub mod query_fingerprints;
pub mod rrd_runtime_settings;
pub mod stubs;
pub mod table_access;

pub use active_queries::{ActiveQueriesTable, QueryGuard, QueryTracker};
pub use alerts::{AlertRegistry, AlertSeverity, AlertsTable};
pub use billing::{BillingMeter, BillingMetersTable};
pub use connections::{ConnectionInfo, ConnectionTracker, ConnectionsTable};
pub use consolidation_status::ConsolidationStatusTable;
pub use full_scan_reasons::{FullScanReasonsTable, FullScanTracker};
pub use index_usage::{IndexUsageTable, IndexUsageTracker};
pub use materialization::{
    InMemoryMaterializationProvider, MaterializationObservabilityProvider,
    MaterializationQueueSnapshot, MaterializationQueuesTable, MaterializationStatusSnapshot,
    MaterializationStatusTable, StorageMaterializationProvider,
};
pub use peers_v2::PeersV2Table;
pub use query_fingerprints::{QueryFingerprintTracker, QueryFingerprintsTable};
pub use rrd_runtime_settings::RrdRuntimeSettingsTable;
pub use stubs::register_all_stubs;
pub use table_access::{TableAccessSummaryTable, TableAccessTracker};

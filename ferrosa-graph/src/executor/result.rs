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

//! Graph query result type.

use serde::Serialize;

/// Result of a graph query execution.
#[derive(Debug, Clone, Serialize)]
pub struct GraphResult {
    /// Column names.
    pub columns: Vec<String>,
    /// Rows of values (each row has one value per column).
    pub rows: Vec<Vec<serde_json::Value>>,
    /// Execution statistics.
    pub stats: QueryStats,
}

/// Statistics for a graph query execution.
#[derive(Debug, Clone, Default, Serialize)]
pub struct QueryStats {
    pub vertices_read: usize,
    pub edges_read: usize,
    pub vertices_written: usize,
    pub vertices_deleted: usize,
    pub edges_deleted: usize,
    pub execution_ms: u64,
}

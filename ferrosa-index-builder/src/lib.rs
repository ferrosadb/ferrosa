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

//! Standalone index builder for Ferrosa.
//!
//! Offloads secondary index construction from the main Ferrosa engine.
//! Reads SSTable components from S3, builds sidecar index files using
//! [`ferrosa_storage::index::LocalBackend`], and writes results back to S3.
//!
//! ## Modes
//!
//! - **Push mode** (default): HTTP server receives build requests from the
//!   engine's `RemoteBackend`.
//! - **Pull mode**: Watches the engine's manifest endpoint for unindexed
//!   SSTables and builds them independently.

#![forbid(unsafe_code)]

pub mod pull;
pub mod server;
pub mod worker;

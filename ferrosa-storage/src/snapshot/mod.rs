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

//! PITR snapshot management: named, S3-backed snapshots of the manifest.
//!
//! Each snapshot captures:
//! - [`metadata::SnapshotMetadata`] — identity, timing, commit-log position
//! - A copy of the live `Manifest` at snapshot time
//! - A copy of the schema at snapshot time
//!
//! SSTables are **not** copied; the snapshot manifest references the same
//! S3 object paths as the live manifest.

pub mod manager;
pub mod metadata;

pub use manager::SnapshotManager;
pub use metadata::{validate_snapshot_name, SnapshotMetadata, METADATA_FORMAT_VERSION};

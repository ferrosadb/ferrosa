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

//! S3-compatible upload manager using the `object_store` crate.
//!
//! Uploads SSTable component files to S3-compatible storage (AWS S3, MinIO,
//! Cloudflare R2, Ceph). Configuration is 12-factor: all settings from
//! environment variables.

// `object_store::Error` is 72 bytes, above the workspace `large-error-threshold`
// that keeps hot-path errors small. It is third-party, it is what every
// `object_store` call returns, and these functions run on the background
// upload/download path, not per CQL request.
#![allow(clippy::result_large_err)]

pub mod config;
pub mod download;
pub mod manager;
pub mod pending_log;
pub mod pool;
pub mod replay;
pub mod stats;
pub mod throttle;

pub use config::{validate_s3_bucket, ObjectStoreConfig};
pub use manager::{
    hex_prefix_for, sstable_object_key, SstableComponentFile, UploadManager, UploadTask,
};
pub use pending_log::PendingUploadsLog;

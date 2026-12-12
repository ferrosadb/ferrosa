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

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

//! Cassandra-compatible BTI SSTable reader and writer.
//! Correctness: Immutable index slices agree with positional reads and retain their backing owner.
//! Last revised: 2026-12-04
//! Last changed: Add shared small-index buffers with bounded ownership and half-memory mapping defaults.
//!
//! This crate reads and writes [BTI (Big Trie-Indexed)][bti] SSTables,
//! the default on-disk format in Apache Cassandra 5.x. It provides:
//!
//! - [`io::ReadAt`] / [`io::WriteAt`] — positional I/O traits decoupled from filesystem vs S3
//! - [`SSTableReader`] — open and query BTI SSTables
//! - [`SSTableWriter`] — write new BTI SSTables from sorted input
//!
//! # Architecture
//!
//! SSTables consist of 7 component files (Data.db, Partitions.db, Rows.db,
//! Filter.db, CompressionInfo.db, Statistics.db, TOC.txt). This crate handles
//! all components through composable internal modules, with the public API
//! exposed via `SSTableReader` and `SSTableWriter`.
//!
//! All I/O is synchronous via the [`io::ReadAt`]/[`io::WriteAt`] traits. Async
//! wrappers (for S3) live in `ferrosa-storage`.
//!
//! [bti]: https://cassandra.apache.org/doc/latest/cassandra/architecture/storage-engine.html

#[cfg(any(test, feature = "test-support"))]
pub mod backpressure_test_support;

pub mod bloom;
pub mod byte_comparable;
pub mod checksum;
pub mod compression;
pub mod data;
pub mod dio_align;
pub mod direct;
pub mod fnf;
mod index_memory;
pub mod index_residency;
pub mod io;
#[cfg(test)]
mod legacy_ns_tests;
pub mod marshal;
pub mod partition_index;
pub mod projection;
pub mod pump;
pub mod reader;
pub mod resident_cache;
pub use resident_cache::render_data_cache_metrics;
#[cfg(feature = "test-support")]
pub use resident_cache::ResidentCacheProbe;
pub mod row_index;
pub mod scan;
pub mod statistics;
pub mod stored_checksums;
pub mod toc;
pub mod trie;
pub mod types;
pub mod varint;
pub mod writer;

pub use compression::Compression;
pub use io::{FileReadAt, FileWriteAt, ReadAt, WriteAt};
pub use reader::{SSTableComponents, SSTableReader};
pub use types::{DeletionTime, LivenessInfo, Partition, Row};
pub use writer::{OutputCache, SSTableOutput, SSTableOutputFiles, SSTableWriter, WriteOptions};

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

//! P0 replay guard: bundled on-disk SSTable fixtures must read to EOF.
//!
//! These tests are intentionally not ignored. They cover the same reader paths
//! used for production SSTable replay without depending on a developer-local
//! data directory.

use std::fs;
use std::path::{Path, PathBuf};

use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};

fn fixture_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

fn load(dir: &Path, suffix: &str) -> Vec<u8> {
    let path = dir.join(suffix);
    fs::read(&path).unwrap_or_else(|e| panic!("read fixture component {}: {e}", path.display()))
}

fn open_fixture(dir: &Path) -> SSTableReader<Vec<u8>> {
    let compression_info_path = dir.join("CompressionInfo.db");
    let compression_info = compression_info_path
        .exists()
        .then(|| fs::read(&compression_info_path).expect("read CompressionInfo.db"));
    let components = SSTableComponents {
        data: load(dir, "Data.db"),
        partitions: load(dir, "Partitions.db"),
        rows: load(dir, "Rows.db"),
        filter: load(dir, "Filter.db"),
        compression_info,
        statistics: load(dir, "Statistics.db"),
    };
    SSTableReader::open(components).expect("open SSTable fixture")
}

fn collect_fixture_partitions(
    reader: &SSTableReader<Vec<u8>>,
) -> Vec<ferrosa_sstable::types::Partition> {
    let mut partitions = Vec::new();
    let mut iter = reader
        .partitions_iter()
        .expect("reader replay must open a streaming iterator");
    while let Some(partition) = iter
        .next_partition()
        .expect("reader replay must decode streamed partition")
    {
        partitions.push(partition);
    }
    partitions
}

#[test]
fn replay_entity_store_fixture_sstable_end_to_end() {
    let dir = fixture_dir("multi_partition");
    let reader = open_fixture(&dir);

    let partitions = collect_fixture_partitions(&reader);
    assert_eq!(partitions.len() as u64, reader.key_count());
    assert!(!partitions.is_empty());
}

#[test]
fn replay_typed_edges_fixture_sstable_end_to_end() {
    let dir = fixture_dir("wide_partition");
    let reader = open_fixture(&dir);

    let partitions = collect_fixture_partitions(&reader);
    assert_eq!(partitions.len() as u64, reader.key_count());
    assert!(!partitions.is_empty());
}

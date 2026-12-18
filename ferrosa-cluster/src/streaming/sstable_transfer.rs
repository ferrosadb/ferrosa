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

//! SSTable file-based streaming for bulk data transfer.
//!
//! Instead of sending individual row mutations, this module transfers
//! entire SSTable component files (Data, Index, Filter, Statistics, etc.)
//! as opaque byte chunks. The receiver writes them directly to disk and
//! opens the SSTable, avoiding the serialize-per-row overhead.
//!
//! # Protocol
//!
//! One session transfers every component of one SSTable:
//! `SstableStreamStart` carries the component list and sizes, each
//! `SstableStreamChunk` carries one bounded slice of one component with its
//! byte offset, and `SstableStreamEnd` carries the total size and checksum.
//! The sender holds one slice at a time and the receiver writes each slice at
//! its offset, so neither side holds a whole component.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Metadata for an SSTable file transfer session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SSTableTransferManifest {
    pub keyspace: String,
    pub table: String,
    /// The SSTable generation/identifier.
    pub sstable_id: String,
    /// List of component files with their sizes.
    pub components: Vec<SSTableComponent>,
    /// Total bytes across all components.
    pub total_bytes: u64,
}

/// A single SSTable component file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SSTableComponent {
    /// Component name (e.g., "Data.db", "Index.db", "Filter.db").
    pub name: String,
    /// Total size of this component in bytes.
    pub size: u64,
}

/// A decoded file chunk ready to be written to disk.
#[derive(Debug)]
pub struct FileChunk {
    pub component_name: String,
    pub offset: u64,
    pub data: Vec<u8>,
}

/// Accumulates file chunks and writes complete SSTable components to disk.
pub struct SSTableAssembler {
    pub sstable_dir: PathBuf,
    /// Component names already written by this receiver.
    components: BTreeMap<String, PathBuf>,
    bytes_written: u64,
}

impl SSTableAssembler {
    pub fn new(sstable_dir: PathBuf) -> Self {
        Self {
            sstable_dir,
            components: BTreeMap::new(),
            bytes_written: 0,
        }
    }

    /// Write a file chunk directly to its component path at the given offset.
    pub fn add_chunk(&mut self, chunk: FileChunk) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.sstable_dir)?;
        let file_path = self.sstable_dir.join(&chunk.component_name);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&file_path)?;
        write_all_at(&file, &chunk.data, chunk.offset)?;
        self.bytes_written = self.bytes_written.saturating_add(chunk.data.len() as u64);
        self.components.insert(chunk.component_name, file_path);
        Ok(())
    }

    /// Return all component paths written so far.
    ///
    pub fn write_all(&self) -> std::io::Result<Vec<PathBuf>> {
        Ok(self.components.values().cloned().collect())
    }

    /// Number of components accumulated so far.
    pub fn component_count(&self) -> usize {
        self.components.len()
    }

    /// Total bytes accumulated across all components.
    pub fn total_bytes(&self) -> u64 {
        self.bytes_written
    }

    /// Materialise every component the manifest declared with size 0 that
    /// received no chunks, returning their names.
    ///
    /// A zero-byte component produces NO chunks on the wire:
    /// the sender's first read of it returns 0 bytes, which ends its loop, so the
    /// component contributes nothing. Without this step the
    /// receiver promotes a generation missing that component entirely — and every
    /// existing integrity check passes, because an absent empty file contributes 0
    /// bytes to both the byte-sum and the CRC32. The source replica keeps the file,
    /// so only the streamed copy is silently corrupt. `Rows.db` is the case in
    /// practice (it is a mandatory BTI component, empty for a generation with no
    /// clustered rows), which is why generations showed up missing only Rows.db on
    /// the receiving node.
    pub fn ensure_declared_empty_components(
        &mut self,
        declared: &[SSTableComponent],
    ) -> std::io::Result<Vec<String>> {
        let mut created = Vec::new();
        std::fs::create_dir_all(&self.sstable_dir)?;
        for component in declared {
            // Only an EMPTY declared component may be missing here. A non-zero one
            // that received no chunks is a real shortfall and must already have
            // failed the byte-count check; do not paper over it.
            if component.size != 0 || self.components.contains_key(&component.name) {
                continue;
            }
            let path = self.sstable_dir.join(&component.name);
            std::fs::File::create(&path)?;
            self.components.insert(component.name.clone(), path);
            created.push(component.name.clone());
        }
        Ok(created)
    }
}

#[cfg(unix)]
fn write_all_at(file: &std::fs::File, mut data: &[u8], mut offset: u64) -> std::io::Result<()> {
    while !data.is_empty() {
        let written = file.write_at(data, offset)?;
        if written == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "failed to write SSTable chunk",
            ));
        }
        offset += written as u64;
        data = &data[written..];
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assembler_writes_files_to_disk() {
        let dir = tempfile::tempdir().unwrap();
        let mut assembler = SSTableAssembler::new(dir.path().join("sstable-001"));

        // Add chunks for two components.
        assembler
            .add_chunk(FileChunk {
                component_name: "Data.db".to_string(),
                offset: 0,
                data: vec![0xDE, 0xAD],
            })
            .unwrap();
        assembler
            .add_chunk(FileChunk {
                component_name: "Data.db".to_string(),
                offset: 2,
                data: vec![0xBE, 0xEF],
            })
            .unwrap();
        assembler
            .add_chunk(FileChunk {
                component_name: "Index.db".to_string(),
                offset: 0,
                data: vec![0xCA, 0xFE],
            })
            .unwrap();

        assert_eq!(assembler.component_count(), 2);
        assert_eq!(assembler.total_bytes(), 6);

        let paths = assembler.write_all().unwrap();
        assert_eq!(paths.len(), 2);

        let data_content = std::fs::read(dir.path().join("sstable-001/Data.db")).unwrap();
        assert_eq!(data_content, vec![0xDE, 0xAD, 0xBE, 0xEF]);

        let index_content = std::fs::read(dir.path().join("sstable-001/Index.db")).unwrap();
        assert_eq!(index_content, vec![0xCA, 0xFE]);
    }

    #[test]
    fn manifest_serializes() {
        let manifest = SSTableTransferManifest {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-001".to_string(),
            components: vec![
                SSTableComponent {
                    name: "Data.db".to_string(),
                    size: 4096,
                },
                SSTableComponent {
                    name: "Index.db".to_string(),
                    size: 512,
                },
            ],
            total_bytes: 4608,
        };

        let bytes = bincode::serialize(&manifest).unwrap();
        let decoded: SSTableTransferManifest = bincode::deserialize(&bytes).unwrap();
        assert_eq!(decoded.sstable_id, "mc-001");
        assert_eq!(decoded.components.len(), 2);
        assert_eq!(decoded.total_bytes, 4608);
    }
}

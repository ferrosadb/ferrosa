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

//! On-disk trie implementation for BTI SSTable indices.
//!
//! Both the partition index (Partitions.db) and row index (Rows.db) use the
//! same trie encoding. The trie maps byte sequences (key prefixes or
//! clustering separators) to payload values (file positions).
//!
//! # Node Types
//!
//! 16 node types (codes 0x0–0xF) encode transitions from a node to its
//! children. Each node begins with a single byte: 4 bits of type + 4 bits
//! of payload info. The builder chooses whichever encoding produces the
//! smallest representation.
//!
//! # Page Alignment
//!
//! Nodes are packed into 4096-byte pages. No node crosses a page boundary,
//! ensuring a single page fetch reads a complete node.
//!
//! # Pointers
//!
//! Child pointers are stored as distances (offsets from current node position
//! to child). Since tries are written bottom-up, children always precede
//! parents in the file.
//!
//! Reference: Cassandra's `BtiFormat.md`, `IncrementalTrieWriterPageAware`

pub mod builder;
pub mod node;
pub mod seek;
pub mod walker;

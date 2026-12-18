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

//! Full-text index (FTI) implementation.
//!
//! Provides an inverted-index pipeline for CQL `column = fts_match(query)` queries:
//!
//! - [`analyzer`]: text analyzers (Standard, Simple, Keyword).
//! - [`builder`]: FTI builder — ingests documents, serializes to bytes.
//! - [`reader`]: FTI reader — deserializes bytes, executes BM25-scored queries.
//! - [`query`]: query parser — converts query strings into [`query::FtsQuery`] trees.
//! - [`scoring`]: BM25 scoring function.
//! - [`merge`]: compaction merge — merges two FTI byte buffers into one.
//! - [`stream`]: bounded-memory streaming search over on-disk FTI sidecars.
//! - [`topk`]: bounded top-k hit selection for `LIMIT k` queries.

pub mod analyzer;
pub mod builder;
pub mod keys;
pub mod merge;
pub mod query;
pub mod reader;
pub mod scoring;
pub mod stream;
pub mod topk;

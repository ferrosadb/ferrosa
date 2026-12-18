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

//! RRD-style segmented tables: one immutable segment per time window, retention
//! by unlinking a whole segment, and no compaction at all.
//!
//! A table that sets `rrd.segment_window` stores its rows in non-overlapping
//! time-bounded segments. Because segments never overlap in time, row order
//! across segments is already the read order and there is nothing to merge, so
//! the table is exempt from compaction (see `crate::rrd::config::RrdConfig`).
//! Retention then stops being a row-level fact: a segment whose window ended
//! before `now - rrd.retain` is removed from the manifest and its file deleted.

pub mod config;

pub use config::RrdConfig;

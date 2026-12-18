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

//! Behavioral guard for the real executor's partition and large-cell residency.
//! Correctness: exact values, tombstones and BTI lookups plus measured heap bounds.
//! Last revised: 2026-10-23
//! Last changed: Wired the public-executor allocation REDs into the default suite.
//!
//! One test owns this process’s
//! counting allocator, including compaction worker threads. Fixtures and readback
//! assertions stay outside the measured submission/completion window.

#[path = "support/compaction_allocation.rs"]
mod probe;

/// These budgets come from public-API REDs, not missing new cursor symbols:
/// baseline 2048x64B peaked at19,748,931 bytes (>16MiB), while a one-row four-way
/// compaction with two8MiB cells peaked at88,347,248 bytes (>32MiB). Reverting the
/// streaming implementation preserves compilation and exact values, but violates
/// these resource assertions. Timing is reported, never used as a flaky CI gate.
#[test]
fn compaction_streams_partitions_and_large_values_with_bounded_heap() {
    probe::run(probe::Config {
        rows: 2048,
        partitions: 1,
        fanin: 4,
        bytes: 64,
        repetitions: 1,
        max_peak_bytes: Some(16 * 1024 * 1024),
        max_alloc_events: Some(10_000),
        ..probe::Config::default()
    });
    // A four-way LZ4 merge measured 4,358 allocations with a fresh Arc wrapper
    // per output row. This guard rejects that avoidable allocation slope.
    probe::run(probe::Config {
        rows: 2048,
        partitions: 1,
        fanin: 4,
        bytes: 64,
        repetitions: 1,
        compressed: true,
        max_peak_bytes: Some(16 * 1024 * 1024),
        max_alloc_events: Some(3000),
        ..probe::Config::default()
    });
    // KeyValue has many single-row partitions. Rebuilding per-input spill paths
    // and a purge fallback path on each partition measured 6,197 allocations.
    probe::run(probe::Config {
        rows: 1,
        partitions: 256,
        fanin: 4,
        bytes: 64,
        repetitions: 1,
        compressed: true,
        max_peak_bytes: Some(16 * 1024 * 1024),
        max_alloc_events: Some(4500),
        ..probe::Config::default()
    });
    // The borrowed writer seam must still expand legacy collection cells and
    // preserve deletion/purge behavior, not merely optimize scalar rows.
    probe::run(probe::Config {
        rows: 32,
        partitions: 4,
        fanin: 4,
        bytes: 64,
        repetitions: 1,
        complex: true,
        purge: true,
        compressed: true,
        max_peak_bytes: Some(32 * 1024 * 1024),
        ..probe::Config::default()
    });
    probe::run(probe::Config {
        rows: 1,
        partitions: 1,
        fanin: 4,
        bytes: 8 * 1024 * 1024,
        repetitions: 1,
        max_peak_bytes: Some(32 * 1024 * 1024),
        ..probe::Config::default()
    });
}

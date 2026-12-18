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

//! The clustering comparator sits on every merge, flush and compaction hot
//! path (t_8f93be9a), so it must not allocate per compare. This binary counts
//! every heap allocation made while comparing, and reports the cost per
//! compare next to the raw byte compare it replaced (a perf sanity check, not
//! a benchmark: there is no storage bench).
//!
//! The count comes from `allocation_counter`, which installs its own global
//! allocator and counts THE CALLING THREAD. It used to be a hand-rolled
//! `#[global_allocator]` over a static `AtomicUsize`, which counts every
//! thread in the process: it failed once in CI (run 50082599671, 2026-12-17)
//! with "int: 4 allocations in 1000000 compares" — 4 allocations in a loop
//! this binary's own measurement says makes none, because a process-global
//! counter counts whatever another thread allocates while the window is open.
//! A per-thread count cannot be moved by a neighbour, so the assertion now
//! means what it says.

use std::cmp::Ordering;
use std::hint::black_box;
use std::time::Instant;

use ferrosa_common::ClusteringComparator;

fn composite(parts: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    for part in parts {
        out.extend_from_slice(&(part.len() as u16).to_be_bytes());
        out.extend_from_slice(part);
    }
    out
}

/// Key pairs per type family, built before counting starts.
fn families() -> Vec<(&'static str, ClusteringComparator, Vec<Vec<u8>>)> {
    let ints: Vec<Vec<u8>> = (-500i32..500)
        .map(|v| (v * 7919).to_be_bytes().to_vec())
        .collect();
    let decimals: Vec<Vec<u8>> = (-500i64..500)
        .map(|v| {
            let mut d = 2i32.to_be_bytes().to_vec();
            d.extend_from_slice(&(v * 104_729).to_be_bytes());
            d
        })
        .collect();
    let timeuuids: Vec<Vec<u8>> = (0u64..1000)
        .map(|v| {
            let t = v.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0FFF_FFFF_FFFF_FFFF;
            let mut u = Vec::with_capacity(16);
            u.extend_from_slice(&((t & 0xFFFF_FFFF) as u32).to_be_bytes());
            u.extend_from_slice(&(((t >> 32) & 0xFFFF) as u16).to_be_bytes());
            u.extend_from_slice(&((((t >> 48) & 0x0FFF) as u16) | 0x1000).to_be_bytes());
            u.extend_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 0]);
            u
        })
        .collect();
    let composites: Vec<Vec<u8>> = (0i32..1000)
        .map(|v| {
            let text = format!("k{}", v % 37);
            composite(&[text.as_bytes(), &(v - 500).to_be_bytes()])
        })
        .collect();
    vec![
        ("int", ClusteringComparator::from_types(["int"]), ints),
        (
            "decimal",
            ClusteringComparator::from_types(["decimal"]),
            decimals,
        ),
        (
            "timeuuid",
            ClusteringComparator::from_types(["timeuuid"]),
            timeuuids,
        ),
        (
            "text,int desc",
            ClusteringComparator::with_directions(["text", "int"], [false, true]),
            composites,
        ),
    ]
}

fn compare_all(keys: &[Vec<u8>], cmp: impl Fn(&[u8], &[u8]) -> Ordering) -> usize {
    let mut less = 0;
    for a in keys {
        for b in keys {
            if cmp(black_box(a), black_box(b)) == Ordering::Less {
                less += 1;
            }
        }
    }
    less
}

#[test]
fn comparing_clustering_keys_never_allocates() {
    let families = families();
    let mut report = Vec::new();
    // Warm the measurement's thread-local before the first assertion, so its
    // own first-touch does not land inside a measured window.
    let _ = allocation_counter::measure(|| {
        black_box(families[0].1.compare(&families[0].2[0], &families[0].2[1]));
    });
    for (name, order, keys) in &families {
        let mut less = 0;
        let mut typed = std::time::Duration::ZERO;
        let measured = allocation_counter::measure(|| {
            let start = Instant::now();
            less = compare_all(keys, |a, b| order.compare(a, b));
            typed = start.elapsed();
        });
        let allocations = measured.count_total;
        assert_eq!(
            allocations,
            0,
            "{name}: {allocations} allocations in {} compares",
            keys.len().pow(2)
        );
        // Strict total order over distinct keys: exactly half the ordered
        // pairs of distinct keys are `Less`.
        let n = keys.len();
        assert_eq!(less, n * (n - 1) / 2, "{name}: not a strict total order");

        let start = Instant::now();
        black_box(compare_all(keys, |a, b| a.cmp(b)));
        let raw = start.elapsed();
        let compares = (n * n) as f64;
        report.push(format!(
            "{name}: typed {:.1} ns/compare, raw bytes {:.1} ns/compare",
            typed.as_nanos() as f64 / compares,
            raw.as_nanos() as f64 / compares,
        ));
    }
    println!("{}", report.join("\n"));
}

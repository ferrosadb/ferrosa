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

//! Compaction soak loop: generate a corpus, compact it for real, and diff the
//! output against the oracle, across many seeds. A divergence or format
//! violation fails loudly with the offending seed so it can be replayed.

use std::path::Path;

use ferrosa_sstable::types::Partition;

use super::auditor::audit_partition;
use super::corpus;
use super::driver::{audit_point_reads, compact_all_to, logical_projection, read_sstable};
use super::oracle::oracle_merge_all;
use crate::TableId;

/// Summary of a soak run.
#[derive(Debug, Default, Clone, Copy)]
pub struct SoakReport {
    pub iterations: usize,
    pub cells_checked: usize,
}

/// Run one soak iteration for `seed`, returning the number of logical cells
/// checked. Returns `Err` (naming the seed) on the first divergence or format
/// violation, so the failure is reproducible.
pub fn run_iteration(work_dir: &Path, seed: u64) -> Result<usize, String> {
    let corpus = corpus::generate(seed);
    let groups: Vec<Vec<Partition>> = corpus
        .groups
        .into_iter()
        .filter(|g| !g.is_empty())
        .collect();
    if groups.is_empty() {
        return Ok(0);
    }
    let all: Vec<Partition> = groups.iter().flatten().cloned().collect();

    let dir = work_dir.join(format!("soak_{seed}"));
    std::fs::create_dir_all(&dir).map_err(|e| format!("seed {seed}: mkdir failed: {e}"))?;

    let (out_dir, generation) = compact_all_to(
        &dir,
        &groups,
        &corpus.schema,
        TableId::new("soak", "compaction"),
    );
    let actual = read_sstable(&out_dir, &generation);
    let expected = oracle_merge_all(&all);

    let outcome = check(seed, &actual, &expected, &out_dir, &generation);
    let _ = std::fs::remove_dir_all(&dir);
    outcome
}

fn check(
    seed: u64,
    actual: &[Partition],
    expected: &[Partition],
    out_dir: &std::path::Path,
    generation: &str,
) -> Result<usize, String> {
    let projected = logical_projection(actual);
    if projected != logical_projection(expected) {
        return Err(format!(
            "seed {seed}: real compaction output diverged from the oracle"
        ));
    }
    let order = ferrosa_common::ClusteringComparator::for_schema(&super::corpus::schema());
    for partition in actual {
        let violations = audit_partition(partition, &order);
        if !violations.is_empty() {
            return Err(format!("seed {seed}: format violations: {violations:?}"));
        }
    }
    let point_read_violations = audit_point_reads(out_dir, generation);
    if !point_read_violations.is_empty() {
        return Err(format!(
            "seed {seed}: point-read violations: {point_read_violations:?}"
        ));
    }
    Ok(projected.len())
}

/// Run `iterations` soak iterations starting at `seed_start`.
pub fn run(work_dir: &Path, seed_start: u64, iterations: usize) -> Result<SoakReport, String> {
    let mut cells_checked = 0;
    for i in 0..iterations {
        cells_checked += run_iteration(work_dir, seed_start + i as u64)?;
    }
    Ok(SoakReport {
        iterations,
        cells_checked,
    })
}

#[cfg(test)]
mod tests {
    // No non-slow tests remain in this module, so `use super::*;` would be
    // unused when `slow-tests` is off. `mod slow` imports directly from the
    // grandparent (this file's top level) instead.

    /// Slow tests: excluded from PR CI (`--skip ::slow::`), compiled under
    /// `--all-features` but only run by `nightly-slow-tests.yml`. See the
    /// `slow-tests` feature in Cargo.toml.
    #[cfg(feature = "slow-tests")]
    mod slow {
        use super::super::*;

        #[test]
        fn soak_stays_clean_across_many_seeds() {
            let tmp = tempfile::tempdir().unwrap();
            let report = run(tmp.path(), 1, 48).expect("soak must stay clean");
            assert_eq!(report.iterations, 48);
            assert!(report.cells_checked > 0, "soak must actually check cells");
        }
    }
}

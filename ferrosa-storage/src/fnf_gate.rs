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

//! The cluster gate on the node's default SSTable format (ADR-022).
//!
//! A table that names `sstable_format = 'fnf'` passed the gate when the
//! statement ran (`ferrosa-cql`). A table that names nothing takes the node's
//! default, which no statement ever checked. So the default is checked here,
//! every time a file is about to be written: it is `fnf` only while every
//! other node of the cluster is known to read `fnf`. While that is not known
//! the node writes BTI, which every build reads, and says so in its log.
//!
//! The storage engine does not know the cluster. Whoever does (the node
//! binary) reports what it sees into [`process_gate`].

use std::sync::atomic::{AtomicBool, Ordering};

use ferrosa_sstable::fnf::SstableFormat;

/// What is known about whether the rest of the cluster reads `fnf`.
pub struct ClusterFnfGate {
    reads_fnf: AtomicBool,
}

impl ClusterFnfGate {
    pub const fn new(reads_fnf: bool) -> Self {
        Self {
            reads_fnf: AtomicBool::new(reads_fnf),
        }
    }

    pub fn reads_fnf(&self) -> bool {
        self.reads_fnf.load(Ordering::Acquire)
    }

    /// Records the latest observation. True when it differs from the last
    /// one, which is when the caller has something to log.
    pub fn set(&self, reads_fnf: bool) -> bool {
        self.reads_fnf.swap(reads_fnf, Ordering::AcqRel) != reads_fnf
    }
}

/// This process's gate. It starts open: a node with no peers has nobody to
/// wait for. A node configured to join a cluster closes it before it opens
/// its storage engine, and reopens it once it has heard from every peer.
static GATE: ClusterFnfGate = ClusterFnfGate::new(true);

/// This process's gate, for whoever watches the cluster to report into.
pub fn process_gate() -> &'static ClusterFnfGate {
    &GATE
}

/// The node default as configured (`FERROSA_SSTABLE_FORMAT`,
/// `[storage] sstable_format`), before the gate is applied.
pub fn configured_node_default() -> SstableFormat {
    crate::runtime_tuning::storage_runtime_tuning().sstable_format
}

/// The format a table with no `sstable_format` option is written in: the
/// configured default, except that `fnf` waits for the cluster.
pub(crate) fn effective_node_default(
    configured: SstableFormat,
    cluster_reads_fnf: bool,
) -> SstableFormat {
    match (configured, cluster_reads_fnf) {
        (SstableFormat::Fnf, false) => SstableFormat::Bti,
        (format, _) => format,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_sstable::fnf::SstableFormat::{Bti, Fnf};

    #[test]
    fn an_fnf_default_is_written_as_bti_until_every_node_reads_fnf() {
        assert_eq!(effective_node_default(Fnf, false), Bti);
        assert_eq!(effective_node_default(Fnf, true), Fnf);
    }

    #[test]
    fn a_bti_default_is_bti_whatever_the_cluster_reads() {
        assert_eq!(effective_node_default(Bti, false), Bti);
        assert_eq!(effective_node_default(Bti, true), Bti);
    }

    #[test]
    fn a_report_says_whether_it_changed_what_was_known() {
        let gate = ClusterFnfGate::new(true);
        assert!(gate.reads_fnf());
        assert!(!gate.set(true), "nothing changed");
        assert!(gate.set(false), "the cluster stopped reading fnf");
        assert!(!gate.reads_fnf());
        assert!(!gate.set(false));
        assert!(gate.set(true));
    }
}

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

//! Reconcile eviction markers left behind by the ST-114 evictor/compaction
//! race (`ferrosa-ctl sstable reconcile-evicted`).
//!
//! Before the ST-114 fix (PR #681) the free-space evictor could write
//! `<gen>.evicted` for a generation compaction had just retired. Compaction
//! then dropped the generation from the manifest and garbage-collected its
//! objects, so the marker names a generation that no longer exists anywhere.
//! Startup refuses such a marker ("neither local nor resolvable from the
//! object store"), and that refusal is right: from the marker alone the engine
//! cannot tell a retired generation from a lost one. The fix stopped new
//! orphans; nodes that already hold one cannot start.
//!
//! This module classifies every marker of a STOPPED node against the node's
//! manifest and object store, and moves aside only the markers whose
//! generation is provably gone through retirement: unlisted, no object under
//! its key prefix, and its table has a newer manifest-listed generation that
//! a compaction would have produced. Every other unresolvable marker
//! (unlisted but still stored, or no newer generation to have absorbed it)
//! is reported and blocks the reconcile: those are the data-loss shapes the
//! startup guard exists for. Markers are moved into
//! `<table>/quarantine/orphan-markers/`, never deleted, and each move is
//! recorded in `<data_dir>/eviction-audit/reconcile.jsonl`.
//!
//! Moving a marker aside does not by itself prove the generation's rows
//! reached the compaction output. The operator runs anti-entropy repair on
//! the reconciled tables after the node starts; the command says so.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use object_store::ObjectStore;

/// Subdirectory of a table's `quarantine/` that holds reconciled markers.
pub const ORPHAN_MARKER_DIR: &str = "orphan-markers";

/// What one eviction marker turned out to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// `Data.db` is local again; startup clears this marker itself.
    Local,
    /// Listed in the manifest; startup serves it remote-backed.
    Listed,
    /// Not listed, no object left, and the table has a newer listed
    /// generation (`superseded_by`): retired by compaction. Safe to move aside.
    Retired { superseded_by: String },
    /// Not listed, but objects remain under its key prefix. The manifest lost
    /// a live generation; moving the marker aside would drop its rows.
    UnlistedButStored { objects: usize },
    /// Not listed, nothing stored, and no newer generation could hold its
    /// rows. Possible data loss: needs a peer rebuild, not a reconcile.
    Lost,
}

/// One marker and its verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkerFinding {
    pub table: String,
    pub generation: String,
    pub verdict: Verdict,
}

/// Every marker in a data directory, classified.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconcilePlan {
    pub findings: Vec<MarkerFinding>,
}

impl ReconcilePlan {
    /// Markers safe to move aside.
    pub fn retired(&self) -> impl Iterator<Item = &MarkerFinding> {
        self.findings
            .iter()
            .filter(|f| matches!(f.verdict, Verdict::Retired { .. }))
    }

    /// Markers that block the reconcile (possible data loss).
    pub fn blocking(&self) -> impl Iterator<Item = &MarkerFinding> {
        self.findings
            .iter()
            .filter(|f| matches!(f.verdict, Verdict::UnlistedButStored { .. } | Verdict::Lost))
    }
}

/// Classify every eviction marker under `data_dir/sstables` against the
/// manifest and objects under `prefix`. Reads only.
pub async fn plan(
    data_dir: &Path,
    store: &dyn ObjectStore,
    prefix: &str,
) -> ferrosa_common::Result<ReconcilePlan> {
    let sstables = data_dir.join("sstables");
    if !sstables.is_dir() {
        return Err(invalid(format!(
            "no sstables directory at {}",
            sstables.display()
        )));
    }
    let (manifest, _) = crate::manifest::Manifest::load(store, prefix).await?;
    let mut findings = Vec::new();
    for (table, gens) in markers_by_table(&sstables)? {
        let table_dir = sstables.join(&table);
        let listed: Vec<&str> = manifest
            .sstables
            .get(&table)
            .map(|entries| entries.iter().map(|e| e.id.as_str()).collect())
            .unwrap_or_default();
        for generation in gens {
            let verdict = classify(&table_dir, &table, &generation, &listed, store, prefix).await?;
            findings.push(MarkerFinding {
                table: table.clone(),
                generation,
                verdict,
            });
        }
    }
    Ok(ReconcilePlan { findings })
}

/// The verdict for one marker.
async fn classify(
    table_dir: &Path,
    table: &str,
    gen: &str,
    listed: &[&str],
    store: &dyn ObjectStore,
    prefix: &str,
) -> ferrosa_common::Result<Verdict> {
    if is_local(table_dir, gen) {
        return Ok(Verdict::Local);
    }
    if listed.contains(&gen) {
        return Ok(Verdict::Listed);
    }
    let objects = objects_under(store, prefix, table, gen).await?;
    if objects > 0 {
        return Ok(Verdict::UnlistedButStored { objects });
    }
    Ok(match newest_listed_after(gen, listed) {
        Some(newer) => Verdict::Retired {
            superseded_by: newer.to_string(),
        },
        None => Verdict::Lost,
    })
}

/// The newest listed generation numerically after `gen`, if any.
fn newest_listed_after<'a>(gen: &str, listed: &[&'a str]) -> Option<&'a str> {
    let gen: u64 = gen.parse().ok()?;
    listed
        .iter()
        .filter_map(|id| id.parse::<u64>().ok().map(|n| (n, *id)))
        .filter(|(n, _)| *n > gen)
        .max_by_key(|(n, _)| *n)
        .map(|(_, id)| id)
}

/// Count the objects stored under one generation's key prefix. A listing
/// error is returned, never read as "nothing stored".
async fn objects_under(
    store: &dyn ObjectStore,
    prefix: &str,
    table: &str,
    gen: &str,
) -> ferrosa_common::Result<usize> {
    use futures::TryStreamExt as _;
    let hex = crate::upload::manager::hex_prefix_for(gen);
    let key = object_store::path::Path::from(format!("{prefix}/{hex}/{table}/{gen}"));
    let listed: Vec<_> = store
        .list(Some(&key))
        .try_collect()
        .await
        .map_err(|e| invalid(format!("cannot list {key}: {e}")))?;
    Ok(listed.len())
}

fn is_local(table_dir: &Path, gen: &str) -> bool {
    table_dir.join(format!("{gen}-Data.db")).exists()
        || table_dir.join(gen).join(format!("{gen}-Data.db")).exists()
}

/// `table dir name -> marked generations`, sorted. Unreadable directories are
/// errors: a skipped table would hide its markers from the plan.
fn markers_by_table(sstables: &Path) -> ferrosa_common::Result<BTreeMap<String, Vec<String>>> {
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for table in read_dir(sstables)? {
        if !table.is_dir() {
            continue;
        }
        let Some(name) = table.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let mut gens: Vec<u64> = read_dir(&table)?
            .iter()
            .filter_map(|p| {
                p.file_name()?
                    .to_str()?
                    .strip_suffix(".evicted")?
                    .parse()
                    .ok()
            })
            .collect();
        gens.sort_unstable();
        if !gens.is_empty() {
            out.insert(name.to_string(), gens.iter().map(u64::to_string).collect());
        }
    }
    Ok(out)
}

fn read_dir(dir: &Path) -> ferrosa_common::Result<Vec<PathBuf>> {
    let entries = std::fs::read_dir(dir)
        .map_err(|e| invalid(format!("cannot list {}: {e}", dir.display())))?;
    entries
        .map(|entry| {
            entry
                .map(|e| e.path())
                .map_err(|e| invalid(format!("cannot list {}: {e}", dir.display())))
        })
        .collect()
}

fn invalid(message: String) -> ferrosa_common::Error {
    ferrosa_common::Error::InvalidFormat(message)
}

/// Move the plan's retired markers aside. Refuses (moving nothing) when the
/// plan has a blocking marker. Returns the number moved. The node must be
/// stopped; the caller proves it.
pub fn apply(data_dir: &Path, plan: &ReconcilePlan) -> ferrosa_common::Result<usize> {
    let blocking: Vec<String> = plan
        .blocking()
        .map(|f| format!("{}/{} ({:?})", f.table, f.generation, f.verdict))
        .collect();
    if !blocking.is_empty() {
        return Err(invalid(format!(
            "refusing to reconcile: {} marker(s) are not retired generations and may hold \
             rows no other copy on this node has; rebuild the node from its peers instead: {}",
            blocking.len(),
            blocking.join("; ")
        )));
    }
    let mut moved = 0;
    for finding in plan.retired() {
        move_aside(data_dir, finding)?;
        moved += 1;
    }
    Ok(moved)
}

/// Durably move one marker into the table's orphan-marker directory, then
/// append the audit record.
fn move_aside(data_dir: &Path, finding: &MarkerFinding) -> ferrosa_common::Result<()> {
    let Verdict::Retired { superseded_by } = &finding.verdict else {
        return Err(invalid(format!(
            "move_aside called for a non-retired marker {}/{}",
            finding.table, finding.generation
        )));
    };
    let table_dir = data_dir.join("sstables").join(&finding.table);
    let from = crate::eviction_marker::marker_path(&table_dir, &finding.generation);
    let to = moved_marker_path(&table_dir, &finding.generation);
    let io = |what: &str, e: std::io::Error| {
        invalid(format!(
            "{what} {} -> {}: {e}",
            from.display(),
            to.display()
        ))
    };
    let to_dir = to.parent().expect("moved_marker_path always has a parent");
    std::fs::create_dir_all(to_dir).map_err(|e| io("cannot create the directory for", e))?;
    if to.exists() {
        return Err(invalid(format!(
            "{} already exists; refusing to overwrite a reconciled marker",
            to.display()
        )));
    }
    std::fs::rename(&from, &to).map_err(|e| io("cannot move", e))?;
    for dir in [to_dir, table_dir.as_path()] {
        sync_dir(dir).map_err(|e| io("cannot fsync after moving", e))?;
    }
    append_audit(data_dir, finding, superseded_by)
}

fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// One JSON line per moved marker in `<data_dir>/eviction-audit/reconcile.jsonl`.
fn append_audit(
    data_dir: &Path,
    finding: &MarkerFinding,
    superseded_by: &str,
) -> ferrosa_common::Result<()> {
    use std::io::Write as _;
    let dir = data_dir.join("eviction-audit");
    let path = dir.join("reconcile.jsonl");
    let unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| invalid(format!("system clock is before the Unix epoch: {e}")))?
        .as_millis() as u64;
    let line = serde_json::json!({
        "version": 1,
        "source": "ferrosa-ctl sstable reconcile-evicted",
        "unix_ms": unix_ms,
        "table": finding.table,
        "generation": finding.generation,
        "verdict": "retired",
        "superseded_by": superseded_by,
    });
    let write = || -> std::io::Result<()> {
        std::fs::create_dir_all(&dir)?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        writeln!(file, "{line}")?;
        file.sync_all()
    };
    write().map_err(|e| invalid(format!("cannot append audit {}: {e}", path.display())))
}

/// Where a reconciled marker is kept.
pub fn moved_marker_path(table_dir: &Path, gen: &str) -> PathBuf {
    table_dir
        .join("quarantine")
        .join(ORPHAN_MARKER_DIR)
        .join(format!("{gen}.evicted"))
}

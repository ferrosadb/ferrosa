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

//! Set aside the local state a snapshot restore replaces (t_7c6be59d).
//!
//! Restore-on-boot restores a node's own past into its own data dir. Before
//! this module, the restore downloaded the snapshot's SSTables next to the
//! ones written after the snapshot and left the commit log and its checkpoint
//! in place, so the node reported the restore as applied while serving its
//! current state.
//!
//! The replaced state is moved, not deleted, into
//! `{data_dir}/pre-restore-<snapshot>-<unix_ms>/`: the `sstables` tree, every
//! `commitlog-*.log` segment, the commit-log checkpoint and, when the snapshot
//! brings its own, the schema files (t_6ed16a61). A restore is an
//! operator action that discards writes; keeping them one `mv` away is the
//! recovery path if the wrong snapshot was named. Every move is logged at
//! WARN, and a failed move fails the restore (nothing is half set aside
//! silently: the error names what moved and what did not).

use std::path::{Path, PathBuf};

use crate::commitlog::checkpoint::CHECKPOINT_FILENAME;
use crate::StorageEngineConfig;

/// Prefix of the directory a restore moves the replaced local state into.
pub const SET_ASIDE_PREFIX: &str = "pre-restore-";

/// The registry's schema and the engine's own flat copy of it.
const SCHEMA_FILES: [&str; 2] = ["schema.json", "storage-schema.json"];

/// Move the SSTables, commit-log segments and checkpoint that a restore of
/// `snapshot` replaces out of the live paths, and the schema files too if
/// `replaces_schema`. Returns the set-aside directory, or `None` when there
/// was nothing local to replace.
pub fn set_aside_local_state(
    config: &StorageEngineConfig,
    snapshot: &str,
    replaces_schema: bool,
) -> ferrosa_common::Result<Option<PathBuf>> {
    let mut moves = planned_moves(config)?;
    if replaces_schema {
        moves.extend(
            SCHEMA_FILES
                .iter()
                .map(|name| (config.data_dir.join(name), PathBuf::from(name)))
                .filter(|(from, _)| from.exists()),
        );
    }
    if moves.is_empty() {
        return Ok(None);
    }
    let aside = config.data_dir.join(format!(
        "{SET_ASIDE_PREFIX}{}-{}",
        sanitize(snapshot),
        unix_millis()?
    ));
    for (from, rel) in &moves {
        move_into(from, &aside.join(rel))?;
    }
    tracing::warn!(
        snapshot,
        set_aside = %aside.display(),
        moved = moves.len(),
        "restore: local state written after the snapshot is set aside, not served"
    );
    Ok(Some(aside))
}

/// Every live path a restore replaces, with its path inside the set-aside dir.
fn planned_moves(config: &StorageEngineConfig) -> ferrosa_common::Result<Vec<(PathBuf, PathBuf)>> {
    let mut moves = Vec::new();
    let sstables = config.data_dir.join("sstables");
    if sstables.exists() {
        moves.push((sstables, PathBuf::from("sstables")));
    }
    for segment in segment_files(&config.commit_log.log_dir)? {
        let name = segment
            .file_name()
            .map(PathBuf::from)
            .ok_or_else(|| io_error("segment path has no file name", &segment))?;
        moves.push((segment, PathBuf::from("commitlog").join(name)));
    }
    let checkpoint = config.commit_log.checkpoint_dir.join(CHECKPOINT_FILENAME);
    if checkpoint.exists() {
        moves.push((
            checkpoint,
            PathBuf::from("commitlog").join(CHECKPOINT_FILENAME),
        ));
    }
    Ok(moves)
}

fn segment_files(log_dir: &Path) -> ferrosa_common::Result<Vec<PathBuf>> {
    if !log_dir.exists() {
        return Ok(Vec::new());
    }
    let entries = std::fs::read_dir(log_dir)
        .map_err(|e| io_error(&format!("cannot list commit-log dir: {e}"), log_dir))?;
    let mut segments = Vec::new();
    for entry in entries {
        let path = entry
            .map_err(|e| io_error(&format!("cannot read commit-log dir entry: {e}"), log_dir))?
            .path();
        let is_segment = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("commitlog-") && n.ends_with(".log"));
        if is_segment && path.is_file() {
            segments.push(path);
        }
    }
    Ok(segments)
}

fn move_into(from: &Path, to: &Path) -> ferrosa_common::Result<()> {
    let parent = to
        .parent()
        .ok_or_else(|| io_error("set-aside target has no parent", to))?;
    std::fs::create_dir_all(parent)
        .map_err(|e| io_error(&format!("cannot create set-aside dir: {e}"), parent))?;
    std::fs::rename(from, to).map_err(|e| {
        io_error(
            &format!(
                "restore cannot set aside {} (the live state is unchanged from here on): {e}",
                from.display()
            ),
            to,
        )
    })
}

/// Keep a snapshot name usable as one path component.
fn sanitize(snapshot: &str) -> String {
    snapshot
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub(super) fn unix_millis() -> ferrosa_common::Result<u128> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!(
                "restore cannot name its set-aside dir: the clock is before the epoch: {e}"
            ))
        })
}

fn io_error(what: &str, path: &Path) -> ferrosa_common::Error {
    ferrosa_common::Error::InvalidFormat(format!("{what}: {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_local_means_nothing_set_aside() {
        let dir = tempfile::tempdir().unwrap();
        let config = StorageEngineConfig::test_config(dir.path());
        assert_eq!(set_aside_local_state(&config, "snap", true).unwrap(), None);
    }

    #[test]
    fn sstables_segments_and_checkpoint_move_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let config = StorageEngineConfig::test_config(dir.path());
        std::fs::create_dir_all(dir.path().join("sstables/t1")).unwrap();
        std::fs::write(dir.path().join("sstables/t1/x"), b"x").unwrap();
        std::fs::write(dir.path().join("commitlog-7.log"), b"s").unwrap();
        std::fs::write(dir.path().join(CHECKPOINT_FILENAME), b"{}").unwrap();
        std::fs::write(dir.path().join("schema.json"), b"{}").unwrap();

        let aside = set_aside_local_state(&config, "snap/1", false)
            .unwrap()
            .unwrap();

        assert!(aside.join("sstables/t1/x").is_file());
        assert!(aside.join("commitlog/commitlog-7.log").is_file());
        assert!(aside.join("commitlog").join(CHECKPOINT_FILENAME).is_file());
        assert!(!dir.path().join("sstables").exists());
        assert!(!dir.path().join("commitlog-7.log").exists());
        assert!(!dir.path().join(CHECKPOINT_FILENAME).exists());
        assert!(
            dir.path().join("schema.json").is_file(),
            "only replaced state moves"
        );
        let name = aside.file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with("pre-restore-snap_1-"), "{name}");
    }
}

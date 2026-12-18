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

//! A commit-log segment written by the ferrosa that ferrosa-installer 0.8.5
//! ships (v2026.12.04.0602, 9204ae8ab, `0.38.10-nightly`) must still replay.
//!
//! `tests/fixtures/commitlog_segment_v0_38_10.log` is a real segment: that
//! release's macOS binary ran one standalone node, its memtables were flushed
//! by a SIGTERM restart, then it took the writes below and was SIGKILLed, so
//! they existed ONLY in this segment. Regenerating it from this tree defeats
//! its purpose. The writes (keyspace `upg`, RF 1), for k in 100..120:
//!
//! - `kv`: `INSERT (k, v, n, f, b, u, extra)`, then `DELETE` of k = 102
//! - `coll`, `vec`, `mem_like`, `ts`, `stat`: one INSERT each
//! - `cnt`: `UPDATE c = c + (k + 1) WHERE k = k % 5`
//! - `coll` k = 100: element append/remove and a map put; k = 101: map delete
//!
//! The process-level replay (this build opening that node's data directory) is
//! `ferrosa/tests/upgrade_from_0_38_10_process.rs`.

use std::collections::{BTreeMap, BTreeSet};

use ferrosa_storage::commitlog::{CommitLog, CommitLogConfig, Mutation};

const SEGMENT: &[u8] = include_bytes!("fixtures/commitlog_segment_v0_38_10.log");

/// Replay `bytes` as the only segment of a commit-log directory, through the
/// same `open_and_replay` a booting node uses.
fn read_segment(bytes: &[u8]) -> ferrosa_common::Result<Vec<Mutation>> {
    let dir = tempfile::tempdir().expect("temp dir");
    std::fs::write(dir.path().join("commitlog-2.log"), bytes).expect("write segment");
    let config = CommitLogConfig {
        log_dir: dir.path().to_path_buf(),
        checkpoint_dir: dir.path().to_path_buf(),
        archive: None,
        ..CommitLogConfig::default()
    };
    let (log, replayed) = CommitLog::open_and_replay(config)?;
    log.shutdown()?;
    Ok(replayed)
}

fn int_key(m: &Mutation) -> i32 {
    let bytes = m.key.key.as_bytes();
    i32::from_be_bytes(
        bytes
            .try_into()
            .unwrap_or_else(|_| panic!("{}.{} key is not an int: {bytes:?}", m.keyspace, m.table)),
    )
}

#[test]
fn a_segment_written_by_0_38_10_replays_every_write() {
    let mutations = read_segment(SEGMENT)
        .unwrap_or_else(|e| panic!("a 0.38.10 commit-log segment no longer reads: {e}"));

    let mut keys: BTreeMap<&str, BTreeSet<i32>> = BTreeMap::new();
    for m in mutations.iter().filter(|m| m.keyspace == "upg") {
        if m.table != "ts" && m.table != "mem_like" {
            keys.entry(m.table.as_str()).or_default().insert(int_key(m));
        }
    }
    let all: BTreeSet<i32> = (100..120).collect();
    for table in ["kv", "coll", "vec"] {
        assert_eq!(
            keys.get(table),
            Some(&all),
            "upg.{table}: every key 100..120"
        );
    }
    assert_eq!(
        keys.get("stat"),
        Some(&(0..4).collect()),
        "upg.stat partitions"
    );
    assert_eq!(
        keys.get("cnt"),
        Some(&(0..5).collect()),
        "upg.cnt partitions"
    );
    for table in ["ts", "mem_like"] {
        assert!(
            mutations
                .iter()
                .any(|m| m.keyspace == "upg" && m.table == table),
            "upg.{table} writes are in the segment"
        );
    }
    // Every row write carries its rows; the DELETE of k = 102 is one more
    // mutation on the same key, not a lost one.
    let kv_102 = mutations
        .iter()
        .filter(|m| m.keyspace == "upg" && m.table == "kv" && int_key(m) == 102)
        .count();
    assert_eq!(kv_102, 2, "upg.kv k = 102: the INSERT and the DELETE");
}

/// Negative control: a segment whose header is damaged is refused, not read
/// as empty.
#[test]
fn a_0_38_10_segment_with_a_damaged_header_is_refused() {
    let mut damaged = SEGMENT.to_vec();
    for b in damaged.iter_mut().take(8) {
        *b ^= 0xFF;
    }
    assert!(
        read_segment(&damaged).is_err(),
        "a damaged 0.38.10 segment header must fail loud"
    );
}

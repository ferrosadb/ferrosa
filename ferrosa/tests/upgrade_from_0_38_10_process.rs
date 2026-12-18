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

//! In-place upgrade from the ferrosa that ferrosa-installer 0.8.5 ships
//! (v2026.12.04.0602, commit 9204ae8ab, `0.38.10-nightly`) to this build.
//! REAL PROCESS test: the old binary writes the data directory, this build
//! opens the same directory (t_39416645 / the 0.8.6 pin).
//!
//! # The upgrade this mirrors
//!
//! ferrosa-installer 0.8.5 restarts nodes ONE AT A TIME against the same data
//! directories (`scripts/restart-services.sh` "the cluster, one node at a
//! time" on macOS, `scripts/upgrade-user-cluster.sh` "Why the restart is
//! rolling" on Linux), and a default install is a single standalone node. So:
//!
//! - `upgrade_0_38_10_single_node_keeps_every_value_and_role`: one standalone node with
//!   CQL auth, rows in SSTables AND rows only in the commit log (the old node is
//!   SIGKILLed), roles and grants; this build must read every value back, keep
//!   every login and grant, and take new DDL and writes.
//! - In `upgrade_from_0_38_10_rolling_process.rs` (duplicate rows in the mixed cluster,
//!   t_f8252859, fixed in the replica merge) -- `upgrade_0_38_10_three_node_rolling_...`: three
//!   nodes with a Raft snapshot and log, rolled one at a time. While the
//!   cluster is mixed every node must serve every value and take DDL, and a
//!   DDL that an old node cannot represent (a PostgreSQL `char(n)` column,
//!   whose width 0.38.10 has no field for) must be REFUSED by name, not
//!   committed without its width and not left to wedge the Raft log. After the
//!   roll the same DDL succeeds and pads.
//!
//! # Values, not counts
//!
//! Every table is read through explicit column lists before the upgrade (by
//! the old binary, which wrote it) and after (by this build). The rows are
//! compared as the exact CQL cell bytes, sorted, so a lost, duplicated or
//! altered cell fails. Some cells are also decoded and checked against the
//! values written.
//!
//! # Gating (repo test policy)
//!
//! Behind the `live-infra-tests` feature: it needs the 0.38.10 binary, which is
//! not built from this tree. With the feature on, it panics with setup steps
//! when `FERROSA_TEST_UPGRADE_FROM_BIN` is absent. Run it with:
//!
//! ```text
//! gh release download v2026.12.04.0602 -R ferrosadb/ferrosa \
//!     -p 'ferrosa-v2026.12.04.0602-aarch64-apple-darwin.tar.gz'   # or the linux asset
//! tar -xzf ferrosa-v2026.12.04.0602-*.tar.gz -C /some/dir
//! FERROSA_TEST_UPGRADE_FROM_BIN=/some/dir/ferrosa \
//!     cargo test -p ferrosa --features live-infra-tests \
//!     --test upgrade_from_0_38_10_process -- --nocapture --test-threads=1
//! ```

#![cfg(feature = "live-infra-tests")]
#![cfg(unix)]
// Each including test binary uses a subset of the shared helpers.
#![allow(dead_code)]

mod common;
include!("common/upgrade_0_38_10.rs");

// ── the tests ─────────────────────────────────────────────────────────────────

#[test]
fn upgrade_0_38_10_single_node_keeps_every_value_and_role() {
    let old = old_bin();
    let root = tempfile::tempdir().expect("root dir");
    let mut nodes = make_nodes(root.path(), 1);
    let n = &mut nodes[0];

    n.start(&old, "0.38.10", &[]);
    n.wait_cql();
    let mut s = n.cql();
    for q in schema(1) {
        exec_ddl(n, &mut s, &q);
    }
    write_rows(n, &mut s, 0);
    drop(s);
    // TERM: the old build flushes phase A to SSTables.
    n.stop("TERM");
    assert_has_sstables(n);
    n.start(&old, "0.38.10", &[]);
    n.wait_cql();
    let mut s = n.cql();
    write_rows(n, &mut s, 100);
    wait_for_commit_log(n, &mut s, 100);
    drop(s);
    // See THE WINDOW in common/upgrade_0_38_10.rs (t_88920e93).
    wait_indexes_current(std::slice::from_ref(&*n), "restarted on 0.38.10");
    let before = snapshot(n, CL_ONE);
    assert_written_values(&before, &[0, 100]);
    // KILL: phase B exists only in the old build's commit log.
    n.stop("KILL");
    assert_commit_log_holds_rows(n, 100);

    n.start(&new_bin(), "this build", &[]);
    n.wait_cql();
    wait_indexes_current(std::slice::from_ref(&*n), "upgraded");
    let after = snapshot(n, CL_ONE);
    assert_same_values(&before, &after, "single node after the upgrade");
    assert_typed_clustering_order(n, 0);

    // Logins and grants made on the old build hold.
    let mut r = cql_connect(n.ports.cql, READER, READER_PASSWORD)
        .unwrap_or_else(|e| panic!("{READER} created on 0.38.10 can no longer log in: {e}"));
    cql_query(&mut r, "SELECT k FROM upg.kv", CL_ONE).expect("the reader's SELECT grant holds");
    let refused = cql_query(&mut r, "INSERT INTO upg.kv (k) VALUES (9999)", CL_ONE);
    assert!(
        refused.as_ref().is_err_and(|e| e.contains("0x2100")),
        "{READER} has no MODIFY grant; the INSERT must be refused as unauthorized, got {refused:?}"
    );

    ddl_and_write(n, n, "single");
    // This build restarts over the mixed old/new data dir.
    n.stop("TERM");
    n.start(&new_bin(), "this build", &[]);
    n.wait_cql();
    wait_indexes_current(std::slice::from_ref(&*n), "second restart");
    assert_same_values(
        &before,
        &snapshot(n, CL_ONE),
        "single node after a second restart",
    );
}

/// A `system_observability.secondary_indexes` row in its full 12-column
/// layout, which is what both builds answer to `SELECT *`.
fn tracker_row(ks: &str, table: &str, index: &str, status: &str, pending: i32) -> Vec<Cell> {
    vec![
        Some(ks.as_bytes().to_vec()),
        Some(table.as_bytes().to_vec()),
        Some(index.as_bytes().to_vec()),
        Some(b"secondary".to_vec()),
        Some(status.as_bytes().to_vec()),
        Some(3i32.to_be_bytes().to_vec()),
        Some(pending.to_be_bytes().to_vec()),
        Some(0i64.to_be_bytes().to_vec()),
        Some(0f64.to_be_bytes().to_vec()),
        Some(0i64.to_be_bytes().to_vec()),
        Some(1i64.to_be_bytes().to_vec()),
        Some(0i64.to_be_bytes().to_vec()),
    ]
}

/// The readiness predicate is the replica's own (`IndexStateTracker::is_current`):
/// registered, `current`, nothing pending. Anything else names the index and
/// what the tracker says about it.
#[test]
fn upgrade_0_38_10_index_readiness_is_registered_current_and_nothing_pending() {
    let wanted = [("upg", "kv", "kv_v_idx"), ("upg", "vec", "vec_name_phon")];
    let ready = [
        tracker_row("upg", "kv", "kv_v_idx", "current", 0),
        tracker_row("upg", "vec", "vec_name_phon", "current", 0),
        tracker_row("other", "t", "unrelated_idx", "failed", 3),
    ];
    assert_eq!(indexes_not_current(&ready, &wanted), Ok(vec![]));

    // Not declared yet (the restarted node has not re-registered it).
    assert_eq!(
        indexes_not_current(&ready[..1], &wanted),
        Ok(vec!["upg.vec.vec_name_phon: not registered".to_string()])
    );
    // Declared but backfilling: the status alone is not enough.
    let backfilling = [
        tracker_row("upg", "kv", "kv_v_idx", "current", 2),
        tracker_row("upg", "vec", "vec_name_phon", "building", 0),
    ];
    assert_eq!(
        indexes_not_current(&backfilling, &wanted),
        Ok(vec![
            "upg.kv.kv_v_idx: status=current pending_sstables=2".to_string(),
            "upg.vec.vec_name_phon: status=building pending_sstables=0".to_string(),
        ])
    );
    // A tracker answer the reader cannot interpret fails rather than passes:
    // a projected (5-column) answer, and a layout whose status slot moved.
    let mut short = ready[0].clone();
    short.truncate(5);
    assert!(indexes_not_current(&[short], &wanted).is_err());
    let mut shifted = ready[0].clone();
    shifted.swap(3, 4);
    let err = indexes_not_current(&[shifted], &wanted).expect_err("a moved status column");
    assert!(err.contains("secondary"), "{err}");
}

/// The wait can fail: an index that never becomes current times out, naming
/// the condition and the probe's last answer, after a bounded number of polls.
#[test]
fn upgrade_0_38_10_index_wait_times_out_naming_the_condition() {
    let mut polls = 0u32;
    let err = poll_until(
        "baseline: node 2 (0.38.10) secondary indexes current",
        Duration::from_millis(50),
        Duration::from_millis(10),
        || {
            polls += 1;
            Err("upg.kv.kv_v_idx: status=building pending_sstables=1".into())
        },
    )
    .expect_err("a probe that never answers Ok must time out");
    assert!(
        err.contains("baseline: node 2 (0.38.10) secondary indexes current")
            && err.contains("not reached within")
            && err.contains("upg.kv.kv_v_idx: status=building pending_sstables=1"),
        "{err}"
    );
    assert_eq!(polls, 6, "50ms / 10ms + 1 polls, then stop");

    let mut calls = 0u32;
    let ok = poll_until(
        "ready on the third poll",
        Duration::from_secs(5),
        Duration::from_millis(1),
        || {
            calls += 1;
            if calls < 3 {
                Err("not yet".into())
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(ok, Ok(3));
}

/// The reader's own decoding must hold, or a red could be a client bug.
#[test]
fn upgrade_0_38_10_rows_decoder_reads_rows_and_rejects_a_paged_answer() {
    let mut body = Vec::new();
    body.extend_from_slice(&2i32.to_be_bytes()); // Rows
    body.extend_from_slice(&1i32.to_be_bytes()); // global table spec
    body.extend_from_slice(&2i32.to_be_bytes()); // two columns
    for s in ["ks", "t", "k"] {
        body.extend_from_slice(&(s.len() as u16).to_be_bytes());
        body.extend_from_slice(s.as_bytes());
    }
    body.extend_from_slice(&0x0009u16.to_be_bytes()); // int
    body.extend_from_slice(&1u16.to_be_bytes());
    body.extend_from_slice(b"m");
    body.extend_from_slice(&0x0021u16.to_be_bytes()); // map<text, list<int>>
    body.extend_from_slice(&0x000Du16.to_be_bytes());
    body.extend_from_slice(&0x0020u16.to_be_bytes());
    body.extend_from_slice(&0x0009u16.to_be_bytes());
    body.extend_from_slice(&1i32.to_be_bytes()); // one row
    body.extend_from_slice(&4i32.to_be_bytes());
    body.extend_from_slice(&7i32.to_be_bytes());
    body.extend_from_slice(&(-1i32).to_be_bytes()); // null
    let r = rows(&body).expect("decodes");
    assert_eq!(r, vec![vec![Some(7i32.to_be_bytes().to_vec()), None]]);
    assert!(rows(&body[..body.len() - 2]).is_err());
    let mut paged = body.clone();
    paged[7] |= 0x02;
    assert!(rows(&paged).is_err(), "a paged answer must be refused");
}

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

//! The sidecar on-disk format is a persisted contract, so it is pinned against
//! a checked-in artifact rather than only against itself.
//!
//! `sidecar_memory_bound.rs` (and every other sidecar test) writes a sidecar
//! and reads it back. That proves the writer and the reader agree with each
//! other. It cannot prove the *format* is unchanged: a change that moved the
//! header, the offset table or the posting encoding in both the writer and the
//! reader leaves every round-trip test green while sidecars written by an
//! earlier build — or read by an earlier build — become unreadable.
//!
//! These tests hold one side fixed: the bytes in `tests/golden/`.

mod support;

use std::ops::ControlFlow;

use ferrosa_index::IndexKey;
use ferrosa_storage::index::sidecar::SidecarReader;
use support::sidecar_golden::{
    distinct_key, golden_entries, golden_sidecar_path, GOLDEN_N, HOT_KEY,
};

/// The checked-in file is a VERSION 2 sidecar, written by a build before the
/// typed posting order (sidecar v3, t_81752c74). Its keys are opaque bytes,
/// so its table order is bytewise compatible and the reader maps it as it is
/// — it must never be rewritten (an incompatible order would convert it in
/// place, which would also show up as a dirty checked-in file).
fn open_golden() -> SidecarReader {
    let order = ferrosa_storage::index::PostingOrder::opaque_bytes();
    SidecarReader::open(&golden_sidecar_path(), &order).unwrap_or_else(|e| {
        panic!(
            "opening the checked-in golden sidecar failed: {e}. A failure here means the \
             current reader cannot read sidecar bytes this project already wrote — a format \
             compatibility break, not a missing fixture. If the format change is intentional, \
             regenerate with FERROSA_REGEN_GOLDEN=1 and treat the change as a migration."
        )
    })
}

/// Every posting under the hot key is still reachable from the fixed bytes.
#[test]
fn golden_sidecar_walks_every_hot_key_posting() {
    let reader = open_golden();
    let key = IndexKey(HOT_KEY.to_vec());
    let mut walked = 0usize;
    reader
        .visit(&key, &mut |_position| {
            walked += 1;
            ControlFlow::Continue(())
        })
        .expect("visit hot key in the golden sidecar");

    assert_eq!(
        walked, GOLDEN_N,
        "the golden sidecar was written with {GOLDEN_N} postings under the hot key"
    );
}

/// A distinct key resolves to exactly its own posting — the offset table still
/// addresses the right posting after a format-stable read.
///
/// Checked at both ends and the middle: an off-by-one in the offset table shows
/// up at the boundaries first, and a mid-file check catches a stride error the
/// ends would miss.
#[test]
fn golden_sidecar_resolves_distinct_keys_at_their_own_postings() {
    let reader = open_golden();
    for i in [0usize, GOLDEN_N / 2, GOLDEN_N - 1] {
        let key = distinct_key(i);
        let mut walked = 0usize;
        reader
            .visit(&key, &mut |_position| {
                walked += 1;
                ControlFlow::Continue(())
            })
            .unwrap_or_else(|e| panic!("visit {key:?} (index {i}) in the golden sidecar: {e}"));
        assert_eq!(
            walked, 1,
            "distinct key at index {i} must resolve to exactly one posting"
        );
    }
}

/// A key that is not in the fixture walks to nothing rather than erroring or
/// picking up a neighbour's posting.
#[test]
fn golden_sidecar_has_no_posting_for_an_absent_key() {
    let reader = open_golden();
    let key = IndexKey(b"tenant-absent-from-the-corpus".to_vec());
    let mut walked = 0usize;
    reader
        .visit(&key, &mut |_position| {
            walked += 1;
            ControlFlow::Continue(())
        })
        .expect("visiting an absent key is a miss, not an error");
    assert_eq!(walked, 0, "an absent key must not match any posting");
}

/// The fixture in code still describes the corpus on disk: the entries the
/// fixture builds are exactly what a reader sees in the checked-in bytes.
///
/// This is the check that makes the corpus trustworthy as a reference. Without
/// it the golden file could drift from `golden_entries()` and the three tests
/// above would keep passing against bytes nothing generates any more.
#[test]
fn golden_sidecar_matches_the_fixture_that_generates_it() {
    let reader = open_golden();
    let entries = golden_entries();
    assert_eq!(entries.len(), GOLDEN_N * 2, "fixture shape");

    // The distinct keys are the ones a change to the generator would move.
    for i in [0usize, 1, GOLDEN_N / 2, GOLDEN_N - 1] {
        let key = distinct_key(i);
        let mut hits = Vec::new();
        reader
            .visit(&key, &mut |position| {
                hits.push(position);
                ControlFlow::Continue(())
            })
            .unwrap_or_else(|e| panic!("visit {key:?}: {e}"));
        assert_eq!(
            hits.len(),
            1,
            "fixture key {key:?} must be present exactly once in the golden corpus"
        );
        let expected = entries
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, p)| p)
            .expect("fixture builds this key");
        assert_eq!(
            hits[0].partition_key, expected.partition_key,
            "the golden corpus's posting for {key:?} differs from what the fixture builds"
        );
    }
}

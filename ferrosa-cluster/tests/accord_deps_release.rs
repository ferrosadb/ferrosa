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

//! What a replica still holds once a stalled backlog has applied and been pruned
//! (t_243e5110, CL-109).
//!
//! Stalled transactions share their dependency lists. Sharing must not let a
//! newer transaction keep the lists of older, finished ones in memory, and
//! releasing those must not take entries from a list still in use.
//!
//! Correctness: one transaction names every transaction of the backlog and stays
//! unapplied. After the rest are applied and pruned, its list is still exactly
//! the original, and it keeps no more bytes alive than the same list does on a
//! replica that never stalled. A counting global allocator measures both.
//! Last revised: 2026-12-17
//! Last changed: first version.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use ferrosa_cluster::accord::apply::{ApplyError, ApplyMutation, StorageApplier};
use ferrosa_cluster::accord::state_machine::AccordStateMachine;
use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId, TxnPhase};
use ferrosa_storage::accord::sync_writer::{SyncWriteResult, SyncWriter};

static LIVE: AtomicI64 = AtomicI64::new(0);

struct Counting;

// SAFETY: every call is forwarded unchanged to the system allocator; the
// counter is the only addition.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc(layout);
        if !p.is_null() {
            LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        System.dealloc(p, layout);
        LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Takes every write and keeps none, so only the state machine is measured.
struct KeepsNothing;

impl SyncWriter for KeepsNothing {
    fn write_and_sync(&self, _data: &[u8]) -> SyncWriteResult {
        SyncWriteResult::Ok
    }
}

impl StorageApplier for KeepsNothing {
    fn apply(&self, _txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
        Ok(())
    }
}

fn txn(i: usize) -> TxnId {
    TxnId(Timestamp::new(0, 1_000 + i as u64, 1))
}

/// Commit transaction `i` behind every earlier one, on one key.
fn commit(sm: &mut AccordStateMachine, i: usize, deps: Vec<TxnId>) {
    sm.handle_preaccept(txn(i), txn(i).0, b"key", BallotNumber(0), 0);
    sm.handle_commit(txn(i), txn(i).0, txn(i).0, deps);
}

/// `n` transactions apply and are pruned, and one more, behind all of them, has
/// not: the bytes that come free when that one goes too, which is everything its
/// list kept alive. `stalled`: the `n` first pile up behind the first of them.
/// Otherwise each applies as it commits, so no backlog ever forms.
///
/// The replica's total would not do: its hash maps keep the capacity a backlog
/// gave them.
fn bytes_the_last_one_holds(n: usize, stalled: bool) -> i64 {
    let mut sm =
        AccordStateMachine::with_applier(1, Arc::new(KeepsNothing), Arc::new(KeepsNothing));
    for i in 0..n {
        commit(&mut sm, i, (0..i).map(txn).collect());
        if !stalled {
            sm.handle_apply_writeset(txn(i), vec![b"w".to_vec()]);
        }
    }
    commit(&mut sm, n, (0..n).map(txn).collect());
    if stalled {
        for i in (0..n).rev() {
            sm.handle_apply_writeset(txn(i), vec![b"w".to_vec()]);
        }
    }
    assert_eq!(
        sm.prune_applied(),
        2 * n,
        "a state and a commit record each"
    );
    let kept = sm.get_state(&txn(n)).expect("the last one is unapplied");
    assert_eq!(kept.phase, TxnPhase::Committed);
    let got: HashSet<TxnId> = kept.deps.iter().copied().collect();
    let want: HashSet<TxnId> = (0..n).map(txn).collect();
    assert_eq!(got, want, "its list must outlive the ones it shared with");
    drop((got, want));

    sm.handle_apply_writeset(txn(n), vec![b"w".to_vec()]);
    assert_eq!(sm.get_state(&txn(n)).unwrap().phase, TxnPhase::Applied);
    let before = LIVE.load(Ordering::SeqCst);
    sm.prune_applied();
    before - LIVE.load(Ordering::SeqCst)
}

#[test]
fn a_pruned_backlog_frees_its_lists_though_a_newer_one_shared_them() {
    const N: usize = 1_000;
    let never_stalled = bytes_the_last_one_holds(N, false);
    let stalled = bytes_the_last_one_holds(N, true);
    println!("the last list keeps {never_stalled} bytes never stalled, {stalled} stalled");
    assert!(
        stalled <= never_stalled * 5 / 4,
        "the last list keeps {stalled} bytes alive after the stalled backlog it shared \
         with is gone, against {never_stalled} when nothing ever stalled"
    );
    // Ids are 32 bytes. A tree built in ascending order is half full.
    assert!(
        never_stalled <= (N * 32 * 4) as i64,
        "{never_stalled} bytes for a list of {N}"
    );
}

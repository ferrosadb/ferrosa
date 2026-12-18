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

//! Which transactions a replica has applied, and in what order, compared after
//! every event with a model that keeps every dependency (t_243e5110, CL-109).
//!
//! The wait graph stores shared lists and one watched dependency per waiter, not
//! the edges themselves. These tests hold it to the edges: a transaction applies
//! exactly when its write-set is here and everything it depends on has ended, is
//! gone, or executes after it. They drive `AccordStateMachine`, both through the
//! call that holds the state lock and through the three steps that do not.
//!
//! The named tests are a chain, `C` behind `A` and `B` with `B` behind `A`, and
//! each ends `B` a different way. The property test mixes them all.
//!
//! Last revised: 2026-12-17
//! Last changed: first version.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use ferrosa_cluster::accord::apply::{
    ApplyError, ApplyErrorInfo, ApplyMutation, MutationView, StorageApplier,
};
use ferrosa_cluster::accord::state_machine::{
    execute_apply_durability, execute_apply_retry, AccordStateMachine, ApplyStep,
};
use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId};
use ferrosa_storage::accord::sync_writer::MockSyncWriter;

/// Nanoseconds between the proposed timestamps of consecutive transactions.
const STEP: u64 = 100;

fn stamp(time: u64) -> Timestamp {
    Timestamp::new(0, time, 1)
}

fn txn(i: usize) -> TxnId {
    TxnId(stamp(1_000 + i as u64 * STEP))
}

fn index(id: &TxnId) -> usize {
    ((id.0.time - 1_000) / STEP) as usize
}

/// Which transactions storage refuses.
#[derive(Debug, Clone, Copy, Default)]
enum Refuses {
    #[default]
    Nothing,
    Only(usize),
    Everything,
}

impl Refuses {
    fn refuses(self, i: usize) -> bool {
        match self {
            Self::Nothing => false,
            Self::Only(only) => only == i,
            Self::Everything => true,
        }
    }
}

/// Records what reaches storage, or refuses it. As the `StorageApplier` contract
/// asks, a write-set it already holds is a no-op, counted in `repeats`.
#[derive(Default)]
struct Storage {
    refuses: parking_lot::Mutex<Refuses>,
    /// This node has not learned a column yet, which is why it refuses.
    lacks_column: parking_lot::Mutex<bool>,
    written: parking_lot::Mutex<Vec<usize>>,
    repeats: parking_lot::Mutex<Vec<usize>>,
}

impl StorageApplier for Storage {
    fn apply(&self, txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
        if self.refuses.lock().refuses(index(&txn_id)) {
            return Err(ApplyError::from(ApplyErrorInfo {
                txn_id,
                reason: "injected storage refusal".into(),
            }));
        }
        let mut written = self.written.lock();
        if written.contains(&index(&txn_id)) {
            self.repeats.lock().push(index(&txn_id));
        } else {
            written.push(index(&txn_id));
        }
        Ok(())
    }

    fn awaiting_schema(&self, _mutations: &[MutationView<'_>]) -> Option<String> {
        (*self.lacks_column.lock()).then(|| "a column this node does not have yet".to_string())
    }
}

/// One event at a replica. Every transaction is PreAccepted before the first.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// Committed at its proposed timestamp, or `later` places past it.
    Commit { i: usize, later: u64 },
    /// The write-set arrives, through the call that holds the state lock.
    Apply(usize),
    /// The write-set arrives through the lock-free path, and maintenance prunes
    /// between the decision and the durable step.
    ApplyAcrossPrune(usize),
    /// The same, with another transaction committing in between.
    ApplyAcrossCommit(usize, usize, u64),
    /// Ended without a write: a failed condition or an invalidated transaction.
    EndWithoutWrite(usize),
    /// Maintenance forgets everything that has applied.
    Prune,
    /// What storage refuses from now on.
    Refuse(Refuses),
    /// Maintenance offers refused write-sets to storage again.
    Retry,
}

/// What must be true of a replica, from the full dependency lists.
#[derive(Default)]
struct Model {
    deps: Vec<BTreeSet<usize>>,
    /// Execution time, once committed.
    at: BTreeMap<usize, u64>,
    arrived: BTreeSet<usize>,
    /// Refused by storage and waiting for a retry.
    refused: BTreeSet<usize>,
    ended: BTreeSet<usize>,
    written: BTreeSet<usize>,
}

impl Model {
    /// `i` must not be written before `dep` has ended.
    fn waits_for(&self, i: usize, dep: usize) -> bool {
        !self.ended.contains(&dep) && self.at.get(&dep).is_none_or(|t| *t < self.at[&i])
    }

    fn settle(&mut self, refuses: Refuses) {
        loop {
            let ready = self.arrived.iter().copied().find(|i| {
                !self.ended.contains(i)
                    && !self.refused.contains(i)
                    && !self.deps[*i].iter().any(|dep| self.waits_for(*i, *dep))
            });
            let Some(i) = ready else { break };
            if refuses.refuses(i) {
                self.refused.insert(i);
            } else {
                self.ended.insert(i);
                self.written.insert(i);
            }
        }
    }
}

struct Replica {
    sm: AccordStateMachine,
    storage: Arc<Storage>,
    model: Model,
}

impl Replica {
    fn new(deps: &[Vec<usize>]) -> Self {
        let storage = Arc::new(Storage::default());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), storage.clone());
        for i in 0..deps.len() {
            sm.handle_preaccept(txn(i), txn(i).0, b"key", BallotNumber(0), 0);
        }
        let model = Model {
            deps: deps.iter().map(|d| d.iter().copied().collect()).collect(),
            ..Model::default()
        };
        Self { sm, storage, model }
    }

    fn commit(&mut self, i: usize, later: u64) {
        if self.model.ended.contains(&i) || self.model.at.contains_key(&i) {
            return;
        }
        // The last digits keep two execution times from being equal.
        let t = txn(i).0.time + later * STEP + u64::from(later > 0) * (1 + i as u64);
        let deps = self.model.deps[i].iter().map(|d| txn(*d)).collect();
        self.sm.handle_commit(txn(i), txn(i).0, stamp(t), deps);
        self.model.at.insert(i, t);
    }

    /// A coordinator sends an Apply only once the commit is acknowledged.
    fn arrives(&mut self, i: usize) -> bool {
        let sent = self.model.at.contains_key(&i) && !self.model.ended.contains(&i);
        if sent {
            self.model.arrived.insert(i);
            // Offered to storage again, whatever it said before.
            self.model.refused.remove(&i);
        }
        sent
    }

    fn apply_unlocked(&mut self, i: usize, between: impl FnOnce(&mut Self)) {
        if !self.arrives(i) {
            return between(self);
        }
        let ApplyStep::Durable(work) = self.sm.begin_apply_owned(txn(i), vec![b"w".to_vec()])
        else {
            panic!("a committed write owes durable work");
        };
        between(self);
        let outcome = execute_apply_durability(*work);
        self.sm.finish_apply(txn(i), outcome);
    }

    fn step(&mut self, step: Step) {
        let before = self.storage.written.lock().len();
        let ended_before = self.model.ended.clone();
        match step {
            Step::Commit { i, later } => self.commit(i, later),
            Step::Apply(i) => {
                if self.arrives(i) {
                    self.sm.handle_apply_writeset(txn(i), vec![b"w".to_vec()]);
                }
            }
            Step::ApplyAcrossPrune(i) => self.apply_unlocked(i, |r| {
                r.sm.prune_applied();
            }),
            Step::ApplyAcrossCommit(i, k, later) => {
                self.apply_unlocked(i, |r| r.commit(k, later));
            }
            Step::EndWithoutWrite(i) => {
                if self.model.ended.insert(i) {
                    self.model.refused.remove(&i);
                    self.sm.handle_apply_writeset(txn(i), Vec::new());
                }
            }
            Step::Prune => {
                self.sm.prune_applied();
            }
            Step::Refuse(what) => *self.storage.refuses.lock() = what,
            Step::Retry => {
                self.model.refused.clear();
                if let Some(work) = self.sm.begin_apply_retry() {
                    let outcome = execute_apply_retry(work);
                    self.sm.finish_apply_retry(outcome);
                }
            }
        }
        let refuses = *self.storage.refuses.lock();
        self.model.settle(refuses);
        self.check(step, before, ended_before);
    }

    fn check(&self, step: Step, before: usize, ended_before: BTreeSet<usize>) {
        let written = self.storage.written.lock();
        let got: BTreeSet<usize> = written.iter().copied().collect();
        // Two deliveries of one Apply can both be past the decision when the
        // first is released. Nothing else may offer a write-set twice.
        let redelivered = match step {
            Step::ApplyAcrossCommit(i, ..) => vec![i],
            _ => Vec::new(),
        };
        for i in self.storage.repeats.lock().drain(..) {
            assert!(redelivered.contains(&i), "{step:?}: {i} was written twice");
        }
        assert_eq!(
            got, self.model.written,
            "{step:?}: written (left) differs from what the full dependency lists allow (right)"
        );
        // Within the step, each one only after what it waits for.
        let mut ended = ended_before;
        ended.extend(self.model.ended.difference(&self.model.written));
        for i in &written[before..] {
            for dep in &self.model.deps[*i] {
                let first = self.model.at.get(dep).is_none_or(|t| *t < self.model.at[i]);
                assert!(
                    !first || ended.contains(dep),
                    "{step:?}: {i} was written before {dep}, which executes first"
                );
            }
            ended.insert(*i);
        }
    }

    fn written(&self) -> Vec<usize> {
        self.storage.written.lock().clone()
    }

    /// Everything arrives in the end, so everything must end.
    fn finish(&mut self) {
        self.step(Step::Refuse(Refuses::Nothing));
        self.step(Step::Retry);
        for i in 0..self.model.deps.len() {
            self.step(Step::Commit { i, later: 0 });
        }
        for i in 0..self.model.deps.len() {
            self.step(Step::Apply(i));
        }
        assert_eq!(self.model.ended.len(), self.model.deps.len());
        assert_eq!(
            self.sm.stalled_applies(std::time::Duration::ZERO),
            None,
            "nothing may stay parked"
        );
    }
}

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const D: usize = 3;

/// `B` behind `A`, `C` behind both, `D` behind all three; committed in order.
fn chain() -> Replica {
    let mut replica = Replica::new(&[vec![], vec![A], vec![A, B], vec![A, B, C]]);
    for i in [A, B, C, D] {
        replica.step(Step::Commit { i, later: 0 });
    }
    replica
}

/// The last message about `A` that reaches a replica before a partition.
#[derive(Debug, Clone, Copy, PartialEq)]
enum CutAfter {
    PreAccept,
    Commit,
}

/// C6.2: `B` depends on `A`, and a partition keeps the rest of `A` from one
/// replica while all of `B` reaches it. The replica must not write `B` until the
/// partition heals and `A` is written, whichever message was the last to pass.
/// The replicas on the other side write both at once.
///
/// Not covered: a replica that received nothing about `A`. It does not wait, by
/// the rule on `AccordStateMachine::ordered_deps`; whether that is safe is
/// forge task t_c109fc06.
#[test]
fn dep_wait_ordering_under_partition() {
    let deps = [vec![], vec![A]];
    for cut in [CutAfter::PreAccept, CutAfter::Commit] {
        let mut cut_off = Replica::new(&deps);
        let mut majority = [Replica::new(&deps), Replica::new(&deps)];

        for replica in &mut majority {
            replica.step(Step::Commit { i: A, later: 0 });
            replica.step(Step::Apply(A));
        }
        if cut == CutAfter::Commit {
            cut_off.step(Step::Commit { i: A, later: 0 });
        }
        for replica in majority.iter_mut().chain([&mut cut_off]) {
            replica.step(Step::Commit { i: B, later: 0 });
            replica.step(Step::Apply(B));
        }
        // Maintenance runs while the partition lasts. It must not let `B` pass.
        cut_off.step(Step::Prune);
        cut_off.step(Step::Retry);

        for replica in &majority {
            assert_eq!(
                replica.written(),
                [A, B],
                "cut after {cut:?}: majority side"
            );
        }
        assert_eq!(
            cut_off.written(),
            [0usize; 0],
            "cut after {cut:?}: B was written while the A it depends on is missing"
        );

        // Healed: what the partition held back is delivered.
        cut_off.step(Step::Commit { i: A, later: 0 });
        cut_off.step(Step::Apply(A));
        assert_eq!(
            cut_off.written(),
            [A, B],
            "cut after {cut:?}: after the heal"
        );
        cut_off.finish();
    }
}

/// `D` waits for `B` when `A` and `B` apply and are pruned. A transaction that
/// was already past its decision then registers on the pruned `B`, which must not
/// make `D` wait for it again.
#[test]
fn a_pruned_transaction_stays_resolved_for_the_ones_behind_it() {
    let mut replica = chain();
    replica.step(Step::Apply(D));
    replica.step(Step::Apply(A));
    replica.step(Step::Apply(B));
    replica.step(Step::ApplyAcrossPrune(C));
    assert_eq!(replica.written(), [A, B, C, D]);
    replica.finish();
}

/// `B` is ended without a write while `C` is behind it. `C` must still wait for
/// `A`, which only its own list says now.
#[test]
fn an_invalidated_transaction_leaves_the_ones_behind_it_waiting_for_the_rest() {
    let mut replica = chain();
    replica.step(Step::Apply(B));
    replica.step(Step::Apply(C));
    replica.step(Step::EndWithoutWrite(B));
    assert_eq!(replica.written(), [0usize; 0], "A has not applied");
    replica.step(Step::Apply(A));
    assert_eq!(replica.written(), [A, C]);
    replica.finish();
}

/// Storage refuses `B` as the cascade reaches it. `C` and `D` must not pass it,
/// and must follow once it is taken.
#[test]
fn a_refused_transaction_holds_the_ones_behind_it_until_the_retry() {
    let mut replica = chain();
    replica.step(Step::Apply(D));
    replica.step(Step::Apply(C));
    replica.step(Step::Apply(B));
    replica.step(Step::Refuse(Refuses::Only(B)));
    // `A` ends without a write, so the cascade offers storage `B` first.
    replica.step(Step::EndWithoutWrite(A));
    assert_eq!(replica.written(), [0usize; 0]);
    replica.step(Step::Refuse(Refuses::Nothing));
    replica.step(Step::Retry);
    assert_eq!(replica.written(), [B, C, D]);
    replica.finish();
}

/// Everything behind `B` is here and `A` has applied, and `B`'s write-set comes
/// last.
#[test]
fn a_late_transaction_holds_the_ones_behind_it_and_then_releases_them() {
    let mut replica = chain();
    for i in [D, C, A] {
        replica.step(Step::Apply(i));
    }
    replica.step(Step::Prune);
    assert_eq!(replica.written(), [A]);
    replica.step(Step::Apply(B));
    assert_eq!(replica.written(), [A, B, C, D]);
    replica.finish();
}

/// `B` commits with a later timestamp than it was proposed with, after `C` and
/// `D` parked behind it. Neither waits for `B` any more, both still wait for `A`,
/// and `B` now follows them.
#[test]
fn a_transaction_committed_later_than_proposed_releases_the_ones_behind_it() {
    let mut replica = Replica::new(&[vec![], vec![A, C, D], vec![A, B], vec![A, B, C]]);
    for i in [A, C, D] {
        replica.step(Step::Commit { i, later: 0 });
    }
    replica.step(Step::Apply(C));
    replica.step(Step::Apply(D));
    replica.step(Step::Commit { i: B, later: 5 });
    assert_eq!(replica.written(), [0usize; 0], "A has not applied");
    replica.step(Step::Apply(B));
    replica.step(Step::Apply(A));
    assert_eq!(replica.written(), [A, C, D, B]);
    replica.finish();
}

/// `C` waits for `B` and is then ended without a write. `B`, whose list names `C`
/// too, is past its decision when `C` is pruned, so it registers on `C`. That is
/// no cycle: `C` waits for nothing any more. The graph used to keep half of its
/// edge, and refused the committed write of `B` for good.
#[test]
fn a_transaction_that_ended_while_waiting_closes_no_cycle() {
    let mut replica = Replica::new(&[vec![], vec![C], vec![B]]);
    replica.step(Step::Commit { i: C, later: 1 });
    replica.step(Step::Commit { i: B, later: 0 });
    replica.step(Step::Apply(C));
    replica.step(Step::EndWithoutWrite(C));
    replica.step(Step::ApplyAcrossPrune(B));
    assert_eq!(replica.written(), [B]);
    replica.finish();
}

/// The Apply of `B` arrives twice. The first copy parks on `D`, and is released
/// when `D` commits to run later, while the second is past its decision. The
/// second must not stay parked and be written again when `D` applies.
#[test]
fn a_repeated_apply_does_not_park_a_transaction_that_has_applied() {
    let mut replica = Replica::new(&[vec![], vec![D], vec![], vec![]]);
    replica.step(Step::Commit { i: B, later: 0 });
    replica.step(Step::Apply(B));
    replica.step(Step::ApplyAcrossCommit(B, D, 5));
    assert_eq!(replica.written(), [B]);
    assert_eq!(
        replica.sm.stalled_applies(std::time::Duration::ZERO),
        None,
        "B has applied, so nothing is left to hold"
    );
    replica.step(Step::Apply(D));
    assert_eq!(replica.written(), [B, D]);
    replica.finish();
}

fn step(n: usize) -> impl proptest::strategy::Strategy<Value = Step> {
    use proptest::prelude::*;
    let later = || prop_oneof![2 => Just(0u64), 1 => 1u64..8];
    prop_oneof![
        5 => (0..n, later()).prop_map(|(i, later)| Step::Commit { i, later }),
        5 => (0..n).prop_map(Step::Apply),
        3 => (0..n).prop_map(Step::ApplyAcrossPrune),
        3 => (0..n, 0..n, later()).prop_map(|(i, k, l)| Step::ApplyAcrossCommit(i, k, l)),
        1 => (0..n).prop_map(Step::EndWithoutWrite),
        1 => Just(Step::Prune),
        1 => prop_oneof![Just(Refuses::Nothing), Just(Refuses::Everything)].prop_map(Step::Refuse),
        1 => Just(Step::Retry),
    ]
}

/// Nothing sends an Apply again, so a write-set that arrives before its column
/// does must be kept, whether or not it also waits for another transaction.
#[test]
fn a_write_that_arrives_before_its_column_and_its_dependency_is_not_lost() {
    let mut replica = chain();
    *replica.storage.lacks_column.lock() = true;
    replica.step(Step::Refuse(Refuses::Only(B)));
    replica.step(Step::ApplyAcrossPrune(B));
    replica.step(Step::Apply(A));
    assert_eq!(replica.written(), [A], "B still lacks its column");
    *replica.storage.lacks_column.lock() = false;
    replica.step(Step::Refuse(Refuses::Nothing));
    replica.step(Step::Retry);
    assert_eq!(replica.written(), [A, B]);
    replica.finish();
}

/// Any dependency lists (a transaction may name one proposed after it, as a
/// quorum's merged list can), any interleaving.
#[test]
fn a_replica_writes_exactly_what_the_full_dependency_lists_allow() {
    use proptest::collection::vec;
    let histories = (vec(vec(0usize..8, 0..8), 8), vec(step(8), 1..60));
    ferrosa_common::property_check::check(3_000, &histories, |(edges, steps)| {
        let deps: Vec<Vec<usize>> = edges
            .into_iter()
            .enumerate()
            .map(|(i, deps)| deps.into_iter().filter(|dep| *dep != i).collect())
            .collect();
        let mut replica = Replica::new(&deps);
        for step in steps {
            replica.step(step);
        }
        replica.finish();
    });
}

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

//! The dependency set of an Accord transaction, stored so that nearly identical
//! sets cost nearly nothing (t_243e5110).
//!
//! When one transaction never applies on a replica, every later transaction on
//! its key names the whole backlog, and each list differs from the one before it
//! by about one entry. Stored as separate hash sets, N stalled transactions held
//! N²/2 entries, in four places, and a 2 GB node died after about 5,000 writes.
//!
//! [`DepSet`] is a persistent B-tree: a copy shares every block with the
//! original, and a change copies only the path to it. [`DepSet::sharing`] builds
//! a set out of the blocks of an earlier, similar one.
//!
//! Correctness:
//! - EXACT: a set holds precisely the ids it was built from, whatever it shares
//!   with. Sharing decides the cost, never the content.
//! - A set keeps only blocks that hold its own entries, so dropping an old set
//!   frees everything no newer set still contains; there is no chain to pin.
//! - The encoding is the one `HashSet<TxnId>` has (a count, then each id), so
//!   `TxnState` on the wire is unchanged.
//!
//! Last revised: 2026-12-17
//! Last changed: first version.

use std::collections::HashSet;

use imbl::OrdSet;
use serde::ser::SerializeSeq;

use crate::accord::TxnId;

/// A transaction's dependencies, ordered by [`TxnId`]. Cloning is constant time.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct DepSet(OrdSet<TxnId>);

impl DepSet {
    /// The empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// The set of exactly the ids in `wanted`, built from the blocks of whichever
    /// set in `bases` is closest in size.
    ///
    /// A base that differs in more entries than `wanted` has is not used: its
    /// blocks would be copied anyway.
    pub fn sharing<'a>(
        mut wanted: Vec<TxnId>,
        bases: impl IntoIterator<Item = &'a DepSet>,
    ) -> Self {
        wanted.sort_unstable();
        wanted.dedup();
        let base = bases
            .into_iter()
            .filter(|base| !base.is_empty())
            .min_by_key(|base| base.len().abs_diff(wanted.len()));
        base.and_then(|base| base.edited_to(&wanted))
            .unwrap_or_else(|| Self(wanted.into_iter().collect()))
    }

    /// `self` with the differences to `wanted` (sorted, no duplicates) applied,
    /// or `None` when there are more of them than entries.
    fn edited_to(&self, wanted: &[TxnId]) -> Option<Self> {
        let mut added: Vec<TxnId> = Vec::new();
        let mut removed: Vec<TxnId> = Vec::new();
        let mut held = self.0.iter().copied().peekable();
        for id in wanted.iter().copied() {
            while let Some(extra) = held.next_if(|h| *h < id) {
                removed.push(extra);
            }
            if held.next_if_eq(&id).is_none() {
                added.push(id);
            }
            if added.len() + removed.len() > wanted.len() {
                return None;
            }
        }
        for extra in held {
            removed.push(extra);
            if added.len() + removed.len() > wanted.len() {
                return None;
            }
        }
        let mut set = self.0.clone();
        for id in &removed {
            set.remove(id);
        }
        for id in added {
            set.insert(id);
        }
        debug_assert_eq!(set.len(), wanted.len());
        Some(Self(set))
    }

    /// Number of dependencies.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether `id` is a dependency.
    pub fn contains(&self, id: &TxnId) -> bool {
        self.0.contains(id)
    }

    /// The earliest dependency.
    pub fn first(&self) -> Option<&TxnId> {
        self.0.get_min()
    }

    /// The latest dependency.
    pub fn last(&self) -> Option<&TxnId> {
        self.0.get_max()
    }

    /// The dependencies in ascending order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &TxnId> + '_ {
        self.0.iter()
    }

    /// Add `id`; `false` when it was already there.
    pub fn insert(&mut self, id: TxnId) -> bool {
        self.0.insert(id).is_none()
    }

    /// Remove `id`; `false` when it was not there.
    pub fn remove(&mut self, id: &TxnId) -> bool {
        self.0.remove(id).is_some()
    }
}

impl std::fmt::Debug for DepSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

impl FromIterator<TxnId> for DepSet {
    fn from_iter<I: IntoIterator<Item = TxnId>>(ids: I) -> Self {
        Self(ids.into_iter().collect())
    }
}

impl From<HashSet<TxnId>> for DepSet {
    fn from(ids: HashSet<TxnId>) -> Self {
        ids.into_iter().collect()
    }
}

impl From<Vec<TxnId>> for DepSet {
    fn from(ids: Vec<TxnId>) -> Self {
        ids.into_iter().collect()
    }
}

impl serde::Serialize for DepSet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.len()))?;
        for id in self.iter() {
            seq.serialize_element(id)?;
        }
        seq.end()
    }
}

impl<'de> serde::Deserialize<'de> for DepSet {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<TxnId>::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accord::Timestamp;
    use proptest::prelude::*;

    fn id(time: u64) -> TxnId {
        TxnId(Timestamp::new(0, time, 1))
    }

    fn set(times: &HashSet<u64>) -> HashSet<TxnId> {
        times.iter().map(|t| id(*t)).collect()
    }

    /// One step of a history: what the next list does to the previous one.
    #[derive(Debug, Clone)]
    enum Step {
        /// The ordinary case: one newer transaction.
        Append,
        /// Ids out of arrival order, some of them repeated.
        Insert(Vec<u64>),
        /// Dependencies applied and pruned.
        Prune(Vec<u64>),
        /// A list unlike any earlier one.
        Unrelated(Vec<u64>),
    }

    fn step() -> impl Strategy<Value = Step> {
        let ids = || proptest::collection::vec(0u64..400, 0..40);
        prop_oneof![
            4 => Just(Step::Append),
            2 => ids().prop_map(Step::Insert),
            2 => ids().prop_map(Step::Prune),
            1 => ids().prop_map(Step::Unrelated),
        ]
    }

    /// Every list in a random history expands to exactly the set it was built
    /// from, and building later ones never changes an earlier one.
    #[test]
    fn a_shared_list_is_exactly_the_original_set() {
        let histories = proptest::collection::vec(step(), 1..120);
        crate::property_check::check(256, &histories, |steps| {
            let mut model: HashSet<u64> = HashSet::new();
            let mut next = 1_000u64;
            let mut history: Vec<(DepSet, HashSet<TxnId>)> = Vec::new();
            for step in steps {
                // Frames carry lists in any order and may repeat an id.
                let mut repeated: Vec<u64> = Vec::new();
                match step {
                    Step::Append => {
                        model.insert(next);
                        next += 1;
                    }
                    Step::Insert(ids) => {
                        model.extend(&ids);
                        repeated = ids;
                    }
                    Step::Prune(ids) => model.retain(|m| !ids.contains(m)),
                    Step::Unrelated(ids) => model = ids.into_iter().collect(),
                }
                let wanted: Vec<TxnId> = model.iter().copied().chain(repeated).map(id).collect();
                let bases = history.iter().rev().take(2).map(|(built, _)| built);
                let built = DepSet::sharing(wanted, bases);
                history.push((built, set(&model)));
            }
            for (built, want) in &history {
                assert_eq!(built.len(), want.len());
                let got: HashSet<TxnId> = built.iter().copied().collect();
                assert_eq!(&got, want);
                for probe in (0..400).chain(1_000..next) {
                    assert_eq!(built.contains(&id(probe)), want.contains(&id(probe)));
                }
                let bytes = bincode::serialize(built).unwrap();
                let old: HashSet<TxnId> = bincode::deserialize(&bytes).unwrap();
                assert_eq!(&old, want, "decoded as the old type");
                let back: DepSet =
                    bincode::deserialize(&bincode::serialize(want).unwrap()).unwrap();
                assert_eq!(&back, built, "encoded by the old type");
            }
        });
    }

    /// Far past any depth a chain of differences could be followed: each list is
    /// built from the one before it, and the last is still exact.
    #[test]
    fn a_list_at_the_end_of_a_very_long_history_is_exact() {
        const N: u64 = 20_000;
        let mut last = DepSet::new();
        for i in 0..N {
            last.insert(id(i));
        }
        assert_eq!(last.len(), N as usize);
        assert!(last.iter().copied().eq((0..N).map(id)));
        assert_eq!(
            (last.first(), last.last()),
            (Some(&id(0)), Some(&id(N - 1)))
        );
    }
}

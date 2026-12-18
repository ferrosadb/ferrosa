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

//! Part of a partition: the rows between two positions in clustering order.
//! Correctness: A position names a clustering prefix, so `=`, `<`, `<=`, `>`,
//! `>=` and a fixed leading column all become the same two bounds.
//! Both bounds are in storage order, ascending in every column: a `DESC` column
//! is read by reading the range backwards.
//! Last revised: 2026-12-17
//! Last changed: Added, so a range read can seek instead of filtering (t_321e923b).

use std::cmp::Ordering;

use crate::clustering_order::ClusteringComparator;

/// A position between rows, next to every row whose clustering key starts with
/// the given components. The prefix is encoded like a clustering key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowBound {
    /// Just before the first such row: the start of `>=`, the end of `<`.
    Before(Vec<u8>),
    /// Just after the last such row: the start of `>`, the end of `<=`.
    After(Vec<u8>),
}

impl RowBound {
    /// Where the row `clustering` lies relative to this position. Never
    /// `Equal`: a position is between rows.
    fn side_of(&self, order: &ClusteringComparator, clustering: &[u8]) -> Ordering {
        match self {
            Self::Before(prefix) => order
                .compare_to_prefix(clustering, prefix)
                .then(Ordering::Greater),
            Self::After(prefix) => order
                .compare_to_prefix(clustering, prefix)
                .then(Ordering::Less),
        }
    }
}

/// The rows between two positions; `None` is that end of the partition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowRange {
    pub start: Option<RowBound>,
    pub end: Option<RowBound>,
}

impl RowRange {
    /// `Less` for a row before the range, `Equal` for one inside it and
    /// `Greater` for one past it.
    pub fn locate(&self, order: &ClusteringComparator, clustering: &[u8]) -> Ordering {
        let before = |bound: &RowBound| bound.side_of(order, clustering) == Ordering::Less;
        if self.start.as_ref().is_some_and(before) {
            Ordering::Less
        } else if self.end.as_ref().is_some_and(|end| !before(end)) {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INT: &str = "org.apache.cassandra.db.marshal.Int32Type";
    const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";

    fn int(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    fn composite(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for part in parts {
            out.extend_from_slice(&(part.len() as u16).to_be_bytes());
            out.extend_from_slice(part);
        }
        out
    }

    #[test]
    fn bounds_order_numbers_by_value() {
        let order = ClusteringComparator::from_types([INT]);
        let range = RowRange {
            start: Some(RowBound::Before(int(-2))),
            end: Some(RowBound::Before(int(3))),
        };
        let inside: Vec<i32> = (-5..6)
            .filter(|v| range.locate(&order, &int(*v)) == Ordering::Equal)
            .collect();
        assert_eq!(inside, [-2, -1, 0, 1, 2]);
        assert_eq!(range.locate(&order, &int(-3)), Ordering::Less);
        assert_eq!(range.locate(&order, &int(3)), Ordering::Greater);
    }

    #[test]
    fn after_excludes_at_the_start_and_includes_at_the_end() {
        let order = ClusteringComparator::from_types([INT]);
        let range = RowRange {
            start: Some(RowBound::After(int(1))),
            end: Some(RowBound::After(int(3))),
        };
        let inside: Vec<i32> = (0..6)
            .filter(|v| range.locate(&order, &int(*v)) == Ordering::Equal)
            .collect();
        assert_eq!(inside, [2, 3]);
    }

    /// A shorter text is not a prefix of a longer one: bounds are on whole
    /// components.
    #[test]
    fn a_prefix_is_whole_components() {
        let order = ClusteringComparator::from_types([TEXT, INT]);
        let prefix = composite(&[b"ab"]);
        let range = RowRange {
            start: Some(RowBound::Before(prefix.clone())),
            end: Some(RowBound::After(prefix)),
        };
        let at = |text: &[u8], n: i32| range.locate(&order, &composite(&[text, &int(n)]));
        assert_eq!(at(b"ab", i32::MIN), Ordering::Equal);
        assert_eq!(at(b"ab", i32::MAX), Ordering::Equal);
        assert_eq!(at(b"aa", 0), Ordering::Less);
        assert_eq!(at(b"abc", 0), Ordering::Greater);
    }

    /// `ck > ''` is a bound, not the absence of one.
    #[test]
    fn the_empty_value_is_a_bound_of_its_own() {
        let order = ClusteringComparator::from_types([TEXT]);
        let after = RowRange {
            start: Some(RowBound::After(vec![])),
            end: None,
        };
        let up_to = RowRange {
            start: None,
            end: Some(RowBound::After(vec![])),
        };
        assert_eq!(after.locate(&order, b""), Ordering::Less);
        assert_eq!(after.locate(&order, b"a"), Ordering::Equal);
        assert_eq!(up_to.locate(&order, b""), Ordering::Equal);
        assert_eq!(up_to.locate(&order, b"a"), Ordering::Greater);

        let order = ClusteringComparator::from_types([TEXT, INT]);
        let after = RowRange {
            start: Some(RowBound::After(composite(&[b""]))),
            end: None,
        };
        let at = |text: &[u8]| after.locate(&order, &composite(&[text, &int(1)]));
        assert_eq!(at(b""), Ordering::Less);
        assert_eq!(at(b"a"), Ordering::Equal);
    }

    #[test]
    fn an_open_range_holds_every_row() {
        let order = ClusteringComparator::from_types([INT]);
        assert_eq!(
            RowRange::default().locate(&order, &int(i32::MIN)),
            Ordering::Equal
        );
    }
}

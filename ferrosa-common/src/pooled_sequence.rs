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

//! Immutable rank-indexed AVL sequence over bounded reusable metadata.
//!
//! Construction preallocates nodes. Snapshots and updates allocate no metadata.
//! Literal zero total allocations requires nonallocating `T::clone` (e.g. Arc).
//! Store payload bytes behind immutable shared handles. Capacity must cover live
//! snapshot paths and temporary update nodes; exhaustion has no heap fallback.
use crate::reusable::{Published, ReusablePool};
use std::cmp::Ordering;
type Link<T> = Option<Published<Node<T>>>;
struct Node<T> {
    payload: Option<T>,
    left: Link<T>,
    right: Link<T>,
    height: usize,
    len: usize,
}
impl<T> Node<T> {
    fn empty() -> Self {
        Self {
            payload: None,
            left: None,
            right: None,
            height: 0,
            len: 0,
        }
    }
    fn clear(&mut self) {
        self.payload = None;
        self.left = None;
        self.right = None;
        self.height = 0;
        self.len = 0;
    }
    fn value(&self) -> &T {
        self.payload.as_ref().expect("published node payload")
    }
}
fn len<T>(n: &Link<T>) -> usize {
    n.as_ref().map_or(0, |n| n.len)
}
fn height<T>(n: &Link<T>) -> usize {
    n.as_ref().map_or(0, |n| n.height)
}
/// Fixed-capacity arena shared by sequences and snapshots.
pub struct SequencePool<T> {
    nodes: ReusablePool<Node<T>>,
}
impl<T> Clone for SequencePool<T> {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
        }
    }
}
impl<T> SequencePool<T> {
    /// Preallocate nodes. Zero capacity supports empty sequences only.
    pub fn new(node_capacity: usize) -> Self {
        Self {
            nodes: ReusablePool::with_recycle(node_capacity, |_| Node::empty(), Node::clear),
        }
    }
    /// Create an empty root sharing this pool.
    pub fn empty(&self) -> Sequence<T> {
        Sequence {
            pool: self.clone(),
            root: None,
        }
    }
    fn node(
        &self,
        value: T,
        left: Link<T>,
        right: Link<T>,
    ) -> Result<Published<Node<T>>, SequenceError> {
        let mut n = self.nodes.try_take().ok_or(SequenceError::PoolExhausted)?;
        n.height = 1 + height(&left).max(height(&right));
        n.len = 1 + len(&left) + len(&right);
        n.payload = Some(value);
        n.left = left;
        n.right = right;
        Ok(n.freeze())
    }
}
/// Immutable shared root with transactional writer operations.
pub struct Sequence<T> {
    pool: SequencePool<T>,
    root: Link<T>,
}
impl<T> Clone for Sequence<T> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            root: self.root.clone(),
        }
    }
}
/// An update failed without changing the sequence.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SequenceError {
    PoolExhausted,
    OutOfBounds,
}
impl<T> Sequence<T> {
    /// Number of elements.
    pub fn len(&self) -> usize {
        len(&self.root)
    }
    /// Whether there are no elements.
    pub fn is_empty(&self) -> bool {
        self.root.is_none()
    }
    /// Borrow an element by rank in logarithmic time.
    pub fn get(&self, mut index: usize) -> Option<&T> {
        let mut current = self.root.as_deref();
        while let Some(n) = current {
            let rank = len(&n.left);
            match index.cmp(&rank) {
                Ordering::Less => current = n.left.as_deref(),
                Ordering::Equal => return Some(n.value()),
                Ordering::Greater => {
                    index -= rank + 1;
                    current = n.right.as_deref();
                }
            }
        }
        None
    }
    /// Lazy fixed-stack traversal without payload clones.
    pub fn iter(&self) -> Iter<'_, T> {
        let mut i = Iter {
            front: Stack::new(),
            back: Stack::new(),
            remaining: self.len(),
        };
        i.front.push_path(self.root.as_deref(), false);
        i.back.push_path(self.root.as_deref(), true);
        i
    }
    /// Binary search a sequence sorted according to the comparator.
    pub fn binary_search_by(
        &self,
        mut compare: impl FnMut(&T) -> Ordering,
    ) -> Result<usize, usize> {
        let mut offset = 0;
        let mut current = self.root.as_deref();
        while let Some(n) = current {
            let rank = offset + len(&n.left);
            match compare(n.value()) {
                Ordering::Less => {
                    offset = rank + 1;
                    current = n.right.as_deref();
                }
                Ordering::Equal => return Ok(rank),
                Ordering::Greater => current = n.left.as_deref(),
            }
        }
        Err(offset)
    }
}
impl<T: Clone> SequencePool<T> {
    // Only balanced output nodes are published; untouched subtrees stay shared.
    fn balanced(
        &self,
        value: T,
        left: Link<T>,
        right: Link<T>,
    ) -> Result<Published<Node<T>>, SequenceError> {
        if height(&left) > height(&right) + 1 {
            let l = left.as_ref().expect("left-heavy node");
            if height(&l.left) >= height(&l.right) {
                let r = self.node(value, l.right.clone(), right)?;
                self.node(l.value().clone(), l.left.clone(), Some(r))
            } else {
                let m = l.right.as_ref().expect("inner rotation node");
                let a = self.node(l.value().clone(), l.left.clone(), m.left.clone())?;
                let b = self.node(value, m.right.clone(), right)?;
                self.node(m.value().clone(), Some(a), Some(b))
            }
        } else if height(&right) > height(&left) + 1 {
            let r = right.as_ref().expect("right-heavy node");
            if height(&r.right) >= height(&r.left) {
                let l = self.node(value, left, r.left.clone())?;
                self.node(r.value().clone(), Some(l), r.right.clone())
            } else {
                let m = r.left.as_ref().expect("inner rotation node");
                let a = self.node(value, left, m.left.clone())?;
                let b = self.node(r.value().clone(), m.right.clone(), r.right.clone())?;
                self.node(m.value().clone(), Some(a), Some(b))
            }
        } else {
            self.node(value, left, right)
        }
    }
    fn insert(
        &self,
        root: &Link<T>,
        index: usize,
        value: T,
    ) -> Result<Published<Node<T>>, SequenceError> {
        let Some(n) = root else {
            return self.node(value, None, None);
        };
        let rank = len(&n.left);
        if index <= rank {
            let child = self.insert(&n.left, index, value)?;
            self.balanced(n.value().clone(), Some(child), n.right.clone())
        } else {
            let child = self.insert(&n.right, index - rank - 1, value)?;
            self.balanced(n.value().clone(), n.left.clone(), Some(child))
        }
    }
    fn replace(
        &self,
        n: &Node<T>,
        index: usize,
        value: T,
    ) -> Result<Published<Node<T>>, SequenceError> {
        let rank = len(&n.left);
        match index.cmp(&rank) {
            Ordering::Equal => self.node(value, n.left.clone(), n.right.clone()),
            Ordering::Less => {
                let child = self.replace(n.left.as_deref().expect("valid rank"), index, value)?;
                self.node(n.value().clone(), Some(child), n.right.clone())
            }
            Ordering::Greater => {
                let child = self.replace(
                    n.right.as_deref().expect("valid rank"),
                    index - rank - 1,
                    value,
                )?;
                self.node(n.value().clone(), n.left.clone(), Some(child))
            }
        }
    }
}
impl<T: Clone> Sequence<T> {
    /// Insert at index <= len. Failure leaves the old root intact.
    pub fn try_insert(&mut self, index: usize, value: T) -> Result<(), SequenceError> {
        if index > self.len() {
            return Err(SequenceError::OutOfBounds);
        }
        let root = self.pool.insert(&self.root, index, value)?;
        self.root = Some(root);
        Ok(())
    }
    /// Replace at index < len, cloning only payload handles on the path.
    pub fn try_replace(&mut self, index: usize, value: T) -> Result<(), SequenceError> {
        if index >= self.len() {
            return Err(SequenceError::OutOfBounds);
        }
        let root = self.pool.replace(
            self.root.as_deref().expect("valid nonempty rank"),
            index,
            value,
        )?;
        self.root = Some(root);
        Ok(())
    }
}
// AVL height < 2 log2(n + 1), including all usize-representable tree sizes.
const STACK_CAPACITY: usize = 2 * usize::BITS as usize + 1;
struct Stack<'a, T> {
    entries: [Option<&'a Node<T>>; STACK_CAPACITY],
    used: usize,
}
impl<'a, T> Stack<'a, T> {
    fn new() -> Self {
        Self {
            entries: [None; STACK_CAPACITY],
            used: 0,
        }
    }
    fn push_path(&mut self, mut node: Option<&'a Node<T>>, reverse: bool) {
        while let Some(n) = node {
            assert!(self.used < STACK_CAPACITY, "AVL height invariant violated");
            self.entries[self.used] = Some(n);
            self.used += 1;
            node = if reverse {
                n.right.as_deref()
            } else {
                n.left.as_deref()
            };
        }
    }
    fn next(&mut self, reverse: bool) -> &'a T {
        self.used = self.used.checked_sub(1).expect("remaining traversal path");
        let n = self.entries[self.used]
            .take()
            .expect("occupied traversal entry");
        self.push_path(
            if reverse {
                n.left.as_deref()
            } else {
                n.right.as_deref()
            },
            reverse,
        );
        n.value()
    }
}
/// Borrowed fixed-stack double-ended, exact-size, fused iterator.
pub struct Iter<'a, T> {
    front: Stack<'a, T>,
    back: Stack<'a, T>,
    remaining: usize,
}
impl<'a, T> Iterator for Iter<'a, T> {
    type Item = &'a T;
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(self.front.next(false))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}
impl<T> DoubleEndedIterator for Iter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(self.back.next(true))
    }
}
impl<T> ExactSizeIterator for Iter<'_, T> {}
impl<T> std::iter::FusedIterator for Iter<'_, T> {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;

    fn validate<T>(root: &Link<T>) -> (usize, usize) {
        let Some(n) = root else {
            return (0, 0);
        };
        let (lh, ll) = validate(&n.left);
        let (rh, rl) = validate(&n.right);
        assert!(lh.abs_diff(rh) <= 1, "AVL balance");
        assert_eq!(n.height, 1 + lh.max(rh));
        assert_eq!(n.len, 1 + ll + rl);
        assert!(n.payload.is_some());
        // AVL minimum node recurrence, checked without overflow at this scale.
        fn minimum(height: usize) -> usize {
            match height {
                0 => 0,
                1 => 1,
                _ => 1 + minimum(height - 1) + minimum(height - 2),
            }
        }
        assert!(n.len >= minimum(n.height));
        (n.height, n.len)
    }

    #[test]
    fn every_update_preserves_balance_and_exact_metadata() {
        for mode in 0..3 {
            let mut s = SequencePool::new(8192).empty();
            for n in 0..2048 {
                let index = match mode {
                    0 => n,
                    1 => 0,
                    _ => (n * 719) % (n + 1),
                };
                s.try_insert(index, n).unwrap();
                assert_eq!(validate(&s.root).1, n + 1);
            }
            for n in 0..2048 {
                s.try_replace(n, n + 4096).unwrap();
                assert_eq!(validate(&s.root).1, 2048);
            }
        }
    }

    struct Counted {
        clones: Rc<Cell<usize>>,
    }
    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.clones.set(self.clones.get() + 1);
            Self {
                clones: self.clones.clone(),
            }
        }
    }
    #[test]
    fn updates_clone_logarithmic_handles_and_iteration_clones_nothing() {
        let count = Rc::new(Cell::new(0));
        let mut s = SequencePool::new(8192).empty();
        for n in 0..2048 {
            count.set(0);
            let height = height(&s.root);
            s.try_insert(
                n,
                Counted {
                    clones: count.clone(),
                },
            )
            .unwrap();
            assert!(count.get() <= 2 * height + 2, "clone cost follows AVL path");
        }
        let before = count.get();
        let snapshot = s.clone();
        let mut iter = snapshot.iter();
        assert!(iter.next().is_some());
        assert!(iter.next_back().is_some());
        assert_eq!(iter.count(), 2046);
        assert_eq!(before, count.get());
    }

    #[test]
    fn replacement_exhaustion_preserves_root_and_reclaims_partial_path() {
        let pool = SequencePool::new(8);
        let mut s = pool.empty();
        for n in 0..4 {
            s.try_insert(n, n).unwrap();
        }
        // Pin successive changed roots until no full replacement path fits.
        let mut retained = Vec::new();
        while s.try_replace(0, 99).is_ok() {
            retained.push(s.clone());
        }
        let old_root = s.root.clone();
        let before: Vec<_> = s.iter().copied().collect();
        for _ in 0..4 {
            assert_eq!(s.try_replace(0, 123), Err(SequenceError::PoolExhausted));
            assert!(std::ptr::eq(
                s.root.as_deref().unwrap(),
                old_root.as_deref().unwrap()
            ));
            assert_eq!(s.iter().copied().collect::<Vec<_>>(), before);
        }
        drop(retained);
        drop(old_root);
        s.try_replace(0, 123).unwrap();
        assert_eq!(s.get(0), Some(&123));
    }
}

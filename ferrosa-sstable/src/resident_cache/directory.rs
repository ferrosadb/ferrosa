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

//! Reader-local sparse radix directory. Hits borrow published slots without locks.
//! Nodes remain stable until their immutable reader generation retires; all
//! allocated nodes reserve bytes from the same budget as payload arenas.
use super::{Budget, Reservation};
use arc_swap::ArcSwapOption;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

const BITS: usize = 6;
const WIDTH: usize = 1 << BITS;
const MASK: usize = WIDTH - 1;

struct Charge {
    _reservation: Reservation,
    bytes: u64,
    metadata: Arc<AtomicU64>,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.metadata.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
struct Node<T> {
    shift: usize,
    children: Box<[OnceLock<Arc<Node<T>>>]>,
    slots: Box<[ArcSwapOption<T>]>,
    _charge: Charge,
}
impl<T> Node<T> {
    fn covers(&self, key: usize) -> bool {
        key.checked_shr((self.shift + BITS) as u32).unwrap_or(0) == 0
    }
    fn slot(&self, key: usize) -> Option<&ArcSwapOption<T>> {
        let mut node = self;
        while node.shift > 0 {
            node = node.children[(key >> node.shift) & MASK].get()?.as_ref();
        }
        Some(&node.slots[key & MASK])
    }
}
pub(super) struct Directory<T> {
    root: ArcSwapOption<Node<T>>,
    budget: Arc<Budget>,
    metadata: Arc<AtomicU64>,
}
impl<T> Directory<T> {
    pub(super) fn new(budget: Arc<Budget>) -> Self {
        Self {
            root: ArcSwapOption::empty(),
            budget,
            metadata: Arc::new(AtomicU64::new(0)),
        }
    }
    fn node(&self, shift: usize) -> Option<Arc<Node<T>>> {
        let element_size = if shift == 0 {
            std::mem::size_of::<ArcSwapOption<T>>()
        } else {
            std::mem::size_of::<OnceLock<Arc<Node<T>>>>()
        };
        // Charge array storage plus node and conservative allocation/header space.
        let bytes = (std::mem::size_of::<Node<T>>() + WIDTH * element_size + 128) as u64;
        let reservation = self.budget.reserve(bytes)?;
        self.metadata.fetch_add(bytes, Ordering::Relaxed);
        let charge = Charge {
            _reservation: reservation,
            bytes,
            metadata: Arc::clone(&self.metadata),
        };
        Some(Arc::new(Node {
            shift,
            children: (0..if shift == 0 { 0 } else { WIDTH })
                .map(|_| OnceLock::new())
                .collect(),
            slots: (0..if shift == 0 { WIDTH } else { 0 })
                .map(|_| ArcSwapOption::empty())
                .collect(),
            _charge: charge,
        }))
    }
    fn ensure_root(&self, key: usize) -> Option<Arc<Node<T>>> {
        loop {
            let old = self.root.load_full();
            if let Some(root) = &old {
                if root.covers(key) {
                    return Some(Arc::clone(root));
                }
            }
            let next = self.node(old.as_ref().map_or(0, |n| n.shift + BITS))?;
            if let Some(root) = &old {
                next.children[0].set(Arc::clone(root)).ok()?;
            }
            // Competing growth preserves the prior root; a loser drops its reservation.
            self.root.compare_and_swap(&old, Some(next));
        }
    }
    fn prepare_slot(&self, key: usize) -> Option<Arc<Node<T>>> {
        let mut node = self.ensure_root(key)?;
        while node.shift > 0 {
            let index = (key >> node.shift) & MASK;
            if node.children[index].get().is_none() {
                let child = self.node(node.shift - BITS)?;
                let _ = node.children[index].set(child);
            }
            node = Arc::clone(node.children[index].get().expect("published radix child"));
        }
        Some(node)
    }
    pub(super) fn prepare(&self, key: usize) -> bool {
        self.prepare_slot(key).is_some()
    }
    pub(super) fn insert(&self, key: usize, value: Arc<T>) -> bool {
        let Some(node) = self.prepare_slot(key) else {
            return false;
        };
        node.slots[key & MASK].store(Some(value));
        true
    }
    pub(super) fn with<R>(&self, key: usize, inspect: impl FnOnce(&T) -> R) -> Option<R> {
        let root = self.root.load();
        let root = root.as_ref()?;
        if !root.covers(key) {
            return None;
        }
        let value = root.slot(key)?.load();
        Some(inspect(value.as_deref()?))
    }
    pub(super) fn remove(&self, key: usize) -> Option<Arc<T>> {
        let root = self.root.load();
        let root = root.as_ref()?;
        if !root.covers(key) {
            return None;
        }
        root.slot(key)?.swap(None)
    }
    #[cfg(test)]
    pub(super) fn metadata_bytes(&self) -> u64 {
        self.metadata.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_cache::Budget;
    use std::sync::Arc;
    #[test]
    fn radix_directory_sparse_keys_growth_and_removal_preserve_other_slots() {
        let budget = Budget::new(1024 * 1024);
        let directory = Directory::new(Arc::clone(&budget));
        for key in [0, 63, 64, 4095, 4096, usize::MAX] {
            assert!(directory.insert(key, Arc::new(key)));
        }
        for key in [0, 63, 64, 4095, 4096, usize::MAX] {
            assert_eq!(directory.with(key, |v| *v), Some(key));
        }
        assert_eq!(directory.remove(64).as_deref(), Some(&64));
        assert_eq!(directory.with(64, |v| *v), None);
        assert_eq!(directory.with(63, |v| *v), Some(63));
        assert!(directory.metadata_bytes() > 0);
        drop(directory);
        assert_eq!(budget.used.load(std::sync::atomic::Ordering::Acquire), 0);
    }
    #[test]
    fn radix_directory_refuses_unbudgeted_nodes() {
        let directory = Directory::<usize>::new(Budget::new(1));
        assert!(!directory.insert(0, Arc::new(7)));
        assert_eq!(directory.with(0, |v| *v), None);
        assert_eq!(directory.metadata_bytes(), 0);
    }
    #[test]
    fn radix_directory_concurrent_growth_keeps_every_published_key() {
        let directory = Directory::new(Budget::new(4 * 1024 * 1024));
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let directory = &directory;
                scope.spawn(move || {
                    for n in 0..256 {
                        let key = (n << 12) + worker;
                        assert!(directory.insert(key, Arc::new(key)));
                        assert_eq!(directory.with(key, |v| *v), Some(key));
                    }
                });
            }
        });
        for worker in 0..4 {
            for n in 0..256 {
                let key = (n << 12) + worker;
                assert_eq!(directory.with(key, |v| *v), Some(key));
            }
        }
    }
}

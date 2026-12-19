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

//! Experimental ordered index using the same compressed edges, leaf splits,
//! and snapshot roots as clustered rows. A shard publishes its root and slot
//! together. Once published, a slot stays at the same address until the last
//! page handle drops. Never wait on a partition while holding a shard guard.

use super::mem_partition::MemPartition;
use super::row_trie::{RowTrie, TrieOrder};
use super::sharded::ARC_HEADER_BYTES;
use ferrosa_common::{DecoratedKey, Result, TableSchema};
use parking_lot::RwLock;
use std::cell::{Cell, RefCell};
use std::sync::{Arc, OnceLock};

const PAGE: usize = 32;
type Page = [OnceLock<RwLock<MemPartition>>; PAGE];
#[derive(Clone)]
pub(super) struct Handle {
    page: Arc<Page>,
    index: usize,
}
impl std::ops::Deref for Handle {
    type Target = RwLock<MemPartition>;
    fn deref(&self) -> &Self::Target {
        self.page[self.index]
            .get()
            .expect("slot initialized before publication")
    }
}
#[derive(Clone)]
struct Entry {
    key: DecoratedKey,
    slot: Handle,
}
#[derive(Default)]
struct Order(Cell<Option<Handle>>);

fn token(k: &DecoratedKey) -> [u8; 8] {
    ((k.token.0 as u64) ^ (1 << 63)).to_be_bytes()
}
fn encode_key(key: &DecoratedKey, out: &mut Vec<u8>) {
    out.extend_from_slice(&token(key)[1..]);
    out.extend_from_slice(key.key.as_bytes());
}
impl TrieOrder<Entry> for Order {
    fn encode(&self, e: &Entry, out: &mut Vec<u8>) {
        encode_key(&e.key, out);
    }
    fn compare_items(&self, a: &Entry, b: &Entry) -> std::cmp::Ordering {
        a.key.cmp(&b.key)
    }
    fn merge(&self, existing: &mut Entry, _: Entry, _: &TableSchema) -> Result<isize> {
        self.0.set(Some(existing.slot.clone()));
        Ok(0)
    }
}
#[derive(Default)]
struct Shard {
    tree: RowTrie<Entry>,
    free: Option<Handle>,
}
pub(super) struct Index(Vec<RwLock<Shard>>);
impl Index {
    pub(super) fn new() -> Self {
        Self((0..256).map(|_| RwLock::default()).collect())
    }
    pub(super) fn insert(
        &self,
        key: &DecoratedKey,
        schema: &TableSchema,
        small_rows: usize,
    ) -> Result<(Handle, usize)> {
        let mut shard = self.0[token(key)[0] as usize].write();
        // Only a new key needs a new page. At a page boundary check for
        // an existing slot before reserving space for another 32 partitions.
        if shard.free.is_none() && shard.tree.len() != 0 {
            if let Some(found) = shard.find(key)? {
                return Ok((found, 0));
            }
        }
        let mut growth = 0;
        let slot = shard
            .free
            .get_or_insert_with(|| {
                growth = ARC_HEADER_BYTES + std::mem::size_of::<Page>();
                Handle {
                    page: Arc::new(std::array::from_fn(|_| OnceLock::new())),
                    index: 0,
                }
            })
            .clone();
        let order = Order::default();
        let entry = Entry {
            key: key.clone(),
            slot: slot.clone(),
        };
        let delta = shard.tree.upsert(entry, &order, schema)?;
        if let Some(found) = order.0.take() {
            return Ok((found, growth));
        }
        let empty = MemPartition::for_schema(key.clone(), schema, small_rows);
        growth += empty.heap_bytes() + delta as usize;
        assert!(slot.page[slot.index].set(RwLock::new(empty)).is_ok());
        shard.free = (slot.index + 1 < PAGE).then(|| Handle {
            page: slot.page.clone(),
            index: slot.index + 1,
        });
        Ok((slot, growth))
    }
    pub(super) fn get(&self, key: &DecoratedKey) -> Result<Option<Handle>> {
        let lock = &self.0[token(key)[0] as usize];
        let shard = if ferrosa_common::read_scope::active()
            && !ferrosa_common::read_scope::waits_for_locks()
        {
            lock.try_read().ok_or_else(|| {
                ferrosa_common::read_scope::refuse(
                    ferrosa_common::read_scope::ReadRefusal::MemtableBusy,
                )
            })?
        } else {
            lock.read()
        };
        shard.find(key)
    }
    pub(super) fn entries(&self) -> impl Iterator<Item = (DecoratedKey, Handle)> + '_ {
        self.0
            .iter()
            .flat_map(|lock| lock.read().tree.cursor())
            .map(|e| (e.key, e.slot))
    }
}

impl Shard {
    fn find(&self, key: &DecoratedKey) -> Result<Option<Handle>> {
        thread_local! {static PROBE:RefCell<Vec<u8>>=const {RefCell::new(Vec::new())};}
        PROBE.with(|scratch| {
            let mut buf = scratch.borrow_mut();
            buf.clear();
            encode_key(key, &mut buf);
            Ok(self
                .tree
                .lookup(&buf, &Order::default(), |e| e.key.cmp(key))?
                .map(|e| e.slot.clone()))
        })
    }
}

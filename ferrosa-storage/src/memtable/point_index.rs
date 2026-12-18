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

//! Hash index beside the skiplist memtable, for point writes and reads.
//!
//! [`super::skiplist::SkipListMemtable`] keeps its partitions in a
//! `crossbeam_skiplist::SkipMap`, which is the ordered structure flush, range
//! scans, token-ordered iteration and repair read. A point `put` or `get`
//! that only needs one partition does not need the order, and walking the
//! skiplist for it costs a cache miss per tower level: at 200k partitions a
//! write to an existing partition cost ~1 us against ~0.18 us when the walk
//! was cache-hot (t_dc47a388). This index maps a partition's token and key to
//! the same [`PartitionSlot`] handle the skiplist node holds, so a point
//! operation on a partition already in the memtable never walks the skiplist.
//!
//! # Shape
//!
//! [`SHARDS`] shards, each a `parking_lot::RwLock` over a `std` `HashMap`
//! keyed by [`Token`]. A lookup takes one shard's read lock; only publishing a
//! new partition takes a write lock, and only on that partition's shard, so
//! writers to distinct partitions meet only when a new partition lands in the
//! same shard at the same moment. The `std` map (rather than `DashMap`) is
//! used because the memtable's size accounting needs the table's exact
//! allocation, and the shard's capacity before and after an insert is only
//! observable under the shard's own lock (see [`PointIndex::publish`]).
//!
//! # Keyed by token
//!
//! `DecoratedKey` has no `Hash` impl, and its token is already a Murmur3 hash
//! of the key, so the map is keyed by the token and the entry carries the
//! partition key to confirm a match. Two distinct keys with one token are
//! legal: the first one published owns the token's entry, and a lookup for the
//! other finds a different key and answers [`Lookup::Collision`], which sends
//! the caller to the skiplist. The token is mixed with a per-index random seed
//! before it reaches the table, so a client that chooses keys whose tokens
//! share low bits cannot lengthen the table's probe chains.
//!
//! # Invariants
//!
//! - **I-H1 (scan before point).** A partition is linked into the skiplist
//!   before it is published here, so a scan never misses a partition a point
//!   read can see.
//! - **I-H2 (published before it holds a row).** Every `put` that reaches a
//!   partition through the skiplist publishes it here before merging its row.
//!   So a partition that holds a row has its token in this index (under its
//!   own key, or under a colliding key that owns the token), and a lookup that
//!   finds the token absent is ordered before every row of that partition:
//!   [`Lookup::Absent`] is an authoritative miss.
//! - **I-H3 (one handle per key).** The handle published is always the one the
//!   skiplist node holds, and an entry is never replaced, so a key has one
//!   handle whichever writer publishes it.
//! - **I-H4 (lifetime).** Entries are never removed; the index is a field of
//!   its memtable and is dropped with it at flush or rotation, so no entry
//!   outlives its memtable.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use parking_lot::RwLock;

use super::mem_partition::MemPartition;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::token::Token;

/// The per-partition handle the skiplist node and this index share.
pub(crate) type PartitionSlot = Arc<RwLock<MemPartition>>;

/// Shard count. A power of two; 64 keeps the fixed cost per memtable at a few
/// KiB while two writers creating partitions at the same moment rarely share
/// a shard.
pub(crate) const SHARDS: usize = 64;

/// One table entry: the partition key that owns the token, and its handle.
struct Entry {
    key: PartitionKey,
    slot: PartitionSlot,
}

/// A shard on its own cache lines, so two shards' locks never share one.
#[repr(align(128))]
struct Shard {
    map: RwLock<HashMap<Token, Entry, SeededToken>>,
}

/// What a lookup found.
pub(crate) enum Lookup {
    /// The partition is in the memtable; here is its handle.
    Hit(PartitionSlot),
    /// No partition with this token holds a row (I-H2).
    Absent,
    /// Another key owns this token's entry; only the skiplist can answer.
    Collision,
}

/// Token-keyed hash index over a memtable's partitions; see the module docs.
pub(crate) struct PointIndex {
    shards: Box<[Shard]>,
    hasher: SeededToken,
}

impl PointIndex {
    pub(crate) fn new() -> Self {
        let hasher = SeededToken::random();
        let shards = (0..SHARDS)
            .map(|_| Shard {
                map: RwLock::new(HashMap::with_hasher(hasher)),
            })
            .collect();
        Self { shards, hasher }
    }

    fn shard(&self, token: Token) -> &Shard {
        // Bits 32.. of the mixed hash: the table inside a shard indexes by the
        // low bits and tags by the top seven, so neither is shared with the
        // shard choice.
        let mixed = self.hasher.mix(token.0);
        &self.shards[(mixed >> 32) as usize & (SHARDS - 1)]
    }

    /// Find `key`'s partition handle.
    pub(crate) fn lookup(&self, key: &DecoratedKey) -> Lookup {
        let map = self.shard(key.token).map.read();
        match map.get(&key.token) {
            Some(entry) if entry.key == key.key => Lookup::Hit(Arc::clone(&entry.slot)),
            Some(_) => Lookup::Collision,
            None => Lookup::Absent,
        }
    }

    /// Publish `slot` as `key`'s handle unless its token already has an entry
    /// (this key's, from another writer, or a colliding key's). Returns the
    /// bytes the shard's table grew by, for the memtable's size accounting.
    pub(crate) fn publish(&self, key: &DecoratedKey, slot: &PartitionSlot) -> usize {
        let mut map = self.shard(key.token).map.write();
        let before = table_bytes(map.capacity());
        if let std::collections::hash_map::Entry::Vacant(vacant) = map.entry(key.token) {
            vacant.insert(Entry {
                key: key.key.clone(),
                slot: Arc::clone(slot),
            });
        }
        let after = table_bytes(map.capacity());
        debug_assert!(after >= before, "an insert never shrinks the table");
        after - before
    }

    /// Entries across all shards (tests only).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|s| s.map.read().len()).sum()
    }

    /// The table bytes all shards hold now (tests only), for checking the
    /// per-insert deltas [`Self::publish`] reports add up.
    #[cfg(test)]
    pub(crate) fn table_bytes_now(&self) -> usize {
        self.shards
            .iter()
            .map(|s| table_bytes(s.map.read().capacity()))
            .sum()
    }
}

/// One table slot: the `(Token, Entry)` pair.
const SLOT_BYTES: usize = std::mem::size_of::<(Token, Entry)>();
/// Trailing control bytes the table allocates past its buckets (the SIMD group
/// width; 16 is the widest, so this never under-charges).
const GROUP_WIDTH: usize = 16;

/// Heap bytes a `std` `HashMap` of `(Token, Entry)` allocates at `capacity`.
///
/// The table holds a power-of-two count of buckets, at most seven eighths
/// full (all but one bucket below eight), plus one control byte per bucket and
/// a trailing group of control bytes; `capacity()` is that usable count, so
/// the bucket count is recovered from it exactly.
fn table_bytes(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        capacity + 1
    } else {
        capacity / 7 * 8
    };
    debug_assert!(
        buckets.is_power_of_two(),
        "capacity {capacity} -> {buckets} buckets"
    );
    buckets * (SLOT_BYTES + 1) + GROUP_WIDTH
}

/// Hasher for a token: the token is mixed with a random seed by a folded
/// 128-bit multiply, so the table's bucket bits depend on every token bit and
/// on a value a client cannot know.
#[derive(Clone, Copy)]
struct SeededToken {
    seed: u64,
    state: u64,
}

/// An odd 64-bit constant (the golden ratio's fraction) for the multiply.
const MIX: u64 = 0x9e37_79b9_7f4a_7c15;

impl SeededToken {
    fn random() -> Self {
        // `RandomState` is seeded from the OS once per process and advanced per
        // instance, which is what this needs: a value no client can predict.
        let seed = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        Self { seed, state: 0 }
    }

    #[inline]
    fn mix(&self, value: i64) -> u64 {
        let product = u128::from((value as u64) ^ self.seed) * u128::from(MIX);
        (product as u64) ^ ((product >> 64) as u64)
    }
}

impl Hasher for SeededToken {
    #[inline]
    fn write_i64(&mut self, value: i64) {
        self.state = self.mix(value ^ self.state as i64);
    }

    /// `Token` hashes through `write_i64`; any other input is folded eight
    /// bytes at a time so the hasher stays total.
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_i64(i64::from_le_bytes(word));
        }
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.state
    }
}

impl BuildHasher for SeededToken {
    type Hasher = SeededToken;

    #[inline]
    fn build_hasher(&self) -> SeededToken {
        Self {
            seed: self.seed,
            state: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot_for(key: &DecoratedKey) -> PartitionSlot {
        Arc::new(RwLock::new(MemPartition::new(
            key.clone(),
            ferrosa_common::ClusteringComparator::legacy_bytewise(),
            crate::memtable::DEFAULT_SMALL_PARTITION_ROWS,
        )))
    }

    fn key_with_token(token: i64, bytes: &[u8]) -> DecoratedKey {
        DecoratedKey {
            token: Token(token),
            key: PartitionKey::new(bytes.to_vec()),
        }
    }

    /// Two keys sharing a token: the first published owns the entry, the
    /// second is a collision the caller must resolve in the skiplist, and
    /// publishing the second does not replace the first (I-H3).
    #[test]
    fn a_token_collision_keeps_the_first_key_and_reports_the_second() {
        let index = PointIndex::new();
        let a = key_with_token(42, b"a");
        let b = key_with_token(42, b"b");
        let slot_a = slot_for(&a);
        index.publish(&a, &slot_a);
        index.publish(&b, &slot_for(&b));

        assert!(matches!(index.lookup(&a), Lookup::Hit(s) if Arc::ptr_eq(&s, &slot_a)));
        assert!(matches!(index.lookup(&b), Lookup::Collision));
        assert!(matches!(
            index.lookup(&key_with_token(43, b"a")),
            Lookup::Absent
        ));
        assert_eq!(index.len(), 1);
    }

    /// The deltas `publish` reports sum to the bytes the tables hold, across
    /// every growth step, so the memtable's accounting of the index is exact.
    #[test]
    fn publish_reports_every_byte_the_tables_grow_by() {
        let index = PointIndex::new();
        let mut reported = 0;
        for i in 0..50_000i64 {
            let key = key_with_token(i.wrapping_mul(0x5851_f42d_4c95_7f2d), &i.to_le_bytes());
            reported += index.publish(&key, &slot_for(&key));
        }
        assert_eq!(index.len(), 50_000);
        assert_eq!(reported, index.table_bytes_now());
        // Positive control: the tables hold at least one slot per entry.
        assert!(reported >= 50_000 * SLOT_BYTES);
    }

    /// Tokens that differ only above bit 32, or share every low bit, still
    /// spread over the shards: the shard choice reads mixed bits.
    #[test]
    fn tokens_sharing_low_bits_spread_over_shards() {
        let index = PointIndex::new();
        for i in 0..4096i64 {
            let key = key_with_token(i << 40, &i.to_le_bytes());
            index.publish(&key, &slot_for(&key));
        }
        let used = index
            .shards
            .iter()
            .filter(|s| !s.map.read().is_empty())
            .count();
        assert_eq!(
            used,
            SHARDS,
            "4096 tokens left {} of {SHARDS} shards empty",
            SHARDS - used
        );
    }
}

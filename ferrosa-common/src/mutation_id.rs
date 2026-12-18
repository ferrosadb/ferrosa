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

//! Module: structured mutation ids (decision D8, `ferrosa-suite/specs/commitlog-fnf/decisions.md`).
//! Correctness: no id is issued twice by one process, and a restarted process never resumes an
//! earlier process's counter range. Lean: `CommitLogFrame.mkId_injective`, `mkId_structured`.
//! Last revised: 2026-12-13
//! Last changed: First version; replaces the UUIDv4 mutation ids.
//!
//! A mutation id is 16 bytes. Every id this module issues is an RFC 9562 UUIDv8:
//!
//! ```text
//! bytes 0..8   prefix field: 48 prefix bits | version nibble 8 | 12 prefix bits
//! bytes 8..16  counter field: variant 0b10 | 62-bit counter
//! ```
//!
//! The 60-bit prefix is drawn from the OS random source when the process first mints an id,
//! and is never written anywhere, so a restart cannot resume a counter range. The counter
//! starts at a random value below `2^61` and advances by one atomic add per id. At the 62-bit
//! limit the generator draws a fresh prefix and start instead of wrapping.
//!
//! Ids within one process are sequential, and a new prefix shows a restart. Nothing reads ids
//! as secrets: the durable CDC cursor is a separate field and access is checked by the auth
//! layer (D8, FMEA CF-19).
//!
//! The commit log stores an id whose prefix its section lists as an index and a counter delta
//! (a few bytes instead of 16). Ids from older builds (UUIDv4) and other foreign ids are not
//! [`is_structured`] and are stored whole.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arc_swap::ArcSwap;

/// Bytes in a mutation id.
pub const MUTATION_ID_LEN: usize = 16;

/// Bits of the counter.
pub const COUNTER_BITS: u32 = 62;

/// The first counter value the generator never issues under one prefix.
pub const COUNTER_LIMIT: u64 = 1 << COUNTER_BITS;

/// Counter starts are drawn below this, so every prefix has at least `2^61` ids left.
const START_LIMIT: u64 = 1 << 61;

/// Bits of the prefix.
pub const PREFIX_BITS: u32 = 60;

/// The variant bits `0b10` in the top of the counter field.
const VARIANT: u64 = 0b10 << COUNTER_BITS;

/// The version nibble of a structured id.
const VERSION: u64 = 8;

/// Mints after which a generator that still cannot issue an id gives up: each attempt either
/// issues an id or replaces an exhausted epoch, so a second failure is a defect.
const MINT_ATTEMPTS: usize = 4;

/// Draws before an OS random source that keeps returning a zero or repeated prefix is
/// declared broken.
const DRAW_ATTEMPTS: usize = 8;

/// The prefix field (bytes 0..8) as a number.
pub fn high_half(id: &[u8; MUTATION_ID_LEN]) -> u64 {
    u64::from_be_bytes(id[..8].try_into().expect("eight bytes"))
}

/// The counter field (bytes 8..16) as a number, variant bits included.
pub fn low_half(id: &[u8; MUTATION_ID_LEN]) -> u64 {
    u64::from_be_bytes(id[8..].try_into().expect("eight bytes"))
}

/// The id with these halves.
pub fn from_halves(high: u64, low: u64) -> [u8; MUTATION_ID_LEN] {
    let mut id = [0u8; MUTATION_ID_LEN];
    id[..8].copy_from_slice(&high.to_be_bytes());
    id[8..].copy_from_slice(&low.to_be_bytes());
    id
}

/// Whether `id` has the shape this module issues: version 8, variant `0b10`. Only such ids are
/// stored through a section's prefix dictionary. Lean: `CommitLogFrame.structured`.
pub fn is_structured(id: &[u8; MUTATION_ID_LEN]) -> bool {
    (high_half(id) >> 12) & 0xF == VERSION && low_half(id) >> COUNTER_BITS == 0b10
}

/// The id for a 60-bit prefix and a 62-bit counter. Lean: `CommitLogFrame.mkId`.
pub fn compose(prefix: u64, counter: u64) -> [u8; MUTATION_ID_LEN] {
    assert!(
        prefix < 1 << PREFIX_BITS,
        "mutation id prefix {prefix:#x} exceeds 60 bits"
    );
    assert!(
        counter < COUNTER_LIMIT,
        "mutation id counter {counter:#x} exceeds 62 bits"
    );
    let high = ((prefix >> 12) << 16) | (VERSION << 12) | (prefix & 0xFFF);
    from_halves(high, VARIANT | counter)
}

/// The prefix and counter of a structured id; `None` for any other id.
pub fn decompose(id: &[u8; MUTATION_ID_LEN]) -> Option<(u64, u64)> {
    if !is_structured(id) {
        return None;
    }
    let high = high_half(id);
    Some((
        ((high >> 16) << 12) | (high & 0xFFF),
        low_half(id) & (COUNTER_LIMIT - 1),
    ))
}

/// One prefix and the counter issued under it.
struct Epoch {
    prefix: u64,
    next: AtomicU64,
}

/// A 60-bit prefix and a counter start below `2^61`, from one UUIDv4: its 122 random bits are
/// bytes 0..6, the low nibble of byte 6 and byte 7 (60 bits), and the low six bits of byte 8
/// and bytes 9..16 (62 bits).
fn draw_from_os() -> (u64, u64) {
    let b = uuid::Uuid::new_v4().into_bytes();
    let prefix = (u64::from_be_bytes([0, 0, b[0], b[1], b[2], b[3], b[4], b[5]]) << 12)
        | (u64::from(b[6] & 0xF) << 8)
        | u64::from(b[7]);
    let start = u64::from_be_bytes([b[8] & 0x3F, b[9], b[10], b[11], b[12], b[13], b[14], b[15]])
        % START_LIMIT;
    (prefix, start)
}

/// A fresh epoch whose prefix is non-zero and differs from `avoid`.
fn fresh_epoch(avoid: Option<u64>) -> Epoch {
    for _ in 0..DRAW_ATTEMPTS {
        let (prefix, start) = draw_from_os();
        if prefix != 0 && Some(prefix) != avoid {
            return Epoch {
                prefix,
                next: AtomicU64::new(start),
            };
        }
    }
    panic!(
        "the OS random source returned a zero or repeated 60-bit prefix {DRAW_ATTEMPTS} times; \
         refusing to issue mutation ids from it"
    );
}

/// Issues mutation ids. One per process ([`next_mutation_id`]); separate instances exist only
/// in tests.
pub struct MutationIdGen {
    epoch: ArcSwap<Epoch>,
    /// Held while an exhausted epoch is replaced, so two writers that both see it replace it
    /// once.
    redraw: Mutex<()>,
    redraws: AtomicU64,
}

impl Default for MutationIdGen {
    fn default() -> Self {
        Self::new()
    }
}

impl MutationIdGen {
    /// A generator with a prefix and start from the OS random source.
    pub fn new() -> Self {
        Self::from_epoch(fresh_epoch(None))
    }

    /// A generator at a given prefix and counter, for tests of the overflow path.
    #[doc(hidden)]
    pub fn starting_at(prefix: u64, counter: u64) -> Self {
        assert!(
            prefix != 0 && prefix < 1 << PREFIX_BITS,
            "prefix out of range"
        );
        Self::from_epoch(Epoch {
            prefix,
            next: AtomicU64::new(counter),
        })
    }

    fn from_epoch(epoch: Epoch) -> Self {
        Self {
            epoch: ArcSwap::from_pointee(epoch),
            redraw: Mutex::new(()),
            redraws: AtomicU64::new(0),
        }
    }

    /// The next id. Never the same id twice: the prefix and counter come from one epoch
    /// object, the counter is one atomic add, and an exhausted epoch is replaced by one with
    /// a different prefix, never wrapped.
    pub fn mint(&self) -> [u8; MUTATION_ID_LEN] {
        for _ in 0..MINT_ATTEMPTS {
            let epoch = self.epoch.load_full();
            let counter = epoch.next.fetch_add(1, Ordering::Relaxed);
            if counter < COUNTER_LIMIT {
                return compose(epoch.prefix, counter);
            }
            self.replace(&epoch);
        }
        panic!("mutation id generator could not issue an id after {MINT_ATTEMPTS} epochs");
    }

    /// Replaces `seen` with a fresh epoch, unless another writer already did.
    fn replace(&self, seen: &Arc<Epoch>) {
        let _held = self
            .redraw
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !Arc::ptr_eq(&self.epoch.load_full(), seen) {
            return;
        }
        let fresh = fresh_epoch(Some(seen.prefix));
        tracing::warn!(
            old_prefix = format_args!("{:#x}", seen.prefix),
            new_prefix = format_args!("{:#x}", fresh.prefix),
            "mutation id counter reached 2^62; drew a fresh prefix instead of wrapping"
        );
        self.epoch.store(Arc::new(fresh));
        self.redraws.fetch_add(1, Ordering::Relaxed);
    }

    /// Epochs replaced because their counter ran out.
    pub fn redraws(&self) -> u64 {
        self.redraws.load(Ordering::Relaxed)
    }

    /// The current prefix.
    pub fn prefix(&self) -> u64 {
        self.epoch.load().prefix
    }
}

static GLOBAL: OnceLock<MutationIdGen> = OnceLock::new();

/// The process's next mutation id. The prefix is drawn on the first call.
pub fn next_mutation_id() -> [u8; MUTATION_ID_LEN] {
    GLOBAL.get_or_init(MutationIdGen::new).mint()
}

#[cfg(test)]
mod tests {
    // proptest's TestCaseError is larger than the lint threshold; test-only.
    #![allow(clippy::result_large_err)]
    use super::*;
    use proptest::prelude::*;
    use std::collections::HashSet;

    #[test]
    fn issued_ids_are_structured_and_distinct_across_threads() {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                std::thread::spawn(|| (0..10_000).map(|_| next_mutation_id()).collect::<Vec<_>>())
            })
            .collect();
        let mut seen = HashSet::new();
        for t in threads {
            for id in t.join().expect("minting thread") {
                assert!(is_structured(&id), "{id:x?} is not a UUIDv8");
                assert!(seen.insert(id), "{id:x?} issued twice");
            }
        }
        assert_eq!(seen.len(), 80_000);
    }

    #[test]
    fn ids_are_valid_uuid_v8() {
        let u = uuid::Uuid::from_bytes(next_mutation_id());
        assert_eq!(u.get_version_num(), 8);
        assert_eq!(u.get_variant(), uuid::Variant::RFC4122);
    }

    #[test]
    fn a_uuid_v4_is_not_structured() {
        for _ in 0..1000 {
            assert!(!is_structured(&uuid::Uuid::new_v4().into_bytes()));
        }
        assert!(!is_structured(&[0u8; 16]));
    }

    #[test]
    fn two_generators_draw_different_prefixes() {
        // Two process starts: 60 random bits each. Equal prefixes would be a 2^-60 event, so
        // equality here means the draw is not random.
        assert_ne!(MutationIdGen::new().prefix(), MutationIdGen::new().prefix());
    }

    /// FMEA CF-16: at the 62-bit limit the generator draws a new prefix, never wraps.
    #[test]
    fn counter_overflow_draws_a_fresh_prefix_instead_of_wrapping() {
        let generator = MutationIdGen::starting_at(0x00AB_CDEF_0123_4567, COUNTER_LIMIT - 2);
        let a = generator.mint();
        let b = generator.mint();
        assert_eq!(
            decompose(&a),
            Some((0x00AB_CDEF_0123_4567, COUNTER_LIMIT - 2))
        );
        assert_eq!(
            decompose(&b),
            Some((0x00AB_CDEF_0123_4567, COUNTER_LIMIT - 1))
        );
        assert_eq!(generator.redraws(), 0);
        let c = generator.mint();
        assert_eq!(generator.redraws(), 1);
        let (prefix, counter) = decompose(&c).expect("structured");
        assert_ne!(
            prefix, 0x00AB_CDEF_0123_4567,
            "the prefix must change at overflow"
        );
        assert!(counter < START_LIMIT, "a fresh epoch starts below 2^61");
        assert!(is_structured(&c));
    }

    #[test]
    fn concurrent_overflow_replaces_the_epoch_once_and_repeats_nothing() {
        let generator = Arc::new(MutationIdGen::starting_at(0x1, COUNTER_LIMIT - 100));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let g = Arc::clone(&generator);
                std::thread::spawn(move || (0..1000).map(|_| g.mint()).collect::<Vec<_>>())
            })
            .collect();
        let mut seen = HashSet::new();
        for t in threads {
            for id in t.join().expect("minting thread") {
                assert!(seen.insert(id), "{id:x?} issued twice");
            }
        }
        assert_eq!(
            generator.redraws(),
            1,
            "one exhausted epoch, one replacement"
        );
    }

    proptest! {
        /// Mirrors `CommitLogFrame.mkId_halves` and `mkId_structured`.
        #[test]
        fn a_composed_id_is_structured_and_decomposes(
            prefix in 0u64..(1 << PREFIX_BITS),
            counter in 0u64..COUNTER_LIMIT,
        ) {
            let id = compose(prefix, counter);
            prop_assert!(is_structured(&id));
            prop_assert_eq!(decompose(&id), Some((prefix, counter)));
            prop_assert_eq!(from_halves(high_half(&id), low_half(&id)), id);
        }

        /// Mirrors `CommitLogFrame.mkId_injective`: distinct pairs, distinct ids.
        #[test]
        fn distinct_pairs_give_distinct_ids(
            a in (0u64..(1 << PREFIX_BITS), 0u64..COUNTER_LIMIT),
            b in (0u64..(1 << PREFIX_BITS), 0u64..COUNTER_LIMIT),
        ) {
            prop_assert_eq!(compose(a.0, a.1) == compose(b.0, b.1), a == b);
        }

        /// Any 16 bytes split into halves and back are the same bytes.
        #[test]
        fn halves_round_trip(id in any::<[u8; 16]>()) {
            prop_assert_eq!(from_halves(high_half(&id), low_half(&id)), id);
        }
    }
}

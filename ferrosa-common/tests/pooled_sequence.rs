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

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]
use ferrosa_common::pooled_sequence::*;
#[test]
fn insertion_publishes_one_value() {
    let mut sequence = SequencePool::new(32).empty();
    assert_eq!(sequence.try_insert(0, 42), Ok(()));
    assert_eq!(sequence.len(), 1);
}

// Test list: rank/Vec oracle, all rotation shapes, snapshot isolation, error
// atomicity, reclamation, lazy bidirectional iteration, exact allocation cost.
use proptest::prelude::*;
use std::sync::Arc;

#[test]
fn empty_and_invalid_indices_do_not_change_root() {
    let mut s = SequencePool::new(32).empty();
    assert!(s.is_empty());
    assert_eq!(s.get(0), None);
    assert_eq!(s.binary_search_by(|_: &i32| unreachable!()), Err(0));
    assert_eq!(s.try_insert(1, 3), Err(SequenceError::OutOfBounds));
    assert_eq!(s.try_replace(0, 3), Err(SequenceError::OutOfBounds));
    s.try_insert(0, 7).unwrap();
    assert_eq!(s.try_replace(1, 3), Err(SequenceError::OutOfBounds));
    assert_eq!(s.try_insert(2, 3), Err(SequenceError::OutOfBounds));
    assert_eq!(s.iter().copied().collect::<Vec<_>>(), vec![7]);
    assert_eq!(s.get(usize::MAX), None);
}

#[test]
fn sorted_reverse_and_inner_rotations_match_rank_order() {
    for mode in 0..4 {
        let mut s = SequencePool::new(4096).empty();
        let mut v = Vec::new();
        for value in 0..1024 {
            let index = match mode {
                0 => v.len(),
                1 => 0,
                2 => v.len() / 2,
                _ => (value * 73) % (v.len() + 1),
            };
            s.try_insert(index, value).unwrap();
            v.insert(index, value);
            assert_eq!(s.len(), v.len());
            assert_eq!(s.get(index), v.get(index));
        }
        assert_eq!(s.iter().copied().collect::<Vec<_>>(), v);
        for (index, value) in v.iter_mut().enumerate() {
            s.try_replace(index, index + 5000).unwrap();
            *value = index + 5000;
        }
        assert_eq!(s.iter().copied().collect::<Vec<_>>(), v);
    }
}

#[test]
fn search_returns_exact_rank_or_insertion_point() {
    let mut s = SequencePool::new(4096).empty();
    let v: Vec<_> = (0..1000).map(|n| n * 2).collect();
    for &n in &v {
        s.try_insert(s.len(), n).unwrap();
    }
    for target in -1..2002 {
        assert_eq!(
            s.binary_search_by(|n| n.cmp(&target)),
            v.binary_search(&target)
        );
    }
    let mut calls = 0;
    s.binary_search_by(|n| {
        calls += 1;
        n.cmp(&1777)
    })
    .unwrap_err();
    assert!(calls <= 20, "search must follow one AVL path");
}

#[test]
fn snapshots_share_payloads_and_keep_old_order() {
    let mut s = SequencePool::new(4096).empty();
    let inputs: Vec<_> = (0..128).map(Arc::new).collect();
    for n in &inputs {
        s.try_insert(s.len(), n.clone()).unwrap();
    }
    let old = s.clone();
    for index in 0..128 {
        s.try_replace(index, inputs[127 - index].clone()).unwrap();
    }
    s.try_insert(0, inputs[0].clone()).unwrap();
    assert_eq!(old.len(), 128);
    for (index, n) in old.iter().enumerate() {
        assert!(Arc::ptr_eq(n, &inputs[index]));
    }
    assert_eq!(s.len(), 129);
    assert!(Arc::ptr_eq(s.get(1).unwrap(), &inputs[127]));
}

#[test]
fn failed_paths_are_atomic_and_temporary_nodes_return_to_pool() {
    for capacity in 0..80 {
        let pool = SequencePool::new(capacity);
        let mut s = pool.empty();
        while s.try_insert(s.len(), s.len()).is_ok() {}
        let expected: Vec<_> = s.iter().copied().collect();
        let old = s.clone();
        for _ in 0..10 {
            assert_eq!(
                s.try_insert(s.len(), usize::MAX),
                Err(SequenceError::PoolExhausted)
            );
            assert_eq!(s.iter().copied().collect::<Vec<_>>(), expected);
            assert_eq!(old.iter().copied().collect::<Vec<_>>(), expected);
        }
        drop(old);
        drop(s);
        let mut recovered = pool.empty();
        if capacity == 0 {
            assert_eq!(
                recovered.try_insert(0, 1),
                Err(SequenceError::PoolExhausted)
            );
        } else {
            recovered.try_insert(0, 1).unwrap();
            assert_eq!(recovered.get(0), Some(&1));
        }
    }
}

#[test]
fn retired_snapshots_release_payload_bytes_while_pool_stays_alive() {
    let pool = SequencePool::new(512);
    let mut s = pool.empty();
    let payload = Arc::new(vec![9u8; 1 << 20]);
    let weak = Arc::downgrade(&payload);
    for _ in 0..64 {
        s.try_insert(s.len(), payload.clone()).unwrap();
    }
    let old = s.clone();
    drop(payload);
    drop(s);
    assert!(weak.upgrade().is_some());
    drop(old);
    assert!(
        weak.upgrade().is_none(),
        "unused arena nodes must clear payload and child handles"
    );
    let mut reused = pool.empty();
    reused.try_insert(0, Arc::new(Vec::new())).unwrap();
}

#[test]
fn iterator_interleaves_ends_and_fuses_without_cloning_values() {
    let mut s = SequencePool::new(4096).empty();
    for n in 0..1000 {
        s.try_insert(s.len(), n).unwrap();
    }
    let mut i = s.iter();
    let (mut front, mut back) = (0, 1000);
    while front < back {
        assert_eq!(i.len(), back - front);
        assert_eq!(i.next(), Some(&front));
        front += 1;
        if front < back {
            back -= 1;
            assert_eq!(i.next_back(), Some(&back));
        }
    }
    assert_eq!(i.len(), 0);
    assert_eq!(i.next(), None);
    assert_eq!(i.next_back(), None);
    assert_eq!(
        s.iter().rev().copied().collect::<Vec<_>>(),
        (0..1000).rev().collect::<Vec<_>>()
    );
}

proptest! {
    #[test]
    fn random_rank_updates_match_vec(ops in prop::collection::vec((any::<usize>(), any::<i32>(), any::<bool>()), 0..256)) {
        let mut s = SequencePool::new(4096).empty(); let mut v = Vec::new();
        for (rank, value, replace) in ops {
            if replace && !v.is_empty() { let index = rank % v.len(); s.try_replace(index, value).unwrap(); v[index] = value; }
            else { let index = rank % (v.len()+1); s.try_insert(index, value).unwrap(); v.insert(index, value); }
            prop_assert_eq!(s.len(), v.len());
            prop_assert!(s.iter().eq(v.iter()));
            for index in 0..v.len() { prop_assert_eq!(s.get(index), v.get(index)); }
        }
    }
}

#[test]
fn warmed_updates_with_live_snapshots_allocate_exactly_zero() {
    // 4096 live items + a pinned 2048-item root + 16 recent paths (height <26)
    // + temporary rotation paths fit well below this fixed 16384-node arena.
    let pool = SequencePool::new(16384);
    let inputs: Vec<_> = (0..4096).map(Arc::new).collect();
    let mut s = pool.empty();
    for n in &inputs[..2048] {
        s.try_insert(s.len(), n.clone()).unwrap();
    }
    let baseline = s.clone();
    let mut snapshots: [Option<Sequence<Arc<usize>>>; 16] = std::array::from_fn(|_| None);
    // Warm TLS measurement and each relevant operation before entering the guard.
    s.try_replace(0, inputs[0].clone()).unwrap();
    let _ = allocation_counter::measure(|| {
        std::hint::black_box(s.iter().next());
    });
    let info = allocation_counter::measure(|| {
        for (index, n) in inputs.iter().enumerate().skip(2048) {
            s.try_insert(s.len(), n.clone()).unwrap();
            snapshots[index % 16] = Some(s.clone());
        }
        for index in 0..4096 {
            s.try_replace(index, inputs[4095 - index].clone()).unwrap();
            snapshots[index % 16] = Some(s.clone());
            let mut iter = s.iter();
            std::hint::black_box(iter.next());
            std::hint::black_box(iter.next_back());
            let _ = std::hint::black_box(s.binary_search_by(|n| n.as_ref().cmp(&index)));
        }
    });
    assert_eq!((info.count_total, info.bytes_total), (0, 0));
    assert_eq!(baseline.len(), 2048);
    for (i, value) in baseline.iter().enumerate() {
        assert!(Arc::ptr_eq(value, &inputs[i]));
    }
    for (i, value) in s.iter().enumerate() {
        assert!(Arc::ptr_eq(value, &inputs[4095 - i]));
    }
}

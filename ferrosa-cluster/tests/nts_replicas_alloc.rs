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

//! `TokenRing::nts_replicas` runs once per coordinated read and write. The lab
//! profile of 2026-12-11 (KeyValue 50/50, RF3, 3 nodes) put it at 2.2% of node
//! CPU, most of it building per-call `HashMap`/`HashSet` scratch state and
//! hashing into it with SipHash. This pins the allocation count of one call: the
//! returned `Vec` is the only allocation a small cluster may pay.
//!
//! The counter is per thread, so the libtest coordinator on the main thread and
//! any sibling test cannot pollute the measurement.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;

use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;

struct ThreadCountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: every method forwards `ptr` and `layout` unchanged to `System`, the
// allocator that produced the pointer. The counter is a const-initialized
// thread-local `Cell`, which never allocates on access.
unsafe impl GlobalAlloc for ThreadCountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|c| c.set(c.get() + 1));
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System` with this `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.with(|c| c.set(c.get() + 1));
        // SAFETY: forwarded unchanged to the system allocator.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.with(|c| c.set(c.get() + 1));
        // SAFETY: `ptr`/`layout` describe a live `System` allocation.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: ThreadCountingAllocator = ThreadCountingAllocator;

fn allocations() -> u64 {
    ALLOCATIONS.with(Cell::get)
}

fn node(dc: &str, rack: &str) -> NodeInfo {
    NodeInfo {
        host_id: uuid::Uuid::new_v4(),
        addr: "10.0.0.1:7000".to_string(),
        data_center: dc.to_string(),
        rack: rack.to_string(),
        state: NodeState::Normal,
        cql_broadcast: None,
    }
}

/// `nodes` nodes, `vnodes` tokens each, spread evenly over the ring.
fn ring(nodes: &[(&str, &str)], vnodes: i64) -> TokenRing {
    let mut ring = TokenRing::new();
    let count = nodes.len() as i64;
    let step = u64::MAX / (count * vnodes) as u64;
    for (i, (dc, rack)) in nodes.iter().enumerate() {
        let id = i as u64 + 1;
        ring.add_node(id, node(dc, rack));
        let tokens: Vec<i64> = (0..vnodes)
            .map(|v| i64::MIN.wrapping_add(((v * count + i as i64) as u64 * step) as i64))
            .collect();
        ring.assign_tokens(id, &tokens);
    }
    ring
}

/// Allocations per call, averaged over `calls` lookups at spread tokens.
fn allocations_per_call(ring: &TokenRing, dc_rf: &HashMap<String, usize>, calls: u64) -> u64 {
    let mut replicas_seen = 0usize;
    let before = allocations();
    for i in 0..calls {
        let token = i64::MIN.wrapping_add((i.wrapping_mul(0x9E37_79B9_7F4A_7C15)) as i64);
        let replicas = ring.nts_replicas(token, dc_rf);
        replicas_seen += replicas.len();
        drop(replicas);
    }
    let after = allocations();
    let wanted: usize = dc_rf.values().sum();
    assert_eq!(
        replicas_seen,
        wanted * calls as usize,
        "every call must return the full replica set"
    );
    (after - before) / calls
}

#[test]
fn nts_replicas_allocates_only_its_result_on_the_lab_shape() {
    // The lab shape: three nodes, one DC, one rack, RF3, 256 vnodes each.
    let ring = ring(&[("dc1", "rack1"); 3], 256);
    let dc_rf = HashMap::from([("dc1".to_string(), 3usize)]);
    let per_call = allocations_per_call(&ring, &dc_rf, 1000);
    assert_eq!(
        per_call, 1,
        "nts_replicas allocated {per_call} times per call; only the result Vec may allocate"
    );
}

#[test]
fn nts_replicas_allocates_only_its_result_across_dcs_and_racks() {
    let nodes = [
        ("dc1", "r1"),
        ("dc1", "r2"),
        ("dc1", "r3"),
        ("dc1", "r1"),
        ("dc2", "r1"),
        ("dc2", "r2"),
        ("dc2", "r1"),
    ];
    let ring = ring(&nodes, 16);
    let dc_rf = HashMap::from([("dc1".to_string(), 3usize), ("dc2".to_string(), 2usize)]);
    let per_call = allocations_per_call(&ring, &dc_rf, 1000);
    assert_eq!(
        per_call, 1,
        "nts_replicas allocated {per_call} times per call; only the result Vec may allocate"
    );
}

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

//! Cost and correctness of the dependency-cycle search, driven through the
//! apply engine's real entry point (`try_apply_writeset_borrowed`, the one the
//! state machine's durable apply step calls) — t_41fc23b5.
//!
//! The live fault: a memory-cluster node pinned one data-rt thread at ~99% CPU
//! in `register_waits_or_refuse -> register_wait -> dfs_cycle`. Every
//! dependency of a parking transaction ran a fresh depth-first search of the
//! whole wait graph, under the graph lock, so one registration cost about
//! `deps x graph` and a backlog of parked transactions turned each apply into
//! a full re-walk per dependency.
//!
//! The instrument is a deterministic counter, never wall-clock:
//! [`DepWaitApplier::cycle_search_work`] counts one unit per edge (or seed) the
//! search examined.

use std::sync::Arc;

use ferrosa_common::accord::{Timestamp, TxnId};

use super::{DepWaitApplier, MutationView, NoopStorageApplier};

fn txn(i: u64) -> TxnId {
    TxnId::new(1, Timestamp::synthetic(1_000 + i))
}

/// A dependency that never applies on this replica, so every transaction that
/// names it parks and stays parked: the backlog shape node2 showed.
fn stuck_root(component: u64) -> TxnId {
    TxnId::new(9, Timestamp::synthetic(component))
}

fn engine() -> DepWaitApplier {
    DepWaitApplier::new(Arc::new(NoopStorageApplier::new()))
}

/// Park `waiter` behind `deps` through the production entry point and return
/// the search work that registration cost. Panics if it did not park: every
/// workload here is a valid (acyclic) backlog.
fn park(engine: &DepWaitApplier, waiter: TxnId, deps: &[TxnId]) -> u64 {
    let before = engine.cycle_search_work();
    let views = [MutationView {
        data: &b"w"[..],
        t: waiter.0,
        deps,
    }];
    let applied = engine
        .try_apply_writeset_borrowed(waiter, &views)
        .expect("an acyclic backlog must never be refused");
    assert!(
        applied.is_empty(),
        "every waiter names the stuck root, so it must park"
    );
    engine.cycle_search_work() - before
}

/// The dependencies of backlog transaction `i`: the stuck root plus the `width`
/// transactions parked just before it (dense deps on earlier ones, as Accord
/// reports for a hot key).
fn dense_deps(base: u64, i: u64, width: u64, root: TxnId) -> Vec<TxnId> {
    let mut deps = vec![root];
    deps.extend((i.saturating_sub(width)..i).map(|j| txn(base + j)));
    deps
}

/// `(total search work, total wait edges registered)` for an in-order backlog
/// of `n` transactions with `width` dense deps each.
fn in_order_backlog(n: u64, width: u64) -> (u64, u64) {
    let engine = engine();
    let root = stuck_root(0);
    let mut work = 0;
    let mut edges = 0;
    for i in 0..n {
        let deps = dense_deps(0, i, width, root);
        edges += deps.len() as u64;
        work += park(&engine, txn(i), &deps);
    }
    (work, edges)
}

/// The same backlog under CONTAMINATION, still counted, never timed: an
/// unrelated parked backlog of `n` transactions is registered first (a second
/// stuck component the search must not pay for), and the measured backlog
/// arrives OUT OF ORDER in blocks of 8 (each block registered last-first), so
/// when a transaction parks, later ones are already waiting on it and the
/// search has a non-trivial reverse side to walk.
fn contaminated_backlog(n: u64, width: u64) -> (u64, u64) {
    let engine = engine();
    let noise_root = stuck_root(1);
    let noise_base = 10_000_000;
    for i in 0..n {
        park(
            &engine,
            txn(noise_base + i),
            &dense_deps(noise_base, i, width, noise_root),
        );
    }
    let root = stuck_root(0);
    let mut work = 0;
    let mut edges = 0;
    for block in (0..n).step_by(8) {
        for i in (block..(block + 8).min(n)).rev() {
            let deps = dense_deps(0, i, width, root);
            edges += deps.len() as u64;
            work += park(&engine, txn(i), &deps);
        }
    }
    (work, edges)
}

/// The median of the work-per-edge ratio across consecutive doublings of the
/// backlog. A search whose total cost is linear in the edges it registers keeps
/// work-per-edge flat, so the ratio sits near 1.0; the per-dependency full
/// re-walk grows work-per-edge with the backlog, so it sits near 2.0.
fn median_doubling_ratio(points: &[(u64, u64)]) -> f64 {
    let per_edge: Vec<f64> = points.iter().map(|(w, e)| *w as f64 / *e as f64).collect();
    let mut ratios: Vec<f64> = per_edge.windows(2).map(|w| w[1] / w[0]).collect();
    ratios.sort_by(f64::total_cmp);
    ratios[ratios.len() / 2]
}

/// RED (t_41fc23b5) as written: a backlog of 4,000 parked transactions, each
/// with 17 dense dependencies (the stuck root plus the 16 parked just before
/// it). Each registration's search work must be bounded by its OWN edges, not by
/// the backlog. Measured on the per-dependency DFS: registration `i` examined
/// about `i x deps` edges per dependency, so it failed on this assertion at
/// registration 3 ("registration 3 with 4 deps examined 24 edges (bound 20)").
/// Measured on the fixed search: exactly `deps` units per registration (one per
/// seed; the reverse side is empty because nothing waits on the newest
/// transaction). The bound `4 x deps + 4` sits 4x above the fixed cost.
#[test]
fn a_dense_backlog_parks_each_waiter_with_search_work_linear_in_its_own_edges() {
    let engine = engine();
    let root = stuck_root(0);
    for i in 0..4_000u64 {
        let deps = dense_deps(0, i, 16, root);
        let work = park(&engine, txn(i), &deps);
        let bound = 4 * deps.len() as u64 + 4;
        assert!(
            work <= bound,
            "registration {i} with {} deps examined {work} edges (bound {bound}): \
             the cycle search re-walked the parked backlog",
            deps.len()
        );
    }
    assert_eq!(engine.waiting_count(), 4_000, "every waiter stays parked");
}

/// The cost LAW, as a statistic over the curve (never an endpoint ratio):
/// median work-per-edge ratio across doublings of an in-order dense backlog.
///
/// Calibration (counter, three measured points, n = 125/250/500/1000, width 4):
/// - per-dependency DFS (the defect): per-edge 242 / 492 / 992 / 1992, median
///   doubling ratio 2.01;
/// - fixed search: per-edge flat (see the companion contamination test), ratio
///   1.00;
/// - fixed search under contamination: ratio 1.00 (see below).
///
/// The bound 1.25 is 25% above the fixed law and 0.76 below the defect.
#[test]
fn the_cycle_search_cost_is_linear_in_edges_across_doublings() {
    let points: Vec<(u64, u64)> = [125u64, 250, 500, 1000]
        .iter()
        .map(|n| in_order_backlog(*n, 4))
        .collect();
    let ratio = median_doubling_ratio(&points);
    assert!(
        ratio <= 1.25,
        "median work-per-edge doubling ratio {ratio:.2} (bound 1.25): search cost grows with \
         the backlog, not with the edges registered; points (work, edges) = {points:?}"
    );
}

/// The same law under a CONTAMINATED workload: an unrelated stuck backlog of
/// equal size parked first, and the measured backlog arriving out of order in
/// blocks of 8 so the reverse side of the search is non-empty.
///
/// Calibration: per-dependency DFS per-edge 124 / 247 / 501 / 993, median
/// doubling ratio 2.0. The fixed search must hold the same 1.25 bound here.
#[test]
fn the_cycle_search_cost_stays_linear_under_an_unrelated_backlog_and_out_of_order_arrival() {
    let points: Vec<(u64, u64)> = [125u64, 250, 500, 1000]
        .iter()
        .map(|n| contaminated_backlog(*n, 4))
        .collect();
    let ratio = median_doubling_ratio(&points);
    assert!(
        ratio <= 1.25,
        "median work-per-edge doubling ratio {ratio:.2} under contamination (bound 1.25); \
         points (work, edges) = {points:?}"
    );
}

// ---------------------------------------------------------------------------
// Correctness: the cheaper search must refuse exactly what the old one refused.
// ---------------------------------------------------------------------------

fn try_park(
    engine: &DepWaitApplier,
    waiter: TxnId,
    deps: &[TxnId],
) -> Result<Vec<(TxnId, Vec<u8>)>, super::ApplyError> {
    let views = [MutationView {
        data: &b"w"[..],
        t: waiter.0,
        deps,
    }];
    engine.try_apply_writeset_borrowed(waiter, &views)
}

fn sorted(mut v: Vec<TxnId>) -> Vec<TxnId> {
    v.sort();
    v
}

/// A cycle closed by the LAST of several dependencies is still refused: the
/// waiter's first dependencies are harmless, the third closes `b -> a -> b`.
#[test]
fn a_cycle_closed_by_the_kth_dependency_of_a_multi_dep_waiter_is_refused() {
    let engine = engine();
    let (a, b, x1, x2) = (txn(1), txn(2), txn(3), txn(4));
    assert!(
        try_park(&engine, a, &[b]).unwrap().is_empty(),
        "a parks on b"
    );

    let refused = try_park(&engine, b, &[x1, x2, a]).expect_err("b -> a -> b is a cycle");

    assert_eq!(refused.txn_id, b);
    assert!(engine.parked_deps_of(&b).is_empty(), "b keeps no edge");
    assert!(engine.waiters_on(&x1).is_empty() && engine.waiters_on(&x2).is_empty());
    assert_eq!(
        engine.parked_deps_of(&a),
        vec![b],
        "a's own wait is untouched"
    );
}

/// A longer cycle through parked transactions is refused too:
/// `d -> c -> b -> a` is parked, and `a` naming `d` closes it.
#[test]
fn a_cycle_through_a_parked_chain_is_refused() {
    let engine = engine();
    let (a, b, c, d) = (txn(1), txn(2), txn(3), txn(4));
    try_park(&engine, b, &[a]).unwrap();
    try_park(&engine, c, &[b]).unwrap();
    try_park(&engine, d, &[c]).unwrap();

    let refused = try_park(&engine, a, &[stuck_root(0), d]).expect_err("a -> d -> c -> b -> a");

    assert_eq!(refused.txn_id, a);
    assert!(engine.parked_deps_of(&a).is_empty());
    assert!(engine.waiters_on(&stuck_root(0)).is_empty());
}

/// A transaction naming itself is a one-node cycle and is refused.
#[test]
fn a_self_dependency_is_refused() {
    let engine = engine();
    let a = txn(1);
    assert!(try_park(&engine, a, &[stuck_root(0), a]).is_err());
    assert!(engine.parked_deps_of(&a).is_empty());
    assert!(engine.waiters_on(&stuck_root(0)).is_empty());
}

/// RED (t_41fc23b5) as written: a refusal must roll back EXACTLY the edges that
/// registration added. `b` is already parked on `y` (an earlier Apply parked
/// it and its write-set is in `pending`); a re-driven Apply names `y`, `z` and
/// `a`, and `a` waits on `b`, so it is refused. The old rollback was
/// `clear_waits(b)`, which also dropped the EARLIER wait on `y`: the parked
/// write-set then had no edge left to wake it and sat until the reclaim bound
/// failed it. The VALUE assertion on `parked_deps_of(b)` fails on that code.
#[test]
fn a_refused_registration_rolls_back_exactly_the_edges_it_added() {
    let engine = engine();
    let (a, b, y, z) = (txn(1), txn(2), txn(3), txn(4));
    try_park(&engine, b, &[y]).unwrap();
    try_park(&engine, a, &[b]).unwrap();

    try_park(&engine, b, &[y, z, a]).expect_err("b -> a -> b is a cycle");

    assert_eq!(
        engine.parked_deps_of(&b),
        vec![y],
        "the earlier, admitted wait on y must survive the refusal"
    );
    assert!(
        engine.waiters_on(&z).is_empty(),
        "the new edge to z is rolled back"
    );
    assert_eq!(engine.waiters_on(&y), vec![b]);
    // And it still wakes: y applying cascades into b, then a.
    let woken: Vec<TxnId> = engine
        .notify_applied(y)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(woken, vec![b, a], "b, then a, apply once y resolves");
}

/// Every registration of an acyclic backlog is admitted, whatever the arrival
/// order: deps only point at lower indices, the arrival order is a fixed
/// pseudo-random permutation, and nothing may be refused. Then resolving the
/// roots drains the whole backlog in dependency order.
#[test]
fn every_registration_of_an_acyclic_backlog_is_admitted_in_any_arrival_order() {
    let engine = engine();
    let n = 300u64;
    let root = stuck_root(0);
    let deps_of = |i: u64| -> Vec<TxnId> {
        let mut deps = vec![root];
        // Up to 4 earlier txns, picked by a fixed LCG, so the DAG is dense-ish.
        let mut x = i
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        for _ in 0..4 {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            if i > 0 {
                deps.push(txn((x >> 33) % i));
            }
        }
        deps
    };
    let mut order: Vec<u64> = (0..n).collect();
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    for k in (1..order.len()).rev() {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        order.swap(k, ((x >> 33) % (k as u64 + 1)) as usize);
    }
    for i in &order {
        let result = try_park(&engine, txn(*i), &deps_of(*i));
        assert!(
            matches!(&result, Ok(applied) if applied.is_empty()),
            "acyclic registration {i} must park, got {:?}",
            result.map(|a| a.len())
        );
    }
    let applied: Vec<TxnId> = engine
        .notify_applied(root)
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(
        sorted(applied.clone()),
        (0..n).map(txn).collect::<Vec<_>>(),
        "every parked transaction applies once the root resolves"
    );
    let position = |t: TxnId| applied.iter().position(|a| *a == t).unwrap();
    for i in 0..n {
        for dep in deps_of(i).into_iter().filter(|d| *d != root) {
            assert!(
                position(dep) < position(txn(i)),
                "{dep:?} applies before txn {i}"
            );
        }
    }
}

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

//! Cluster-wide session advisory locks (forge t_b2d244ba; model
//! `specs/lean4/Ferrosa/Sql/ClusterAdvisoryLock.lean`).
//!
//! Two `AdvisoryNode`s share one linearizable compare-and-set store, as two cluster
//! nodes share Accord. The in-memory store here is the test double; the live store is
//! Accord's single-row conditional write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use async_trait::async_trait;
use ferrosa_postgres::advisory_cluster::{
    AdvisoryLockStore, AdvisoryNode, ClusterTiming, Liveness, LockRow, MemoryLockStore, StoreError,
};

// In-memory tests share the lease clock. A descheduled CI worker must not
// simulate a partition. Wire tests below still exercise real time and sockets.
fn timing() -> ClusterTiming {
    // renew 20 ms, fence after 100 ms, take over after 400 ms (F * 3 < L).
    ClusterTiming::new(
        Duration::from_millis(20),
        Duration::from_millis(100),
        Duration::from_millis(400),
    )
    .expect("safe timing")
}

/// A view of the shared store that one node can lose (a partition).
struct Partitionable {
    inner: Arc<MemoryLockStore>,
    cut: AtomicBool,
}

impl Partitionable {
    fn new(inner: Arc<MemoryLockStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            cut: AtomicBool::new(false),
        })
    }
    fn check(&self) -> Result<(), StoreError> {
        if self.cut.load(Ordering::SeqCst) {
            return Err(StoreError("partitioned".into()));
        }
        Ok(())
    }
}

#[async_trait]
impl AdvisoryLockStore for Partitionable {
    async fn lock_row(&self, key: i64) -> Result<Option<LockRow>, StoreError> {
        self.check()?;
        self.inner.lock_row(key).await
    }
    async fn cas_lock_row(
        &self,
        key: i64,
        expected: Option<LockRow>,
        new: Option<LockRow>,
    ) -> Result<bool, StoreError> {
        self.check()?;
        self.inner.cas_lock_row(key, expected, new).await
    }
    async fn liveness(&self, node: u64) -> Result<Option<Liveness>, StoreError> {
        self.check()?;
        self.inner.liveness(node).await
    }
    async fn cas_liveness(
        &self,
        node: u64,
        expected: Option<Liveness>,
        new: Option<Liveness>,
    ) -> Result<bool, StoreError> {
        self.check()?;
        self.inner.cas_liveness(node, expected, new).await
    }
}

async fn two_nodes() -> (Arc<MemoryLockStore>, Arc<AdvisoryNode>, Arc<AdvisoryNode>) {
    let store = Arc::new(MemoryLockStore::default());
    let n1 = AdvisoryNode::start(1, store.clone(), timing())
        .await
        .expect("node 1");
    let n2 = AdvisoryNode::start(2, store.clone(), timing())
        .await
        .expect("node 2");
    (store, n1, n2)
}

#[test]
fn unsafe_timing_is_refused() {
    // Fencing must come well before takeover: F * 3 < L, and renewals fit in F.
    assert!(ClusterTiming::new(
        Duration::from_millis(20),
        Duration::from_millis(200),
        Duration::from_millis(400)
    )
    .is_err());
    assert!(ClusterTiming::new(
        Duration::from_millis(100),
        Duration::from_millis(100),
        Duration::from_millis(400)
    )
    .is_err());
}

#[tokio::test(start_paused = true)]
async fn a_key_held_on_one_node_excludes_a_session_on_another() {
    let (_store, n1, n2) = two_nodes().await;
    let (mut a, mut b) = (n1.session(), n2.session());
    assert_eq!(a.try_lock(7).await, Ok(true));
    assert_eq!(b.try_lock(7).await, Ok(false));
    assert_eq!(b.try_lock(8).await, Ok(true), "other keys are independent");
    assert_eq!(b.unlock(7).await, Ok(false), "b does not hold 7");
    assert_eq!(a.unlock(7).await, Ok(true));
    assert_eq!(b.try_lock(7).await, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn holds_are_reentrant_across_the_cluster_and_same_node_sessions_exclude() {
    let (_store, n1, n2) = two_nodes().await;
    let (mut a, mut a2, mut b) = (n1.session(), n1.session(), n2.session());
    assert_eq!(a.try_lock(1).await, Ok(true));
    assert_eq!(a.try_lock(1).await, Ok(true));
    assert_eq!(a2.try_lock(1).await, Ok(false), "same node, other session");
    assert_eq!(a.unlock(1).await, Ok(true));
    assert_eq!(b.try_lock(1).await, Ok(false), "one hold remains");
    assert_eq!(a.unlock(1).await, Ok(true));
    assert_eq!(b.try_lock(1).await, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn dropping_a_session_releases_its_keys_cluster_wide() {
    let (_store, n1, n2) = two_nodes().await;
    let mut a = n1.session();
    let mut b = n2.session();
    assert_eq!(a.try_lock(3).await, Ok(true));
    drop(a);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if b.try_lock(3).await == Ok(true) {
            break;
        }
        assert!(Instant::now() < deadline, "a's hold was never released");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_blocking_lock_on_another_node_proceeds_after_release() {
    let (_store, n1, n2) = two_nodes().await;
    let mut a = n1.session();
    assert_eq!(a.try_lock(5).await, Ok(true));
    let mut b = n2.session();
    let waiter = tokio::spawn(async move { b.lock(5).await.map(|()| b) });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "b waits while a holds 5");
    assert_eq!(a.unlock(5).await, Ok(true));
    let mut b = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("b was not granted after the release")
        .expect("task")
        .expect("lock");
    assert_eq!(a.try_lock(5).await, Ok(false));
    assert_eq!(b.unlock(5).await, Ok(true));
}

#[tokio::test(start_paused = true)]
async fn a_crashed_nodes_keys_are_taken_over_only_after_the_takeover_wait() {
    let (_store, n1, n2) = two_nodes().await;
    let mut a = n1.session();
    assert_eq!(a.try_lock(9).await, Ok(true));
    // Crash: heartbeats stop; nothing is released.
    n1.crash_for_test();
    std::mem::forget(a);
    let mut b = n2.session();
    let started = Instant::now();
    assert_eq!(
        b.try_lock(9).await,
        Ok(false),
        "a live-looking holder is not taken over"
    );
    tokio::time::timeout(Duration::from_secs(5), b.lock(9))
        .await
        .expect("takeover never happened")
        .expect("lock");
    assert!(
        started.elapsed() >= Duration::from_millis(400),
        "taken over after {:?}, before the takeover wait",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn a_partitioned_holder_fences_before_another_node_takes_over() {
    let store = Arc::new(MemoryLockStore::default());
    let view1 = Partitionable::new(store.clone());
    let n1 = AdvisoryNode::start(1, view1.clone(), timing())
        .await
        .expect("node 1");
    let n2 = AdvisoryNode::start(2, store.clone(), timing())
        .await
        .expect("node 2");
    let mut a = n1.session();
    assert_eq!(a.try_lock(4).await, Ok(true));
    let mut fenced = a.fenced();
    view1.cut.store(true, Ordering::SeqCst);

    let mut b = n2.session();
    let taker = tokio::spawn(async move {
        b.lock(4).await.expect("takeover");
        Instant::now()
    });
    tokio::time::timeout(Duration::from_secs(5), fenced.wait_for(|f| *f))
        .await
        .expect("node 1 never fenced")
        .expect("fence channel");
    let fenced_at = Instant::now();
    let taken_at = tokio::time::timeout(Duration::from_secs(5), taker)
        .await
        .expect("node 2 never took over")
        .expect("task");
    assert!(
        fenced_at < taken_at,
        "the holder must fence before the takeover"
    );
    // The fenced session holds nothing any more, even once the partition heals.
    view1.cut.store(false, Ordering::SeqCst);
    assert!(a.try_lock(4).await.is_err(), "a fenced session is finished");
}

#[tokio::test(start_paused = true)]
async fn a_restarted_node_gets_a_new_incarnation_and_does_not_inherit_old_holds() {
    let store = Arc::new(MemoryLockStore::default());
    let n1 = AdvisoryNode::start(1, store.clone(), timing())
        .await
        .expect("node 1");
    let mut a = n1.session();
    assert_eq!(a.try_lock(6).await, Ok(true));
    n1.crash_for_test();
    std::mem::forget(a);
    let n1b = AdvisoryNode::start(1, store.clone(), timing())
        .await
        .expect("restart");
    let mut a2 = n1b.session();
    // The old incarnation's row is dead on restart: the new node may take it at once.
    assert_eq!(a2.try_lock(6).await, Ok(true));
}

// ---- over the wire: two PostgreSQL listeners, one cluster lock table ---------------

#[path = "common/pg_server.rs"]
mod pg_server;

use ferrosa_postgres::procedural::Procedural;

/// A "cluster node": an Accord committer (so the listener is in cluster mode) and the
/// shared lock store.
async fn wire_node(id: u64, store: Arc<dyn AdvisoryLockStore>) -> pg_server::TestServer {
    let committer: Arc<dyn ferrosa_storage::accord::TransactionCommitter> =
        Arc::new(ferrosa_storage::accord::MockTransactionCommitter::new());
    let procedural = Procedural::interpreted().with_cluster_advisory(id, store, timing());
    pg_server::start_server_full(
        0,
        Default::default(),
        ferrosa_postgres::AccordAccess::fixed(committer),
        true,
        procedural,
    )
    .await
}

fn flag(row: &tokio_postgres::Row) -> bool {
    row.get::<_, bool>(0)
}

#[tokio::test]
async fn sessions_on_two_listeners_exclude_each_other_over_the_wire() {
    let store = Arc::new(MemoryLockStore::default());
    let s1 = wire_node(1, store.clone()).await;
    let s2 = wire_node(2, store.clone()).await;
    let a = pg_server::connect(s1.port).await;
    let b = pg_server::connect(s2.port).await;
    let key: i64 = 4_243_121_970_412_354_311;
    a.execute("SELECT pg_advisory_lock($1)", &[&key])
        .await
        .expect("sqlx migrator lock on node 1");
    assert!(!flag(
        &b.query_one("SELECT pg_try_advisory_lock($1)", &[&key])
            .await
            .unwrap()
    ));
    let waiter = tokio::spawn(async move {
        b.execute("SELECT pg_advisory_lock($1)", &[&key])
            .await
            .map(|_| b)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "node 2 waits for node 1's hold");
    assert!(flag(
        &a.query_one("SELECT pg_advisory_unlock($1)", &[&key])
            .await
            .unwrap()
    ));
    let b = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("node 2 was not granted")
        .expect("task")
        .expect("lock");
    assert!(flag(
        &b.query_one("SELECT pg_advisory_unlock($1)", &[&key])
            .await
            .unwrap()
    ));
}

#[tokio::test]
async fn a_disconnect_on_one_listener_frees_the_key_for_the_other() {
    let store = Arc::new(MemoryLockStore::default());
    let s1 = wire_node(1, store.clone()).await;
    let s2 = wire_node(2, store.clone()).await;
    let a = pg_server::connect(s1.port).await;
    let b = pg_server::connect(s2.port).await;
    a.simple_query("SELECT pg_advisory_lock(11)").await.unwrap();
    drop(a);
    tokio::time::timeout(
        Duration::from_secs(5),
        b.simple_query("SELECT pg_advisory_lock(11)"),
    )
    .await
    .expect("node 1's hold outlived its connection")
    .expect("lock");
}

#[tokio::test]
async fn a_fenced_node_terminates_its_lock_holding_connections() {
    let store = Arc::new(MemoryLockStore::default());
    let view1 = Partitionable::new(store.clone());
    let s1 = wire_node(1, view1.clone()).await;
    let a = pg_server::connect(s1.port).await;
    a.simple_query("SELECT pg_advisory_lock(12)").await.unwrap();
    view1.cut.store(true, Ordering::SeqCst);
    // Past the fence deadline the server closes the connection: the next statement fails
    // because the connection is gone, never because it quietly ran without its lock.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let err = tokio::time::timeout(Duration::from_secs(5), a.simple_query("SELECT 1"))
        .await
        .expect("the fenced connection neither answered nor closed")
        .expect_err("terminated");
    assert!(
        err.is_closed() || err.code().map(|c| c.code()) == Some("57P01"),
        "expected termination, got {err}"
    );
}

#[tokio::test]
async fn a_cluster_listener_without_a_lock_store_still_refuses() {
    let committer: Arc<dyn ferrosa_storage::accord::TransactionCommitter> =
        Arc::new(ferrosa_storage::accord::MockTransactionCommitter::new());
    let s = pg_server::start_server_full(
        0,
        Default::default(),
        ferrosa_postgres::AccordAccess::fixed(committer),
        true,
        Procedural::interpreted(),
    )
    .await;
    let c = pg_server::connect(s.port).await;
    let err = c
        .simple_query("SELECT pg_try_advisory_lock(1)")
        .await
        .expect_err("no cluster lock table");
    assert_eq!(err.code().map(|c| c.code()), Some("0A000"));
}

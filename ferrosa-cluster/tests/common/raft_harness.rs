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

//! In-process multi-node openraft test harness for Sprint 1.
//!
//! Builds N `FerrosRaft` instances in the same process, each with its
//! own `SledLogStore` and `FerrosStateMachine`.  Inter-node RPCs route
//! through a shared `tokio::mpsc` registry keyed by openraft `NodeId`,
//! bypassing the real `PeerManager` / TLS stack entirely.
//!
//! The harness is the foundation for W1.1-W1.6 membership tests.
//!
//! # Example
//! ```no_run
//! # async fn doctest() {
//! let cluster = TestCluster::with_voters(3).await;
//! cluster.require_leader(std::time::Duration::from_secs(5)).await; // fail loud if no leader
//! cluster.shutdown().await;
//! # }
//! ```
//!
//! # Design
//!
//! - `InProcessNetworkFactory` implements `openraft::RaftNetworkFactory`
//!   and consults a shared `NodeRegistry` to find each peer's mpsc
//!   sender.  RPCs travel as `RpcEnvelope` messages over channels with
//!   one-shot reply oneshots.
//! - `TestNode` owns its `FerrosRaft`, log store path, state machine,
//!   and the rx side of its own RPC channel.  A spawned dispatcher
//!   loop pulls envelopes off the channel and invokes the matching
//!   `Raft` API method (`append_entries`, `vote`, `install_snapshot`).
//! - Partition simulation is per-(from, to) pair: a `partition_table`
//!   shared across factories tells outbound calls to error with
//!   `Unreachable` instead of dispatching.
//!
//! Time budget: harness keeps openraft heartbeats fast (50 ms) and
//! election timeouts in the 200-400 ms band so a cluster reaches
//! steady state in well under a second.

#![allow(dead_code)]
// Helpers are reused selectively across test files.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::Duration;

use openraft::error::{ClientWriteError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, ClientWriteResponse, InstallSnapshotRequest,
    InstallSnapshotResponse, TimeoutNowRequest, TimeoutNowResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::{
    BasicNode, Config as RaftLibConfig, LogId, RaftMetrics, RaftNetwork, RaftNetworkFactory,
    SnapshotMeta, StorageError, StoredMembership,
};
use tokio::sync::{mpsc, oneshot, Mutex as AsyncMutex};
use uuid::Uuid;

use ferrosa_cluster::membership::MembershipNetwork;
use ferrosa_cluster::raft::log_store::SledLogStore;
use ferrosa_cluster::raft::state_machine::{FerrosStateMachine, RaftState};
use ferrosa_cluster::raft::{FerrosRaft, FerrosRaftConfig, RaftCommand, RaftResponse};
use ferrosa_storage::engine::StorageEngine;

// ---------------------------------------------------------------------------
// RpcEnvelope — channel message carrying a request + a reply oneshot.
// ---------------------------------------------------------------------------

/// One inbound RPC for a node, with the reply channel attached.
enum RpcEnvelope {
    AppendEntries {
        rpc: AppendEntriesRequest<FerrosRaftConfig>,
        reply: oneshot::Sender<AppendEntriesResponse<u64>>,
    },
    Vote {
        rpc: VoteRequest<u64>,
        reply: oneshot::Sender<VoteResponse<u64>>,
    },
    InstallSnapshot {
        rpc: InstallSnapshotRequest<FerrosRaftConfig>,
        reply: oneshot::Sender<InstallSnapshotResponse<u64>>,
    },
    /// W4.14 — leadership transfer directive.  The follower's
    /// dispatcher invokes `Raft::timeout_now`, which advances its
    /// term and starts a regular election (skipping PreVote).
    TimeoutNow {
        rpc: TimeoutNowRequest<u64>,
        reply: oneshot::Sender<TimeoutNowResponse<u64>>,
    },
}

// ---------------------------------------------------------------------------
// NodeRegistry — shared map from NodeId → inbound mpsc Sender.
// ---------------------------------------------------------------------------

/// Routing table the network factory consults to dispatch a peer RPC.
///
/// Wrapped in `Arc<StdMutex<...>>` so every factory and the cluster
/// owner can both read and mutate.  StdMutex (not tokio's) is fine
/// because the critical section is a trivial map read/insert.
#[derive(Clone, Default)]
struct NodeRegistry {
    inner: Arc<StdMutex<NodeRegistryInner>>,
    transfer_delivered: Arc<tokio::sync::Notify>,
    /// Bumped whenever an isolation starts or ends: the harness's version of
    /// `PeerManager::liveness_changes`.
    reach: ReachSignal,
}

/// A watch sender with a `Default`.
#[derive(Clone)]
struct ReachSignal(Arc<tokio::sync::watch::Sender<u64>>);

impl Default for ReachSignal {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(0).0))
    }
}

impl ReachSignal {
    fn bump(&self) {
        self.0.send_modify(|generation| *generation += 1);
    }
}

#[derive(Default)]
struct NodeRegistryInner {
    /// per-node inbound senders.
    senders: HashMap<u64, mpsc::Sender<RpcEnvelope>>,
    /// Pairs (from, to) for which all outbound RPCs return `Unreachable`.
    /// The pair is directional: severing (A, B) does not also sever (B, A).
    partitions: BTreeSet<(u64, u64)>,
    /// Node IDs that are isolated entirely — both inbound (delivery to
    /// the node) and outbound (calls from the node) error out.
    isolated: BTreeSet<u64>,
    /// Nodes whose outbound (pre)vote requests fail as `Unreachable`. Every
    /// other RPC from them (append-entries replies, TimeoutNow acks) still
    /// flows, so such a node can accept a leadership transfer but can never
    /// win the election that follows it.
    vote_blocked: BTreeSet<u64>,
    /// Nodes whose (pre)vote requests are DELIVERED, but whose replies are
    /// lost: voters see the candidate's term (and may grant it, deposing the
    /// leader), yet the candidate never learns it won.
    vote_replies_lost: BTreeSet<u64>,
    /// Nodes whose (pre)vote requests fail until a TimeoutNow reaches them:
    /// they cannot win an election on their own, only one a leadership
    /// transfer hands them.
    votes_blocked_until_timeout_now: BTreeSet<u64>,
    /// TimeoutNow (leadership-transfer) directives delivered, per target.
    timeout_now_delivered: HashMap<u64, usize>,
    /// Every snapshot a node started delivering (first chunk handed to the
    /// target's dispatcher), in order. Lets a test assert how many snapshots a
    /// leader sent and which index each one carried.
    snapshot_sends: Vec<SnapshotSend>,
    /// Nodes the DDL path sees as lost ([`HarnessVoters`]). Separate from the
    /// isolations, which cut Raft traffic: a test can cut Raft first and lose
    /// the peer later, as a real failure detector does.
    lost: BTreeSet<u64>,
}

/// One snapshot transfer the harness delivered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotSend {
    pub from: u64,
    pub to: u64,
    /// `last_log_id.index` of the snapshot offered.
    pub last_log_index: Option<u64>,
}

/// openraft knobs a test can override; everything else keeps the harness's
/// fast-cycling defaults.
#[derive(Clone, Debug)]
pub struct HarnessRaftKnobs {
    pub snapshot_policy: openraft::SnapshotPolicy,
    pub max_in_snapshot_log_to_keep: u64,
    /// One bootstrap node `(id, min, max)` with its own election timeout range
    /// in ms, so a test can decide whose timer fires first.
    pub election_timeout_of: Option<(u64, u64, u64)>,
}

impl Default for HarnessRaftKnobs {
    fn default() -> Self {
        Self {
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(10_000),
            // openraft's own default.
            max_in_snapshot_log_to_keep: 1000,
            election_timeout_of: None,
        }
    }
}

impl NodeRegistry {
    fn register(&self, node_id: u64, sender: mpsc::Sender<RpcEnvelope>) {
        let mut g = self.inner.lock().expect("registry lock");
        g.senders.insert(node_id, sender);
    }

    fn unregister(&self, node_id: u64) {
        let mut g = self.inner.lock().expect("registry lock");
        g.senders.remove(&node_id);
    }

    fn contains(&self, node_id: u64) -> bool {
        let g = self.inner.lock().expect("registry lock");
        g.senders.contains_key(&node_id)
    }

    fn sender(&self, node_id: u64) -> Option<mpsc::Sender<RpcEnvelope>> {
        let g = self.inner.lock().expect("registry lock");
        g.senders.get(&node_id).cloned()
    }

    fn is_partitioned(&self, from: u64, to: u64) -> bool {
        let g = self.inner.lock().expect("registry lock");
        if g.isolated.contains(&from) || g.isolated.contains(&to) {
            return true;
        }
        g.partitions.contains(&(from, to)) || g.partitions.contains(&(to, from))
    }

    fn isolate(&self, node_id: u64) {
        self.inner
            .lock()
            .expect("registry lock")
            .isolated
            .insert(node_id);
        self.reach.bump();
    }

    fn rejoin(&self, node_id: u64) {
        self.inner
            .lock()
            .expect("registry lock")
            .isolated
            .remove(&node_id);
        self.reach.bump();
    }

    fn set_lost(&self, node_id: u64, lost: bool) {
        {
            let mut g = self.inner.lock().expect("registry lock");
            if lost {
                g.lost.insert(node_id);
            } else {
                g.lost.remove(&node_id);
            }
        }
        self.reach.bump();
    }

    fn is_lost(&self, node_id: u64) -> bool {
        self.inner
            .lock()
            .expect("registry lock")
            .lost
            .contains(&node_id)
    }

    fn heal_all(&self) {
        {
            let mut g = self.inner.lock().expect("registry lock");
            g.partitions.clear();
            g.isolated.clear();
            g.vote_blocked.clear();
            g.vote_replies_lost.clear();
            g.votes_blocked_until_timeout_now.clear();
            g.lost.clear();
        }
        self.reach.bump();
    }

    fn set_votes_blocked_until_timeout_now(&self, node_id: u64) {
        let mut g = self.inner.lock().expect("registry lock");
        g.votes_blocked_until_timeout_now.insert(node_id);
    }

    /// A TimeoutNow is about to reach `target`: its votes flow from now on.
    fn release_votes_on_timeout_now(&self, target: u64) {
        let mut g = self.inner.lock().expect("registry lock");
        g.votes_blocked_until_timeout_now.remove(&target);
    }

    fn set_vote_replies_lost(&self, node_id: u64, lost: bool) {
        let mut g = self.inner.lock().expect("registry lock");
        if lost {
            g.vote_replies_lost.insert(node_id);
        } else {
            g.vote_replies_lost.remove(&node_id);
        }
    }

    fn vote_replies_lost(&self, from: u64) -> bool {
        let g = self.inner.lock().expect("registry lock");
        g.vote_replies_lost.contains(&from)
    }

    fn set_votes_blocked(&self, node_id: u64, blocked: bool) {
        let mut g = self.inner.lock().expect("registry lock");
        if blocked {
            g.vote_blocked.insert(node_id);
        } else {
            g.vote_blocked.remove(&node_id);
        }
    }

    fn record_timeout_now(&self, target: u64) {
        let mut g = self.inner.lock().expect("registry lock");
        *g.timeout_now_delivered.entry(target).or_default() += 1;
        drop(g);
        self.transfer_delivered.notify_one();
    }

    fn timeout_now_delivered(&self, target: u64) -> usize {
        let g = self.inner.lock().expect("registry lock");
        g.timeout_now_delivered.get(&target).copied().unwrap_or(0)
    }

    fn votes_blocked(&self, from: u64) -> bool {
        let g = self.inner.lock().expect("registry lock");
        g.vote_blocked.contains(&from) || g.votes_blocked_until_timeout_now.contains(&from)
    }

    fn record_snapshot_send(&self, send: SnapshotSend) {
        let mut g = self.inner.lock().expect("registry lock");
        g.snapshot_sends.push(send);
    }

    fn snapshot_sends(&self) -> Vec<SnapshotSend> {
        let g = self.inner.lock().expect("registry lock");
        g.snapshot_sends.clone()
    }
}

// ---------------------------------------------------------------------------
// InProcessNetworkFactory / Network
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct InProcessNetworkFactory {
    self_node_id: u64,
    registry: NodeRegistry,
}

impl InProcessNetworkFactory {
    fn new(self_node_id: u64, registry: NodeRegistry) -> Self {
        Self {
            self_node_id,
            registry,
        }
    }
}

impl RaftNetworkFactory<FerrosRaftConfig> for InProcessNetworkFactory {
    type Network = InProcessNetwork;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        InProcessNetwork {
            self_node_id: self.self_node_id,
            target,
            registry: self.registry.clone(),
        }
    }
}

pub struct InProcessNetwork {
    self_node_id: u64,
    target: u64,
    registry: NodeRegistry,
}

impl InProcessNetwork {
    fn unreachable<E>(&self, reason: &str) -> RPCError<u64, BasicNode, RaftError<u64, E>>
    where
        E: std::error::Error + 'static,
    {
        RPCError::Unreachable(Unreachable::new(&PartitionedError(reason.into())))
    }
}

impl RaftNetwork<FerrosRaftConfig> for InProcessNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<FerrosRaftConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.registry.is_partitioned(self.self_node_id, self.target) {
            return Err(self.unreachable("partition"));
        }
        let sender = self
            .registry
            .sender(self.target)
            .ok_or_else(|| self.unreachable("no registered receiver"))?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcEnvelope::AppendEntries { rpc, reply: tx })
            .await
            .map_err(|_| self.unreachable("receiver dropped"))?;
        rx.await
            .map_err(|_| RPCError::Network(NetworkError::new(&ChannelClosed("append reply"))))
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<FerrosRaftConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, openraft::error::InstallSnapshotError>>,
    > {
        if self.registry.is_partitioned(self.self_node_id, self.target) {
            return Err(RPCError::Unreachable(Unreachable::new(&PartitionedError(
                "partition".into(),
            ))));
        }
        let sender = self.registry.sender(self.target).ok_or_else(|| {
            RPCError::Unreachable(Unreachable::new(&PartitionedError(
                "no registered receiver".into(),
            )))
        })?;
        if rpc.offset == 0 {
            self.registry.record_snapshot_send(SnapshotSend {
                from: self.self_node_id,
                to: self.target,
                last_log_index: rpc.meta.last_log_id.map(|id| id.index),
            });
        }
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcEnvelope::InstallSnapshot { rpc, reply: tx })
            .await
            .map_err(|_| {
                RPCError::Unreachable(Unreachable::new(&PartitionedError(
                    "receiver dropped".into(),
                )))
            })?;
        rx.await
            .map_err(|_| RPCError::Network(NetworkError::new(&ChannelClosed("snapshot reply"))))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.registry.is_partitioned(self.self_node_id, self.target) {
            return Err(self.unreachable("partition"));
        }
        if self.registry.votes_blocked(self.self_node_id) {
            return Err(self.unreachable("vote requests blocked"));
        }
        let sender = self
            .registry
            .sender(self.target)
            .ok_or_else(|| self.unreachable("no registered receiver"))?;
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcEnvelope::Vote { rpc, reply: tx })
            .await
            .map_err(|_| self.unreachable("receiver dropped"))?;
        let reply = rx
            .await
            .map_err(|_| RPCError::Network(NetworkError::new(&ChannelClosed("vote reply"))))?;
        if self.registry.vote_replies_lost(self.self_node_id) {
            return Err(self.unreachable("vote reply lost"));
        }
        Ok(reply)
    }

    /// W4.14 — leadership-transfer directive.  Routes through the
    /// shared NodeRegistry so the target's dispatcher can invoke
    /// `Raft::timeout_now`.
    async fn timeout_now(
        &mut self,
        rpc: TimeoutNowRequest<u64>,
        _option: RPCOption,
    ) -> Result<TimeoutNowResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        if self.registry.is_partitioned(self.self_node_id, self.target) {
            return Err(self.unreachable("partition"));
        }
        let sender = self
            .registry
            .sender(self.target)
            .ok_or_else(|| self.unreachable("no registered receiver"))?;
        self.registry.release_votes_on_timeout_now(self.target);
        let (tx, rx) = oneshot::channel();
        sender
            .send(RpcEnvelope::TimeoutNow { rpc, reply: tx })
            .await
            .map_err(|_| self.unreachable("receiver dropped"))?;
        self.registry.record_timeout_now(self.target);
        rx.await
            .map_err(|_| RPCError::Network(NetworkError::new(&ChannelClosed("timeout_now reply"))))
    }
}

#[derive(Debug)]
struct PartitionedError(String);
impl std::fmt::Display for PartitionedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for PartitionedError {}

#[derive(Debug)]
struct ChannelClosed(&'static str);
impl std::fmt::Display for ChannelClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "in-process channel closed: {}", self.0)
    }
}
impl std::error::Error for ChannelClosed {}

// ---------------------------------------------------------------------------
// SharedStateMachine — wraps `FerrosStateMachine` so the harness can read it.
// ---------------------------------------------------------------------------

/// Adapter that lets the harness retain a handle to the state machine
/// after openraft moves it into `Raft::new`.  All trait calls forward
/// to the inner machine under a `tokio::sync::Mutex` so the harness
/// can hold the lock across the inner `.await`s on the snapshot path.
///
/// Production code uses `FerrosStateMachine` directly; this wrapper
/// is strictly a test affordance. It serialises `apply` and snapshot
/// operations the same way openraft already does. Read-only observations are
/// weak handles so they do not keep the physical worker owner alive.
#[derive(Clone)]
pub struct SharedStateMachine {
    inner: Weak<AsyncMutex<FerrosStateMachine>>,
    // Only the worker and an in-flight snapshot builder own the real machine.
    // Observation handles must not keep its physical owner alive after shutdown.
    owner: Option<Arc<AsyncMutex<FerrosStateMachine>>>,
}

impl SharedStateMachine {
    fn new(sm: FerrosStateMachine) -> Self {
        let owner = Arc::new(AsyncMutex::new(sm));
        Self {
            inner: Arc::downgrade(&owner),
            owner: Some(owner),
        }
    }

    fn observer(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            owner: None,
        }
    }

    fn retained_inner(&self) -> Arc<AsyncMutex<FerrosStateMachine>> {
        self.owner
            .clone()
            .or_else(|| self.inner.upgrade())
            .expect("state-machine worker has ended")
    }

    /// Clone the application-level `RaftState` (members, token_map,
    /// approved_nodes, …) so callers can assert on it without holding
    /// the lock across other awaits.
    pub async fn snapshot_state(&self) -> RaftState {
        let inner = self.retained_inner();
        let state = inner.lock().await.state().clone();
        state
    }

    /// Stop this node from applying committed entries until the guard drops.
    /// It keeps replicating and voting: the state of a node whose apply lags.
    pub async fn hold_apply(&self) -> tokio::sync::OwnedMutexGuard<FerrosStateMachine> {
        self.retained_inner().lock_owned().await
    }

    /// Synchronous variant of [`Self::snapshot_state`] for use from non-
    /// async test contexts.  Uses `try_lock` and panics if the state
    /// machine is currently being mutated by an apply call.
    pub fn snapshot_state_blocking(&self) -> RaftState {
        let inner = self.retained_inner();
        let state = inner
            .try_lock()
            .map(|sm| sm.state().clone())
            .expect("state machine busy — call from async context with snapshot_state()");
        state
    }
}

impl RaftStateMachine<FerrosRaftConfig> for SharedStateMachine {
    type SnapshotBuilder = SharedStateMachine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let inner = self.retained_inner();
        let mut sm = inner.lock().await;
        sm.applied_state().await
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<RaftResponse>, StorageError<u64>>
    where
        I: IntoIterator<Item = openraft::Entry<FerrosRaftConfig>> + Send,
        I::IntoIter: Send,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        let inner = self.retained_inner();
        let mut sm = inner.lock().await;
        sm.apply(entries).await
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        // Reuse the same Arc — the SnapshotBuilder impl below also
        // takes the lock.  This means snapshot building briefly
        // contends with apply, which is fine for the harness.
        let owner = self.retained_inner();
        Self {
            inner: Arc::downgrade(&owner),
            owner: Some(owner),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<std::io::Cursor<Vec<u8>>>, StorageError<u64>> {
        Ok(Box::new(std::io::Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<std::io::Cursor<Vec<u8>>>,
    ) -> Result<(), StorageError<u64>> {
        let inner = self.retained_inner();
        let mut sm = inner.lock().await;
        sm.install_snapshot(meta, snapshot).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<FerrosRaftConfig>>, StorageError<u64>> {
        let inner = self.retained_inner();
        let mut sm = inner.lock().await;
        sm.get_current_snapshot().await
    }
}

impl RaftSnapshotBuilder<FerrosRaftConfig> for SharedStateMachine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<FerrosRaftConfig>, StorageError<u64>> {
        let inner = self.retained_inner();
        let mut sm = inner.lock().await;
        let mut builder = sm.get_snapshot_builder().await;
        builder.build_snapshot().await
    }
}

// ---------------------------------------------------------------------------
// TestNode
// ---------------------------------------------------------------------------

pub struct TestNode {
    pub node_id: u64,
    pub raft: Arc<FerrosRaft>,
    /// Lock-shared handle to the underlying state machine. Use
    /// `state_machine.snapshot_state()` to read application state.
    pub state_machine: SharedStateMachine,
    /// Reader of the exact log store supplied to this worker.
    log_store: Arc<SledLogStore>,
    /// This node's own storage engine. `Some` only for clusters built with
    /// [`TestCluster::with_voters_and_engines`]; the state machine then applies
    /// replicated DDL to it exactly as a production node does.
    pub engine: Option<Arc<StorageEngine>>,
    /// Handle to the inbound dispatcher loop; aborted at shutdown.
    dispatcher: tokio::task::JoinHandle<()>,
    /// Held to keep tempdir alive for the lifetime of the test.
    _tempdir: tempfile::TempDir,
    /// Registry retained so we can unregister this node on shutdown.
    registry: NodeRegistry,
}

impl TestNode {
    /// Snapshot of the openraft metrics for this node.
    pub fn metrics(&self) -> RaftMetrics<u64, BasicNode> {
        self.raft.metrics().borrow().clone()
    }

    /// Convenient access to the application-level `RaftState`.
    /// Awaits the inner async lock — call from a tokio context.
    pub async fn state_snapshot(&self) -> RaftState {
        self.state_machine.snapshot_state().await
    }
}

// The cross-process concurrency slot that bounds multi-node harness
// oversubscription lives in the shared `harness_slot` module so every multi-node
// harness (this one and the real-TCP harnesses) draws from the SAME `K` slots.
// It is held only across cluster *formation* (build + election), never for the
// cluster's lifetime — see `with_voters` for why (deadlock-freedom).
use super::harness_slot::acquire_harness_slot;

// ---------------------------------------------------------------------------
// TestCluster
// ---------------------------------------------------------------------------

pub struct TestCluster {
    nodes: Vec<TestNode>,
    registry: NodeRegistry,
    /// Newly-added voter nodes that joined post-bootstrap (W1.1+).
    /// Held alongside `nodes` so their dispatcher loops keep running
    /// for the lifetime of the cluster.
    extra_nodes: Arc<StdMutex<Vec<TestNode>>>,
    /// Default openraft Config used to bring up post-bootstrap voters.
    raft_lib_config: Arc<RaftLibConfig>,
    /// Set by [`TestCluster::pin_leadership`]; nodes added afterwards start with
    /// tick-driven elections already stopped.
    leadership_pinned: Arc<std::sync::atomic::AtomicBool>,
}

/// Borrowed iterator across bootstrap + extra nodes.  Returned by
/// [`TestCluster::nodes`].
pub struct NodeRefs<'a> {
    primary: &'a [TestNode],
    extras_guard: std::sync::MutexGuard<'a, Vec<TestNode>>,
}

impl<'a> NodeRefs<'a> {
    pub fn iter(&self) -> NodeRefsIter<'_> {
        NodeRefsIter {
            primary: self.primary.iter(),
            extras: self.extras_guard.iter(),
        }
    }

    /// Whether the iterator contains a given `node_id`.
    pub fn contains(&self, node_id: u64) -> bool {
        self.iter().any(|n| n.node_id == node_id)
    }
}

impl<'a, 'b> IntoIterator for &'b NodeRefs<'a> {
    type Item = &'b TestNode;
    type IntoIter = NodeRefsIter<'b>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub struct NodeRefsIter<'a> {
    primary: std::slice::Iter<'a, TestNode>,
    extras: std::slice::Iter<'a, TestNode>,
}

impl<'a> Iterator for NodeRefsIter<'a> {
    type Item = &'a TestNode;
    fn next(&mut self) -> Option<Self::Item> {
        self.primary.next().or_else(|| self.extras.next())
    }
}

// ---------------------------------------------------------------------------
// HarnessMembershipNetwork — collapses maps 3 and 4 into the registry.
// ---------------------------------------------------------------------------

/// `MembershipNetwork` impl backed by the harness's `NodeRegistry`.
///
/// In production these are two separate stores; in the harness, a
/// peer is "registered" iff there is an inbound mpsc Sender for it,
/// and "connected" iff partition rules allow delivery.  This is a
/// faithful enough emulation for Sprint 1 atomicity tests.
pub struct HarnessMembershipNetwork {
    registry: NodeRegistry,
}

impl MembershipNetwork for HarnessMembershipNetwork {
    fn register_node(&self, _node_id: u64, _host_id: Uuid) {
        // The harness pre-registers every node when it spawns the
        // dispatcher, so explicit register_node is a NoOp.  The
        // important invariant — that `contains()` reports true after
        // `register_node` — is satisfied by the prior
        // `add_pending_node` call.
    }

    fn unregister_node(&self, node_id: u64) {
        self.registry.unregister(node_id);
    }

    fn contains(&self, node_id: u64) -> bool {
        self.registry.contains(node_id)
    }
}

impl TestCluster {
    /// Spin up an N-voter cluster and call `initialize` on node 0.
    pub async fn with_voters(n: usize) -> Self {
        Self::build_voters(n, false, HarnessRaftKnobs::default()).await
    }

    /// Like [`Self::with_voters`], but every node applies committed DDL to its
    /// own real `StorageEngine` and `Schema` (see `TestNode::engine`).
    pub async fn with_voters_and_engines(n: usize) -> Self {
        Self::build_voters(n, true, HarnessRaftKnobs::default()).await
    }

    /// Like [`Self::with_voters`], with the snapshot policy and the number of
    /// logs kept behind a snapshot set by the test.
    pub async fn with_voters_and_knobs(n: usize, knobs: HarnessRaftKnobs) -> Self {
        Self::build_voters(n, false, knobs).await
    }

    async fn build_voters(n: usize, with_engine: bool, knobs: HarnessRaftKnobs) -> Self {
        assert!(n >= 1, "TestCluster requires at least 1 node");

        // Bound cross-binary oversubscription across the build + election window
        // (the timing-sensitive part) so the short raft timers stay serviceable
        // and election is deterministic. The slot is a local — dropped before this
        // function returns — so a single test that forms MULTIPLE clusters (e.g.
        // the cross-DC tests) never holds two slots at once and cannot self-
        // deadlock when `K == 1` on a low-core CI runner. See `harness_slot.rs`.
        let slot = acquire_harness_slot().await;

        let registry = NodeRegistry::default();

        // Reserve N node IDs.  Use 1..=N so they're easy to read in test
        // output (openraft NodeId is `u64`).
        let node_ids: Vec<u64> = (1..=n as u64).collect();

        // Build openraft Config: aggressive timing for fast-cycling tests.
        let raft_lib_config = Arc::new(
            RaftLibConfig {
                cluster_name: "ferrosa-test-cluster".to_string(),
                heartbeat_interval: 50,
                election_timeout_min: 200,
                election_timeout_max: 400,
                replication_lag_timeout: 500,
                max_payload_entries: 64,
                snapshot_policy: knobs.snapshot_policy,
                max_in_snapshot_log_to_keep: knobs.max_in_snapshot_log_to_keep,
                ..Default::default()
            }
            .validate()
            .expect("valid raft config"),
        );

        let mut nodes = Vec::with_capacity(n);
        for &node_id in &node_ids {
            let mut config = raft_lib_config.clone();
            if let Some((_, min, max)) = knobs.election_timeout_of.filter(|o| o.0 == node_id) {
                let config = Arc::make_mut(&mut config);
                config.election_timeout_min = min;
                config.election_timeout_max = max;
            }
            let node = build_test_node(node_id, config, registry.clone(), with_engine).await;
            nodes.push(node);
        }

        // Initialize on node 0 with all voters.
        let mut members = BTreeMap::new();
        for &id in &node_ids {
            members.insert(
                id,
                BasicNode {
                    addr: format!("inproc://{id}"),
                },
            );
        }
        nodes[0]
            .raft
            .initialize(members)
            .await
            .expect("initial seed initialize");

        let cluster = Self {
            nodes,
            registry,
            extra_nodes: Arc::new(StdMutex::new(Vec::new())),
            raft_lib_config,
            leadership_pinned: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };

        // Hold the slot through the election (the oversubscription-sensitive
        // window), then release it. Bounded so a cluster that intentionally does
        // not elect a leader still returns; the test proceeds exactly as before.
        if cluster
            .wait_for_leader(Duration::from_secs(10))
            .await
            .is_some()
        {
            // Only node 1 was initialized: the others report `Learner` (openraft's
            // state for an uninitialized node) until the leader's membership entry
            // reaches them. A test that picks "a follower" right after the election
            // could pick one that does not yet know it votes, and it would never
            // campaign (t_90757fd0). Every node must see itself as a voter first.
            cluster
                .wait_for_every_node_to_vote(Duration::from_secs(10))
                .await;
        }
        drop(slot);

        cluster
    }

    /// Wait until every bootstrap node's own metrics show it as a voter in a
    /// non-Learner state. Panics on timeout: a node that never learns its
    /// membership is a broken cluster, not a slow one.
    async fn wait_for_every_node_to_vote(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let pending: Vec<(u64, openraft::ServerState)> = self
                .nodes
                .iter()
                .filter_map(|n| {
                    let m = n.raft.metrics().borrow().clone();
                    let votes = m
                        .membership_config
                        .membership()
                        .voter_ids()
                        .any(|id| id == n.node_id)
                        && m.state != openraft::ServerState::Learner;
                    (!votes).then_some((n.node_id, m.state))
                })
                .collect();
            if pending.is_empty() {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "bootstrap nodes never learned they vote within {timeout:?}: {pending:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Spin up a new `TestNode` with the given `node_id`, register its
    /// dispatcher, and stash it in `extra_nodes` so it survives.  This
    /// is what `MembershipChanger::add_voter` needs in the harness:
    /// the leader's `add_learner` will start replicating to the new
    /// node_id immediately, so the dispatcher must be ready first.
    pub async fn add_pending_node(&self, node_id: u64) {
        let node = build_test_node(
            node_id,
            self.raft_lib_config.clone(),
            self.registry.clone(),
            false,
        )
        .await;
        if self
            .leadership_pinned
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            node.raft.runtime_config().elect(false);
        }
        self.extra_nodes
            .lock()
            .expect("extra_nodes lock")
            .push(node);
    }

    /// Whether the harness has a dispatcher registered for `node_id`.
    /// True for both bootstrap voters and any `add_pending_node`
    /// additions; false after `unregister_node`.
    pub fn is_registered(&self, node_id: u64) -> bool {
        self.registry.contains(node_id)
    }

    /// Construct an [`Arc<HarnessMembershipNetwork>`] backed by the
    /// shared registry — pass to `MembershipChanger::new`.
    pub fn membership_network(&self) -> Arc<HarnessMembershipNetwork> {
        Arc::new(HarnessMembershipNetwork {
            registry: self.registry.clone(),
        })
    }

    /// Snapshot view of every node — bootstrap voters plus
    /// `add_pending_node` additions.  Returned as raw pointers wrapped
    /// in a `NodeRefs` guard so callers cannot accidentally drop the
    /// extras lock guard.  Use exclusively as a short-lived iterator.
    pub fn nodes(&self) -> NodeRefs<'_> {
        let extras = self.extra_nodes.lock().expect("extra_nodes lock");
        NodeRefs {
            primary: &self.nodes,
            extras_guard: extras,
        }
    }

    pub fn node_ids(&self) -> Vec<u64> {
        self.nodes.iter().map(|n| n.node_id).collect()
    }

    /// Wait until any node reports a current_leader. Returns the leader's
    /// node_id, or `None` on timeout.
    pub async fn wait_for_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            for n in &self.nodes {
                if let Some(lid) = n.raft.metrics().borrow().current_leader {
                    return Some(lid);
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Like [`wait_for_leader`](Self::wait_for_leader) but **fails loud** when no
    /// leader is elected in time, naming the real precondition. Use this for the
    /// common "bring up the cluster, then test X" setup so a missed election is
    /// reported at its source — not as a confusing downstream `leader_node()`
    /// panic. Returns the leader's node id.
    ///
    /// With the harness concurrency slot (see `acquire_harness_slot`) bounding
    /// oversubscription, the 50/200–400 ms raft timers are serviced reliably, so
    /// a timeout here means election genuinely failed to converge — a real bug,
    /// not host load.
    pub async fn require_leader(&self, timeout: Duration) -> u64 {
        match self.wait_for_leader(timeout).await {
            Some(id) => id,
            None => panic!(
                "no leader elected within {timeout:?} — Raft election failed to converge \
                 (call require_leader before any leader-dependent step)"
            ),
        }
    }

    /// Wait until every bootstrap voter agrees on one leader, then stop tick-driven
    /// elections on every node so leadership changes only when a test changes it.
    /// Returns the leader's node id. Fails loud if the voters never agree.
    ///
    /// Use it in any test that runs membership changes (or any other leader-bound
    /// operation) on `leader_node()` and is not itself about elections: without it a
    /// missed heartbeat on a starved CPU starts an election between "find the leader"
    /// and "call it", and the call fails with `NotLeader`. Explicit leadership moves
    /// (a leader transfer, a removed leader) are unaffected. A test that needs a real
    /// failover calls [`Self::unpin_leadership`] first.
    ///
    /// Stopping ticks does not stop an election a follower had ALREADY started:
    /// its vote requests still depose the leader the voters just agreed on, and
    /// with ticks off nobody may campaign again, leaving the cluster leaderless
    /// (`NotLeader { leader_node_id: None }` on the next membership call). So after
    /// stopping ticks this waits out one maximum election timeout and requires a
    /// settled leader — every voter names it, in one term, and it reports itself
    /// Leader. If an in-flight election broke it, ticks are restored and it tries
    /// again, a bounded number of times.
    pub async fn pin_leadership(&self, timeout: Duration) -> u64 {
        const ATTEMPTS: usize = 5;
        for attempt in 1..=ATTEMPTS {
            let leader = self
                .wait_for_all_voters_leader(timeout)
                .await
                .expect("voters did not agree on a leader in time");
            self.leadership_pinned
                .store(true, std::sync::atomic::Ordering::SeqCst);
            for node in self.nodes().iter() {
                node.raft.runtime_config().elect(false);
            }
            // One maximum election timeout (election_timeout_max above) plus margin.
            tokio::time::sleep(Duration::from_millis(500)).await;
            if let Some(settled) = self.settled_leader_id() {
                return settled;
            }
            eprintln!(
                "pin_leadership: attempt {attempt}/{ATTEMPTS}: leader {leader} was deposed by an \
                 election already in flight when ticks stopped; restoring elections and retrying"
            );
            self.unpin_leadership();
        }
        panic!("pin_leadership: no settled leader after {ATTEMPTS} attempts")
    }

    /// The leader every voter names in one shared term, if that node also
    /// reports itself Leader; `None` while an election is unsettled.
    fn settled_leader_id(&self) -> Option<u64> {
        let leader = self.all_voters_leader_id()?;
        let terms: BTreeSet<u64> = self
            .nodes
            .iter()
            .map(|n| n.raft.metrics().borrow().current_term)
            .collect();
        // Bootstrap voters may agree on a leader added after bootstrap. Resolve
        // that node through the same full-node lookup used by membership tests.
        let leader_raft = self.raft_for_node_id(leader)?;
        let rx = leader_raft.metrics();
        let leader_metrics = rx.borrow();
        (terms.len() == 1
            && terms.contains(&leader_metrics.current_term)
            && leader_metrics.state == openraft::ServerState::Leader)
            .then_some(leader)
    }

    /// Undo [`Self::pin_leadership`]: tick-driven elections run again on every node.
    pub fn unpin_leadership(&self) {
        self.leadership_pinned
            .store(false, std::sync::atomic::Ordering::SeqCst);
        for node in self.nodes().iter() {
            node.raft.runtime_config().elect(true);
        }
    }

    /// Wait until a strict majority of bootstrap voters report the same
    /// current leader. This is stronger than `wait_for_leader`, which is
    /// useful for tests that assert election convergence rather than first
    /// leader discovery.
    pub async fn wait_for_majority_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(leader_id) = self.majority_leader_id() {
                return Some(leader_id);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Return a leader id only when a strict majority of bootstrap voters
    /// agree on it.
    pub fn majority_leader_id(&self) -> Option<u64> {
        let quorum = (self.nodes.len() / 2) + 1;
        let mut counts = BTreeMap::<u64, usize>::new();
        for n in &self.nodes {
            if let Some(leader_id) = n.raft.metrics().borrow().current_leader {
                let count = counts.entry(leader_id).or_insert(0);
                *count += 1;
                if *count >= quorum {
                    return Some(leader_id);
                }
            }
        }
        None
    }

    /// Wait until every bootstrap voter reports the same current leader.
    pub async fn wait_for_all_voters_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(leader_id) = self.all_voters_leader_id() {
                return Some(leader_id);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Return a leader id only when all bootstrap voters agree on it.
    pub fn all_voters_leader_id(&self) -> Option<u64> {
        let mut leader = None;
        for n in &self.nodes {
            let node_leader = n.raft.metrics().borrow().current_leader?;
            match leader {
                Some(existing) if existing != node_leader => return None,
                Some(_) => {}
                None => leader = Some(node_leader),
            }
        }
        leader
    }

    /// Locate the leader's `TestNode`. Panics if no leader is currently
    /// elected on any node — call `wait_for_leader` first.
    pub fn leader_node(&self) -> &TestNode {
        let leader_id = self
            .nodes
            .iter()
            .find_map(|n| n.raft.metrics().borrow().current_leader)
            .expect("no leader currently elected");
        self.nodes
            .iter()
            .find(|n| n.node_id == leader_id)
            .expect("leader node_id missing from cluster")
    }

    /// Return the leader's node_id without panicking if the leader
    /// lives in `extra_nodes`. Returns `None` while no leader is
    /// elected.
    pub fn current_leader_id(&self) -> Option<u64> {
        self.nodes
            .iter()
            .find_map(|n| n.raft.metrics().borrow().current_leader)
            .or_else(|| {
                self.extra_nodes
                    .lock()
                    .expect("extra_nodes lock")
                    .iter()
                    .find_map(|n| n.raft.metrics().borrow().current_leader)
            })
    }

    /// Register the actual worker, machine lifetime and committed log reader.
    pub async fn publish_controller_group(
        &self,
        node_id: u64,
        controller: &Arc<ferrosa_cluster::controller::ModeController>,
        dc_name: &str,
    ) {
        let (raft, observer, log_store) = {
            let nodes = self.nodes();
            let node = nodes
                .iter()
                .find(|node| node.node_id == node_id)
                .expect("harness voter");
            (
                Arc::clone(&node.raft),
                node.state_machine.clone(),
                Arc::clone(&node.log_store),
            )
        };
        let inner = observer.retained_inner();
        let publication = {
            let state_machine = inner.lock().await;
            controller.set_tracked_raft_for_dc(dc_name, raft, &state_machine, &log_store)
        };
        publication.await.expect("track physical harness worker");
    }

    /// Get the `Arc<FerrosRaft>` for an arbitrary node_id, searching
    /// both bootstrap and extra nodes. Useful when leadership has
    /// moved to a newly-added voter (W8.3).
    pub fn raft_for_node_id(&self, node_id: u64) -> Option<Arc<FerrosRaft>> {
        if let Some(n) = self.nodes.iter().find(|n| n.node_id == node_id) {
            return Some(n.raft.clone());
        }
        let extras = self.extra_nodes.lock().expect("extra_nodes lock");
        extras
            .iter()
            .find(|n| n.node_id == node_id)
            .map(|n| n.raft.clone())
    }

    /// Make the DDL path see `node_id` as lost (`true`) or back (`false`): what
    /// `PeerManager` reports once a peer is suspected or answers again. Raft
    /// traffic is cut separately ([`Self::isolate_by_node_id`]).
    pub fn set_lost(&self, node_id: u64, lost: bool) {
        self.registry.set_lost(node_id, lost);
    }

    /// `node_id`'s view of the other voters for the DDL path: a voter is
    /// reachable unless [`Self::set_lost`] lost it, and is asked directly
    /// whether its state machine has applied an index.
    pub fn voters_for(&self, node_id: u64) -> HarnessVoters {
        let mut rafts: Vec<(u64, Arc<FerrosRaft>)> = self
            .nodes
            .iter()
            .map(|n| (n.node_id, n.raft.clone()))
            .collect();
        rafts.extend(
            self.extra_nodes
                .lock()
                .expect("extra_nodes lock")
                .iter()
                .map(|n| (n.node_id, n.raft.clone())),
        );
        HarnessVoters {
            registry: self.registry.clone(),
            me: node_id,
            rafts,
            asks: Arc::new(tokio::sync::watch::channel(HashMap::new()).0),
            withheld: Arc::new(tokio::sync::watch::channel(BTreeSet::new()).0),
        }
    }

    /// Issue a `client_write` on the current leader.
    pub async fn propose_on_leader(
        &self,
        cmd: RaftCommand,
    ) -> Result<RaftResponse, ClientWriteError<u64, BasicNode>> {
        let leader = self.leader_node();
        match leader.raft.client_write(cmd).await {
            Ok(ClientWriteResponse { data, .. }) => Ok(data),
            Err(RaftError::APIError(api)) => Err(api),
            Err(e) => panic!("unexpected client_write error: {e:?}"),
        }
    }

    /// Sever outbound RPCs from `node_idx`, simulating a one-way isolation.
    pub fn partition(&self, node_idx: usize) {
        let id = self.nodes[node_idx].node_id;
        self.registry.isolate(id);
    }

    /// Isolate a node by `node_id`.  Works for both bootstrap voters
    /// and `add_pending_node` additions — useful when the test wants
    /// to partition a 4th node added post-bootstrap.
    pub fn isolate_by_node_id(&self, node_id: u64) {
        self.registry.isolate(node_id);
    }

    /// End [`Self::isolate_by_node_id`] for ONE node, leaving every other
    /// isolation in place. This is how a test makes a commit slow: isolate every
    /// follower, propose, then let one back in at the moment the commit should
    /// happen. openraft gives up on an append after `replication_lag_timeout`
    /// (500 ms here), so a delayed network would never deliver the entry at all;
    /// an isolation that ends does.
    pub fn rejoin_by_node_id(&self, node_id: u64) {
        self.registry.rejoin(node_id);
    }

    /// Make every (pre)vote request `node_id` sends fail, or let them through
    /// again. The node still accepts a leadership transfer, so this is how a
    /// test makes the transfer target's election fail on purpose.
    pub fn block_votes_from(&self, node_id: u64, blocked: bool) {
        self.registry.set_votes_blocked(node_id, blocked);
    }

    /// Fail every (pre)vote request `node_id` sends until a leadership transfer
    /// (TimeoutNow) reaches it. It cannot win an election on its own, only one
    /// a transfer hands it.
    pub fn block_votes_until_transferred_to(&self, node_id: u64) {
        self.registry.set_votes_blocked_until_timeout_now(node_id);
    }

    /// Deliver `node_id`'s (pre)vote requests but lose every reply, or stop
    /// losing them. The voters see (and may grant) its candidacy, deposing the
    /// leader, but the candidate itself never wins.
    pub fn lose_vote_replies_to(&self, node_id: u64, lost: bool) {
        self.registry.set_vote_replies_lost(node_id, lost);
    }

    /// How many leadership-transfer (TimeoutNow) directives reached `target`.
    pub fn timeout_now_delivered(&self, target: u64) -> usize {
        self.registry.timeout_now_delivered(target)
    }

    /// Wait for any listed target to receive TimeoutNow. One observer per
    /// cluster. Counts retain deliveries even when notifications coalesce.
    pub async fn wait_for_transfer_to(&self, targets: &[u64]) -> u64 {
        loop {
            if let Some(&target) = targets
                .iter()
                .find(|&&id| self.timeout_now_delivered(id) > 0)
            {
                return target;
            }
            self.registry.transfer_delivered.notified().await;
        }
    }

    /// Heal every recorded partition / isolation, and every vote block.
    pub fn heal(&self) {
        self.registry.heal_all();
    }

    /// Every snapshot transfer delivered so far, in order.
    pub fn snapshot_sends(&self) -> Vec<SnapshotSend> {
        self.registry.snapshot_sends()
    }

    /// Snapshot every node's openraft metrics for debugging.
    pub fn metrics_snapshot(&self) -> Vec<RaftMetrics<u64, BasicNode>> {
        self.nodes.iter().map(|n| n.metrics()).collect()
    }

    /// Drop all nodes, aborting their dispatchers and freeing their sled stores.
    pub async fn shutdown(self) {
        let TestCluster {
            nodes,
            registry,
            extra_nodes,
            ..
        } = self;
        let extras =
            std::mem::take(&mut *extra_nodes.lock().expect("extra_nodes lock at shutdown"));
        for n in nodes.into_iter().chain(extras) {
            registry.unregister(n.node_id);
            // openraft 0.9 has `Raft::shutdown` returning a Result; the harness
            // tolerates either Ok (normal) or Err (already shut down).
            let _ = n.raft.shutdown().await;
            n.dispatcher.abort();
            drop(n.dispatcher);
        }
    }
}

// ---------------------------------------------------------------------------
// build_test_node — wires log store, state machine, network, dispatcher.
// ---------------------------------------------------------------------------

/// A real storage engine for one harness node, rooted in `dir`.
fn open_node_engine(dir: &std::path::Path) -> Arc<StorageEngine> {
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};
    std::fs::create_dir_all(dir).expect("create engine dir");
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            log_dir: dir.to_path_buf(),
            checkpoint_dir: dir.to_path_buf(),
            archive: None,
            ..CommitLogConfig::default()
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4096,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        write_verify: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    let engine = Arc::new(StorageEngine::new(config, None).expect("open storage engine"));
    engine
        .register_system_tables()
        .expect("register system tables");
    engine
}

/// A schema registry for one harness node.
fn open_node_schema() -> ferrosa_schema::Schema {
    use ferrosa_schema::{
        AuthMethod, LogAuditSink, PasswordHasher, PasswordPolicy, RateLimitConfig, SchemaConfig,
    };
    let config = SchemaConfig {
        hasher: PasswordHasher::default(),
        password_policy: PasswordPolicy::permissive(),
        auth_method: AuthMethod::Password,
        rate_limit: RateLimitConfig::default(),
        audit_sink: Box::new(LogAuditSink),
        secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
        mode: ferrosa_schema::startup::DeploymentMode::Development,
    };
    ferrosa_schema::Schema::new(config).expect("schema registry")
}

async fn build_test_node(
    node_id: u64,
    config: Arc<RaftLibConfig>,
    registry: NodeRegistry,
    with_engine: bool,
) -> TestNode {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let log_path: PathBuf = tempdir.path().join(format!("raft-{node_id}"));
    std::fs::create_dir_all(&log_path).expect("create raft log dir");
    let mut log_store = SledLogStore::new(&log_path).expect("open sled log store");
    let log_store_for_node = Arc::new(log_store.get_log_reader().await);

    let (sm, engine) = if with_engine {
        let engine = open_node_engine(&tempdir.path().join(format!("engine-{node_id}")));
        let schema = Arc::new(open_node_schema());
        (
            FerrosStateMachine::with_side_effects(schema, Arc::clone(&engine)),
            Some(engine),
        )
    } else {
        (FerrosStateMachine::new(), None)
    };
    let state_machine = SharedStateMachine::new(sm);
    let state_machine_for_node = state_machine.observer();

    // Bound the inbound channel so a stalled node back-pressures
    // its peers rather than buffering unbounded RPC traffic.
    let (tx, mut rx) = mpsc::channel::<RpcEnvelope>(256);
    registry.register(node_id, tx);

    let factory = InProcessNetworkFactory::new(node_id, registry.clone());

    let raft = FerrosRaft::new(node_id, config, factory, log_store, state_machine)
        .await
        .expect("FerrosRaft::new");
    let raft = Arc::new(raft);

    // Spawn the dispatcher: forward inbound envelopes into Raft API methods.
    let dispatcher_raft = raft.clone();
    let dispatcher = tokio::spawn(async move {
        while let Some(env) = rx.recv().await {
            let raft = dispatcher_raft.clone();
            // Each request handled in a fresh task so a slow handler
            // never blocks the next inbound RPC.
            tokio::spawn(async move {
                match env {
                    RpcEnvelope::AppendEntries { rpc, reply } => {
                        match raft.append_entries(rpc).await {
                            Ok(resp) => {
                                let _ = reply.send(resp);
                            }
                            Err(e) => {
                                tracing::debug!(%e, "harness: append_entries handler error");
                            }
                        }
                    }
                    RpcEnvelope::Vote { rpc, reply } => match raft.vote(rpc).await {
                        Ok(resp) => {
                            let _ = reply.send(resp);
                        }
                        Err(e) => {
                            tracing::debug!(%e, "harness: vote handler error");
                        }
                    },
                    RpcEnvelope::InstallSnapshot { rpc, reply } => {
                        match raft.install_snapshot(rpc).await {
                            Ok(resp) => {
                                let _ = reply.send(resp);
                            }
                            Err(e) => {
                                tracing::debug!(%e, "harness: install_snapshot handler error");
                            }
                        }
                    }
                    RpcEnvelope::TimeoutNow { rpc, reply } => match raft.timeout_now(rpc).await {
                        Ok(resp) => {
                            let _ = reply.send(resp);
                        }
                        Err(e) => {
                            tracing::debug!(%e, "harness: timeout_now handler error");
                        }
                    },
                }
            });
        }
    });

    TestNode {
        node_id,
        raft,
        state_machine: state_machine_for_node,
        log_store: log_store_for_node,
        engine,
        dispatcher,
        _tempdir: tempdir,
        registry,
    }
}

// ---------------------------------------------------------------------------
// HarnessVoters — the DDL path's view of the other voters, in process.
// ---------------------------------------------------------------------------

/// See [`TestCluster::voters_for`].
pub struct HarnessVoters {
    registry: NodeRegistry,
    me: u64,
    rafts: Vec<(u64, Arc<FerrosRaft>)>,
    /// How often each voter was asked.
    asks: Arc<tokio::sync::watch::Sender<HashMap<u64, usize>>>,
    /// `(voter, index)` pairs the voter answers "not yet" for, whatever it has
    /// applied: a voter stuck on one DDL and not on the next.
    withheld: Arc<tokio::sync::watch::Sender<BTreeSet<(u64, u64)>>>,
}

impl HarnessVoters {
    /// Wait until `node_id` has been asked at least `n` times.
    pub async fn wait_for_asks(&self, node_id: u64, n: usize) {
        let mut rx = self.asks.subscribe();
        rx.wait_for(|asks| asks.get(&node_id).copied().unwrap_or(0) >= n)
            .await
            .expect("the sender lives as long as self");
    }

    /// `node_id` answers "not yet" for `index` until [`Self::release`].
    pub fn withhold(&self, node_id: u64, index: u64) {
        self.withheld.send_modify(|held| {
            held.insert((node_id, index));
        });
    }

    /// Undo [`Self::withhold`].
    pub fn release(&self, node_id: u64, index: u64) {
        self.withheld.send_modify(|held| {
            held.remove(&(node_id, index));
        });
    }
}

/// How long one in-process "have you applied it?" round lasts.
const HARNESS_ROUND: Duration = Duration::from_millis(500);

#[async_trait::async_trait]
impl ferrosa_cluster::raft::schema_applied::DdlVoters for HarnessVoters {
    fn subscribe(&self) -> ferrosa_cluster::raft::schema_applied::VoterEvents {
        ferrosa_cluster::raft::schema_applied::VoterEvents::new(
            self.registry.reach.0.subscribe(),
            None,
        )
    }

    async fn reachable(&self, node_id: u64) -> bool {
        self.registry.contains(node_id) && !self.registry.is_lost(node_id)
    }

    async fn ask(&self, node_id: u64, index: u64) -> ferrosa_cluster::raft::schema_applied::Round {
        use ferrosa_cluster::raft::schema_applied::Round;
        self.asks
            .send_modify(|asks| *asks.entry(node_id).or_insert(0) += 1);
        if self.registry.is_lost(node_id) || self.registry.is_partitioned(self.me, node_id) {
            return Round::Failed("cut off".to_string());
        }
        let Some((_, raft)) = self.rafts.iter().find(|(id, _)| *id == node_id) else {
            return Round::Failed(format!("node {node_id} is not in the harness"));
        };
        let mut withheld = self.withheld.subscribe();
        // Map the guard away before the next await: it is not Send.
        let released = tokio::time::timeout(
            HARNESS_ROUND,
            withheld.wait_for(|held| !held.contains(&(node_id, index))),
        )
        .await
        .is_ok();
        if !released {
            return Round::NotYet {
                applied: raft.metrics().borrow().last_applied.map_or(0, |l| l.index),
            };
        }
        match raft
            .wait(Some(HARNESS_ROUND))
            .applied_index_at_least(Some(index), "harness schema applied")
            .await
        {
            Ok(_) => Round::Applied,
            Err(_) => Round::NotYet {
                applied: raft.metrics().borrow().last_applied.map_or(0, |l| l.index),
            },
        }
    }
}

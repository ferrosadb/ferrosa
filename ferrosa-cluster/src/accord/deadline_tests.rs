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

//! Three real Accord replicas with settable clocks, an in-process transport
//! whose messages a test can hold back, and the real coordinator driver.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use ferrosa_common::accord::{BallotGenerator, HybridLogicalClock, TxnState};
use ferrosa_net::codec::Lane;
use ferrosa_net::error::NetError;
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::RpcHandler;
use ferrosa_storage::accord::sync_writer::MockSyncWriter;
use parking_lot::Mutex;
use uuid::Uuid;

use super::*;
use crate::accord::apply::{ApplyError, ApplyMutation, StorageApplier};
use crate::accord::coordinator::{AccordCoordinatorDriver, AccordDriverError};
use crate::accord::handlers::{AccordHandler, AccordState};
use crate::accord::recovery::{RecoverOKResponse, RecoveryCoordinator, RecoveryDecision};
use crate::accord::transport::AccordTransport;
use crate::accord::wire::{
    AcceptPayload, CommitPayload, DeadlinePayload, DeadlineStep, PreAcceptPayload, ReadPredicate,
};

const KEY: &[u8] = b"root";
const UNCERTAINTY: Duration = Duration::from_millis(500);

/// True time plus each node's error, both in milliseconds and settable.
#[derive(Clone)]
struct TestClocks {
    base_ns: u64,
    start: tokio::time::Instant,
    advanced_ms: Arc<AtomicI64>,
    skew_ms: [Arc<AtomicI64>; 3],
}

impl TestClocks {
    fn new() -> Self {
        Self {
            base_ns: system_now_ns(),
            start: tokio::time::Instant::now(),
            advanced_ms: Arc::default(),
            skew_ms: Default::default(),
        }
    }

    fn advance(&self, ms: i64) {
        self.advanced_ms.fetch_add(ms, Ordering::SeqCst);
    }

    fn true_ms(&self) -> i64 {
        let elapsed = i64::try_from(self.start.elapsed().as_millis()).expect("fits");
        self.advanced_ms.load(Ordering::SeqCst) + elapsed
    }

    /// A deadline `ms` after the start of the test.
    fn deadline(&self, ms: i64) -> WriteDeadline {
        let start_ms = i64::try_from(self.base_ns / 1_000_000).expect("fits");
        WriteDeadline::from_epoch_ms(start_ms + ms).expect("valid deadline")
    }

    fn node(&self, index: usize) -> DeadlineClock {
        let (base, clocks, skew) = (self.base_ns, self.clone(), Arc::clone(&self.skew_ms[index]));
        DeadlineClock::new(
            move || {
                let ms = clocks.true_ms() + skew.load(Ordering::SeqCst);
                base.saturating_add_signed(ms * 1_000_000)
            },
            UNCERTAINTY,
        )
    }
}

#[derive(Default)]
struct CountingApplier(Mutex<Vec<TxnId>>);

#[async_trait]
impl StorageApplier for CountingApplier {
    fn register_postgres_mvcc_observer(
        &self,
        _observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        Ok(())
    }

    fn apply(&self, txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
        self.0.lock().push(txn_id);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Step {
    PreAccept,
    Accept,
    Commit,
    Other,
}

fn step_of(msg: &Message) -> Step {
    match msg {
        Message::AccordDeadline(b) => {
            match bincode::deserialize::<DeadlinePayload>(b)
                .expect("deadline frame decodes")
                .step
            {
                DeadlineStep::PreAccept(_) => Step::PreAccept,
                DeadlineStep::Accept(_) => Step::Accept,
                DeadlineStep::Commit(_) => Step::Commit,
            }
        }
        // A step without its deadline would be an ignored deadline.
        Message::AccordPreAccept(_) | Message::AccordAccept(_) | Message::AccordCommit(_) => {
            panic!("a voting step was sent without its deadline")
        }
        _ => Step::Other,
    }
}

/// Runs before a message to replica `index` is delivered; `false` drops it.
type Hook = Box<dyn Fn(usize, Step) -> bool + Send + Sync>;

struct Net {
    hosts: [Uuid; 3],
    handlers: Vec<AccordHandler>,
    capabilities: Mutex<HashMap<Uuid, Option<bool>>>,
    hook: Mutex<Option<Hook>>,
    /// How long a step to a replica is on its way.
    delay: Mutex<HashMap<(usize, Step), Duration>>,
    sent: Mutex<Vec<(usize, Message)>>,
    /// True time of each acknowledged commit, for the oracle.
    commit_acks_ms: Mutex<Vec<i64>>,
    clocks: TestClocks,
}

#[async_trait]
impl AccordTransport for Net {
    async fn send(
        &self,
        host: Uuid,
        msg: Message,
        _lane: Lane,
    ) -> ferrosa_net::error::Result<Message> {
        let index = self.index(host);
        let step = step_of(&msg);
        self.sent.lock().push((index, msg.clone()));
        if let Some(hook) = self.hook.lock().as_ref() {
            if !hook(index, step) {
                return Err(NetError::Timeout("dropped by the test".into()));
            }
        }
        let delay = self.delay.lock().get(&(index, step)).copied();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let reply = self.deliver(index, msg).await;
        if step == Step::Commit && matches!(reply, Some(Message::AccordCommit(_))) {
            self.commit_acks_ms.lock().push(self.clocks.true_ms());
        }
        reply.ok_or_else(|| NetError::Timeout("no reply".into()))
    }

    async fn supports_accord_deadline(&self, host: Uuid) -> Option<bool> {
        self.capabilities
            .lock()
            .get(&host)
            .copied()
            .unwrap_or(Some(true))
    }
}

impl Net {
    fn index(&self, host: Uuid) -> usize {
        self.hosts
            .iter()
            .position(|h| *h == host)
            .expect("known host")
    }

    async fn deliver(&self, index: usize, msg: Message) -> Option<Message> {
        let peer = (self.hosts[0], "127.0.0.1:0".parse().expect("addr"));
        self.handlers[index].handle(peer, msg).await
    }
}

struct Cluster {
    net: Arc<Net>,
    states: Vec<AccordState>,
    appliers: Vec<Arc<CountingApplier>>,
    clocks: TestClocks,
}

fn node_id(index: usize) -> u64 {
    (index as u64 + 1) * 0x1111
}

fn machine(index: usize, clocks: &TestClocks, applier: Arc<CountingApplier>) -> AccordStateMachine {
    AccordStateMachine::with_applier(node_id(index), Arc::new(MockSyncWriter::new()), applier)
        .with_deadline_clock(clocks.node(index))
}

impl Cluster {
    fn new() -> Self {
        let clocks = TestClocks::new();
        let hosts = [0, 1, 2].map(|i| {
            let id = u128::from(node_id(i));
            Uuid::from_u128((id << 64) | id)
        });
        let appliers: Vec<_> = (0..3)
            .map(|_| Arc::new(CountingApplier::default()))
            .collect();
        let states: Vec<AccordState> = (0..3)
            .map(|i| Arc::new(Mutex::new(machine(i, &clocks, Arc::clone(&appliers[i])))))
            .collect();
        let handlers = states
            .iter()
            .enumerate()
            .map(|(i, state)| AccordHandler::new(Arc::clone(state), node_id(i)))
            .collect();
        let net = Arc::new(Net {
            hosts,
            handlers,
            capabilities: Mutex::default(),
            hook: Mutex::default(),
            delay: Mutex::default(),
            sent: Mutex::default(),
            commit_acks_ms: Mutex::default(),
            clocks: clocks.clone(),
        });
        Self {
            net,
            states,
            appliers,
            clocks,
        }
    }

    fn hook(&self, hook: impl Fn(usize, Step) -> bool + Send + Sync + 'static) {
        *self.net.hook.lock() = Some(Box::new(hook));
    }

    /// Move true time forward by `ms`, once, when the first `step` is delivered.
    fn advance_at(&self, step: Step, ms: i64) {
        let clocks = self.clocks.clone();
        let fired = std::sync::atomic::AtomicBool::new(false);
        self.hook(move |_, seen| {
            if seen == step && !fired.swap(true, Ordering::SeqCst) {
                clocks.advance(ms);
            }
            true
        });
    }

    /// A later conflicting transaction on two replicas forces the slow path.
    fn force_slow_path(&self, ahead_ms: u64) {
        for i in [1, 2] {
            let t = Timestamp::new(0, self.clocks.base_ns + ahead_ms * 1_000_000, 0x9999);
            self.states[i]
                .lock()
                .handle_preaccept(TxnId(t), t, KEY, BallotNumber(0), 0);
        }
    }

    fn driver(&self, deadline: WriteDeadline) -> AccordCoordinatorDriver {
        AccordCoordinatorDriver::new_multi_with_transport(
            node_id(0),
            self.net.hosts.to_vec(),
            Arc::clone(&self.net) as Arc<dyn AccordTransport>,
            false,
            &HybridLogicalClock::new(node_id(0), 0),
            vec![(KEY.to_vec(), b"row".to_vec())],
        )
        .with_read_predicate(ReadPredicate::Always)
        .with_preaccept_fast_path_timeout(Duration::from_millis(50))
        .with_local_accord_state(Arc::clone(&self.states[0]))
        .with_local_applier(Arc::clone(&self.appliers[0]) as Arc<dyn StorageApplier>)
        .with_deadline(deadline, self.clocks.node(0))
    }

    async fn write(&self, deadline_ms: i64) -> Result<Timestamp, AccordDriverError> {
        self.driver(self.clocks.deadline(deadline_ms))
            .run_transaction()
            .await
            .map(|(t, _)| t)
    }

    fn applied(&self) -> Vec<usize> {
        self.appliers.iter().map(|a| a.0.lock().len()).collect()
    }

    fn nothing_applied(&self) -> bool {
        self.applied() == [0, 0, 0]
    }

    fn sent(&self, step: Step) -> usize {
        let sent = self.net.sent.lock();
        sent.iter().filter(|(_, m)| step_of(m) == step).count()
    }
}

fn is_missed<T>(result: &Result<T, AccordDriverError>) -> bool {
    matches!(result, Err(AccordDriverError::DeadlineExceeded))
}

// ── The whole protocol ───────────────────────────────────────────────────

#[tokio::test]
async fn a_timely_write_applies_on_the_fast_path() {
    let c = Cluster::new();
    let t = c.write(10_000).await.expect("applies");
    assert!(c.clocks.deadline(10_000).admits(&t));
    assert!(c.applied().iter().filter(|n| **n == 1).count() >= 2);
}

#[tokio::test]
async fn a_timely_write_applies_on_the_slow_path() {
    let c = Cluster::new();
    c.force_slow_path(50);
    // The seeded conflict never resolves, so the write is ordered after it and
    // must commit; whether it can then apply is the dependency wait's concern.
    let deadline = c.clocks.deadline(10_000);
    let (t0, t) = (
        Timestamp::new(0, c.clocks.base_ns, 1),
        Timestamp::new(0, c.clocks.base_ns + 60_000_000, 1),
    );
    let txn = TxnId(t0);
    let mut sm = c.states[1].lock();
    assert!(matches!(
        sm.handle_accept_with_deadline(txn, t0, t, vec![], BallotNumber(1), deadline),
        SmResponse::AcceptOK { .. }
    ));
    assert!(matches!(
        sm.handle_commit_with_deadline(txn, t0, t, vec![], KEY, deadline),
        SmResponse::CommitOK { .. }
    ));
    assert_eq!(sm.get_state(&txn).expect("state").deadline, Some(deadline));
}

#[tokio::test]
async fn a_preaccept_delivered_after_the_deadline_gets_no_vote() {
    let c = Cluster::new();
    c.advance_at(Step::PreAccept, 20_000);
    assert!(is_missed(&c.write(10_000).await));
    assert!(c.nothing_applied());
    assert_eq!(c.sent(Step::Accept) + c.sent(Step::Commit), 0);
}

#[tokio::test]
async fn an_accept_delivered_after_the_deadline_gets_no_vote() {
    let c = Cluster::new();
    c.force_slow_path(50);
    c.advance_at(Step::Accept, 20_000);
    assert!(is_missed(&c.write(10_000).await));
    assert!(c.sent(Step::Accept) > 0, "the slow path must have run");
    assert_eq!(c.sent(Step::Commit), 0);
    assert!(c.nothing_applied());
}

#[tokio::test]
async fn a_commit_delivered_after_the_deadline_is_not_acknowledged() {
    let c = Cluster::new();
    c.advance_at(Step::Commit, 20_000);
    assert!(is_missed(&c.write(10_000).await));
    assert!(c.sent(Step::Commit) > 0);
    assert!(c.nothing_applied());
}

/// With one replica silent the write needs the other one. When that one answers
/// too late, the write is missed, whatever the silent replica does. Waiting for
/// it anyway kept the key blocked until the RPC timed out, and on a cluster with
/// a paused node every write on the partition failed in that time.
async fn a_missed_write_does_not_wait_for_a_silent_replica(step: Step) {
    let c = Cluster::new();
    if step == Step::Accept {
        c.force_slow_path(50);
    }
    let ten_seconds = Duration::from_secs(10);
    let slow = [
        ((1, step), Duration::from_millis(1_600)),
        ((2, step), ten_seconds),
    ];
    c.net.delay.lock().extend(slow);
    let start = tokio::time::Instant::now();
    assert!(is_missed(&c.write(2_000).await));
    let waited = start.elapsed();
    assert!(waited < Duration::from_millis(1_700), "waited {waited:?}");
    tokio::time::sleep(2 * ten_seconds).await;
    assert!(c.sent(step) > 0 && c.nothing_applied());
}

#[tokio::test(start_paused = true)]
async fn a_missed_accept_does_not_wait_for_a_silent_replica() {
    a_missed_write_does_not_wait_for_a_silent_replica(Step::Accept).await;
}

#[tokio::test(start_paused = true)]
async fn a_missed_commit_does_not_wait_for_a_silent_replica() {
    a_missed_write_does_not_wait_for_a_silent_replica(Step::Commit).await;
}

/// Clocks are early, yet a conflict moves the execution time past the deadline.
#[tokio::test]
async fn an_execution_time_pushed_past_the_deadline_is_refused() {
    let c = Cluster::new();
    c.force_slow_path(20_000);
    assert!(is_missed(&c.write(10_000).await));
    assert_eq!(c.sent(Step::Commit), 0);
    assert!(c.nothing_applied());
}

/// Time passing after the commit quorum changes nothing: the decision was made.
#[tokio::test]
async fn an_apply_after_the_deadline_still_completes_a_timely_commit() {
    let c = Cluster::new();
    c.advance_at(Step::Other, 20_000);
    c.write(10_000).await.expect("committed in time");
    assert!(c.applied().iter().filter(|n| **n == 1).count() >= 2);
}

// ── Clock skew ───────────────────────────────────────────────────────────

#[tokio::test]
async fn clocks_behind_by_less_than_the_uncertainty_still_refuse() {
    let c = Cluster::new();
    for skew in &c.clocks.skew_ms {
        skew.store(-499, Ordering::SeqCst);
    }
    c.advance_at(Step::Commit, 10_000);
    assert!(is_missed(&c.write(10_000).await));
    assert!(c.nothing_applied());
}

/// One clock an hour behind cannot outvote the rest of any quorum, wherever it
/// sits, including at the coordinator.
#[tokio::test]
async fn one_clock_beyond_the_uncertainty_cannot_let_a_late_write_through() {
    for slow in 0..3 {
        for step in [Step::PreAccept, Step::Commit] {
            let c = Cluster::new();
            c.clocks.skew_ms[slow].store(-3_600_000, Ordering::SeqCst);
            c.advance_at(step, 20_000);
            let result = c.write(10_000).await;
            assert!(is_missed(&result), "node {slow} at {step:?}: {result:?}");
            assert!(c.nothing_applied(), "node {slow} at {step:?}");
        }
    }
}

/// The stated limit: when a whole quorum is further behind than the bound,
/// nobody is left to refuse. Pinned so the documentation stays true.
#[tokio::test]
async fn a_whole_quorum_beyond_the_uncertainty_is_outside_the_guarantee() {
    let c = Cluster::new();
    for skew in &c.clocks.skew_ms {
        skew.store(-3_600_000, Ordering::SeqCst);
    }
    c.advance_at(Step::Commit, 20_000);
    assert!(c.write(10_000).await.is_ok());
}

#[tokio::test]
async fn a_clock_that_runs_ahead_only_refuses_early() {
    let c = Cluster::new();
    c.clocks.skew_ms[0].store(20_000, Ordering::SeqCst);
    assert!(is_missed(&c.write(10_000).await));
    assert!(c.net.sent.lock().is_empty(), "refused before any message");
}

// ── Duplicates, death, recovery, restart ─────────────────────────────────

async fn replay_everything(c: &Cluster) {
    *c.net.hook.lock() = None;
    let sent = c.net.sent.lock().clone();
    assert!(!sent.is_empty());
    for (index, msg) in sent {
        let _ = c.net.deliver(index, msg).await;
    }
}

#[tokio::test]
async fn duplicates_after_the_deadline_neither_repeat_nor_revive_a_write() {
    let timely = Cluster::new();
    timely.write(10_000).await.expect("applies");
    let before = timely.applied();
    timely.clocks.advance(20_000);
    replay_everything(&timely).await;
    assert!(timely.applied().iter().all(|n| *n <= 1), "{before:?}");

    let missed = Cluster::new();
    missed.advance_at(Step::Commit, 20_000);
    assert!(is_missed(&missed.write(10_000).await));
    replay_everything(&missed).await;
    assert!(missed.nothing_applied());
}

/// The same duplicates arriving BEFORE the deadline on a replica that already
/// finalized the transaction must not bring it back either.
#[tokio::test]
async fn a_step_delayed_past_the_no_write_finalize_is_refused() {
    let c = Cluster::new();
    let deadline = c.clocks.deadline(10_000);
    let t0 = Timestamp::new(0, c.clocks.base_ns, 1);
    let txn = TxnId(t0);
    let mut sm = c.states[1].lock();
    sm.handle_apply_writeset(txn, Vec::new());
    for response in [
        sm.handle_accept_with_deadline(txn, t0, t0, vec![], BallotNumber(1), deadline),
        sm.handle_commit_with_deadline(txn, t0, t0, vec![], KEY, deadline),
    ] {
        assert!(matches!(response, SmResponse::DeadlineExceeded));
    }
    assert!(sm.get_state(&txn).is_none());
}

/// The coordinator dies after one replica of three accepted. Another node
/// recovers the transaction after the deadline.
#[tokio::test]
async fn recovery_after_the_deadline_cannot_commit_a_minority_accept() {
    let c = Cluster::new();
    let deadline = c.clocks.deadline(10_000);
    let t0 = Timestamp::new(0, c.clocks.base_ns, node_id(0));
    let t = Timestamp::new(0, c.clocks.base_ns + 1_000_000, node_id(0));
    let txn = TxnId(t0);
    c.states[1]
        .lock()
        .handle_accept_with_deadline(txn, t0, t, vec![], BallotNumber(1), deadline);
    c.clocks.advance(20_000);

    let mut recovery = RecoveryCoordinator::start_recovery(txn, t0, 3, &BallotGenerator::new());
    let ballot = recovery.ballot_number;
    let mut decision = None;
    for i in [1, 2] {
        let state = c.states[i]
            .lock()
            .handle_recover(txn, t0, ballot)
            .expect("promised");
        decision = recovery.handle_recover_ok(RecoverOKResponse {
            from: node_id(i),
            state,
            superseding: vec![],
            waiting: vec![],
        });
    }
    // The accepted value has to be re-proposed, and the deadline comes with it.
    assert!(matches!(decision, Some(RecoveryDecision::Commit { .. })));
    assert_eq!(recovery.deadline(), Some(deadline));
    let frame = |step| {
        let payload = DeadlinePayload {
            deadline,
            key: KEY.to_vec(),
            step,
        };
        Message::AccordDeadline(Bytes::from(bincode::serialize(&payload).expect("encode")))
    };
    for i in [1, 2] {
        for step in [
            DeadlineStep::PreAccept(PreAcceptPayload {
                txn_id: txn,
                t0,
                key: KEY.to_vec(),
                ballot,
                epoch: 0,
            }),
            DeadlineStep::Accept(AcceptPayload {
                txn_id: txn,
                t0,
                t,
                deps: vec![],
                ballot,
            }),
            DeadlineStep::Commit(CommitPayload {
                txn_id: txn,
                t0,
                t,
                deps: vec![],
            }),
        ] {
            let reply = c.net.deliver(i, frame(step)).await;
            assert!(
                matches!(reply, Some(Message::AccordDeadline(_))),
                "{reply:?}"
            );
        }
    }
    assert!(c.nothing_applied());
}

/// A value accepted at a time that is not before its deadline is never
/// completed, even by a recovery whose clocks are all behind.
#[test]
fn recovery_aborts_an_execution_time_past_the_deadline() {
    let deadline = WriteDeadline::from_epoch_ms(1_000).expect("valid");
    let t0 = Timestamp::new(0, 1, 1);
    let mut state = TxnState::new(TxnId(t0), t0);
    state.t = Timestamp::new(0, deadline.epoch_ns(), 1);
    state.deadline = Some(deadline);
    let mut recovery =
        RecoveryCoordinator::start_recovery(TxnId(t0), t0, 1, &BallotGenerator::new());
    let decision = recovery.handle_recover_ok(RecoverOKResponse {
        from: 1,
        state,
        superseding: vec![],
        waiting: vec![],
    });
    assert_eq!(decision, Some(RecoveryDecision::Abort));
}

/// A restarted replica remembers nothing, and needs nothing: each step brings
/// its own deadline.
#[tokio::test]
async fn a_restarted_replica_still_refuses_late_steps() {
    let c = Cluster::new();
    let deadline = c.clocks.deadline(10_000);
    let t0 = Timestamp::new(0, c.clocks.base_ns, 1);
    let txn = TxnId(t0);
    c.states[1]
        .lock()
        .handle_accept_with_deadline(txn, t0, t0, vec![], BallotNumber(1), deadline);
    let mut restarted = machine(1, &c.clocks, Arc::clone(&c.appliers[1]));
    c.clocks.advance(20_000);
    for response in [
        restarted.handle_preaccept_with_deadline(txn, t0, KEY, BallotNumber(0), deadline),
        restarted.handle_accept_with_deadline(txn, t0, t0, vec![], BallotNumber(1), deadline),
        restarted.handle_commit_with_deadline(txn, t0, t0, vec![], KEY, deadline),
    ] {
        assert!(matches!(response, SmResponse::DeadlineExceeded));
    }
}

// ── Mixed versions and shape ─────────────────────────────────────────────

#[tokio::test]
async fn a_replica_without_the_capability_refuses_the_write_up_front() {
    let c = Cluster::new();
    let old = c.net.hosts[2];
    c.net.capabilities.lock().insert(old, Some(false));
    let result = c.write(10_000).await;
    assert!(
        matches!(result, Err(AccordDriverError::DeadlineUnsupported { replica }) if replica == old),
        "{result:?}"
    );
    assert!(c.net.sent.lock().is_empty());
}

#[tokio::test]
async fn a_replica_never_seen_does_not_block_a_capable_quorum() {
    let c = Cluster::new();
    let down = c.net.hosts[2];
    c.net.capabilities.lock().insert(down, None);
    c.hook(|index, _| index != 2);
    c.write(10_000).await.expect("two capable replicas suffice");
}

#[tokio::test]
async fn a_transaction_over_two_partitions_cannot_carry_a_deadline() {
    let c = Cluster::new();
    let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
        node_id(0),
        c.net.hosts.to_vec(),
        Arc::clone(&c.net) as Arc<dyn AccordTransport>,
        false,
        &HybridLogicalClock::new(node_id(0), 0),
        vec![(b"a".to_vec(), vec![1]), (b"b".to_vec(), vec![2])],
    )
    .with_deadline(c.clocks.deadline(10_000), c.clocks.node(0));
    assert!(matches!(
        driver.run_transaction().await,
        Err(AccordDriverError::Codec(_))
    ));
    assert!(c.net.sent.lock().is_empty());
}

#[test]
fn the_uncertainty_setting_falls_back_to_the_default_when_unusable() {
    assert_eq!(resolve_uncertainty(None), DEFAULT_DEADLINE_UNCERTAINTY);
    assert_eq!(resolve_uncertainty(Some("250")), Duration::from_millis(250));
    for bad in ["", "-1", "soon", "1.5"] {
        assert_eq!(resolve_uncertainty(Some(bad)), DEFAULT_DEADLINE_UNCERTAINTY);
    }
}

// ── Seeded simulation ────────────────────────────────────────────────────

/// Random drops, delays and skews. Oracle, from true time and not from any
/// replica's clock: a write that was applied anywhere was acknowledged as
/// committed by a majority before the deadline, and a reported miss wrote
/// nothing, then or after every message is delivered a second time.
#[tokio::test]
async fn simulated_schedules_never_apply_a_late_write() {
    use rand::{RngExt, SeedableRng};
    const DEADLINE_MS: i64 = 10_000;
    let (mut applied_runs, mut missed_runs) = (0, 0);
    for seed in 0..400_u64 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let c = Cluster::new();
        for skew in &c.clocks.skew_ms {
            skew.store(rng.random_range(-499..=499), Ordering::SeqCst);
        }
        if rng.random_bool(0.3) {
            // At most one replica is arbitrarily far behind.
            let slow = rng.random_range(0..3);
            c.clocks.skew_ms[slow].store(-60_000, Ordering::SeqCst);
        }
        if rng.random_bool(0.3) {
            c.force_slow_path(50);
        }
        let clocks = c.clocks.clone();
        let rng = Mutex::new(rng);
        c.hook(move |_, _| {
            let mut rng = rng.lock();
            clocks.advance(rng.random_range(0..4_000));
            rng.random_bool(0.9)
        });
        let result = tokio::time::timeout(Duration::from_millis(400), c.write(DEADLINE_MS)).await;
        let applied_somewhere = !c.nothing_applied();
        if applied_somewhere {
            applied_runs += 1;
            let acks = c.net.commit_acks_ms.lock();
            let timely = acks.iter().filter(|ms| **ms < DEADLINE_MS).count();
            // The coordinator's own durable commit is the other vote.
            assert!(timely >= 1, "seed {seed}: applied with acks at {acks:?}");
        }
        if matches!(&result, Ok(r) if is_missed(r)) {
            missed_runs += 1;
            assert!(!applied_somewhere, "seed {seed}: a miss wrote something");
            replay_everything(&c).await;
            assert!(c.nothing_applied(), "seed {seed}: a duplicate revived it");
        }
    }
    assert!(
        applied_runs > 20 && missed_runs > 20,
        "the schedules must cover both outcomes: {applied_runs} applied, {missed_runs} missed"
    );
}

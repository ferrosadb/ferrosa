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

//! Memory a replica holds while one transaction never applies (t_243e5110).
//!
//! Drives the production replica path — `AccordHandler::handle` with the
//! PreAcceptV2, Commit and ApplyV2 frames a coordinator sends — against the
//! production state machine, storage engine and protocol log. The first
//! transaction is committed and its Apply is never delivered; every later one is
//! behind it on the same key. Once every handler call has returned, a counting
//! global allocator says how many bytes the backlog holds.
//!
//! The claim is the LAW, not a size: memory must grow in line with the backlog.
//!
//! Correctness: positive control is the end of each run — the missing Apply is
//! delivered and every parked transaction must then apply, so the measured state
//! was a real backlog and not a refused one.
//! Last revised: 2026-12-17
//! Last changed: bound set from the measured figures.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use ferrosa_cluster::accord::handlers::{AccordHandler, AccordState};
use ferrosa_cluster::accord::state_machine::build_accord_state_machine;
use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId, TxnPhase};
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, Token};
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::RpcHandler;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::accord::sync_writer::FileSyncWriter;
use ferrosa_storage::{Mutation, StorageEngine, StorageEngineConfig};

static LIVE: AtomicI64 = AtomicI64::new(0);

struct Counting;

// SAFETY: every call is forwarded unchanged to the system allocator; the
// counter is the only addition.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc(layout);
        if !p.is_null() {
            LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        System.dealloc(p, layout);
        LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

// Byte-for-byte mirrors of the crate-private frames in `accord/wire.rs`. The
// replica decodes them with its own types, so a drift fails the decode and the
// `expect`s below.
#[derive(serde::Serialize)]
struct PreAcceptV2 {
    txn_id: TxnId,
    t0: Timestamp,
    keys: Vec<Vec<u8>>,
    ballot: BallotNumber,
    epoch: u64,
    snapshot_ts: Option<Timestamp>,
}
#[derive(serde::Deserialize)]
struct PreAcceptOk {
    _from: u64,
    t: Timestamp,
    deps: Vec<TxnId>,
    _snapshot_stale: bool,
}
#[derive(serde::Serialize)]
struct Commit {
    txn_id: TxnId,
    t0: Timestamp,
    t: Timestamp,
    deps: Vec<TxnId>,
}
#[derive(serde::Serialize)]
struct Write {
    key: Vec<u8>,
    mutation: Vec<u8>,
}
#[derive(serde::Serialize)]
struct ApplyV2 {
    txn_id: TxnId,
    writes: Vec<Write>,
}

const KS: &str = "stall_ks";
const TABLE: &str = "stall_table";
const ROW_BYTES: usize = 1024;

fn frame<T: serde::Serialize>(payload: &T) -> Bytes {
    Bytes::from(bincode::serialize(payload).expect("encode frame"))
}

fn schema() -> TableSchema {
    TableSchema {
        keyspace: KS.to_string(),
        table: TABLE.to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "ck".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

/// One encoded row write, as the coordinator puts it in an Apply.
fn mutation(key: &[u8], row: usize) -> Vec<u8> {
    let ts = 1_000 + row as i64;
    let row = Row {
        clustering: (row as u32).to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(vec![b'x'; ROW_BYTES], ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    };
    let key = DecoratedKey {
        token: Token(1),
        key: PartitionKey::new(key.to_vec()),
    };
    let m = Mutation::new(KS.into(), TABLE.into(), key, vec![Arc::new(row)], ts);
    let mut buf = vec![0u8; m.serialized_size()];
    m.serialize_into(&mut buf);
    buf
}

struct Replica {
    handler: Arc<AccordHandler>,
    state: AccordState,
    _dir: tempfile::TempDir,
}

impl Replica {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut config = StorageEngineConfig::test_config(dir.path());
        config.commit_log.segment_size = 32 * 1024 * 1024;
        let engine = Arc::new(StorageEngine::new(config, None).expect("engine"));
        engine.register_table(schema()).expect("table");
        let log = Arc::new(FileSyncWriter::new(dir.path().join("protocol.log")));
        let sm = build_accord_state_machine(1, log, engine, None);
        let state: AccordState = Arc::new(parking_lot::Mutex::new(sm));
        Self {
            handler: Arc::new(AccordHandler::new(state.clone(), 1)),
            state,
            _dir: dir,
        }
    }

    async fn send(&self, msg: Message) -> Option<Message> {
        let peer = (
            uuid::Uuid::from_u128(2),
            "127.0.0.1:0".parse().expect("address"),
        );
        self.handler.handle(peer, msg).await
    }

    /// PreAccept, then Commit with the dependencies the vote named.
    async fn order(&self, txn_id: TxnId, keys: Vec<Vec<u8>>) {
        let t0 = txn_id.0;
        let reply = self
            .send(Message::AccordPreAcceptV2(frame(&PreAcceptV2 {
                txn_id,
                t0,
                keys,
                ballot: BallotNumber(0),
                epoch: 0,
                snapshot_ts: None,
            })))
            .await;
        let Some(Message::AccordPreAcceptOK(body)) = reply else {
            panic!("PreAccept got no vote");
        };
        let ok: PreAcceptOk = bincode::deserialize(&body).expect("vote");
        let commit = Commit {
            txn_id,
            t0,
            t: ok.t,
            deps: ok.deps,
        };
        let reply = self.send(Message::AccordCommit(frame(&commit))).await;
        assert!(
            matches!(reply, Some(Message::AccordCommit(_))),
            "commit not acknowledged"
        );
    }

    async fn apply(&self, txn_id: TxnId, keys: &[Vec<u8>], row: usize) -> bool {
        let writes = keys
            .iter()
            .map(|k| Write {
                key: k.clone(),
                mutation: mutation(k, row),
            })
            .collect();
        let msg = Message::AccordApplyV2(frame(&ApplyV2 { txn_id, writes }));
        matches!(self.send(msg).await, Some(Message::AccordApplyOK(_)))
    }

    fn applied(&self, ids: &[TxnId]) -> usize {
        let sm = self.state.lock();
        ids.iter()
            .filter(|id| {
                sm.get_state(id)
                    .is_some_and(|s| s.phase == TxnPhase::Applied)
            })
            .count()
    }
}

fn txn(i: usize) -> TxnId {
    TxnId(Timestamp {
        epoch: 0,
        time: 1_797_000_000_000_000_000 + i as u64 * 1_000,
        seq: 0,
        node: 7,
    })
}

struct Measured {
    after_commit: i64,
    after_parking: i64,
}

/// `n` transactions on one key, all behind one whose Apply never arrives.
async fn stall(n: usize) -> Measured {
    let replica = Arc::new(Replica::new());
    let key = b"key-0".to_vec();
    let ids: Vec<TxnId> = (0..=n).map(txn).collect();
    let before = LIVE.load(Ordering::SeqCst);
    for id in &ids {
        replica.order(*id, vec![key.clone()]).await;
    }
    let after_commit = LIVE.load(Ordering::SeqCst) - before;

    let mut calls = tokio::task::JoinSet::new();
    for (row, id) in ids.iter().copied().enumerate().skip(1) {
        let (replica, key) = (Arc::clone(&replica), key.clone());
        calls.spawn(async move { replica.apply(id, &[key], row).await });
    }
    while let Some(acked) = calls.join_next().await {
        assert!(
            !acked.expect("apply call"),
            "a parked Apply was acknowledged"
        );
    }
    drop(calls);
    let after_parking = LIVE.load(Ordering::SeqCst) - before;
    assert_eq!(
        replica.applied(&ids),
        0,
        "nothing may apply past the missing one"
    );

    // Positive control: what was measured is a backlog the late Apply releases
    // in full, not write-sets the replica refused or dropped.
    assert!(
        replica.apply(ids[0], &[key], 0).await,
        "the late Apply is taken"
    );
    assert_eq!(
        replica.applied(&ids),
        n + 1,
        "the backlog must apply in full"
    );
    Measured {
        after_commit,
        after_parking,
    }
}

/// The median growth of `bytes` from each size to the next.
fn median_ratio(bytes: &[f64]) -> f64 {
    let mut ratios: Vec<f64> = bytes.windows(2).map(|w| w[1] / w[0]).collect();
    ratios.sort_by(f64::total_cmp);
    ratios[ratios.len() / 2]
}

/// Memory per stalled transaction must not depend on how many are stalled.
///
/// Both points are asserted: the committed lists alone are the larger leak the
/// parking figure would hide. Median growth of the bytes per transaction for
/// each doubling, measured on x86-64 Linux:
///
/// | build | committed | and parked |
/// |---|---|---|
/// | shared lists | 1.10x | 0.99x |
/// | shared lists, 32 busy loops on 16 CPUs | 1.10x | 0.98x |
/// | one list each (the defect) | 1.90x | 1.88x |
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_backlog_costs_the_same_per_transaction_at_every_size() {
    const SIZES: [usize; 4] = [125, 250, 500, 1_000];
    const BOUND: f64 = 1.25;
    let (mut commit, mut parked) = (Vec::new(), Vec::new());
    for n in SIZES {
        let m = stall(n).await;
        commit.push(m.after_commit as f64 / n as f64);
        parked.push(m.after_parking as f64 / n as f64);
    }
    for (what, bytes) in [("committed", &commit), ("committed and parked", &parked)] {
        let ratio = median_ratio(bytes);
        println!("{what}: {ratio:.2}x per doubling, {bytes:.0?} bytes each at {SIZES:?}");
        assert!(
            ratio <= BOUND,
            "bytes per {what} transaction grow {ratio:.2}x each time the backlog \
             doubles: {bytes:.0?} at {SIZES:?}"
        );
    }
}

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

//! What a conditional write allocates per byte of the row its `IF` reads.
//!
//! The coordinator gathers the row from F+1 replicas and compares the votes.
//! Each vote has to be received, decoded and re-encoded once (replicas on
//! different builds encode the same row differently). Anything past that is a
//! copy of the row. This runs a real two-replica transaction and checks both the
//! cost and the row the refused statement reports.

#[path = "../../ferrosa-storage/tests/support/thread_alloc.rs"]
mod thread_alloc;

use std::sync::Arc;

use ferrosa_cluster::accord::handlers::{AccordHandler, AccordState};
use ferrosa_cluster::accord::state_machine::AccordStateMachine;
use ferrosa_cluster::accord::transport::AccordTransport;
use ferrosa_cluster::accord::{
    AccordCoordinatorDriver, AccordDriverError, EngineStorageApplier, EngineStorageReader,
    ReadPredicate,
};
use ferrosa_common::accord::HybridLogicalClock;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::RpcHandler;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::accord::sync_writer::MockSyncWriter;
use ferrosa_storage::{Mutation, StorageEngine, StorageEngineConfig, TableId};
use thread_alloc::allocated_bytes;

const KS: &str = "lwt_alloc";
const TABLE: &str = "t";
const PK: &[u8] = b"k";
const STAMP: i64 = 1_700_000_000_000_000;

fn schema() -> TableSchema {
    TableSchema {
        keyspace: KS.to_string(),
        table: TABLE.to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".to_string(),
            type_name: "org.apache.cassandra.db.marshal.BytesType".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(PK.to_vec()))
}

fn row(value: Vec<u8>, ts: i64) -> Row {
    Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value, ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    }
}

/// Bytes that do not compress, so a size is a size on every hop.
fn payload(len: usize) -> Vec<u8> {
    let mut x = 0x9E37_79B9_7F4A_7C15_u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn engine(dir: &std::path::Path, value: &[u8]) -> Arc<StorageEngine> {
    let mut config = StorageEngineConfig::test_config(dir);
    config.flush_threshold_bytes = 256 * 1024 * 1024;
    config.commit_log.segment_size = 16 * 1024 * 1024;
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(schema()).unwrap();
    engine
        .write(
            &TableId::new(KS, TABLE),
            &key(),
            Arc::new(row(value.to_vec(), STAMP)),
            STAMP,
        )
        .unwrap();
    Arc::new(engine)
}

/// One replica: its engine and its Accord state over that engine.
struct Node {
    host_id: uuid::Uuid,
    node_id: u64,
    engine: Arc<StorageEngine>,
    state: AccordState,
}

fn node(byte: u8, engine: Arc<StorageEngine>) -> Node {
    let node_id = u64::from_be_bytes([byte; 8]);
    let state: AccordState = Arc::new(parking_lot::Mutex::new(
        AccordStateMachine::with_applier_and_reader(
            node_id,
            Arc::new(MockSyncWriter::new()),
            Arc::new(EngineStorageApplier::new(engine.clone())),
            Arc::new(EngineStorageReader::new(engine.clone())),
        ),
    ));
    Node {
        host_id: uuid::Uuid::from_bytes([byte; 16]),
        node_id,
        engine,
        state,
    }
}

/// Hands each message to the other replica's production handler. No socket, so
/// the count does not depend on how reads happen to be split.
struct InProcess {
    from: uuid::Uuid,
    replica: AccordHandler,
}

#[async_trait::async_trait]
impl AccordTransport for InProcess {
    async fn send(
        &self,
        _to: uuid::Uuid,
        msg: Message,
        _lane: Lane,
    ) -> ferrosa_net::error::Result<Message> {
        let from = (self.from, ([127, 0, 0, 1], 0).into());
        let reply = self.replica.handle(from, msg).await;
        Ok(reply.expect("the replica answers"))
    }
}

/// Bytes one refused conditional write allocates when the stored row holds
/// `len` bytes. Both nodes run on this thread, so this counts both ends.
fn refused_write_allocates(len: usize) -> usize {
    let value = payload(len);
    let (da, db) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (engine(da.path(), &value), engine(db.path(), &value));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (coord, replica) = (node(0xA1, a), node(0xB2, b));
    let transport = Arc::new(InProcess {
        from: coord.host_id,
        replica: AccordHandler::new(replica.state.clone(), replica.node_id),
    });

    let write = || {
        let clock = HybridLogicalClock::new(coord.node_id, 0);
        let mutation = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key(),
            vec![Arc::new(row(b"new".to_vec(), STAMP + 1))],
            STAMP + 1,
        );
        let mut bytes = vec![0u8; mutation.serialized_size()];
        mutation.serialize_into(&mut bytes);
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            coord.node_id,
            vec![coord.host_id, replica.host_id],
            transport,
            false,
            &clock,
            vec![(PK.to_vec(), bytes)],
        )
        .with_local_accord_state(coord.state.clone())
        .with_read_predicate(ReadPredicate::ReadRow {
            keyspace: KS.to_string(),
            table: TABLE.to_string(),
        })
        .with_local_applier(Arc::new(EngineStorageApplier::new(coord.engine.clone())))
        .with_local_reader(Arc::new(EngineStorageReader::new(coord.engine.clone())))
        .with_condition_gate(Box::new(|row, _| row.is_none()));
        match rt.block_on(driver.run_transaction()) {
            Err(AccordDriverError::ConditionNotMet { current }) => current.row,
            Err(other) => panic!("the write was not refused by its condition: {other:?}"),
            Ok(_) => panic!("the row exists, so IF NOT EXISTS must be refused"),
        }
    };
    let (current_row, bytes) = allocated_bytes(write);
    let reported = Mutation::deserialize_from(&current_row).expect("the row decodes");
    assert_eq!(reported.rows.as_slice(), [Arc::new(row(value, STAMP))]);
    bytes
}

/// Six is what two votes cost: each is encoded by its replica and decoded once by
/// the coordinator, and the remote one is packed into its reply and out again.
#[test]
fn a_conditional_write_does_not_copy_the_votes() {
    let (small, large) = (64 * 1024, 1024 * 1024);
    let at_small = refused_write_allocates(small);
    let at_large = refused_write_allocates(large);
    let per_row_byte = (at_large - at_small) as f64 / (large - small) as f64;
    println!("LWT_ALLOC {at_small} {at_large} per_row_byte={per_row_byte:.2}");
    assert!(
        per_row_byte < 6.5,
        "bytes allocated per byte of the row read: {per_row_byte:.2} \
         ({at_small} at {small}, {at_large} at {large})"
    );
}

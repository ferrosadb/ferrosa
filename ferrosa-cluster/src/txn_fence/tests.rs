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

use super::*;
use crate::raft::{NodeInfo, NodeState};
use std::sync::Mutex;

fn node(host_id: u128, state: NodeState) -> NodeInfo {
    NodeInfo {
        host_id: Uuid::from_u128(host_id),
        addr: format!("10.0.0.{host_id}:7000"),
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        state,
        cql_broadcast: None,
    }
}

/// Three members, node id N has host id N, RF 3.
fn three_node_ring() -> TokenRing {
    let mut ring = TokenRing::new();
    for id in 1..=3u64 {
        ring.add_node(id, node(u128::from(id), NodeState::Normal));
    }
    ring.assign_tokens(1, &[-100, 400]);
    ring.assign_tokens(2, &[200, 500]);
    ring.assign_tokens(3, &[300, 600]);
    ring
}

fn table() -> TableId {
    TableId::new("ks", "t")
}

fn advisory() -> HashMap<String, String> {
    HashMap::from([(
        ferrosa_common::schema::TRANSACTION_ADVISORY_EXTENSION.to_string(),
        "true".to_string(),
    )])
}

fn acked_by(hosts: &[u128]) -> HashMap<String, String> {
    let mut ext = advisory();
    for &h in hosts {
        ext.insert(
            advisory_applied_key(&Uuid::from_u128(h)),
            "true".to_string(),
        );
    }
    ext
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Repair,
    /// The proposal, by its Debug form: `DdlOperation` has no `PartialEq`.
    Propose(String),
}

struct FakePorts {
    extensions: Mutex<Option<HashMap<String, String>>>,
    rings: Mutex<Vec<TokenRing>>,
    repair: Result<(), String>,
    steps: Mutex<Vec<Step>>,
}

impl FakePorts {
    fn new(extensions: HashMap<String, String>) -> Self {
        Self {
            extensions: Mutex::new(Some(extensions)),
            rings: Mutex::new(Vec::new()),
            repair: Ok(()),
            steps: Mutex::new(Vec::new()),
        }
    }
    fn steps(&self) -> Vec<Step> {
        self.steps.lock().unwrap().clone()
    }
}

#[async_trait]
impl FencePorts for FakePorts {
    fn extensions(&self, _table: &TableId) -> Option<HashMap<String, String>> {
        self.extensions.lock().unwrap().clone()
    }
    fn ring(&self) -> Result<Arc<TokenRing>, FenceError> {
        let mut rings = self.rings.lock().unwrap();
        let ring = if rings.len() > 1 {
            rings.remove(0)
        } else {
            rings.first().cloned().unwrap_or_else(three_node_ring)
        };
        Ok(Arc::new(ring))
    }
    async fn repair_to_every_replica(
        &self,
        _table: &TableId,
        _ring: &TokenRing,
    ) -> Result<(), String> {
        self.steps.lock().unwrap().push(Step::Repair);
        self.repair.clone()
    }
    async fn propose(&self, op: DdlOperation) -> Result<(), String> {
        self.steps
            .lock()
            .unwrap()
            .push(Step::Propose(format!("{op:?}")));
        Ok(())
    }
}

#[test]
fn fence_state_needs_the_advisory_then_every_member_then_the_repair() {
    let members: Vec<Uuid> = (1..=3).map(Uuid::from_u128).collect();
    assert_eq!(
        fence_state(&HashMap::new(), &members),
        FenceState::NoAdvisory
    );
    assert_eq!(
        fence_state(&acked_by(&[1, 3]), &members),
        FenceState::AwaitingMembers(vec![Uuid::from_u128(2)])
    );
    assert_eq!(
        fence_state(&acked_by(&[1, 2, 3]), &members),
        FenceState::AwaitingRepair
    );
    let mut open = acked_by(&[1, 2, 3]);
    open.insert(TRANSACTION_FENCE_EXTENSION.to_string(), "open".to_string());
    assert_eq!(fence_state(&open, &members), FenceState::Open);
}

#[tokio::test]
async fn the_fence_opens_only_after_every_member_applied_and_the_repair_ran() {
    let ports = FakePorts::new(acked_by(&[1, 2, 3]));
    drive_fence(&ports, &table()).await.expect("opens");
    assert_eq!(
        ports.steps(),
        vec![
            Step::Repair,
            Step::Propose(format!("{:?}", fence_open_op(&table())))
        ],
        "the open marker is proposed after the repair, never before"
    );
}

#[tokio::test]
async fn a_member_that_has_not_applied_the_advisory_holds_the_fence_shut() {
    let ports = FakePorts::new(acked_by(&[1, 3]));
    let err = drive_fence(&ports, &table()).await.unwrap_err();
    assert_eq!(err, FenceError::AwaitingMembers(vec![Uuid::from_u128(2)]));
    assert!(ports.steps().is_empty(), "no repair and no proposal");
}

#[tokio::test]
async fn a_table_without_the_advisory_never_opens() {
    let ports = FakePorts::new(HashMap::new());
    assert_eq!(
        drive_fence(&ports, &table()).await.unwrap_err(),
        FenceError::NoAdvisory
    );
    assert!(ports.steps().is_empty());
}

#[tokio::test]
async fn a_failed_repair_leaves_the_fence_shut() {
    let mut ports = FakePorts::new(acked_by(&[1, 2, 3]));
    ports.repair = Err("replica 2 unreachable".to_string());
    let err = drive_fence(&ports, &table()).await.unwrap_err();
    assert!(matches!(err, FenceError::Repair(ref r) if r.contains("replica 2")));
    assert_eq!(ports.steps(), vec![Step::Repair], "nothing proposed");
}

#[tokio::test]
async fn a_member_joining_during_the_repair_leaves_the_fence_shut() {
    let ports = FakePorts::new(acked_by(&[1, 2, 3]));
    let mut joined = three_node_ring();
    joined.add_node(4, node(4, NodeState::Normal));
    joined.assign_tokens(4, &[700]);
    *ports.rings.lock().unwrap() = vec![three_node_ring(), joined];
    assert_eq!(
        drive_fence(&ports, &table()).await.unwrap_err(),
        FenceError::RingChanged
    );
    assert_eq!(ports.steps(), vec![Step::Repair], "nothing proposed");
}

#[tokio::test]
async fn an_open_fence_is_left_alone() {
    let mut ext = acked_by(&[1, 2, 3]);
    ext.insert(TRANSACTION_FENCE_EXTENSION.to_string(), "open".to_string());
    let ports = FakePorts::new(ext);
    drive_fence(&ports, &table()).await.expect("already open");
    assert!(ports.steps().is_empty());
}

#[test]
fn unacknowledged_advisories_lists_only_applied_unrecorded_tables() {
    use ferrosa_schema::{TableMetadata, TableParams};
    let me = Uuid::from_u128(7);
    let mut snap = ferrosa_schema::SchemaSnapshot::default();
    let mut add = |name: &str, extensions: HashMap<String, String>| {
        let meta = TableMetadata {
            keyspace: "ks".to_string(),
            name: name.to_string(),
            id: Uuid::new_v4(),
            columns: indexmap::IndexMap::new(),
            partition_key: vec![],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: std::collections::HashSet::new(),
            extensions,
            is_system: false,
        };
        snap.tables
            .insert(("ks".to_string(), name.to_string()), meta);
    };
    add("plain", HashMap::new());
    add("pending", advisory());
    add("done", acked_by(&[7]));
    add("other_node_done", acked_by(&[8]));
    assert_eq!(
        unacknowledged_advisories(&snap, &me),
        vec![
            TableId::new("ks", "other_node_done"),
            TableId::new("ks", "pending")
        ]
    );
}

#[test]
fn fence_ranges_cover_the_token_space_once_with_each_owners_replicas() {
    let ring = three_node_ring();
    let strategy = ReplicationStrategy::Simple {
        replication_factor: 2,
    };
    let ranges = fence_ranges(&ring, &strategy).expect("settled ring");
    assert_eq!(ranges.first().unwrap().start, i64::MIN);
    assert_eq!(ranges.last().unwrap().end, i64::MAX);
    for pair in ranges.windows(2) {
        assert_eq!(pair[0].end, pair[1].start, "contiguous, no overlap");
    }
    // Every token's owners are the replicas of the range holding it.
    for token in [
        i64::MIN,
        -101,
        -100,
        -99,
        0,
        200,
        201,
        450,
        600,
        601,
        i64::MAX - 1,
    ] {
        let range = ranges
            .iter()
            .find(|r| r.start <= token && token < r.end)
            .unwrap_or_else(|| panic!("token {token} is in no range"));
        assert_eq!(
            range.replicas,
            ring.replicas(token, 2),
            "token {token} in [{}, {})",
            range.start,
            range.end
        );
    }
}

#[test]
fn fence_ranges_refuse_a_ring_short_of_replicas() {
    let mut ring = three_node_ring();
    ring.set_node_state(3, NodeState::Joining);
    let strategy = ReplicationStrategy::Simple {
        replication_factor: 3,
    };
    let err = fence_ranges(&ring, &strategy).unwrap_err();
    assert!(err.contains("2 of 3 replicas"), "{err}");
}

fn lone_partition(token: i64, key: &[u8], ts: i64) -> ferrosa_sstable::types::Partition {
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    ferrosa_sstable::types::Partition {
        key: DecoratedKey {
            token: Token(token),
            key: PartitionKey::new(key.to_vec()),
        },
        deletion: DeletionTime::LIVE,
        static_row: None,
        rows: vec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"v".to_vec(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        })],
    }
}

/// The repair reaches EVERY replica, not only the first one: a write held by
/// one replica alone ends up on all three.
#[tokio::test]
async fn repair_to_every_replica_copies_a_lone_write_to_all_replicas() {
    use crate::repair::InMemoryRepairStore;
    let t = table();
    let lone = lone_partition(42, b"k1", 1000);
    let stores: Vec<Arc<InMemoryRepairStore>> = (0..3)
        .map(|_| Arc::new(InMemoryRepairStore::new()))
        .collect();
    // Only replica 3 (the LAST one, never the session's first side) holds it.
    stores[2]
        .apply_partitions(&t, None, vec![lone])
        .await
        .unwrap();
    let map: HashMap<u64, Arc<dyn RepairStore>> = (1..=3u64)
        .map(|id| {
            (
                id,
                stores[(id - 1) as usize].clone() as Arc<dyn RepairStore>,
            )
        })
        .collect();
    let ranges = vec![FenceRange {
        start: i64::MIN,
        end: i64::MAX,
        replicas: vec![1, 2, 3],
    }];
    repair_to_every_replica(&t, &ranges, &map)
        .await
        .expect("repairs");
    for (i, store) in stores.iter().enumerate() {
        let held = store
            .read_range_chunked(&t, i64::MIN, i64::MAX, None, 100)
            .await
            .unwrap()
            .partitions;
        assert_eq!(held.len(), 1, "replica {} holds the write", i + 1);
    }
}

#[tokio::test]
async fn repair_to_every_replica_fails_loud_on_a_replica_without_a_store() {
    let ranges = vec![FenceRange {
        start: i64::MIN,
        end: i64::MAX,
        replicas: vec![1, 2],
    }];
    let map: HashMap<u64, Arc<dyn RepairStore>> = HashMap::from([(
        1,
        Arc::new(crate::repair::InMemoryRepairStore::new()) as Arc<dyn RepairStore>,
    )]);
    let err = repair_to_every_replica(&table(), &ranges, &map)
        .await
        .unwrap_err();
    assert!(err.contains("no repair store for replica 2"), "{err}");
}

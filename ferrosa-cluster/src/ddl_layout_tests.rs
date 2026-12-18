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

//! A write planned before an `ALTER TABLE` and applied after it, through each
//! path that applies one: the direct (single-node) path, the pair primary and
//! the Raft state machine.
//!
//! Each path changes the schema registry and the storage engine in two steps,
//! so a statement can hold the columns of the first and reach the engine after
//! the second. Its values must land under the columns it named.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use ferrosa_common::{CellValue, DecoratedKey, ErrorKind, PartitionKey};
use ferrosa_net::rpc::handler::PeerId;
use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use ferrosa_schema::metadata::table::{TableMetadata, TableParams, TableUpdates};
use ferrosa_schema::Schema;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::column_layout::ColumnLayout;
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;
use indexmap::IndexMap;
use openraft::storage::RaftStateMachine;
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use uuid::Uuid;

use crate::ddl_path::DdlPath;
use crate::pair::ddl::{DdlCoordinator, DdlOperation};
use crate::pair::PairRole;
use crate::raft::state_machine::FerrosStateMachine;
use crate::raft::{RaftCommand, RaftOp};

const KS: &str = "ddl_layout";
const TABLE: &str = "t";

fn text(name: &str, kind: ColumnKind) -> ColumnMetadata {
    ColumnMetadata {
        name: name.into(),
        kind,
        position: 0,
        column_type: "text".into(),
        clustering_order: ClusteringOrder::None,
        mask: None,
        char_width: None,
    }
}

fn keyspace() -> KeyspaceMetadata {
    KeyspaceMetadata {
        name: KS.into(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
        },
    }
}

/// `(id text PRIMARY KEY, b text, c text)`.
fn table() -> TableMetadata {
    let columns = [
        text("id", ColumnKind::PartitionKey),
        text("b", ColumnKind::Regular),
        text("c", ColumnKind::Regular),
    ];
    TableMetadata {
        keyspace: KS.into(),
        name: TABLE.into(),
        id: Uuid::new_v4(),
        columns: columns
            .into_iter()
            .map(|column| (column.name.clone(), column))
            .collect::<IndexMap<_, _>>(),
        partition_key: vec!["id".into()],
        clustering_key: vec![],
        params: TableParams::default(),
        flags: HashSet::new(),
        extensions: HashMap::new(),
        is_system: false,
    }
}

/// `ADD a` (sorts first, so it moves every other column) or `DROP b`.
fn alter(add: &[&str], drop: &[&str]) -> Box<TableUpdates> {
    Box::new(TableUpdates {
        params: None,
        add_columns: add
            .iter()
            .map(|name| text(name, ColumnKind::Regular))
            .collect(),
        drop_columns: drop.iter().map(|name| name.to_string()).collect(),
        extensions: None,
    })
}

struct NoPeers;

impl ferrosa_net::peer::PeerEventListener for NoPeers {
    fn on_peer_connected(&self, _: PeerId) {}
    fn on_peer_disconnected(&self, _: PeerId) {}
    fn on_peer_suspected(&self, _: PeerId) {}
    fn on_peer_recovered(&self, _: Uuid) {}
    fn on_peer_failed(&self, _: Uuid) {}
}

/// One way of applying DDL on this node.
enum Path {
    Direct(DdlPath),
    Pair(DdlCoordinator),
    Raft(Box<FerrosStateMachine>, u64),
}

impl Path {
    fn all(schema: &Arc<Schema>, engine: &Arc<StorageEngine>, which: &str) -> Self {
        let (schema, engine) = (Arc::clone(schema), Arc::clone(engine));
        match which {
            "direct" => Self::Direct(DdlPath::Direct { schema, engine }),
            "pair" => Self::Pair(DdlCoordinator::new(
                Arc::new(ArcSwap::from_pointee(PairRole::Primary)),
                Uuid::from_u128(2),
                schema,
                engine,
                Arc::new(ferrosa_net::peer::PeerManager::new(
                    Arc::new(ferrosa_net::config::NetConfig::default()),
                    Uuid::from_u128(1),
                    Arc::new(NoPeers),
                )),
            )),
            "raft" => Self::Raft(
                Box::new(FerrosStateMachine::with_side_effects(schema, engine)),
                0,
            ),
            other => panic!("no such DDL path: {other}"),
        }
    }

    async fn apply(&mut self, op: DdlOperation) {
        match self {
            Self::Direct(path) => path.execute(op).await.unwrap(),
            Self::Pair(primary) => primary.coordinate_ddl(op).await.unwrap(),
            Self::Raft(machine, index) => {
                *index += 1;
                let op = match op {
                    DdlOperation::CreateKeyspace(keyspace) => RaftOp::CreateKeyspace(keyspace),
                    DdlOperation::CreateTable(table) => RaftOp::CreateTable(table),
                    DdlOperation::AlterTable {
                        keyspace,
                        table,
                        updates,
                    } => RaftOp::AlterTable {
                        keyspace,
                        table,
                        updates,
                    },
                    other => panic!("not used here: {other:?}"),
                };
                machine
                    .apply(vec![Entry {
                        log_id: LogId::new(CommittedLeaderId::new(1, 0), *index),
                        payload: EntryPayload::Normal(RaftCommand {
                            op,
                            schema_version: Uuid::new_v4(),
                        }),
                    }])
                    .await
                    .unwrap();
            }
        }
    }
}

fn row(cells: &[(u16, &str)]) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: cells
            .iter()
            .map(|(at, value)| (*at, CellValue::live(value.as_bytes().to_vec(), 1)))
            .collect(),
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1),
    })
}

struct Node {
    _dir: tempfile::TempDir,
    schema: Arc<Schema>,
    engine: Arc<StorageEngine>,
    path: Path,
}

impl Node {
    async fn new(which: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(crate::raft::state_machine::tests::test_schema_instance());
        let engine = crate::raft::state_machine::tests::test_engine(dir.path());
        engine.register_system_tables().unwrap();
        let mut path = Path::all(&schema, &engine, which);
        path.apply(DdlOperation::CreateKeyspace(keyspace())).await;
        path.apply(DdlOperation::CreateTable(Box::new(table())))
            .await;
        Self {
            _dir: dir,
            schema,
            engine,
            path,
        }
    }

    /// The columns a statement would be planned under now.
    fn planned(&self) -> Arc<ColumnLayout> {
        let snapshot = self.schema.snapshot();
        ColumnLayout::for_table(&snapshot.tables[&(KS.into(), TABLE.into())]).unwrap()
    }

    async fn alter(&mut self, add: &[&str], drop: &[&str]) {
        self.path
            .apply(DdlOperation::AlterTable {
                keyspace: KS.into(),
                table: TABLE.into(),
                updates: alter(add, drop),
            })
            .await;
    }

    fn write(
        &self,
        key: &str,
        row: Arc<Row>,
        planned: &Arc<ColumnLayout>,
    ) -> ferrosa_common::Result<()> {
        self.engine
            .write_planned(&TableId::new(KS, TABLE), &Self::key(key), row, 1, planned)
    }

    fn key(key: &str) -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(key.as_bytes().to_vec()))
    }

    /// The stored values, by the name of the column each is under now.
    fn stored(&self, key: &str) -> Vec<(String, String)> {
        let now = self.planned();
        let names: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
        let Some(partition) = self
            .engine
            .read(&TableId::new(KS, TABLE), &Self::key(key))
            .unwrap()
        else {
            return Vec::new();
        };
        assert_eq!(partition.rows.len(), 1, "one row per key");
        partition.rows[0]
            .cells
            .iter()
            .map(|(at, cell)| {
                let name = names
                    .iter()
                    .find(|name| now.ordinal(name) == Some(*at))
                    .unwrap_or_else(|| panic!("no column is numbered {at}"));
                let value = cell.value.as_ref().expect("a live value").to_vec();
                (name.clone(), String::from_utf8(value).unwrap())
            })
            .collect()
    }
}

fn named(cells: &[(&str, &str)]) -> Vec<(String, String)> {
    cells
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

async fn add_keeps_a_planned_write_under_its_names(which: &str) {
    let mut node = Node::new(which).await;
    let before = node.planned();
    node.alter(&["a"], &[]).await;

    node.write("old", row(&[(0, "for b"), (1, "for c")]), &before)
        .unwrap();
    node.write("new", row(&[(0, "for a"), (2, "for c")]), &node.planned())
        .unwrap();

    assert_eq!(node.stored("old"), named(&[("b", "for b"), ("c", "for c")]));
    assert_eq!(node.stored("new"), named(&[("a", "for a"), ("c", "for c")]));
}

async fn drop_never_gives_a_planned_value_to_the_next_column(which: &str) {
    let mut node = Node::new(which).await;
    let before = node.planned();
    node.alter(&[], &["b"]).await;

    // Names only columns the table still has.
    node.write("kept", row(&[(1, "for c")]), &before).unwrap();
    assert_eq!(node.stored("kept"), named(&[("c", "for c")]));

    // Names the dropped one: refused whole, to be planned again.
    let refused = node
        .write("gone", row(&[(0, "for b"), (1, "for c")]), &before)
        .unwrap_err();
    assert!(
        matches!(refused.kind(), ErrorKind::SchemaChanged { .. }),
        "{which}: {refused}"
    );
    assert_eq!(node.stored("gone"), named(&[]));
}

#[tokio::test]
async fn a_write_planned_before_a_direct_add_keeps_its_columns() {
    add_keeps_a_planned_write_under_its_names("direct").await;
}

#[tokio::test]
async fn a_write_planned_before_a_pair_add_keeps_its_columns() {
    add_keeps_a_planned_write_under_its_names("pair").await;
}

#[tokio::test]
async fn a_write_planned_before_a_raft_add_keeps_its_columns() {
    add_keeps_a_planned_write_under_its_names("raft").await;
}

#[tokio::test]
async fn a_write_planned_before_a_direct_drop_keeps_its_columns() {
    drop_never_gives_a_planned_value_to_the_next_column("direct").await;
}

#[tokio::test]
async fn a_write_planned_before_a_pair_drop_keeps_its_columns() {
    drop_never_gives_a_planned_value_to_the_next_column("pair").await;
}

#[tokio::test]
async fn a_write_planned_before_a_raft_drop_keeps_its_columns() {
    drop_never_gives_a_planned_value_to_the_next_column("raft").await;
}

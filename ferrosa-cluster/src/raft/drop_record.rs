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

//! Did any member record a DROP of this type, index or function?
//!
//! A node that was down for a DROP, and caught up from a snapshot because the
//! log no longer held it, keeps the dropped object in its registry: installing a
//! snapshot only ever adds. To that node a dropped object looks exactly like one
//! that never reached the cluster. The object replay must tell them apart, or it
//! would bring the dropped one back on every member (CL-107).
//!
//! The evidence is on disk. Every member that applies the DROP writes a deletion
//! row to its own `system_schema` table, and those tables carry no
//! `gc_grace_seconds`, so compaction keeps it. Shipped builds back to 0.25.0
//! write the same rows. The replay asks EVERY member, because any one of them
//! may have skipped the DROP entry the same way.
//!
//! Correct when a "no" from every member means no current member ever applied a
//! DROP of the object, of its keyspace, or (for an index) of its table.
//! Uncertainty is an error, never a "no".
//!
//! Wire: `SchemaDropRecordRequest` / `SchemaDropRecordResponse`, JSON bodies,
//! sent only to a peer that advertised `CAP_SCHEMA_DROP_RECORD`.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrosa_common::{CqlType, DecoratedKey, PartitionKey};
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::{HandlerOutcome, PeerId, RpcHandler};
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;
use serde::{Deserialize, Serialize};

use super::handlers::{unexpected_message, LazyRaft};
use super::FerrosRaft;

/// Objects per request, so a large schema never makes one large frame.
pub(crate) const MAX_OBJECTS: usize = 256;

/// How long a member may take to apply its own log before it answers.
const APPLY_WAIT: Duration = Duration::from_secs(5);

const PAGE: usize = 32;

/// An object whose DROP leaves a deletion row. Aggregates are absent on purpose:
/// no build persists them in `system_schema`, so their DROP leaves no evidence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum DroppableObject {
    Type {
        keyspace: String,
        name: String,
    },
    Index {
        keyspace: String,
        table: String,
        name: String,
    },
    Function {
        keyspace: String,
        name: String,
        arg_types: Vec<CqlType>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct DropRecordRequest {
    pub(crate) objects: Vec<DroppableObject>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub(crate) enum DropRecordResponse {
    /// One answer per requested object, in request order.
    Recorded(Vec<bool>),
    /// This member cannot say. Never read as "no".
    Refused(String),
}

impl DropRecordRequest {
    pub(crate) fn encode(&self) -> Result<Message, String> {
        serde_json::to_vec(self)
            .map(|body| Message::SchemaDropRecordRequest(Bytes::from(body)))
            .map_err(|e| format!("encode drop record request: {e}"))
    }
}

impl DropRecordResponse {
    fn encode(&self) -> Result<Message, String> {
        serde_json::to_vec(self)
            .map(|body| Message::SchemaDropRecordResponse(Bytes::from(body)))
            .map_err(|e| format!("encode drop record response: {e}"))
    }

    /// The answers, or why there are none.
    pub(crate) fn decode(message: Message, expected: usize) -> Result<Vec<bool>, String> {
        let Message::SchemaDropRecordResponse(body) = message else {
            return Err(format!(
                "expected SchemaDropRecordResponse, got {:?}",
                message.msg_type()
            ));
        };
        match serde_json::from_slice(&body) {
            Ok(Self::Recorded(answers)) if answers.len() == expected => Ok(answers),
            Ok(Self::Recorded(answers)) => {
                Err(format!("{} answers for {expected} objects", answers.len()))
            }
            Ok(Self::Refused(reason)) => Err(reason),
            Err(e) => Err(format!("decode drop record response: {e}")),
        }
    }
}

/// Newest deletion and newest live write of one `system_schema` row.
/// `i64::MIN` stands for "none", as it does in the storage types.
#[derive(Clone, Copy, Debug)]
struct RowMarks {
    deleted_at: i64,
    written_at: i64,
}

fn row_marks(
    engine: &StorageEngine,
    table: &str,
    keyspace: &str,
    clustering: &[u8],
) -> Result<RowMarks, String> {
    let table = TableId::new("system_schema", table);
    let order = engine
        .clustering_order(&table)
        .ok_or_else(|| format!("{table} is not registered"))?;
    let key = DecoratedKey::new(PartitionKey::new(keyspace.as_bytes().to_vec()));
    let mut marks = RowMarks {
        deleted_at: i64::MIN,
        written_at: i64::MIN,
    };
    let mut cursor: Option<Vec<u8>> = None;
    // Physical rows: a logical read hides the deletions this looks for.
    while let Some(page) = engine
        .read_projection_rows(&table, &key, cursor.as_deref(), PAGE)
        .map_err(|e| format!("read {table}: {e}"))?
    {
        marks.deleted_at = marks.deleted_at.max(page.deletion.marked_for_delete_at);
        for row in &page.rows {
            match order.compare(&row.clustering, clustering) {
                std::cmp::Ordering::Less => continue,
                std::cmp::Ordering::Greater => return Ok(marks),
                std::cmp::Ordering::Equal => {
                    marks.deleted_at = marks.deleted_at.max(row.deletion.marked_for_delete_at);
                    marks.written_at = row
                        .cells
                        .iter()
                        .map(|(_, cell)| cell.timestamp)
                        .fold(row.primary_key_liveness.timestamp, i64::max);
                    return Ok(marks);
                }
            }
        }
        let Some(last) = page.rows.last() else {
            break;
        };
        cursor = Some(last.clustering.clone());
    }
    Ok(marks)
}

fn index_clustering(table: &str, name: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + table.len() + name.len());
    for part in [table, name] {
        out.extend_from_slice(&(part.len() as u16).to_be_bytes());
        out.extend_from_slice(part.as_bytes());
    }
    out
}

/// Whether this node's `system_schema` shows a DROP newer than its own record of
/// the object.
///
/// DROP KEYSPACE and DROP TABLE write no row for what they contained, so the
/// parents' deletions count too. A node that dropped and recreated a parent, and
/// never saw the object, therefore answers yes. That is the safe direction: the
/// replay then leaves the object alone and names it.
pub(crate) fn drop_recorded(
    engine: &StorageEngine,
    object: &DroppableObject,
) -> Result<bool, String> {
    let (keyspace, own) = match object {
        DroppableObject::Type { keyspace, name } => (
            keyspace,
            row_marks(engine, "types", keyspace, name.as_bytes())?,
        ),
        DroppableObject::Index {
            keyspace,
            table,
            name,
        } => (
            keyspace,
            row_marks(engine, "indexes", keyspace, &index_clustering(table, name))?,
        ),
        DroppableObject::Function {
            keyspace,
            name,
            arg_types,
        } => (
            keyspace,
            row_marks(
                engine,
                "functions",
                keyspace,
                &ferrosa_schema::system::persistence::function_clustering(name, arg_types),
            )?,
        ),
    };
    let mut dropped_at = own
        .deleted_at
        .max(row_marks(engine, "keyspaces", keyspace, &[])?.deleted_at);
    if let DroppableObject::Index { table, .. } = object {
        dropped_at =
            dropped_at.max(row_marks(engine, "tables", keyspace, table.as_bytes())?.deleted_at);
    }
    Ok(dropped_at > own.written_at)
}

/// This node's answers, once its applied state has caught up with its log: a
/// DROP still in the unapplied tail has written no deletion row yet.
pub(crate) async fn local_answers(
    raft: &FerrosRaft,
    engine: &Arc<StorageEngine>,
    objects: Vec<DroppableObject>,
) -> Result<Vec<bool>, String> {
    let tail = raft.metrics().borrow().last_log_index;
    raft.wait(Some(APPLY_WAIT))
        .applied_index_at_least(tail, "schema drop record")
        .await
        .map_err(|e| format!("the local log has not applied: {e}"))?;
    let engine = Arc::clone(engine);
    ferrosa_net::task_pool::TaskPool::current("schema-drop-record")
        .spawn_blocking(move || {
            objects
                .iter()
                .map(|object| drop_recorded(&engine, object))
                .collect()
        })
        .await
        .await
        .map_err(|e| format!("drop record task: {e}"))?
}

/// Serves `SchemaDropRecordRequest`.
pub(crate) struct SchemaDropRecordHandler {
    engine: Arc<StorageEngine>,
    raft: LazyRaft,
}

impl SchemaDropRecordHandler {
    pub(crate) fn new(engine: Arc<StorageEngine>, raft: LazyRaft) -> Self {
        Self { engine, raft }
    }

    async fn answer(&self, body: &[u8]) -> Result<Vec<bool>, String> {
        let request: DropRecordRequest =
            serde_json::from_slice(body).map_err(|e| format!("decode drop record request: {e}"))?;
        if request.objects.len() > MAX_OBJECTS {
            return Err(format!(
                "{} objects in one request; the limit is {MAX_OBJECTS}",
                request.objects.len()
            ));
        }
        let raft = self
            .raft
            .current()
            .ok_or("Raft is not running on this node")?;
        local_answers(&raft, &self.engine, request.objects).await
    }
}

#[async_trait]
impl RpcHandler for SchemaDropRecordHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, from: PeerId, msg: Message) -> HandlerOutcome {
        let body = match msg {
            Message::SchemaDropRecordRequest(body) => body,
            other => return unexpected_message("SchemaDropRecordHandler", &other),
        };
        let response = match self.answer(&body).await {
            Ok(answers) => DropRecordResponse::Recorded(answers),
            Err(reason) => {
                tracing::warn!(peer = %from.0, %reason, "cannot answer a schema drop record request");
                DropRecordResponse::Refused(reason)
            }
        };
        match response.encode() {
            Ok(reply) => HandlerOutcome::Reply(reply),
            Err(error) => HandlerOutcome::fail(
                ferrosa_net::rpc::error_reply::RemoteFailureKind::ResponseEncodeFailed,
                error,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::state_machine::tests::test_engine;
    use crate::system_table_writer::SystemTableWriter;
    use ferrosa_schema::metadata::user_type::UserTypeMetadata;
    use ferrosa_schema::system::persistence::SystemTableMutation;

    fn udt() -> UserTypeMetadata {
        UserTypeMetadata {
            keyspace: "ks".into(),
            name: "addr".into(),
            fields: vec![("zip".into(), CqlType::Int)],
        }
    }

    fn the_type() -> DroppableObject {
        DroppableObject::Type {
            keyspace: "ks".into(),
            name: "addr".into(),
        }
    }

    fn the_index() -> DroppableObject {
        DroppableObject::Index {
            keyspace: "ks".into(),
            table: "t".into(),
            name: "t_v".into(),
        }
    }

    fn index() -> ferrosa_schema::metadata::index::IndexMetadata {
        crate::pair::ddl::secondary_index("ks", "t", "t_v", &["v".to_string()])
    }

    /// Apply `mutations` in order to a fresh node, then ask it about `object`.
    fn recorded(mutations: Vec<SystemTableMutation>, object: &DroppableObject) -> bool {
        let dir = tempfile::tempdir().unwrap();
        let engine = test_engine(dir.path());
        engine.register_system_tables().unwrap();
        let writer = SystemTableWriter::new(Arc::clone(&engine));
        for mutation in mutations {
            writer.apply(mutation).unwrap();
        }
        drop_recorded(&engine, object).unwrap()
    }

    #[test]
    fn an_object_this_node_never_saw_or_still_holds_has_no_drop_record() {
        assert!(!recorded(vec![], &the_type()));
        assert!(!recorded(vec![], &the_index()));
        assert!(!recorded(
            vec![SystemTableMutation::TypeCreated(udt())],
            &the_type()
        ));
    }

    /// A member may apply the DROP without ever having applied the CREATE.
    #[test]
    fn a_drop_is_recorded_with_or_without_the_create() {
        let drop_type = || SystemTableMutation::TypeDropped {
            keyspace: "ks".into(),
            name: "addr".into(),
        };
        assert!(recorded(vec![drop_type()], &the_type()));
        assert!(recorded(
            vec![SystemTableMutation::TypeCreated(udt()), drop_type()],
            &the_type()
        ));
        assert!(
            !recorded(
                vec![drop_type(), SystemTableMutation::TypeCreated(udt())],
                &the_type()
            ),
            "re-created after the drop"
        );
        assert!(recorded(
            vec![
                SystemTableMutation::IndexCreated(index()),
                SystemTableMutation::IndexDropped {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    name: "t_v".into(),
                },
            ],
            &the_index()
        ));
    }

    /// DROP KEYSPACE and DROP TABLE write nothing for what they contained.
    #[test]
    fn dropping_a_parent_counts_as_dropping_the_object() {
        assert!(recorded(
            vec![
                SystemTableMutation::TypeCreated(udt()),
                SystemTableMutation::KeyspaceDropped("ks".into()),
            ],
            &the_type()
        ));
        assert!(recorded(
            vec![
                SystemTableMutation::IndexCreated(index()),
                SystemTableMutation::TableDropped {
                    keyspace: "ks".into(),
                    table: "t".into(),
                },
            ],
            &the_index()
        ));
    }

    /// A missing table means "cannot say", never "no".
    #[test]
    fn a_node_without_the_system_tables_cannot_answer() {
        let dir = tempfile::tempdir().unwrap();
        let engine = test_engine(dir.path());
        assert!(drop_recorded(&engine, &the_type()).is_err());
    }

    #[test]
    fn a_refusal_or_a_short_answer_is_an_error() {
        let refused = DropRecordResponse::Refused("behind".into());
        assert_eq!(
            DropRecordResponse::decode(refused.encode().unwrap(), 1),
            Err("behind".into())
        );
        let short = DropRecordResponse::Recorded(vec![false]);
        assert!(DropRecordResponse::decode(short.encode().unwrap(), 2).is_err());
    }
}

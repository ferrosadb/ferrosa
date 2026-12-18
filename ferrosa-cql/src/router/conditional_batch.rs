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

//! Module: conditional BATCH (compare-and-set over several rows).
//! Correctness: every condition is evaluated against one read of one
//! partition, and either all members are written in one mutation or none is.
//! Last revised: 2026-12-16
//! Last changed: New.
//!
//! All members must target one partition of one table. That is what makes the
//! batch one Accord transaction in a cluster, and one step under the partition
//! lock on a standalone node. Anything wider is refused whole, before a read.

use ferrosa_common::accord::WriteDeadline;
use ferrosa_storage::Mutation;

use super::deadline::{deadline_passed, encode_lwt_success, encode_missed_deadline};
use super::*;
use crate::accord_router::{encode_lwt_result, eval_lwt_check, statement_is_lwt, LwtResult};
use crate::lwt_condition::LwtCheck;

/// One member's condition and the row it is about.
struct MemberCondition {
    /// Serialized clustering of the row; empty without clustering columns.
    clustering: Vec<u8>,
    check: LwtCheck,
    /// The clause as written, which picks the columns a refusal shows.
    conditions: Vec<IfCondition>,
}

/// A conditional batch that passed every check, ready to decide.
pub(super) struct ConditionalBatch {
    table_id: TableId,
    key: ferrosa_common::DecoratedKey,
    conditions: Vec<MemberCondition>,
    /// Every member's row, in one mutation: it is logged and applied whole.
    mutation: Mutation,
    deadline: Option<WriteDeadline>,
}

/// Columns by name, as a condition reads them.
type RowValues = HashMap<String, Option<CqlValue>>;

/// The first condition that failed and the current row it failed on.
struct FailedCondition<'b> {
    member: &'b MemberCondition,
    row: Option<RowValues>,
}

impl ConditionalBatch {
    /// Check and materialize `batch`. Nothing is read or written yet.
    pub(super) fn plan(
        state: &SharedState,
        ctx: &RequestContext<'_>,
        batch: &BatchStatement,
        deadline: Option<WriteDeadline>,
    ) -> Result<Self, CqlError> {
        check_batch_size(batch)?;
        // Authorize first (D22, fail closed), before any other verdict.
        for member in &batch.statements {
            authorize_conditional_statement(state, ctx, member)?;
        }
        refuse_unsupported_shape(batch)?;

        let timestamp = wall_clock_micros()?;
        let mut target: Option<(TableId, ferrosa_common::DecoratedKey)> = None;
        let mut rows = Vec::with_capacity(batch.statements.len());
        let mut layout = None;
        let mut conditions = Vec::new();
        for member in &batch.statements {
            let (table_id, key, row) = materialize_member(state, ctx, member, timestamp)?;
            // Layout compatibility only has meaning within the same table.
            if let Some(first) = &target {
                require_same_partition(first, &table_id, &key)?;
            }
            let PlannedRow { row, columns } = row;
            if !row.cells.is_empty() {
                if layout.as_ref().is_some_and(|previous| previous != &columns) {
                    return Err(CqlError::Invalid(
                        "column layout changed during conditional batch".into(),
                    ));
                }
                layout = Some(columns);
            }
            require_one_row(&state.schema, &table_id, &row)?;
            if let Some(check) =
                resolve_lwt_check(&state.schema, &table_id.keyspace, &table_id.table, member)?
            {
                conditions.push(MemberCondition {
                    clustering: row.clustering.clone(),
                    check,
                    conditions: statement_if_conditions(member).to_vec(),
                });
            }
            rows.push(row);
            target.get_or_insert((table_id, key));
        }
        let (table_id, key) = target
            .ok_or_else(|| CqlError::Invalid("a conditional BATCH has no statements".into()))?;
        let mutation = Mutation::new(
            table_id.keyspace.clone(),
            table_id.table.clone(),
            key.clone(),
            rows,
            timestamp,
        )
        .planned_under(&layout.unwrap_or_else(ColumnLayout::of_no_columns));
        Ok(Self {
            table_id,
            key,
            conditions,
            mutation,
            deadline,
        })
    }

    /// Decide and write the batch on a standalone node.
    pub(super) async fn apply_locally(
        self,
        state: &SharedState,
        ctx: &RequestContext<'_>,
    ) -> Result<BytesMut, CqlError> {
        let (ks, table) = (&self.table_id.keyspace, &self.table_id.table);
        // Held until the write lands: read, decide and write are one step.
        let _guard = crate::local_lwt::lock_partition(&self.table_id, &self.key).await;
        let write_path = state.write_path.load();
        let partition = write_path
            .read(&self.table_id, &self.key)
            .await
            .map_err(|e| CqlError::ServerError(format!("{e}")))?;
        if deadline_passed(self.deadline) {
            return Ok(encode_missed_deadline(ks, table));
        }
        if let Some(failed) =
            first_failure(&state.schema, &self.table_id, &self.conditions, partition)?
        {
            return self.encode_refusal(state, failed);
        }
        let members = self.mutation.rows.len();
        write_path
            .write_batch(
                vec![self.mutation],
                ctx.consistency,
                keyspace_rf(&state.schema, ks),
            )
            .await
            .map_err(CqlError::from)?;
        for _ in 0..members {
            state.table_access_tracker.record_write(ks, table);
        }
        Ok(encode_lwt_success(ks, table, self.deadline.is_some()))
    }

    /// Refuse a condition on a static column: a replica's vote carries the
    /// partition's rows without its static row, so the column would read as null
    /// and `IF s = null` would write.
    pub(super) fn refuse_unvoted_columns(&self, schema: &Schema) -> Result<(), CqlError> {
        let snap = schema.snapshot();
        let table = snap
            .tables
            .get(&(self.table_id.keyspace.clone(), self.table_id.table.clone()))
            .ok_or_else(|| CqlError::Invalid(format!("table {:?} not found", self.table_id)))?;
        let is_static = |name: &str| {
            let column = table.columns.get(name);
            column.is_some_and(|column| column.kind == ColumnKind::Static)
        };
        let mut clauses = self.conditions.iter().flat_map(|member| &member.conditions);
        match clauses.find(|clause| is_static(&clause.column)) {
            Some(clause) => Err(CqlError::Invalid(format!(
                "a conditional BATCH on a cluster cannot test the static column {}",
                clause.column
            ))),
            None => Ok(()),
        }
    }

    /// Decide and write the batch as one Accord transaction.
    pub(super) async fn apply_via_accord(
        self,
        state: &SharedState,
        peers: Arc<ferrosa_net::peer::PeerManager>,
        clock: Arc<ferrosa_common::accord::HybridLogicalClock>,
    ) -> Result<BytesMut, CqlError> {
        self.refuse_unvoted_columns(&state.schema)?;
        let mut mutation = Vec::new();
        self.mutation.serialize_planned_into(&mut mutation)?;
        let write = AccordLwt {
            keyspace: &self.table_id.keyspace,
            key: self.key.key.as_bytes().to_vec(),
            mutation,
            read_predicate: self.read_predicate(),
            deadline: self.deadline,
        };
        let driver = accord_lwt_driver(state, peers, clock, write).await?;

        let schema = state.schema.clone();
        let table_id = self.table_id.clone();
        let conditions = Arc::new(self.conditions);
        let gate_conditions = Arc::clone(&conditions);
        let gate = move |row: Option<&[u8]>, columns: Option<&Arc<ColumnLayout>>| {
            let partition = decode_agreed_partition(
                &schema,
                &table_id.keyspace,
                &table_id.table,
                row,
                columns,
            )?;
            let failed = first_failure(&schema, &table_id, &gate_conditions, partition)?;
            Ok(failed.is_none())
        };
        let outcome = run_accord_lwt(state, driver, Some(Box::new(gate))).await?;
        let (ks, table) = (&self.table_id.keyspace, &self.table_id.table);
        match outcome {
            AccordLwtOutcome::Applied => Ok(encode_lwt_success(ks, table, self.deadline.is_some())),
            AccordLwtOutcome::DeadlineExceeded => Ok(encode_missed_deadline(ks, table)),
            AccordLwtOutcome::ConditionNotMet(row) => {
                let partition = decode_agreed_partition(
                    &state.schema,
                    ks,
                    table,
                    (!row.row.is_empty()).then_some(row.row.as_slice()),
                    row.columns.as_ref(),
                )?;
                let failed = first_failure(&state.schema, &self.table_id, &conditions, partition)?
                    .ok_or_else(|| {
                        CqlError::ServerError(
                            "conditional BATCH was refused, yet every condition holds on the \
                             agreed rows"
                                .into(),
                        )
                    })?;
                encode_refusal(state, &self.table_id, self.deadline, failed)
            }
        }
    }

    fn encode_refusal(
        &self,
        state: &SharedState,
        failed: FailedCondition<'_>,
    ) -> Result<BytesMut, CqlError> {
        encode_refusal(state, &self.table_id, self.deadline, failed)
    }

    /// Read one row when every condition is about the same one, else the
    /// partition.
    fn read_predicate(&self) -> ferrosa_cluster::accord::ReadPredicate {
        use ferrosa_cluster::accord::ReadPredicate;
        let (keyspace, table) = (self.table_id.keyspace.clone(), self.table_id.table.clone());
        let mut rows = self.conditions.iter().map(|c| &c.clustering);
        match rows.next() {
            Some(first) if rows.all(|other| other == first) => ReadPredicate::ReadClusteringRow {
                keyspace,
                table,
                clustering: first.clone(),
            },
            _ => ReadPredicate::ReadRow { keyspace, table },
        }
    }
}

/// `[applied]=false` with the current values behind the first failed condition.
fn encode_refusal(
    state: &SharedState,
    table_id: &TableId,
    deadline: Option<WriteDeadline>,
    failed: FailedCondition<'_>,
) -> Result<BytesMut, CqlError> {
    let (ks, table) = (&table_id.keyspace, &table_id.table);
    let row_exists = failed.row.is_some();
    let result = LwtResult {
        applied: false,
        current_values: failed.row.unwrap_or_default(),
    };
    let columns = lwt_condition_columns(
        state,
        ks,
        table,
        &result,
        &failed.member.conditions,
        row_exists,
    )?;
    Ok(encode_lwt_result(
        &result,
        ks,
        table,
        &columns,
        deadline.is_some(),
    ))
}

/// Evaluate every condition on one read of the partition, in statement order.
fn first_failure<'b>(
    schema: &Schema,
    table_id: &TableId,
    conditions: &'b [MemberCondition],
    mut partition: Option<ferrosa_sstable::types::Partition>,
) -> Result<Option<FailedCondition<'b>>, CqlError> {
    for member in conditions {
        let row = match &mut partition {
            Some(partition) => decode_partition_row_to_map(
                schema,
                &table_id.keyspace,
                &table_id.table,
                &member.clustering,
                partition,
            )?,
            None => None,
        };
        let existed = row.is_some();
        let verdict = eval_lwt_check(&member.check, row);
        if !verdict.applied {
            return Ok(Some(FailedCondition {
                member,
                row: existed.then_some(verdict.current_values),
            }));
        }
    }
    Ok(None)
}

fn materialize_member(
    state: &SharedState,
    ctx: &RequestContext<'_>,
    member: &Statement,
    timestamp: i64,
) -> Result<(TableId, ferrosa_common::DecoratedKey, PlannedRow), CqlError> {
    match member {
        Statement::Insert(s) => {
            let (table_id, key, row, _) = materialize_insert(state, ctx, s, timestamp)?;
            Ok((table_id, key, row))
        }
        Statement::Update(s) => {
            let (table_id, key, mut row, _, appended) =
                materialize_update(state, ctx, s, timestamp)?;
            if !matches!(
                &**state.cluster_state.load(),
                ferrosa_cluster::ClusterStateHolder::Standalone
            ) {
                // Only the Accord applier rebinds these to the agreed time.
                flag_accord_list_append_cells(Arc::make_mut(&mut row.row), &appended);
            }
            Ok((table_id, key, row))
        }
        Statement::Delete(s) => {
            let (table_id, key, row, _) = materialize_delete(state, ctx, s, timestamp)?;
            Ok((table_id, key, row))
        }
        _ => Err(CqlError::Invalid(
            "a conditional BATCH may only contain INSERT, UPDATE, or DELETE statements".into(),
        )),
    }
}

/// Refuse what one agreed timestamp cannot express.
fn refuse_unsupported_shape(batch: &BatchStatement) -> Result<(), CqlError> {
    debug_assert!(batch.statements.iter().any(statement_is_lwt));
    if batch.batch_type == BatchType::Counter {
        return Err(CqlError::Invalid(
            "a COUNTER BATCH cannot be conditional".into(),
        ));
    }
    let client_timestamp = batch.using_timestamp.is_some()
        || batch.statements.iter().any(|member| match member {
            Statement::Insert(s) => s.using_timestamp.is_some(),
            Statement::Update(s) => s.using_timestamp.is_some(),
            Statement::Delete(s) => s.using_timestamp.is_some(),
            _ => false,
        });
    if client_timestamp {
        return Err(CqlError::Invalid(
            "a conditional BATCH cannot use USING TIMESTAMP: all its writes take the time the \
             conditions were decided at"
                .into(),
        ));
    }
    Ok(())
}

/// A member names one row. A static column belongs to the partition, so
/// neither a static write nor a condition without a row can be decided on the
/// row the batch reads.
fn require_one_row(
    schema: &Schema,
    table_id: &TableId,
    row: &ferrosa_sstable::types::Row,
) -> Result<(), CqlError> {
    let snap = schema.snapshot();
    let table = snap
        .tables
        .get(&(table_id.keyspace.clone(), table_id.table.clone()))
        .ok_or_else(|| CqlError::Invalid(format!("table {table_id:?} not found")))?;
    if row.clustering.is_empty() && !table.clustering_key.is_empty() {
        return Err(CqlError::Invalid(
            "every statement of a conditional BATCH must name one row by its full primary key"
                .into(),
        ));
    }
    let static_column = table.columns.values().find(|column| {
        column.kind == ColumnKind::Static
            && table
                .storage_column_index(&column.name)
                .is_some_and(|index| row.cells.iter().any(|(cell, _)| *cell == index))
    });
    match static_column {
        Some(column) => Err(CqlError::Invalid(format!(
            "a conditional BATCH cannot write the static column {}",
            column.name
        ))),
        None => Ok(()),
    }
}

fn require_same_partition(
    first: &(TableId, ferrosa_common::DecoratedKey),
    table_id: &TableId,
    key: &ferrosa_common::DecoratedKey,
) -> Result<(), CqlError> {
    if first.0 != *table_id {
        return Err(CqlError::Invalid(
            "every statement of a conditional BATCH must write the same table".into(),
        ));
    }
    if first.1 != *key {
        return Err(CqlError::Invalid(
            "every statement of a conditional BATCH must write the same partition".into(),
        ));
    }
    Ok(())
}

fn wall_clock_micros() -> Result<i64, CqlError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| CqlError::ServerError(format!("system clock error: {e}")))?;
    i64::try_from(now.as_micros())
        .map_err(|e| CqlError::ServerError(format!("system clock error: {e}")))
}

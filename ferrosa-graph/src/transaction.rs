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

//! Connection-owned deferred graph writes. No storage or observer sees a staged
//! mutation. Reads merge the committed view and these mutations using storage's
//! reconciliation rules; COMMIT lowers the write set to the shared BatchTxn.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use ferrosa_cluster::{
    consistency::ConsistencyLevel,
    error::ClusterError,
    ring::strategy::ReplicationStrategy,
    write_path::{PartitionResultStream, WritePath},
};
use ferrosa_common::DecoratedKey;
use ferrosa_sstable::types::{DeletionTime, Partition};
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::{Mutation, StorageEngine, TableId};
use futures::StreamExt;

use crate::executor::io::GraphWrite;

/// Bounds staged mutations and materialized transaction results separately.
/// Accounting includes a conservative allowance for row/cell allocation metadata.
pub(crate) const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;

tokio::task_local! {
    // Scoped only while executing and draining a transaction RUN. Owned executor
    // contexts capture the Arc, so every nested UNWIND/FOREACH/CALL uses this I/O.
    pub(crate) static TRANSACTION_IO: Arc<LocalTransaction>;
}

#[derive(Default)]
struct Pending {
    mutations: Vec<Arc<Mutation>>,
    bytes: usize,
}

pub(crate) struct LocalTransaction {
    pub(crate) path: Arc<WritePath>,
    pub(crate) keyspace: String,
    pub(crate) deadline: Instant,
    storage: Arc<StorageEngine>,
    pending: Mutex<Pending>,
    // Retained across RUNs until the connection consumes/drops the transaction.
    // The async slot also prevents concurrent internal callers reacquiring it.
    pub(crate) writer_admission: tokio::sync::Mutex<Option<tokio::sync::OwnedMutexGuard<()>>>,
}

fn invalid(message: impl Into<String>) -> ferrosa_common::Error {
    ferrosa_common::Error::InvalidData(message.into())
}

impl LocalTransaction {
    pub(crate) fn new(
        path: Arc<WritePath>,
        keyspace: String,
        timeout: Duration,
    ) -> ferrosa_common::Result<Self> {
        let WritePath::Direct(storage) = path.as_ref() else {
            return Err(invalid("Bolt explicit transactions require the single-node direct path; distributed transaction execution still needs Accord read/write-set integration"));
        };
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| invalid("transaction timeout is too large"))?;
        Ok(Self {
            storage: storage.clone(),
            path,
            keyspace,
            deadline,
            pending: Mutex::new(Pending::default()),
            writer_admission: tokio::sync::Mutex::new(None),
        })
    }

    pub(crate) fn check_deadline(&self) -> ferrosa_common::Result<()> {
        if Instant::now() >= self.deadline {
            return Err(invalid("transaction timeout expired"));
        }
        Ok(())
    }

    fn stage(&self, mutations: Vec<Mutation>) -> ferrosa_common::Result<()> {
        self.check_deadline()?;
        let mut bytes = 0usize;
        for m in &mutations {
            let Some(total) = bytes.checked_add(m.serialized_size().saturating_mul(2)) else {
                return Err(invalid("transaction pending memory limit exceeded"));
            };
            let Some(total) = total.checked_add(pending_overhead(m)) else {
                return Err(invalid("transaction pending memory limit exceeded"));
            };
            bytes = total;
        }
        let mut pending = self.pending.lock().unwrap();
        if pending.bytes.saturating_add(bytes) > MAX_PENDING_BYTES {
            return Err(invalid("transaction pending memory limit exceeded (8 MiB)"));
        }
        pending.bytes += bytes;
        pending
            .mutations
            .extend(mutations.into_iter().map(Arc::new));
        Ok(())
    }

    fn overlay(
        &self,
        table: &TableId,
    ) -> ferrosa_common::Result<BTreeMap<DecoratedKey, Vec<Arc<Mutation>>>> {
        self.check_deadline()?;
        let pending = self.pending.lock().unwrap();
        let mut partitions: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for m in &pending.mutations {
            if m.keyspace == table.keyspace && m.table == table.table {
                partitions
                    .entry(m.key.clone())
                    .or_default()
                    .push(Arc::clone(m));
            }
        }
        Ok(partitions)
    }

    /// Called under the graph publication barrier, after all RUN streams have
    /// been drained. A commit attempt consumes the write set regardless of result.
    pub(crate) fn commit(&self) -> ferrosa_common::Result<()> {
        self.check_deadline()?;
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        let mut batch = self.storage.begin_batch();
        for m in pending.mutations {
            // RUN streams are drained before COMMIT; never copy an outstanding
            // read snapshot into a second committed write set.
            let m = Arc::try_unwrap(m).map_err(|_| invalid("transaction read is still active"))?;
            batch.stage_mutation(m);
        }
        batch.commit()
    }
}

/// Estimated in-memory overhead of one staged mutation beyond its serialized
/// bytes: a fixed 512 plus 128 per row and 128 per cell.
fn pending_overhead(m: &Mutation) -> usize {
    let mut overhead = 512usize;
    for r in &m.rows {
        overhead =
            overhead.saturating_add(128usize.saturating_add(r.cells.len().saturating_mul(128)));
    }
    overhead
}

fn merged(
    base: Option<Partition>,
    mutations: Vec<Arc<Mutation>>,
    limit: usize,
    order: &ferrosa_common::ClusteringComparator,
) -> Partition {
    let mut parts: Vec<_> = base.into_iter().collect();
    // The overlay retains shared handles only. Materialize the consumed key,
    // never unrelated pending partitions. Payload staging remains byte-bounded.
    for mutation in mutations {
        let mutation = Arc::unwrap_or_clone(mutation);
        parts.push(Partition {
            key: mutation.key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: mutation.rows.into_vec(),
        });
    }
    let mut partition = ferrosa_storage::merge_partitions(parts, order);
    // Keep the live rows; each is moved, never copied.
    let rows = std::mem::take(&mut partition.rows);
    for row in rows {
        if !crate::adjacency::schema::row_is_deleted(&row) {
            partition.rows.push(row);
        }
    }
    if limit != 0 {
        partition.rows.truncate(limit);
    }
    partition
}

impl LocalTransaction {
    /// The clustering order of `table_id` (t_8f93be9a): staged and committed
    /// rows are merged in it. An unknown table fails loudly.
    fn clustering_order(
        &self,
        table_id: &TableId,
    ) -> ferrosa_common::Result<ferrosa_common::ClusteringComparator> {
        self.storage.clustering_order(table_id).ok_or_else(|| {
            // The fields, not `TableId`'s `Display` (same text): the Lean extraction
            // cannot elaborate that impl (`specs/lean/gaps/`).
            invalid(format!(
                "no local schema for {}.{}: cannot order its clustering keys",
                table_id.keyspace, table_id.table
            ))
        })
    }
}

#[async_trait]
impl GraphWrite for LocalTransaction {
    async fn read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
    ) -> ferrosa_common::Result<Option<Partition>> {
        let parts = self.overlay(table_id)?.remove(key).unwrap_or_default();
        let base = self.storage.read(table_id, key)?;
        if parts.is_empty() && base.is_none() {
            return Ok(None);
        }
        let partition = merged(base, parts, 0, &self.clustering_order(table_id)?);
        Ok((!partition.rows.is_empty() || partition.static_row.is_some()).then_some(partition))
    }

    async fn pk_read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        _cl: ConsistencyLevel,
        _strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<Option<Partition>> {
        self.read(table_id, key).await
    }

    async fn range_read_stream_all(
        &self,
        table_id: &TableId,
        row_limit: usize,
    ) -> Result<PartitionResultStream, ClusterError> {
        let mut overlay = self.overlay(table_id).map_err(ClusterError::Storage)?;
        // Do not push a limit below reconciliation: a pending tombstone could
        // remove the limited prefix and hide a later committed row.
        let order = self
            .clustering_order(table_id)
            .map_err(ClusterError::Storage)?;
        let mut base = self.path.range_read_stream_all(table_id, 0).await?;
        let deadline = self.deadline;
        Ok(Box::pin(async_stream::try_stream! {
            while let Some(partition) = base.next().await {
                if Instant::now() >= deadline { Err(ClusterError::Storage(invalid("transaction timeout expired")))?; }
                let partition = partition?;
                let parts = overlay.remove(&partition.key).unwrap_or_default();
                let partition = merged(Some(partition), parts, row_limit, &order);
                if !partition.rows.is_empty() || partition.static_row.is_some() { yield partition; }
            }
            for parts in overlay.into_values() {
                let partition = merged(None, parts, row_limit, &order);
                if !partition.rows.is_empty() || partition.static_row.is_some() { yield partition; }
            }
        }))
    }

    async fn count_range_with(
        &self,
        table_id: &TableId,
        _cl: ConsistencyLevel,
        _strategy: &ReplicationStrategy,
    ) -> Result<u64, ClusterError> {
        let mut stream = self.range_read_stream_all(table_id, 0).await?;
        let mut count = 0;
        while let Some(partition) = stream.next().await {
            count += partition?.rows.len() as u64;
        }
        Ok(count)
    }

    // Committed indexes do not contain pending keys; the graph planner's normal
    // scan fallback must reconcile the overlay before evaluating predicates.
    fn declares_index_locally(&self, _table_id: &TableId, _index_name: &str) -> bool {
        false
    }
    fn index_is_current(&self, _table_id: &TableId, _index_name: &str) -> bool {
        false
    }
    async fn index_read_stream(
        &self,
        _table_id: &TableId,
        _index_name: &str,
        _index_key: &ferrosa_index::IndexKey,
        _after: Option<&ferrosa_index::RowPosition>,
    ) -> Result<PartitionResultStream, ClusterError> {
        Err(ClusterError::Internal(
            "transaction index reads must use the overlay scan".into(),
        ))
    }

    async fn write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: PlannedRow,
        timestamp: i64,
        _cl: ConsistencyLevel,
        _strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<()> {
        self.stage(vec![Mutation::of_planned_row(
            table_id,
            key.clone(),
            row,
            timestamp,
        )])
    }
    async fn write_batch(
        &self,
        mutations: Vec<Mutation>,
        _cl: ConsistencyLevel,
        _rf: usize,
    ) -> ferrosa_common::Result<()> {
        self.stage(mutations)
    }
    /// The explicit transaction's overlay is its own bounded resident buffer
    /// (`MAX_PENDING_BYTES`); the staged set is moved into it one mutation at a
    /// time. All or nothing, like [`Self::write_batch`]: if the bound is reached
    /// partway, the mutations this call staged are taken back out.
    async fn write_staged_batch(
        &self,
        batch: ferrosa_storage::write_set_stage::StagedWriteSet,
        _cl: ConsistencyLevel,
        _rf: usize,
    ) -> ferrosa_common::Result<()> {
        use ferrosa_storage::write_set_stage::WriteSetSource as _;
        let (staged_before, bytes_before) = {
            let pending = self.pending.lock().unwrap();
            (pending.mutations.len(), pending.bytes)
        };
        let staged = batch.for_each_owned_mutation(&mut |mutation| self.stage(vec![mutation]));
        if staged.is_err() {
            let mut pending = self.pending.lock().unwrap();
            pending.mutations.truncate(staged_before);
            pending.bytes = bytes_before;
        }
        staged
    }
}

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

//! The open transaction's write-set, staged so it never accumulates in memory.
//!
//! A PostgreSQL transaction buffers its DML until `COMMIT`: an `INSERT`/`UPDATE`/
//! `DELETE` inside a `T` block, and every row of a `COPY ... FROM STDIN`, is held
//! for the single atomic apply at commit. Holding that write-set as a plain
//! `Vec<PgWrite>` makes front-end memory grow with the row count — a bulk load
//! under `BEGIN; COPY ...; COMMIT` OOMs the node (FMEA PG-12).
//!
//! Autocommit COPY and local read-committed transactions keep the original
//! mutations up to the staging budget. On overflow they stream the prefix
//! and subsequent rows in order to disk. Other transactions serialize each
//! mutation directly into [`WriteSetStage`]. Both paths use the same budget
//! (default 8 MiB, `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`).
//!
//! There is deliberately NO capacity refusal here. A transaction larger than the
//! buffer spills; it is never rejected for being large, so the old
//! `FERROSA_POSTGRES_MAX_TXN_WRITES` (SQLSTATE `53400`) refusal is gone.
//!
//! # The read path is a peek, the commit path is a stream
//!
//! - [`TxnWriteSet::pending_writes`] decodes the staged set back into a resident
//!   `Vec<PgWrite>` for READ-YOUR-OWN-WRITES — a `SELECT` or scalar subquery
//!   inside the transaction must see its uncommitted rows. This is the only
//!   place the set is materialized, and only a query that actually reads pays it.
//! - [`TxnWriteSet::into_staged`] hands the staging to the commit path, which
//!   reads it as a repeatable STREAM (see `StorageEngine::write_atomic_batch`), so
//!   the COMMIT peak does not re-materialize the set either.

use std::path::PathBuf;

use ferrosa_common::{Error, Result};
use ferrosa_storage::write_set_stage::{StagedWriteSet, WriteSetSource, WriteSetStage};
use ferrosa_storage::Mutation;

use crate::mvcc::writer_ownership::{stripe, WriterLease, STRIPES};
use crate::mvcc::PgWrite;

/// The default staging root for a transaction write-set. Matches
/// `WriteSetSpill`'s convention: a private per-transaction directory under the
/// process temp dir, created lazily on the first spill.
fn default_stage_root() -> PathBuf {
    std::env::temp_dir().join("ferrosa-pg-txn-stage")
}

/// A transaction's buffered write-set, backed by a threshold-bounded, spilling
/// [`WriteSetStage`] rather than a resident `Vec<PgWrite>`.
pub struct TxnWriteSet {
    pub(crate) read_committed: bool,
    pub(crate) writers: WriterLease,
    unowned_tables: std::collections::BTreeSet<(String, uuid::Uuid)>,
    // Only transactional CREATE. Move the key out after encoding, then
    // order offsets at COMMIT without sorting or copying the staged rows.
    private_keys: Vec<(ferrosa_common::PartitionKey, usize)>,
    stage: WriteSetStage,
    resident: Vec<Mutation>,
    heap: usize,
    // Only the bounded autocommit COPY batch opts in. Membership is a hint:
    // token collisions must still take the full overlay path.
    copy_tokens: Option<std::collections::HashSet<i64>>,
    /// Number of writes staged. Tracked apart from the stage so `len` is O(1)
    /// and independent of residency.
    count: usize,
    /// The qualified `schema.table` of every table staged into this write-set.
    /// A per-TABLE set, so it is bounded by the schema's table count, never by the
    /// row count — it stays resident while the rows spill. `COMMIT` hands it to the
    /// distributed commit so each written table contributes its WRITE WATERMARK,
    /// which a transaction that SCANNED the table reads (FMEA CL-72).
    tables: std::collections::BTreeSet<String>,
    incarnations: std::collections::HashMap<(String, String), uuid::Uuid>,
    /// The block's buffered DDL (`ddl_txn`). Dropped with the write-set on ROLLBACK or
    /// failure; taken and replayed by COMMIT before the row writes.
    ddl: crate::ddl_txn::DdlBatch,
}

impl std::fmt::Debug for TxnWriteSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxnWriteSet")
            .field("writes", &self.count)
            .field("resident_bytes", &self.resident_bytes())
            .field("spilled", &self.stage.spilled_to_disk())
            .finish()
    }
}

impl Default for TxnWriteSet {
    fn default() -> Self {
        Self::new(default_stage_root())
    }
}

impl TxnWriteSet {
    /// An empty write-set staging beneath `root`.
    #[must_use]
    pub(crate) fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            read_committed: false,
            writers: WriterLease::default(),
            unowned_tables: Default::default(),
            copy_tokens: None,
            private_keys: Vec::new(),
            resident: Vec::new(),
            heap: 0,
            stage: WriteSetStage::new(root),
            count: 0,
            tables: std::collections::BTreeSet::new(),
            incarnations: std::collections::HashMap::new(),
            ddl: Default::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_threshold(root: impl Into<PathBuf>, bytes: u64) -> Self {
        Self {
            read_committed: false,
            writers: WriterLease::default(),
            unowned_tables: Default::default(),
            copy_tokens: None,
            private_keys: Vec::new(),
            resident: Vec::new(),
            heap: 0,
            stage: WriteSetStage::with_threshold(root, bytes),
            count: 0,
            tables: Default::default(),
            incarnations: Default::default(),
            ddl: Default::default(),
        }
    }

    /// A private COPY batch, discarded on flush. Never used for an open transaction.
    pub(crate) fn copy_batch() -> Self {
        Self {
            copy_tokens: Some(Default::default()),
            ..Self::default()
        }
    }

    pub(crate) fn is_copy_batch(&self) -> bool {
        self.copy_tokens.is_some()
    }

    pub(crate) fn may_contain_partition(&self, token: i64) -> bool {
        self.copy_tokens
            .as_ref()
            .is_none_or(|tokens| tokens.contains(&token))
    }

    /// Keep local read-committed writes and COPY in their original immutable
    /// representation while the staging budget permits. On overflow, stream
    /// the resident prefix before appending the rest as frames.
    ///
    /// # Errors
    ///
    /// A staging I/O failure is surfaced, never swallowed — a write-set that
    /// silently dropped a row would commit a transaction missing writes.
    pub(crate) fn push(&mut self, write: PgWrite) -> Result<()> {
        let mutation = write.0;
        if self.read_committed
            && !self
                .writers
                .owns(write.1, stripe(mutation.key.key.as_bytes()))
        {
            self.unowned_tables
                .insert((format!("{}.{}", mutation.keyspace, mutation.table), write.1));
        }
        // A COPY statement normally addresses one relation. Use borrowed
        // names for this case, still checking its incarnation on every write.
        let same_relation = self.incarnations.len() == 1
            && self
                .incarnations
                .iter()
                .next()
                .is_some_and(|((ks, table), id)| {
                    ks == mutation.keyspace.as_str()
                        && table == mutation.table.as_str()
                        && *id == write.1
                });
        if !same_relation {
            let name = (mutation.keyspace.to_string(), mutation.table.to_string());
            #[cfg(test)]
            RELATION_NAMES.set(RELATION_NAMES.get() + 1);
            if self
                .incarnations
                .get(&name)
                .is_some_and(|id| *id != write.1)
            {
                return Err(Error::InvalidData(
                    "transaction spans different table incarnations".into(),
                ));
            }
            self.incarnations.insert(name, write.1);
            self.tables
                .insert(format!("{}.{}", mutation.keyspace, mutation.table));
        }
        let token = mutation.key.token.0;
        if (self.copy_tokens.is_some() || self.read_committed) && !self.stage.spilled_to_disk() {
            self.stage_resident(mutation)?;
        } else {
            Self::encode(&mut self.stage, &mutation)?;
            if !self.read_committed
                && self
                    .ddl
                    .private_view(&mutation.keyspace, &mutation.table)
                    .is_some()
            {
                self.private_keys.push((mutation.key.key, self.count));
            }
        }
        if let Some(tokens) = &mut self.copy_tokens {
            tokens.insert(token);
        }
        self.count += 1;
        Ok(())
    }

    fn encode(stage: &mut WriteSetStage, mutation: &Mutation) -> Result<()> {
        let mut frame = Vec::new();
        mutation.serialize_planned_into(&mut frame)?;
        stage.append(&frame)
    }

    fn stage_resident(&mut self, mutation: Mutation) -> Result<()> {
        let heap = self.heap.saturating_add(mutation.retained_heap_bytes());
        let slots = self.resident.capacity();
        let next = if slots == self.resident.len() {
            slots.saturating_mul(2).max(4)
        } else {
            slots
        };
        let charge = heap.saturating_add(next.saturating_mul(std::mem::size_of::<Mutation>()));
        if charge as u64 <= self.stage.threshold_bytes() {
            if next > slots {
                self.resident.reserve_exact(next - slots);
            }
            self.resident.push(mutation);
            self.heap = heap;
            return Ok(());
        }
        self.stage.spill_now()?;
        for prior in std::mem::take(&mut self.resident) {
            Self::encode(&mut self.stage, &prior)?;
        }
        self.heap = 0;
        Self::encode(&mut self.stage, &mutation)
    }

    /// The qualified `schema.table` of every table written, in sorted order. One
    /// entry per TABLE, so this is bounded by the schema, not the row count.
    #[must_use]
    pub(crate) fn writes_only(&self, table: &ferrosa_schema::TableMetadata) -> bool {
        self.incarnations.len() == 1
            && self.incarnations.iter().all(|((ks, name), id)| {
                *ks == table.keyspace && *name == table.name && *id == table.id
            })
    }

    pub(crate) fn written_tables(&self) -> Vec<String> {
        self.tables.iter().cloned().collect()
    }

    pub(crate) fn ddl_batch(&self) -> &crate::ddl_txn::DdlBatch {
        &self.ddl
    }

    /// The block's buffered DDL, for a DDL statement to record into.
    pub(crate) fn ddl_batch_mut(&mut self) -> &mut crate::ddl_txn::DdlBatch {
        &mut self.ddl
    }

    /// Take the block's buffered DDL for COMMIT, leaving an empty batch.
    pub(crate) fn take_ddl_batch(&mut self) -> crate::ddl_txn::DdlBatch {
        std::mem::take(&mut self.ddl)
    }

    /// Number of writes staged so far.
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.count
    }

    /// Whether nothing has been staged.
    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Payload bytes still resident. Bounded by the staging buffer, independent
    /// of [`Self::len`].
    #[must_use]
    pub(crate) fn resident_bytes(&self) -> u64 {
        self.stage.resident_bytes()
            + (self.heap + self.resident.capacity() * std::mem::size_of::<Mutation>()) as u64
    }

    /// The resident staging buffer this write-set was configured with.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn threshold_bytes(&self) -> u64 {
        self.stage.threshold_bytes()
    }

    /// Whether the write-set has spilled to disk.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn spilled_to_disk(&self) -> bool {
        self.stage.spilled_to_disk()
    }

    /// Decode every staged write back into a resident `Vec<PgWrite>`.
    ///
    /// This is the READ-YOUR-OWN-WRITES path only: a `SELECT` inside the open
    /// transaction must see the rows the transaction has already written. The
    /// commit path does NOT use this — it consumes the staging as a stream — so a
    /// transaction that only writes never pays the materialization.
    ///
    /// # Errors
    ///
    /// A staging read or frame decode failure is surfaced, never swallowed.
    pub(crate) fn pending_writes(&mut self) -> Result<Vec<PgWrite>> {
        let mut out: Vec<PgWrite> = Vec::with_capacity(self.count);
        for m in &self.resident {
            let id = self.incarnations[&(m.keyspace.to_string(), m.table.to_string())];
            out.push(PgWrite(m.clone(), id));
        }
        self.stage.for_each_staged(&mut |frame| {
            #[cfg(test)]
            PENDING_DECODED.set(PENDING_DECODED.get() + 1);
            let mutation = Mutation::deserialize_planned(frame).map_err(|e| {
                Error::InvalidData(format!(
                    "txn write-set: staged entry is not a decodable mutation frame: {e}"
                ))
            })?;
            let id =
                self.incarnations[&(mutation.keyspace.to_string(), mutation.table.to_string())];
            out.push(PgWrite(mutation, id));
            Ok(())
        })?;
        Ok(out)
    }

    /// Consume the write-set for `COMMIT`, as a repeatable streaming source.
    ///
    /// # Errors
    ///
    /// A staging flush or map failure is surfaced.
    pub(crate) fn into_staged(mut self) -> Result<PgStagedWriteSet> {
        self.private_keys.sort_unstable();
        Ok(PgStagedWriteSet {
            private: None,
            private_keys: self.private_keys,
            writers: self.writers,
            unowned_tables: self.unowned_tables,
            resident: self.resident,
            inner: self.stage.finish()?,
            incarnations: self.incarnations,
        })
    }
}

/// A streamed write source retains relation identities independently of spilled rows.
pub(crate) struct PgStagedWriteSet {
    private_keys: Vec<(ferrosa_common::PartitionKey, usize)>,
    pub(crate) private: Option<std::sync::Arc<ferrosa_schema::TableMetadata>>,
    pub(crate) writers: WriterLease,
    unowned_tables: std::collections::BTreeSet<(String, uuid::Uuid)>,
    inner: StagedWriteSet,
    resident: Vec<Mutation>,
    incarnations: std::collections::HashMap<(String, String), uuid::Uuid>,
}
impl PgStagedWriteSet {
    /// Visit spilled mutations without retaining per-row ownership metadata.
    pub(crate) async fn acquire_writers(
        &mut self,
        mvcc: &crate::mvcc::MvccManager,
        original: &crate::mvcc::MvccSnapshot,
    ) -> std::result::Result<(), crate::messages::BackendMessage> {
        let mut wanted = std::collections::BTreeMap::<uuid::Uuid, [bool; STRIPES]>::new();
        self.for_each_mutation(&mut |mutation| {
            let id =
                self.incarnations[&(mutation.keyspace.to_string(), mutation.table.to_string())];
            let slots = wanted.entry(id).or_insert([false; STRIPES]);
            if ferrosa_storage::table_tombstone::is_table_tombstone_key(&mutation.key) {
                slots.fill(true);
            } else {
                let slot = stripe(mutation.key.key.as_bytes());
                slots[slot] = true;
            }
            Ok(())
        })
        .map_err(|e| crate::query::write_error_response(&e))?;
        for (id, slots) in wanted {
            for (slot, needed) in slots.into_iter().enumerate() {
                if needed {
                    self.writers.acquire(&mvcc.writers, id, slot).await?;
                }
            }
        }
        // Synchronous bulk staging can reach COMMIT without early ownership.
        // It must retain conflict validation after the wait, rather than
        // publishing an old-timestamp mutation over a newer committed row.
        if self
            .unowned_tables
            .iter()
            .any(|(table, id)| mvcc.relation_changed_since(original, table, *id))
        {
            return Err(crate::query::error_response(
                "40001",
                "concurrent change preceded buffered writer ownership",
            ));
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.resident.len() + self.inner.len()
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.resident.is_empty() && self.inner.is_empty()
    }
}
impl WriteSetSource for PgStagedWriteSet {
    fn mutation_count(&self) -> usize {
        self.len()
    }
    fn for_each_mutation(&self, visit: &mut dyn FnMut(&Mutation) -> Result<()>) -> Result<()> {
        self.resident.for_each_mutation(visit)?;
        self.inner.for_each_mutation(visit)
    }
    fn for_each_owned_mutation(&self, visit: &mut dyn FnMut(Mutation) -> Result<()>) -> Result<()> {
        self.resident.for_each_owned_mutation(visit)?;
        self.inner.for_each_owned_mutation(visit)
    }
}

pub(crate) trait PgWriteSource: WriteSetSource {
    fn for_each_accord_mutation(
        &self,
        visit: &mut dyn FnMut(Mutation) -> Result<()>,
    ) -> Result<()> {
        self.for_each_owned_mutation(visit)
    }
    fn private_table(&self) -> Option<&ferrosa_schema::TableMetadata> {
        None
    }
    /// Called with the schema lifecycle read lease held, before any batch effects.
    fn validate_incarnations(
        &self,
        _schema: &ferrosa_schema::Schema,
    ) -> std::result::Result<(), crate::mvcc::MvccCommitError> {
        Ok(())
    }
}
// Resident autocommit mutations are validated against the statement's bound UUID
// before entering commit_mutations, under the same lifecycle lease.
impl PgWriteSource for Vec<Mutation> {}
#[cfg(test)]
impl PgWriteSource for StagedWriteSet {}
impl PgWriteSource for PgStagedWriteSet {
    fn for_each_accord_mutation(
        &self,
        visit: &mut dyn FnMut(Mutation) -> Result<()>,
    ) -> Result<()> {
        if self.private.is_none() {
            return self.for_each_owned_mutation(visit);
        }
        if self.private_keys.len() != self.len() || !self.resident.is_empty() {
            return Err(Error::InvalidData(
                "incomplete private partition index".into(),
            ));
        }
        // Accord agrees one timestamp per partition. Put its statement rows
        // into one write in original order, so WriteOrder sees every timestamp.
        let read = |index| {
            Mutation::deserialize_planned(self.inner.entry(index)?)
                .map_err(|e| Error::InvalidData(format!("invalid staged CREATE mutation: {e}")))
        };
        for group in self.private_keys.chunk_by(|a, b| a.0 == b.0) {
            let mut mutation = read(group[0].1)?;
            for (_, index) in &group[1..] {
                let next = read(*index)?;
                mutation.timestamp = mutation.timestamp.max(next.timestamp);
                mutation.rows.extend(next.rows);
            }
            visit(mutation)?;
        }
        Ok(())
    }

    fn private_table(&self) -> Option<&ferrosa_schema::TableMetadata> {
        self.private.as_deref()
    }
    fn validate_incarnations(
        &self,
        schema: &ferrosa_schema::Schema,
    ) -> std::result::Result<(), crate::mvcc::MvccCommitError> {
        let snap = schema.snapshot();
        if self
            .incarnations
            .iter()
            .any(|(name, id)| match self.private_table() {
                Some(t) => {
                    t.id != *id
                        || name.0 != t.keyspace
                        || name.1 != t.name
                        || snap.tables.contains_key(name)
                }
                None => snap.tables.get(name).is_none_or(|table| table.id != *id),
            })
        {
            return Err(crate::mvcc::MvccCommitError::SerializationFailure);
        }
        Ok(())
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    #[test]
    fn copy_cost_resident_replay_shares_the_original_row_and_spill_keeps_order() {
        use std::sync::Arc;
        let id = uuid::Uuid::new_v4();
        let row = Arc::new(ferrosa_row_bridge::build_row(
            &[],
            ferrosa_row_bridge::RowKey::partition(),
            123,
            None,
        ));
        let write = |ts| {
            PgWrite(
                Mutation::new(
                    "ks".into(),
                    "t".into(),
                    ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(vec![ts])),
                    vec![row.clone()],
                    i64::from(ts),
                )
                .planned_under(&ferrosa_storage::column_layout::ColumnLayout::of_no_columns()),
                id,
            )
        };
        let dir = tempfile::tempdir().unwrap();
        let mut local = TxnWriteSet::new(dir.path());
        local.read_committed = true;
        local.push(write(1)).unwrap();
        local
            .into_staged()
            .unwrap()
            .for_each_mutation(&mut |m| {
                assert!(
                    Arc::ptr_eq(&row, &m.rows[0]),
                    "local commit rebuilt a resident row"
                );
                Ok(())
            })
            .unwrap();
        let mut batch = TxnWriteSet::copy_batch();
        batch.stage = WriteSetStage::with_threshold(dir.path(), 8192);
        batch.push(write(1)).unwrap();
        let staged = batch.into_staged().unwrap();
        let mut visits = 0;
        for _ in 0..6 {
            staged
                .for_each_mutation(&mut |m| {
                    assert!(
                        Arc::ptr_eq(&row, &m.rows[0]),
                        "resident replay rebuilt a row"
                    );
                    assert!(Arc::strong_count(&row) >= 2);
                    visits += 1;
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(visits, 6);
        let mut local = TxnWriteSet::new(dir.path());
        local.read_committed = true;
        for mut batch in [TxnWriteSet::copy_batch(), local] {
            batch.stage = WriteSetStage::with_threshold(dir.path(), 8192);
            for ts in 1..=200 {
                batch.push(write(ts)).unwrap();
            }
            assert!(batch.stage.spilled_to_disk());
            let expected: Vec<_> = (1..=200).map(|ts| write(ts).0.timestamp).collect();
            assert_eq!(
                batch
                    .pending_writes()
                    .unwrap()
                    .iter()
                    .map(|w| w.0.timestamp)
                    .collect::<Vec<_>>(),
                expected
            );
            let mut seen = Vec::new();
            batch
                .into_staged()
                .unwrap()
                .for_each_mutation(&mut |m| {
                    seen.push(m.timestamp);
                    Ok(())
                })
                .unwrap();
            assert_eq!(seen, expected);
        }
    }

    use crate::mvcc::{MvccManager, RowChange};

    #[tokio::test]
    async fn late_staged_write_cannot_gain_freshness_from_later_stripe_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let mvcc = MvccManager::default();
        let original = mvcc.snapshot();
        let id = uuid::Uuid::new_v4();
        let key =
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(b"key".to_vec()));
        let mut writes = TxnWriteSet::new(dir.path());
        writes.read_committed = true;
        // COPY uses this synchronous staging seam, before acquiring writer ownership.
        writes
            .push(PgWrite(
                Mutation::new("ks".into(), "t".into(), key.clone(), vec![], 1)
                    .planned_under(&ferrosa_storage::column_layout::ColumnLayout::of_no_columns()),
                id,
            ))
            .unwrap();
        mvcc.commit(
            &mvcc.snapshot(),
            &Default::default(),
            vec![RowChange {
                table: "ks.t".into(),
                table_id: id,
                key: vec![ferrosa_sql::Value::Text("key".into())],
                partition_key: b"key".to_vec(),
                before: None,
                after: Some(ferrosa_sql::Row::new(vec![ferrosa_sql::Value::Int(2)])),
            }],
            || Ok(()),
        )
        .unwrap();
        // A later DML can acquire the same stripe; that must not bless the earlier frame.
        writes
            .writers
            .acquire(&mvcc.writers, id, stripe(key.key.as_bytes()))
            .await
            .unwrap();
        let mut staged = writes.into_staged().unwrap();
        let error = staged.acquire_writers(&mvcc, &original).await.unwrap_err();
        assert!(
            matches!(error, crate::messages::BackendMessage::ErrorResponse { fields }
            if fields.iter().any(|(kind, value)| *kind == b'C' && value == "40001"))
        );
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static PENDING_DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! { pub(crate) static RELATION_NAMES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

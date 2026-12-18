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

//! Module: admit a write to one memtable, and renumber its cells to that
//! memtable's columns before anything records them.
//! Correctness: while a [`WriteAdmission`] is held, its memtable cannot be
//! flushed and its columns cannot change, so a row appended to the commit log
//! and then put into the memtable uses one set of columns in both.
//! Last revised: 2026-12-17
//! Last changed: Added so a write planned before an ALTER is never stored by
//! position after it (t_54e2cb63).
//!
//! A statement numbers its cells from the schema registry. `ALTER TABLE`
//! changes the registry and the memtable in two steps, so the two can disagree
//! in either direction. The write carries the columns it was planned under;
//! this module compares them with the memtable the write was admitted to. A
//! column the memtable does not have is a retryable refusal.
//!
//! Hold an admission only across the append and the put. A flush of the table
//! waits for it, so anything that waits for a flush must not run inside.

use super::*;
use crate::column_layout::{ColumnLayout, LayoutError, LayoutMapping, UnknownColumn};

/// One writer's place in the active memtable.
pub(crate) struct WriteAdmission {
    view: Arc<StoreView>,
}

impl Drop for WriteAdmission {
    fn drop(&mut self) {
        self.view.indexes.gate.leave();
    }
}

impl<F: FlushTarget> TableStore<F> {
    /// Enter the active memtable.
    ///
    /// A writer that meets a sealed gate reloads the view: a flush publishes
    /// the next memtable before it seals this one, so no writer waits for a
    /// flush.
    ///
    /// # Errors
    ///
    /// The table was dropped, or every memtable loaded was already sealed.
    pub(crate) fn admit(&self) -> Result<WriteAdmission> {
        use std::sync::atomic::Ordering;
        let retired = || {
            self.retired.load(Ordering::SeqCst).then(|| {
                ferrosa_common::Error::InvalidData("write refused: store is retired".into())
            })
        };
        if let Some(refusal) = retired() {
            return Err(refusal);
        }
        for _ in 0..MAX_SEALED_MEMTABLE_RETRIES {
            let view = self.view.load_full();
            if view.indexes.gate.enter() {
                let admission = WriteAdmission { view };
                // Retirement may close admission after the first check. An
                // earlier writer that already passed this check is counted by
                // the same gate that retire_checked seals and drains.
                return match retired() {
                    Some(refusal) => Err(refusal),
                    None => Ok(admission),
                };
            }
            // Sealed: a flush already published the next memtable.
            std::thread::yield_now();
        }
        tracing::error!(
            attempts = MAX_SEALED_MEMTABLE_RETRIES,
            "store: every memtable this write loaded was already sealed; the write is refused"
        );
        Err(ferrosa_common::Error::InvalidData(format!(
            "write refused: met a sealed memtable {MAX_SEALED_MEMTABLE_RETRIES} times in a row"
        )))
    }

    /// The columns of the admitted memtable.
    pub(crate) fn admitted_layout(&self, admission: &WriteAdmission) -> Result<Arc<ColumnLayout>> {
        self.layout_of(admission.view.schema())
    }

    /// `row`, numbered by `planned`, numbered by the admitted memtable's
    /// columns instead. `row` itself is not changed. `None` for `planned`
    /// means the row already uses them.
    pub(crate) fn renumber(
        &self,
        admission: &WriteAdmission,
        row: &Arc<Row>,
        planned: Option<&Arc<ColumnLayout>>,
    ) -> Result<Arc<Row>> {
        let mut row = Arc::clone(row);
        if let Some(planned) = planned {
            let schema = admission.view.schema();
            let own = self.layout_of(schema)?;
            mapping_between(planned, &own)
                .map_rows(std::slice::from_mut(&mut row), UnknownColumn::Refuse)
                .map_err(|e| schema_changed(&schema.keyspace, &schema.table, &e))?;
        }
        Ok(row)
    }

    /// Put `row`, numbered by the admitted memtable's columns, into it.
    pub(crate) fn write_to(
        &self,
        admission: &WriteAdmission,
        key: &DecoratedKey,
        mut row: Arc<Row>,
    ) -> Result<()> {
        normalise_legacy_ns_row(&mut row);
        self.write_admitted(&admission.view, key, row)
    }
}

/// [`ColumnLayout::mapping_to`], without comparing the columns in the usual
/// case that both sides share one layout.
pub(crate) fn mapping_between(from: &Arc<ColumnLayout>, to: &Arc<ColumnLayout>) -> LayoutMapping {
    if Arc::ptr_eq(from, to) {
        return LayoutMapping::identity();
    }
    from.mapping_to(to)
}

/// The retryable refusal of a write whose columns do not fit.
pub(crate) fn schema_changed(
    keyspace: &str,
    table: &str,
    reason: &LayoutError,
) -> ferrosa_common::Error {
    crate::metrics::inc_write_failure_reason(crate::metrics::WriteFailureReason::SchemaChanged);
    ferrosa_common::ErrorKind::SchemaChanged {
        table: format!("{keyspace}.{table}"),
        detail: reason.to_string(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::flush::InMemoryFlushTarget;
    use crate::store::flush_fault_test_hook::{arm, FlushFault};

    fn key() -> DecoratedKey {
        DecoratedKey::new(ferrosa_common::PartitionKey::new(b"late".to_vec()))
    }

    /// A rotation that gave up leaves its memtable to the next one. A writer
    /// still inside it must get its row in before that one snapshots it.
    #[test]
    fn a_memtable_an_earlier_flush_left_is_not_snapshotted_under_a_writer() {
        let schema = TableSchema {
            keyspace: "ks".into(),
            table: "t".into(),
            key_type: "org.apache.cassandra.db.marshal.BytesType".into(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ferrosa_common::schema::ColumnDefinition {
                name: "v".into(),
                type_name: "org.apache.cassandra.db.marshal.BytesType".into(),
            }],
            extensions: Default::default(),
        };
        let store = TableStore::new_with_indexes(
            schema,
            InMemoryFlushTarget::new(),
            WriteOptions::default(),
            vec![],
        );
        let view = store.view.load_full();
        arm(FlushFault::AfterSwap);
        let first = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| store.flush()));
        assert!(first.is_err(), "the armed flush must stop after its swap");
        view.indexes.gate.hold_for_test();
        let late = WriteAdmission { view };

        std::thread::scope(|scope| {
            let next = scope.spawn(|| store.flush());
            std::thread::sleep(std::time::Duration::from_millis(100));
            assert!(!next.is_finished(), "flushed with a writer still inside");
            let row = Row {
                clustering: vec![],
                cells: vec![(0, ferrosa_common::CellValue::live(b"late".to_vec(), 10))],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(10),
            };
            store.write_to(&late, &key(), Arc::new(row)).unwrap();
            drop(late);
            next.join().unwrap().unwrap();
        });

        let stored = store.read(&key()).unwrap().expect("the late row is kept");
        assert_eq!(
            stored.rows[0].cells[0].1.value.as_deref(),
            Some(&b"late"[..])
        );
    }
}

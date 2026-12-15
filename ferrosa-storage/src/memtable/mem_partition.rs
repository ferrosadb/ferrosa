//! The memtable's own partition (t_2bc9b809).
//!
//! [`MemPartition`] is what a memtable stores per partition key: the partition
//! deletion, the static row and the clustered rows. Both backings
//! ([`super::skiplist::SkipListMemtable`] and
//! [`super::sharded::ShardedBTreeMemtable`]) store it and write through the
//! one [`MemPartition::upsert`], so the two cannot diverge on merge rules.
//!
//! A reader asks it for what it reads — the deletion, one row, a slice of
//! rows — and gets a [`Partition`], the shared DTO the SSTable, merge and wire
//! code use. How the rows are held is this type's business alone.

use std::sync::Arc;

use ferrosa_common::key::DecoratedKey;
use ferrosa_common::schema::TableSchema;
use ferrosa_common::Result;
use ferrosa_sstable::types::{DeletionTime, Partition, Row};

use super::RowSlice;

/// One partition held by a memtable. See the module docs.
#[derive(Clone)]
pub(crate) struct MemPartition {
    /// The rows, in clustering order, behind a shared handle: a read hands out
    /// a reference-count bump, and [`Self::upsert`] merges in place while no
    /// reader holds one (copy-on-write otherwise).
    partition: Arc<Partition>,
}

impl MemPartition {
    /// An empty partition for `key`.
    pub(crate) fn new(key: DecoratedKey) -> Self {
        Self {
            partition: Arc::new(Partition {
                key,
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: Vec::new(),
            }),
        }
    }

    /// Merge one written row: a partition tombstone into the deletion, a
    /// static-row marker into the static row, anything else into the row with
    /// its clustering key (cell-level last-write-wins, tombstone wins a tie).
    /// Returns the change in [`Self::heap_bytes`].
    pub(crate) fn upsert(&mut self, row: Arc<Row>, schema: &TableSchema) -> Result<isize> {
        let partition = Arc::make_mut(&mut self.partition);
        super::sharded::merge_row_into_partition(partition, row, schema)
    }

    /// Whether the partition holds no clustered row.
    pub(crate) fn has_no_rows(&self) -> bool {
        self.partition.rows.is_empty()
    }

    /// How many clustered rows the partition holds.
    pub(crate) fn row_count(&self) -> usize {
        self.partition.rows.len()
    }

    /// The partition-level deletion.
    pub(crate) fn deletion(&self) -> DeletionTime {
        self.partition.deletion
    }

    /// The whole partition, shared.
    pub(crate) fn partition(&self) -> Arc<Partition> {
        Arc::clone(&self.partition)
    }

    /// The whole partition, borrowed for as long as `self` is.
    pub(crate) fn as_partition(&self) -> &Partition {
        &self.partition
    }

    /// The row whose clustering key is exactly `clustering`, with the
    /// partition's deletion and static row; `None` when that leaves nothing a
    /// read must see (no such row, a live deletion, no static row).
    pub(crate) fn get_row(&self, clustering: &[u8]) -> Option<Partition> {
        super::partition_with_matching_clustering(&self.partition, clustering)
    }

    /// The rows `slice` selects, with the partition's deletion and static row.
    pub(crate) fn read_slice(&self, slice: RowSlice<'_>) -> Partition {
        super::slice_partition(&self.partition, slice)
    }

    /// An owned copy of the partition. Rows are shared, not copied.
    pub(crate) fn to_partition(&self) -> Partition {
        Partition::clone(&self.partition)
    }

    /// Heap bytes the partition holds; see
    /// [`super::sharded::estimate_partition_size`].
    pub(crate) fn heap_bytes(&self) -> usize {
        super::sharded::estimate_partition_size(&self.partition)
    }
}

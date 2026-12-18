//! Reads of part of one partition on [`StorageEngine`].

use std::num::NonZeroUsize;

use ferrosa_common::RowRange;
use ferrosa_sstable::reader::RowDirection;

use super::*;
use crate::range_page::RangePage;

impl StorageEngine {
    /// One page of the rows of `key` that lie in `range`. Read on with
    /// [`RangePage::rest`] until it is `None`: a page may hold no live row.
    /// See [`crate::store::TableStore::read_partition_range`].
    pub fn read_partition_range(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        range: &RowRange,
        direction: RowDirection,
        page_rows: NonZeroUsize,
    ) -> ferrosa_common::Result<Option<RangePage>> {
        let Some(state) = self.table_state(table_id) else {
            return Ok(None);
        };
        state.note_foreground_read();
        state
            .store
            .read_partition_range(key, range, direction, page_rows)
    }
}

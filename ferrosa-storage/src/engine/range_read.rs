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

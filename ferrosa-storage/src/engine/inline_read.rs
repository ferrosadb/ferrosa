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

//! Point reads for a caller on an async runtime worker: the ordinary read, run
//! so that it stops with a reason at the first step that could wait.

use super::*;

use ferrosa_common::read_scope::{self, ReadBudget, ReadRefusal};

#[cfg(test)]
#[path = "inline_read_tests.rs"]
mod inline_read_tests;

/// Which rows of one partition a point read wants.
#[derive(Debug, Clone, Copy)]
pub enum PointRead<'a> {
    /// At most `row_limit` rows from the start of the partition; zero means
    /// the whole partition. [`StorageEngine::read_limited_rows`].
    Prefix { row_limit: usize },
    /// At most `row_limit` rows strictly after `start_clustering`.
    /// [`StorageEngine::read_limited_rows_from`].
    After {
        start_clustering: &'a [u8],
        row_limit: usize,
    },
    /// Exactly the row with this clustering key.
    /// [`StorageEngine::read_clustering_row`].
    Row { clustering: &'a [u8] },
}

/// Outcome of [`StorageEngine::try_read_inline`].
#[derive(Debug)]
#[must_use = "a refused read has no answer; run it on a thread that may block"]
pub enum InlineRead {
    /// The read finished from memory. The value is what the blocking read
    /// returns for the same key and shape.
    Done(Option<Partition>),
    /// The read stopped before work that could wait. Nothing was learned and
    /// nothing was recorded against any SSTable: run the same read with the
    /// blocking entry point on a thread that may block.
    NeedsBlockingThread {
        /// The first step that would have waited.
        reason: ReadRefusal,
    },
}

impl StorageEngine {
    /// The blocking read for `shape`.
    pub fn read_point(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        shape: PointRead<'_>,
    ) -> ferrosa_common::Result<Option<Partition>> {
        match shape {
            PointRead::Prefix { row_limit } => self.read_limited_rows(table_id, key, row_limit),
            PointRead::After {
                start_clustering,
                row_limit,
            } => self.read_limited_rows_from(table_id, key, start_clustering, row_limit),
            PointRead::Row { clustering } => self.read_clustering_row(table_id, key, clustering),
        }
    }

    /// [`Self::read_point`] for a caller on an async runtime worker.
    ///
    /// Runs the same read inside a resident-only scope
    /// ([`ferrosa_common::read_scope`]). It completes when everything it
    /// touches is already in memory: memtables whose partition lock is free,
    /// SSTable readers in the pool, index components held in heap buffers and
    /// data chunks in the resident cache, within [`ReadBudget`]. Otherwise it
    /// returns [`InlineRead::NeedsBlockingThread`] with the first step that
    /// would have waited (a file open, a device read, a mapped index page, a
    /// held lock, an object-store fetch, or the budget).
    ///
    /// A refusal is not a failure of the read or of any SSTable: no error is
    /// counted, nothing is quarantined, and no generation is recorded as
    /// missing. Errors the blocking read would return from state already in
    /// memory (a quarantined generation in range, a memtable fault) are
    /// returned here unchanged.
    pub fn try_read_inline(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        shape: PointRead<'_>,
    ) -> ferrosa_common::Result<InlineRead> {
        self.try_read_inline_within(ReadBudget::configured(), table_id, key, shape)
    }

    /// [`Self::try_read_inline`] with an explicit budget.
    pub fn try_read_inline_within(
        &self,
        budget: ReadBudget,
        table_id: &TableId,
        key: &DecoratedKey,
        shape: PointRead<'_>,
    ) -> ferrosa_common::Result<InlineRead> {
        let (result, refused) =
            read_scope::resident_only(budget, || self.read_point(table_id, key, shape));
        decide(result, refused)
    }

    /// [`Self::read_point`] for a read on a blocking thread of the CPU
    /// hand-off pool, after an inline attempt refused for a CPU reason
    /// (budget, a memtable lock).
    ///
    /// No budget applies and a memtable lock held by a writer is waited for,
    /// but device I/O still refuses: the read returns
    /// [`InlineRead::NeedsBlockingThread`] with an I/O reason, and the caller
    /// moves it to the I/O pool rather than parking a CPU slot on the disk
    /// (RN-01, t_2aa63e9e).
    pub fn try_read_off_worker(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        shape: PointRead<'_>,
    ) -> ferrosa_common::Result<InlineRead> {
        let (result, refused) =
            read_scope::resident_only_off_worker(|| self.read_point(table_id, key, shape));
        decide(result, refused)
    }
}

/// The scope decides, not the result: a refusal that some layer swallowed must
/// not surface as a completed read.
fn decide(
    result: ferrosa_common::Result<Option<Partition>>,
    refused: Option<ReadRefusal>,
) -> ferrosa_common::Result<InlineRead> {
    match refused {
        Some(reason) => Ok(InlineRead::NeedsBlockingThread { reason }),
        None => result.map(InlineRead::Done),
    }
}

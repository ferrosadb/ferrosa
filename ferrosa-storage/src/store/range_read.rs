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

//! Reads of part of one partition on [`TableStore`]: one page of a clustering
//! range, in either direction.
//! Correctness: Reading page after page gives the rows of a full read that lie
//! in the range, in order, each once, whatever the page size and whichever
//! memtable or SSTable holds each version or deletion.
//! Last revised: 2026-12-17
//! Last changed: Added (t_321e923b, t_9f9249c0).

use std::num::NonZeroUsize;

use ferrosa_common::RowRange;
use ferrosa_sstable::reader::{PointKey, RangeSlice, RowDirection};

use super::*;
use crate::range_page::{merge_range_page, RangePage};

/// What one SSTable said about a partition.
enum Probe<T> {
    /// Its token range or bloom filter rules the partition out.
    Pruned,
    /// Looked up and not there.
    Absent,
    Found(T),
    /// The SSTable could not be read; the read must not pass for complete.
    Unreadable,
}

/// Counts for the partition-read metrics.
#[derive(Default)]
struct Tally {
    memtable_hits: u64,
    flushing_hits: u64,
    pruned: u64,
    probes: u64,
    hits: u64,
    errors: u64,
}

impl Tally {
    fn note<T>(&mut self, probe: &Probe<T>) {
        match probe {
            Probe::Pruned => self.pruned += 1,
            Probe::Absent => self.probes += 1,
            Probe::Found(_) => {
                self.probes += 1;
                self.hits += 1;
            }
            Probe::Unreadable => self.errors += 1,
        }
    }

    fn report(&self, started: Instant, found: bool) {
        crate::metrics::observe_read_limited_rows(
            started.elapsed(),
            found,
            self.memtable_hits,
            self.flushing_hits,
            self.pruned,
            self.probes,
            self.hits,
            self.errors,
        );
    }
}

impl MemtableRows<'_> {
    fn read_range(
        &self,
        key: &DecoratedKey,
        range: &RowRange,
        direction: RowDirection,
        limit: NonZeroUsize,
    ) -> Result<Option<RangeSlice>> {
        let slice = self.memtable.read_range(key, range, direction, limit)?;
        Ok(slice.map(|slice| RangeSlice {
            partition: self.renumbered(slice.partition),
            complete: slice.complete,
        }))
    }
}

impl<F: FlushTarget> TableStore<F> {
    /// Read one page of the rows of `key` that lie in `range`, in `direction`.
    /// `None` when no source holds the partition.
    ///
    /// The page holds exactly `page_rows` rows, or ends the range with
    /// [`RangePage::rest`] `None`. So replicas that hold the same rows return the
    /// same page, whatever files they keep them in. Rows with a deletion of
    /// their own are among them, for a merge with other replicas: a page may
    /// show a client nothing, and the reader goes on with `rest`.
    ///
    /// Each source reads `page_rows` rows at a time from the near end of the
    /// range, so the cost does not grow with the rest of the partition.
    pub fn read_partition_range(
        &self,
        key: &DecoratedKey,
        range: &RowRange,
        direction: RowDirection,
        page_rows: NonZeroUsize,
    ) -> Result<Option<RangePage>> {
        let mut page: Option<RangePage> = None;
        loop {
            // Each turn starts after at least one row read in the one before.
            let rest = page.as_ref().and_then(|page| page.rest.as_ref());
            let next = self.with_retried_view("read_partition_range", |view| {
                self.range_page_with_view(view, key, rest.unwrap_or(range), direction, page_rows)
            })?;
            let Some(next) = next else {
                // Nothing holds the partition any more, so nothing is left.
                return Ok(page.map(|page| RangePage { rest: None, ..page }));
            };
            let filled = match &mut page {
                Some(page) => {
                    page.append(next);
                    page
                }
                None => page.insert(next),
            };
            if filled.rest.is_none() || filled.partition.rows.len() >= page_rows.get() {
                filled.truncate(page_rows, range, direction);
                return Ok(page);
            }
        }
    }

    /// What one look at each source gives, against a fixed view, and an SSTable
    /// it could not consult.
    fn range_page_with_view(
        &self,
        view: &StoreView,
        key: &DecoratedKey,
        range: &RowRange,
        direction: RowDirection,
        page_rows: NonZeroUsize,
    ) -> Result<(Option<RangePage>, Option<CorruptSstableId>)> {
        let started = Instant::now();
        let schema = view.schema();
        let mut tally = Tally::default();
        let mut sources = Vec::new();
        if let Some(slice) = view.active.read_range(key, range, direction, page_rows)? {
            tally.memtable_hits += 1;
            sources.push(slice);
        }
        for sealed in view.sealed_rows(schema) {
            if let Some(slice) = sealed.read_range(key, range, direction, page_rows)? {
                tally.flushing_hits += 1;
                sources.push(slice);
            }
        }

        let mut corrupt = None;
        let point_key = PointKey::new(key);
        for desc in view.sstables.iter() {
            let probe =
                self.probe_sstable("partition_range", desc, (key, &point_key), |sstable| {
                    let slice = sstable
                        .read_admitted_partition_range(&point_key, range, direction, page_rows)?;
                    Ok(slice.map(|mut slice| {
                        ColumnOrdinalMapping::for_header(schema, sstable.header())
                            .remap_partition(&mut slice.partition);
                        slice
                    }))
                })?;
            tally.note(&probe);
            match probe {
                Probe::Found(slice) => sources.push(slice),
                Probe::Unreadable => corrupt = Some(CorruptSstableId::from_descriptor(desc)),
                Probe::Pruned | Probe::Absent => {}
            }
        }

        let order = self.clustering_order();
        let mut page = merge_range_page(sources, range, direction, &order);
        tally.report(started, page.is_some());
        if let Some(RangePage { partition, .. }) = &mut page {
            let (table_deletion, unread) = self.table_deletion(view)?;
            corrupt = corrupt.or(unread);
            merge::apply_table_deletion(partition, table_deletion);
            if self.range_deletions.contains(key) {
                self.range_deletions.apply(partition, &order, false);
            }
        }
        Ok((page, corrupt))
    }

    /// Ask one SSTable for `key`. `read` runs only when the token range and the
    /// bloom filter admit the key.
    ///
    /// # Errors
    /// When the object store does not answer, or a resident-only read would
    /// have to wait. Neither says anything about the SSTable. Any other failure
    /// is logged and returned as [`Probe::Unreadable`].
    fn probe_sstable<T>(
        &self,
        op: &'static str,
        desc: &SstableDescriptor,
        (key, point_key): (&DecoratedKey, &PointKey<'_>),
        read: impl FnOnce(&SSTableReader<F::Reader>) -> Result<Option<T>>,
    ) -> Result<Probe<T>> {
        let token = key.token.0;
        if token < desc.min_token || token > desc.max_token {
            return Ok(Probe::Pruned);
        }
        // Never skipped: the rows it holds would be missing (FMEA ST-56).
        if self.is_sstable_quarantined(&desc.gen) {
            return Ok(Probe::Unreadable);
        }
        let unreadable = |stage, cause: ferrosa_common::Error| {
            let error = self.unreadable_sstable(op, stage, desc, &cause);
            let retriable = matches!(
                error.kind(),
                ferrosa_common::ErrorKind::CorruptSstable { .. }
            );
            if retriable {
                Ok(Probe::Unreadable)
            } else {
                Err(error)
            }
        };
        let sstable = match self.open_reader(desc) {
            Ok(sstable) => sstable,
            Err(cause) => return unreadable("open", cause),
        };
        if !sstable.may_contain_point_key(point_key) {
            return Ok(Probe::Pruned);
        }
        match read(&sstable) {
            Ok(Some(found)) => Ok(Probe::Found(found)),
            Ok(None) => Ok(Probe::Absent),
            Err(cause) => unreadable("read", cause),
        }
    }
}

#[cfg(test)]
#[path = "range_read_tests.rs"]
mod range_read_tests;

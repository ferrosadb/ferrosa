# Point-read early exit

Status: implemented on `perf/read-early-exit` (task t_946615f4).
Code: `TableStore::read_with_view` and `PointReadCoverage` in
`ferrosa-storage/src/store.rs`; `WriteTimeBounds` in
`ferrosa-sstable/src/statistics.rs`. Tests:
`ferrosa-storage/src/store/point_read_early_exit_tests.rs`.

## Problem

A point read (`read_limited_rows`) read the partition from every SSTable whose
Bloom filter admitted the key, then merged all of them. A key overwritten N
times between compactions cost N partition decodes, although the newest
version alone is the answer.

## What changed

1. The SSTable writer records what it wrote. Every row passes through
   `SSTableWriter::serialize_row`, and every partition deletion through the two
   places that encode one. The writer keeps a `WriteTimeBounds`:

   | field | meaning |
   | --- | --- |
   | `max_timestamp` | the largest timestamp written: cell, primary-key liveness, row deletion or partition deletion. `i64::MIN` if none. |
   | `has_partition_deletion` | at least one partition was written with a non-live deletion |
   | `has_row_deletion` | at least one row (clustered or static) was written with a non-live deletion |
   | `has_static_row` | at least one static row was written |

   It is stored as a trailer of the SerializationHeader component of
   `Statistics.db`, after the existing `max_timestamp` and
   `complex_collections` extensions: magic `FWTB`, version `1`, a flags byte,
   and `max_timestamp` as a big-endian `i64` (14 bytes). A reader that does not
   know the trailer ignores it. A file without it has no bounds.

2. A point read visits SSTables with bounds newest-first by `max_timestamp`
   and stops reading them once the sources already read prove that no older
   SSTable can change the answer.

The serialization header's own `max_timestamp` is not used for this. It is
supplied by the caller of the writer, it does not cover partition deletions
(`flush::build_serialization_header`), and several callers set it to a
constant. The trailer is a fact about the bytes in the file, whoever wrote it:
flush, compaction, streaming and restore all go through the same writer.

## Invariants

Each has a test of the same number in `point_read_early_exit_tests.rs`.

**I1. Same answer.** For every read, the partition returned with early exit
enabled equals (`==` on `Partition`: key, deletion, static row, every row's
clustering, deletion, liveness and cells including TTL and local deletion
time) the partition returned when every source is read and merged.
Test: `early_exit_read_equals_full_merge_read` (random histories of inserts,
overwrites, partial updates, cell tombstones, row deletes, partition deletes,
TTL cells, TTL liveness, equal timestamps and flushes; each key is read with
the exit enabled and disabled).

**I2. Skip only what is dominated.** An unread SSTable `U` with bounds is
skipped only if all of the following hold. `R` is the set of sources already
read (memtable, flushing memtables, SSTables), `M = U.max_timestamp`.

| # | condition | why |
| --- | --- | --- |
| a | the table has no clustering and no static columns, the read has no start clustering, and it is not a projection-metadata read | one row per partition, so `R`'s row is the only row `U` could add to |
| b | `U`'s header has no clustering columns, no static columns, no multi-cell (non-frozen collection or UDT) column, no counter column, is not complex-framed, and the writer saw no static row | everything `U` can hold for the key is one row of simple cells |
| c | `R` holds no static row, and every row in `R` has an empty clustering | same shape on the read side |
| d | the newest primary-key liveness in `R` is `> M` | `U` cannot supply the liveness, and `R` proves the row exists |
| e | every regular column of the current schema has a simple (path-less) cell in `R` with timestamp `> M` | `U` cannot win any column. A partial update covers only the columns it writes, so an older full row is still read. |
| f | `U` wrote no row deletion, or the newest row deletion in `R` is `> M` | `U` cannot supply the row deletion |
| g | `U` wrote no partition deletion, or the newest partition deletion in `R` is `> M` | `U` cannot supply the partition deletion |

All comparisons are strict, so a timestamp tie is never decided by a skipped
source: on a tie `U` is read and the merge breaks it exactly as before
(`ferrosa_common::reconcile_cmp` for cells: tombstone over live, then value,
TTL, local deletion time; first source for liveness and deletions).

Under a–g, merging `U` into `R` yields the same partition as `R` alone, before
deletion suppression and therefore after it: the partition deletion, the row
deletion and the liveness keep their winner (d, f, g), every cell `U` could
hold loses to a cell in `R` (e), and `U` adds no row and no static row (a–c).
The table tombstone (TRUNCATE) is resolved separately over every SSTable, as
before; the exit does not touch it.

Tests: `partial_update_newer_than_full_row_reads_the_older_sstable`,
`older_tombstone_is_still_applied_to_a_row_with_one_newer_cell`,
`shadowed_partition_tombstone_is_still_returned`,
`shadowed_row_tombstone_is_still_returned`,
`equal_timestamp_overwrite_is_not_skipped`,
`update_without_liveness_does_not_exit`,
`clustered_table_reads_every_sstable`.

Each condition was also removed in turn (and `>` made `>=`): every removal
fails `early_exit_read_equals_full_merge_read` and the directed test for that
condition.

How each case in the task is handled:

| case | handling |
| --- | --- |
| per-column resolution | condition e |
| row tombstone | condition f; excluded when `R` has none newer and `U` wrote any |
| partition tombstone | condition g; same exclusion |
| range tombstones | the storage model has none (`Partition` is a deletion, a static row and rows) |
| TTL | the merge never looks at the clock: an expiring cell or liveness wins or loses by timestamp, and expiry is applied by the caller to the merged result. A cell the decoder did not return is not in `R` and covers nothing. |
| timestamp ties | strict comparisons; a tie is read |
| counters, collections, UDTs | excluded by b |
| static columns | excluded by a, b, c |
| LWT / Accord metadata | none is stored in a row; a `Row` is clustering, cells, deletion, liveness |
| clustered tables | excluded by a |
| UPDATE-only rows (no liveness) | excluded by d |
| deleted keys | a key whose newest state is a partition deletion has no liveness in `R`: excluded by d |

**I3. Newest first.** SSTables with bounds are visited in descending
`max_timestamp`; SSTables without bounds are visited first, because they are
always read. The active and flushing memtables are read before any SSTable, so
a full row in the memtable newer than every bounded SSTable reads none. The
merge still receives its sources in view order (memtable, flushing, SSTables
newest generation first), so tie-breaking between the sources that are read is
unchanged. Tests: `full_row_overwrites_read_one_sstable`,
`switching_the_exit_off_reads_every_sstable_again`,
`memtable_hit_newer_than_every_sstable_reads_none`,
`sstables_are_visited_by_write_time_not_generation`.

**I4. No bounds, always read.** An SSTable is skipped only if its
`Statistics.db` carries the trailer with a known version and no unknown flag
bit, and its stored header shows no legacy nanosecond timestamps. An SSTable
written before this change, or imported from Cassandra, has no trailer and is
read on every point read. Tests: `sstable_without_bounds_is_always_read`,
`descriptor_has_bounds_only_for_a_recorded_single_row_file`, and in
`ferrosa-sstable` `statistics::tests`:
`write_time_bounds_round_trip_with_every_extension_combination`,
`header_without_trailer_has_no_write_time_bounds`,
`malformed_or_unknown_trailer_is_no_bounds`,
`trailer_does_not_change_what_an_older_reader_decodes`,
`observe_covers_every_timestamp_a_row_or_partition_carries`.

**I5. Quarantine and corruption unchanged.** The quarantine check runs before
the timestamp check, so a quarantined generation whose token range covers the
key still fails the read even if its bounds would have let it be skipped. Open
and read failures of SSTables that are read are reported as before; when
several fail, the one latest in view order is reported, as before. One thing
does change: an SSTable that is skipped is never opened, so if it is
unreadable and not yet quarantined, the read no longer discovers that and
succeeds. Its answer does not depend on that file (FMEA ST-56 refused to treat
"another source had the key" as proof of completeness; the write-time bounds
are that proof).
Tests: `quarantined_sstable_fails_the_read_even_if_skippable`,
`unreadable_sstable_fails_the_read_only_when_it_must_be_read`.

## Switch

`FERROSA_POINT_READ_EARLY_EXIT=0` disables the exit for the process (logged
once at WARN). `TableStore::set_point_read_early_exit` does the same for one
store; the differential test and the bench use it to get the full-merge read
from the same build.

## Metrics

| metric | meaning |
| --- | --- |
| `ferrosa_storage_read_limited_rows_sstable_skipped_by_timestamp_total` | SSTables not opened because the sources already read dominated their `max_timestamp` |
| `ferrosa_storage_read_limited_rows_sstable_unbounded_total` | SSTables an eligible read had to consider because they carry no usable bounds (old file, imported file, shape excluded by I2 b) |
| `ferrosa_storage_read_limited_rows_early_exit_ineligible_total` | point reads over at least one SSTable for which the exit was not attempted (I2 a, or the switch is off) |

`..._sstable_probes_total` and `..._sstable_hits_total` keep their meaning and
fall when the exit applies.

## Not covered

- Tables with clustering or static columns, collections, UDTs and counters.
- Reads of a deleted key, and of rows written only by UPDATE.
- An SSTable that holds any row or partition deletion is skipped only when the
  key's own newer deletion was already read. The flag is per SSTable, not per
  partition.
- SSTables written before this change, until compaction rewrites them.

---
title: "Flush refuses agent_memory.audit_log rows: cell col_idx 5 out of range (num_columns=4); memtables pile up for days"
status: implemented
priority: P1
created: 2026-12-02
updated: 2026-12-02
source: ferrosa-memory v103 rollout on GPU-PC (board t_9195ff93)
branch: fix/flush-stale-schema-after-alter
executive_summary: >
  On GPU-PC's three-node user cluster (ferrosa 0.38.1-nightly), every flush of
  agent_memory.audit_log has failed on all three nodes since the 2026-11-30
  09:46 restart. The SSTable writer refuses a row whose cell names column index
  5 while the table's schema has 4 columns. The memtables are kept and retried
  (node1 reported sealed=48), so data lives only in memtables and the commit
  log, memory grows, and `ferrosa-ctl snapshot create` fails with HTTP 500,
  which blocks taking a backup.
---

# Flush refuses audit_log rows: `cell col_idx 5 is out of range (num_columns=4)`

## Observed

- **Host:** GPU-PC (192.168.202.88), user-scope cluster node1–3 on CQL ports
  19042–19044, `ferrosa 0.38.1-nightly`. Nodes started 2026-11-30 09:46:24 PST.
- **First failure:** 2026-11-30T09:46:12 on node1, in the same minute the node
  started:

  ```text
  ERROR ferrosa_storage::engine: storage-engine: flush failed e=invalid data:
  ferrosa-sstable/writer: refusing partition key="<binary>" row clustering=[00, 08, 00, 00, 01, a2, 2d, 89, ...]:
  cell col_idx 5 is out of range (num_columns=4)
  ```

- **Counts over 7 days:** node1 45, node2 51, node3 40. The failing flush is
  `storage.flush{table=agent_memory.audit_log}`.
- **Retry backlog:** `WARN storage.flush{table=agent_memory.audit_log}: flush:
  writing memtables left by earlier failed flushes, one SSTable each sealed=48`.
- **Snapshot blocked:** `ferrosa-ctl --host 127.0.0.1:19042 --web-port 19090
  snapshot create <name>` answers `HTTP 500 ... refusing partition ...: cell
  col_idx 5 is out of range (num_columns=4)`.

## Likely shape (unverified)

The rows were written while the table had more columns than the schema the
writer now resolves, or the writer resolves an older schema version than the
memtable's rows were encoded against. The client is ferrosa-memory-mcp
0.68.3-nightly; its audit_log schema may have gained a column through an
`ALTER TABLE ... ADD`. Check whether the memtable rows carry a column id
from a schema version newer than the one the flush uses.

## Why it matters

- **Fail-silent from the client's side.** Writes succeed, but nothing reaches
  an SSTable. Durability rests on the commit log alone, for days.
- **Memory grows** with every sealed memtable that can't be flushed.
- **Backups are impossible.** The snapshot path flushes first, so it fails.
  This blocked the ferrosa-memory v103 swap on GPU-PC, by design: no swap
  without a verified backup.

## Acceptance

- [x] A regression test: rows written after an `ALTER TABLE ADD` (or under a
  newer schema version) flush to an SSTable, and the new column reads back.
- [x] A memtable the writer cannot encode is a loud, typed error that names
  the table and schema versions. A retry loop that never ends is reported once
  per edge, not on every attempt.
- [ ] On GPU-PC, after the fix: the sealed backlog drains to zero,
  `snapshot create` succeeds, and the audit_log rows read back intact.
  (Field verification is separate from this branch.)

## Forbidden

- Dropping the stuck memtables, truncating audit_log, or deleting the commit
  log to make flushes pass.
- A ferrosa-memory workaround (repo rule: fix Ferrosa upstream).

## Implementation notes

**Root cause.** The lead in this report was correct, and the remaining defect
is RECOVERY, not the live path. On `main` the live `ALTER TABLE ADD` path is
already safe: the DDL router (`ferrosa-cql/src/router.rs`) and the replicated
Raft apply (`ferrosa-cluster/src/raft/state_machine.rs`,
`RaftOp::AlterTable`) both call `StorageEngine::update_table_schema`, which
rotates the memtable so the frozen rows flush under the schema they were
written with and the new memtable is bound to the post-ALTER schema.

What was not safe is a restart onto a node whose persisted schema is STALE —
exactly the field's `0.38.1` nodes coming up on a newer binary. The defect is a
split between two schemas inside one flush:

1. `StorageEngine::open` registers each table from
   `schema.json`/`storage-schema.json` **before** replaying the commit log
   (`ferrosa-storage/src/engine.rs`, `open_with_store` →
   `load_local_table_schemas`). If that file still held the pre-ALTER table —
   an older binary, or a crash before the post-ALTER persist — the table is
   registered with the 4-column layout.
2. Commit-log replay (`apply_replay_mutation_strict` →
   `TableStore::write`) binds the replayed memtable to that stale schema. The
   per-cell validator (`ferrosa-storage/src/memtable/mod.rs`,
   `validate_row_against_schema`) deliberately `continue`s past an ordinal past
   the schema (`column_at_ordinal` returns `None`), so a post-ALTER row carrying
   `col_idx 5` is accepted into a memtable bound to a 4-column schema.
3. On flush, `TableStore::flush_sealed` (`ferrosa-storage/src/store.rs`)
   serialized under `sealed.bound.schema` — the stale one — so the writer
   (`ferrosa-sstable/src/writer.rs`, `validate_row_cells`) refused every such
   partition: `cell col_idx N is out of range (num_columns=M)`. The sealed
   memtable stayed in `flushing` and was retried forever, so the backlog grew
   and the snapshot (which flushes first) failed with HTTP 500.

**Fix.** `flush_sealed` now checks, when the rotation's target schema differs
from the one the memtable was bound to, whether the bound schema can hold every
row's cell ordinal (`first_ordinal_outside_schema`, flat ordinal space:
statics then regulars). If it cannot but the target schema can, the flush
encodes under the target — the committed, post-ALTER schema the rows were
actually written with, which a recovering Raft state machine supplies via
`update_table_schema`. No row is dropped or moved; the new column reaches the
SSTable and reads back.

The writer's `col_idx` bounds check is untouched: a row that fits NEITHER
schema still fails loud, and the store now wraps that error to name the table
and both column counts (`flush ks.t: memtable bound to schema with N column(s)
… rotation target schema has M column(s) …: <writer reason>`). The supervisor
already logs the start of a failure streak once (ERROR on the healthy→impaired
edge) and recovery once (`ferrosa/src/supervisor.rs`).

**Tests** (`ferrosa-storage/src/alter_flush_schema_tests.rs`):

- `alter_add_then_write_new_column_and_flush_reads_back_live` — positive
  control for the live path.
- `replayed_post_alter_rows_flush_against_the_stale_file_schema` — THE bug: a
  stale `storage-schema.json` plus a post-ALTER commit log on restart. Red on
  `main` with the exact field error (`cell col_idx 2 is out of range
  (num_columns=2)`), green after the fix; asserts the replayed column reads back
  after the recovery rotation and a second flush.
- `an_unencodable_row_still_fails_loud_naming_the_table_and_both_schemas` —
  proves the bounds check is kept and the error names the table and both
  column counts.
- `replayed_mixed_rows_with_appended_column_flush_and_survive_a_second_restart`
  — one replayed memtable holding BOTH a pre-ALTER and a post-ALTER row; the
  added column sorts last. Both rows read back with their own values after the
  recovery flush and again after a second restart (nothing dropped from the
  memtable or the commit log).
- `replayed_mixed_rows_with_shifted_ordinals_refuse_rather_than_misattribute`
  — the same, but the added column sorts FIRST, so the flat ordinals shift.

**Ordinal-compatibility guard (review, 2026-12-03).** The first cut of the fix
chose the target schema whenever it could hold every ordinal. Regular columns
are sorted by name (`ferrosa-schema/src/convert.rs`), so `ADD a` to `(m, n)`
gives `(a, m, n)`: a replayed memtable that also holds pre-ALTER rows would
encode their `m` value as `a` — the misattribution
`specs/implemented/pre-alter-rows-stale-cell-ordinals.md` fixed on the live
path. `flush_sealed` now uses the target only when
`target_preserves_bound_ordinals` holds (identical statics; bound regulars a
name-and-type prefix of the target's). Otherwise it keeps the bound schema and
the writer refuses loudly, as before the fix; the rows stay in the memtable and
the commit log. The shifted test was red against the first cut (the flush
succeeded and misfiled the value) and is green with the guard. Re-encoding a
shifted mixed memtable correctly needs a per-row schema identity in the commit
log; that is tracked separately on the board.


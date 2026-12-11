---
title: PostgreSQL surface for mbx-cache (jdx/mr-boxington-cache) metadata
status: in-process
created: 2026-12-04
updated: 2026-12-05
forge: t_0c2d1c50
branch: feat/pg-mbx-cache-sql
---

# PostgreSQL surface for mbx-cache metadata

## Why

The CI fleet's Rust build cache (mbx) needs a remote cache server, and the
server (jdx/mr-boxington-cache) keeps its metadata in PostgreSQL through sqlx.
Ben's call (2026-12-04): host that metadata on Ferrosa, not a separate
Postgres. The shared cache stays parked until this lands
(`ferrosa-suite/ops/ci-cache/serve-mbx.sh`).

A read-only probe against v0.8.4-nightly (`~/src/mbx-rollout/probe-ferrosa-pg.sh`)
and a code survey of `main` @ 7dd50503 found these gaps. The statement list is
`mr-boxington-cache/src/metadata/postgres.rs` and `migrations/*.sql`.

## Acceptance criteria (the TDD test list)

Each item is one red→green cycle with a Rust test that fails first, and a Lean
model in `specs/lean4/Ferrosa/Sql/` stating the PostgreSQL contract and the
theorem the implementation must satisfy (the `TableLock.lean` pattern).

1. [x] **Advisory locks** — `pg_advisory_lock(bigint)`, `pg_try_advisory_lock(bigint)`,
       `pg_advisory_unlock(bigint)`: session-scoped, re-entrant (a session may hold a
       key N times and must unlock N times), `unlock` of a key not held returns false
       with a WARNING, a second session blocks (`lock`) or gets false (`try`), and every
       hold is released when the session ends. Lean: mutual exclusion, re-entrancy count,
       release-on-disconnect. (Unblocks sqlx's migrator.)
2. [x] **jsonb `->`, `->>`, `?` and `jsonb_typeof`** — object key / array index lookup,
       text extraction, top-level key (or string array element) existence, type name.
       NULL on missing key or wrong container. Lean: `?` agrees with `->` being non-NULL
       on objects; `->>` is `->` rendered as text.
3. [x] **interval** — `'N days'::interval`, `$1::interval` with a text bind (OID 25 or
       1186), `timestamptz - interval`, `timestamptz + interval`, comparison with the
       result. Lean: day/µs arithmetic round-trips, `t - i < t` for positive `i`.
4. [x] **Inline `CHECK` in `CREATE TABLE`** (column and table level), enforced on
       INSERT/UPDATE with SQLSTATE 23514, reusing `ALTER TABLE … ADD CHECK`.
5. [x] **`(VALUES …) AS v(cols)` in FROM**, including correlated to the outer row
       inside `EXISTS` (mbx-cache sweep).
6. [x] **`UNNEST(a, b, …) [WITH ORDINALITY] AS r(cols)` in FROM**, in SELECT, JOIN
       and `UPDATE … FROM`; arrays of unequal length pad with NULL; ordinality is
       1-based in array order. Lean: zip-longest + ordinality model.
7. [x] **`int8[]` parameter binds** (OID 1016, text and binary).
8. [x] **`INSERT … ON CONFLICT DO NOTHING`** — duplicate primary key leaves the row
       and reports `INSERT 0 0`.
9. [x] **`INSERT … ON CONFLICT (pk) DO UPDATE SET …`** referencing the target table's
       current row (`namespace_blobs.created_at`), reports `INSERT 0 1`. Lean: upsert
       contract (exactly one row per key; DO UPDATE sees the old row).
10. [ ] **End to end** — every statement in mbx-cache's `postgres.rs` and its sqlx
       migrator, run through `tokio-postgres` against an in-process server
       (`ferrosa-postgres/tests/pg_boxington.rs`), with the row counts mbx-cache checks.
       Then a live run of the mbx-cache container against a local Ferrosa.
       Prerequisite **done** (t_ceb6af96): `register_blob`'s
       `ON CONFLICT … DO UPDATE SET created_at = CASE WHEN $5 THEN now() ELSE
       namespace_blobs.created_at END, last_accessed_at = now()` runs verbatim
       (`pg_boxington.rs` `mbx_cache_register_blob_keeps_or_resets_created_at_by_a_bound_boolean`).
       Its table uses `timestamp` columns until timestamptz DDL lands (t_59df79e5); the
       test then switches to `timestamptz`.
       Prerequisite done (t_59df79e5): `timestamptz` columns (OID 1184), `::type` casts
       in `INSERT ... VALUES`, and text into `timestamp`/`timestamptz` columns.

Out of scope here: `@>` and the other jsonb operators; interval months/years
arithmetic beyond what parses (recorded, not built, unless a cycle needs it).

## Implementation Notes

1. Advisory locks.
   - Parser: `ferrosa-sql/src/parser_advisory.rs` matches the exact one-key shape before
     the general grammar runs and produces `Statement::AdvisoryLock`.
   - Front end: `ferrosa-postgres/src/advisory.rs`. `AdvisoryHub` lives in `Procedural`;
     each `Session` gets its own `AdvisorySession`, whose drop releases its holds.
   - Waits use a check for wait-for cycles and refuse a deadlock with `40P01`.
   - Tests: `ferrosa-sql/tests/advisory_parse.rs`, `advisory::tests`,
     `ferrosa-postgres/tests/pg_boxington.rs`.
   - **Blocker for the goal:** cluster nodes refuse with `0A000`, and ferrosa-memory is a
     3-node cluster. Prerequisite: t_b2d244ba (cross-node locks). Alternatively, a
     single-instance mbx-cache could run sqlx with migrator locking off.
2. jsonb `->`, `->>`, `?`, `jsonb_typeof`.
   - Lexer tokens `Arrow`/`ArrowText`/`Question`, and `BinOp::Json*` parsed with `||`.
   - Typed in `general/mod.rs`; evaluated in `general/eval.rs` through
     `ferrosa_jsonb::access` (whole cells in and out, so the Lean extraction of
     `ferrosa-sql` references five jsonb externals, not the ten borrowed reader items).
   - `->` copies the member out with `ferrosa_jsonb::copy_value`.
   - Over the wire, mbx-cache's unwrap migration UPDATE runs verbatim
     (`pg_boxington.rs`).
   - Not built: `#>`, `@>`, `?|`, `?&`.
3. interval.
   - `Value::Interval` (months, days, µs; Eq/Hash/Ord by PostgreSQL's 30-day key) in
     `ferrosa-sql/src/general/interval.rs`: verbose text input, postgres-style output,
     `timestamp ± interval` (month clamp, then days, then µs), `interval ± interval`.
   - Typing: an untyped `$n` facing an interval in `+`/`-` is a timestamptz.
   - Wire: OID 1186 text and binary params and results; MVCC codec member
     `intervalValue`. Lean `Ferrosa/Sql/Interval.lean` (registered).
   - Tests: `ferrosa-sql/tests/interval.rs`, `general::interval::tests`,
     `ferrosa-postgres/tests/pg_interval_wire.rs`, `query::tests::interval_params_*`.
   - Not built: interval columns, ISO 8601 input, `interval * n`, `date ± interval`.
4. Inline `CHECK` in `CREATE TABLE`.
   - Parser records `CreateTableStmt::checks` (name, columns read, canonical SQL); the
     front end writes the `pg.check.<name>` extensions `ADD CHECK` writes, so the one
     enforcement path (`pg_constraint::check_row`, 23514) covers both.
   - PostgreSQL default names (`<table>_<col>_check` / `<table>_check`, numbered).
   - Tests: `parser::tests::inline_checks_*`, `pg_oban_ddl.rs`
     `inline_check_constraints_are_enforced`, `unnamed_table_checks_get_distinct_names`.
   - Not built: `CHECK` on `ADD COLUMN` (refused), 63-byte name truncation.
7. `int8[]` parameters.
   - `query::decode_param_int8_array`: binary via `pg_array::decode_binary_array` (element
     OID 20, 8-byte BE items, NULLs kept), text via `parse_text_array`.
   - Tests: `tests/pg_int8_array_wire.rs` (tokio-postgres `Vec<i64>`/`Vec<Option<i64>>`,
     empty), `query::tests::int8_array_params_*`.
8–9. `INSERT … ON CONFLICT`.
   - AST `InsertStmt::on_conflict` (`OnConflict { target, action: Nothing | Update }`).
   - `query::conflict_action` validates the target (primary key only, `42P10`;
     `DO UPDATE` needs one, `42601`); `conflict_outcome` takes the row's writer stripe,
     reads the existing row (`read_current_row_for_update`), skips / inserts / updates.
     `DO UPDATE` evaluates its SET list with ferrosa-sql's general evaluator
     (`compile_conflict_update` in `general/upsert.rs`, compiled once per statement:
     existing row = inner scope under the table name, `excluded` = outer scope), then
     writes the values through `build_update_mutation`. A `$n` only in `DO UPDATE SET` is
     counted and typed for `ParameterDescription` (t_ceb6af96).
   - Lean `Ferrosa/Sql/Upsert.lean`. Tests `tests/pg_on_conflict.rs` (mutation-checked),
     `parser::tests::insert_on_conflict_*`.
5–6. `(VALUES …)` and `UNNEST(…) [WITH ORDINALITY]` in FROM.
   - AST `TableRef::rows: Option<Box<RowSource>>`; parser `parse_from_item` (FROM, JOIN,
     DML FROM). General planner `SourceTable::Values` / `Unnest`, compiled in the parent
     scope (correlated, not LATERAL), evaluated in `run::scan` with the outer frame.
   - Lean `Ferrosa/Sql/Unnest.lean`. Tests `ferrosa-postgres/tests/pg_from_rows.rs`: mbx-cache's
     sweep DELETE, UNNEST join, UPDATE … FROM UNNEST and scalar-subquery lookup, verbatim.
     Three mutations caught.
   - Found on the way, needed for item 10 (forge t_59df79e5): `timestamptz` table DDL was
     refused (`42704`); a cast in `VALUES` (`$4::timestamp`) did not parse; a string
     literal into a `timestamp` column had no text coercion (`0A000`). All three done,
     see item 10's notes.
10. End to end, prerequisite t_59df79e5 (done).
   - `timestamptz` columns: a CQL `timestamp` cell plus the table extension
     `pg.column_type.<col> = timestamptz`, applied by `pg_types::table_column_type` on
     every typing path (scan schema, RETURNING, DML parameter inference, `pg_attribute`,
     CHECK relations, trigger records). ADD COLUMN records it, DROP COLUMN clears it,
     ALTER COLUMN TYPE between timestamp and timestamptz is refused; `timestamptz[]` is
     refused `0A000`.
   - VALUES casts: `ScalarValue::TypeCast { ty: ColumnType }`, resolved at parse
     (unknown name `0A000`), applied by `ferrosa_sql::cast_value` (the general cast); a
     cast `$n` is typed by its cast. `timestamptz` text casts apply a numeric offset.
   - Text into columns: `timestamp` text is UTC; an offset into a `timestamp` column is
     refused `0A000` (PostgreSQL discards it); `timestamptz` text applies its offset
     (`query::column_value_to_cql`); malformed text `22007`.
   - Tests: `ferrosa-postgres/tests/pg_timestamptz.rs`, `pg_from_rows.rs` now over
     mbx-cache's `timestamptz` columns, `ddl::tests::a_timestamptz_column_is_a_marked_timestamp_cell`,
     `parser::tests::values_casts_*`, `general::eval::tests::timestamptz_casts_apply_a_numeric_offset`.
   - Not built: `timestamptz[]`, `date`/`time` text into columns, casts in `UPDATE ... SET`
     constants (t_ceb6af96 covers general SET expressions), named/session time zones.

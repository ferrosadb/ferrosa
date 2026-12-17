# ferrosa-sql

> The bespoke relational query engine (parser + planner + physical operators)
> behind Ferrosa's Postgres front-end. **No DataFusion / Arrow** (decision **D3**)
> — it owns its own value model, three-valued NULL logic, and C-collation
> ordering.

## What this crate is

A self-contained relational engine for a **deliberately small SQL subset**: a
hand-written lexer + recursive-descent parser, a binder/planner that resolves
references against a `Catalog`, and a set of Volcano-style physical operators
(scan, filter, project, hash join, sort, hash aggregate, limit/offset). It was
written from scratch rather than embedding DataFusion (decision **D3**) so the
type model, NULL semantics, and row ordering are owned and auditable end-to-end.

`ferrosa-postgres` lowers each incoming SQL statement onto this engine. The
engine knows nothing about the Postgres wire protocol, transactions, or storage
framing — it operates over an abstract `TableProvider` / `Catalog`, backed by an
in-memory table in tests and by Ferrosa storage in production.

## What's implemented

**Parser** (`parse`, `parse_statement`):

- `INSERT ... VALUES` items take postfix `::type` casts (`$4::timestamp`,
  `'2024-01-01'::date::timestamptz`). A name the general planner's cast table knows
  becomes `ScalarValue::TypeCast` with the resolved `ColumnType`; `regclass` stays
  `ScalarValue::Cast`; anything else is `ParseError::UnsupportedCast` (`0A000`). Front
  ends apply the cast with `cast_value` (the general evaluator's conversion) and can ask
  `cast_target_type` what a name produces. Text cast to `timestamptz` applies a numeric
  UTC offset (`±HH`, `±HH:MM`, `±HHMM`); `timestamp` refuses a non-UTC offset.

- Computed FROM items (`ast::RowSource` on `TableRef::rows`), in FROM, JOIN and
  `UPDATE … FROM` / `DELETE … USING`: `(VALUES (e, …), …) AS v(cols)` and
  `UNNEST(a, …) [WITH ORDINALITY] AS r(cols)`. They run in the general planner
  (`SourceTable::Values` / `Unnest`). Their expressions compile in the enclosing query's
  scope, so a `(VALUES (outer.col -> 'k'))` inside a correlated `EXISTS` reads the outer
  row; a sibling FROM item is not visible (no `LATERAL`). They are evaluated once per
  scan, against the current outer row. VALUES rows must have equal width (`42601`),
  and column types unify across rows (NULL defers; otherwise they must match, `42804`).
  Default names are `columnN`. UNNEST zips its arrays longest-first, padding with NULL;
  a NULL array is empty; ordinality is 1-based `bigint`. A non-array argument is
  `42804`, more column aliases than columns is `42P10`, and a subquery inside the
  item is `0A000`. `SelectStmt::tables()` skips computed items but keeps the tables
  their expressions read. Model `specs/lean4/Ferrosa/Sql/Unnest.lean`; wire tests
  `ferrosa-postgres/tests/pg_from_rows.rs`.
- `generate_series(start, stop)` in FROM (`SourceTable::GenerateSeries`): the inclusive
  integer range, ascending. It is streamed, so LIMIT and paging bound it and there is no
  server-side row cap. No length is computed, so the full `bigint` range cannot overflow.
  A stop below start and a NULL bound are both an empty series (PostgreSQL). Tests
  `tests/scalar_expr.rs` `generate_series_*`.
- `INSERT … ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET col = <expr>, …` parses into
  `InsertStmt::on_conflict` (`OnConflict`, `ConflictAction`). `ON CONSTRAINT` and a
  `WHERE` on the target or the update are refused by name. The front end gives the
  semantics. Each `DO UPDATE SET` value is a general scalar expression (the general
  `UPDATE`'s SET grammar: `CASE`, function calls, `$n`, arithmetic), and
  `compile_conflict_update` (`src/general/upsert.rs`) compiles the list with the general
  planner's compiler: the existing row is bound under the table's name as the inner
  scope (so an unqualified column reads it), the proposed row as `excluded` (any ASCII
  case) one scope out. Each value is assignment-cast to its column; `ConflictUpdate::eval`
  evaluates one conflicting row, and `param_types` reports the `$n` types the
  expressions decide (a searched `CASE WHEN $n` is boolean). A subquery is `0A000`, a
  qualifier naming neither row `42P01`, every other unsupported form the compiler's own
  SQLSTATE. A plain `UPDATE … SET` with such an expression takes the general DML path
  (`DmlStmt`), so both upsert and UPDATE share one evaluator.
- `interval` (`Value::Interval`, `ColumnType::Interval`; value-only, no interval column is
  stored): `'30 days'::interval`, the typed literal `interval '30 days'` (parsed as that
  same cast, general expression grammar only) and `$1::interval` from text, PostgreSQL's verbose input
  (units from microseconds to millennia, `hh:mm:ss`, fractions, `@`/`ago`) and
  `IntervalStyle = postgres` output. `timestamp[tz] ± interval` applies months (day of
  month clamped), then days, then microseconds; `interval ± interval` is field-wise.
  `timestamp - timestamp` is an interval of whole days plus a same-sign time part
  (PostgreSQL's `timestamp_mi`, never months). `EXTRACT(field FROM source)` (numeric) and
  `date_part('field', source)` (double precision) over `timestamp[tz]` (UTC), `date` and
  `interval`: `epoch`, `year`, `month`, `day`, `hour`, `minute`, `second`,
  `milliseconds`, `microseconds`, plus `dow`/`doy` for timestamps and dates; an interval's
  epoch counts a year as 365.25 days and a month as 30. Other PostgreSQL fields are
  refused `0A000`, unknown ones `22023` (`src/general/extract.rs`, `tests/extract.rs`).
  Months, days and microseconds stay separate; equality, hashing and ordering use
  PostgreSQL's key (30-day months), so `'1 day' = '24 hours'`. ISO 8601 and SQL-standard
  input are refused (`22007`). `src/general/interval.rs`; `parse_interval` /
  `format_interval` are public for front ends. Model `specs/lean4/Ferrosa/Sql/Interval.lean`.
- jsonb field access in general expressions: `->` (object key or array index, negative
  from the end), `->>` (the same as text: strings unquoted, JSON null as SQL NULL), `?`
  (top-level key, string array element, or the string itself) and `jsonb_typeof(j)`.
  They sit at PostgreSQL's "other operator" level with `||`. A missing key or the wrong
  container gives NULL; a non-jsonb operand is `42883`. Model:
  `specs/lean4/Ferrosa/Sql/JsonbAccess.lean`; tests `tests/jsonb_ops.rs`. Evaluation
  goes through `ferrosa_jsonb::access` (whole cells in and out).
- Lean gap discipline: each std or cross-crate item this crate calls that Aeneas does
  not model is a counted `sorry` (`specs/lean/gaps/baseline.json`, a ceiling). The
  interval parser, VALUES/UNNEST and the jsonb operators therefore use byte loops and
  already-modeled calls (for example `pow10` instead of `i64::pow`, `words` instead of
  `split_whitespace`), and some older calls were rewritten the same way to pay for the
  five `ferrosa_jsonb::access` entry points.
- `SELECT pg_advisory_lock(k)` / `pg_try_advisory_lock(k)` / `pg_advisory_unlock(k)`, with one
  `bigint` key (literal or `$n`) and an optional alias, parses to
  `Statement::AdvisoryLock(AdvisoryCall)` for the front end, which owns the session
  (`src/parser_advisory.rs`, `tests/advisory_parse.rs`). No other shape matches.
- Boolean expressions nest (parentheses, `NOT`) at most `MAX_EXPR_DEPTH`
  (256) levels; deeper is `ParseError::TooDeep` (PG `54001`). The parser
  recurses per level, so an unbounded depth overflows the worker stack and
  aborts the process (`tests/parser_depth.rs`).

- `SELECT [DISTINCT] <* | items [AS alias]> FROM t [alias] [INNER JOIN t2 [alias] ON a.x = b.y]
  [WHERE <bool-expr>] [GROUP BY ...] [HAVING <bool-expr>]
  [ORDER BY ... [ASC|DESC]] [LIMIT n] [OFFSET m]` — one inner equi-join only.
- No-`FROM` scalar selects: `SELECT 1`, `SELECT version()` (zero-arg func),
  `SELECT $1`, `SELECT TRUE`, `||` string concatenation over those scalars
  (`SELECT 'a' || 'b'`, `SELECT 'a' || $1 || current_database()`), a postfix
  `::type_name` cast (`SELECT 'kv'::regclass`), and a **scalar
  subquery** `( SELECT ... )` as an operand
  (`SELECT (SELECT count(*) FROM t) || '|'`). `||` is left-associative, evaluates
  to `text`, and propagates NULL (NULL on either side ⇒ NULL, which is *not* the
  empty string). A scalar subquery evaluates to its inner query's single value
  with PostgreSQL `EXPR_SUBLINK` semantics: no rows ⇒ NULL, more than one row ⇒
  `21000 cardinality_violation`, more than one output column ⇒ refused by name
  (`42601`); its column type is the inner query's single output column type. The
  `SELECT` list is still not a general expression grammar: `||` over a `FROM`
  relation (`SELECT name || '!' FROM t`), parenthesised non-subquery scalars
  (`SELECT (1)`), and every other select-list expression form is refused by name
  (`ParseError::UnsupportedSelectExpr`). A subquery outside the no-`FROM` select
  list (a `FROM` relation's projection, `WHERE`, `VALUES`) is not parsed.
- **SELECT-list output alias** (`item [AS] name`): an item of a `FROM` relation's
  projection may be named with `AS <name>` or a bare trailing `<name>`. The alias
  renames only the OUTPUT column — it sets the `RowDescription` column name and
  changes nothing about which cell is read (`SELECT pad AS label FROM t` returns
  the same `pad` values under the name `label`). It is applied to the output
  `Column.name` in all three projection derivations — `simple_projection`, the
  aggregate plan (`plan_aggregate`), and `aggregate_output_columns` — so `describe`
  advertises the same names `execute` produces. It is consumed AFTER the `||`
  refusal, so `col || 'x'` is still refused by name and is never mis-read as
  `col AS ||`. The accessor is `SelectItem::alias()`.
- DML (single-row, key-equality WHERE): `INSERT INTO t (cols) VALUES (...)`,
  `DELETE FROM t WHERE k = v [AND ...]`, and
  `UPDATE t SET <col> = <set-expr> [, ...] WHERE k = v [AND ...]`. A SET right-hand
  side is either a constant — a literal, a `$N`, or a zero-arg value function — or an
  **arithmetic read-modify-write** over the row's own current columns: `+`, `-` and `*`
  with SQL precedence (`*` binds tighter) and parentheses, over literals, `$N` and
  column names (`SET c = c + 1`, `SET c = (c + 2) * 3`). Division and modulo are NOT in
  the grammar and are refused at the token the parser cannot consume, never mis-parsed;
  a leading `-` binds to a numeric literal (`SET c = -5`), it is not a subtraction. The
  new AST nodes are `ArithOp{Add,Sub,Mul}` and `SetExpr{Value,Column,Binary}`, and
  `SetExpr::references_column()` is what tells the front end that an assignment must
  READ the row for its current values. `WHERE` stays equality-only; the front end applies
  EVERY equality (key and non-key) to the row it reads, so an `UPDATE`/`DELETE` affects
  only existing rows matching the whole `WHERE` (PostgreSQL semantics, never an upsert).
- **`COPY t [(cols)] FROM STDIN [[WITH] (<options>)]`** → `Statement::CopyFromStdin` (the
  payload arrives later as `CopyData` frames, so `ferrosa-postgres` drives it). Options are the
  parenthesised form: `FORMAT (text|csv)`, `DELIMITER '<c>'`, `NULL '<s>'` and `HEADER` are
  applied; `FREEZE [ON|OFF]` is **accepted and recorded but not applied**
  (`CopyFromStdinStmt::freeze`) — PostgreSQL freezes the loaded rows into heap pages and ferrosa
  is an LSM with no heap pages and therefore no frozen-row concept, so the option has no
  analogue and is accepted for client compatibility only. `pgbench -i` writes
  `with (freeze on)` for every ordinary table on PostgreSQL v14+, so this is the option that lets
  it load. Every other option name, a bad option *value*, and `COPY ... TO` are refused **by
  name** as a COPY refusal (`ParseError::UnsupportedCopy`, whose message names the option) —
  never reported as an ALTER TABLE form, which is what `ParseError::UnsupportedAlter` means.
- PG DDL (T-130, D10), **parsed only** (no execution or schema creation yet; the
  Postgres front end answers `0A000`): `CREATE TABLE [IF NOT EXISTS] [public.]t
  (col type [NOT NULL | PRIMARY KEY], ..., [CONSTRAINT n] PRIMARY KEY (a, b))`
  into `Statement::CreateTable`. Types: smallint/int/bigint, real/double
  precision, numeric(p,s), boolean, text, varchar(n), bytea, uuid, date, time,
  timestamp[tz], inet, `jsonb`, `json` (`PgType::storage()` maps `json` to
  `jsonb`, D11). Double-quoted identifiers are supported. Inline `CHECK (<expr>)`,
  column- or table-level and optionally `CONSTRAINT <name>`, is recorded on
  `CreateTableStmt::checks` with the columns it reads (`ScalarExpr::column_names`);
  `NO INHERIT`/`NOT VALID` there, and `CHECK` on `ALTER TABLE ... ADD COLUMN`, are
  refused. Refused by name with `ParseError::UnsupportedClause`:
  `SERIAL` types, `DEFAULT`, a schema other than `public`, `UNIQUE`. An optional
  trailing `WITH (key = value, ...)` storage-parameter clause is parsed and each
  accepted pair is recorded on `CreateTableStmt::storage_parameters` — `fillfactor`
  and `autovacuum_enabled` are PostgreSQL physical-layout / background-maintenance
  hints ferrosa has no equivalent for (it is an LSM/SSTable store: no heap pages, no
  autovacuum), so they are recorded but not applied. Any other option name is refused
  by name (`ParseError::UnsupportedStorageParameter`, `0A000`) rather than dropped;
  pgbench's `create table ... with (fillfactor=100)` is the motivating case.
- **`FOREIGN KEY` / column `REFERENCES` grammar** (parsed here; **enforced** by the
  Postgres front end — see `ferrosa-postgres`'s README and roadmap). A table-level
  `[CONSTRAINT <name>] FOREIGN KEY (<cols>) REFERENCES <parent> [(<pcols>)]` and a
  column-level `REFERENCES` both parse into `ForeignKeyConstraint` and are recorded on
  `CreateTableStmt::foreign_keys` / `AlterOperation::AddForeignKey`. The referenced-column
  list is optional: `REFERENCES parent` leaves `parent_columns` `None`, meaning the
  parent's primary key — the executor resolves it, so the AST records only what was
  written. **An FK that parses but is not enforced is a lie**: the grammar accepts only
  the referential actions the front end actually implements — the default **NO ACTION**
  and its immediate equivalent **RESTRICT** — and refuses `ON DELETE`/`ON UPDATE`
  `CASCADE`, `SET NULL`, `SET DEFAULT`, `MATCH FULL`/`PARTIAL`, `DEFERRABLE`, `INITIALLY`
  and `NOT VALID` **by name** (`ParseError::UnsupportedAlter`), so a client that asked to
  CASCADE never receives a NO ACTION constraint in its place. The five statements
  `pgbench -i --foreign-keys` emits are pinned by
  `the_five_pgbench_foreign_keys_parse`. `ferrosa-postgres` **enforces** the
  `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY` form and **refuses a `CREATE TABLE`-time
  `FOREIGN KEY` / column `REFERENCES` by name** (`0A000`) rather than accepting a constraint
  it cannot enforce — so a parsed FK is never silently left unchecked.
- Maintenance statements **parsed** (executed by the Postgres front end):
  `TRUNCATE [TABLE] t [, …]` into `Statement::Truncate`; `VACUUM [FULL]
  [ANALYZE|ANALYSE] [t]` into `Statement::Vacuum`; `ANALYZE|ANALYSE [t]` into
  `Statement::Analyze`. `TRUNCATE … CASCADE` / `… RESTART IDENTITY` are refused
  by name (no foreign keys, no sequences to honour).
- jsonb values (T-160): `Value::Jsonb(ferrosa_jsonb::JsonbValue)`, plus
  `Value::JsonPath(String)` (text until the path parser, T-162) and
  `Value::TextArray`; `ColumnType` gains `Jsonb`, `Json`, `JsonPath`, `TextArray`.
  Equality, hashing, GROUP BY, DISTINCT and hash-join keys use jsonb value
  equality (`1` == `1.0`); `sql_cmp` and `spill::canonical_cmp` use the D18
  order. Spill records carry the validated cell (base64 in JSON, validated on
  read) and `row_bytes` counts the real cell bytes. Operators, casts, SRFs and
  parsing jsonb literals are later packets.
- Transaction / session statements **parsed** (not executed here): `BEGIN`/`START`,
  `COMMIT`/`END`, `ROLLBACK`/`ABORT`, `SET`, `RESET`.
- WHERE/HAVING boolean expressions: `AND` / `OR` / `NOT` with parentheses and
  the six comparison operators `= != <> < <= > >=`. RHS is a literal, a `$N`, or
  either followed by a postfix `::type_name` cast (`oid = $1::regclass`).
- **`::` cast (`expr::type_name`).** A POSTFIX cast, so it binds tighter than the
  operator beside it: `oid = $1::regclass` is `oid = ($1::regclass)`, and
  `'a' || 'b'::regclass` is `'a' || ('b'::regclass)`. The name may be bare
  (`::regclass`) or schema-qualified (`::pg_catalog.regclass`). The parser records
  the target (`CastTarget`); its **semantics** are the front end's (see
  `ferrosa-postgres`): `::regclass` resolves a relation name to the `pg_class.oid`
  of the relation it names, so `oid = $1::regclass` compares like PostgreSQL and an
  unresolvable name is an error, never a zero OID. Only `regclass` is implemented;
  **any other target is refused by name** (`ParseError::UnsupportedCast`, `0A000`)
  rather than accepted and ignored, and the `CAST(x AS t)` spelling is likewise
  refused by name (`ParseError::UnsupportedCastExpr`) — never mis-parsed as a column
  named `CAST`. A lone `:` is still a loud `bad token: :`: the `::` arm consumes both
  colons, a single one falls through to the catch-all.
- Aggregates: `COUNT(*)`, `COUNT(col)`, `SUM`, `MIN`, `MAX`, `AVG`. The derived
  output type is **PostgreSQL's RESULT type**, not the argument's engine type:
  `COUNT`/`COUNT(col)` ⇒ `BigInt` (int8); `SUM(int2|int4)` ⇒ `BigInt` (int8),
  `SUM(int8|numeric)` ⇒ `Numeric`, `SUM(float4|float8)` ⇒ `Float` (float8);
  `AVG(int2|int4|int8|numeric)` ⇒ `Numeric`, `AVG(float4|float8)` ⇒ `Float`;
  `MIN`/`MAX` ⇒ the argument's engine type. A `Numeric` result has no
  numeric-valued engine result yet and no binary codec, so the PostgreSQL front
  end refuses to encode it (`0A000`) rather than mislabel the bytes.
- Literals: int, float, string (with `''` escape), `TRUE`/`FALSE`/`NULL`, `$N`
  params, and typed literals `TIMESTAMP/DATE/TIME/INET/NUMERIC(=DECIMAL) '...'`.

**Value model** (`types`): `Null`, `Int(i64)`, `Text`, `Bool`,
`Float(OrderedFloat<f64>)`, `Uuid`, `Bytea`, `Timestamp(i64 µs)`, `Date(i32 days)`,
`Time(i64 µs)`, `Inet(IpAddr)`, `Numeric { unscaled: BigInt, scale }` (normalized,
arbitrary precision). `Value::sql_cmp` implements three-valued comparison (NULL or
type-mismatch or NaN ⇒ UNKNOWN), with Int↔Float promotion and value-aligned
numeric compare. A `Numeric` also compares with `Int` and `Float` by value
(t_f18876d4): PostgreSQL has one numeric comparison domain, so `WHERE n = 1`
matches a `numeric` holding `1`. Without those two arms the comparison was
UNKNOWN, the predicate false, and the query returned no rows — a silent wrong
answer. Both are exact: an `Int` is widened to the numeric it is rather than
through `f64`, and a `Float` is compared through its exact binary value
(`mantissa * 2^exp`), so `0.1::numeric` is not equal to the `f64` nearest 0.1 and
a value beyond 2^53 is not rounded into equality with its neighbour.

**Operators** (`exec`): `seq_scan`, `filter`, `project`, `hash_join` (inner
equi-join; NULL keys never match), `sort` (stable, multi-key, Postgres NULL
placement: ASC⇒NULLS LAST, DESC⇒NULLS FIRST; the comparison is `Value::sort_cmp`, a total order with NaN above every number, as PostgreSQL sorts), `hash_aggregate` (first-seen group
order; ungrouped-empty yields one row), `dedup` (DISTINCT, first-occurrence
order), `limit_offset`.

Ungrouped aggregates consume each owned row once using one accumulator set;
`COUNT(*)` does not sort, retain payloads, or use spill storage. The storage
provider still decodes visible rows and reconciles MVCC before feeding this
operator; this is not a metadata-only count. Grouped aggregates retain the
bounded sort/spill path. Projection moves owned text/blob values, reuses the
row vector for an identity prefix, and clones only additional occurrences of a
repeated output column. Ownership regressions are covered by
`tests/projection_ownership.rs` and `tests/scalar_aggregate.rs`.

**Spill** (`spill`): the four BLOCKING operators — `sort`, `hash_aggregate`,
`hash_join` and `dedup` — cannot emit a first row before consuming their whole
input, so they **spill to disk** rather than buffering it (forge `t_50d99192`).
They reuse `ferrosa_storage::external_sort::ExternalSorter`, the same bounded
external merge sort behind `ferrosa-cql` and `ferrosa-graph`: accumulate to a
byte threshold, spill sorted runs, cascade-merge to a bounded fan-in, k-way merge
on finish, fail loud on any spill/merge I/O error.

- **Nothing caps a result.** The only knob is a resident-BYTES threshold — a work
  bound. A query that could be answered is never refused or truncated.
- **Temp location is configurable per node**: inject a `SpillReserver`, or set
  `FERROSA_SQL_TEMP_DIR`; the threshold follows the storage engine's
  `FERROSA_RANGE_SPILL_THRESHOLD_*`.
- **Concurrent operators share one budget**: every operator built from a
  `SpillCtx` charges the storage engine's node-wide `SpillPool` (overridable with
  `SpillCtx::with_pool`), so three concurrent sorts hold one budget between them,
  not three. When the pool is full, a join's `ReplayBuffer` keeps its group in
  memory up to the pool floor (`SpillCtx::with_floor`, default
  `min(1 MiB, threshold)`) and then moves it to disk; it also moves it when it
  holds more than its fair share of an exhausted pool. Row size is
  `row_retained_bytes` (slots and buffer capacity).
- **Cancellation and cleanup share one path**: the temp directory is held by a
  `TempSortTableReservation` moved into the output stream, so dropping the stream
  — exhausted, cancelled or abandoned — removes it. `sweep_orphaned_temp_dirs`
  reclaims what a killed process left behind, and runs once on first use.
- **Output order is unchanged.** Each sort-based operator restores the in-memory
  operator's order with a second sort on the arrival tag, so first-seen group
  order, DISTINCT first-occurrence order and the join's left-input order all
  survive. Grouping and DISTINCT sort under a type-aware total order consistent
  with `Value`'s structural `Eq`, never under `sql_cmp` (which would merge
  `Int(1)` with `Text("1")`).

**Planner** (`plan`): `execute`, `execute_with` (caller-supplied spill context),
`describe` (RowDescription shape without running
operators), `infer_param_types` (extended-protocol ParameterDescription).
Fail-loud binding: unknown table/column, ambiguous unqualified column, unknown
qualifier, non-grouped column, aggregate-in-WHERE, invalid ORDER BY ordinal, and
missing `$N` parameter all return a typed `ExecError`; a spill/merge I/O failure
returns `ExecError::Spill` (SQLSTATE `58030` on the wire) rather than a short
result.

## How it works

```
parse_statement ─▶ Statement (ast)
                     └─ Select(SelectStmt) ─▶ execute(stmt, catalog, schema, params)
                                                 │ resolve_scope (bind via Catalog)
                                                 │ seq_scan [→ hash_join*] → filter
                                                 │ → simple project | hash_aggregate*
                                                 │ → dedup* → sort* → limit_offset
                                                 ▼
                                              RowSink::columns, then ::row per row
```

`*` marks a blocking operator: it spills to disk past the context's byte
threshold and streams its output. The pipeline is drained one row at a time into
a `RowSink` (`execute_streaming`), so a caller that forwards rows holds O(batch),
not O(result); the sink may block for backpressure and may stop the query early
with `ControlFlow::Break`. An `Err` after rows were delivered means the delivered
rows are an incomplete result and MUST be reported. `execute`/`execute_with`
gather the rows into a `QueryResult` for tests and tools — they hold the whole
result and are not for the wire (FMEA SQL-12, `t_f348ba0b`).

`open_cursor` returns the same pipeline as a pull-based `RowCursor` instead of
pushing it into a sink. The cursor owns everything it reads (its scans, copies
of the predicates and parameters) and is `Send`, so a caller that wants rows on
demand can hold it between pulls without holding a thread and pull the next
chunk on any thread. The PostgreSQL front end does this for portals suspended
by `max_rows` (FMEA SQL-13). To make that possible, `TableProvider::scan` returns
an owned, `Send` iterator, and `RowStream`/`TryRowStream` are `Send`.

## Public API (key entry points)

| Area | Items |
|------|-------|
| Parse | `parse`, `parse_statement`, `ParseError` |
| AST | `Statement`, `SelectStmt`, `InsertStmt`, `UpdateStmt`, `DeleteStmt`, `CreateTableStmt`, `DropTableStatement`, `TruncateStatement`, `VacuumStmt`, `AnalyzeStmt`, `Expr`, `Operand`, `Term`, `CastTarget`, `Projection`, `SelectItem` (with `SelectItem::alias()`), `OrderItem`, `ScalarItem`, `ScalarValue`, `AggArg`, `AdvisoryCall`, `AdvisoryOp`, `AdvisoryKey` |
| Plan | `execute_streaming`, `RowSink`, `open_cursor`, `RowCursor`, `execute`, `execute_with`, `describe`, `infer_param_types`, `QueryResult`, `ExecError` |
| Operators | `seq_scan`, `filter`, `project`, `hash_join`, `sort`, `hash_aggregate`, `dedup`, `limit_offset`, `fallible`, `try_filter`, `try_project`, `Predicate`, `CmpOp`, `AggFunc`, `SortKey`, `SortDir`, `RowStream`, `TryRowStream` |
| Spill | `SpillCtx`, `SpillReserver`, `DirReserver`, `SpillStats`, `SpillError`, `default_temp_root`, `sweep_orphaned_temp_dirs` |
| Catalog | `Catalog`, `MapCatalog`, `SharedTable`, `TableProvider`, `InMemoryTable` |
| Types | `Value`, `Row`, `Column`, `ColumnType`, `RelSchema` |

## Dependencies

**Calls** (ferrosa crates this depends on): `ferrosa-storage`, for the
bounded external merge sort and the cancellable temp-table reservation the
blocking operators spill through, and `ferrosa-jsonb`, for validated JSON values.
Nothing else from storage is used, and the engine
still carries its own `Value`/`Row`/`RelSchema` model — it does not adopt
`CqlValue`.

This is a deliberate change from the crate's original standalone-leaf position
(forge `t_50d99192`): reimplementing an external merge sort here to preserve the
leaf status would have duplicated machinery `ferrosa-cql` and `ferrosa-graph`
already share, and duplicated its failure handling with it.

External crates: `ordered-float` (total-order `f64` for join/group keys),
`num-bigint` (arbitrary-precision `Numeric`), `uuid`, `serde` + `serde_json` (spilled runs are
length-prefixed JSON records), `tracing`. Dev-only: `tempfile` and `libc` —
`libc` because `tests/spill_operators.rs` raises the process soft
`RLIMIT_NOFILE` to its hard limit (see the Tests section).

**Called by**: `ferrosa-postgres` — lowers parsed SQL onto this engine's
operators and serves results over the Postgres wire.

## Tests

In-crate unit tests (no `#[ignore]`, no live-infra): `exec.rs`, `parser.rs`,
`plan.rs`, `types.rs`, `catalog.rs`, `spill.rs` — 223 total. They cover
NULL/Kleene logic, sort NULL placement, aggregate edge cases, numeric
normalization, join key resolution, binder fail-loud paths, the SELECT-list
`AS` output alias (parser and `describe`), the `TRUNCATE` /
`VACUUM` / `ANALYZE` grammar (including the named refusals), and the spill
module's orders, replay buffer and orphan sweep.

`tests/spill_operators.rs` (13 tests, including a negative control that proves
the budget assertions fail when the threshold is unreachable) holds the per-operator spill invariant:
given an input larger than the threshold, the operator returns EVERY row, peak
resident rows stay an order of magnitude below the rows processed, output order
is unchanged, a dropped stream removes its temp directory, and a reservation
failure is loud.

Every test there forces thousands of spilled runs and a sort's cascade merge
holds up to `MERGE_FANIN` (64) run files open at once. libtest runs a binary's
tests as threads in ONE process, so a dozen concurrently spilling tests need on
the order of 800 descriptors; on a host whose soft `RLIMIT_NOFILE` is the macOS
default of 256 that fails a *correct* merge with `EMFILE`. The binary therefore
raises the soft limit to the hard limit once (`raise_fd_limit()`), so the suite
measures spill behaviour, not the shell's descriptor default. CI runs the suite
under nextest (one process per test) and never shares the budget.

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, data flow
- [FMEA / known issues](specs/fmea.md) — supported surface vs gaps, ranked by RPN
- [Roadmap](specs/roadmap.md) — Now / Next / Later

## Transaction clock syntax and types (t_6b946676)

The no-FROM scalar grammar recognizes bare `CURRENT_TIMESTAMP` alongside zero-arg
`now()`, including mixed lists and aliases. It preserves function AST nodes:
parsing never reads a clock. The PostgreSQL frontend owns transaction/statement
clock evaluation. `ColumnType::TimestampTz` distinguishes timestamp-with-time-zone
results from `ColumnType::Timestamp`; both carry `Value::Timestamp` microseconds,
with the column type supplying temporal interpretation and wire typing. This
adds no new dependency. Table projections and precision arguments are unchanged.

## Single-row COUNT pushdown

Eligible unfiltered, single-table `COUNT(*)` calls the optional `TableProvider::count_all` capability before opening a row cursor. Aliases, BIGINT overflow checking, LIMIT and OFFSET retain normal semantics. WHERE, joins, grouping, HAVING, DISTINCT, ORDER BY and COUNT(expression) use the ordinary executor. Unsupported capabilities return `None`; a source error fails the statement rather than falling back to a potentially different answer.

## Immutable scalar scan values

`Value::Text` is immutable `ferrosa_common::SharedText`; `Value::Bytea` is immutable `CellBytes`. Clone and repeated projection share payload backing. Comparisons, ordering, hashing and JSON spill representation retain value semantics, with legacy string/byte-array fixtures. Construct owned strings and vectors with `.into()` to transfer their buffers. Mutable string/byte transformations create new values explicitly. The direct dependency on ferrosa-common supplies these shared value types.

## Predicates, ordering and scalar expressions

Text predicates support `LIKE` and `NOT LIKE` with percent, underscore and the default backslash escape. Underscore matches one Unicode scalar. Explicit `NULLS FIRST` and `NULLS LAST` apply independently to each sort key. A column may be named `by`.

The scalar evaluator supports decimal rounding and division, ceiling, floor, square root, power, `split_part`, `version()`, `to_jsonb` and `jsonb_build_object`. The general query path also supports comma joins, cross joins, `generate_series` and `date_trunc`.

The two-argument integer `generate_series` source yields rows lazily, including the upper bound. A NULL bound or descending range yields no rows. Downstream sorts and joins can still buffer input.

## PostgreSQL SELECT coverage

The general SELECT path supports aliased non-lateral derived tables, FULL and
RIGHT joins, matching-type UNION, UNION ALL, EXCEPT and INTERSECT, and linear
recursive UNION ALL queries with a single seed row. Scalar subqueries inherit
the first projected name. Scalar expressions include Unicode substring and
position, trim, replace, concat, date subtraction and day offsets, scientific
notation, one-based array subscripts, array length, cardinality, scalar append
and jsonb containment. A single UNNEST without FROM can produce rows.

Plain projections support row_number, rank, one-row lag and running sum over
column keys with the default RANGE frame. A single ungrouped aggregate may
use FILTER. Ungrouped string_agg with a literal delimiter, bool_and and bool_or
can share one input ordering and one output row. Combined string output is
limited to 16 MiB. Unsupported grouped and mixed aggregate shapes return errors.

CREATE TABLE maps serial and serial4 to a non-null integer with a generated
default. The standalone PostgreSQL listener allocates its values. Bigserial
continues to map to a generated bigint. Smallserial remains unsupported.

The CREATE INDEX parser accepts one HNSW vector key with an explicit cosine,
inner product or L2 operator class. It rejects nondefault build parameters,
partial HNSW indexes and unsupported operator classes.

### Built-in extension syntax

`CREATE EXTENSION [IF NOT EXISTS] vector` parses as a typed statement.
Unquoted names fold to lowercase. Quoted names must match exactly.
The PostgreSQL listener handles privileges and persistence. Other names,
extension options, ALTER EXTENSION and DROP EXTENSION are unsupported.

## Single-list IVFFlat

The IVFFlat grammar requires one vector_l2_ops key and one explicit
`WITH (lists=1)` clause. The listener can request a full-precision single-list
scan for an ascending L2 distance with a literal LIMIT. Other vector operators
continue to use the exact SQL expression evaluator.

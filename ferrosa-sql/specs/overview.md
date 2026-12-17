---
crate: ferrosa-sql
status: implemented
last_updated: 2026-12-05
executive_summary: >
  The bespoke relational query engine (lexer + recursive-descent parser, binder/
  planner, Volcano-style physical operators) behind Ferrosa's Postgres front-end.
  Decision D3: NO DataFusion / Arrow — the crate owns its own value model,
  three-valued NULL (Kleene) logic, and C-collation ordering so semantics are
  auditable end-to-end. Its blocking operators (sort, hash aggregate, join build,
  DISTINCT dedup) spill to disk through ferrosa-storage's bounded external merge
  sort, and uses ferrosa-jsonb for validated JSON values.
---

# ferrosa-sql — Architecture Overview

## Purpose & boundary

`ferrosa-sql` turns a SQL string into a `QueryResult` over an abstract row
source. Its boundary is narrow and explicit: it knows the SQL **subset** it
parses, a `Value`/`Row`/`RelSchema` model it computes over, and a `Catalog` /
`TableProvider` contract for pulling rows. It knows **nothing** about the Postgres
wire protocol, transactions (those route through Accord in the front-end),
storage framing, or S3 — those belong to `ferrosa-postgres` and the storage
layer.

Decision **D3**: build a bespoke engine rather than embed DataFusion, so the type
system, NULL semantics, and row ordering are owned. The engine is deliberately
small — a first-milestone (M1) slice centered on single-table scans plus one
inner equi-join — and widens outward.

## Module map

| Module | LoC | Responsibility |
|--------|-----|----------------|
| `types` (`src/types.rs`) | ~488 | `Value` enum, `Row`, `Column`, `ColumnType`, `RelSchema`; `Value::sql_cmp` three-valued comparison + numeric normalization |
| `exec` (`src/exec.rs`) | ~900 | Physical operators: streaming `seq_scan`, `filter`, `project`; **blocking, spilling** `hash_join`, `sort`, `hash_aggregate`, `dedup`; `limit_offset`, `Predicate`, `CmpOp`, `AggFunc` |
| `spill` (`src/spill.rs`) | ~700 | Spill backing for the blocking operators: `SpillCtx`/`SpillReserver` (per-node temp location), `SpillSort` over `ferrosa_storage::ExternalSorter`, `ReplayBuffer` (the join's replayable inner group), `canonical_cmp` (type-aware total order for grouping/DISTINCT), orphan sweep |
| `parser` (`src/parser.rs`) | ~3888 | Hand-written lexer + recursive-descent parser; `parse`, `parse_statement`, `ParseError`, typed-literal parsing; `Tok::Plus`/`Tok::Minus` (lexed AFTER the numeric-literal arm, so `-123` stays one literal) and the `parse_set_add`/`parse_set_mul`/`parse_set_primary` SET-expression grammar |
| `parser_ddl` (`src/parser_ddl.rs`, child of `parser`) | ~430 | `CREATE TABLE` (Ecto subset, D10): PG type map, PRIMARY KEY merge/validation, optional `WITH (key = value, ...)` storage parameters recorded on the AST, typed refusal of out-of-scope clauses; also the `COPY ... FROM STDIN` option list (incl. the recorded-no-op `FREEZE`). Parse only |
| `plan` (`src/plan.rs`) | ~1598 | Binder + planner: `execute`, `describe`, `infer_param_types`; scope resolution, Kleene WHERE/HAVING eval, `ExecError` |
| `ast` (`src/ast.rs`) | ~737 | Logical AST: `Statement`, `SelectStmt`, DML statements, `Expr`, `Operand`, `Projection`, `OrderItem`; `UpdateStmt::assignments: Vec<(String, SetExpr)>` where `SetExpr{Value,Column,Binary}` + `ArithOp{Add,Sub,Mul}` model an arithmetic `SET` read-modify-write (`references_column`, `collect_params`) |
| `general::upsert` (`src/general/upsert.rs`) | ~320 | `compile_conflict_update` / `ConflictUpdate`: an `ON CONFLICT DO UPDATE SET` list (`ConflictAction::Update(Vec<(String, ScalarExpr)>)`) compiled by the general planner's compiler, existing row as the inner scope under the table's name, `excluded` one scope out; `eval` per conflicting row, `param_types` for `ParameterDescription` |
| `general::extract` (`src/general/extract.rs`) | ~190 | `EXTRACT(field FROM source)` (parsed as `extract('field', source)`, numeric) and `date_part` (float8) over timestamp/date/interval; exact microsecond arithmetic; unknown field 22023, known-but-unsupported 0A000. `timestamp - timestamp` (`eval::timestamp_difference`) is the interval it measures |
| `catalog` (`src/catalog.rs`) | ~81 | `Catalog` trait + `MapCatalog`; name → provider resolution (fail-loud on miss) |
| `provider` (`src/provider.rs`) | ~39 | `TableProvider` scan contract + `InMemoryTable` |

## Data flow

**Execute path** (table query):

```mermaid
flowchart TD
  SQL["SQL string"] --> P["parse_statement"]
  P --> ST["Statement::Select(SelectStmt)"]
  ST --> EX["execute(stmt, catalog, schema, params)"]
  EX --> SC["resolve_scope: bind FROM/JOIN via Catalog"]
  SC --> SCAN["seq_scan(from)"]
  SCAN --> J["hash_join(scan(join))  (optional inner equi-join)"]
  J --> F["filter: Kleene WHERE eval, keep Some(true)"]
  F --> A{"aggregate mode?"}
  A -->|yes| AGG["hash_aggregate + HAVING + project"]
  A -->|no| PRJ["project (DISTINCT dedup if asked)"]
  AGG --> SRT["sort (ORDER BY)"]
  PRJ --> SRT
  SRT --> LO["limit_offset"]
  LO --> QR["RowSink: columns, then row by row"]
```

Aggregate mode is entered iff `GROUP BY` is present, `HAVING` is present, or any
select item is an aggregate. `describe` and `infer_param_types` reuse
`resolve_scope` to derive the output column shape / parameter types **without**
scanning rows — so the Postgres extended-query path can answer `RowDescription`
and `ParameterDescription` before binding parameters.

## Key invariants

1. **Three-valued (Kleene) NULL logic.** `Value::sql_cmp` returns `None`
   (UNKNOWN) for NULL operands, type mismatches, or NaN. WHERE keeps only
   `Some(true)`; `AND`/`OR`/`NOT` follow Kleene tables (`kleene_and`/`kleene_or`).
   NULL join keys never match; `NULL = NULL` is UNKNOWN, not true.
2. **C-collation / total ordering for sort + keys.** `sort` is stable and
   multi-key with Postgres NULL placement (ASC ⇒ NULLS LAST, DESC ⇒ NULLS FIRST).
   `Float` is wrapped in `OrderedFloat` so `Value` keeps `Eq`/`Hash`/`Ord` and is
   usable as a hash-join / group key.
3. **Normalized `Numeric` equality.** `Value::numeric` strips trailing decimal
   zeros so `1.50` and `1.5` are the same `Value` (correct GROUP BY / DISTINCT /
   join-key behavior); `sql_cmp` aligns scales via `BigInt` (no float).
4. **Fail loud at the binder, never empty-on-missing.** A missing table/column,
   ambiguous unqualified column, aggregate-in-WHERE, non-grouped column, or
   unbound `$N` returns a typed `ExecError` — the catalog must not substitute an
   empty relation for a missing table.
5. **No second SQL engine / no DataFusion.** Decision D3 — the value model and
   semantics live here once.

## Position in the dependency graph

Depends on `ferrosa-storage` for spilling and `ferrosa-jsonb` for validated JSON
values, plus `ordered-float`, `num-bigint`, `uuid`, `serde`, `serde_json`,
and `tracing`. Depended on by
`ferrosa-postgres`. See the [root crate index](../../specs/crates.md) for the
full graph.

## Transaction clock syntax and types (t_6b946676)

The no-FROM scalar grammar recognizes bare `CURRENT_TIMESTAMP` alongside zero-arg
`now()`, including mixed lists and aliases. It preserves function AST nodes:
parsing never reads a clock. The PostgreSQL frontend owns transaction/statement
clock evaluation. `ColumnType::TimestampTz` distinguishes timestamp-with-time-zone
results from `ColumnType::Timestamp`; both carry `Value::Timestamp` microseconds,
with the column type supplying temporal interpretation and wire typing. This
adds no new dependency. Table projections and precision arguments are unchanged.

### Casts in `INSERT ... VALUES` and `timestamptz` input (t_59df79e5)

A VALUES item takes postfix `::type` casts (`Parser::parse_values_item`). `regclass`
stays `ScalarValue::Cast` (front-end semantics); any other name must resolve through
the general planner's cast table (`cast_target_type`) and becomes
`ScalarValue::TypeCast { ty: ColumnType }`, or the parse fails `UnsupportedCast`.
`cast_value` exposes the general evaluator's `cast` so the front end applies the same
conversion. Text cast to `timestamptz` applies a numeric offset (`±HH`, `±HH:MM`,
`±HHMM`, up to 15:59); `timestamp` still refuses a non-UTC offset (`0A000`).

### Scalar accumulation and projection ownership

Without GROUP BY, `hash_aggregate` updates one accumulator set while borrowing
each owned row, then releases that row. It performs no sort or spill, including
over empty input; source and arithmetic errors remain errors. Upstream storage
still decodes rows and applies MVCC, so COUNT is not a constant-time metadata
lookup. Grouped aggregation continues to spill under its memory budget.
Projection transfers owned values into their final output occurrence. Repeated
columns fork only additional occurrences; identity-prefix projections reuse the
input row vector. This removes payload copies on ordinary bounded SQL scans.

## Single-row COUNT pushdown

Eligible unfiltered, single-table `COUNT(*)` calls the optional `TableProvider::count_all` capability before opening a row cursor. Aliases, BIGINT overflow checking, LIMIT and OFFSET retain normal semantics. WHERE, joins, grouping, HAVING, DISTINCT, ORDER BY and COUNT(expression) use the ordinary executor. Unsupported capabilities return `None`; a source error fails the statement rather than falling back to a potentially different answer.

## Immutable scalar scan values

`Value::Text` is immutable `ferrosa_common::SharedText`; `Value::Bytea` is immutable `CellBytes`. Clone and repeated projection share payload backing. Comparisons, ordering, hashing and JSON spill representation retain value semantics, with legacy string/byte-array fixtures. Construct owned strings and vectors with `.into()` to transfer their buffers. Mutable string/byte transformations create new values explicitly. The direct dependency on ferrosa-common supplies these shared value types.

## Predicates, ordering and scalar expressions

The parser binds concatenation before pattern comparison. Negation wraps the comparison to preserve SQL NULL semantics. Evaluation keeps borrowed character iterators for the input, pattern and last wildcard. Both memory and spill sorting use the same comparator for explicit null placement.

Exact vector distance is a scalar operation. Ordering by distance computes a sort key alongside the projection. This path does not implement approximate indexes. Numeric operations on floating-point inputs retain the precision limits of those inputs.

The two-argument integer `generate_series` source yields rows lazily, including the upper bound. A NULL bound or descending range yields no rows. Downstream sorts and joins can still buffer input.

## Set operations and advanced projections

The parser lowers a derived source into a private CTE. Set operations compile
both input queries against the catalog and require the same column types.
UNION ALL chains their streams. UNION deduplicates the chain. EXCEPT and
INTERSECT sort tagged rows in canonical order to compare membership including
NULLs. A recursive CTE supports a single no-FROM seed and one scalar SELECT
over the previous row, using a lazy working row. LIMIT can stop the iteration.

RIGHT and FULL joins sort matched right-side sequence numbers and merge them
against a final replay, preserving unmatched duplicates. Window projection
sorts on hidden partition and order keys. The default running SUM frame
replays peers with their shared total. Sorts and replay buffers share the
statement spill context. Explicit window frames and arbitrary window
expressions are outside this grammar.

A sole global FILTER is combined with WHERE before aggregation. Ungrouped
boolean and text aggregates use a separate ordered fold over projected
arguments and skip SQL NULLs. A 16 MiB combined output limit bounds the
text held in memory. JSONB containment reads the validated object and array
views recursively. Subscription and string functions count array elements
and Unicode characters from one.

Serial column definitions preserve the integer width in ColumnDef. The serial
flag routes omitted values to the listener's allocator. A serial column cannot
also declare an explicit DEFAULT or an array type.

CreateIndexStmt carries the explicit vector operator class for HNSW. The
parser permits m=16 and ef_construction=64 once each. The PostgreSQL adapter
checks the bound column and passes these fixed builder settings to storage.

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

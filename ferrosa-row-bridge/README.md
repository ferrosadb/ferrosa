# ferrosa-row-bridge

> The single canonical CQL row codec + `Partition`→row decomposition, shared
> byte-for-byte by both query front-ends (`ferrosa-cql` and `ferrosa-postgres`).

## What this crate is

`row::build_row_reusing` lets batched SQL inserts borrow the preceding
storage row. Matching fixed-width and text cells share immutable bytes only
after comparing the column index and encoded bytes. Each new row gets its own
timestamps, TTLs and tombstones. A miss uses the regular encoder.

A small, dependency-light crate that owns the **storage-row encode/decode** and
the **`Partition` → result-row decomposition** that the CQL and Postgres
front-ends *must* agree on exactly. The logic originally lived inside
`ferrosa-cql`; it was extracted here (decision **D10**) so `ferrosa-postgres`
can reuse the *identical* encoder/decoder **without** depending on the ~54k-LOC
`ferrosa-cql` crate. Duplicating this logic would risk silently-divergent row
ordering — the top FMEA risk for the SQL front-end — so it lives here once.

## What's implemented

- **CQL wire codec** — `encode_value` / `decode_value` for the scalar CQL types
  (int family, text/ascii, bool, float/double, uuid/timeuuid, blob, timestamp,
  date, time, duration, inet, decimal, varint). Duration components use
  Cassandra's signed leading-ones vint encoding and reject trailing bytes.
- **CQL type-name parser** — `parse_cql_type` / `parse_cql_type_in_keyspace`.
- **Write-direction row assembly** — `build_decorated_key` (single + composite
  partition keys), `build_row`, `build_delete_row`, `encode_clustering`. The
  row builders take a `RowKey`: `RowKey::partition()` or `RowKey::row(names,
  values)`, which refuses by column name a key that storage would read as the
  partition (an empty lone clustering value, a null, a missing column) or that
  does not fit its length prefix (t_2f8f982c). A
  single fixed-width key column is encoded on the stack, so the key is its one
  allocation; `build_decorated_key_owned` takes the values by value and moves a
  single blob column's buffer into the key (no copy after the frame decode,
  t_7a1e2cc3).
- **Collection (CRDT per-element) cells** — `build_collection_cells` encodes a
  `col = col ± {..}` collection assignment as read-free per-element cells
  (set element / map key / list TimeUUID paths); `assemble_collection` /
  `assemble_column_cells` are the read-side inverse (reconcile-by-path LWW +
  assemble). A cell that fails to decode is an `AssembleError` (never `None`) and
  bumps `corrupt_element_count()`. Lives here so the read path can assemble complex columns without an
  up-dependency on `ferrosa-cql`; `ferrosa-cql::collection_cells` re-exports it.
- **Read-direction decomposition** — `partition_to_rows`,
  `partition_to_rows_with_storage_mapping`, `partition_to_rows_with_clustering`,
  `write_partition_raw_rows_with_storage_mapping`, plus `decode_pk` /
  `decode_clustering` and the liveness helpers `cell_is_live` / `ldt_is_expired`.
  `pk_components` splits a key into slices borrowed from it; the two raw
  writers use it, so a raw read never copies the partition key.
  A partition's `static_row` is overlaid on every clustered row
  (`overlay_static_cells`, cell last-write-wins by `(ordinal, path)`); cell
  ordinals are storage's flat space, statics first (t_65661473).
- **`RowDecodeError`** — returned by every read-direction function when a stored
  key or cell is corrupt: carries column, partition key and reason, and the
  caller attaches the table (`in_table`). Reads fail; they never yield NULL.
  Its fields sit behind one `Box`, so the per-row `Result<_, RowDecodeError>`
  is pointer-sized (was 104 bytes); `row_decode_error_is_small` pins it.
- **`RowBridgeError`** — a minimal stand-in error; `ferrosa-cql` provides
  `From<RowBridgeError> for CqlError` at its re-export boundary. It is one
  pointer (a boxed message plus optional `JsonbFault`; was 56 B), read through
  `message()` / `jsonb_fault()`. `AssembleError` is likewise
  `AssembleError(Box<AssembleErrorInfo>)` with `Deref` to the info (was 56 B),
  so decode `Result`s stay within the 16-byte register return (t_6e068600).

## How it works

Three modules:

- **`codec`** (`src/codec.rs`) — value ↔ CQL wire bytes + the type-name parser.
- **`collection`** (`src/collection.rs`) — CRDT per-element collection cell
  builder + read-side assembly (see above).
- **`row`** (`src/row.rs`) — partition/clustering key decoders, the read-path
  decomposition (tombstone/TTL skipping, storage-order → table-order mapping),
  and the write-path row builders.

`ferrosa-cql` re-exports these at their original public paths
(`ferrosa_cql::types::{encode_value, decode_value}`,
`ferrosa_cql::bridge::{build_decorated_key, build_row, …}`), so its internal
callers are unaffected. `ferrosa-postgres` calls them directly.

## Public API (key entry points)

| Area | Functions |
|------|-----------|
| Codec | `encode_value`, `decode_value`, `parse_cql_type`, `parse_cql_type_in_keyspace` |
| Write rows | `build_decorated_key`, `build_decorated_key_owned`, `build_row`, `build_delete_row`, `encode_clustering` |
| Read rows | `partition_to_rows[_with_storage_mapping|_with_clustering]`, `decode_pk`, `pk_components`, `decode_clustering` |
| Liveness | `cell_is_live`, `ldt_is_expired` |
| Error | `RowBridgeError` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-common`** — `CqlValue`, `CqlType`, `DecoratedKey`, `PartitionKey`,
  `CellValue` (the shared type model it encodes/decodes).
- **`ferrosa-sstable`** — `Partition`, `Row`, `LivenessInfo`, `DeletionTime` (the
  storage row shapes it builds and decomposes).
- **`ferrosa-schema`** — keyspace/type resolution for `parse_cql_type_in_keyspace`.

External: `num-bigint`, `uuid`, `tracing`. **Never** depends on `ferrosa-cql`.

**Called by** (crates that depend on this):

- **`ferrosa-cql`** — re-exports the codec + decomposition at their original paths.
- **`ferrosa-postgres`** — reuses the exact write/read codec for its DML + reads.
- **`ferrosa-storage`** — uses `decode_clustering` to split composite
  clustering-key bytes for clustering-column secondary indexes (t_430c4188).

## Tests

Duration wire compatibility is covered in-crate with a Cassandra protocol
vector and a trailing-byte rejection test. Most canonical codec/row unit tests
still live in `ferrosa-cql`'s `bridge` module; moving the remainder is a tracked
gap — see [specs/fmea.md](specs/fmea.md) and [specs/roadmap.md](specs/roadmap.md).

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, data flow
- [FMEA / known issues](specs/fmea.md) — failure modes + gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later

> T-022: `TypeParser` resolves scalar names through `ferrosa_common::cql_type::names`; it keeps only the type grammar.

## jsonb (T-150)

`encode_value` writes the canonical jsonb cell bytes; `decode_value` validates them (`JsonbValue::from_bytes`) and a corrupt cell is an error, never NULL. jsonb nests in list, map value, tuple and UDT (D21). `parse_cql_type*` accept `jsonb` and refuse `set<jsonb>`, `map<jsonb, _>` and `vector<jsonb, _>` at parse (T-150).

Refusals are typed (T-151): `decode_value` validates once and returns a `RowBridgeError` carrying a `JsonbFault`, either `CorruptJsonb { reason, len }` or `UnknownEnvelope { byte, len }` (a future codec version, distinct from corruption). The fault survives collection/UDT nesting through `AssembleError` into `RowDecodeError::jsonb_fault()` (column from `column()`, table from `in_table`), and reaches clients as `CqlError::CorruptCell`, never NULL. `corrupt_jsonb_count()` counts refusals (M10).

## Single-row COUNT pushdown

Row visibility delegates to the SSTable `Row::is_visible_at` predicate, keeping TTL and row-deletion visibility identical between SQL row decoding and the single-row metadata count path. This changes ownership of the shared predicate, not its visibility rules.

## Immutable scalar scan values

Scalar text/blob values retain immutable cell backing through borrowed and consuming row decoders. Consuming simple rows with unique ordered column ordinals and no nonempty static row also avoid the per-row grouping map; static rows, collection-element paths and duplicate/noncanonical ordinals retain existing assembly. UTF-8, TTL, tombstone and corruption behavior still fail or filter through the same typed row-error contract. PostgreSQL and CQL can move `SharedText`/`CellBytes` into their runtime values without converting them back to String/Vec. Collection reconstruction and actual value transformations can still allocate.

The PostgreSQL consumer pulls owned rows lazily from `OwnedPartitionRows`, without collecting a second decoded partition buffer. A decoding failure terminates the iterator and records a statement failure; a streamed prefix never becomes a successful truncated result.

## Projected scans (t_f78d3899)

`projected_storage_to_table(storage_to_table, wanted)` is the mapping to decode a
projected scan with: ordinals outside `wanted` map to `usize::MAX`, so the
value-elided cells a projected read carries for liveness are never decoded.

## Cell metadata and list paths

The row visitor lets keyed CQL projections inspect source cells while
decoding the row. It borrows storage rows for the duration of the visit.
List prepends generate time UUID paths in reverse write order while preserving
element order within a single prepend.

## Native UDT fields

A non-frozen UDT assembles live cells by the two-byte position in the
declared field list. Missing sibling fields are null. If all fields have been
deleted or expired the column itself is null. A frozen UDT continues to
decode as one whole value.

## Immutable row images

Use `codec::decode_value_owned` when a cell already owns its bytes. The text and blob
decoders retain the immutable cell across PostgreSQL MVCC images. The borrowed wire
decoder remains available for transient buffers.

## Batch allocation behavior

Row construction uses inline cell backing for fixed-width scalars and shares blob
owners. Other values retain their normal wire encoding. Tombstones, expiration
metadata and column ordering are unchanged.

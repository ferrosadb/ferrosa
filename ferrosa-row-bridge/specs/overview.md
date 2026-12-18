---
crate: ferrosa-row-bridge
status: implemented
last_updated: 2026-06-19
executive_summary: >
  The canonical CQL row codec and Partition→row decomposition, extracted from
  ferrosa-cql (decision D10) so the CQL and Postgres front-ends share one
  byte-identical encoder/decoder. A divergent copy is the top SQL-front-end FMEA
  risk, so this logic lives here exactly once.
---

# ferrosa-row-bridge — Architecture Overview

## Purpose & boundary

`ferrosa-row-bridge` is the **single source of truth** for translating between
the in-memory CQL value model and the on-disk/wire storage-row representation.
Its boundary is deliberately narrow: it knows about `CqlValue`/`CqlType`
(`ferrosa-common`) and the SSTable `Partition`/`Row` shapes (`ferrosa-sstable`),
and nothing about either front-end's protocol framing, planning, or transport.

It exists because **two** front-ends (`ferrosa-cql`, `ferrosa-postgres`) must
produce and consume *byte-identical* storage rows. Decision **D10**: extract the
shared logic into a leaf-ish crate that `ferrosa-postgres` can depend on without
pulling in the large `ferrosa-cql` crate.

## Module map

| Module | Responsibility |
|--------|----------------|
| `codec` (`src/codec.rs`, ~690 LoC) | `encode_value`/`decode_value` (CQL wire bytes), `parse_cql_type[_in_keyspace]` |
| `row` (`src/row.rs`, ~489 LoC) | partition/clustering key decode, `Partition`→row decomposition, write-path row builders |
| `lib` (`src/lib.rs`) | `RowBridgeError`, public re-exports |

## Data flow

`row::build_row_reusing` lets batched SQL inserts borrow the preceding
storage row. Matching fixed-width and text cells share immutable bytes only
after comparing the column index and encoded bytes. Each new row gets its own
timestamps, TTLs and tombstones. A miss uses the regular encoder.

**Write path** (front-end → storage): a parsed value → `encode_value` → cell
bytes; partition-key values → `build_decorated_key` (single bare; composite
length-prefixed `[2-byte len][bytes][0x00]`); regular cells + clustering →
`build_row` / `build_delete_row`. The result is a storage `Row` the engine
persists. Key construction copies nothing it does not have to: a fixed-width
single key column is encoded on the stack into the key's one allocation, and
`build_decorated_key_owned` moves an owned blob value's buffer into the key
(t_7a1e2cc3). `ferrosa-cql` and `ferrosa-postgres` call the *same* functions, so a
row written via Postgres decodes identically over CQL.

**Read path** (storage → front-end): a storage `Partition` →
`partition_to_rows_with_storage_mapping` → `Vec<Vec<Option<CqlValue>>>`,
applying tombstone + TTL-expiry skipping and the storage-column-order →
table-column-order mapping. Variants pair rows with raw clustering bytes (for
paging cursors) or emit raw byte slices; the raw writers borrow the
partition-key components from the key (`pk_components`) instead of copying them.

## Key invariants

1. **Byte-identical encoding across front-ends.** `encode_value` and the row
   builders must be the only encoder; both front-ends route through them.
2. **Cells sorted by storage column index.** `build_row` sorts cells by index —
   the SSTable reader reads them in index order, so out-of-order cells corrupt
   reads (100% data loss for that row). Enforced in `build_row`.
3. **NULL is a tombstone, not an empty cell.** An explicit `Null` value emits a
   cell tombstone so reads return NULL, not `""`/`0`.
4. **A corrupt cell is an error, not a missing value.** `assemble_column_cells`
   returns `AssembleError` (and bumps `corrupt_element_count()`) when a cell
   fails to decode; only an absent, deleted or expired column is `None`. The
   row decomposition (`partition_to_rows*`, `visit_/consume_partition_rows_*`)
   propagates it as `RowDecodeError` (column, partition key, reason; the caller
   adds the table with `in_table`). Undecodable partition/clustering key
   components fail the same way. There is no fallback to NULL. The error's
   fields are boxed so the per-row `Result` stays pointer-sized
   (`row_decode_error_is_small`).
5. **No dependency on `ferrosa-cql`.** Enforced structurally (it would create a
   cycle: `ferrosa-cql` → `ferrosa-row-bridge`).

## Position in the dependency graph

Leaf-adjacent: depends only on `ferrosa-common`, `ferrosa-sstable`,
`ferrosa-schema`. Depended on by `ferrosa-cql` and `ferrosa-postgres`. See the
[root crate index](../../specs/crates.md) for the full graph.

## jsonb (T-150)

`encode_value` writes the canonical jsonb cell bytes; `decode_value` validates them (`JsonbValue::from_bytes`) and a corrupt cell is an error, never NULL. jsonb nests in list, map value, tuple and UDT (D21). `parse_cql_type*` accept `jsonb` and refuse `set<jsonb>`, `map<jsonb, _>` and `vector<jsonb, _>` at parse (T-150).

Refusals are typed (T-151): `decode_value` validates once and returns a `RowBridgeError` carrying a `JsonbFault`, either `CorruptJsonb { reason, len }` or `UnknownEnvelope { byte, len }` (a future codec version, distinct from corruption). The fault survives collection/UDT nesting through `AssembleError` into `RowDecodeError::jsonb_fault()` (column from `column()`, table from `in_table`), and reaches clients as `CqlError::CorruptCell`, never NULL. `corrupt_jsonb_count()` counts refusals (M10).

## Single-row COUNT pushdown

Row visibility delegates to the SSTable `Row::is_visible_at` predicate, keeping TTL and row-deletion visibility identical between SQL row decoding and the single-row metadata count path. This changes ownership of the shared predicate, not its visibility rules.

## Immutable scalar scan values

Scalar text/blob values retain immutable cell backing through borrowed and consuming row decoders. Consuming simple rows with unique ordered column ordinals and no nonempty static row also avoid the per-row grouping map; static rows, collection-element paths and duplicate/noncanonical ordinals retain existing assembly. UTF-8, TTL, tombstone and corruption behavior still fail or filter through the same typed row-error contract. PostgreSQL and CQL can move `SharedText`/`CellBytes` into their runtime values without converting them back to String/Vec. Collection reconstruction and actual value transformations can still allocate.

The PostgreSQL consumer pulls owned rows lazily from `OwnedPartitionRows`, without collecting a second decoded partition buffer. A decoding failure terminates the iterator and records a statement failure; a streamed prefix never becomes a successful truncated result.

## Cell metadata and list paths

Projection metadata can be derived directly from the borrowed storage row.
The caller owns decoded output. The bridge retains no source references after
the visitor returns. List prepend paths use the existing list time UUID order
and reject timestamps that cannot be represented.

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

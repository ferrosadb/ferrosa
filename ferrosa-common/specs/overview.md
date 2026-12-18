---
crate: ferrosa-common
status: implemented
last_updated: 2026-12-17
executive_summary: >
  The leaf crate at the bottom of the Ferrosa dependency graph. It owns the
  shared low-level type vocabulary — Token/DecoratedKey, CellValue, the full
  CqlType/CqlValue model, the workspace Error/Result, Accord HLC/timestamp/ballot
  types, Cassandra-compatible Murmur3, TableSchema, and a runtime-aware TaskPool.
  Several types live here specifically to break dependency cycles (CqlType/CqlValue
  out of ferrosa-cql; TableSchema out of ferrosa-sstable). It depends on no other
  Ferrosa crate and is depended on by essentially every one of them.
---

# ferrosa-common — Architecture Overview

## Purpose & boundary

`ferrosa-common` is the **single shared type vocabulary** for the workspace. Its
boundary is deliberately minimal: pure data types plus small, total methods, with
no I/O anywhere except `HybridLogicalClock` reading the system clock. It knows
nothing about wire framing, query planning, storage layout, transport, or
consensus orchestration — those live in the crates above it.

It exists because many crates must agree **byte-for-byte and bit-for-bit** on a
handful of primitives: the hash-ring `Token`/`DecoratedKey`, the storage
`CellValue`, the CQL type model, and the workspace `Error`. Placing them at the
bottom of the graph lets cycle-prone types be shared without an upward
dependency — `CqlType`/`CqlValue` were moved out of `ferrosa-cql` so
`ferrosa-udf` can use them without the large CQL crate, and `TableSchema` lives
here so storage and schema share it without a cycle through `ferrosa-sstable`.

## Module map

| Module | LoC | Responsibility |
|--------|-----|----------------|
| `accord` (`src/accord.rs`) | 1177 | Accord `Timestamp`, `TxnId`, ballot newtypes, `HybridLogicalClock` (coherent time/sequence locking, drift-checked `merge`), `BallotGenerator`, `TxnPhase`/`TxnState` |
| `accord_deps` (`src/accord_deps.rs`) | 280 | `DepSet`: a transaction's dependencies as a persistent B-tree, shared between similar lists, exact, encoded like `HashSet<TxnId>` |
| `cancel` (`src/cancel.rs`) | ~260 | `CancelToken`/`CancelReason`/`Cancelled` (T-021): a `Relaxed`-atomic flag plus a crossbeam `closed()` channel a `select!` blocks on without polling |
| `schema` (`src/schema.rs`) | 637 | `TableSchema`, `ColumnDefinition`, `PinConfig`; fail-loud `fixed_width_for_marshal_type` / `validate_cell_bytes` / `validate_clustering_shape`; legacy column-order detector |
| `clustering_range` (`src/clustering_range.rs`) | ~130 | `RowBound`, `RowRange`: the rows between two clustering positions, and where a row lies relative to them |
| `geometry` (`src/geometry.rs`) | 436 | `Geometry` (Point + single-ring Polygon), WKB `marshal_wkb` / `parse_wkb` |
| `cql_type` (`src/cql_type.rs`) | 334 | `CqlType` (full type tree + `type_id`), `CqlValue` (runtime value, IEEE-754-total `Ord`), bigint serde |
| `mutation_id` (`src/mutation_id.rs`) | ~350 | The engine's one mutation-id generator (decision D8): UUIDv8 = 60-bit per-process random prefix + 62-bit counter, one atomic add per id, fresh prefix at counter overflow; `compose`/`decompose`/`is_structured` and the halves the commit log's prefix dictionary stores |
| `murmur3` (`src/murmur3.rs`) | 283 | Cassandra-bit-compatible `hash3_x64_128` (preserves the tail sign-extension bug) |
| `key` (`src/key.rs`) | ~330 | `PartitionKey` (shared immutable bytes on a `CellBytes` owner: a clone is a refcount bump, `new(Vec)` adopts the buffer; 8 bytes), `DecoratedKey` (cached token, token-then-bytes order, `filter_hash`; 16 bytes). Goldens pin Hash, Eq/Ord, Debug and the filter hash |
| `error` (`src/error.rs`) | 168 | `Error` (8-byte boxed `ErrorKind`, so storage `Result`s return in registers) / `Result`; typed `CorruptSstable` repair signal; typed `ObjectStoreUnavailable` (a store outage, not corruption); `is_backpressure` |
| `cell` (`src/cell.rs`) | 151 | `CellValue` live/expiring/tombstone + sentinels |
| `data_type` (`src/data_type.rs`) | 89 | `DataType` scalar descriptor (exhaustive) |
| `token` (`src/token.rs`) | 79 | `Token` newtype + `from_key` |
| `timeuuid` (`src/timeuuid.rs`) | 187 | v1 TimeUUID byte layout (`v1_timeuuid`) for the synthetic `_sys_ck_` key of a PK-less Postgres table, plus `SYNTHETIC_KEY_COLUMN` / `is_reserved_column_name` guarding the reserved `_sys_` prefix. No clock of its own: callers pass `(time, clock_seq, node)` in, so uniqueness stays the caller's guarantee |
| `task_pool` (`src/task_pool.rs`) | ~680 | `TaskPool` runtime-aware spawn helper; `spawn_blocking` admits work against a per-pool-name semaphore (process-wide registry) so blocking jobs never pile up in tokio's unbounded blocking queue; capacity env overrides, edge-logged saturation, `BlockingPoolStats` counters |
| `property_check` (`src/property_check.rs`) | 90 | Runs and shrinks a property written with plain assertions (tests and feature `test-generators` only) |
| `test_generators` (`src/test_generators.rs`) | ~140 | proptest strategies (feature `test-generators`) for cells/keys and shrink-friendly generated DDL/snapshot table identities, drop markers, and index declarations |
| `lib` (`src/lib.rs`) | 39 | module declarations + headline re-exports |

## Data flow / role

`CellValue` separates its `CellBytes` payload from mutable merge metadata.
The payload exposes immutable slices and explicit owned-vector conversion;
`CellBytesMut` is caller-owned decoding scratch that freezes into a payload.
`CellReadBuffer` gives readers one initialized-buffer interface for scratch and
legacy vectors. The payload uses a compact shared owner; tests pin ownership,
buffer reuse, ordering, debug output and serialization.

`ferrosa-common` is not a pipeline; it is the **shared alphabet** the pipelines
speak. Two representative roles:

**Placement.** A partition key's raw bytes →
`Token::from_key` (`murmur3::hash3_x64_128` `h1`) → `DecoratedKey { token, key }`.
The cluster layer uses the token to pick owning nodes; the storage/SSTable layer
uses the same `DecoratedKey` ordering (token, then key bytes) for on-disk
position; `filter_hash` feeds Bloom double-hashing. One hash, computed once,
agreed on everywhere.

**Typed failure.** When a read can't be resolved because an SSTable is corrupt,
`ferrosa-storage` raises `Error::CorruptSstable { gen, min_token, max_token }`.
The read coordinator calls `corrupt_sstable_range()` (never string-matches the
message) to fail over to another replica and target anti-entropy repair at
exactly the corrupt token range.

```mermaid
flowchart TD
    PK["PartitionKey (bytes)"] --> M["murmur3::hash3_x64_128"]
    M --> TOK["Token (h1)"]
    TOK --> DK["DecoratedKey { token, key }"]
    DK --> CL["ferrosa-cluster: node placement"]
    DK --> SS["ferrosa-sstable: on-disk order + Bloom (h1,h2)"]
    CT["CqlType / CqlValue"] --> CQL["ferrosa-cql / ferrosa-postgres / ferrosa-udf"]
    ERR["Error::CorruptSstable {gen,min,max}"] --> RC["read coordinator: failover + targeted repair"]
```

## Key invariants

1. **Leaf crate — no Ferrosa dependency.** `ferrosa-common` depends on no other
   workspace crate. This is structural: it is what lets `CqlType`/`CqlValue` and
   `TableSchema` be shared without cycles. Adding a Ferrosa dependency here would
   re-introduce the cycle the move was meant to break.
2. **Murmur3 is bit-identical to Cassandra.** `hash3_x64_128` must reproduce
   `org.apache.cassandra.utils.MurmurHash.hash3_x64_128` exactly, **including**
   the asymmetric tail handling (sign-extended tail bytes vs. zero-extended
   body). Characterization vectors enforce this; changing it re-tokenizes every
   key and silently corrupts placement.
3. **`DecoratedKey` orders by token, then key bytes.** Matches Cassandra's
   `DecoratedKey.compareTo`; both SSTable order and ring ownership depend on it.
4. **`CqlValue` has a total order across all variants.** Float/Double/Vector use
   `total_cmp` and a fixed cross-type discriminant index, so `Ord` is total even
   for NaN — required wherever values are used as sorted keys.
5. **`CorruptSstable` is a typed signal, never string-matched.** The repair range
   is read via `corrupt_sstable_range()`.
6. **`#[non_exhaustive]` on `ErrorKind` only.** `DataType` dropped it (jsonb M3) so
   downstream matches are exhaustive and the compiler flags every site when a
   variant is added. `CqlValue::cmp` and its storage/schema callers have no
   wildcard arms either.
7. **`read_scope::quiesce` waits for every reader that could have seen
   unpublished state.** A thread's slot is odd while it is inside its outermost
   resident-only scope. The entry, the writer's unpublish, the reader's check
   and the slot snapshot are all `SeqCst`, and the wait is bounded with a typed
   timeout (FMEA FC-13).

## Position in the dependency graph

The bottom. Depends on no Ferrosa crate (external only: `imbl`, `num-bigint`, `serde`,
`uuid`, `tokio` (rt, sync), `tracing`, `crossbeam-channel` (T-021), optional `proptest`). Depended on by essentially every other
crate in the workspace — see the [README dependency list](../README.md#dependencies)
and the [root crate index](../../specs/crates.md) for the full graph.

Cancellation uses a one-slot Crossbeam channel solely for disconnection. No
payload is sent or consumed; every cloned receiver observes closure, including
clones created after cancellation. Fixed capacity avoids zero-channel select
packet allocations in storage pump waits (T-081).

## jsonb (T-150)

`CqlType::Jsonb` and `CqlValue::Jsonb(ferrosa_jsonb::JsonbValue)` (T-150). The value is validated and never raw bytes; `Ord`/`Eq`/`Hash` delegate to `JsonbValue` (D18, D2a) and `discriminant_index` gives it index 27. The name registry has `jsonb` with the POC marshal class `org.apache.cassandra.db.marshal.JsonbType`; `custom_class_type` resolves only that class (D20) and `check_jsonb_nesting` rejects `set<jsonb>`, `map<jsonb, _>` and `vector<jsonb>` at any depth (D21). `jsonb_canonical_text` prints a value. New edge: `ferrosa-common` -> `ferrosa-jsonb` (leaf; `guard-arrow-free.sh` passes).

`CellBytes` uses one shared owner with either up to 32 inline payload bytes or
an owned `Vec<u8>`. Small decoding scratch therefore needs one allocation rather
than a separate owner and byte buffer. Clones share the same immutable bytes in
both forms. Adopting any vector preserves its allocation, pointer and spare
capacity without copying, regardless of payload size. Inline storage is created
only for decoder-owned scratch. Unique scratch keeps its owner across freezes and promotes to a vector only when
it grows beyond the inline bound. Shared scratch starts fresh without copying
retained bytes. Empty payloads share one immutable empty owner. Ordering, hashing
and sequence serialization depend only on bytes. Heap estimates charge the full
backing and Arc counters, plus a separate vector's entire capacity; inline
capacity is included in the owner charge. The SSTable allocation regression keeps
its existing five-allocation-per-row budget. On the 384-row macOS fixture, steady
allocations fell from 2,400 (6.25/row) to 1,632 (4.25/row).

## Immutable scalar scan values

Runtime `CqlValue::Text`/`Ascii` use immutable `SharedText`, and `Blob` uses `CellBytes`. Clones share payload ownership. `SharedText::from_cell` validates UTF-8 once while retaining the original `CellBytes` owner through `bytes::Bytes`/`bytestring::ByteString`; it does not copy the payload when another storage owner is alive. Adopting text allocates an ownership handle, so this is not allocation-free. String constructors transfer their buffer with `.into()`. Retained backing capacity is tracked separately from byte-based equality, ordering, hashing and string serialization. Blob serialization retains the existing strict byte-array representation.

The HLC updates its `(time, sequence)` pair under one short synchronous mutex in
`now` and `merge`, so concurrent callers cannot reuse a transaction ID through
a torn pair of atomic operations. Timestamp fields and their serialized encoding
are unchanged. Sequence exhaustion fails loudly rather than reusing an ID.
`witness` merges then mints through those same synchronized operations. No I/O or
await occurs while holding the lock except reading the system clock. Callers
sharing one node clock may contend; an end-to-end latency budget has not been
measured. Concurrent uniqueness and the existing drift/monotonicity tests cover
the clock contract.


### Shared cell reconciliation

`reconcile_cmp` supplies the timestamp-first cell ordering used by memtable and read/compaction/repair merges. At equal timestamps a deletion wins, then the existing full-cell ordering resolves same-kind ties. The comparison borrows payloads and adds no stored fields; it does not make a later operation win every equal timestamp.

Cell reconciliation accepts borrowed deferred payload views with identical ordering to resident cells; the helper owns no payload bytes.

### Synchronization and verification update (2026-12-03)

Registered admission lookup borrows process-lifetime budget identities from immutable published maps. Cold registration remains serialized. Criterion and sync-probe counters cover warmed lookup costs; no guarantee is made about storage or Tokio locks.

### Reusable immutable sequence components

`ReusablePool` preallocates a bounded set of publication slots. Loans provide
exclusive mutation; `Published` handles share immutable values and defer reuse
until readers release them. Optional recycling clears retired payload references
only under exclusive ownership. `SequencePool` builds a persistent rank-indexed
AVL sequence from those slots, sharing unchanged paths between snapshots and
iterating lazily without constructing a row vector. Updates return an explicit
`PoolExhausted` error and leave the old sequence unchanged when capacity is
unavailable. Neither component has a heap-growth fallback. Literal zero total
allocations also requires a nonallocating payload clone, such as `Arc::clone`.

These are tested components, not an integrated MVCC memtable implementation.
The memtable still uses its existing synchronization and allocation strategy;
production capacity sizing and caller backpressure remain integration work.

Allocation-probe unit tests serialize their process-global counter fixtures;
production allocation recording remains atomic and gains no mutex.

## COPY batch ownership

`SharedText::from_frame` validates UTF-8 and retains an immutable byte slice. The
caller supplies the backing allocation capacity for memory accounting. Invalid input
returns a UTF-8 error.

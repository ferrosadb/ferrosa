# ferrosa-common

> The leaf crate: the shared low-level type vocabulary (`Token`,
> `DecoratedKey`, `CellValue`, `CqlType`/`CqlValue`, `Error`) that every other
> Ferrosa crate builds on.

## What this crate is

`ferrosa-common` is the **bottom of the dependency graph**. It depends on no
other Ferrosa crate and is depended on by essentially every other crate in the
workspace. It owns the small set of types that the storage engine, the CQL/PG
front-ends, the cluster layer, and the index/UDF crates all have to agree on:
the hash-ring `Token` and `DecoratedKey`, the storage `CellValue`, the CQL type
model (`CqlType`/`CqlValue`), the workspace-wide `Error`/`Result`, the Accord
HLC/timestamp/ballot types, and the Cassandra-compatible Murmur3 hash.

Several of these types live here specifically to **break dependency cycles**:
`CqlType`/`CqlValue` were moved out of `ferrosa-cql` so `ferrosa-udf` (and
others below `ferrosa-cql`) can reference them without pulling in the large CQL
crate; `TableSchema` lives here so storage and schema can share it without a
cycle through `ferrosa-sstable`. Wire-format CQL encode/decode does **not** live
here — it lives in `ferrosa-cql` / `ferrosa-row-bridge`.

## What's implemented

- **Cell payload ownership** — `CellValue` holds an immutable `CellBytes`
  payload independently from its merge metadata. Existing vector constructors
  remain available, alongside payload-handle constructors. `CellBytesMut` owns
  reusable decoding scratch and freezes it for publication; `CellReadBuffer`
  lets readers accept scratch or legacy vectors. A compact shared owner
  adopts each vector without copying its bytes.
  Ordering, debug output and serialized byte sequences match owned bytes.

- **Hash ring** — `Token` (`i64` newtype over Murmur3 `h1`), `Token::from_key`,
  `Token::MIN`/`MAX`; `murmur3::hash3_x64_128` (Cassandra-bit-compatible,
  including the deliberate tail sign-extension bug).
- **Keys** — `PartitionKey` (raw bytes) and `DecoratedKey` (key + cached token,
  ordered by token then key bytes, with `filter_hash` for Bloom double-hashing).
  The key bytes are immutable and shared on a `CellBytes` owner, so cloning a
  key (memtable index and partition, read results, replica fan-out) bumps a
  reference count and never copies; `PartitionKey::new(Vec)` adopts the
  vector's buffer and `From<&[u8]>` copies once, inline for keys up to 32
  bytes. Hash, Eq/Ord and Debug are byte-identical to the former `Vec<u8>`
  form, pinned by goldens (t_7a1e2cc3).
- **Storage cell** — `CellValue` with live / expiring / tombstone constructors
  and `is_live`/`is_tombstone`/`is_expiring`; sentinels `NO_TIMESTAMP`,
  `NO_TTL`, `NO_DELETION_TIME`.
- **CQL type model** — `DataType` (scalar descriptor, exhaustive: not `#[non_exhaustive]`),
  `CqlType` (full type tree incl. List/Map/Set/Tuple/Udt/Vector, with protocol
  `type_id()`), and `CqlValue` (runtime value with manual IEEE-754-total `Ord`).
- **CQL type-name registry** — `cql_type::names` is the single table mapping
  scalar CQL names (and aliases such as `varchar`) to `CqlType`, canonical name
  and Cassandra marshal class, plus `kind_name` / `display_name` stringifiers.
  Every front-end resolves through it (T-022, FM-20); a new scalar is added in
  one place (the exhaustive `entry` match plus `SCALAR_TYPES`).
- **Errors** — `Error` + `Result`. `Error` is one pointer (8 bytes), a boxed
  `ErrorKind` (`#[non_exhaustive]`), so `Result<()>` is 8 bytes and a `Result`
  with a register-sized `Ok` is at most 16 and returns in registers
  (`error::tests::error_is_small`). Match with `err.kind()`
  (`ferrosa_common::ErrorKind::X`; name it by path outside this crate, it
  shares a name with `std::io::ErrorKind`). Build with the variant-named
  constructors (`Error::InvalidData(msg)`, `.map_err(Error::Io)`) or
  `ErrorKind::X { .. }.into()`. Display and `{:?}` are unchanged
  (`error::tests::display_golden`). Notable typed variant
  `ErrorKind::CorruptSstable { gen, min_token, max_token }` with
  `corrupt_sstable()` / `corrupt_sstable_range()` for failover + targeted
  repair, `ErrorKind::ObjectStoreUnavailable` with
  `is_object_store_unavailable()` for an object-store request that failed
  (an outage, never a verdict on the SSTable, so it must not quarantine;
  t_bbf28115), and `is_backpressure()` for overload classification.
- **Accord primitives** — `Timestamp`, `TxnId`, `BallotNumber` /
  `AcceptedBallot` / `PromisedBallot` (type-safe role separation),
  `HybridLogicalClock` (coherent time/sequence locking, drift-rejecting `merge`), `BallotGenerator`,
  `TxnPhase` / `TxnState`.
- **Schema** — `TableSchema`, `ColumnDefinition`, `PinConfig` (NVMe pinning from
  table extensions), plus fail-loud helpers `fixed_width_for_marshal_type`,
  `validate_cell_bytes`, `validate_clustering_shape`, and the
  `legacy_storage_column_order_warning` detector.
- **Row ranges** — `RowRange` is the part of a partition between two
  `RowBound`s, each just before or just after every row that starts with a
  clustering prefix. `=`, `<`, `<=`, `>`, `>=` and fixed leading columns all
  become one range, in storage order.
- **Geometry** — `Geometry` (Point + single-ring Polygon), `marshal_wkb` /
  `parse_wkb` (fail-loud on unknown byte-order, unsupported type, trailing
  bytes, antimeridian crossing).
- **Task spawning** — `TaskPool`: an explicit spawn target wrapping an optional
  dedicated `tokio::runtime::Runtime`, with a documented `current()` fallback to
  ambient `tokio::spawn`. `spawn_blocking` is `async` and **bounded**: it
  awaits an owned permit from the pool's semaphore before the closure reaches
  tokio (whose blocking queue has no capacity), and the permit is released when
  the closure returns or panics. The semaphore lives in a process-wide registry
  keyed by pool name, so every ad-hoc `TaskPool::current("x")` shares one bound.
  That budget is per NAME, process-wide, not per `TaskPool` value: two
  subsystems that pick the same name share (and can exhaust) one budget, so
  give each subsystem its own name. A job must not block on its own pool
  (`Handle::block_on(pool.spawn_blocking(..))` from inside a job): that waits
  for a permit while holding one and deadlocks at capacity, so it panics naming
  the pool, every time. Calling a different pool from a job is allowed.
  Capacity defaults to `4 × available_parallelism` clamped to `[8, 128]`;
  override with `FERROSA_BLOCKING_POOL_CAPACITY` (all pools) or
  `FERROSA_BLOCKING_POOL_CAPACITY_<NAME>` (one pool, `-` → `_`, upper-cased).
  A non-positive or non-numeric override is rejected with an `error!` line and
  resolution falls through to the next source. Saturation is logged on its
  edges (one `warn!` when callers start waiting, one `info!` when the last
  waiter is admitted); `TaskPool::blocking_stats()` / `blocking_pool_stats()`
  expose capacity, in-flight, waiting and total-wait counters.
- **Cancellation** — `CancelToken`: a cheap, cloneable cancellation flag
  (`is_cancelled`/`check`, one `Relaxed` atomic load) plus a `closed()`
  crossbeam `Receiver<()>` a blocking `select!` can wait on alongside a data
  channel, waking immediately on `cancel(reason)` instead of on a poll
  interval. `CancelReason` (`Shutdown`/`TableDropped`/`Truncated`/`Operator`/
  `DiskReserve`/`Superseded`) and the `Cancelled` error it produces. Lives
  here (not `ferrosa-storage`) so a future `ferrosa-sstable` write pump can
  share the exact same token `ferrosa-storage`'s compaction executor uses
  (T-021, `compaction-cancel-safety.md`).
- **Live-heap probe** — `mem_probe` (the `alloc-probe` feature): a process-wide
  live-heap counter (`live_bytes`/`peak_bytes`/`live_mib`/`peak_mib`) that the
  `ferrosa` binary's counting global allocator feeds, so a diagnostics path can
  read the resident heap at a phase boundary and attribute a memory peak to the
  phase that caused it (see `PROFILE.md`, `FERROSA_PG_COMMIT_PROFILE`). The
  feature is OFF by default: without it the recording calls are empty and inline
  away, the binary uses jemalloc directly, and `installed()` is `false` so a
  caller logs nothing rather than a fabricated zero. A second seam in the same
  module attributes the ALLOCATION of each key-sized buffer to its **call site**:
  a site tags itself with `enter_site`/`exit_site` (indices named in `SITE_NAMES`),
  and a counting allocator charges the buffer via `current_site` ->
  `record_site_keyed_alloc`, so a residency finding names a `file:line` instead of
  a hypothesis. It counts the ALLOCATION, not the lifetime (`dealloc` carries no
  tag), so a site's retained SHARE of a peak is proven by removing that site and
  re-measuring, never by the tag table alone.
- **System-column key minting** — `timeuuid::v1_timeuuid(time_100ns, clock_seq,
  node)` builds the 16 bytes of a v1 TimeUUID (RFC 4122 §4.1.2) and
  `timeuuid::is_reserved_column_name` guards the `_sys_` prefix. Used for the
  synthetic `_sys_ck_` partition key of a Postgres table created without a
  `PRIMARY KEY`, where a time-ordered globally-unique row key is required. The
  layout is bytes-only and takes no clock of its own, so callers own uniqueness.
  See [Reserved `_sys_` columns](#reserved-_sys_-columns).
- **Calendar arithmetic and date/time text** — `temporal` replaces the
  `chrono` crate (unmaintained, RUSTSEC-2026-0543) for the engine's needs:
  proleptic-Gregorian `Date`/`Time`/`DateTime` over chrono's range
  (years -262143..=262142), `temporal::parse` reproducing chrono 0.4.39's
  `parse_from_str`/`parse_from_rfc3339` for the formats the CQL, SQL, Postgres
  and graph front ends accept (same leniency, same error kinds and messages),
  RFC 3339 / `%Y-%m-%d %H:%M:%S` rendering, and calendar-aware month/day
  arithmetic. Its equivalence to chrono was checked by a differential harness
  outside the workspace (two million fuzzed inputs, zero mismatches); the
  golden vectors live in `temporal/tests.rs`.
- **Test generators** — behind the `test-generators` feature: proptest
  strategies (`arb_cell_value`, `arb_cell`, `arb_partition_key`,
  `arb_decorated_key`) shared across crates, plus shrink-friendly generated
  DDL/snapshot table identities, drop markers, and index declarations for
  durable-state properties.

## How it works

One module per concern; all are pure data + small methods with no I/O except the
HLC reading the system clock:

- **`cancel`** — `CancelToken`/`CancelReason`/`Cancelled`, the shared
  cancellation primitive (a single shared `Arc<Inner>`; `cancel()` is
  idempotent and records the first reason plus the cancellation instant for
  latency measurement).
- **`token`** / **`murmur3`** — the ring position and the hash that produces it.
- **`key`** — `PartitionKey` and `DecoratedKey` (token cached at construction).
- **`cell`** — `CellValue` state machine (live / expiring / tombstone).
- **`data_type`** / **`cql_type`** — the type descriptors and runtime values.
- **`error`** — workspace `Error`/`Result`, including the typed `CorruptSstable`
  repair signal.
- **`accord`** — Accord timestamps, ballots, HLC, and per-txn state.
- **`accord_deps`** — `DepSet`, a transaction's dependency set as a persistent
  B-tree. Lists that differ by a few entries share the rest (`DepSet::sharing`),
  every list is exact, and it encodes as a `HashSet<TxnId>` does, so `TxnState`
  on the wire is unchanged (t_243e5110).
- **`schema`** — `TableSchema` and the marshal-type / clustering validators.
  `vector_dimension` reads a vector column's dimension from either spelling
  (`vector<float, 3>` or `VectorType(...FloatType,3)`, element class
  qualified or not).
- **`geometry`** — WKB marshal/parse for the supported geometry subset.
- **`task_pool`** — runtime-aware spawn helper.
- **`temporal`** — dates, times and timestamps without a date library;
  `temporal::now()` is the only clock read.
- **`timeuuid`** — v1 TimeUUID byte layout plus the `_sys_` reserved-name rule.
  Shares `UUID_EPOCH_OFFSET` with `complex_cell`'s Accord list-path mint so the
  two encodings cannot drift apart.

The crate root (`lib.rs`) re-exports the headline types so downstream code
writes `ferrosa_common::{DecoratedKey, CqlValue, Error}` rather than reaching
into modules.

## Legacy nanosecond cell timestamps (t_cf637b6e)

Cell timestamps are microseconds. Accord used to stamp cells, liveness and
deletions with the HLC's `t.time`, which is nanoseconds, so those values
(~1.8e18) are on disk and in flight from older builds. `cell_ts` maps them
back:

- `normalize_cell_ts(raw)`: `raw / 1000` iff `1e18 <= raw < i64::MAX`;
  everything else, sentinels included, is unchanged. A real microsecond stamp
  reaches 1e18 in the year 33658, and CQL refuses `USING TIMESTAMP` there.
- `normalize_timestamp_bounds(min, max)`: an SSTable's header bounds after
  normalisation. ns-only files normalise exactly; a mixed file, or one whose
  maximum is unknown, widens to `[min(min, 1e15), i64::MAX]`.
- `record_legacy_ns_normalised` / `legacy_ns_normalised_total` back the
  `legacy_ns_timestamps_normalised_total{source}` counter (sources `sstable`,
  `mutation`, `memtable_write`). It reading zero on every node after a full
  compaction is the signal to remove the shim.

## Public API (key entry points)

| Area | Types / functions |
|------|-------------------|
| Ring | `Token`, `Token::from_key`, `murmur3::hash3_x64_128` |
| Keys | `PartitionKey`, `DecoratedKey`, `DecoratedKey::filter_hash` |
| Cells | `CellValue::{live,expiring,tombstone,is_live,is_tombstone,is_expiring}` |
| Types | `DataType`, `CqlType::type_id`, `CqlValue` |
| Errors | `Error`, `ErrorKind`, `Result`, `Error::{kind,into_kind,corrupt_sstable,corrupt_sstable_range,is_object_store_unavailable,is_backpressure}` |
| Accord | `Timestamp`, `TxnId`, `BallotNumber`/`AcceptedBallot`/`PromisedBallot`, `HybridLogicalClock`, `BallotGenerator`, `TxnPhase`, `TxnState`, `accord_deps::DepSet` |
| Schema | `TableSchema`, `ColumnDefinition`, `PinConfig`, `fixed_width_for_marshal_type`, `validate_cell_bytes`, `validate_clustering_shape` |
| Geometry | `Geometry`, `marshal_wkb`, `parse_wkb` |
| TimeUUID keys | `timeuuid::v1_timeuuid`, `timeuuid::SYNTHETIC_KEY_COLUMN`, `timeuuid::is_reserved_column_name`, `timeuuid::UUID_EPOCH_OFFSET` |
| Dates and times | `temporal::{Date, Time, DateTime, now, MIN_YEAR, MAX_YEAR}`, `temporal::parse::{date, time, naive_datetime, datetime_with_offset, rfc3339, first_naive_datetime, sql_timestamp_wall_clock, formats, SQL_TIMESTAMP}` (`sql_timestamp_wall_clock`: SQL `timestamp` input, a zone accepted and dropped as PostgreSQL does) |
| Spawning | `TaskPool` |
| Cancellation | `CancelToken`, `CancelReason`, `Cancelled` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **NONE** — `ferrosa-common` is the **leaf crate**. It depends on no other
  Ferrosa crate, by design: it sits at the bottom of the graph so the cycle-prone
  shared types (`CqlType`/`CqlValue`, `TableSchema`) can be reused without
  pulling in `ferrosa-cql`. External deps only: `imbl` (`DepSet`), `num-bigint`, `serde`, `uuid`,
  `tokio` (rt, sync — `TaskPool`'s blocking admission semaphore), `tracing`
  (`TaskPool` saturation/recovery edges and rejected capacity overrides),
  `crossbeam-channel` (T-021, `CancelToken`'s `closed()` channel),
  and `proptest` (optional, `test-generators`).

**Called by** (crates that depend on this — essentially every crate):

- **`ferrosa`** — binary; uses the shared error/key/value model throughout.
- **`ferrosa-cdc`** — change-data types built on `CellValue`/`CqlValue`.
- **`ferrosa-cluster`** — ring placement via `Token`/`DecoratedKey`, Accord types.
- **`ferrosa-cql`** — `CqlType`/`CqlValue` (re-exported), `Error` mapping.
- **`ferrosa-ctl`** — CLI/TUI consumes the shared types for display.
- **`ferrosa-flight`** — Arrow Flight endpoint maps `CqlValue`/`CqlType`.
- **`ferrosa-graph`** — property-graph values over `CqlValue`.
- **`ferrosa-index`** — indexes keyed by `DecoratedKey`/`CqlValue`.
- **`ferrosa-index-builder`** — standalone builder shares key/value model.
- **`ferrosa-loadgen`** — generates rows using the shared cell/value types.
- **`ferrosa-net`** — internode framing of keys/tokens; `TaskPool` for runtimes.
- **`ferrosa-postgres`** — PG front-end reuses `CqlValue`/`Error`.
- **`ferrosa-row-bridge`** — encodes/decodes `CqlValue`/`CellValue`/`DecoratedKey`.
- **`ferrosa-schema`** — extends `TableSchema`/`ColumnDefinition`.
- **`ferrosa-session`** — session state over the shared error/value types.
- **`ferrosa-sparql`** — SPARQL results mapped to `CqlValue`.
- **`ferrosa-sstable`** — reads/writes `CellValue` and `DecoratedKey`; uses
  `Error::CorruptSstable`.
- **`ferrosa-storage`** — memtable/compaction keyed on `DecoratedKey`; raises
  `CorruptSstable`; spawns via `TaskPool`; the compaction executor's
  `CancelToken` (T-021).
- **`ferrosa-udf`** — `CqlType`/`CqlValue` without a `ferrosa-cql` dependency.
- **`ferrosa-worker`** — background tasks via `TaskPool`.

## Tests

In-crate unit tests are healthy and co-located with each module: **114 `#[test]`
functions** across the crate (accord 28, schema 18, geometry 17, timeuuid 11,
murmur3 7, key 6, token 5, cql_type 5, cancel 8, cell 4, error 3, data_type 2). Murmur3 is covered by
characterization vectors generated from Cassandra source for bit-exact
compatibility. Gaps and the highest-risk areas (HLC clock `expect`, geometry
subset) are tracked in [specs/fmea.md](specs/fmea.md) and
[specs/roadmap.md](specs/roadmap.md).

### Typed write overload

`Error::Overloaded { reason, table }` represents storage write admission
rejection. Consumers should match the variant instead of parsing its display
text; `is_backpressure()` still recognizes legacy string errors during
transition.

## Reserved `_sys_` columns

A column whose name begins with `_sys_` (case-insensitive) is **reserved for
ferrosa itself** and a user may not declare one: `is_reserved_column_name`
matches the whole prefix, not just the one column ferrosa mints today, so a
future system column cannot collide with a user's table the day it is added.

Today it mints exactly one: **`_sys_ck_`** (`SYNTHETIC_KEY_COLUMN`, "system
cluster key"), the synthetic partition key of a Postgres table created without a
`PRIMARY KEY`. PostgreSQL allows such a table; ferrosa's storage needs a
partition key, so the table gets a synthetic v1 TimeUUID key column instead of
being refused.

It is deliberately **invisible to a `SELECT *`** — and discoverable, the way
Postgres's own `ctid`/`xmin`/`xmax` are:

- `pg_catalog.pg_attribute` lists it, with a **negative `attnum`** (Postgres's
  own marking for a system column), so it can be found by querying that catalog;
- it can be selected by naming it explicitly, exactly as `SELECT ctid FROM t`
  works in Postgres.

The key is a v1 TimeUUID rather than a v4 UUID because it must be both globally
unique *and* time-ordered. Uniqueness is what stops two rows colliding on the
key and one write being lost; the `node` field is a random 48-bit value chosen
once per process (RFC 4122 permits this — it is what v1 does with MAC
addresses), so no cluster identity has to be plumbed to the Postgres front-end.

> The Postgres front-end synthesises the column on a PK-less `CREATE TABLE`, mints a key
> per row on `INSERT` (`ferrosa-postgres/src/synthetic_key.rs`), keeps it out of `SELECT *`,
> and lists it in `pg_attribute` with a negative `attnum`. `ALTER TABLE ... ADD PRIMARY KEY`
> records a **declared** key and indexes it, and `catalog` now projects `pg_index` /
> `pg_constraint` (plus a `<table>_pkey` row in `pg_class`) from that declared key — never
> from this synthesized one — so a client sees no primary key for a PK-less table. Still
> open: minting on `COPY`. Tracked in
> [ferrosa-postgres/specs/roadmap.md](../ferrosa-postgres/specs/roadmap.md).

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, data flow
- [FMEA / known issues](specs/fmea.md) — failure modes + gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later

The cancellation channel has one fixed slot but carries no messages. Dropping
its sole sender wakes every current and future receiver; the fixed capacity
avoids Crossbeam rendezvous select packets during waits (T-081).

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

`ColumnKind::compare_values` orders two encoded values of one CQL type for a predicate on a regular column: unlike the clustering comparator it treats `decimal` `1.5` and `1.50` as equal.

Deferred readers can supply borrowed payload views to the canonical cell comparator. Resident and deferred comparisons use the same timestamp, tombstone and full-cell tie order without constructing owned values.

### Admission lookup and Criterion checks

Registered blocking-pool names resolve through an immutable published map. Each
budget has process lifetime, matching the non-removable registry; ordinary lookup
borrows that budget without cloning its Arc or acquiring the registration mutex.
First registration/configuration remains serialized. Semaphore backpressure,
capacity and cancellation semantics are unchanged.

`cargo bench -p ferrosa-common --bench task_pool` measures warmed serial and
four-client lookup. The benchmark separately counts calling-thread System heap
allocations and asserts zero after warmup. With `--features sync-probe`, it also
asserts zero admission-registry acquisitions/contention over 4096 warmed lookups.
These counters do not measure semaphore, executor or storage locks. Criterion
reports time/throughput; they do not identify lock ownership or allocation sites.

CI runs the same harness against base and candidate on one runner in ABBA order,
retains source hashes, allocation reports and Criterion output, and rejects a
confident slowdown exceeding the initial 5% policy in both matched comparisons.
Missing/malformed measurements fail closed. Shared hosted hardware remains a
limitation; these component benchmarks do not replace clustered startup profiles.

`reusable::ReusablePool` is a bounded primitive for preallocated immutable values.
Unique loans allow mutation; freezing reuses the same allocation, snapshots share
it, and the last reader makes it reclaimable. A uniqueness check also protects
raw Arc readers and the final-drop window. Exhaustion returns `None`; it never
grows the pool. Only candidates on the free queue are inspected, once per call.
The primitive has zero-allocation and concurrent-reclamation tests. It is not yet
integrated into the memtable, whose partition lock remains.

`pooled_sequence::{SequencePool, Sequence}` provides a persistent rank-indexed
AVL sequence over those reusable nodes. Insert/replace path-copy metadata and
publish only on success. Snapshots and iterators share immutable nodes; iteration
is lazy, bidirectional and uses fixed stacks derived from the address-space height
bound. Exhaustion returns an error without changing the original sequence. Its
zero-allocation guarantee requires payload handles whose Clone does not allocate.
This is a memtable prerequisite, not an integrated memtable replacement.

`read_scope` marks a read that must not wait. `resident_only(budget, read)`
runs a synchronous read on the calling thread with a thread-local scope set.
Code that would open a file, read a device, wait on a held lock or fetch from
object storage calls `gate(reason)` (or `refuse(reason)`) first: inside a scope
that records the first `ReadRefusal` and returns a `WouldBlock` I/O error that
unwinds the read; outside a scope it is a no-op. `charge_chunk`,
`charge_sstable` and `check_memtable_rows` bound the work (`ReadBudget`,
default 8 chunks, 32 SSTables, 1,024 memtable rows). The caller decides from
the scope's refusal, not from the returned error. `assert_may_block(site)` sits
at blocking primitives: reached inside a scope it counts
(`violations_total()`), logs once, and panics in debug and test builds, because
it means a gate is missing. A refusal is not an SSTable fault; callers that
blame SSTables for read errors must check `refused()` first.

`read_scope::quiesce(timeout)` (2026-12-14) is quiescent-state-based
reclamation over the scope. Each thread owns a padded slot holding a sequence
number: the outermost scope entry stores it odd (`SeqCst`), the exit stores it
even (`Release`), both uncontended stores to the thread's own cache line. A
writer that wants to take something away from inline readers first unpublishes
it with a `SeqCst` read-modify-write, then calls `quiesce`. `quiesce` snapshots
the odd slots and waits until each has moved on. Every reader that entered
before the unpublish is waited for; every reader that enters after it sees the
unpublished state (all four operations are `SeqCst`, so one of the two orders
holds). Scopes entered after the call are not waited for. The wait is bounded:
past `timeout` it returns `QuiesceTimeout { stragglers, waited }` and the
caller must keep what it unpublished. Calling it inside a scope panics,
because the caller would wait for itself. A panicking read still marks its slot
outside (the exit is in `Restore::drop`). The first user is ferrosa-sstable's
eviction of cold locked index pages.

Allocation-probe unit tests serialize their process-global counter fixtures;
production allocation recording remains atomic and gains no mutex.

## Mutation ids

`mutation_id::next_mutation_id()` issues every mutation id the engine mints
(decision D8, `ferrosa-suite/specs/commitlog-fnf/decisions.md`). An id is a
UUIDv8: a 60-bit prefix drawn from the OS at the process's first id, and a
62-bit counter starting at a random value below 2^61, advanced by one atomic add.
At 2^62 the generator draws a new prefix instead of wrapping (warned, counted).
The commit log (ferrosa-storage) stores an id whose prefix its section lists as
an index and a counter delta, 2 to 4 bytes instead of 16; `is_structured`
separates these ids from UUIDv4s written by older builds, which are stored whole.
Ids are sequential within a process and are not secrets.

## Tunables

`tunable.rs` is the strict parser every operator tunable uses: `parse_num`,
`parse_num_in`, `parse_bool`, the pure `resolve_*` forms and the `read_*` forms
that read the environment. Unset or blank takes the default; a value that is
set but malformed or out of range is an `Err` naming the variable, and `or_die`
turns it into a panic for code with no `Result`. `ReadBudget::configured()`
reads the inline-read budget once (`FERROSA_READ_INLINE_MAX_CHUNKS`,
`_MAX_SSTABLES`, `_MAX_MEMTABLE_ROWS`; TOML `[storage] inline_read_max_chunks`,
`inline_read_max_sstables`, `inline_read_max_memtable_rows`; defaults 8, 32,
1024) and `read_scope::validate_env` checks them with `FERROSA_READ_INLINE`
(TOML `[storage] inline_read_enabled`, default true) at startup.

`ReadRefusal::needs_io()` splits refusals into I/O (chunk not resident, file
not open, index not mapped, ...) and CPU (`MemtableBusy`, `BudgetExceeded`)
so the coordinator can hand them to separate pools. `ReadPools::configured()`
reads their sizes (`FERROSA_READ_IO_POOL_THREADS`, default 32;
`FERROSA_READ_CPU_POOL_THREADS`, default cores and at least 2; `1..=1024`;
TOML `[storage] read_io_pool_threads`, `read_cpu_pool_threads`), checked by
`validate_env`. `resident_only_off_worker()` is the scope a CPU-pool read runs
under: still resident-only, but with no budget and allowed to wait for
memtable locks (`waits_for_locks()`). `TaskPool` blocking stats now include
`wait_nanos_total` and `wait_nanos_max` (cancelled waits included), exported as
`ferrosa_blocking_pool_wait_seconds_total` / `_max`.
## Value-elided cells (t_f78d3899)

`CellValue::elide_value` keeps a live cell's timestamp, TTL, local deletion time
and path and replaces its value with an empty one. Projected SSTable reads use it
for cells outside the projection so row visibility is judged on the whole row.
The empty value is not data and is never decoded for a client.

## COPY batch ownership

`SharedText::from_frame` validates UTF-8 and retains an immutable byte slice. The
caller supplies the backing allocation capacity for memory accounting. Invalid input
returns a UTF-8 error.

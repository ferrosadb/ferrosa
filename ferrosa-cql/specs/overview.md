---
crate: ferrosa-cql
status: implemented
last_updated: 2026-12-14
executive_summary: >
  The CQL native-protocol (v3/v4/v5) server and the largest, most central crate in
  the workspace (~54k LoC). It owns the full client path — TCP accept, frame
  codec, SASL auth, lexer/parser, query routing into schema and storage, result
  encoding, prepared statements, pagination, LWT over Accord, and the streaming
  SUBSCRIBE/CDC extension. It re-exports the byte-identical row codec from
  ferrosa-row-bridge (D10) so the Postgres front-end shares exactly one encoder.
---

# ferrosa-cql — Architecture Overview

## Purpose & boundary

The JSON bridge renders blobs directly into one pre-sized output string. Its
table-driven lowercase hex encoder preserves the quoted `0x` representation;
this allocation change does not alter CQL frame or row encoding.

`ferrosa-cql` is the **client-facing front-end** of Ferrosa. Its boundary spans
from the raw TCP socket to the storage engine: it decodes CQL binary frames,
authenticates, parses CQL text into an AST, routes statements through the schema
and storage engines, and encodes result sets back onto the wire. It speaks the
Cassandra native protocol (v3/v4 fully, v5 accepted for explicit conformance
testing but not yet advertised in `SUPPORTED`, v6+ rejected with a
protocol-version mismatch that advertises supported v5) so unmodified CQL drivers
connect to it.

It is deliberately the **integration hub** rather than a leaf: it depends on
eleven sibling crates and turns a wire frame into a storage mutation/read. The
one piece it does *not* own is the row codec — that lives in `ferrosa-row-bridge`
and is re-exported here (decision **D10**) so `ferrosa-postgres` reuses the exact
same encode/decode without depending on this large crate.

## Module map

| Module | LoC | Responsibility |
|--------|-----|----------------|
| `router` | ~22.4k | Central `route()` dispatch: permission checks, DML/DDL handlers, prepared fast paths, ORDER BY planning, `SharedState` |
| `parser` | ~5.9k | Recursive-descent CQL parser → `Statement` AST |
| `connection` | ~4.0k | Per-connection state machine, handshake, per-opcode dispatch, PREPARE variable metadata, subscription pump |
| `bridge` | ~2.7k | `Term`↔`CqlValue`↔storage conversions, server-side fn eval, **row-codec re-export** |
| `frame` | ~1.4k | CQL header/body codec, opcodes, LZ4/Snappy compression (v4; v5 segments are LZ4 only, CQL-36), streaming flag |
| `lexer` | ~1.4k | Hand-written CQL tokenizer |
| `accord_router` | ~1.2k | LWT-on-Accord routing decisions + CAS execute-phase logic |
| `lwt_condition` | ~0.3k | `IF` values converted to, and compared in, the column's CQL type |
| `local_lwt` | ~0.3k | Per-partition lock making standalone `IF` read-evaluate-write atomic |
| `subscribe` | ~1.2k | Per-connection streaming subscriptions, dual-timestamp events |
| `prometheus` | ~1.1k | Prometheus text rendering of virtual-table + runtime metrics |
| `server` | ~1.1k | TCP accept loop, TLS, connection caps, `auth_disabled` resolution |
| `client` | ~1.0k | Thin CQL client (used by ferrosa-ctl) |
| `result` | ~0.9k | RESULT-frame encoder |
| `ast` | ~0.9k | Statement/expression AST |
| `types` | ~0.6k | 16-bit CQL type system, codec re-export |
| `transaction_keys` / `transaction_limits` | ~1.0k | Accord partition-key extraction, per-connection txn limits |
| `planner` | ~0.8k | Scan planning: `PartitionKeyLookup` / `PartitionIndexLookup` (keyed index consult for full-PK + indexed residual, t_430c4188) / `SingleIndex` / `IndexScanWithFilter` / `IndexIntersection` / `FullScan` |
| `error` / `paging` / `duration` / `session` / `topology` / `event` / `observability` / `prepared` | — | Error type + `From<RowBridgeError>` / `From<RowDecodeError>` (`CqlError::CorruptCell`, a server error naming the table), paging cursor, duration type, session, topology policy, EVENT, metrics, prepared cache |
| `result_cursor` | ~0.9k | Server-side result cursors: an `ORDER BY` / `DISTINCT` / function-projection full scan computed once into spilled runs and read a page at a time; lock-free registry (`ArcSwap` map) with idle TTL, per-node cap, connection-close and cancel cleanup; signed, versioned cursor tokens |
| `virtual_tables/` | ~4.5k | `system_observability.*` runtime introspection tables |

## Concurrency model

Each TCP connection gets its own Tokio task owning a `Framed<TcpStream, CqlCodec>`.
The decoder keeps room in that `Framed`'s read buffer (`read_room.rs`): when it
needs more bytes and less than `MIN_READ_ROOM` (8 KiB) is left it refills the
room to `READ_CHUNK` (32 KiB). A request that arrives alone costs one socket
read, and a pipelined burst is taken a chunk per read. The refill runs only when
no complete frame is buffered, has no timer, and changes nothing that is
decoded; the read buffer of one connection is at most `4 * F + 2 * READ_CHUNK`
bytes, `F` being the largest frame the limits admit on the wire. Reading ahead
admits nothing: a frame is decoded only when the connection polls for one.
Hot paths are lock-free: schema reads via `ArcSwap::load()`, prepared-statement
lookups via `moka` (W-TinyLFU, `ahash`-keyed), storage via `Arc<StorageEngine>`.
A prepared SELECT or INSERT reads its column types, key positions and result
metadata from a per-statement layout cached beside the plan, so EXECUTE parses
no schema type name. `active_queries` registration takes an uncontended mutex
on the calling thread's own shard and reuses a slot's buffers, allocating
nothing per statement. On a v5 LZ4 connection segments are compressed into the
write buffer and decompressed into a reused body buffer. `SharedState`
holds the shared engine state (`Arc<SessionCore>` via `Deref`) plus the trackers,
metrics, event broadcast channel, and prepared cache. A per-connection in-flight
semaphore (default 128, positive values required) pauses socket decoding at
capacity. The connection keeps draining responses and events, and resumes input
when a response releases its permit. Cancellation can also return capacity;
a borrowed semaphore waiter wakes the connection in that case. There is no
additional decoded-request queue. STARTUP `THROW_ON_OVERLOAD=1` (or `true`)
opts into the previous immediate `Overloaded` response. The limit bounds
concurrent dispatched requests, not total process memory or inline queries.

Responses from dispatched requests are written in batches. When the connection
loop takes a response from its channel it also encodes every response already
queued behind it (at most `MAX_COALESCED_RESPONSES` = 64, with the write
buffer flushed early at `MAX_COALESCED_RESPONSE_BYTES` = 64 KiB) and flushes
once, so responses that are ready together share one socket write. It never
waits for a response that is not queued: a lone response is flushed at once,
and there is no timer. Each response keeps its own v5 segments, and bytes and
order on the wire are those of separate sends. The loop reads no further
request until the flush returns, so a client that stops reading still stops
the reader. Pinned by `connection_write_coalescing_tests.rs`.

The loop and its request handlers run on the same `cql` runtime. A handler
that finishes wakes the loop into its worker's LIFO slot, so the loop used to
run before the handlers queued behind it and wrote one response per socket
write even for a pipelined burst (16 pipelined PREPAREs: 16 writes). When the
channel is empty but other requests on the connection are still in flight, the
loop now steps aside once (`COALESCE_YIELDS`, `[cql] write_batch_yields`,
default 1): it requeues itself at the back of the worker's run queue, the
queued handlers run, and their responses join the batch (the same burst: 1
write). It is a requeue, not a timer. A request alone on its connection never
steps aside. `0` restores the previous behaviour.

`/metrics` exposes `ferrosa_cql_response_flushes_total`,
`ferrosa_cql_responses_flushed_total` and
`ferrosa_cql_response_steps_aside_total`; responses over flushes is the
responses per socket write a run achieved.

## Data flow

**Optional metadata discovery.** After registered virtual-table lookup, a
missing `system_schema` table returns `Invalid` (`0x2200`). Drivers may probe
optional vendor metadata without requiring grants on nonexistent tables.
Supported metadata routing and user-table authorization are unchanged.

**Write (INSERT/UPDATE/DELETE).** Frame bytes → `CqlCodec::decode` → opcode
dispatch in `connection` → `parser` → `Statement` → `router::route()`. The router
checks permissions (M8), converts `Term`s to `CqlValue`s via `bridge`, builds the
`DecoratedKey` + storage `Row` via the re-exported `ferrosa-row-bridge` builders,
and applies through `SessionCore`'s write path / `StorageEngine`. LWT statements
(serial consistency set, cluster mode) detour through `accord_router` →
`route_lwt_via_accord`. Standalone conditional statements
(`IF <cond>`/`IF EXISTS`/`IF NOT EXISTS`) take `local_lwt::lock_partition`, read the
row, evaluate with `accord_router::eval_if_conditions`, and write only if it holds,
replying `[applied]` (+ current values). A conditional inside a transaction block
is rejected with `CqlError::ConditionalUnsupported`. A BATCH with a conditional
member goes to `router::conditional_batch`: it must write one partition, which is
read once and written in one mutation, through Accord in a cluster and under
`lock_partition` standalone. A void/applied RESULT frame is encoded back.

**Write deadlines.** `router::deadline::statement_deadline` runs at the top of
`route()` and gives every later path the statement's `WriteDeadline`, or refuses
the statement. In a cluster the deadline goes to the Accord driver
(`ferrosa_cluster::accord::deadline`), after a check that every known peer
advertises `CAP_ACCORD_DEADLINE`; standalone it is compared with the clock under
the partition lock, after the read and right before the write.

**One `route_batch`, two spellings.** Both `BEGIN BATCH … APPLY BATCH` and the
protocol BATCH (opcode 0x0D) build an `ast::BatchStatement` and route it as
`Statement::Batch`. `connection::handle_batch` decodes the members (and maps the
type byte through `batch_type_from_wire`, refusing an unknown one), then hands the
whole batch to `router::route_batch`; it does NOT route members one by one. That is
what makes the conditional verdict, the size cap, the per-member authorization and
LOGGED atomicity identical for a text client and a driver — before this, the opcode
path applied a conditional batch's unconditional members and answered void, and
dropped the batch type (CQL-32, t_70b83093). The contract is formalised in
`specs/lean4/Ferrosa/Cql/Batch.lean`.

**Read (SELECT).** Same front half; `router::route_select` resolves the table,
plans the scan (`planner`, ORDER BY classification), reads `Partition`s from
storage. Compound clustering slices such as
`(recorded_at, entity_id) > (?, ?)` (t_4d8925f4) retain tuple order through
PREPARE metadata and use lexicographic row-value comparison after validating
declared clustering-key order. `WHERE <full partition key> AND <indexed_col> = ?`
(t_430c4188) is a
KEYED index consult: `WritePath::index_read_in_partition` routes to the
partition's replicas, each consults its secondary index restricted to that
partition, and only the matching rows are point-read — O(matching rows), never
O(partition rows), with an EXPLAIN plan of `PartitionIndexLookup`. The router
passes the client's consistency level through to the coordinator (t_2f174c97),
preventing a slow non-required replica from imposing the Bulk timeout. The router
trusts an empty keyed consult only when the local write path can treat the
storage `IndexStateTracker` as authoritative and that tracker reports the index
current with no pending SSTable backfill; clustered reads keep the bounded
partition fallback so remote replica lag cannot hide matches. The router then
decomposes partitions to rows via the re-exported
`partition_to_rows_with_storage_mapping` (tombstone/TTL skipping, storage→table
column mapping), applies projection/LIMIT/paging, and `result.rs` encodes the
Rows RESULT frame (with `paging_state` when more pages remain).

Scan-order full scans use raw partition/clustering continuation, including when
`LIMIT` or `ALLOW FILTERING` is present. The limited cursor records the original
limit and cumulative returned rows; the collector receives only the remaining
limit. A paged response retains one page and uses one-row lookahead only when
more rows could be returned. Reaching the global limit needs no lookahead or cursor.
This avoids both a fetch-size result cap and restarting the scan for each page.
The configurable 5,000 default is an internal cursor/FTS batch size, not a total
ordinary-scan limit. Unpaged queries return their complete requested result in
one protocol response, so their output buffer scales with that result; they
never advertise a paging state.

Global scalar secondary-index plans use `WritePath::index_read_stream`.
COUNT folds directly over the bounded-per-hop stream, and a plain `LIMIT` stops
the consumer at the requested row count. Multi-index AND plans retain only
`O(result)` partition-key membership sets for non-primary streams and keep the
primary partitions lazy; coordinator cross-replica deduplication retains
`O(result)` row identities. An empty index result is a real empty result; it
does not trigger a full-table fallback. CREATE INDEX populates its scalar
memtable index from pre-existing active and flushing rows before publication,
so removing that fallback does not create a visibility gap for unflushed data.

Paged `SELECT DISTINCT` over every component of a composite partition key uses
a partition-granular projected stream. It emits one logical row per partition,
looks ahead by one partition to decide whether a continuation exists, and stores
only the last emitted partition key in `paging_state`. This keeps paging exact
even when a partition contains multiple clustering rows; partial partition-key
filters continue to require `ALLOW FILTERING`.

`PartitionIndexLookup` and the generic scalar equality plans only consider
B-tree, hash, composite, phonetic, and filtered indexes. Full-text, vector, and
geo indexes use their dedicated operators; allowing them into a scalar `=` plan
would consult an incompatible storage map and could turn a valid keyed read
into a false empty result when, for example, a full-text and phonetic index
share the same column.

**Prepared metadata.** `connection::handle_prepare` counts placeholders from the
AST and emits the same number of ordered variable specifications. Table-backed
markers resolve through the schema; statement-only markers use typed synthetic
names. In particular, `SELECT ... WHERE pk = ? LIMIT ?` advertises the key
column followed by `[limit] : int`, allowing strict drivers to bind both values
without treating `limit` as a missing schema column.

Full-text predicates (`WHERE col = fts_match('...')`) take a dedicated branch:
it resolves the registered `FullText` index for the searched column (ignoring
phonetic/scalar indexes that target the same column), then resolves matching
row-granular doc keys through the cluster write path
(`WritePath::fulltext_search`) — which scatter-gathers across every node's local
FTI and unions the keys — then point-reads the distinct matched partitions in
deterministic (partition-key byte) order, retains only the rows whose FULL
primary key matched (t_da51e20c), and post-filters. A coordinator-local index
lookup previously made `fts_match` non-deterministic on a cluster (BUG-F-007);
standalone/pair still resolve locally.

The arm's coordinator memory is bounded (t_ee98faa0 — a broad `fts_match` over
a large table previously accumulated every matching row before applying LIMIT
and OOM-killed a live node): with a LIMIT, the fetch loop stops point-reading
as soon as `limit` rows survive the post-filter (peak ≈ limit rows + one
partition); with no LIMIT, it builds one page per response (client `page_size`
or the default scan page size) and returns a `PagingState` continuation
(partition-granular cursor), so the complete result is delivered across pages
while the coordinator holds ≈ one page + one partition. Results are never
truncated server-side — bounded only by the query's own LIMIT.

Layer 2 (t_ee98faa0, replica side): with a LIMIT the arm pushes the
query-derived `k` down the write path (`fulltext_search(.., Some(k))`), so
every replica holds a bounded top-k working set and the unioned hit set is
O(replicas × k) — the previous O(matches) hit-set residual now applies only to
no-LIMIT statements, whose complete match set is genuinely required. If
post-filtering (non-fts predicates + row-granular key retain) exhausts the
bounded hit set before `limit` rows survive, the arm escalates geometrically
(k → 4k → …) and re-runs; it stops as soon as the union is provably complete
(union smaller than the requested k means no replica truncated). Peak memory
is O(final k) — derived from the query's LIMIT and the actual post-filter
selectivity, never a server constant.

See [data-flow.md](data-flow.md) for the sequence diagrams.

## Key invariants

1. **One row encoder.** Encode/decode is the re-export from `ferrosa-row-bridge`;
   no second encoder exists in this crate (D10). A divergent copy would silently
   corrupt cross-front-end reads.
2. **Permission check on every route.** Each `route_*` function calls
   `Schema::check_permission` (M8); warn-mode logs+counts denials but proceeds.
   Writes go through `check_write_permission`: MODIFY always, plus SELECT for any
   conditional (`IF ...`) statement, checked before the condition is evaluated or
   the row is read (fail closed; no row data and no existence signal on denial).
   `authorize_conditional_statement` applies this at the top of `route()`, and the
   `materialize_*` helpers (batches, transactions) share it.
2a. **One ALLOW FILTERING scan WARN per plan.** A full scan states itself at WARN
  the first time a `(keyspace, table, predicate column, operator)` plan is seen
  on this node and at DEBUG thereafter, so one recurring scan cannot flood the
  log (DT-16). This demotes the log line only — `FullScanTracker::record` still
  runs on every scan for `system_observability.full_scan_reasons`; the dedup
  lives in the same tracker (`FullScanTracker::scan_warn_is_first`), so the log
  and the virtual table cannot disagree about what "first" means.
3. **Batch size capped.** `MAX_BATCH_STATEMENTS` (default 500, M12) bounds BATCH.
4. **Range-checked narrowing.** `bridge` range-checks all narrowing integer
   conversions (M5); no `unwrap()` on user data (M4).
5. **Fail loud on the Accord gap.** LWT routing in standalone/pair mode returns a
   clear `ServerError` rather than silently falling back to a non-linearizable
   local path (p0-03 policy).
5a. **A condition is never dropped.** Every write path either evaluates its `IF`
   clause atomically or rejects the statement (`ConditionalUnsupported`) before
   writing; none applies a conditional statement unconditionally (t_cd5142b5).
5b. **A deadline is never dropped.** A statement with `USING DEADLINE` is either
   bounded by it or refused; unset and null bindings are refused, not treated as
   "no deadline".
6. **16-byte TimeUUID from `now()`.** `eval_now()` guarantees a 16-byte encoding —
   a short one wedges TimeUUID-clustered tables at flush.

## Native protocol version behavior

- The wire codec accepts **v3, v4, and v5** request bytes and replies with the
  negotiated response byte (`0x83`, `0x84`, or `0x85`).
- **v6+ is rejected** with a `ProtocolVersionMismatch` error that advertises v5
  as the greatest supported version.
- The `SUPPORTED` response advertises **v3, v4, and v5** in
  `PROTOCOL_VERSIONS`. The DataStax Java driver 4.x auto-negotiates v5 and
  passes all 38 smoke tests, including CREATE INDEX followed by DROP KEYSPACE
  through the control-connection schema-agreement path.
- **v5 handshake and modern framing are fully implemented**: self-contained
  frames with CRC24/CRC32, multi-envelope decode (the DataStax driver pipelines
  multiple queries in a single v5 frame), and the v5 `result_metadata_id` in
  PREPARE/EXECUTE responses. v5 is compatible with the DataStax Java driver /
  native-protocol library.
- **Schema-change events** are broadcast to registered control connections via
  a `broadcast` channel, with a `watch` channel fallback so that control
  connections that reconnect after a DDL can still receive the missed event.
  The forwarder is the sole replay path: each retained event is delivered at
  most once, preventing duplicate client metadata refreshes after index DDL.
- **Bound "not set" values (v4+).** A `[value]` of length -2 decodes to
  `Term::Unset`; -1 is null; any other negative length is a protocol error.
  `connection::apply_unset_values` runs on every bound statement (QUERY with
  values, EXECUTE, BATCH members) before routing: an unset INSERT value or SET
  assignment is dropped so the stored cell is untouched, an unset
  `USING TIMESTAMP`/`TTL` is absent, and an unset WHERE/IF value or map key is
  refused naming the column. EXECUTE skips its fast paths when any value is
  unset (FMEA CQL-33, t_55203bf0).
- **Built-in aggregate result types.** `avg`/`sum`/`min`/`max` are typed in
  ROWS and PREPARED metadata by `router::builtin_aggregate_result_type`, and
  the value is encoded from that same table, so a driver can always decode by
  the metadata (FMEA CQL-34, t_c8e4a581).
- **Counter tables.** A table with a counter column is a counter table: its
  non-key columns must all be counters, no key column may be one
  (`validate_counter_columns`, CREATE TABLE), and every INSERT path refuses it
  (`refuse_insert_into_counter_table`); counters change only by UPDATE
  (FMEA CQL-35, t_09812803).
- **Column types resolve at DDL time.** CREATE TABLE and ALTER TABLE ADD
  resolve every column type (`refuse_unknown_column_types`) and refuse an
  unknown one with `Unknown type ks.name` (FMEA CQL-36, t_e3ba3c8b).
- **Not-applied LWT results.** `not_applied_columns` picks the columns a
  failed conditional write shows, for the standalone and the Accord path:
  none for a missing row, the whole row for `IF [NOT] EXISTS`, the
  conditioned columns for `IF <col>` (FMEA CQL-37, t_05ab006c).
- **Built-in call column names.** An unaliased `writetime(c)` / `ttl(c)` is
  named by its call text through `router::builtin_call_column_name`, in the
  execute path and the PREPARE metadata alike (FMEA CQL-39, t_fd1c60ec).
- **system_schema.types.** Field types are rendered by
  `bridge::udt_field_type_name` (every collection, tuple and user type
  frozen), and the route filters and projects like system_schema.columns
  (FMEA CQL-38, t_cdc02e9c).
- Remaining v5-only features not yet complete are tracked in
  [roadmap.md](roadmap.md).

## Position in the dependency graph

## CQL Accord transaction resource bounds

`TransactionRegistryConfig` reads per-node bounds at startup from
`FERROSA_CQL_TRANSACTION_MAX_OPEN` (default 10,000 open transactions),
`FERROSA_CQL_TRANSACTION_MAX_STATEMENTS` (10,000 staged reads and writes per
transaction), `FERROSA_CQL_TRANSACTION_DEFAULT_TIMEOUT_MS` (10,000 ms),
`FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS` (600,000 ms), and
`FERROSA_CQL_TRANSACTION_REAPER_INTERVAL_MS` (1,000 ms). Invalid overrides log
an error and select the full default set without stopping startup. These values
bound transaction registry memory and abandoned staged state; they do not
configure PostgreSQL MVCC. Operator guidance is in the public
[`PROFILE.md`](../../PROFILE.md).

A hub, not a leaf. Depends on eleven sibling crates (`ferrosa-cdc`,
`-cluster`, `-common`, `-index`, `-net`, `-row-bridge`, `-schema`, `-session`,
`-sstable`, `-storage`, `-udf`); depended on by `ferrosa`, `ferrosa-ctl`,
`ferrosa-flight`, `ferrosa-loadgen`. See the
[root crate index](../../specs/crates.md) for the full graph.

## jsonb (T-150)

jsonb has no CQL literal binding yet: `term_to_cql_value` refuses every literal into a jsonb target with a "not yet supported (T-170/T-171)" error, and `CONTAINS` over `list<jsonb>` errors instead of matching nothing. Results follow D6a: the wire type is varchar and the cell is the JSON text; `toJson` prints the document. LWT `IF` orders jsonb by D18 (T-150).

### Cell payload boundary

Storage cells expose immutable `CellBytes` slices. Typed result decoding
borrows these bytes; legacy blob result values still explicitly own vectors at
the `CqlValue::Blob` boundary.

Limited scan continuations use a signed, versioned outer envelope (`FF 4C 53`,
version 1) around the raw scan position and cumulative LIMIT progress. Older
coordinators reject this envelope instead of interpreting its key as an offset.
Resume an in-flight limited query from its first page if a coordinator rejects
its token after an upgrade; unlimited scan tokens retain their existing format.

## Immutable scalar scan values

Plain scalar projection consumes decoded page rows. Identity projection retains the page and row buffers; reordered projection moves cells, and repeated immutable payloads share backing. LIMIT and paging move selected rows rather than cloning a page. Function/UDF/toJson evaluation retains the established evaluation path. Scalar text/blob decoding shares immutable storage backing; wire framing still appends bytes into bounded response buffers. This does not promise end-to-end zero-copy network writes. Page sizes, cursors, row ordering and total-query LIMIT semantics remain unchanged.

### Direct keyspace cleanup and lifecycle ordering

Direct `DROP KEYSPACE` runs schema removal and physical cleanup on the blocking
DDL task pool. Its job owns the compaction pauses, shared schema lifecycle writer
and completion notification, including when the requesting client disconnects.
The response is sent only after durable recovery intents and physical cleanup
succeed. Direct keyspace/table CREATE and ALTER, table DROP, and index CREATE
and DROP wait for the same lifecycle writer on the blocking pool. Their jobs own
storage updates, existing durability barriers and completion events, so client
cancellation cannot interrupt those effects. A same-name CREATE cannot publish a
new incarnation while old directories are still being removed. Paired and cluster
DDL paths retain their existing coordination behavior. Role/permission updates and local type alteration also execute their authorization and persistence inside owned blocking jobs. Shared Direct execution for type/function operations uses the same blocking boundary; no synchronous lifecycle lease is retained across an await.


Direct role-membership changes, function removal, and aggregate creation/removal
perform their permission checks after their blocking job acquires the lifecycle
writer. Aggregate creation also rechecks its state/final function dependencies
there. Direct function replacement validates and publishes its component before
removing old metadata, then performs DROP and CREATE in that same owned job and
lease. Dropping the requesting future cannot submit only the DROP half of an
admitted replacement. Pair and Cluster coordination keep their existing paths.

Direct conditional CREATE/DROP rechecks existence and the existing authorization
policy under the lifecycle writer before changing metadata, physical state or
persistent rows. Conditional no-ops do not change schema version, audit or native
events. Table-event jobs report whether they applied a change and the table they
actually changed; index removal resolves and authorizes its current owner there.
Index creation validates the current parent/target columns and rebuilds filtered
predicates from current types and storage ordinals before persistence. Existing
aggregate IF NOT EXISTS returns before irrelevant proposed dependency validation.

### Synchronization and verification update (2026-12-03)

A BATCH at SERIAL is refused as one sentence without source indentation; conditional members at regular consistency are refused by route_batch. Batch flags/default timestamps remain the separately tracked follow-up t_c6b8ff58.

Declared DESC and mixed clustering orders are honored by SELECT as introduced
in prerequisite PR #699. Non-ascending partitions currently materialize the
whole partition to reorder rows, and resumed pages re-read their partition.
Reverse storage reads and index-path ordering remain follow-ups; this candidate
does not claim zero-allocation or bounded-memory DESC scans.


### Prepared SELECT storage-layout reuse

Prepared EXECUTE shares immutable partition/clustering column indices, storage-to-table
mappings and full column-name arrays through `Arc`. Entries require the same schema
snapshot identity and resolved keyspace/table; a schema publication makes old entries
ineligible. Old borrowers can finish using their immutable arrays. Authorization,
bind values and partition reads still run for every execution. No row results are
memoized. Result type resolution and projection-vector construction still occur per
request; this is not an allocation-free query path.

The configured prepared-cache approximate byte weight is divided 75% for AST plans
and 25% for storage layouts. Layout weights include vector/string capacity. These
Moka eviction limits are cache weights, not a hard process RSS limit; active Arc
borrowers can outlive eviction. A controlled mixed-CQL A/B test found no adaptive throughput improvement; this cache is not a validated throughput optimization.

## Scored full-text search (2026-12-06)

`SELECT id, fts_score(body) FROM t WHERE body = fts_match('query') LIMIT k`
projects the engine BM25 score as a `double`. LIMIT queries return rows in
BM25 order (score desc, doc key asc) and apply the LIMIT after post-filtering.
A no-LIMIT `fts_score()` query materializes the complete scored match set;
key-only no-LIMIT queries keep the bounded streaming path. `fts_score()` is
rejected without an `fts_match` predicate. The parser does not accept
`SELECT *, fts_score(...)`; project columns explicitly.

## Cell metadata and list paths

The JSON DML and scalar projection modules share the existing value codecs.
Partition counting and per-partition limits use the spill-backed cursor.
Unsupported groupings and projection combinations fail explicitly.
Early transaction rejection clears the request binding so a later statement
cannot join the rejected transaction.

### ANN and literal consistency

ANN OF resolves its index from the query schema snapshot once. Both search
and reranking use the chosen metric. Reranking borrows the existing vector
bits as float slices. Unsupported metrics fail before schema publication.
The parser and literal cache use the same numeric text conversion. The
decimal bridge stores a signed arbitrary-precision mantissa and i32 scale.

## CQL mutation and metadata support

Standalone whole-row DELETE supports a complete partition key, optional
clustering equality prefix and scalar bounds on the next clustering column.
The timestamp suppresses older and equal writes even after restart. Column,
transactional and conditional slices are refused. Archive and snapshot
restrictions apply to the local range journal.

A conditional batch (INSERT, UPDATE and DELETE) writes one partition of one
table and is one decision: every condition holds and all members are written,
or none is and the reply is `[applied] = false`. Each member names one row by
its full primary key and writes no static column. A condition may read one on a
standalone node only: the votes a cluster decides on carry no static values.
Integer arithmetic transactions validate all reads before committing the write
set. A failed condition or stale read aborts the set. They refuse a deadline.
ScyllaDB Rust Driver 1.10 or newer receives native vector schema names during
metadata discovery. Unknown clients and older versions retain blob metadata.

## Native UDT fields

CQL supports `UPDATE places SET address.zip = ? WHERE id = ?` on
non-frozen UDT columns created or added with the field layout. A prepared
marker takes the declared field type. Each assignment writes a timestamped
cell with a two-byte position. Other fields need no read or rewrite. A null
value deletes that field. Whole-value writes shadow older fields. Frozen
values still require whole-value replacement. Duplicate fields and mixtures
of a whole column and its fields are rejected before the write.

UDTs are schema types. The WASM function runtime does not participate.
Legacy whole-value columns without the field layout require migration
before partial updates. No automatic migration runs at startup.

### Prepared INSERT ownership

The connection shares its authenticated role through an Arc. Each request
still checks permissions and consistency. The prepared layout keeps the
storage table ID, the access-counter key and the transaction advisory flag.
Reuse requires the same live schema snapshot, resolved keyspace and table.
A miss rebuilds column types and checks counter-table restrictions. Counter
updates borrow the cached key after successful writes.

Two bind terms, one partition component and one regular cell fit inline.
Wider shapes spill to vectors. Blob binds move directly into a literal and
then into shared cell storage. The response writer moves its frozen buffer
into the outgoing frame. A new partition additionally retains a skiplist
entry, a synchronized slot, a shared partition and its row list.

### Per-connection worker reuse

Concurrent dispatch takes a permit before selecting an idle worker or starting
a new one. The response carries both the permit and the only idle worker
handle. A dispatch fills that worker's single slot and drops the handle to
notify it. Dropping an unused handle wakes the worker with an empty slot and
retires it. A request already accepted still runs to completion after a
disconnect. Each iteration receives a fresh keyspace and authentication
snapshot, stream ID, tracing span and timer. The negotiated metadata scope
belongs to the connection. Memory for idle workers follows the connection's
peak admitted concurrency until the connection closes.

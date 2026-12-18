# ferrosa-cql

Blob-to-JSON conversion writes lowercase hex into one pre-sized output string,
including the quotes and `0x` prefix. It preserves output bytes without allocating
a temporary string per input byte. The bridge tests cover empty values, padding,
mixed bytes and a larger payload.

> The CQL native-protocol (v4/v5) server — the client-facing front-end to the
> Ferrosa database. The largest, most central crate in the workspace (~54k LoC).

## What this crate is

`ferrosa-cql` implements the Cassandra-compatible **CQL native binary protocol**
end to end: TCP accept loop, per-connection framing, SASL auth, a hand-written
lexer/parser, query routing into schema and storage, the result-set encoder,
prepared statements, pagination, lightweight transactions (LWT) over Accord, and
the streaming `SUBSCRIBE`/CDC extension. Clients are standard CQL drivers
(scylla-rust-driver, cdrs-tokio, the DataStax Java driver, NoSQLBench).

It is the integration hub of the storage stack: it depends on eleven sibling
crates and is the place where a wire frame becomes a storage mutation or a read.
The companion SQL front-end (`ferrosa-postgres`) shares this crate's *row codec*
— that logic was extracted to `ferrosa-row-bridge` (decision **D10**) and is
**re-exported** here at its original public paths so in-crate callers are
unaffected (see [Bridge re-export](#bridge-re-export-d10)).

## What's implemented

- Pair read replicas accept native CQL read connections. Inline, prepared,
  conditional and transactional mutations are rejected with `Overloaded` before
  execution or forwarding; clients must send writes to the primary. A persisted
  authority fence still prevents admission until the node is safely recovered.
- **Table-access producer wiring.** Ordinary/prepared scalar reads and writes
  share the tracker's instance with `system_observability.table_access_summary`.
  Read counters classify the chosen PK, index/token-range or full-scan path;
  metadata COUNT is a full-range metadata traversal. Writes count successful
  ordinary mutations (including unlogged batches). These are CQL route counters,
  not physical disk-operation counters or cross-protocol totals. LOGGED batch
  and Accord transaction instrumentation remain separate coverage work.

- **TCP server** (`server.rs`) — accept loop, per-connection Tokio task, optional
  rustls TLS, per-IP and global connection caps, per-connection in-flight
  semaphore pausing socket reads on saturation, `auth_disabled` resolution.
  Responses continue draining while input is paused, releasing capacity without
  an extra request queue. `max_in_flight_per_connection` must be positive
  (default 128). Clients can request fail-fast admission with STARTUP
  `THROW_ON_OVERLOAD=1` (`true` is also accepted). This changes connection
  admission only; storage/resource errors can still return `Overloaded`.
- **Frame codec** (`frame.rs`) — `tokio_util::codec` `Framed` decoder/encoder for
  the 9-byte CQL header + body, opcode table, LZ4/Snappy body compression, and a
  custom `STREAMING_FLAG` (bit 0x10) for SUBSCRIBE response frames.
  **Compression by protocol version (CQL-36).** v4 compresses each envelope
  with LZ4 or Snappy. v5 segments define LZ4 only (`native_protocol_v5.spec`
  §2.3), so a v5 STARTUP asking for Snappy is refused with the reference's
  protocol error, "Snappy compression is not supported in protocol V5", and
  commits nothing. A codec configured for v5 + Snappy anyway sends its segments
  uncompressed and refuses a compressed one by name. A Snappy encode error is
  returned, never replaced by the uncompressed input.
  **Read buffer refill (2026-12-10, `read_room.rs`).** `Framed` tops its read
  buffer up to one byte of room only, and every decoded frame takes its bytes
  out of that room, so over each 8 KiB a request was split across two reads and
  a burst was taken 8 KiB at a time. The decoder now refills the room to 32 KiB
  when it needs more bytes and less than 8 KiB is left. Reads that returned
  bytes on loopback, v4 and v5 alike, before and after: 64 requests of 1 KiB
  written at once 10 -> 3; the same one at a time 73 -> 64
  (`read_buffering_tests.rs`, which also decodes every stream in pieces and
  whole and compares; `benches/read_buffering_bench.rs`). A request that arrives
  alone never cost a header read plus a body read. A connection that has
  decoded a frame holds a 32 KiB read buffer where it held 8 KiB.
  On a v5 connection the envelope is additionally wrapped in the modern frame
  format (3-byte length/flag header + CRC24, payload, CRC32).
  **LZ4 v5 segments are compressed and decompressed in place (2026-12-14,
  t_8cac6a73).** A response is compressed straight into the write buffer
  (`put_v5_lz4_segment`) from an envelope buffer the codec reuses, and a
  compressed request is decompressed straight into a reused body buffer. Before,
  each response was copied into a fresh envelope, compressed into one vector and
  copied behind a length prefix into a second, and each compressed request was
  copied behind a prefix and decompressed into a vector that allocated again
  when sliced. Per prepared EXECUTE, against an uncompressed v5 connection:
  SELECT response 5.02 -> 1.02 extra allocations, compressed INSERT request
  7.97 -> 0.99 (`tests/front_end_per_request.rs`). The one left is `lz4_flex`'s
  own 8 KiB match table, which `compress_into` builds per call and its API
  cannot reuse. Snappy and v4 compression keep the old copying form.
  Auth-enabled connections switch at the `AUTHENTICATE` response boundary, so
  `AUTH_RESPONSE` and `AUTH_SUCCESS` use checksummed v5 frames as clients expect.
  A payload is capped at `V5_MAX_PAYLOAD` (2^17−1 = 128 KiB) by the 17-bit
  length field, so
  **an envelope larger than that is split across consecutive frames, every one
  of them marked `isSelfContained=0`**; the receiver reassembles by reading the
  envelope header's own length and accumulating until it is satisfied, since a
  multi-frame envelope has no terminating marker. Both directions are
  implemented and round-tripped in tests. (This path previously asserted on
  oversize payloads, which panicked the CQL runtime thread and dropped the
  connection for any response page over 128 KiB.)
- **Connection state machine** (`connection.rs`, ~4k LoC) — STARTUP → (AUTH) →
  READY handshake, per-opcode dispatch (QUERY / PREPARE / EXECUTE / BATCH /
  REGISTER / OPTIONS), bind-marker counting, subscription push pump. PREPARE
  metadata preserves bind order and includes synthetic typed specs for
  non-column parameters such as `LIMIT ?` (`[limit] : int`), so strict drivers
  receive one variable specification per placeholder.
- **Lexer + parser** (`lexer.rs`, `parser.rs` ~5.9k LoC, `ast.rs`) — hand-written
  tokenizer and recursive-descent parser producing a `Statement` AST: full DML,
  DDL (keyspace/table/index/type/role/function/aggregate), BATCH, LWT `IF`
  clauses, `USING TIMESTAMP/TTL`, ANN/geo `SELECT` extensions.
- **Router** (`router.rs`, ~22k LoC) — the central dispatch: `route()` classifies
  a `Statement`, tracks it for observability, checks permissions (M8), and
  delegates to `route_select`/`route_insert`/`route_update`/`route_delete`/
  `route_batch` and the DDL/role handlers. Fast paths exist for prepared
  SELECT/INSERT. **They parse no schema type name per EXECUTE (2026-12-14,
  t_8cac6a73):** each column's type, key position and storage index, the
  partition key's types, and the result metadata are resolved once per prepared
  statement and schema snapshot into a `SelectStorageLayout` / `InsertLayout`
  held in `PreparedCache` beside the plan, keyed by prepared id and checked
  against the snapshot and table on every hit. Type-name parses per EXECUTE:
  INSERT 3 -> 0, SELECT 0 after the change (`tests/front_end_per_request.rs`).
  `PreparedCache` hashes its 16-byte ids with `ahash` instead of SipHash, as
  `param_cache` does. ORDER BY classification picks an inline vs. spillable temp-sort
  plan. Carries the security mitigations (M8 permissions, M12 batch cap).
  Standalone role create/alter/drop handlers also write the authoritative
  `system_auth.roles` row before acknowledging success, matching the
  pair/cluster persistence contract.
  The `DEFAULT_RANGE_READ_LIMIT` (10_000) result cap is removed for the
  O(1)-streamable full-scan shapes, which are bounded only by the query's own
  `LIMIT` — never a server-side row cap: projected scans (e.g. `SELECT DISTINCT
  <partition-key column>`) stream through `range_read_projected_stream_all_with`;
  paged `SELECT DISTINCT` over the complete partition key emits exactly one row
  per physical partition and resumes at partition boundaries, so clustering-row
  multiplicity cannot consume page capacity or skip a partition;
  scalar aggregates (`SUM`/`MIN`/`MAX`/`AVG`) fold through an O(1) streaming
  accumulator (`stream_builtin_aggregates`) over the uncapped
  `range_read_stream_all_with` (exact over the whole table, no `all_rows`
  materialization). Their result is typed by one table,
  `builtin_aggregate_result_type`, the same one that encodes the value:
  integer columns keep their type (`avg(int)` is an `int`, truncated, as in
  Cassandra), `float` stays `float`, `counter` is `bigint`, and every other
  type is `double` (CQL-34). A user `LIMIT N` above the storage OOM guard streams
  (take-`N`) instead of a `Vec` materialization.
  **Result cursors** (`result_cursor.rs`). A full-table SELECT whose result
  cannot be produced in scan order — `ORDER BY` (with or without `LIMIT`),
  `DISTINCT` over an arbitrary projection, or a non-aggregate function
  projection — is answered from a server-side `ResultCursor`
  (`serve_result_cursor` / `build_result_cursor`). The first request scans the
  table ONCE: with `ORDER BY`, filtered rows go into a spilling
  `ferrosa_storage::ExternalSorter`; otherwise rows are projected,
  de-duplicated for `DISTINCT` (`SpillingDedup`, resident keys
  `FERROSA_CQL_DISTINCT_RESIDENT_KEYS`) and spooled in arrival order, and a
  `LIMIT` stops the scan. Each response reads ONE page from the cursor; if rows
  remain, the cursor is parked in the node's `ResultCursorRegistry` and the
  client gets a signed, versioned cursor token (`CursorToken`) as its
  `paging_state`. Paging is O(page) per page and O(table) in total; the result
  is never collected. A parked cursor holds files and a merge head only — no
  storage scan, scan-pool slot or thread — and is deleted with its spill
  directory when idle past `FERROSA_CQL_RESULT_CURSOR_TTL_SECS` (default 300),
  `FERROSA_CQL_RESULT_CURSOR_CLOSE_GRACE_SECS` (default 30) after its
  connection closes unless a page is read meanwhile, when its last page is
  read, or when the request reading it is cancelled. A node holds at most `FERROSA_CQL_RESULT_CURSOR_MAX`
  (default 256) open cursors and refuses more with `Overloaded` before
  scanning. A token for an expired/closed cursor, from another node or a
  restarted one, for another query or role, a stale page, or a pre-cursor
  (offset or scan-position) paging state is a clear `Invalid` error — never a
  silent restart or a partial result. A cursor lives on the node that built
  it; the token names that node, and any other coordinator forwards the page
  request to it over internode (`MsgType::ResultCursorPage`,
  `result_cursor::forward_page`, Data lane deadline) and relays the reply, so
  a driver may send the next page anywhere (scylla-rust-driver retries the
  remaining pages on another node after a broken connection). It forwards only
  to a peer that advertised `CAP_RESULT_CURSOR_PAGE` in its handshake; an older
  node, an unreachable owner, or an owner that restarted gets a named error.
  The stored rows are final result rows prefixed by their sort key, so the
  owner serves a page with no statement context.
  An UNPAGED request (no page size) still receives the whole result in one
  frame, as the protocol requires, so its heap is O(result).
  Results are bounded only by the query's own `LIMIT`, never a server-side row
  cap (spec: `specs/proposed/streaming-range-reads-no-cap.md`).
  Global secondary-index reads (`SingleIndex`, `IndexScanWithFilter`,
  `IndexIntersection`) stream in row order — `(partition key, clustering)` —
  through `WritePath::index_read_stream(.., after)`, and hold O(sources) at
  every layer (t_50c8bc7d): each node merges its memtable and sidecar posting
  lists, the coordinator merges the nodes and drops replica copies by
  adjacency, and an intersection is a partition-level merge-join with one head
  per index. A plain projection is served one bounded page at a time — the
  client's page size, or `default_scan_page_size()` when unpaged — through
  `collect_filtered_page_from_partition_stream`, and the next page resumes
  strictly after the `(pk, ck)` cursor. Builtin aggregates over an index fold
  as rows stream. `ORDER BY`, `DISTINCT` and non-builtin function projections
  over an index still collect the match set (`collect_index_rows_with_limit`).
- **Scan planner** (`planner.rs`) — rule-based `ScanPlan` selection for SELECT:
  `PartitionKeyLookup` (full PK), `PartitionIndexLookup` (full PK **plus** an
  indexed residual `=` predicate — t_430c4188: keyed secondary-index consult
  restricted to the partition, O(matching rows) instead of O(partition rows),
  routed to the partition's replicas, no ALLOW FILTERING needed). The request's
  consistency level is propagated to that consult (t_2f174c97), so CL ONE
  returns after one successful replica instead of waiting for all replicas.
  Empty keyed
  consults rescan the one partition only while storage reports the index is not
  current; once `IndexStateTracker` is `Current`, an empty consult is accepted as
  a real miss. Ordinary equality plans admit only scalar indexes (B-tree, hash,
  composite, phonetic, and filtered); full-text, vector, and geo indexes have
  dedicated operators and cannot be selected for `column = value`,
  compound clustering cursors such as `(recorded_at, entity_id) > (?, ?)` are
  parsed as ordered row-value restrictions and evaluated lexicographically
  (t_4d8925f4), so ties in the leading component neither skip nor duplicate rows,
  `SingleIndex` / `IndexScanWithFilter` / `IndexIntersection` (global index
  scatter-gathers), `VectorAnn` / `GeoIndex` / `FullTextIndex` (dedicated
  branches). Full-text resolution filters for `FullTextIndex`, so an earlier
  phonetic or scalar index on the same column cannot hijack `fts_match`.
  `FullScan`. `EXPLAIN SELECT …` renders the same plan the router executes.
  **Unselective index keys scan:** with `ALLOW FILTERING`, a `SingleIndex` /
  `IndexScanWithFilter` plan whose key matches at least a tenth of the table's
  partitions (and at least 50 rows) runs as `FullScan` with post-filter instead
  (`scan_instead_of_unselective_index`, backed by
  `TableStore::index_key_is_unselective`, which counts postings only up to that
  threshold). Serving such a key point-reads every row it names; ferrosa-memory's
  single-tenant edge count took 87 s that way. Without `ALLOW FILTERING` the plan
  never switches.
  `CREATE INDEX` on a CLUSTERING column wires the storage engine's
  clustering-component build path (previously a silent schema-only no-op).
  Scalar indexes created after writes synchronously stream pre-existing active
  and flushing memtable rows into the index before indexed SELECTs can use it.
  Rows already in SSTables are backfilled asynchronously. One rule covers every
  index that cannot completely answer on this node — absent from the local
  table though the schema lists it (t_50c8bc7d), or with `IndexStateTracker`
  reporting its build unfinished (t_edd3be70): it is **withheld from the
  planner**, so the query takes the scan its `ALLOW FILTERING` licenses and says
  so at WARN, and is refused — naming each index and why — only when it licensed
  no scan. A partial index never answers as though it were complete, and a
  correct slow answer beats a server error: refusing the licensed case turned
  ferrosa-memory's entity streams into 500s across `main` and every open PR
  (t_12457d3e). Once the index is current, an empty global lookup is a real miss
  and never falls back to a scan.
  **The scan WARN is once per plan (DT-16):** a `FullScan` states itself at WARN
  the first time its `(keyspace, table, predicate column, operator)` plan is seen
  on this node, and at DEBUG after that (`FullScanTracker::scan_warn_is_first`).
  A recurring scan used to write a near-identical line every time — 93 lines from
  one legitimate multi-scan workload — which buried every other WARN. This
  demotes the **log line only**: `FullScanTracker::record` still runs on every
  scan, so `system_observability.full_scan_reasons` (and the
  `/api/observability/full_scan_reasons` endpoint) still counts each occurrence
  and remains the surface to alert on.
  Virtual `system_schema` reads share one projection/aggregate encoder: ordinary
  projections expose exactly the requested metadata, and `count(*)` returns one
  `bigint` row instead of a zero-column frame that standard drivers cannot
  decode.
  Probes for absent optional `system_schema` tables return native `Invalid`
  (`0x2200`), allowing drivers to detect unsupported metadata without retrying
  an authorization failure. Registered virtual tables and application-table
  permissions retain their normal routing.
- **Bridge** (`bridge.rs`) — parser `Term` → wire `CqlValue` → storage
  `CellValue`/`Row` conversions, server-side function eval (`now()`,
  `toTimestamp()`), and the **re-export** of the row codec from
  `ferrosa-row-bridge`.
  Map element assignments (`map[key] = value`) are emitted as complex cells
  whose path is the encoded key and whose value is the encoded map value. They
  therefore compose safely with whole-map inserts and later key removals.
  `DELETE m[key]` writes the matching element tombstone at that path (the same
  cell `m = m - {key}` writes), so the other entries survive, before and after
  a flush (`router::build_delete_mutation`, t_9f4fed77). A prepared `DELETE
  m[?]` binds the key first, as `key(m)`. An element delete on a frozen map
  and a list delete by index (`DELETE l[i]`, t_fa0c1930) are refused by name
  and change nothing.
  **Timestamp bounds validation (Bug C, t_a0f922a3)**: `validate_timestamp_ms`
  rejects any `timestamp` cell outside `[TIMESTAMP_MIN_MS, TIMESTAMP_MAX_MS]`
  (the `ferrosa_common::temporal` calendar range, years -262143..=262142, which
  is chrono's `MIN_UTC`/`MAX_UTC` that client drivers decode) at the **write** boundary — integer-literal,
  string, and bound 8-byte-blob paths alike — so an out-of-range value can never
  be persisted into a cell whose date the driver would fail to decode. On the
  **read** side `cell_to_cql_value` fails loud (`ServerError` naming the offending
  millis) on an already-corrupt on-disk timestamp instead of emitting an
  undecodable value that would crash `SELECT *` for the whole partition. See
  FMEA `CQL-12`.
  **Corrupt cells fail the read (t_cf7ca2cc)**: the row-bridge decomposition
  returns `RowDecodeError`, surfaced as `CqlError::CorruptCell` (server error
  0x0000, message names `keyspace.table`, column and partition key) instead of a
  row with a NULL. See FMEA `CQL-Tcf7ca2cc`.
- **Result encoding** (`result.rs`, `types.rs`) — CQL RESULT-frame encoder, the
  16-bit type system, and the re-exported `encode_value`/`decode_value` codec.
- **Prepared statements** (`prepared.rs`) — `moka` W-TinyLFU cache keyed by the
  MD5 of the query text, weight-bounded. EXECUTE preserves the exact wire
  encoding for scalar types that lack lossless parser literals (`date`, `time`,
  `duration`, `decimal`, and arbitrarily large `varint`) until the value is
  decoded against its prepared column type. A value bound as "not set"
  (length -2) leaves its column untouched: the write it names is dropped
  before routing, and an unset key or condition is refused (CQL-33).
- **Pagination** (`paging.rs`) — opaque `paging_state` cursor (pk + ck +
  remaining-in-partition flag, HMAC-signed) for CQL v5 paging. Queries served
  from a result cursor carry a different token instead (`result_cursor::CursorToken`:
  magic `FF 52 43`, version byte (2), owner host id, node epoch, cursor id,
  page sequence, query fingerprint; signed with the same key); each decoder refuses the other's
  token by name. Paged full-table
  scans resume WITHIN a wide partition (t_a0f922a3): the router decodes the
  cursor into `ferrosa_cluster::write_path::ScanResume { key, clustering }` so
  every producer (local iterator and each remote replica) skips the delivered
  prefix instead of re-streaming it, and the streaming collectors
  (`collect_page_from_partition_stream` / `collect_filtered_page_...`) apply
  the same skip-≤-last as an idempotent second layer. Page-advance +
  exact-union tests (hard per-page timeouts — a stall or cycling cursor FAILS,
  never hangs): `wide_partition_spanning_pages_terminates_exactly`,
  `mixed_wide_and_narrow_partitions_page_exactly`,
  `wide_partition_multi_text_clustering_pages_exactly_after_flush`,
  `many_small_partitions_pk_projection_pages_without_stalling`.
  Scan-order full scans, including `ALLOW FILTERING`, carry the original `LIMIT`
  and cumulative rows returned in a versioned scan cursor. Each page resumes at
  the raw partition/clustering position and returns at most the smaller of the
  client fetch size and remaining query limit. Reaching `LIMIT` completes the
  result without an extra page; a fetch size of 5,000 never caps the whole query.
  Regression coverage: `router::tests::limited_scan_paging` (narrow and wide
  partitions, v4 wire continuation, exact boundaries, filtering, and bounded
  upstream consumption).
  **Wire ingress (`connection.rs`, `decode_query_params`)** — the QUERY/EXECUTE
  `<query_parameters>` section (§4.1.4) is decoded IN ORDER — flags → values →
  `page_size` (flag 0x04) → `paging_state` (flag 0x08) — into `PagingParams`,
  which `build_request_context` threads onto every `RequestContext`. Before the
  t_a0f922a3 LIVE fix these two fields were never parsed: the handlers built
  `PagingParams::default()`, so a driver's `fetch_size` resolved to the server
  default page and the client-echoed cursor was dropped — every page re-served
  page 1 (`has_more` stuck True) regardless of a correct router/coordinator
  paging path. The regression is pinned end-to-end WITHOUT hand-building
  `ctx.paging`: `live_wire_paged_scan_advances_and_terminates_exactly` serializes
  `fetch_size` + the echoed cursor to real wire bytes and re-derives them through
  `decode_query_paging` on every page (3×5000-row clustered table, projected
  `SELECT pk, ck`), asserting each page ≤ fetch_size, strict advance, exact
  15k-row union, and `has_more=false` at exhaustion — plus `query_params_decode_*`
  unit tests over the raw v4/v5 payloads.
- **LWT / transactions** (`accord_router.rs`, `transaction_keys.rs`,
  `transaction_limits.rs`) — routing decision (Accord in cluster mode, local in
  standalone), `IF [NOT] EXISTS` / `IF <cond>` CAS semantics with the `[applied]`
  result column (conditional statements require SELECT as well as MODIFY and
  fail closed with `Unauthorized` before the condition is evaluated, in CQL,
  batches and transaction blocks alike), partition-key extraction for Accord, and per-connection
  transaction limits (concurrency / timeout / key count). Both separately sent
  `BEGIN` / body / `COMMIT` statements and the documented single-query
  `BEGIN TRANSACTION; ...; COMMIT TRANSACTION;` block form use the same
  registry-backed Accord path; body errors roll the block back immediately.
  **Counter tables follow Cassandra's rules (CQL-35).** INSERT into a counter
  table is refused on every path (QUERY, prepared EXECUTE, BATCH), and CREATE
  TABLE refuses mixing counter with non-counter columns and a counter key.
  **Every column type must resolve (CQL-36).** CREATE TABLE and ALTER TABLE
  ADD refuse a type that names neither a built-in type nor a user type in the
  keyspace, nested types included, with Cassandra's `Unknown type ks.name`.
  **A not-applied conditional write shows Cassandra's columns (CQL-37).**
  `[applied]=false` alone when the row is missing, the whole row for
  `IF [NOT] EXISTS`, and only the conditioned columns for `IF <col> ...`, on
  the standalone and the Accord path alike.
  **writetime/ttl columns are named by their call (CQL-39).** `writetime(a)`
  and `ttl(t)` name their result columns `writetime(a)` / `ttl(t)` in QUERY,
  EXECUTE and PREPARE metadata; an alias still wins.
  **system_schema.types matches Cassandra (CQL-38).** Field types are written
  frozen (`frozen<set<text>>`, `frozen<address>`), and the route honours its
  WHERE clause and SELECT list.
  **Every conditional write is evaluated, never dropped (t_cd5142b5).**
  Standalone `UPDATE`/`DELETE ... IF <cond>`, `IF EXISTS` and `INSERT ... IF NOT
  EXISTS` read the current row and evaluate the clause with the same
  `accord_router::eval_if_conditions` the cluster path gates on, atomically
  under a per-partition lock (`local_lwt.rs`) held until the write lands; the
  reply is the standard `[applied]` row (plus current values when not applied).
  Conditions inside `BEGIN TRANSACTION` blocks are rejected with the typed
  `CqlError::ConditionalUnsupported` (code 0x2200) before anything is written.
  **A conditional `BATCH` is decided whole on one partition**
  (`router/conditional_batch.rs`): one read decides every condition and one
  mutation writes every member, as one Accord transaction in a cluster and under
  the partition lock standalone. A batch that leaves its table or partition, uses
  `USING TIMESTAMP` or is a `COUNTER` batch is refused.
  **`USING DEADLINE` (`router/deadline.rs`).** A conditional statement or batch
  applies only before the given epoch-millisecond deadline, else it answers
  `[applied]=false, [deadline_exceeded]=true`. `route` reads the deadline before
  any dispatch and refuses it where it cannot be honoured (unconditional
  statement, transaction, null or unset value, a cluster with an older build);
  the INSERT fast paths, which skip `route`, hand such a statement on. The rule
  and its limits: `specs/reference/cql.md`, "Write deadlines".
  A batch is one decision, not two: `BEGIN BATCH … APPLY BATCH` and the
  protocol BATCH (opcode 0x0D) both build an `ast::BatchStatement` and route it
  through `route`, so the same reply, the same M12 size cap, the same
  per-member authorization and the same LOGGED atomicity apply to a text client
  and a driver (CQL-32, t_70b83093 — the opcode handler used to apply members one
  by one and answer void, which acked a conditional batch and broke LOGGED
  atomicity). The contract is formalised in `specs/lean4/Ferrosa/Cql/Batch.lean`
  (`one_batch_one_verdict`).
  **In cluster mode every condition, `IF NOT EXISTS` included, is evaluated on
  the statement's own row (t_7a0acbc8).** Replicas read the statement's row of
  the target table at the agreed `t` (`ReadPredicate::ReadClusteringRow`, which
  returns that one row, t_5504f601); the coordinator evaluates the condition on
  the row at the statement's clustering and gates the write with
  `eval_lwt_check`. A row with the same key in another table, or another
  row of the partition, does not satisfy or fail the condition.
  **A condition is compared in its column's CQL type (t_d6aefdaa).**
  `lwt_condition.rs` converts each `IF` value once, with the conversion INSERT
  uses, before the row is read or a replica is contacted, then orders values as
  Cassandra does (`decimal` and `inet` by value, `timeuuid` by time, `set` and
  `map` whatever order they were written in). A value that does not convert, an
  unknown column, `<`/`>` with null and `<`/`>` on a duration are errors, never
  `[applied]=false`.
- **SUBSCRIBE / CDC** (`subscribe.rs`, `event.rs`) — per-connection streaming
  subscriptions that re-run an inner SELECT on an interval and push delta frames;
  dual-timestamp (Accord ts + apply ts) events; CQL `EVENT` push via a broadcast
  channel. A reconnecting control connection receives a retained schema-change
  event at most once, avoiding duplicate driver metadata refreshes after DDL.
  The DataStax Java v5 smoke suite exercises the resulting CREATE INDEX → DROP
  KEYSPACE schema-agreement path and passes all 38 checks.
- **Virtual tables** (`virtual_tables/`) — `system_observability.*` runtime
  introspection tables (active_queries, connections, billing, index_usage,
  full_scan_reasons, materialization queues, alerts, query_fingerprints, …) plus
  the Cassandra-compatible `system.peers_v2` topology table.
  **`active_queries` costs a statement no allocation (2026-12-14,
  t_8cac6a73).** `QueryTracker` is a set of shards (twice the cores, a power of
  two, at most 256), each a mutex over a slab of reused slots; a thread always
  registers in its own shard, so the mutex is uncontended in practice. A slot
  keeps its strings when freed, and the label is formatted straight into it
  (`format_args!`), so registration copies bytes into buffers that already have
  the room: no map, no hashing, no shared atomic, one clock read. The table is
  unchanged: it still lists every statement in flight with its label, keyspace,
  client, role and state. `start_time` is now derived when the table is read
  (`now - elapsed`) instead of sampled at the start. Per prepared EXECUTE,
  tracked minus untracked: INSERT 4.04 -> 0 allocations
  (`tests/front_end_per_request.rs`). A shard keeps as many slots as it ever
  had statements in flight at once.
- **Observability** (`observability.rs`, `prometheus.rs`) — per-opcode CQL
  metrics and a Prometheus text renderer.
- **Request metrics** (`request_metrics.rs`) — client load on `/metrics`:
  `ferrosa_cql_requests_total{kind,outcome}` (kind = query/prepare/execute/batch,
  outcome = ok/error/cancelled), a cumulative latency histogram
  `ferrosa_cql_request_duration_seconds{kind}` (0.5 ms to 10 s + `+Inf`), and
  `ferrosa_cql_requests_in_flight{kind}`. Recorded at both dispatch points in
  `connection.rs` (QUERY runs inline; PREPARE/EXECUTE/BATCH run on spawned tasks). A
  request whose task is dropped before it finishes is counted as `cancelled`, not
  lost. Every series is rendered before its first sample so dashboards see stable
  names. `/metrics` had no request-rate or latency series before.
- **Topology** (`topology.rs`) — public-vs-internal address policy for
  `system.local` / `system.peers_v2`.
- **Client** (`client.rs`) — a thin CQL client reusing `CqlCodec`, used by
  `ferrosa-ctl`. A `QueryResult` carries raw cell bytes plus each column's
  top-level type id (`column_types`), so a caller renders a cell by its type
  rather than guessing from its bytes (t_175539d6).

## CQL Accord transaction bounds

The connection-independent `BEGIN TRANSACTION` registry has per-node runtime
bounds loaded at startup. Environment variables override these defaults without
rebuilding Ferrosa:

| Environment variable | Default | Bound |
|---|---:|---|
| `FERROSA_CQL_TRANSACTION_MAX_OPEN` | `10000` | Open transactions in the node registry |
| `FERROSA_CQL_TRANSACTION_MAX_STATEMENTS` | `10000` | Staged reads and writes combined per transaction |
| `FERROSA_CQL_TRANSACTION_DEFAULT_TIMEOUT_MS` | `10000` | Default open transaction lifetime in milliseconds |
| `FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS` | `600000` | Largest accepted `USING TIMEOUT` value in milliseconds |
| `FERROSA_CQL_TRANSACTION_REAPER_INTERVAL_MS` | `1000` | Expiration sweep cadence in milliseconds |

All values must be positive, and the default timeout must not exceed the maximum.
Malformed or inconsistent overrides log an error and use the defaults without
stopping startup. The timeout evicts abandoned staged state; the registry and
per-transaction statement caps bound concurrent memory use. See the public
[`PROFILE.md`](../PROFILE.md) for the operator tuning guide.

## Bridge re-export (D10)

The byte-for-byte CQL row codec and `Partition`→row decomposition do **not** live
here — they were extracted into the dependency-light `ferrosa-row-bridge` crate so
`ferrosa-postgres` can reuse the *identical* encoder/decoder without depending on
this ~54k-LoC crate. `ferrosa-cql` re-exports them at their original paths:

- `ferrosa_cql::types::{encode_value, decode_value}` ← `ferrosa_row_bridge`
- `ferrosa_cql::bridge::{build_decorated_key, build_row, build_delete_row,
  encode_clustering, decode_pk, decode_clustering, partition_to_rows*, …}`
- `ferrosa_cql::bridge::{parse_cql_type, parse_cql_type_in_keyspace}`

`error.rs` provides `From<RowBridgeError> for CqlError` so the hundreds of
in-crate callers see no behavioural change. The rule: **there is exactly one row
encoder, and it lives in `ferrosa-row-bridge`** — a divergent copy is the top
SQL-front-end FMEA risk.

## Error size and the wire contract

Every `Result` on the request path is at least as large as its error and is
moved through async state machines per request, so `CqlError` is a boxed
newtype, `CqlError(Box<CqlErrorKind>)`: 8 bytes (was 104, then 32), and
`Result<(), CqlError>` is 8 bytes and comes back in a register. Match on
`err.kind()` / `err.into_kind()`; variant-named constructors
(`CqlError::Invalid(msg)`, `CqlError::bad_credentials()`) build one. Inside
the kind, variants whose payload is larger than a `String`
(`DdlProposalNotAgreed`, `WriteTimeout`, `AlreadyExists`,
`TransactionFenceClosed`) carry it boxed again (`*Info` structs, built with
`CqlError::write_timeout(..)` and friends), so the heap allocation behind an
error stays at 32 bytes. `cql_error_is_small` pins the sizes, and the
workspace `clippy.toml` `large-error-threshold` (25) stops any returned error
from growing past a `String`; `result_size_ratchets.rs` holds the 16-byte
register-return line for `route` and `handle` results. Wire bytes and messages are pinned by
`tests/error_wire_golden.rs` and did not change. Forge task t_6e068600 has
the call-site census.

The code, message and trailer each variant puts on the wire are pinned by
`tests/error_wire_golden.rs`, including the mappings from `SchemaError`,
`ferrosa_common::Error` and `ClusterError`. Never regenerate those expected
bytes to make a refactor pass.

## USING TIMESTAMP range (t_cf637b6e)

`USING TIMESTAMP` (INSERT, UPDATE, DELETE, BATCH) at or above 1e18 is refused
with an invalid-request error: storage reads that range as legacy nanosecond
Accord stamps and divides it by 1000. This is a deliberate Cassandra
incompatibility (Cassandra accepts any `long`); 1e18 microseconds is the year
33658. `SELECT writetime()`/`TTL()` are not wired to cell metadata yet and
return null (t_7987e84c).

## Public API (key entry points)

| Area | Entry points |
|------|--------------|
| Server | `server::{CqlServer, ServerConfig, resolve_auth_disabled}` |
| Framing | `frame::{CqlCodec, CqlFrame, FrameHeader, Opcode, Compression}` |
| Routing | `router::{route, SharedState, RequestContext, RouteResult}` |
| LWT/Accord | `accord_router::{route_decision, RoutingMode, RouteDecision}` |
| Prepared | `prepared::{PreparedCache, PreparedPlan}` |
| Paging | `paging::PagingState` |
| Subscribe | `subscribe::{SubscriptionHandle, SubscriptionEvent, run_subscription_poll}` |
| Types/codec | `types::{CqlType, CqlValue, encode_value, decode_value}` (codec re-exported) |
| Client | `client::{CqlClient, ResultRow}` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- `ferrosa-cdc` — change-data-capture feed for SUBSCRIBE/CDC.
- `ferrosa-cluster` — consistency levels, Accord/LWT routing, DDL path, peers.
- `ferrosa-common` — `CqlType`, `CqlValue`, `Token`, `DecoratedKey`, `CellValue`.
- `ferrosa-index` — `IndexType` and secondary-index query support.
- `ferrosa-net` — internode `TaskPool`, framing helpers, graceful drain.
- `ferrosa-row-bridge` — **the re-exported row codec** (D10).
- `ferrosa-schema` — keyspaces/tables/roles, `AuthContext`, permissions, virtual tables.
- `ferrosa-session` — `SessionCore`, the protocol-agnostic engine state.
- `ferrosa-sstable` — `Partition`/`Row` shapes consumed on the read path.
- `ferrosa-storage` — `StorageEngine`, temp-sort reservations, table IDs.
- `ferrosa-udf` — user-defined function/aggregate execution.

**Called by** (crates that depend on this):

- `ferrosa` — the main binary wires up and runs the CQL server.
- `ferrosa-ctl` — uses the thin `client` for cluster management.
- `ferrosa-flight` — Arrow Flight endpoint reuses CQL parsing/routing.
- `ferrosa-loadgen` — load testing against the CQL layer.

## Tests

~985 in-crate test functions, zero `#[ignore]`d (heaviest: `router.rs` ~280,
`parser.rs` 158, `bridge.rs` 121, `connection.rs` 43) plus integration tests under `tests/`
(`handshake`, `auth_integration`, `auth_warn_mode`, `bolt_transaction_state`,
`cassandra_cql_examples`). The ignored live-cluster test `fts_live_cluster`
runs in the CI cluster-integration job and asserts native `fts_match` returns a
stable flushed row from every 3-node coordinator. In-code TODO/FIXME density is
very low (1 marker); the real gaps are tracked structurally — see the FMEA.

Three slow `router.rs` paging/limit tests live in a `mod slow` gated behind the
`slow-tests` feature instead of `#[ignore]`. PR CI compiles them
(`--all-features`) but skips running them (`--skip ::slow::`);
`nightly-slow-tests.yml` is where they run.

### Write backpressure errors

Storage's typed `Error::Overloaded { reason, table }` maps directly to CQL
`OVERLOADED` (`0x1001`). The legacy string-detected backpressure path remains
for older storage/cluster errors and logs when it is used.

### A DDL proposal that could not be agreed

`ClusterError::DdlProposalNotAgreed { operation, required, alive, timeout_ms,
elapsed_ms }` — raised by `ddl_path::execute_via_raft` when a DDL the leader
accepted was not committed within the 5 s agreement bound (t_e8abe81a) — maps to
CQL `UNAVAILABLE` (`0x1000`) as `CqlError::DdlProposalNotAgreed`, carrying the
`[consistency][required][alive]` trailer the code requires, with the DDL's name
and the bound it waited on in the message. It is the *unavailable* class rather
than `WRITE_TIMEOUT` on purpose: drivers retry unavailable once on another node
and do not retry a write timeout for a non-idempotent statement, and a DDL that
was never confirmed must be retried, never treated as done. The statement stays
out of the success path — an unconfirmed DDL is always an error.

### A DDL the cluster cannot yet represent

`ClusterErrorKind::DdlNeedsUpgradedMembers(why)`: raised by ferrosa-cluster's
`ddl_path` before it proposes a DDL that carries a `char(n)` width while a Raft
member runs a build that cannot store it, such as 0.38.10 during a rolling
upgrade (CL-102). It maps to `CqlError::Invalid(why)`, like the
`sstable_format = 'fnf'` gate. A driver must not retry it as if a node were
down: the statement succeeds only after every named node is upgraded, and
nothing was applied.

### A peer that refused as not ready

A forwarded request the peer refused with `RemoteFailureKind::NotReady` (no Raft
leader known during an election, or Raft not started) ran nothing, so it maps to
`UNAVAILABLE` (`0x1000`) as `CqlError::PeerNotReady`, with the same exact
`[consistency][required][alive]` trailer (`QUORUM`, 1, 0) and the peer's reason
in the message. Drivers retry it on another node. A peer handler that ran and
failed, or panicked, stays a server error (`0x0000`): its side effects are
unknown (t_f2e3905a).

### A DDL sent while the node is forming

Every DDL site reads the DDL path through `settled_ddl_path`, which waits up to
`ddl_path::FORMING_DDL_WAIT` (10 s) for formation to publish the replicated path
and runs the statement there (t_0cfbb511, ferrosa-cluster CL-88). Before, a DDL
in the `Forming` window was refused at once with "DDL unavailable: peer lost",
which is false: no peer was lost. If formation does not finish within the bound
the client gets a `ServerError` naming formation, saying the DDL was not applied
and should be retried. "peer lost" is now only the answer for `Unavailable`, a
pair whose peer is gone. Test: `router::tests::forming_ddl_tests`.

### Per-request task size and allocation bench (t_7cba4b23)

`spawned_request_task_stays_small` (`request_task_size_tests.rs`) bounds the
reusable request worker future at 6144 B (13984 B before boxing cold paths). Schema,
role and function statements route through `route_schema_statement`, boxed;
serial reads, LWTs, `route_transactional`, QUERY, BATCH and EXECUTE's
general-router fallback are boxed too, so the prepared fast paths size the
task. `router/tests/future_size_tests.rs` reports the router arm sizes.
`benches/request_path_alloc.rs` drives prepared INSERT and SELECT through a
real connection over an in-memory pipe (`test_util::serve_connection`) and
prints allocations, bytes and peak live bytes per op from a counting
allocator, plus criterion times:

```bash
cargo bench -p ferrosa-cql --bench request_path_alloc
```

Ready connections reuse Tokio workers. Each completed response returns one
idle worker to the connection. Workers start lazily and remain available up to
the peak admitted concurrency until disconnect. Each worker owns a single-slot
crossbeam queue and a Tokio notification. A slow handler cannot accept another
request while it is busy.

The allocation probe measures overwrites and new partitions separately, with
2,000 successful prepared writes each after warmup. It counts client polls
separately on the same thread. The remainder includes runtime and transport
work. The two-call goal is aspirational. The regression ceilings of 8 and 12
calls per write apply to this standalone bigint/blob fixture only. Counts
exclude tasks on other threads, replication, flush and compaction. Use
`cargo test -p ferrosa-cql --bench request_path_alloc` for the debug smoke run.

A request's partition key is decoded from the frame once and never copied
after that (t_7a1e2cc3). EXECUTE hands the prepared fast paths its bind values
to take (`route_prepared_insert_fast_taking`,
`route_prepared_select_fast_cached_taking`; a `None` return leaves them for
the general path), so a blob bind moves from the decoded value into the term,
the `CqlValue` and the key (`bridge::term_into_cql_value`,
`bridge::build_decorated_key_owned`); the raw read writers borrow the key's
components. `tests/partition_key_alloc.rs` counts allocations of exactly the
key's length per request: 1 (the decode) for a new-partition write, an
overwrite and a read, where it was 5, 3 and 6.

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, position
- [Data flow](specs/data-flow.md) — INSERT/SELECT through frame→parse→route→storage + the bridge re-export
- [FMEA / known issues](specs/fmea.md) — failure modes + real gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later
- Topic reference: [`specs/reference/cql.md`](../specs/reference/cql.md)

> T-022: `bridge::{resolve_builtin_type, cql_type_name, cql_type_display_name}` delegate to `ferrosa_common::cql_type::names`.

## jsonb (T-150)

jsonb has no CQL literal binding yet: `term_to_cql_value` refuses every literal into a jsonb target with a "not yet supported (T-170/T-171)" error, and `CONTAINS` over `list<jsonb>` errors instead of matching nothing. Results follow D6a: the wire type is varchar and the cell is the JSON text; `toJson` prints the document. LWT `IF` orders jsonb by D18 (T-150).

### jsonb placement (T-154a)

`CREATE TABLE` and `ALTER TABLE ADD` refuse jsonb in a partition or clustering
key and `set<jsonb>`, `map<jsonb, _>`, `vector<jsonb, n>` as InvalidRequest
(0x2200), naming the column and the rule. The check runs before the direct,
pair or Raft path sees the statement.

### ALTER TABLE ... WITH table options

`ALTER TABLE ks.t WITH <option> = <value> [AND ...]` applies the options
`CREATE TABLE` stores: `compaction`, `compression`, `comment`,
`default_time_to_live`, `gc_grace_seconds` and `bloom_filter_fp_chance`
(`src/table_options.rs`). The named options are merged onto the table's current
params; every other option keeps its value, and a map option (`compaction`,
`compression`) is replaced whole, as in Cassandra. The whole statement is
validated first: an unknown option, a value that does not parse or is out of
range (negative seconds, `default_time_to_live` over 20 years,
`bloom_filter_fp_chance` outside (0, 1], a compaction map with no `class`), or
an option given twice is InvalidRequest naming the option, and changes nothing.
The new params reach the storage engine through `update_table_schema`, so
compaction purges with the new `gc_grace_seconds`. Until this change the router
passed `params: None` and every `ALTER ... WITH` was acknowledged as a no-op
(t_970e689b). `CREATE TABLE` still ignores unknown options and bad values
(t_3505b66b).

### `sstable_format` table option (2026-12-12)

`CREATE TABLE ... WITH sstable_format = 'fnf'` and `ALTER TABLE ks.t WITH
sstable_format = 'fnf'` select the data file format of the table's new
SSTables: `'bti'` (the default) or `'fnf'` (ADR-022, a preview). The value is
stored under the `sstable_format` table extension, where the storage engine
reads it; it is not a `TableParams` field. Any other value is InvalidRequest
naming the option, in `CREATE` as well as `ALTER`, and changes nothing. A
table that names no format carries no extension and follows the node's
default (`[storage] sstable_format`, BTI unless set). Existing SSTables are
not rewritten; compaction writes the format the table names when it runs.

`'fnf'` is behind a cluster feature gate: the statement is InvalidRequest
unless every other node of the cluster has advertised the internode handshake
capability `CAP_FNF_READ`. A node this one has not heard from counts as one
that does not read `fnf`, and the error names each such node. `'bti'` is
never gated, and a node with no peers passes.

The node default (`[storage] sstable_format = "fnf"`) is a setting, so no
statement checks it. `fnf_gate::spawn_node_default_watcher` asks the same
question every two seconds and reports the answer to the storage engine
(`ferrosa_storage::fnf_gate`), which writes BTI for tables that name no
format while the answer is no. Each change is logged.

Tests: `tests/fnf_cluster_gate.rs` runs both over real internode handshakes,
with a peer standing in for a build that does not read `fnf`.

### jsonb DDL is standalone-only for now (T-300)

`CREATE TABLE`, `ALTER TABLE ADD`, `CREATE TYPE` and `ALTER TYPE ADD` that
create or add a jsonb column or field (top level, nested, or through a UDT) are
InvalidRequest (0x2200) on a node that is not standalone. The message names the
mode and says the capability ledger (D15a) is required; there is no bypass.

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

The BATCH-at-SERIAL refusal is a single client-facing sentence without source
indentation. Only serial consistency routes a BATCH through the Accord decision;
conditional members at regular consistency are rejected separately by route_batch.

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

Only tables present in the schema snapshot take the prepared fast path. A table the
general SELECT path synthesizes (the `system_schema` tables, virtual tables) falls
through to it, so a prepared schema probe returns the same rows as the unprepared
query; a genuinely missing table is still reported there (t_1bb1ac67).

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

## Projected scans and unread columns (t_f78d3899)

A projected scan's rows carry value-elided cells for columns outside the SELECT
list, so a row alive only through such a column is still returned. The router
decodes every projected stream with `ferrosa_row_bridge::projected_storage_to_table`.

## Socket tunables

`tunables.rs` resolves the client-socket numbers once from the environment.
The server TOML sets them under `[cql]`, and a value that is set but malformed
aborts startup naming the variable (`tunables::validate_env`).

| TOML key | Environment variable | Default | Controls |
|---|---|---|---|
| `write_batch_max_responses` | `FERROSA_CQL_WRITE_BATCH_MAX_RESPONSES` | 64 | responses per socket write (`1..=4096`) |
| `write_batch_max_bytes` | `FERROSA_CQL_WRITE_BATCH_MAX_BYTES` | 65536 | bytes buffered before a write (`1024..=67108864`) |
| `write_batch_yields` | `FERROSA_CQL_WRITE_BATCH_YIELDS` | 1 | times a response batch lets its worker's queued handlers run before flushing, while other requests on the connection are in flight; `0` flushes as soon as the channel is empty (`0..=64`) |
| `read_chunk_bytes` | `FERROSA_CQL_READ_CHUNK_BYTES` | 32768 | room a read buffer is refilled to (`1024..=16777216`) |
| `min_read_room_bytes` | `FERROSA_CQL_MIN_READ_ROOM_BYTES` | a quarter of the chunk | least room offered to a read (at most the chunk) |

## Cell metadata and list paths

Keyed reads obtain WRITETIME and TTL from live cells. List updates by index
resolve a live element path before writing. List subtraction tombstones all
matching paths, including duplicates. These operations require a partition
read. Append and prepend generate paths directly.

### Vector search and numeric literals

A float vector SAI index takes an explicit `similarity_function` of
`euclidean`, `cosine` or `dot_product`. ANN OF uses the same metric for
candidate retrieval and final ranking. If several metrics index one column,
ANN OF reports the ambiguity. Specify a single metric for a CQL ANN column.

Decimal literals retain significant digits and trailing scale through parsing
and cached statement binding. The decimal exponent adjusts the signed scale
without expanding a power of ten.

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

## Write frames name their columns (t_91e466cd)

An Accord write-set frame ends with the column layout its rows were built under,
so a replica whose `ALTER TABLE` state differs stores each value under the right
column or refuses it. See `ferrosa-cluster/specs/row-column-layout.md`.

A statement on one node is protected the same way: a write planned before an
ALTER is stored by column name, or refused so that the client can retry it
(0x1001). A read that decides a write, such as an `IF` condition, a counter or an atomic UPDATE block, is matched to the statement's
columns by name.

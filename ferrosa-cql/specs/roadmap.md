---
crate: ferrosa-cql
doc: roadmap
last_updated: 2026-12-14
---

# ferrosa-cql — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), in-code "not yet implemented"
markers, and the dependency/usage review. In-code TODO density is very low; the
real backlog is structural and security-shaped.

## Recently addressed

- **Per-request front-end CPU (2026-12-14, t_8cac6a73).** `active_queries`
  registration allocates nothing per statement (sharded slabs, reused slots);
  prepared SELECT/INSERT parse no type name per EXECUTE (layouts cached beside
  the plan); v5 LZ4 segments compress into the write buffer and decompress into
  a reused buffer; `PreparedCache` and the connection map hash with `ahash`.
  Counted at the wire by `tests/front_end_per_request.rs`. Follow-ups are on
  the board: per-request `TableAccessTracker` Strings and SipHash, the v4 LZ4
  and Snappy copies, the per-request `peer.to_string()`.
- **Smaller errors on the request path (2026-12-11).** `CqlError` 104 → 32
  bytes (large payloads boxed), `SchemaError` 104 → 56, `RowDecodeError`
  104 → 8; wire codes/messages pinned by `tests/error_wire_golden.rs`, sizes
  by `*_is_small` tests and the workspace `large-error-threshold`.
- **v5 Snappy refused at STARTUP (2026-12-14, t_205f7e06, CQL-36).** v5
  segments define LZ4 only; a v5 STARTUP asking for Snappy now gets the
  reference's protocol error instead of READY followed by corrupt segments.
  v4 Snappy is unchanged and pinned at the wire.
- **Boxed-newtype errors (2026-12-12, t_6e068600).** `CqlError`,
  `SchemaError`, `ClusterError`, `ferrosa_common::Error` and `NetError` are
  each `struct E(Box<EKind>)`: 8 bytes, with `Result<(), E>` 8 bytes and
  `Result<u64 | bool | Arc<_>, E>` at most 16, so they return in registers.
  `large-error-threshold` is 25 (String-sized errors still pass; the
  `result_size_ratchets.rs` modules in cql, cluster, storage and net hold
  the 16-byte line, and t_89e82938 tracks converting String errors). Wire bytes and Display text are unchanged
  (goldens). Open: hot-path functions whose Ok type alone exceeds 16 bytes
  (`RouteResult` 56, `Option<Partition>` 152, `Message` 192) still return
  through memory; see the census on t_6e068600.
- **Per-request task size (2026-12-11, t_7cba4b23).** The task spawned per
  request is the size of its largest state whatever the request does, and a
  spawn copies and touches all of it. It was 13984 B, set by the general
  router with schema, role, function, Accord, LWT and transaction paths
  inlined, and by cluster cold paths below it. The schema statements now
  route through `route_schema_statement`, boxed; serial reads, LWTs,
  `route_transactional`, QUERY, BATCH and EXECUTE's general-router fallback
  are boxed, so the prepared fast paths size the task: 5320 B
  (`spawned_request_task_stays_small`). `benches/request_path_alloc.rs`
  prices a prepared write and read per op (allocations, bytes, time).
  **Next:** see the roadmap entries under Now for the remaining allocations.
- **Partition key decoded once, never copied (2026-12-12, t_7a1e2cc3).** The
  prepared fast paths take their bind values and move a blob key from the
  decoded value into the key; the raw read writers borrow the key's
  components; `PartitionKey` clones share bytes. Key-sized allocations per
  request: new-partition write 5 to 1, overwrite 3 to 1, read 6 to 1 (the 1 is
  the frame decode), pinned by `tests/partition_key_alloc.rs`. A text key
  still copies once from `SharedText` into the key.
- **Pipelined responses share a socket write (2026-12-11).** Coalescing took
  only responses already queued, and on the shared `cql` runtime the loop ran
  before the handlers queued behind it, so a pipelined burst still went out
  one response per write (lab 2026-12-11: `writev` 5.7% of node CPU, half of
  it from `handle_connection`). The loop now steps aside once while other
  requests are in flight (`[cql] write_batch_yields`, default 1): 16 pipelined
  responses went from 16 writes to 1. `ferrosa_cql_responses_flushed_total /
  ferrosa_cql_response_flushes_total` gives the ratio a lab run achieves.
  **Next:** read that ratio and the `writev` share from the next lab profile;
  a handler stolen by another worker is not covered by one step aside.
- **Connection backpressure (2026-12-04).** At the per-connection dispatch
  limit, stop reading input and keep draining responses. Immediate overload
  rejection is opt-in through STARTUP `THROW_ON_OVERLOAD=1` or `true`.
  Capacity-one wire tests cover pipelining, policy selection and cancellation;
  zero capacity is rejected before binding. This does not eliminate overload
  responses from other resource limits.

- **Table-access metrics wiring.** The production virtual-table reader and
  ordinary/prepared CQL routes share one tracker. Router regressions cover
  scalar INSERT/SELECT, metadata COUNT, token ranges and bounded scans; a live
  binary probe validates three reads and sixteen prepared writes. Extend the
  producer coverage to LOGGED batches, Accord transactions and other protocols
  before interpreting these counters as complete platform access totals.

- **Conditional statements fail closed without SELECT (CQL-24, t_9d641778,
  2026-09-28).** `IF NOT EXISTS` / `IF EXISTS` / `IF <cond>` (CQL, batches and
  `BEGIN TRANSACTION` blocks) now require SELECT as well as MODIFY and are
  rejected with `Unauthorized` before the condition is evaluated or the row is
  read, so no row data and no row-existence signal reaches a MODIFY-only
  principal.
- **One BATCH path for both spellings (CQL-32, t_70b83093, 2026-12-02).** The
  protocol BATCH opcode now builds one `BatchStatement` and routes it through
  `route_batch`, so the text form and the driver form share the conditional
  refusal, the size cap and LOGGED atomicity. Before this the opcode path applied
  each member independently and answered void: a conditional member with a TRUE
  condition left its row unchanged while the batch's unconditional member was
  written, and the drop of the batch-type byte cost LOGGED atomicity. Wire tests:
  `ferrosa-cql/tests/batch_conditional_wire.rs`. Lean: `Ferrosa/Cql/Batch.lean`.
- **Conditional writes are evaluated on every path (t_cd5142b5 / CQL-25).**
  Standalone `IF`/`IF EXISTS`/`IF NOT EXISTS` run atomically under a
  per-partition lock and return `[applied]`; conditions in `BEGIN TRANSACTION`
  blocks are rejected with `CqlError::ConditionalUnsupported` instead of being
  dropped. Open follow-up: evaluate conditions inside Accord transactions (needs
  a condition slot on `TransactionWrite`).
- **Conditional batches and write deadlines (2026-12-16).** A conditional
  `BATCH` on one partition is decided whole, and `USING DEADLINE` bounds a
  conditional statement or batch. Open follow-ups: conditional batches over
  several partitions or tables (needs a multi-key read and gate in the Accord
  driver).

- **Decodable system-schema aggregates (CQL-22, 2026-09-17).**
  `SELECT count(*) FROM system_schema.tables` now emits one bigint column and
  one aggregate row through the shared system-table encoder; ordinary projected
  reads retain their exact requested column shape.
- **Documented transaction blocks (CQL-23).** A single CQL request containing
  `BEGIN TRANSACTION;` followed by SELECT/DML statements and
  `COMMIT TRANSACTION;` or `ROLLBACK TRANSACTION;` now parses and runs through
  the existing registry-backed Accord path. Invalid body statements fail at
  parse time, and execution errors abort the open registry entry.
- **Full-text index selection with shared columns (t_bf1aa16c / CQL-18).**
  `fts_match` now selects only a registered full-text index, so an earlier
  phonetic or scalar index on the same column cannot produce a false empty
  result.
- **Compound clustering-key tuple slices (t_4d8925f4 / CQL-16).** Standard
  row-value keyset cursors now parse, bind each component in order, validate
  clustering-key order, and compare lexicographically without skipping ties.
- **Keyed secondary-index latency floor (t_2f174c97 / CQL-15).** SELECT now
  carries the client's consistency level into the partition-scoped index
  coordinator, allowing CL ONE to finish after one successful replica while
  retaining quorum requirements at stronger levels.

## Now (highest value)

- **Remove the two data-refusing CQL caps (no-hard-bounds audit).** Under the
  owner's rule *no hard bounds except spillable, tunable streaming buffers*, two
  bounds in this crate REFUSE client data and are therefore illegitimate:
  `FERROSA_CQL_TRANSACTION_MAX_STATEMENTS` (`session.rs::stage`/`stage_read` refuse
  **and poison** the transaction) and `FERROSA_CQL_MAX_BATCH_STATEMENTS`
  (`router.rs::route_batch` refuses the whole BATCH). Their removal is **REFUSED
  for now, with evidence**: the transaction buffer is a resident
  `Vec<TransactionWrite>` with no spill path and `TransactionCommitter::commit_with_reads`
  consumes the whole `Vec`, and `route_logged_batch` builds a resident
  `Vec<Mutation>` sized by the statement count — so lifting either cap makes a
  single request (or a single commit) build an unbounded resident `Vec` (OOM). The
  fix is the same shape as the PostgreSQL front end's: stage the write-set through
  a spilling `WriteSetStage` and give `TransactionCommitter` a streaming commit;
  give the logged-batch path a streaming atomic apply. `FERROSA_CQL_TRANSACTION_MAX_OPEN`
  is **KEPT** — it bounds concurrent open transactions with a retryable `Overloaded`
  and drops no write-set (a concurrency bound). See the cap census in
  `ferrosa-postgres/README.md`.
- **Sign / scope-bind the `paging_state` cursor** (FMEA CQL-2). Today
  `PagingState::encode/decode` is an unsigned length-prefixed pk+ck+flag. Add an
  HMAC with a per-server key (or bind the cursor to the originating query/prepared
  id) so a tampered token cannot resume at an attacker-chosen partition.
- **Decompose `router.rs`** (FMEA CQL-5). At 22.4k LoC it is the dominant review
  risk. Split into per-family submodules (`router/dml.rs`, `router/ddl.rs`,
  `router/roles.rs`, `router/types_functions.rs`) keeping `route()` as the thin
  dispatcher. This directly lowers the chance of a missing permission check
  (CQL-4) slipping through.
- **Enforce the M8 permission-check invariant by test** (FMEA CQL-4). Add a test
  (or lint) asserting every `route_*` handler calls `check_permission`, so a new
  handler cannot ship without authorization.

## Next

- **Streaming range reads — remove the server-side result cap**
  (`specs/proposed/streaming-range-reads-no-cap.md`). Steps 1–2 landed:
  - Step 1: the *projected* full-scan arm in `router.rs` consumes the uncapped
    streaming variant `range_read_projected_stream_all_with` (move-only, no
    `Vec<Partition>` materialization), bounded solely by the query's `LIMIT`.
  - Step 8 (landed): the last fail-loud refusal on the degraded SELECT scan arm
    is gone. A `DISTINCT` over a non-partition-key column, a per-row function
    projection, or any other full `ALLOW FILTERING` scan with no user bound now
    **streams** the uncapped scan (moved row-by-row, never a full-table `Vec`),
    with `DISTINCT` de-duplicated through the spill-backed `SpillingDedup` set.
    Every shape the engine can answer is served; results are bounded only by the
    query's own `LIMIT`, never a server-side row cap.
  - Step 2: the `DEFAULT_RANGE_READ_LIMIT` (10_000) **result cap** is removed
    from the O(1)-streamable shapes. `SELECT SUM/MIN/MAX/AVG` over a full scan
    now folds through an O(1) streaming accumulator
    (`stream_builtin_aggregates`) over the uncapped
    `range_read_stream_all_with` — exact over the whole table, no `all_rows`
    materialization. A user `LIMIT N` above the storage OOM guard streams (take-`N`
    partitions) instead of hitting the Vec-materialization cap. `SELECT DISTINCT
    <partition key>` and simple `WHERE … ALLOW FILTERING` scans were already
    uncapped (step 1 / paged-filter path).
  - Composite partition-key DISTINCT paging (t_c76913d7, landed): a complete
    partition-key projection now consumes one page slot per physical partition,
    not per clustering row, and resumes with a partition-boundary cursor. Native
    driver pagination therefore enumerates every partition exactly once; prefix
    filters remain explicit `ALLOW FILTERING` refusals.
  - Step 5 (landed): the unbounded `ORDER BY` (no `LIMIT`) global sort now
    **spills** instead of fail-loud-refusing. The router streams the uncapped
    scan through `sort_rows_from_partition_stream_spilling` →
    `ferrosa_storage::ExternalSorter` (bounded-memory external merge sort with
    cascade k-way merge; RAM-budget reader + 50%-default spill threshold in
    `ferrosa_storage::spill_budget`). Complete, correctly ordered, memory bounded
    by the threshold, no cap other than the query's `LIMIT`. The `DISTINCT`
    (non-partition-key), function-projection and remaining full-scan shapes now
    **stream** too — no shape fail-louds on a query the engine can answer,
    `DISTINCT` de-duplicating through the spill-backed set.
    Remaining: per-group spill when `GROUP BY` lands (deferred; not yet parsed).
  - `fts_match` arm bounded (t_ee98faa0, landed): the full-text branch no longer
    accumulates every matching row before LIMIT (the live `hybrid_search` OOM
    shape). LIMIT early-exits the partition fetch loop (peak ≈ limit rows + one
    partition); no-LIMIT pages with a partition-granular `PagingState` cursor in
    deterministic partition-key order. See
    `specs/proposed/streaming-range-reads-no-cap.md`.
  - `fts_match` replica-side bound (t_ee98faa0 layer 2, landed): the LIMIT `k`
    is pushed down the write path to every replica (bounded top-k + streaming
    sidecar search in `ferrosa-index`/`ferrosa-storage`), shrinking the former
    O(matches) hit-set residual to O(replicas × k) for LIMIT queries. The arm
    escalates k geometrically when post-filtering exhausts the bounded hit set,
    stopping once the union is provably complete — completeness preserved, no
    server-side caps. Residual: no-LIMIT statements still receive the complete
    O(matches) doc-key set (required by semantics).
- **CQL native protocol v5 — remaining gaps** (follow-up to v3/v4/v5 conformance
  work). The server now accepts v5, enables modern framing with multi-envelope
  decode, emits the v5 `result_metadata_id` in PREPARE/EXECUTE responses, and
  passes all 38 DataStax Java driver smoke tests, including the fixed DROP
  KEYSPACE schema-agreement regression (FMEA CQL-11). Remaining gaps:
  - Full query-parameter flag parsing for v5 QUERY/EXECUTE (page size,
    default timestamp, serial consistency, keyspace override, `now_in_seconds`).
  - `EXECUTE` `Skip_metadata` flag and `Metadata_changed` result-set metadata
    responses.
  - v5 error-body extensions (`WriteFailure`/`ReadFailure` endpoint maps).
  - Continuous paging / backpressure.
- **Complete LWT-on-Accord for non-cluster modes** (FMEA CQL-1). The CQL layer
  fails loud when `peer_manager`/`accord_clock` are absent; finish the coordinator
  driver (`fix/p0-03b-accord-network`, p0-03b gap) so standalone/pair-mode LWT
  executes rather than erroring.
- **Bound per-tick subscription work** (FMEA CQL-6). Add a per-subscription
  row/byte budget and backpressure so a broad subscribed SELECT cannot re-scan a
  large table every interval.
- **Subscription/CDC delta correctness tests** against `ferrosa-cdc` — verify the
  dual-timestamp (Accord ts / apply ts) ordering under concurrent writes.

## Later

- **`COMPACT` support** (FMEA CQL-7) — only if a real operator need emerges; UCS
  compaction runs automatically, so this stays a deliberate non-feature for now.
- **Collections / UDT / tuple / vector round-trip coverage** at the CQL boundary,
  tracking the matching `ferrosa-row-bridge` type-matrix work so unsupported types
  fail loud rather than decoding to NULL.
- **Prepared-statement cache observability** — expose hit/miss/evict counters via
  the Prometheus endpoint to tune the W-TinyLFU weight budget.

## Non-goals

- The row encode/decode codec — it lives in `ferrosa-row-bridge` (D10) and is only
  re-exported here. Changes to encoding belong there, not in this crate.
- Cassandra internode wire compatibility — Ferrosa uses its own internode protocol
  (`ferrosa-net`); only the *client* CQL protocol is Cassandra-compatible.

## jsonb (T-150)

Done: type threading. Remaining: T-170/T-171: CQL jsonb literals, bind values and nested wire form.

## Now

- Validate scored full-text search end-to-end: engine, CQL projection, cluster merge, and memory RRF consumption.

## `sstable_format` table option (2026-12-12)

Done: `CREATE TABLE` and `ALTER TABLE ... WITH sstable_format = 'bti' | 'fnf'`,
stored as a table extension and validated in both statements; `'fnf'` is
refused unless every other node advertises `CAP_FNF_READ`
(`require_every_node_reads`); the node default is checked on a timer by
`fnf_gate`. Not done: `DESCRIBE TABLE` does not print the
option (t_d7d2286b).

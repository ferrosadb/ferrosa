# ferrosa-graph

> The property-graph query engine for ferrosa: a Cypher endpoint over data
> stored in ordinary CQL tables, kept traversable by a system-managed
> adjacency index.
>
> Last reviewed 2026-10-15 against `9e32e82a` (v0.22.3).

## What this crate is

Scalar property evaluation borrows the parent JSON object and owns only the
selected output value. Empty property maps pass without constructing a binding
map or cloning the node. Unit allocation guards cover both paths with a large
unselected payload, alongside null and output-ownership semantics.

Plain no-hop anchor queries stop after enough matching rows satisfy an explicit
LIMIT. ORDER BY, DISTINCT, WITH pipelines, post-filters and OPTIONAL hops retain
their existing evaluation boundaries; unlimited queries still return every row.

`ferrosa-graph` lets a ferrosa keyspace be queried as a property graph without
a separate graph store. Vertices and edges live in **regular CQL tables** tagged
with `extensions["graph.type"] = "vertex" | "edge"` (plus `graph.label`,
`graph.source`, `graph.target`). Topology is made traversable by a
**per-keyspace adjacency index** — a system table `system_graph_<ks>.adjacency`
that the engine creates lazily and keeps consistent with the edge tables.

The crate parses Cypher, validates + authorizes it against the schema, plans it
into a physical traversal plan, and executes that plan against the storage
engine through the cluster write path. It exposes the same query surface over
three transports: an **HTTP/JSON** endpoint (port 7474), the **Bolt v5** wire
protocol (port 7687, Neo4j-driver compatible), and direct in-process calls from
the `ferrosa` binary.

`GraphHttpConfig` and `BoltConfig` default to loopback-only binds
(`127.0.0.1:7474` and `127.0.0.1:7687`). The `ferrosa` binary resolves the
runtime graph settings with `[graph]` TOML values taking precedence over the
matching environment variables, then supplies these config objects to the HTTP
and Bolt servers. Bolt uses the resolved Graph HTTP host with its separately
resolved port.

**Login on a node with no login role (ADR-024).** When the schema registry has
no role that can log in (`Schema::login_roles_configured()` is false, which is
every node booted with auth disabled), Bolt refuses each HELLO by name, with or
without credentials: a `FAILURE` with code
`Neo.ClientError.Security.Unauthorized` and the shared
`ferrosa_schema::auth::bootstrap::NO_ROLES_REFUSAL` text, then the connection
closes. The listener logs the same text once at startup. The graph HTTP
endpoint does not follow this yet: with `auth_disabled` it runs every request
as a superuser (an open owner question).

## Repeated HTTP requests

The graph client keeps sending HTTP Basic credentials on each request.
The server runs verification on the blocking pool and asks the schema
registry to reuse recent successful password checks. Connections carry
no login state. This also applies to HTTP subscriptions and cursor pages.

## Current performance

Bolt initializes scalar property indexes on first access to each permission-checked
backing table. Ordinary `CREATE` uses schema-on-write and needs no client-side
`CREATE TABLE` or `CREATE INDEX`. The engine shares setup across connections;
cache hits compare immutable schema-snapshot and write-path identity without
scanning DDL or taking the setup mutex. New labels, added columns, dropped indexes
and path swaps invalidate setup. Existing BTree/Hash declarations are reused;
missing indexes use the same replicated DDL and storage backfill path as CQL.
Setup waits for current local indexes and probes participating cluster sources,
within a bounded timeout, before executing the statement's data writes. Later
index reads still check readiness; topology changes can make a later read fail.

Schema-on-write creates missing labels and adds missing scalar columns on their
first Bolt write, before storing the row. `CREATE`, `MERGE`, `SET` and bound batch
writes infer column types from non-null scalar literals or parameters, including
signed numbers. Adding columns requires `ALTER` on the backing table. Known
columns take the path without column DDL or its setup mutex. Null, collection and
computed first values need an explicitly declared column; inference fails clearly
instead of discarding those properties. New columns invalidate the shared index
setup and receive their indexes before data writes.

Native keys remain the first anchor path. Integer, UUID, text and boolean equality
and bounded exact floating-point probes use current scalar indexes, preserve
duplicate matches and recheck predicates. Text hex fallbacks, noncanonical boolean
bytes and floating-point epsilon aliases retain their existing equality semantics.
Boolean `true` may probe all 255 nonzero byte encodings, lazily; broad epsilon
comparisons near zero retain the range path. Other unsupported shapes also retain
that path. Explicit Cypher index DDL remains unsupported. HTTP/embedded callers
can use declared indexes; automatic first-access setup is the Bolt entry point.
HTTP/embedded writes require declared columns and can still omit undeclared fields.

Unfiltered `count(n)` and `count(*)` over physical vertex tables use the existing
metadata count API, without building vertex maps or decoding payloads. Property
counts, DISTINCT, filters, grouping, traversal, virtual tables and static columns
retain the general evaluator. Aggregation folds incrementally, but an inner
expansion can still materialize its frontier. New timing comparisons are pending;
the results page identifies the exact last measured revision.
See [current comparator results and scope](../deploy/fly-bench/pipeline/RESULTS.md)
and the [detailed experiment record](../deploy/fly-bench/pipeline/HISTORY.md).

## What's implemented

MERGE resolves both endpoint nodes before writing their relationship, so explicit
UUIDs and existing raw keys remain the edge's source/destination identity. New
content-addressed fallback keys use 16 bytes for UUID columns; explicit, scoped
and composite key layouts keep their schema encoding. Traversal and deletion
use those same stored endpoint keys.

- **Cypher parser** — lexer + recursive-descent parser (`parser/`) covering
  `MATCH` / `OPTIONAL MATCH`, `WHERE`, `WITH` pipelines, `RETURN` (DISTINCT,
  `ORDER BY`, `LIMIT`), `CREATE` / `MATCH ... CREATE (a)-[:R]->(b)` / `SET` /
  `REMOVE` / `DELETE` / `DETACH DELETE`,
  `MERGE`, `UNWIND`, `UNION [ALL]`, `FOREACH`, correlated `CALL {}` subqueries,
  `SUBSCRIBE` / `UNSUBSCRIBE`, variable-length paths `[*min..max]`, pattern
  predicates/comprehensions, list comprehensions, and map projections.
- **Logical planner** (`planner/logical.rs`) — resolves Cypher labels to tables
  via `graph.label` extensions (case-insensitive), validates property refs, and
  performs **per-statement authorization** (`check_permission`: `Select` for
  reads, `Modify` for writes) against the `AuthContext` (threat T3).
- **Restart recovery** checks each local adjacency entry using its full
  partition and clustering key. Distributed reconciliation still reads
  every replica to preserve tombstone visibility. A node can be ready
  before a graph keyspace finishes catch-up. During catch-up a traversal
  can return `Neo.TransientError.General.DatabaseUnavailable`.
- **Shared labels** on fixed-length inferred paths resolve to compatible
  concrete edge tables at each step. The engine checks permissions on all
  arms and waits for adjacency recovery before reading. It applies ordering
  and limits once across the results. The configured hop fan-out budget also
  bounds the number of physical paths. A variable-length first relationship
  without a relationship variable can precede a fixed suffix. Expansion
  stops at the planner's ten-hop limit. At zero hops the two endpoint
  variables refer to the same vertex.
- **Read pipelines** support consecutive WITH projections and filtering
  grouped results. A second MATCH can follow an ordered, limited WITH
  when it starts at one projected vertex and continues along a connected
  path. The engine binds the full primary key and applies the final RETURN
  across matches. A single collect(DISTINCT vertex) immediately unwound
  before such a MATCH can use the distinct vertices directly. Arbitrary
  sequences of correlated and optional matches remain unsupported.
- **Relationship projections** use the stored source and target when
  reading incoming edge properties. In consecutive WITH stages,
  `head(collect(x))` retains the first non-null value per group and
  nested map access can select its properties. A one-hop typed predicate
  can test two bound vertices in the final projection.
- **Numeric projections** preserve integer sums until overflow or a floating
  input. Two comparisons can share a middle property or variable.
- **Optional paths** can start at an earlier bound vertex. A repeated target
  must match its original binding. If no complete path matches, newly bound
  variables are null. Disconnected optional starts are unsupported.
- **Shortest path length** accepts two prebound endpoints and a named
  variable-length path in one MATCH, including a CASE projection of its
  length. The existing traversal depth bound still applies. This does not
  implement weighted shortest paths.
- **Physical planner** (`planner/physical.rs`) — anchor selection + `Expand` /
  `ExpandVarLength` / `Create` / `Merge` / `Subscribe` / `Union` plans.
- **Expand executor** (`executor/expand.rs`) — anchor lookup, per-hop adjacency
  reads, property evaluation, aggregation, write clauses; honors the DoS limits
  enforced per operator (`max_fan_out_per_hop`, `query_timeout`, plus
  `max_groups` / `max_collect_size` / `max_var_path_visited` in aggregation and
  var-length paths). `max_result_rows` is a deprecated field that no
  executor path enforces: result truncation was removed and an unbounded
  `ORDER BY` spills instead (`executor/spill.rs`). Results stream end to end;
  write operators (SET/REMOVE/DELETE) and the MATCH anchor frontier spill past
  `spill_threshold_bytes`. `GraphEngine::execute` is test-only — use
  `execute_stream_with_params`.
- **Streaming entry point** (`executor/stream.rs`, `executor/expand.rs`) —
  `execute_streaming()` returns `(columns, RowStream<'a>, QueryStats)`;
  `execute()` is a thin `collect` over it, so there is one executor, not two.
  Streaming today: `Subscribe`, `Union { all: true }` (via `chain_streams`),
  `ReturnOnly`, the **Expand projection** — one `project_state` per pull, so
  `LIMIT k` projects k states instead of projecting everything and truncating —
  **`WcoJoin`** (`leapfrog::execute_wco_join_streaming`) and
  **`ExpandVarLength`** (`varpath::execute_var_length_streaming`). `DISTINCT`
  composes as `dedup_stream`. SET/REMOVE consume their inner expand as a stream
  (their own output is one summary row, so it cannot stream).
- **ORDER BY** (`executor/spill.rs`) — never a whole-result buffer when a spill
  backend is configured (the engine always configures one). Each operator
  (Expand, `WcoJoin`, `ExpandVarLength`) pushes every projected row into an
  `OrderBySink` as it is produced; the external merge sort spills sorted runs
  past `spill_threshold_bytes` and the merge is consumed **only** as a stream
  (`finish_stream`; there is no `finish_rows`), then `DISTINCT` and `LIMIT` apply
  on that stream. Every ORDER BY term is evaluated against the row's bindings at
  projection time and carried as a **hidden trailing sort-key column**, so
  `RETURN n.name ORDER BY n.age` spills exactly like a projected term; the keys
  are stripped before a row leaves the sink, so `columns` and row widths never
  change, and `DISTINCT` dedups the visible row. Each operator keeps the
  comparator its in-memory sort always used: Expand orders like
  `sort_projected_rows_by_bindings` (`pipeline_value_cmp`), var-length paths and
  `WcoJoin` like `sort_rows` (`compare_json_values`). With **no** spill backend
  (unit tests, embedded) the same keyed rows sort in memory — the designed,
  observable fallback: one `warn` on first use and a process-wide count in
  `spill::in_memory_order_by_sorts()`. `UNWIND`'s ORDER BY still sorts its
  (literal, already-resident) list in memory.
- **Projection errors fail the query** (`expand::eval_return_items`) — every
  RETURN / WITH / ORDER BY evaluation site (bare RETURN, UNWIND, Expand, WITH
  pipelines, the virtual-table anchor, var-length paths, `WcoJoin`) propagates
  an `eval_expr` error instead of writing a Null cell. Null stays Null where
  Cypher says so: an unbound variable, a missing property, null input to an
  operator. What now errors: an unbound `$parameter`, `x IN <non-list>`, an
  unknown function or wrong arity, a list comprehension over a non-list, a map
  projection on a non-map, and a pattern predicate / pattern comprehension in a
  position only the binding-level evaluator reaches (a WITH item, a
  non-projected ORDER BY term). An ORDER BY term that fails at binding level
  but is a projected column sorts by that column, which the graph-aware
  projection already computed.
- **Buffered variants** — every other variant computes the buffered
  `GraphResult` and is wrapped with `stream_from_rows`: `UNION` without `ALL`
  (whole-result dedup), `DELETE` (two passes over the matched rows — validate,
  then tombstone), `Unwind`, `Create` / `Merge`, and the virtual-table anchor.
  A var-length path or `WcoJoin` without an ORDER BY no longer buffers its
  projected rows: they spill keyed by arrival number (`OrderSemantics::Arrival`)
  and stream back in production order. Without a spill backend that falls back
  to a `Vec`, warned once and counted in `spill::in_memory_unordered_results()`.
  `Aggregate` is deliberately **not** in that materializing set:
  `execute_aggregate` streams its inner plan and folds each row as it
  arrives, so its memory is proportional to the number of GROUPS (bounded by
  `config.max_groups`) rather than to the input — a `count(n)` over a billion
  rows holds group state, not the billion (the buffered form is what used to hold
  the input). The hop loop is still fully materializing. See
  `specs/streaming-executor-design.md` §5.
- **Owned-handle entry point** (`executor/expand.rs`) — `execute_streaming_owned(plan,
  OwnedExecCtx)` returns `(columns, RowStream<'static>, QueryStats)`. Same
  dispatch as `execute_streaming()`, but the handles are owned
  (`ArcSwap::load_full()` instead of `load()`, `Schema::virtual_tables_arc()`
  instead of `virtual_tables()`, `Arc<Schema>` instead of `&Schema`), so the row
  stream can outlive the frame that started it — which is what a transport
  needs. `GraphEngine::execute_stream_with_params()` is the engine-level form;
  `execute_with_params()` is a `collect` over it.
- **Streamed HTTP response** (`http.rs`) — `POST /graph/query` writes the JSON
  body straight from the row stream. Nothing buffers the result server-side for
  a plan the executor streams. **Scope**: this bounds the *response*, not the
  query — phase A of `Expand` still materializes the frontier, and the
  buffering plan variants above still materialize, so a high-fan-out query can
  still exhaust memory. What it can no longer do is exhaust memory on a
  *low*-fan-out query: every storage SCAN in the crate now pulls one partition
  at a time (`range_read_stream_all`), so an anchor, hop, var-length or
  reconcile scan costs one partition rather than the whole table
  (t_bc5f0e6f; guarded by `tests/graph_range_read_memory_bound.rs`). The trailing `"stats"` object is built **after** the
  last row, so `execution_ms` now covers the projection too (a larger, more
  accurate number than the buffered path reported). A failure that surfaces
  after the first chunk **aborts the body**; the client sees a `200` with a
  truncated chunked transfer, never a `4xx`/`5xx`, because the status line is
  already on the wire. Bolt (`bolt/server.rs`) retains an owned row stream across
  protocol messages; PULL/DISCARD consume bounded batches. Operators that still
  materialize inside the executor keep that behavior.
- **`RETURN DISTINCT` ordering** — `DISTINCT` **without** an `ORDER BY` returns
  rows in **first-seen (expansion) order**, not sorted order. This changed
  deliberately when DISTINCT became a streaming dedup; earlier releases returned
  string-repr sorted rows. The set of rows is the same. Add an explicit
  `ORDER BY` if you need a particular order. `DISTINCT` on a variable-length
  path (`varpath.rs`) now behaves the same way: it dedups preserving order
  instead of re-sorting by string representation, so it returns first-seen (BFS
  discovery) order unless the query names an `ORDER BY`. The dedup set is
  **unbounded** in memory — a high-cardinality `DISTINCT` can still exhaust it.
- **Label-agnostic expansion** (`executor/expand.rs`) — traversals may omit the
  relationship type and/or the target-node label (`(a)-[r]->(n)`, `(a)<-[r]-(n)`,
  `-[r:T]->(n)`, `-[r]->(n:L)`). When a hop lacks a plan-time edge or vertex
  table, the executor resolves it **per adjacency row**: the edge from the row's
  recorded `edge_table`, and the opposite vertex from that edge's
  `graph.source_label` / `graph.target_label` (outgoing → target, incoming →
  source). The neighbor node and relationship hydrate with real properties, just
  like a typed traversal. Requires the **edge-table endpoint-label contract**
  (below); a resolution failure is loud (`400`), never a null endpoint.
- **Variable-length paths** (`executor/varpath.rs`, `leapfrog.rs`) — BFS over
  `min..=max` hops with a visited set for cycle detection and a
  `max_var_path_visited` vertex budget (threat T13).
- **WCO join** (`executor/leapfrog.rs`) — leapfrog triejoin over sorted
  adjacency lists. Every adjacency read (the per-variable iterators, the
  IN-adjacency read and the closing-edge check) propagates a storage error and
  fails the query; it used to read a failed read as "no neighbours", which
  returned a silently short join.
- **Property write encoding** (`executor/expand.rs`) — schema-less CREATE/MERGE
  accept literal values only; a map, list or computed expression returns
  `GraphError::Validation` rather than storing empty bytes (FMEA G-11).
- **Relationship write keys** (`executor/expand.rs`) — a MERGE relationship's
  storage key is its endpoints' keys: partition = source vertex key, clustering =
  destination vertex key (the shape `DELETE` and the hop read reconstruct, and
  what `find_vertex_match` byte-compares). `execute_merge` threads the raw key
  bytes the endpoints' own MergeOps resolved by reading, so a relationship merged
  after a `MATCH` lands on the same key the traversal reads — and a `uuid`
  key/clustering column receives its 16 raw bytes, not the 36-byte printable
  form.
- **Aggregations** (`executor/aggregate.rs`) — `count`, `sum`, `avg`, `min`,
  `max`, `collect`, with `max_groups` / `max_collect_size` caps.
- **Adjacency index** (`adjacency/`) — `schema` (table layout + naming),
  `observer` (synchronous index maintenance), `reconcile` (background safety net).
- **SUBSCRIBE** (`executor/subscribe.rs`) — per-connection subscription registry
  with a tunable per-connection cap (`FERROSA_GRAPH_MAX_SUBSCRIPTIONS`, default 8).
- **Transports** — `http.rs` (axum, Basic auth, TLS, body-size limit, SSE for
  SUBSCRIBE) and `bolt/` (Bolt v5 handshake, PackStream codec, message dispatch,
  TLS / `bolt+s`). Both take their rustls config from `ferrosa_net::tls` (the
  single crypto provider; axum-server uses `tls-rustls-no-provider`), both refuse
  to start when `require_tls` is set without a certificate, and the
  disabled-engine stub serves over TLS when a certificate is configured
  (t_d5d122ba). The binary feeds both from `[graph] tls_cert/tls_key/require_tls`.

  SUBSCRIBE) and `bolt/` (Bolt v5 handshake, PackStream codec, message dispatch). The PackStream decoder bounds
  List/Map/Structure nesting at `codec::MAX_NESTING_DEPTH` (128) and rejects
  declared counts the input cannot satisfy, so a pre-auth HELLO cannot overflow
  the stack or force a huge allocation (`CodecError::NestingTooDeep`).
- **Cluster-aware DDL** — adjacency keyspace/table creation routes through the
  same `DdlPath` regular CQL `CREATE TABLE` uses, so every replica registers the
  system table (`ClusterGraphSchemaCoordinator`); a local coordinator is the
  single-node default. During cluster formation the DDL waits, bounded, for the
  replicated path to be published (`ddl_path::load_settled`, ferrosa-cluster
  CL-88) rather than being refused.

## How it works

A query flows: **parse → bind params → validate + authorize → logical plan →
physical plan → execute**. Right after parsing, every anonymous labelled node
such as `(:L {k: 1})` gets an internal variable (`planner::anonymous`), so the
planners resolve its table exactly as for `(n:L {k: 1})`. A path whose
first node has no table but whose last one does (`()-[:R]->(b:L {k: 1})`) is
planned from its last node, read in reverse. Every query in a keyspace that touches edges first
awaits `GraphEngine::ensure_adjacency_ready`: once per process and keyspace it
lazily creates `system_graph_<ks>.adjacency`, registers the
`AdjacencyIndexObserver` and (if configured) starts the background
reconciliation loop. Once per **node** and keyspace it runs one complete
reconcile pass — the **heal** — before any traversal reads the index.
Concurrent first queries share one heal (a shared future per keyspace, run in
its own task). **A query waits on a running heal for at most
`HEAL_WAIT_BUDGET` (1 s)**. After that it is refused with the retryable
`GraphError::Unavailable` (HTTP 503, Bolt `DatabaseUnavailable`), and the heal
goes on without it, so a minutes-long cluster heal never holds the hot path.
A completed heal is recorded in the storage data dir
(`graph-adjacency-heals.json`, `adjacency::heal_record`). A heal with any
failed read, scan or write is not recorded: the query fails retryably and the
next query heals again.

**The heal is also the backfill, so a recorded start still runs a local
catch-up.** The observer is registered by the keyspace's first graph query in
each process. An edge that lands before that, such as a CQL `INSERT` or a
replica write forwarded from another node, derives no adjacency entry. The
first pass of the process is what indexes it. A start that finds the record
therefore skips only the cluster-wide damage repair (`Rewrite`, CL ALL) and
runs one `Repair` pass over this node's own storage (`catch_up_adjacency`).
That pass is local, with no network round trips; the memory cluster's whole
index took 337–466 ms on one node. Any entries it writes are logged at WARN
(`adjacency catch-up indexed edges written before this process registered its
observer`). Skipping the heal outright on restart, as #589 did, left such
edges out of every traversal. Driver Smoke caught the same shape on a new
keyspace, where `test_bolt_compat.py` INSERTs its edges before its first Bolt
MATCH.

The heal is streamed and bounded, not materializing. Both scans pull one
partition at a time, at most `RECONCILE_ENTRIES_IN_FLIGHT` (32) entry repairs
run at once, and the retry list is capped. Its cost is one read and one CL ALL
write per entry, so a cluster heal is long because of round trips, not memory.
Holding queries for it was the hot-path problem; the wait budget is the fix.

The **adjacency-consistency invariant** is the heart of the crate: every edge
write must produce the matching OUT and IN adjacency entries. This is enforced
**synchronously** — `AdjacencyIndexObserver` is a `WriteObserver` running in
`ObserverMode::Sync`, so its derived adjacency mutations are applied in the same
write as the edge row, not asynchronously. The background **reconciler** is the
explicit, observable fallback: it scans edge tables to repair missing entries
and scans the adjacency index to tombstone orphans, covering dropped-mutation
and crash-recovery gaps. See [specs/data-flow.md](specs/data-flow.md).

Deletion follows the same invariant. Deleting an edge tombstones its OUT and
IN entries; the observer derives tombstones from an edge tombstone, and
`DELETE r` writes them explicitly, as MERGE writes the live entries. Reads
return row tombstones, so every traversal goes through
`traversable_neighbor_id`, which skips a deleted entry
(`adjacency::schema::row_is_deleted`) and the entries of the other direction.
The reconciler derives expected entries with the observer's column
extraction, and judges each entry on every edge row of the partition that
derives it: several edges can share one entry (typed_edges keeps one row per
`edge_type` between a pair), so the entry stays live while any of them is.
It writes a missing or tombstoned entry of a live edge back at the edge's own
write time, or one microsecond past the tombstone shadowing it — never at
"now", so a delete that lands during the pass still wins — and tombstones a
live entry whose edges are all deleted. `DELETE r` likewise writes back the
entries a surviving sibling in the same partition still derives. Orphans
with no edge row at all are removed only from edge tables keyed exactly
(`graph.source`) / (`graph.target`); for any other layout (agent_memory's
`typed_edges`) an entry does not name the edge's key, so it cannot be
point-checked. Edge and vertex row readers skip row tombstones
(`row_is_deleted`), so `count(r)` and edge binding never see a deleted row in
a partition that still holds live ones.

### Deploy notes: first start after the traversal fix (330a0c29)

Builds before 330a0c29 ran a reconcile that tombstoned **every** adjacency
entry of `agent_memory.typed_edges` on every pass (its orphan check read the
edge at the raw-key position, which a composite-key table does not use), and
left live entries behind for edges they deleted. Those builds ignored
tombstones, so the damage was invisible. From 330a0c29 on, traversals honour
tombstones, so on a node carrying that damage every typed edge would vanish
from traversals until the entries were rebuilt.

What happens on the first start of this build:

1. Nothing at boot. The heal runs on the first graph query that needs the
   adjacency index in `agent_memory` (ferrosa-memory's first `TYPED_EDGE`
   lookup), on each node independently, until it completes once on that node.
2. The node logs `adjacency heal started` at WARN. That query, and every
   adjacency query arriving while the heal runs, waits at most 1 s; past that
   it gets HTTP 503 / Bolt `DatabaseUnavailable` ("being repaired (the heal is
   still running); retry"), and `ferrosa_graph_adjacency_queries_refused_during_heal_total`
   counts it. Clients should retry. Queries that need no adjacency (plain
   `RETURN`, vertex lookups) are not held.
3. The pass rewrites every entry to every replica (below), and logs one WARN
   line: `graph engine: adjacency heal repaired the index before serving
   traversals` with `entries_repaired` (tombstoned or missing here),
   `entries_removed` (live here for a deleted edge), `entries_rewritten`
   (already right here) and `elapsed_ms`. On the first start after the
   deploy expect `entries_repaired` near twice the live typed-edge count.
4. If any read or write failed, the query gets HTTP 503 / Bolt
   `Neo.TransientError.General.DatabaseUnavailable` with "being repaired;
   retry", the WARN line says `adjacency heal incomplete`, and the next query
   heals again. No partial answer is returned as complete.

**The heal rewrites every entry, on every replica.** Each node's pre-fix
background pass damaged its own replica at its own time, and replica reads do
not ship row tombstones, so a node cannot see another replica's damage. The
heal (`ReconcileMode::Rewrite`) therefore writes every entry the edge tables
imply — live entries for live edges, tombstones for deleted ones — under the
adjacency keyspace's own replication at CL ALL, stamped at the pass start
(later than every pre-fix write, earlier than any client write during the
pass). It reads only to count what was damaged. A replica that is down fails
the heal, and queries are refused retryably until it is back. Do not start
the new build while another node is down.

**Time at production scale.** Measured by
`slow::deploy_heal_at_memory_cluster_scale` (release build, single node,
production commit-log sync) on the memory cluster's shape: 102,780 entities
and 21,000 typed edges (20,055 live), every live entry tombstoned by main's
pre-fix reconcile. The first query, heal included, answered in **337–466 ms**
(three runs), and a second pass found nothing to repair (156–204 ms). In
cluster mode each entry is one CL ALL write fanned out to the three
replicas, so expect several times that, still seconds rather than minutes;
the WARN line's `elapsed_ms` reports the real figure. Run it with:

```bash
cargo test --release -p ferrosa-graph --features slow-tests \
  --test adjacency_deploy_heal -- slow:: --nocapture
```

**A completed heal is not repeated.** Before 2026-10-19 the heal was held in
memory only, so every restart reran it, and every edge MATCH/MERGE on the
memory cluster waited about five minutes for a CL ALL rewrite of an index that
was already whole. The damage comes only from pre-330a0c29 builds, so one
complete heal per node is enough. The node now writes
`<data_dir>/graph-adjacency-heals.json` (keyspace → heal version) after a heal
with zero errors, and a start that finds the current version logs
`adjacency heal already completed on this node` and serves at once. A record
that does not parse is not trusted: the node heals, and logs
`cannot read the adjacency heal record` at ERROR; it does not overwrite the
file, so every start heals until an operator removes it. To force a heal on one node,
stop it and delete that file; a build that needs every node to heal again
raises `heal_record::HEAL_VERSION`.

The record is written by its own task after the heal completes; traversals
do not wait for it, only for the heal. Waiting for it put two fsyncs (behind
a process-wide lock) in front of every first-use traversal, which on a loaded
host took longer than the 1 s heal wait budget and refused queries with HTTP
503 while the index was already whole (t_9930eb20). Record writes are now
serialized per data dir rather than per process. A node that stops between
the heal and its record heals again on its next start.

**Verify on one node** before rolling the others:

```bash
# 1. Restart the node on the new build, then send one traversal:
curl -s -u "$FERROSA_USER:$FERROSA_PASS" http://127.0.0.1:7474/graph/query \
  -H 'content-type: application/json' \
  -d '{"keyspace":"agent_memory","query":"MATCH (a:Entity)-[r:TYPED_EDGE]->(b:Entity) RETURN count(r)"}'
# 2. The heal's WARN line names what it repaired:
#    (the node's log: StandardErrorPath in its launchd plist)
grep 'adjacency heal' "$NODE_LOG"
# 3. Metrics: repaired > 0 once, heals_completed 1, heals_failed 0, errors 0.
curl -s http://127.0.0.1:9090/metrics | grep ferrosa_graph_adjacency_
# 4. Answers: ferrosa-memory's related-entity lookup for a known entity
#    returns its typed neighbours again (empty before the heal finished).
```

`ferrosa_graph_adjacency_heals_failed_total` above 0 means a heal hit errors
and queries were refused until a later one completed; check the WARN line's
`errors` count and the storage logs. Roll the remaining nodes one at a time;
each heals its own index on its own first query.

Not repaired, and harmless to traversals: the pre-fix reconcile's phase 1 also
wrote junk `typed_edges` entries keyed by raw composite key bytes, which no
vertex id matches. The current reconcile cannot point-check that layout, so
they stay until removed separately (t_f3d48248).

Known gap, not part of the deploy hazard (t_9049eab1): a hop binds one edge
row per adjacency entry, so ferrosa-memory's `list_typed_edges_to` returns one
`edge_type` of a pair linked by two, and without `edge_type` in the pattern it
scans the whole edge table per neighbour (24 s for one vertex at the scale
above).

### Edge-table endpoint-label contract

A graph **edge** table (`graph.type = edge`) must declare, besides its endpoint
*columns* (`graph.source` / `graph.target`), its endpoint *labels*
`graph.source_label` / `graph.target_label`, each naming an existing vertex
table's `graph.label`. This is enforced at DDL time by `ferrosa-schema`
(`registry.rs`) — creating an edge table without valid endpoint labels is
rejected — so the metadata label-agnostic expansion relies on is guaranteed
present. Typed traversals resolve the opposite vertex from the *query's* node
label; label-agnostic traversals resolve it from these *edge-table* labels.
Should an edge ever lack them (e.g. legacy data, or the referenced vertex table
was dropped), a label-agnostic expansion **fails loud** with a `400` naming the
edge and the missing key rather than returning a null endpoint.

### Logical endpoints and physical rows

Traversal keeps a vertex's logical endpoint separate from its complete storage
partition and clustering key. A single clustering column supplies the endpoint;
for multiple clustering columns, a unique UUID component is required. Property
order and tenant partition columns do not select an endpoint. Hydration uses
available relationship scope and rejects multiple matching physical rows.

Plain `DELETE` uses the same scoped physical-edge predicate to refuse a vertex
with an owned live relationship before writing anything. Indexed endpoint
candidates are checked against their physical rows; a streamed legacy fallback
stops at the first owned relationship. A foreign tenant's matching UUID does not
prohibit deletion of this vertex.

`DETACH DELETE` streams declared edge tables and deletes exact incident edge
and vertex rows in one atomic batch per statement, whatever number of vertices
it matched (`DetachBatch`, t_94d9dc03): the vertices are grouped 1024 at a time
(`TARGETS_PER_SCAN`), each group costs two passes over every edge table, and
nothing is written before the single commit, so a failed or timed-out statement
deletes nothing. Sibling rows are preserved. The batch is
staged and spills past the spill threshold (`expand/detach_delete.rs`; counters
`detach_delete_spilled_batches` / `detach_delete_in_memory_batches`); in Cluster
mode the batchlog still holds it in memory (t_1ce56235, logged at WARN). Shared adjacency entries
remain live while another physical edge supports them, including edges in other
tenant partitions. Reconciliation checks that support before deleting entries
from legacy layouts whose physical keys cannot be recovered from adjacency.
Its support scan retains only the existing partition's candidate entries; a
failed scan defers unresolved deletions. This fallback can scan a legacy table
once per partition containing unresolved deleted candidates. Endpoint-keyed
tables retain their direct lookup path.

## Performance notes

Measured 2026-10-15 on a single-node local development cluster (release build):

| Query | Rows scanned | Wall time |
|-------|--------------|-----------|
| `MATCH (n:Entity) RETURN count(n)` | 105,873 | 5.88 s |
| `MATCH (n:Fold) RETURN count(n)` | 1,784 | 0.17 s |

Both queries return a single aggregate row, so wall time tracks the rows
**scanned**, not the rows returned: the 105,873-row scan dominates its 1-row
result, and cost is roughly linear per scanned row across the two. An unlabelled
`MATCH (n) RETURN count(n)` is rejected at planning time as invalid — a pattern
needs at least one labelled node to anchor to a table (`planner/physical.rs`).

**Open question.** These are measurements, not a mechanism: what the per-row cost
is *made of* — anchor scan, per-row projection/hydration, or the streaming fold —
is not attributed here. A profile, or a scan-versus-return comparison on the same
label, is what would attribute it.

## Public API (key entry points)

| Area | Item |
|------|------|
| Engine | `GraphEngine::new` / `new_with_coordinator`, `execute[_with_params]`, `explain`, `execute_subscribe`, `graph_schema`, `shutdown` |
| Config | `GraphConfig`, `GraphEngineConfig` (DoS limits), `GraphHttpConfig`, `BoltConfig` |
| DDL routing | `GraphSchemaCoordinator` (+ `Local` / `Cluster` impls) |
| Adjacency | `adjacency_keyspace_name`, `adjacency_table_metadata`, `AdjacencyIndexObserver`, `reconcile_once`, `spawn_reconciliation` |
| HTTP | `http::router`, `GraphHttpConfig` |
| Bolt | `bolt::server::start_bolt_server`, `BoltConfig` |
| Errors | `GraphError`, `Result` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-cluster`** — `WritePath` (read / `range_read_stream_all` / write;
  the materializing `range_read` is deliberately unused here), `DdlPath` +
  `DdlOperation` for replicated adjacency DDL, `ConsistencyLevel`,
  `ReplicationStrategy`, `ClusterError`.
- **`ferrosa-index`** — typed `IndexKey` and supported scalar `IndexType` declarations.
- **`ferrosa-common`** — `DecoratedKey`, `PartitionKey`, `CellValue`, `Error`.
- **`ferrosa-net`** — `tls::optional_server_config` / `crypto_provider` build
  the graph HTTP and Bolt TLS configs (production path). The integration test
  harness (`tests/graph_http_integration.rs`) also uses its internode types
  (`PeerManager`, `RpcServer`, `Message`).
- **`ferrosa-schema`** — `Schema`, `SchemaSnapshot`, `TableMetadata`,
  `AuthContext`, `check_permission`, `VirtualTableRegistry`.
- **`ferrosa-sstable`** — `Partition`, `Row`, `CellValue`, `LivenessInfo`,
  `DeletionTime` (the storage row shapes it reads and builds).
- **`ferrosa-storage`** — `StorageEngine`, `Mutation`, `TableId`,
  `WriteObserver` / `ObserverMode` (the observer hook).

External: `axum`/`axum-server` (`tls-rustls-no-provider`), `rustls`, `tokio-rustls`, `tokio`, `serde`/`serde_json`, `arc-swap`,
`parking_lot`, `indexmap`, `phf`, `blake3`, `uuid`, `base64`, `hex`. Timestamp text uses `ferrosa_common::temporal` (no date library).

**Called by** (crates that depend on this):

- **`ferrosa`** — the main binary wires the `GraphEngine`, HTTP endpoint, and
  Bolt server alongside the CQL listener.

## Tests

425 in-crate `#[test]` / `#[tokio::test]` functions plus seven integration
suites under `tests/` (`adjacency_replication.rs`, `graph_http_integration.rs`,
`parser_proptest.rs`, `parser_depth.rs` — parser nesting depth,
`listener_tls.rs` — graph HTTP and Bolt over TLS, plaintext refused,
`require_tls` without a certificate refuses to start, and
`graph_range_read_memory_bound.rs` — peak heap must not scale with table size),
and `adjacency_deploy_heal.rs` — the index damage left by the pre-330a0c29
reconcile, reproduced with main's own reconcile code, healed before the first
traversal answers, on one node and across two replicas; its
`slow::deploy_heal_at_memory_cluster_scale` (feature `slow-tests`) measures
the heal at the memory cluster's size.
No `#[ignore]`, no `TODO`/`FIXME` markers in source. Most test functions:
`parser/parse_impl.rs` (81), `executor/expand.rs` (80), `executor/eval.rs` (47).

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, position
- [FMEA / known issues](specs/fmea.md) — failure modes + real gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later
- [Data flow](specs/data-flow.md) — MATCH expand + adjacency-consistent write

### Cell payload boundary

Graph column extraction retains immutable `CellBytes` handles for regular
cells. Adjacency repair carries those handles into new cells; visited traversal
keys remain independently owned at the key boundary.

## Explicit Bolt transactions (single node)

`BEGIN` selects a database and opens a connection-owned mutation overlay.
CREATE, MATCH, MERGE, SET, REMOVE and DELETE use the same executor with
`GraphWrite` I/O; nested UNWIND/FOREACH/CALL execution inherits the overlay.
Own reads reconcile pending rows and tombstones with committed storage.
Committed secondary indexes are bypassed inside the transaction so predicates
see pending changes. Edge and adjacency mutations commit in the same batch.
`COMMIT` uses storage's durable `BatchTxn`; a graph publication barrier prevents
finite HTTP/Bolt queries from seeing its intermediate row applications.
ROLLBACK, RESET, query/protocol failure, EOF and timeout discard pending writes.
After FAILURE, messages are IGNORED until RESET.

Pending mutations and buffered RUN results each have an 8 MiB limit; staging
accounts for encoded payload plus row/cell allocation overhead. Transactions
default to 60 seconds; a positive Bolt `tx_timeout` overrides that deadline.
Idle expiration releases the buffer and reports timeout on the next request.
The entire encoded commit must fit one commit-log segment.

Boundaries: labels must exist before BEGIN; transactional implicit DDL and
SUBSCRIBE are not implemented. Isolation is read committed plus own writes.
A FIFO writer gate shared by autocommit and explicit transactions prevents lost
updates for property-dependent statements through the same GraphEngine. This is
one gate for the entire engine, across unrelated keys and databases, **not row or
partition locking**. The bound AST is classified exhaustively before MATCH,
predicates, imported CALL bindings or mutation timestamp allocation. UNION,
UNWIND, FOREACH and CALL writes participate in the same ownership scope.

BEGIN and read-only RUNs do not acquire the gate. The first writing RUN retains
it until COMMIT/abort; subsequent RUNs reuse it. Autocommit retains ownership
through result exhaustion or stream drop, including buffered result draining. Bolt drops a replaced pending result before
executing the replacement RUN, so it cannot wait on its own admission.
Pure readers never take writer admission. Lock order is admission, publication
read, execution; COMMIT retains admission and takes publication write. A queued
writer holds no publication guard, so it cannot prevent the owner committing.
Publication is released before admission. Query deadlines bound admission and
finite stream polling; the earlier query/transaction deadline bounds explicit
RUN. Idle explicit transactions expire on the existing Bolt timer. Terminal
errors/drop release execution resources. An unpolled autocommit stream retains
ownership until polled or dropped; waiters still have bounded deadlines.

Benchmark implication: at most one writing transaction executes per engine,
even for independent keys/databases. If average ownership lasts H seconds,
admission throughput is at most roughly 1/H transactions/second. Client think
time and slow result draining increase H. Async FIFO waiting does not provide
parallel writes or Neo4j-equivalent locking granularity. Narrow ownership with
update-read refresh/provenance is the prioritized follow-on optimization
(`t_ddc70aac`).

This does not retroactively protect a separate read-only RUN followed by a
constant SET, or provide snapshot/serializable isolation. The gate and publication
barrier cover this GraphEngine's cooperating queries, not CQL, raw WritePath
callers, another engine instance or distributed coordinators. Graph mutation
timestamps advance monotonically within the process after admission (including
same-clock-tick updates); they are not a cross-protocol timestamp protocol.
RESET/EOF release ownership when observed by Bolt, but the reader loop still
awaits queued RUN: immediate RESET/EOF cancellation during that wait remains a
separate transport requirement. The existing absolute transaction deadline and
partial-frame read behavior are preserved. Schema DROP/recreate incarnation
fencing also remains required before production rollout; the fresh-schema
baseline must not run DDL concurrently with graph writes. Pair/cluster transaction execution
still needs the Accord read/write-set integration; BEGIN does not substitute
local writes for coordinator guarantees, and a topology change aborts COMMIT.
Local fsync errors have an uncertain durable outcome and must not be retried as
though rollback were proven. No Neo4j causal bookmark guarantee is added.

### Automatic schema preparation and explicit transactions

First-write label and scalar-column creation runs in autocommit mode. Explicit
transactions require those labels and columns to exist: an attempted structural
change is refused before DDL or storage rotation, and failure/RESET discards
staged rows and releases writer ownership. Existing scalar columns retain the
shared automatic-index setup; index readiness never bypasses the transaction's
read-your-writes overlay.

Transaction read overlays retain immutable mutation handles and materialize only
the consumed partition, avoiding a copy of unrelated pending rows. COMMIT requires
all transaction read streams to be drained before consuming staged mutations.

Owned property-only streaming projections move fields at their last use; earlier
duplicate references retain their required value copies. Complex projections
keep the general evaluator. Bolt serialization consumes owned rows and moves
strings, map keys and nested values into PackStream values. Wire encoding still
writes output bytes, and unlimited anchor/PULL batches can still materialize.

## Relationship creation over Bolt

A `MATCH … CREATE` statement without `RETURN` sends no records, including when the match is empty. Declared non-frozen `list<text>` and `list<varchar>` relationship properties preserve order and duplicates. The graph writer accepts 1 to 16,384 strings per list and rejects mixed values. It uses the shared `ferrosa-row-bridge` collection codec.

### Writes during an ALTER TABLE

A write names the columns it was planned under, and so does each mutation of an
explicit transaction. If an ALTER moved one of them, the write is stored by name
or refused with nothing stored: HTTP 503, Bolt
`Neo.TransientError.Transaction.Outdated`. Reads still decode by position, so
`SET n.x = n.x + 1` is not protected yet (t_ebc63cd6).

### Cypher write results and counts

A relationship created between matched nodes can project its type and properties. A node MERGE can apply ON CREATE SET and ON MATCH SET and return the resulting values. SET accepts a literal property map with `+=`. REMOVE can return the changed property, and DELETE or DETACH DELETE can return a count of one deleted variable. An unfiltered `MATCH (n) RETURN count(n)` counts all declared vertex labels in the selected keyspace. An unfiltered `MATCH (n) DETACH DELETE n` deletes across those labels.

Aggregate WITH clauses group before filtering. ORDER BY and LIMIT apply to grouped results. Integer division truncates toward zero, and string size counts Unicode scalar values.

### Cypher projection support

- `SKIP` follows sorting and duplicate removal in the ordered MATCH stream. Regular expressions use the Rust `regex` dialect and match the entire input. String slicing and size use Unicode scalar values.
- `CALL db.labels() YIELD label` and `CALL db.relationshipTypes() YIELD relationshipType` enumerate declared graph tables visible to the caller. These procedures need a trailing RETURN. Uncorrelated `CALL { … }` executes its body once.
- Fixed-length paths can project nodes, relationships and Bolt path values. Variable-length traversal still uses bounded breadth-first search. It can count distinct reachable endpoints and project a shortest length for a single start and target. It does not enumerate every possible trail.
- The `time` crate parses calendar dates, local times and RFC 3339 timestamps. Cypher supports whole-day duration addition to a date and calendar differences between dates. Point support covers two-dimensional Cartesian and geographic coordinates, with distance for Cartesian points. The Bolt encoder emits native temporal and spatial structures.

## Checked graph imports

Select an existing keyspace as the Bolt database. A node created with multiple
labels, such as `(p:Message:Post)`, has one backing row. A simple node match on
either label includes it. A match on both labels requires both.
A directed read such as `MATCH (m:Message)-[:HAS_CREATOR]->(p:Person) RETURN p.id`
can traverse inferred creator relationships for both posts and comments.
Ordering and limits apply across all matching tables. For example,
after creating two people, the following batch returns one row containing
`loaded = 1` only if it creates one relationship.

```cypher
UNWIND [{src: 1, dst: 2}] AS r
MATCH (a:Person {id:r.src}), (b:Person {id:r.dst})
CREATE (a)-[:KNOWS]->(b)
WITH count(*) AS loaded WHERE loaded = 1
RETURN loaded
```

Check the returned row. A missing endpoint can leave an empty result even
when the request succeeds. The count check does not roll back prior writes.
Use a fresh database when retrying an interrupted import. Relationship
identity still uses the endpoint pair, so parallel edges of the same type
between the same two vertices are unsupported.

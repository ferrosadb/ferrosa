---
crate: ferrosa-graph
doc: fmea
last_updated: 2026-11-16 (G-22)
---

# ferrosa-graph — FMEA / Known Issues

## Current performance limits

Eligible integer/UUID equality uses declared, current scalar secondary indexes;
unsupported predicates and absent/stale indexes retain complete range scans.
Cypher index DDL remains unsupported. Unfiltered physical-vertex counts use
metadata; other aggregate inputs can still materialize expansion frontiers.
[Measurement status and scope](../../deploy/fly-bench/pipeline/RESULTS.md) and the
[experiment record](../../deploy/fly-bench/pipeline/HISTORY.md) identify measured
revisions; fresh comparison timings for these changes are pending.
The dated code-verification pass below retains its original scope.

> **Code-verification note (2026-10-15).** Rows below were re-checked against
> the crate at v0.22.3 (`origin/main`, `9e32e82a`). Limits cited in this pass:
> query timeout 30 s, `max_fan_out_per_hop` 10 000, `max_groups` 100 000,
> `max_collect_size` 10 000, `max_var_path_visited` 100 000, spill threshold
> 64 MiB (`executor/expand.rs:115-131`); variable-length hops hard-capped at
> `MAX_VAR_HOPS = 10` (`planner/physical.rs:143`, `1488`); HTTP and Bolt bind
> loopback by default (`http.rs:64-72`, `bolt/server.rs:41-52`). Rows not
> re-verified in this pass are unchanged. Where a doc claim is contradicted by
> the code, the contradiction is recorded below rather than resolved by
> assumption.

Failure modes ranked by **RPN = Severity × Occurrence × Detection** (1–10 each;
higher = worse). This crate is on the read+write critical path and exposes two
network listeners, so consistency and DoS modes dominate.

| ID | Failure mode | Effect | S | O | D | RPN | Mitigation / status |
|----|--------------|--------|---|---|---|-----|---------------------|
| G-1 | **Adjacency-index desync** — an edge write commits but its OUT/IN adjacency rows do not (observer mutation dropped under backpressure, or crash between edge + index apply) | Traversals silently miss neighbors: `MATCH (a)-[]->(b)` returns incomplete results — wrong answers, not an error | 9 | 4 | 7 | 252 | **Partially mitigated.** Observer runs `ObserverMode::Sync` so the index normally commits *with* the edge. The background `reconcile` loop is the fallback: it scans edge tables to repair missing entries and tombstones orphans, and is idempotent. **Gap:** reconciliation is only armed when `reconciliation_interval > 0`; with the default `GraphConfig` (`ZERO`, `enabled:false`) only the one-shot reconcile at keyspace registration runs — steady-state drift is undetected. Repairs are now counted in `ferrosa_graph_adjacency_entries_{repaired,removed,rewritten}_total` and `_reconcile_errors_total` on `/metrics`. Every node also heals each graph keyspace once, before its first traversal, and records the completed heal in its data dir so restarts skip it (G-14) (`GraphEngine::ensure_adjacency_ready`, `ReconcileMode::Rewrite`): concurrent first queries wait, and an incomplete heal refuses them retryably (`GraphError::Unavailable`, HTTP 503). Test: `tests/adjacency_deploy_heal.rs`. **Verified 2026-10-15:** the heal keeps up to `RECONCILE_ENTRIES_IN_FLIGHT = 32` entry repairs in flight (`adjacency/reconcile.rs:655`, `824-841`), a client that stops waiting no longer cancels the in-progress heal (`engine.rs:843-874`), and `record_heal` maintains `ferrosa_graph_adjacency_heals_{completed,failed}_total` plus `_reconcile_passes_total` (`adjacency/reconcile.rs:80-134`). |
| G-2 | **Missing graph extensions ⇒ silent no-op** — an edge table lacks `graph.source` / `graph.target` (or `graph.label`) | `derive_adjacency_mutations` returns `vec![]`: the edge persists but is never indexed, so it is invisible to every traversal, with no error | 8 | 3 | 8 | 192 | **Open gap.** The observer early-returns on missing extensions by design (Phase-1 tables), and the reconciler skips the same tables. No validation warns that an edge table is unindexable. Should fail loud (or warn) when a `graph.type=edge` table lacks source/target. |
| G-3 | **Reconciler writes at hardcoded RF=1** — `write_mutation` / `write_tombstone` use `ReplicationStrategy::Simple{replication_factor:1}` and `ConsistencyLevel::One` regardless of the keyspace's actual replication | On a multi-replica keyspace, reconciler-repaired adjacency rows land on one replica only; the index is repaired non-uniformly and may re-diverge per replica | 7 | 4 | 6 | 168 | **Fixed (2026-10-03).** Reconcile reads and writes the index under the adjacency keyspace's own replication at CL ALL, and scans at CL ONE under each keyspace's replication. Repairs are stamped at the pass start, so they outrank another replica's older tombstone that no read can show. Test: `adjacency_deploy_heal::cluster`. |
| G-4 | **Variable-length path cost** — `[*min..max]` BFS fans out per hop; cost is bounded only by `max_var_path_visited` (default 100k) + `query_timeout` (30s), with no cost-based planning or per-partition index | A dense graph or large `max` exhausts the vertex budget / times out; a single query can pin a worker for the full timeout | 6 | 5 | 4 | 120 | **Mitigated, coarse.** Visited-set cycle detection + vertex budget + `max_fan_out_per_hop` (10k) cap blow-up and DoS (threat T13). **Gap:** budget is global, not cardinality-aware; no planner estimate of path cost, no early `EXPLAIN`-time rejection of unbounded `[*]`. **Verified 2026-10-15:** the physical planner also hard-caps hops at `MAX_VAR_HOPS = 10`, so an `[*1..100]` pattern plans at 10 hops regardless of the visited budget (`planner/physical.rs:143`, `1488`). |
| G-5 | **Auth surface gaps** — authorization is per-statement in `validate` (Select/Modify), not per-label/edge-type; HTTP uses Basic auth, Bolt has an `auth_disabled` superuser mode | Coarser-than-Neo4j access control; a misconfigured `auth_disabled`/`auth-disabled` flag exposes the full graph; no property-level redaction | 8 | 2 | 5 | 80 | **Partially mitigated.** `check_permission` gates every statement against the `AuthContext` (T3); HTTP sanitizes internal errors (T8) and supports TLS (T11); body-size + panic-catch layers present. **Gap:** no per-relationship-type or property-level authz; `auth_disabled` must be operator-guarded. |
| G-6 | **Orphan tombstone vs. concurrent edge write** — reconciler Phase 2 tombstones an adjacency row whose edge it cannot find, racing a concurrent edge create | A just-written edge's adjacency row could be tombstoned if the reconciler reads between edge-row visibility and observer apply | 7 | 2 | 6 | 84 | **Mitigated by Sync observer** (edge + adjacency commit together, shrinking the window) and timestamp ordering, but the reconciler does not take a snapshot/lock; a narrow TOCTOU window remains. |
| G-7 | **Reconciler swallows read errors** — scan failures are skipped rather than surfaced | A transient storage error makes a pass silently under-repair (or skip orphan detection) while reporting success | 5 | 3 | 5 | 75 | **Partially mitigated (t_bc5f0e6f).** Both scans are now streamed and every failure — opening the scan, and failing mid-stream — is logged with the table/keyspace and how far it got, so a degraded pass is visible. The pass is still best-effort by design (it is a periodic safety net; the next pass retries). **Fixed (2026-10-03):** every failure increments `ReconcileMetrics::errors` (`is_complete()`), and the first-use heal treats an incomplete pass as not healed. |
| G-9 | **Whole-table materialization in the read path** — `WritePath::range_read` drains a full-table scan into `Vec<Partition>`, and eleven graph call sites used it (anchor scan, per-hop edge scan, var-length seed + fallback, the three find-* fallbacks, both reconcile scans) | A single unanchored `MATCH`, or a background reconcile pass, pulls a tenant-sized table into the heap; on a node with a memory cap that is an OOM kill, not a slow query | 9 | 4 | 3 | 108 | **Mitigated (t_bc5f0e6f, t_250fa355).** Every site pulls one partition at a time via `range_read_stream_all`; the three find-* fallbacks stop at their first match. Guarded by `ferrosa-graph/tests/graph_range_read_memory_bound.rs` (peak heap must not scale with table size) and by the `p0-oom-audit` static gate, whose ferrosa-graph exemptions are deleted. **Remaining:** phase-A `Expand` still accumulates one `ExpandState` per surviving anchor row, so a query whose filters select most of a huge table still holds a query-sized frontier — bounded by the answer, not by the table, but not yet streamed end to end (t_4ce82a3e). |
| G-8 | **SUBSCRIBE resource growth** — each subscription spawns a polling task re-executing the query | Many subscriptions × expensive queries amplify load | 5 | 3 | 4 | 60 | **Mitigated.** `SubscriptionRegistry` enforces a per-connection cap (`FERROSA_GRAPH_MAX_SUBSCRIPTIONS`, default 8, FMEA F5); `cancel_all` on disconnect; tasks are cancellation-token driven. |
| G-10 | **Unbounded PackStream nesting / pre-allocation before auth** — the Bolt decoder recursed once per List/Map/Structure level with no depth limit, and pre-allocated `Vec::with_capacity(count)` from a wire-declared count; HELLO is decoded before authentication (t_edfe90f9, t_3e665492) | One unauthenticated message of nested `0x91` bytes (up to 16 MiB) overflows the 2 MiB tokio worker stack and aborts the whole process; a 5-byte `LIST_32` header requested billions of slots | 10 | 5 | 3 | 150 | **Mitigated.** `codec::MAX_NESTING_DEPTH = 128` enforced by an explicit depth counter; overflow returns `CodecError::NestingTooDeep`. Counts that the remaining input cannot satisfy fail with `UnexpectedEnd` before any allocation. Pre-auth HELLO/LOGON decode errors close the connection; post-auth a depth error sends FAILURE once, logs once, and closes. Tests: `bolt::codec::depth_tests` (1M-deep message on a normal test thread). **Remaining:** no cargo-fuzz target over `decode`. |
| G-11 | **Non-literal property stored as empty bytes (JSONB FM-50)** — schema-less CREATE/MERGE called `expr_to_bytes(..).unwrap_or_default()` at four sites, so a Cypher map, list or computed expression became an empty cell (and hashed as empty in `content_addressed_key`, collapsing MERGE keys) | Silent data loss; distinct MERGE nodes collide on one key | 9 | 5 | 6 | 270 | **Fixed (T-012, t_bfb0f2da).** Every site propagates the typed `GraphError::Validation`; `content_addressed_key` and `schemaless_cells` return `Result`. Tests: `graph_non_literal_property_is_typed_error_*`. **Remaining:** maps and lists become jsonb writes under D12 (T-191); `expr_to_column_bytes` still ignores column width for non-`int` names. |
| G-12 | **One edge row per adjacency entry** — `hydrate_hop_neighbor` binds the FIRST edge row matching (source, target); an entry is keyed by label, not by non-endpoint key columns (typed_edges' `edge_type`) | A pair linked by two edge types answers with one (ferrosa-memory's forget cascade misses an edge); without `edge_type` in the pattern each hop scans the whole edge table | 7 | 5 | 6 | 210 | **Open (t_9049eab1).** Deletion is handled (`DELETE r` restores a surviving sibling's entry; reconcile judges an entry on all its edge rows). Binding all matching rows is the fix. |
| G-13 | **Schema-unaware MERGE sets part of a table's key union** — a `MERGE` whose match/create/set properties cover some but not all of the backing table's key columns (partition key ∪ clustering key) resolves a different key than the caller intends | A partial key silently targets the wrong row (or collapses sibling rows onto one key). Authorization-adjacent and schema-contract-facing: external clients (a separate repository's memory server) writing vertices/edges through Cypher must supply every key column | 8 | 2 | 3 | 48 | **Refused (control added, 2026-10-15).** A schema-unaware MERGE that sets *some but not all* key columns is rejected with `GraphError::Validation` naming the table (`executor/expand.rs:4059-4065`; guard `schema_merge_requires_hidden_key_resolution`, `executor/expand.rs:4956-5029`). A MERGE that sets none (the schema infers the full key) or all (the caller supplies the full key) is allowed. Not previously documented — see `specs/security/threat-model-graph.md` boundary B9. |
| G-14 | **The deploy heal reruns on every restart and holds the hot path** — the completed heal was held in memory only, and every adjacency query on the keyspace awaits it (t_504435aa) | After each restart every edge MATCH/MERGE waits for a whole-keyspace CL ALL rewrite (about 5 min on the memory cluster, 2026-10-19); ferrosa-memory's 10 s graph client reports the engine unreachable and fai refuses to save results | 7 | 8 | 4 | 224 | **Mitigated (2026-10-19).** A heal with zero errors is recorded per node in `<data_dir>/graph-adjacency-heals.json` (`adjacency::heal_record`, keyspace → `HEAL_VERSION`), and a start that finds the current version serves at once. An unparseable record is not trusted: the node heals, logs at ERROR, and does not overwrite the file. Tests: `adjacency_deploy_heal::{a_restart_after_a_completed_heal_does_not_heal_again, an_incomplete_heal_is_not_recorded_and_the_next_start_heals, an_unreadable_heal_record_heals_rather_than_skips}`, `heal_record::tests`. **Mitigated further (2026-10-20, t_d0dacb7a):** a query waits on a running heal for at most `HEAL_WAIT_BUDGET` (1 s), then is refused retryably (counted in `_queries_refused_during_heal_total`) while the heal goes on in its own task (test: `cluster::a_query_is_refused_retryably_instead_of_waiting_out_a_long_heal`, replica answering in 400 ms). **Corrected (2026-10-20):** the heal is also the backfill for edges written before the process registered its adjacency observer (CQL INSERTs, forwarded replica writes). #589's record skipped it on restart, so such edges were never indexed, and #590's first cut also skipped it for new keyspaces (Driver Smoke red). A recorded start now skips only the cluster-wide Rewrite and runs a local Repair catch-up (`catch_up_adjacency`; tests: `edges_inserted_before_the_first_graph_query_are_traversable`, `edges_inserted_after_a_restart_before_the_first_graph_query_are_traversable`). **Gap:** a node that never receives a graph query never registers its observer or runs the catch-up, so its local adjacency copy misses forwarded edge writes (t_17765000). The heal was never a materialization problem: it streams both scans, keeps at most 32 entries in flight and caps its retry list; it is long because of round trips, and the defect was holding queries for it. **Remaining:** during the first heal on a legacy node, adjacency queries fail retryably for its whole duration; one down replica fails the heal (CL ALL); the record is per node; the heal's 32 in-flight CL ALL writes compete with client traffic and are not paced. **Corrected (2026-11-05, t_9930eb20):** the gate waited for the durable record too, and the record's two fsyncs behind a process-wide lock were the whole of a small heal's time (HTTP suite: reconcile 0 ms, record p50 190-405 ms, max 1.8 s), so first-use queries were refused with 503 while the index was whole. The gate now opens when the heal completes; the record is written by its own task (serialized per data dir) and reported to tests through `adjacency_heal_recorded_for_test` (test: `adjacency_deploy_heal::readiness_does_not_wait_for_the_heal_record`, `heal_record::tests::a_record_in_one_data_dir_does_not_wait_for_another`). |
| G-15 | **Repeated or stale Bolt scalar-index setup** — connection-local DDL work, schema UUID reuse, or publishing an index before backfill | Repeated first-query latency, unindexed new properties, or incomplete answers | 8 | 3 | 3 | 72 | **Mitigated.** Shared per-table snapshot/path identity cache; cold-only gate and bounded timeout; only validated table bindings trigger replicated index DDL. Backfill and initial cluster sources are checked before setup succeeds; failure is not memoized and precedes leaf data writes. Later reads retain readiness checks. Tests: `bolt::server::auto_index_tests`, cluster `index_readiness_probe_*`. **Limits:** later topology/readiness changes can still reject a read; broad epsilon predicates retain range scans. |
| G-16 | **Undeclared properties on an existing label** — missing columns caused CREATE to discard new scalar values | Lost properties and unindexed lookups | 8 | 4 | 7 | 224 | **Mitigated for Bolt scalar writes.** First-write columns use coordinated ALTER before data writes, with ALTER permission checks and retryable failures. CREATE/SET/UNWIND and production-DDL tests retain old rows and index matches when column order shifts. Initial values must be non-null scalar literals or bound parameters; unsupported inference fails clearly. **Remaining:** HTTP/embedded CREATE still omits undeclared fields; those callers must declare columns explicitly. |
| G-17 | **Graph writes and aggregation copied whole rows to keep them alive.** CREATE and MERGE passed `row.clone()` to `write` so the row survived for the adjacency derive, and `write_explicit_adjacency_entries` cloned it again into a Mutation it only read; the aggregate fold cloned every new group's first row before the accumulators read it. | Up to two extra copies of every written edge row, and one per group; flagged by the OOM audit (`clone-on-row-data`, expand.rs) under an exemption that expired 2026-11-15. | 4 | 6 | 5 | 120 → 24 | **Fixed (three of four sites).** `explicit_adjacency_for` derives from the borrowed row (same `derive_adjacency_rows_into` as the observer) before the base write, which then takes the row by move; the aggregate fold accumulates first and moves the row into a new group. Test: `adjacency_derived_from_a_borrowed_row_matches_the_mutation_derive` (RED: compile error, no `explicit_adjacency_for`), with the merge→adjacency end-to-end test as regression guard. Lean: `Ferrosa.Streaming.Audit` rows `graph` (.streaming, .boundedByConfig max_groups). **Open:** `adjacency_write_with_retry` clones the derived adjacency row once per attempt, because `WritePath::write` consumes the row down to the coordinator. |
| G-18 | **A write's match set was held in memory and could be re-read during its own writes.** SET / REMOVE / DELETE collected matches into Vecs (and interleaved projections read storage between writes). | OOM on a large match set, or a write changing the rows the same query was still reading (Halloween). | 8 | 4 | 6 | 192 → 32 | **Fixed (bc3a54b9).** The whole match set goes into a spill-backed run (`spill::spill_run`, the ORDER BY `ExternalSorter` in arrival order) before the first write, then replays. SET ... RETURN rows go to a spill-backed `RowAcc`. Tests: `write_spill_tests::set_spills_its_match_set_before_the_first_write`, `remove_spills_*`, `delete_spills_*`. |
| G-19 | **The MATCH anchor frontier was held in memory.** `expand_to_states` drained the anchor scan into a Vec of states before expanding. | OOM on a broad anchor. | 7 | 5 | 6 | 210 → 28 | **Fixed (bc3a54b9).** Anchor states go to a spill-backed `StateRun` in scan order; hops, OPTIONAL MATCH, WITH and the projection pull them one at a time, and WITH ORDER BY uses `OrderBySink::push_keyed`. Test: `anchor_spill_tests::spilled_anchor_states_match_the_in_memory_frontier`. |
| G-20 | **Results were collected before reaching the transport.** `collect_to_graph_result` / `collect_rows` and `execute_buffered` built whole results. | First row delayed until the last was produced; whole result in memory. | 6 | 4 | 1 | 24 | **Fixed (bc3a54b9).** Every dispatch is one streaming match; the collectors are test-only. UNION dedups as rows are pulled; CALL {} / UNWIND-write / FOREACH consume streams into spill-backed runs. Test: `union_distinct_yields_first_row_before_later_arms_are_produced`. Open: DETACH DELETE incident-edge batch (t_70c8e6ae) and SUBSCRIBE per-result SSE payload (t_1fc4dce9). |
| G-21 | **DETACH DELETE built a high-degree vertex's batch in memory.** `collect_incident_edge_deletes` collected every incident tombstone and adjacency update into a `Vec<Mutation>` plus HashMap/HashSet key maps, then wrote one atomic `write_batch`. | OOM on a vertex with very many incident edges. | 7 | 4 | 6 | 168 → 28 | **Fixed (8e2ccfb1).** `expand/detach_delete.rs` stages tombstones into a `WriteSetStage` that spills past the threshold; the protect pass is a sort-merge through `ExternalSorter` with O(1) state per adjacency entry and the same decisions as before; the batch commits atomically through `GraphWrite::write_staged_batch` (Direct: `write_atomic_batch` over the staged set). Tests: `a_detach_delete_past_the_spill_threshold_spills_and_matches_the_resident_build`, `a_failed_detach_delete_commit_leaves_nothing_applied`. |
| G-22 | **In Cluster mode a staged DETACH DELETE batch is decoded into the resident batchlog.** The batchlog holds a batch in memory by design (in-memory map, u16 mutation count). | A very high-degree DETACH DELETE in Cluster mode still holds its batch in memory at the batchlog. | 6 | 3 | 4 | 72 | **Open (t_1ce56235)**, never silent: logged once at WARN and counted (`staged_batches_decoded_for_batchlog()`). Needs a staged/spilled batchlog. |
| G-24 | **An anonymous labelled node had no table.** The planners resolve a node's table through its variable, and `(:L {..})` has none. | `CREATE (:L {..})` failed with "has no resolved binding" (t_4fdfeb33); `MATCH (:L {..})-[:R]->(m)` failed with "relationship pattern found before any anchor node" (t_4620c815); the named forms worked. | 6 | 8 | 3 | 144 → 6 | **Fixed.** `planner::anonymous::name_anonymous_nodes` gives every anonymous labelled node an internal variable (` anon<n>`, a leading space no Cypher identifier can contain) after parsing, in every statement shape, so each stage treats it as the named form. Unlabelled `()` stays anonymous. Tests (`tests/bolt_divergences.rs`): `create_of_an_anonymous_labelled_node_writes_it`, `an_anonymous_labelled_anchor_expands_like_a_named_one` (each with a negative control); unit tests in `planner/anonymous.rs`. |
| G-25 | **A path was anchored only on its first node.** `plan_match` took the first node with a table as the anchor and refused a relationship seen before one. | `MATCH ()-[:R]->(b:L {..})` and `MATCH (a)-[:R]->(b:L {..})` failed with "relationship pattern found before any anchor node" (t_4620c815) although the last node identifies the match. | 5 | 6 | 3 | 90 → 5 | **Fixed.** When the first node has no table and the last one has, `reversed_toward_bound_end` reverses the path and flips each relationship's direction, which matches the same rows from the anchored end. Test: `an_unlabelled_first_node_matches_through_the_labelled_end` (negative control: no incoming NEXT at the chain head). |
| G-26 | **A multi-vertex DETACH DELETE committed one batch per vertex, each built from two full passes over every edge table.** | `n` vertices read the edge tables `2n` times (10 vertices over 2 tables: 40 scans), so deleting ~100 of 2,000 nodes timed out at 30 s; a failure or timeout part way left the vertices already committed deleted (a partial statement). | 8 | 6 | 4 | 192 → 16 | **Fixed (t_94d9dc03).** `detach_delete::DetachBatch` takes every vertex of the statement, groups them 1024 at a time (two passes per group), de-duplicates edge tombstones through an external sort, decides adjacency entries once across all groups, and commits ONE staged atomic batch. Tests (`tests/detach_delete_batch.rs`): `a_multi_vertex_detach_delete_scans_each_edge_table_twice_and_commits_once`, `a_multi_vertex_detach_delete_is_never_partial`; negative control `a_detach_delete_that_matches_nothing_commits_nothing`. Residual: scans stay proportional to edge-table size per group, and plain multi-row DELETE is not atomic (roadmap). |
| G-27 | **CREATE after MATCH was a parse error.** `parse_match` accepted RETURN, WITH, OPTIONAL MATCH, SET, MERGE, REMOVE, DELETE and CALL after MATCH, not CREATE. | `MATCH (a:L {k: 1}), (b:L {k: 2}) CREATE (a)-[:R]->(b)`, the standard way to add a relationship between existing nodes, failed with "expected RETURN, ... after MATCH, got Keyword(Create)" (t_80d4e74a). | 7 | 8 | 2 | 112 → 7 | **Fixed.** `Statement::MatchCreate` plans each comma-separated MATCH pattern as its own expand (`PhysicalPlan::CreateRelationships`); `expand/create_rel.rs` reads their product into a spill-backed run before writing, applies the WHERE per combined row, and writes one edge row plus its adjacency entries per relationship, keyed by the logical ids of the exact vertex rows the MATCH bound. A second relationship of a type between the same nodes fails loud (edge tables hold one per pair, t_fc6075a9). New nodes, RETURN and shared-variable joins after MATCH ... CREATE are refused by name (t_fdc2d73f). Tests: `match_then_create_writes_the_relationship` (negative control: an empty MATCH creates nothing), `match_then_create_of_an_existing_relationship_fails_loud`, `match_then_create_of_a_new_node_is_refused_and_writes_nothing`. |

## Top risks to act on

1. **G-1 (RPN 252)** — adjacency-index desync. The synchronous observer is the
   real guarantee; the reconciler is the fallback but is **disarmed by default**
   (`reconciliation_interval = ZERO`, `engine.rs:426-439`). The pass and heal
   counters exist (`ferrosa_graph_adjacency_reconcile_passes_total`,
   `_reconcile_errors_total`, `_heals_{completed,failed}_total`, `reconcile.rs:104-134`),
   but nothing *runs* the periodic pass when the interval is zero, so there is no
   steady-state drift signal: arm background reconciliation in production config
   so the fallback is exercised and its counters move.
2. **G-2 (RPN 192)** — an edge table missing `graph.source`/`graph.target`
   indexes nothing and is invisible to traversals with no error. Fail loud at
   schema-validation time when a `graph.type=edge` table is unindexable.
3. **G-12** — a hop binds one edge row per adjacency entry (t_9049eab1): a pair
   linked by two `edge_type`s returns one, and an IN hop without `edge_type`
   scans the whole edge table per neighbour (24 s per vertex at 21k edges).

## Detection assets

- MERGE endpoint identity: `schema_on_write` covers unknown relationship DDL;
  `graph_http_integration` checks explicit UUID and existing raw destinations,
  repeated MERGE, traversal, and edge/deletion storage identity. Relationships
  bind after both endpoints, and UUID fallback generation respects key width.
  This does not migrate previously malformed stored keys.

- `adjacency/reconcile.rs` tests: repair-missing, idempotency, orphan-removal,
  partial-direction repair, yield policy (`tests` module).
- `tests/adjacency_replication.rs` — adjacency DDL/replication integration.
- `tests/graph_http_integration.rs` — HTTP endpoint over a `ferrosa-net` harness.
- Observer wire-format pin tests in `adjacency/observer.rs`.
- `tests/adjacency_deploy_heal.rs` — the pre-330a0c29 reconcile's damage,
  reproduced with its own code, healed before the first traversal (single node,
  two replicas, and `slow::` at the memory cluster's size).
- `ReconcileMetrics { entries_checked, entries_repaired, orphans_removed,
  entries_rewritten, errors }`, logged by `spawn_reconciliation` and the heal,
  and exported as `ferrosa_graph_adjacency_*` on `/metrics`. Verified 2026-10-15:
  the exported series are `_entries_{repaired,removed,rewritten}_total`,
  `_reconcile_errors_total`, `_reconcile_passes_total`,
  `_heals_completed_total`, `_heals_failed_total` (`adjacency/reconcile.rs:104-134`).

## Explicit transaction boundaries (2026-10-26, t_a4712717)

- Pending writes leaking on error/disconnect: connection owns only memory; all
  FAILURE paths clear it and enter failed state until RESET. Idle timeout clears
  memory without sending an unsolicited protocol reply.
- Own reads missing pending keys/index updates: transaction reads reconcile the
  overlay and use scan fallback rather than committed index postings.
- Partial graph visibility at COMMIT: finite graph query streams share a
  publication barrier. Slow/unconsumed streams can delay a commit until its
  deadline. This does not protect independent CQL readers or another GraphEngine.
- Lost property-dependent updates through one GraphEngine: a shared FIFO writer
  gate admits writing bound ASTs before MATCH/predicates/RHS/imported bindings.
  Explicit ownership lasts through COMMIT/abort, autocommit through stream
  exhaustion/drop. Process-local monotonic mutation timestamps prevent same-tick
  or regressing-clock reconciliation from discarding successors. A separate read
  RUN followed by a constant SET still needs a read-set/conflict protocol.
- Admission/publication deadlock: acquire admission before publication read;
  queued writers hold no publication guard. COMMIT retains admission then takes
  publication write, releasing publication first. Query/transaction deadlines
  bound waits. Pending guards drop on errors/cancellation and observed terminals.
- Coarse admission limits performance: all keys/databases in one engine serialize.
  Think time and slow consumers extend ownership; approximate ceiling is 1/H.
  An unpolled autocommit result holds until polling/drop. This is a deliberate
  baseline tradeoff, not equivalent row-level concurrency; prioritize narrower
  ownership with safe update-read refresh.
- Transport cancellation: RESET/EOF releases on observation, but Bolt cannot
  observe either while awaiting queued RUN. Prompt observation is still pending;
  bounded execution deadlines and partial-frame behavior are preserved.
- Schema/topology changes: new labels are refused inside BEGIN; changed routing
  aborts COMMIT. DROP/recreate incarnation fencing remains a separate required
  correctness boundary before production; the fresh-schema baseline excludes
  concurrent DDL. Pair/cluster execution still needs Accord integration. CQL,
  raw WritePath calls and other GraphEngines do not share writer admission.
- Durability: preflight rejection writes nothing; a complete WAL envelope is
  replayed all-or-none after a torn record. An I/O/fsync error after append is
  an uncertain outcome, not proof of a successful rollback.

Regression coverage: `graph_http_integration::single_node_explicit_transaction_*`
exercises commit/rollback, CREATE/MATCH, SET/DELETE own reads, external isolation,
error, RESET, disconnect, timeout, memory rejection and adjacency publication.

`bolt_rmw_regressions::bolt_rmw_*` adds conserved increments, both mixed-mode
orders, owner/waiter/reader overlap, observed terminal release, bounded waiter
expiration, cancelled reservations, stream exhaustion/drop, nested write
classification and intentional independent-key blocking. Gate probes acknowledge
actual Pending admission rather than relying on sleeps or generic scan polling.

### Automatic scalar columns during an explicit transaction

A first-property SET must not perform immediate column DDL while row mutations
are staged for rollback. `ensure_bolt_columns` rejects missing columns inside
`TRANSACTION_IO` before acquiring the schema gate or rotating storage. The Bolt
transaction regression covers staged-row discard, unchanged columns, RESET and
writer release; warm existing-column writes keep automatic index preparation.

---
crate: ferrosa-common
doc: fmea
last_updated: 2026-12-17
---

# ferrosa-common — FMEA / Known Issues

Failure modes are ranked by **RPN = Severity × Occurrence × Detection** (1–10
each; higher = worse). This is the leaf crate, so its failure modes propagate to
every crate above it — severities are correspondingly high.

| ID | Failure mode | Effect | S | O | D | RPN | Mitigation / status |
|----|--------------|--------|---|---|---|-----|---------------------|
| FC-14 (t_243e5110) | **A shared dependency list is not the list it was built from.** `DepSet::sharing` edits an earlier list into the wanted one. | A replica waits for too little and applies out of order, or for something that never comes. | 9 | 1 | 2 | 18 | The edit list comes from a full comparison with the wanted ids, so it is exact for any base. Tests: `a_shared_list_is_exactly_the_original_set` (random appends, inserts, prunes, duplicates and unrelated lists, and both directions against the `HashSet` encoding), `a_list_at_the_end_of_a_very_long_history_is_exact`. |
| FC-13 | **`read_scope::quiesce` returns while a reader that saw the unpublished state is still in its scope** (2026-12-14). It is the drain that lets ferrosa-sstable unlock a mapped index page (ST-26). | An inline read on a runtime worker uses a page that was just unlocked and can fault to the device, blocking the worker: the exact stall the read scope exists to prevent. | 8 | 1 | 4 | 32 | Each thread's slot is odd inside a scope. The entry store, the writer's unpublish, the reader's check and `quiesce`'s slot loads are all `SeqCst`, so in their single total order either the entry comes first (the slot is seen odd and waited for) or the unpublish does (the reader sees it and refuses). The exit is a `Release` store read with `SeqCst`, so the reader's work happens before the writer continues. Only the outermost scope marks the slot; `Restore::drop` marks the exit on a panic too. The wait is bounded and the timeout is an error the caller must honour. Tests: `quiesce_waits_for_a_reader_already_in_a_scope_to_leave` (red when the marks were not wired: "quiesce returned while a reader was still inside its scope"), `quiesce_gives_up_after_its_timeout_and_counts_the_stragglers`, `quiesce_inside_a_scope_fails_loud`, `a_reader_that_panics_inside_its_scope_does_not_hold_up_quiesce`, and ferrosa-sstable `eviction_waits_for_an_inline_reader_that_saw_the_page_before_unlocking_it`. **Residual:** the Dekker half (a reader entering *between* the unpublish and the snapshot) is argued by construction from the memory model; no test can force that interleaving deterministically. Scope entry now costs a `SeqCst` store (an `xchg` on x86; `stlr` on arm64). |
| FC-12 | **A mutation id is issued twice** (`mutation_id`, decision D8; suite FMEA CF-13, CF-16). The generator replaced per-write UUIDv4s with a 60-bit random prefix plus a 62-bit counter. | Commit-log replay dedup keys on the id alone: a repeat silently drops a distinct mutation. | 10 | 1 | 3 | 30 → 10 | The prefix is drawn from the OS on first use and never persisted, so a restart never resumes a range; the counter is one atomic add on the epoch it was loaded with; at 2^62 the epoch is replaced once (mutex plus pointer check) by a new prefix that differs from the old, warned and counted (`redraws`); it never wraps. A zero or repeated draw is retried, then panics. Lean `CommitLogFrame.mkId_injective`, `mkId_structured`. Tests: `issued_ids_are_structured_and_distinct_across_threads`, `counter_overflow_draws_a_fresh_prefix_instead_of_wrapping`, `concurrent_overflow_replaces_the_epoch_once_and_repeats_nothing`, proptests `a_composed_id_is_structured_and_decomposes`, `distinct_pairs_give_distinct_ids`. **Residual:** two processes drawing the same prefix with overlapping counter ranges (about 2^-60 per pair). Ids are sequential within a process and are not secrets (CF-19): nothing may authorize on an id. |
| COM-PV (t_f78d3899) | **An elided cell value presented as data.** `CellValue::elide_value` keeps a cell's liveness and replaces its value with an empty one so projected reads judge visibility on the whole row. | A client sees an empty value that was never written | 7 | 2 | 2 | 28 | Only projected readers elide, and only for ordinals outside the projection; consumers decode through `ferrosa_row_bridge::projected_storage_to_table`, which never maps an elided ordinal. A tombstone is left unchanged. |
| FC-10 | **Consistency-level failures had no typed form in `Error`** (outage 2026-10-10, t_43f70b3a). A coordinator's read/write timeout or unavailability crossed the storage-typed boundary as `InvalidData(String)`. | CQL clients got ServerError instead of Read_timeout / Write_timeout / Unavailable, so retry policies and transient-error classifiers missed them. | 7 | 7 | 6 | 294 → 14 | **Fixed:** `Error::ReadTimeout`, `Error::WriteTimeout`, `Error::Unavailable` carry the consistency and counts; `Display` matches the coordinator's text. `ferrosa-cluster` `WritePath` produces them, `ferrosa-cql` maps them to the protocol errors (CQL-29). |
| FC-9 | **Legacy nanosecond cell timestamps** (t_cf637b6e). Before the fix Accord stamped cells, liveness and deletions with the HLC's `t.time` (ns, ~1.8e18) while every other write used µs; those values are on disk and in flight. | Any raw comparison lets a legacy stamp win: no later plain write, UPDATE or DELETE beats an LWT row, and #532's µs read-at-`t` bound filtered legacy rows out so every CAS on them failed. | 9 | 9 | 7 | 567 → 9 | **Fixed:** `cell_ts::normalize_cell_ts` (`raw / 1000` iff `1e18 <= raw < i64::MAX`, sentinels untouched) and `normalize_timestamp_bounds` (ns-only exact; mixed or unknown max widens to `[1e15, i64::MAX]`). Applied at every decode site (ferrosa-sstable ST-20, ferrosa-storage ST-88). Counter `legacy_ns_timestamps_normalised_total{source}`. Tests: `cell_ts::tests::*` (sentinels, idempotence, monotonicity, bounds). **Residual:** remove the shim once the counter reads zero on every node after a full compaction. |
| FC-1 | `HybridLogicalClock::wall_clock_ns()` panics via `.expect("system clock before Unix epoch")` | A clock anomaly (NTP step before epoch / VM clock glitch) panics the thread on **every** `now()`/`merge()` — i.e. on the Accord hot path. Violates "check all returns" (no `Result`) | 8 | 2 | 5 | 80 | **Open.** `now()`/`merge()` return owned values, not `Result`; the only failure path is a hard panic. Should saturate-to-0 or surface a typed clock error. See roadmap Now. |
| FC-2 | Murmur3 drift from Cassandra (e.g. tail sign-extension "fixed") | Every key re-tokenizes → silent, total misplacement vs. existing SSTables and ring | 10 | 1 | 4 | 40 | Characterization vectors from Cassandra source (`murmur3::tests`, `tools/generate_murmur3_vectors.java`); the sign-extension asymmetry is documented as intentional. |
| FC-3 | `CqlValue` cross-type `Ord` regresses (discriminant index or `total_cmp` changed) | Sorted structures keyed on `CqlValue` mis-order → wrong query results / index corruption | 9 | 2 | 6 | 108 | `total_cmp` for float/double/vector + fixed `discriminant_index`; covered by `cql_type::tests` ordering cases, but the **full** cross-type matrix is not exhaustively property-tested. |
| FC-4 | `parse_wkb` rejects valid-but-unsupported geometry as an error (only Point + single-ring Polygon; antimeridian deferred to P2-d) | Callers needing MultiPolygon / holes / antimeridian get `InvalidData`, not a result | 4 | 4 | 2 | 32 | **Designed fail-loud** (clear error messages, not silent NULL). Tracked as a feature gap, not a bug. |
| FC-5 | `TaskPool::current()` silently falls back to ambient `tokio::spawn` | Subsystem work lands on the default runtime instead of its tunable pool → contention (cf. the Raft-starvation class of bug) without a hard signal | 6 | 4 | 6 | 144 | **Documented but quiet.** Doc comment warns hot paths should prefer `runtime()`, but `current()` does not log/meter when it spawns on the ambient runtime — a degradation with no observable line. |
| FC-11 | **`TaskPool::spawn_blocking` had no admission bound** (PR 648 streaming audit). It submitted straight to tokio's blocking pool, whose queue has no capacity; every queued closure kept its owned payload (Raft snapshot bytes, write batches, partition lists) alive. | Under sustained load the blocking queue grows without limit — a memory leak with a queue in front of it, invisible until OOM. | 8 | 5 | 8 | 320 → 32 | **Fixed:** `spawn_blocking` is `async` and awaits an owned permit from a per-pool-name semaphore (process-wide registry, so ad-hoc `TaskPool::current("x")` values share one bound) before spawning; the permit drops with the closure, including on panic. Saturation/recovery edges are logged; `BlockingPoolStats` exposes in-flight/waiting/total waits. Tests: `task_pool::tests::at_most_capacity_blocking_jobs_are_admitted`, `pools_with_the_same_name_share_one_bound`, `a_panicking_job_releases_its_permit`, `capacity_override_parsing`, `capacity_resolution_order_and_rejection`. A job that blocks on its own pool would deadlock at capacity; that re-entry panics naming the pool (`a_job_that_reenters_its_own_pool_fails_loud_instead_of_deadlocking`). **Residual:** a waiting caller still holds its own closure (payload) while it waits — bounded by the caller's own concurrency, not by the pool; a cycle across two pools (A's job blocks on B, B's job blocks on A) is not detected; the 46 raw `tokio::task::spawn_blocking` calls are outside this bound (t_f954a92c). |
| FC-6 | New `#[non_exhaustive]` `Error` variant (or any `DataType` variant, now exhaustive) breaks downstream matches | Compile break (or worse, a wildcard arm silently swallows a new error) | 5 | 2 | 3 | 30 | `#[non_exhaustive]` is deliberate; downstream wildcard arms must be audited when variants are added. |
| FC-7 | Legacy `Error::is_backpressure()` still classifies older overloads by substring match | A reworded legacy error can lose overload classification | 6 | 3 | 7 | 126 → 36 | **Mitigated:** new storage hard-pressure errors use `Error::Overloaded { reason, table }`; consumers match the variant. `is_backpressure()` retains old strings for rolling upgrades and cross-crate errors, and CQL logs when this fallback is used. |
| FC-8 | `test-generators` proptest strategies cover only `CellValue`/keys, not `CqlValue`/`CqlType` | Downstream property tests can't exercise the full value space from the shared generators | 3 | 5 | 4 | 60 | Generators exist for cells + keys; a `CqlValue` strategy would let every consumer property-test round-trips. Roadmap Next. |

## Top risks to act on

1. **FC-5 (RPN 144)** — `TaskPool::current()` is a *silent* degradation: it
   spawns on the ambient runtime with no log/metric. Given Ferrosa's history of
   runtime-contention bugs (Raft heartbeat starvation), an un-instrumented
   fallback onto the wrong runtime is exactly the kind of "looks fine, runs hot"
   failure the fail-loud rule warns against. Add a one-shot `warn!` + a counter.
2. **FC-7 (RPN 36 residual)** — legacy string matching remains for older
   storage/cluster errors; new storage admission errors use the typed overload
   variant and CQL logs when this fallback matches.
3. **FC-3 (RPN 108)** — `CqlValue` total order underpins index/sort correctness;
   add a property test over the full cross-type matrix as a regression net.

## Detection assets

- `murmur3::tests` — Cassandra characterization vectors (bit-exact placement).
- `accord::tests` (28 tests) — HLC monotonicity, drift rejection, ballot roles,
  `TxnState` transitions.
- `cql_type::tests` / `schema::tests` / `geometry::tests` — type IDs, ordering,
  marshal-type validation, WKB round-trips and error paths.
- `key::tests` / `token::tests` / `cell::tests` — ring order, tie-breaking,
  cell-state predicates.

**Detection gaps:** no in-crate test forces the HLC clock-error path (FC-1), no
exhaustive `CqlValue` ordering property test (FC-3), and no observability on the
`TaskPool::current()` fallback (FC-5).

## T-022 type-name registry

| ID | Failure mode | Effect | Detection | Mitigation |
|----|--------------|--------|-----------|------------|
| COM-T022-01 | A scalar name is added to one front-end switch but not another (drift, FM-20) | Same column type parses in one path and errors or mis-marshals in another | `type_names_round_trip_every_scalar`, consumer-agreement tests in `ferrosa-cql` and `ferrosa-schema` | One registry in `cql_type::names`; every former switch delegates to it |
| COM-T022-02 | A new `CqlType` variant is omitted from the registry | Variant has no name or marshal class | Exhaustive `entry` match (compile error); `SCALAR_TYPES` length asserted in the round-trip test | No `_ =>` arm on `CqlType` in the registry |
| COM-T022-03 | Case-sensitivity mismatch between callers (`cql_to_marshal_type` is exact, parsers fold case) | `INT` marshals as pass-through text | `lookup_is_exact_and_ci_variant_folds_case` pins both behaviours | `scalar_from_name` exact, `scalar_from_name_ci` folded; callers keep prior behaviour (drift recorded, not fixed) |

## T-150 jsonb type threading

| ID | Failure mode | Effect | S | O | D | RPN | Mitigation |
|---|---|---|---|---|---|---|---|
| COM-T150-01 | Jsonb variant compares Equal across kinds or ignores D18 | ORDER BY, MIN, MAX and frozen equality wrong | 9 | 2 | 2 | 36 | Same-variant arm delegates to `JsonbValue::cmp`; the cross-variant arm lists `Jsonb` explicitly. Tests: `cqlvalue_cmp_jsonb_is_not_always_equal`, `cqlvalue_jsonb_ord_eq_hash_delegate_to_jsonb_value`. |
| COM-T150-02 | Unknown quoted custom class accepted as a type | A schema silently means something else | 7 | 2 | 2 | 28 | `custom_class_type` resolves only the D20 class; anything else is `UnknownCustomClass`. Test: `type_names_jsonb_and_poc_alias`. |
| COM-T150-03 | set/map-key/vector of jsonb constructed | Needs a jsonb order in key bytes (D3) | 8 | 2 | 2 | 32 | `check_jsonb_nesting` is exhaustive and recursive. Test: `nesting_rules_d21`. |

## Shared cell payload allocation

Small decoder payloads use bounded inline storage inside their shared owner,
avoiding the separate Vec allocation that raised SSTable scan allocation counts
to 6.25 per row. Every adopted vector retains its original storage, including small and empty
over-reserved vectors.
`cell_bytes::tests` cover alias isolation, unique scratch reuse, boundary growth,
empty retained capacity, and byte-identical sequence serialization;
`sstable_read_alloc` retains the existing five-allocation-per-row gate. Heap
accounting charges the whole owner plus separate vector capacity conservatively.

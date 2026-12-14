---
crate: ferrosa-common
doc: roadmap
last_updated: 2026-12-14
---

# ferrosa-common — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), in-code markers, and the
dependency/usage review. The crate has **no `TODO`/`FIXME`/`unimplemented!`
markers in source** — the items below come from real gaps found while reading
the code, not from leftover tags.

## Done (recent)

- **Structured mutation ids (decision D8, 2026-12-13).** `mutation_id`
  replaces the four UUIDv4 mint sites (storage `Mutation::new` and
  `append_single_row`, cluster CDC events and `encode_single_row_mutation`),
  so the v2 commit log stores ids in a few bytes (FMEA FC-12).
- **Read-scope quiescence (2026-12-14).** `read_scope::quiesce` waits out
  every inline reader that might have seen state a writer just unpublished
  (per-thread slot, one store at scope entry and exit). ferrosa-sstable uses it
  to unlock cold mapped index pages without an inline read faulting (FMEA
  FC-13). Next: measure the scope-entry cost on the lab hosts (x86 `xchg`)
  against the inline-read microbench.

## Now (highest value)

- **Make the HLC clock read fail-safe (FMEA FC-1).** `wall_clock_ns()` calls
  `.expect("system clock before Unix epoch")` on the Accord hot path; a clock
  step before the epoch panics the thread inside `now()`/`merge()`. Either
  saturate the duration to `0` (with a one-shot warning) or thread a typed clock
  error out of `now()`. No node should crash because NTP moved the wall clock.
- **Instrument `TaskPool::current()` (FMEA FC-5).** The ambient-runtime fallback
  is undocumented at runtime: emit a one-shot `warn!` and a counter the first
  time a named pool spawns on `tokio::spawn` instead of its dedicated runtime, so
  the "wrong runtime" degradation is observable (consistent with the fail-loud
  rule and the Raft-starvation history).

## Next

- **Export blocking-pool admission counters (FMEA FC-11 residual).**
  `blocking_pool_stats()` returns per-pool capacity / in-flight / waiting /
  total waits, but no Prometheus exporter reads it yet; the binary's metrics
  endpoint should publish them as gauges and a counter.

- **Property-test `CqlValue` total order (FMEA FC-3).** Add a proptest that the
  cross-type `Ord` (discriminant index + `total_cmp`) is a true total order
  across the full variant space — index and sort correctness depend on it.
- **Extend `test-generators` to `CqlValue`/`CqlType` (FMEA FC-8).** Today the
  shared proptest strategies cover only `CellValue` and keys; a `CqlValue`
  strategy would let every downstream crate property-test value round-trips from
  one place.

## Later

- **Broaden geometry support (FMEA FC-4).** `parse_wkb`/`marshal_wkb` handle only
  Point and single-ring Polygon, and reject antimeridian-crossing polygons
  ("deferred to P2-d"). Add MultiPolygon / interior rings / antimeridian handling
  when a consumer needs them — the current behavior is a documented fail-loud
  limitation, not a bug.
- **Audit `#[non_exhaustive]` downstream matches (FMEA FC-6).** When new
  `Error` variants are added, sweep downstream wildcard arms so a new
  error isn't silently swallowed by a catch-all. (`DataType` is exhaustive
  since T-020, so the compiler does this for it.)

## Non-goals

- Wire-format CQL encode/decode — lives in `ferrosa-cql` / `ferrosa-row-bridge`.
- Any dependency on another Ferrosa crate — this crate is the leaf by design;
  taking an upward dependency would re-introduce the cycle the type moves
  (`CqlType`/`CqlValue`, `TableSchema`) were made to break.
- Consensus orchestration, storage layout, transport — only the shared *types*
  for them live here.

## jsonb (T-150)

Done: type threading. Remaining: T-154a: refuse jsonb in key positions at DDL; T-161a: PG OID 3802.

## Shared cell payloads

Done: small decoded payloads share a bounded inline owner; all adopted vectors and
unique decoding scratch retain ownership and capacity. The existing SSTable
allocation gate remains unchanged.

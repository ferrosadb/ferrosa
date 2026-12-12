---
crate: ferrosa
status: implemented
last_updated: 2026-10-11
executive_summary: >
  The top-level binary and composition root. It constructs one StorageEngine,
  one Schema, one ModeController, one PeerManager, and one CdcBus, then wires
  every query front-end (CQL, Postgres, Arrow Flight, graph HTTP+Bolt, SPARQL)
  and the web console onto them in a fixed startup order. It owns no domain
  logic of its own — its responsibility is wiring, configuration resolution,
  port binding, and process lifecycle. Nothing depends on this crate.
---

# ferrosa — Architecture Overview

## Purpose & boundary

`ferrosa` is the `[[bin]]` target that becomes the running database. Its
boundary is deliberately thin: it imports the subsystem crates and **composes**
them. The hard correctness work — storage, schema, consensus, transport, query
execution — lives in those crates. This crate decides *what order* they come up
in, *which* shared instances they share, *what config* they read, and *how* they
drain on shutdown.

It is the single place in the workspace where all front-ends meet, so it is also
the only natural home for cross-cutting wiring: the `CdcBus` that feeds both CQL
`SUBSCRIBE` and Arrow Flight, the `SessionCore` shared by the CQL router and the
Flight service, and the per-subsystem tokio runtimes that keep Raft heartbeats
off the bulk-write path.

## Module map

| Module | Responsibility |
|--------|----------------|
| `main.rs` (~2.8k LoC) | The full startup sequence + the maintenance loop + graceful shutdown; pure config/host_id helpers are unit-tested here |
| `runtime.rs` | `RuntimeManager` — dedicated `raft` / `data` / `cql` / `background` tokio runtimes, sized by `RuntimeConfig` (`[runtime]` TOML or `FERROSA_*` env; malformed values refused at startup) |
| `repair_wiring.rs` | `BinaryRepairContext`, `build_repair_executor` — binds self-heal + anti-entropy repair to the live ring/peer manager |
| `cql_broadcast.rs` | `parse_cql_broadcast` — externally-advertised CQL address for `system.local` |
| `web/` | Axum console: `api`, `auth`, `debug`, `observability`, `readiness`, `snapshots`, `static_files`, `ws` |

## Composition model

```
                 ┌──────────── Arc<StorageEngine> ────────────┐
 CdcBus ───────► │  (write-behind cache + S3 + commit log)    │
                 └───────────────┬────────────────────────────┘
                                 │ shared Arc
   Arc<Schema> ──────────────────┼───────────────► virtual tables, DDL
   Arc<ModeController> ──────────┤
   Arc<PeerManager> ─────────────┤
                                 ▼
                       ferrosa-session::SessionCore
                                 │
        ┌────────────┬───────────┼───────────┬────────────┐
       CQL        Postgres     Flight       Graph        SPARQL
      :9042        :5432       :8815      :7474/:7687     :8080
```

A single `Arc` of each core service is cloned into every consumer. There is
exactly one engine, one schema, one cluster brain, one peer map, and one HLC per
process — which is what makes cross-front-end reads consistent and DDL
replication uniform.

## Key invariants

1. **Strict startup ordering.** The engine must exist before schema restore;
   schema (system tables + user tables + indexes/UDTs/UDFs) must be registered
   before commit-log mutations are replayed; the `PeerManager` must exist before
   the self-heal cluster view (which reads live membership) and before
   `SessionCore` (so LWT routes over real peers). Re-ordering silently breaks
   recovery (e.g. "table not registered" during Raft replay).
   **Reachability is decoupled from object-store health (2026-10-10).** The
   internode listener binds *before* the boot-time object-store work (CAS probe,
   pending-upload replay, cold-start S3 bootstrap) so a restarting node is on the
   internode lane in bounded time. Correctness is preserved by the `ModeController`
   **boot-state consensus gate**: `transition_to_cluster` refuses to start Raft
   until `mark_boot_state_loaded` opens the gate, and re-drives the deferred
   transition afterwards. So *consensus* still starts only after the object-store
   work completes — the exact ordering the old "block the listener" approach
   enforced — while *the node being reachable* no longer depends on it.
2. **Single CdcBus, attached pre-listener.** The change bus is attached to the
   commit log in step 4, before any front-end binds, so no early write is missed
   by `SUBSCRIBE`/Flight consumers.
3. **Config precedence is TOML → env → default, everywhere.** All resolvers
   (`config_val`, `apply_internode_toml_overrides`, `resolve_graph_enabled`,
   `resolve_auth_enabled_toml`) honor this order; BUG-006 was TOML being ignored
   for internode/graph/auth. `[internode].broadcast` updates the resolved socket
   and preserves the exact configured host/port in `NetConfig::internode_broadcast`
   so the internode handshake does not lose a peer's distinct listening port.
   The jemalloc decay windows (`[memory] jemalloc_dirty_decay_ms` /
   `jemalloc_muzzy_decay_ms`) follow the same bridge and are applied to every
   arena right after `validate_performance_tunables`.
4. **Auth is driven from one switch.** `FERROSA_AUTH_ENABLED` (or
   `[cql].auth_enabled`) is the source of truth; `resolve_auth_disabled` derives
   the CQL/web/graph/Bolt `auth_disabled` flag. `FERROSA_AUTH_DISABLED` is a
   deprecated override that logs a warning. The PostgreSQL front-end does not
   consult the flag: it authenticates from the role registry, so with auth off
   (no seeded or replayed roles) it stays bound and refuses every login by name
   with the keys that fix it, and says the same once at startup (ADR-024).
5. **Graceful shutdown flushes before exit.** `SIGTERM` (container stop) and
   `SIGINT` both trigger a 30 s drain that flushes memtables and persists schema
   — skipping it is 100 % data loss on restart.

## Configuration resolution

`config_val` / `config_val_opt` implement the TOML→env→default ladder and are
the most-tested code here. `host_id` resolution is a pure state machine
(`classify_host_id_state` → `HostIdResolution`) so a corrupt/empty/missing id
file produces an actionable log line instead of a silent identity change
(BUG-008). Internode, graph-enabled, and auth-enabled each have a dedicated
TOML-aware resolver (BUG-006).

The binary resolves `[web].bind` and `[graph].bind` through that same ladder.
Their built-in defaults are loopback-only (`127.0.0.1:9090` and
`127.0.0.1:7474`). Bolt derives its host from the resolved graph HTTP bind and
uses `[graph].bolt_port` / `FERROSA_BOLT_PORT` for its port, defaulting to
`127.0.0.1:7687` when neither source is configured.

## Lifecycle

Boot wires everything (see [data-flow.md](data-flow.md)); a background
maintenance loop on the `background` runtime (`maintenance.rs`) handles periodic
+ urgent flush, compaction polling, commit-log GC, and schema persistence (local
+ S3). It runs under `supervisor.rs`: flush attempts and the loop are restarted
within a restart intensity, a hung flush is reported as a stall, an impaired task
holds `/readyz` at 503, and past the intensity the process syncs the commit log
and aborts (FMEA FE-9). Shutdown
drains cluster tasks → internode → memtables → schema in a 30 s timeout window.

## Error reporting (Sentry)

`sentry_reporting.rs` installs the Sentry layer only when `FERROSA_SENTRY_DSN`
is a usable `https://` DSN; without one there is no layer at all. When
installed, the layer sits behind a per-layer WARN filter, so INFO and DEBUG
callsites are disabled for it and no request path calls into Sentry: ERROR
becomes an event, WARN a breadcrumb, and spans never become Sentry spans
(`span_filter` refuses all). Before this, the default span filter turned the
storage engine's per-read INFO span into a Sentry transaction on every read,
with or without a DSN (4.5% of node CPU at saturation, lab 2026-12-12).

## Position in the dependency graph

**Root.** Depends on `ferrosa-cdc`, `ferrosa-cluster`, `ferrosa-common`,
`ferrosa-cql`, `ferrosa-flight` (feature `flight`), `ferrosa-graph`,
`ferrosa-net`, `ferrosa-postgres`, `ferrosa-schema`, `ferrosa-session`,
`ferrosa-sparql`, `ferrosa-storage`, `ferrosa-udf`. Depended on by nothing — it
is the binary. See the [root crate index](../../specs/crates.md) for the full
graph.

### Pump wiring acceptance (T-045)

The CQL wiring acceptance test writes compressed and plain tables through a real client/server, includes a row larger than a pump segment, flushes and compacts, tears down the first runtime, and verifies all rows through a reopened engine and fresh server.

### Compaction operator API

`POST /api/compaction/stop` uses the existing authenticated admin/operator routes.
JSON `{}` selects current tasks on this node; `{"keyspace":"ks","table":"t"}`
selects one registered table. Partial/empty scope, unknown fields, malformed JSON
and query parameters return 400; unknown tables return 404; bodies above 4 KiB
return 413. HTTP 202 returns `status: cancellation_requested`, `node_id`, echoed
`keyspace`/`table`, `matched_tasks` and `already_cancelled_tasks`. This is a request
acknowledgement: committed replacements continue, and future scheduling remains
active. `ferrosa-ctl compaction stop` calls this endpoint.

PostgreSQL is registered as starting before the web readiness endpoint is
exposed. It becomes up only after its background TCP bind succeeds; pending or
failed binds keep readiness false. This closes the startup window where an
empty listener-status map could briefly make an occupied-port node look ready.

SPARQL startup retains the controller’s shared write-path source. It does not freeze a standalone DirectWritePath before pairing. Subsequent operations observe the current deployment authority.

Directory-lock ownership explicitly unlocks on `DirLock` drop before closing its
file. A duplicated or transiently fork-inherited descriptor cannot prolong a
released owner's lock. Process-lifetime node locks remain retained until exit.
A deterministic duplicate-descriptor regression covers immediate reacquisition
and verifies that closing the old duplicate cannot release the new owner's lock.

The shutdown-log regression queues all 20,000 lines behind one initial writer
pause. It retains the 30-second production drain deadline and exact line/ordering
assertions, avoiding accumulated scheduler rounding from per-line test sleeps.
The hidden delay environment variable applies once before the first log write.

## Seeded maintenance dispersion

Server startup attaches a host-ID-derived immutable policy after new/replay/
restore construction. Soft per-table flush thresholds and routine background
phases use reproducible offsets, controlled by
`FERROSA_MAINTENANCE_JITTER_PERCENT` (default 10, zero disables) and optional
`FERROSA_MAINTENANCE_JITTER_SEED`. Existing engine config literals are unchanged.
Per-row scheduling uses only a precomputed atomic threshold. Hard memory/WAL
pressure and explicit durability operations bypass offsets; routine intervals
skip missed ticks. Offset arithmetic and pressure bypass have focused tests;
throughput, p99, backlog and memory effects require matched load validation.

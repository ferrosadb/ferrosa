# ferrosa-ctl

> The operator CLI + ratatui TUI for a Ferrosa node: live observability over
> CQL, cluster lifecycle over the web admin API, and offline SSTable / Raft-log
> recovery straight against the data directory.

## What this crate is

`ferrosa-ctl` is the **single binary** (`[[bin]] name = "ferrosa-ctl"`) operators
use to inspect and administer a Ferrosa node. It is a leaf in the dependency
graph — nothing depends on it. It talks to a node through three distinct
channels, and several subcommands operate with **no live node at all** (offline
recovery against a stopped node's files):

1. **CQL native protocol (`--host`, default `127.0.0.1:9042`)** — read-only
   `SELECT`s against the `system_observability.*` and `system.peers` virtual
   tables, plus `ALTER ROLE` for `auth set-password`.
2. **Web admin HTTP API (`--web-port`, default `9090`)** — cluster membership,
   ring, repair, snapshot/restore, learner lifecycle, leader transfer.
3. **Offline filesystem / sled / S3** — SSTable corruption triage & salvage and
   Raft-log inspect/truncate/reset, run against a **stopped** node's data dir.

## Authentication

One set of credentials covers every command that talks to a node: the CQL
commands authenticate with SASL PLAIN and the web admin API calls send HTTP
basic auth. Resolved once per invocation (`src/credentials.rs`):

| What | Source, highest precedence first |
|------|----------------------------------|
| User | `--username ROLE`, else `FERROSA_CTL_USERNAME`. Neither: anonymous (auth-disabled nodes). |
| Password | `--password-stdin` (one line, max 4096 bytes), else `FERROSA_CTL_PASSWORD`, else a no-echo prompt. |

`--username` and `--password-stdin` are global: they go before or after the
subcommand. A password given with no user (`--password-stdin` or
`FERROSA_CTL_PASSWORD` set, no `--username`/`FERROSA_CTL_USERNAME`) is refused,
not ignored. `auth set-password` keeps its own `--admin-user` /
`--admin-password-env`, and `sstable reingest` its `--user` / `--password-env`.

```bash
FERROSA_CTL_USERNAME=ferrosa_admin FERROSA_CTL_PASSWORD=... \
  ferrosa-ctl --host 127.0.0.1:19042 --web-port 19090 repair --keyspace ks --table t
```

Before 2026-11-06 only `compaction stop` and `schema check` sent credentials;
every other command failed against an auth-enabled node (`bad credentials` over
CQL, `401 missing Authorization header` over HTTP).

## What's implemented

### Observability (CQL, read-only)

| Subcommand | What it does |
|------------|--------------|
| `status` | Node up + active-connection count (`system_observability.connections`). |
| `connections [--sort <col>]` | Active CQL connections; optional client-side sort. |
| `queries [--long-running]` | Running queries (`active_queries`); `--long-running` sorts by `elapsed_ms` desc. |
| `storage` | Storage engine stats (`storage_stats`). |
| `topology` | Ring topology from `system.peers`. |
| `peers` | Peer node list from `system.peers`. |
| `monitor [--panel <name>]` | ratatui TUI dashboard (Connections / Queries / Storage), 2 s refresh. |

### Auth (CQL)

- `auth set-password [--user --admin-user --admin-password-env --ssl --force --no-confirm]`
  — reads the new password with no echo, connects as the admin role (env →
  seed-default → prompt fallback), issues `ALTER ROLE "<u>" WITH PASSWORD = '…'`.
  Identifier/literal escaping is applied; the **server** hashes the cleartext.
  `--ssl` is rejected (TLS not yet supported by `CqlClient`).

### Cluster lifecycle (web admin HTTP API, port 9090)

| Subcommand | Endpoint |
|------------|----------|
| `add-node <host_id>` | `POST /api/cluster/add-node` |
| `decommission [host_id]` | `POST /api/cluster/decommission` |
| `ring` | `GET /api/cluster/ring` |
| `rebalance` | `POST /api/cluster/rebalance` |
| `repair --keyspace --table [--rf 3]` | `POST /api/cluster/repair?…` |
| `raft transfer-leader --to <host_id>` | `POST /api/cluster/raft/transfer-leader` |
| `cluster add-learner <host_id> <addr> [--owns-tokens]` | `POST /api/cluster/add-learner` |
| `cluster promote-to-voter <host_id>` | `POST /api/cluster/promote-to-voter` |
| `cluster demote-to-learner <host_id>` | `POST /api/cluster/demote-to-learner` |
| `snapshot create\|list\|delete` | `…/api/snapshots[…]` |
| `restore <name> [--point-in-time --force]` | `POST /api/restore` |
| `index rebuild --keyspace --table --index` | `POST /api/index/rebuild?…` |

`index rebuild` prints `N of M SSTables, F failed` (plus the count compacted
away with metadata left behind) and **exits non-zero when the rebuild did not
complete**, naming the failed SSTables; the index then stays stale and refuses
reads. The node must report `sstables_vanished` and `sstables_failed`; a
response without them is refused rather than read as zero failures.

Several of these (`raft transfer-leader` and the three `cluster`
learner-lifecycle commands) call endpoints that are **not yet served by the
node**; they surface the upstream `404`/`501` with a spec pointer rather than
faking success. `snapshot` and `restore` are served: a restore is recorded
(`202`) and applied at the node's next start. Their request bodies use the
server's field names (`restore` sends `snapshot`, not `snapshot_name`; CTL-14),
checked against a capture server in `commands/web_auth_tests.rs`.

Response bodies are never buffered whole and have no size cap
(`src/commands/body.rs`). A success body is copied to stdout as it arrives.
JSON the tool reads (the membership snapshot for `schema check`, the rebuild
report) is parsed while it downloads, keeping only the fields it needs.
`ring` prints each entry as it parses. An error body is quoted from its JSON
`error` field, or else streamed to stderr under a `--- … response body ---`
marker. A truncated body fails the command; it is never shown as a short or
empty result.

### Offline Raft recovery (sled, node must be stopped)

- `raft reset --data-dir [--dry-run]` — atomically replaces the raft dir so the
  node rejoins as a fresh learner (does **not** open sled, so no lock contention).
- `raft log-inspect --data-dir [--json]` — decodes every persisted log entry,
  reports readable/unreadable split + vote/committed/purge markers.
- `raft log-truncate --data-dir --from <idx> [--dry-run] [--yes]` — destructive;
  drops entries `>= --from`, clamps committed. `--from` is mandatory; mutation
  requires `--yes`.
- `cluster bootstrap-dc --dc --seeds` — Sprint-6 scaffolding: derives and prints
  the per-DC `RaftGroupId`; the live wire-up is deferred (Sprint 7).

### Offline SSTable triage & recovery (filesystem / live CQL / S3)

All verdicts delegate to the engine's own `StorageEngine::smoke_test_generation`
so ctl can never disagree with what the node decides at boot.

- `sstable scan <dir> [--include-quarantine --json]` — classify every generation OK/CORRUPT.
- `sstable inspect <dir> <gen> [--json]` — deep per-generation report + corruption-class hint.
- `sstable quarantine <dir> [--apply --json]` — move CORRUPT live gens into `quarantine/` (dry-run default; node stopped to apply; files moved, never deleted).
- `sstable salvage <dir> [--include-quarantine --json]` — measure recoverable-row yield (pure read).
- `sstable find <dir> <hex> [--include-quarantine --json]` — every row whose partition key, clustering or a cell value contains a byte pattern (a UUID pastes as is), each cell rendered with the column name and type from that generation's own header plus its timestamps, so a correctly written value can be told from bytes taken from a neighbouring field. Pure read that streams rows, not partitions (at most one decoded row in flight; a wide partition is never materialized), and tests each row by borrow before rendering anything. Each match is written the moment it is found, as JSON Lines with `--json` (one `row` or `unreadable` event per line, then a `summary` line), so a tenant-wide pattern holds nothing in memory. A generation that cannot be read to the end is reported in the same stream, after the rows decoded before the failure, and the search carries on; an output failure stops the search with an error. Opening a generation fails loud on an unreadable `Filter.db`/`Statistics.db`/`CompressionInfo.db` instead of substituting an empty buffer. Built for t_78c7f689.
- `sstable reingest <dir> [--user --password-env --apply --include-quarantine --limit]` — salvage CORRUPT gens and re-insert through the **live** write path (`--host`), preserving original timestamps; dry-run default. Streams: salvage runs on a blocking task feeding a bounded 256-row channel to the inserter. Reports skipped rows by reason, dropped cells, server rejections (first 20 shown), and fails after the run if any corrupt generation could not be opened or salvaged.
- `sstable s3-clean <dir> [--apply]` — delete CORRUPT generations' objects from the object store so a cold restart can't re-download them; dry-run default. The listing streams straight into `delete_stream`; no key list is held.
- `sstable mark-evicted --data-dir <dir> --log <node.log> [--tail-mb N --apply --assume-stopped]` — write eviction markers for generations an older ferrosa evicted without recording it (evidence: the node log's `evicted uploaded local SSTable from cache` lines), so the next start restores them from S3. Replaces the unsupported `scripts/recover-evicted-sstables.py`. Dry-run default, reports per table; refuses a data dir whose node holds the sled lock under `<dir>/raft` (even for a dry run); `--apply` also refuses a dir with no lock to probe unless `--assume-stopped`; skips generations that are local, already marked or whose table is gone, and never overwrites a marker. Markers carry `source = ferrosa-ctl sstable mark-evicted`, `trigger = recovered`.

### Commit-log set-aside recovery (filesystem only)

- `commitlog set-aside <data-dir> [--apply --json]` — startup replay with no table
  schema writes overflow mutations to `<data-dir>/commitlog-unreplayed/*.unreplayed`;
  those rows are durable but invisible to reads and `/readyz` reports the node as
  not ready (`waiting_for: "set_aside_mutations"`). Without `--apply` it reports
  file, mutation and per-table counts (pure read; an unreadable file is named
  with its byte offset). With `--apply`, **node stopped**, it applies every frame
  whose table schema is in the data dir's local schema, flushes those tables to
  SSTables, and rewrites each file without the applied frames (removing it when
  empty). It exits non-zero while anything stays set aside. The node's own commit
  log is never touched (the engine runs over a scratch commit log). A node
  normally does this itself at startup once the schema is known; the flushed
  SSTables reach S3 through the node's sync after it restarts.

## Dependencies

**Calls** (ferrosa crates this depends on): ferrosa-cluster, ferrosa-common,
ferrosa-cql, ferrosa-schema, ferrosa-session, ferrosa-sstable, ferrosa-storage,
ferrosa-udf.

Runtime dependencies are `ferrosa-cluster`, `ferrosa-common`, `ferrosa-cql`,
`ferrosa-sstable`, `ferrosa-storage`. `ferrosa-schema`, `ferrosa-session`, and
`ferrosa-udf` are **dev-dependencies** used by the integration test harness.
External: `clap`, `tokio`, `reqwest` (rustls), `ratatui`, `crossterm`,
`tabled`, `object_store` (aws), `rpassword`, `sled`, `serde`/`serde_json`.

**Called by**: NONE — it is a CLI binary, the leaf of the dependency graph.

## Tests

178 test functions across the crate: argument parsing (`src/main.rs`, 46),
command formatting / URL+body construction / offline raft (`src/commands.rs`,
70), TUI state machine & rendering helpers (`src/tui.rs`, 12), password flow
(`src/auth.rs`, 17), SSTable triage (`src/commands/sstable.rs`, 22), and a CQL
virtual-table integration suite (`tests/integration.rs`, 11).

## Specs

- [Architecture overview](specs/overview.md) — channels, module map, data flow
- [FMEA / known issues](specs/fmea.md) — failure modes + real gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later

### Stop current compactions

`ferrosa-ctl compaction stop` requests cancellation of every currently registered
compaction on the selected node. Add `--keyspace KS --table TABLE` to target one
table. Both scope flags are required together. `--host IP:CQL_PORT` selects the
node and `--web-port` selects its admin port (default 9090).

For authenticated nodes, add `--username ROLE` (see [Authentication](#authentication)); the CLI prompts for its password.
Use `--password-stdin` to read one password line from stdin instead. The server
requires its existing admin/operator grant (or superuser), unless auth is disabled.

The command sends JSON to `POST /api/compaction/stop` and requires HTTP 202 with
`status: cancellation_requested`, the echoed scope, and task counts. Exit zero
means the request was accepted. Cancellation completes asynchronously; committed
replacements finish normally, and future compaction scheduling remains enabled.
An idle node is a successful zero-task request. Errors, malformed replies and
scope mismatches return a nonzero exit status.

### Cell payload boundary

SSTable restore borrows immutable cell payloads for validation and explicitly
creates owned vectors for the existing CQL restore request values.

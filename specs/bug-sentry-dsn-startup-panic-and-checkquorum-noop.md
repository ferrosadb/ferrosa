# Startup panics when a Sentry DSN is set; CheckQuorum never steps a leader down

- Status: fixed on `bug/sentry-no-crypto-provider-and-checkquorum`, PR #694. Not yet
  on `main` (`369e54789`, v0.38.4) or nightly `v2026.12.01.0056`
- Seen on: Fly app `maas-dev-v2-control` (3 nodes, lax), 2026-11-29 and 2026-12-01
- Running version (healthy): `v2026.11.28.0815` (0.37.7-nightly), image digest `sha256:3b9adb36421d…`
- Broken versions: every build containing `32179a99c`, first in `v2026.11.28.0935`;
  reproduced on `v2026.11.29.0043` (node1, 2026-11-29) and `v2026.12.01.0056` (node2, 2026-12-01)

Two independent defects. The first is a hard startup crash. The second turned the
crash of one node into a cluster that reported a leader but could not commit anything.

## Defect 1: `sentry::init` panics because no rustls crypto provider is installed

### What was seen

node2 updated to `v2026.12.01.0056` and exited within 2 s of every start, and Fly
stopped it after its restart budget:

```
exit_code=101, oom_killed=false, requested_stop=false
thread 'main' panicked at reqwest-0.13.4/src/async_impl/client.rs:2484:5:
No rustls crypto provider is configured. When using the `rustls-no-provider` feature
you must install a crypto provider before building a Client.
```

On 2026-11-29 the nightly roll did the same to node1 with `v2026.11.29.0043`: it never
reached `/readyz` within 300 s. The rollback `fly machine update` put the old image back
but left the crashed machine `stopped`. Fly's logs for that window have since expired.
The signature (new image, never ready, machine stopped with no `start` event) matches,
and the 2026-12-01 run reproduced it on demand.

### Root cause

`32179a99c` ("one crypto provider") switched `ferrosa/Cargo.toml`'s sentry dependency to
`rustls-no-provider`. The comment says the provider comes from "the one ferrosa-net
installs". Nothing installs one process-wide:

- `ferrosa-net/src/tls.rs` and `ferrosa-cql/src/server.rs` build
  `rustls::crypto::ring::default_provider()` and pass it explicitly to their own configs.
- No call to `CryptoProvider::install_default` exists in the workspace.

`ferrosa/src/main.rs` calls `sentry_reporting::start()` early (line 2110). With a DSN
set, `sentry::init` builds a reqwest `Client`, which needs the process default provider,
and panics. Nodes without `FERROSA_SENTRY_DSN` never build that client. That is why
local and CI clusters stay green and only a deployment with Sentry configured dies.

### Repro

1. Build any binary at or after `32179a99c`.
2. Start a single node with `FERROSA_SENTRY_DSN=https://k@example.invalid/1`.
3. Expected: the node starts. Actual: a panic at `reqwest … client.rs:2484`, exit 101.

### Fix (`e092d1af`)

`ferrosa/src/main.rs` calls `install_crypto_provider()` as its first statement, before
`startup_panic_hook`, before sentry, before any listener: it installs
`rustls::crypto::ring::default_provider()` and panics on `Err`, which means a different
provider was installed first and the process would otherwise run on the wrong one.

`rustls` is now a real dependency of the binary with the `ring` feature. It was only a
dev-dependency, so nothing in the binary's build graph had a say in the provider; now
removing ring is a compile error in `install_crypto_provider` instead of a runtime panic
on whichever deployment happens to set a DSN.

Two tests, both red before the fix:

- `ferrosa/tests/sentry_dsn_startup_process.rs` starts the real binary with
  `FERROSA_SENTRY_DSN=https://k@example.invalid/1` and waits for `/readyz`. Before the
  fix it dies at `client.rs:2484` exactly as in production; after, ready in ~0.2 s.
  This is the process test the fix direction asked for.
- `sentry_builds_its_http_client` builds a Sentry client from a DSN in-process, so the
  guard no longer depends on a compiled binary being spawned.

## Defect 2: CheckQuorum logs "stepping down" but the leader never steps down

### What was seen

While node1 was stopped, node3 was Raft leader for over 1,000 s and logged this about
every 450 ms:

```
WARN CheckQuorum: leader has lost quorum contact, stepping down (ADR-012, Ongaro §6.4)
  decision=NeverAcked { elapsed_since_election: 1047.5s, deadline: 4.5s }
  check_quorum_ratio=0.75 election_timeout_max_ms=6000
```

It stayed leader throughout:

- `/readyz` said "this node is raft leader but no quorum has acknowledged it recently";
- metrics showed `ferrosa_raft_is_leader 1`.

node2's pre-votes (`last_log T38839-…-20484`) were refused by node3 as `RejectStaleLog`.
The gateway's DDL (`CREATE TABLE IF NOT EXISTS control.vault_requests`) failed with
"Quorum, required: 2, alive: 1 … DDL proposal not agreed".

### Root cause

In the openraft fork (`ferrosadb/openraft@04d8455c`, also `origin/main`), the fork's
`RaftCore::handle_tick_check_quorum` calls `self.engine.leader_step_down()`. That is
upstream's "step down once a membership **without this node** is committed" routine. It
only re-evaluates the server state when `em.log_id() <= committed`, and a leader that is
still a voter evaluates back to Leader. The CheckQuorum branch is therefore a no-op that
logs a step-down that never happens.

A leader that has lost quorum keeps blocking elections (followers see a live lease and
refuse to vote), so the cluster cannot recover by itself.

### Fix

Fork commit `ferrosadb/openraft@6ff62ce5` (branch `fix/checkquorum-steps-down`, on top of
the pinned `04d8455c`) adds `Engine::check_quorum_step_down()`, which demotes at the
current term: it records the resignation in a `leader_resigned` flag so `is_leader()` is
false and `calc_server_state()` yields Follower with the vote untouched (bumping the term
would defeat PreVote), emits `QuitLeader` so the runtime drops `leader_data`, and makes
`handle_pre_vote_req`/`handle_vote_req` stop rejecting on behalf of a lease it has
surrendered. The flag clears when a greater vote replaces the current one.

Proof, both directions checked:

- `tests/tests/life_cycle/t90_check_quorum_steps_leader_down.rs` isolates both followers
  and requires the leader to become Follower with unchanged term and vote, then to grant
  a peer's pre-vote, then the cluster to elect a new leader once it heals. On the parent
  commit it fails with `Metrics{id:0, Leader, term:1 … since_last_ack:1953 ms}`; on
  `6ff62ce5` it passes.
- `Ferrosa/Topology/CheckQuorum.lean` states the four properties and also models the old
  path as `buggyTick = engine.leader_step_down` applied to a still-voting leader, proving
  that transition is the identity (`buggyTick_keeps_leadership`) and that the fix changes
  the incident's own state (`the_fix_changes_the_incident_state`).

`ferrosa` pins `6ff62ce5`; the full `ferrosa-cluster` suite (1,869 tests) is green on it.

## Open observation (not root-caused)

With node1 down, node2 and node3 could not form a working pair:

- node3's AppendEntries to node2 failed with `timeout: Raft lane timeout`;
- node2's raft lane metrics showed no writer stall (queue depth ≤ 2, nothing
  abandoned). This is not the `b676076bc` stalled-writer case.

With node2 down instead (2026-12-01 11:32Z), node1 and node3 held quorum without a
leader change. Bringing node1 back restored readiness on all three within about 60 s.

## Live recovery (2026-12-01)

1. Started node1 on its existing `v2026.11.28.0815` image at 11:24Z. All three nodes were
   `ready` by 11:26Z (term 38840, node3 leader).
2. Rolled node2 to `v2026.12.01.0056`. It hit Defect 1, was rolled back to
   `v2026.11.28.0815` and started. All three were ready again at 11:34Z.
3. The cluster stays on `v2026.11.28.0815` until Defect 1 is fixed. No data was deleted.
   The panic happens before the storage engine opens.

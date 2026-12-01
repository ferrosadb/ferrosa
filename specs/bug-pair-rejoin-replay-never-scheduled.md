# A pair secondary that rejoins is never replayed what it missed

- Status: fixed on `bug/sentry-no-crypto-provider-and-checkquorum`, PR #694
- Seen on: main, nightly Docker Smoke Test (Pair Mode), run `46566057516`, 2026-12-01 03:09Z
- Evidence: `docker-smoke-logs` artifact of that run (`node1.log`, `node2.log`)

The nightly's pair phase kills the primary, promotes the survivor, restarts the killed
node as a secondary, writes through the promoted primary, then switches back. It failed
with `switched node1 failover1 did not become visible in 30s (expected: during_failover)`
— after the switchover, the new primary served a key it had never received.

## Root cause

The rejoin catch-up was scheduled only inside `transition_to_pair`, which runs on the
side that RECONNECTS. On a rejoin that is the returning secondary — the node with nothing
to send. The evidence is the pair of logs from that minute:

- `node1.log`: `mode transition: -> pair role=secondary` at 03:08:32 — it re-paired and
  ran the catch-up schedule, against a primary that had no need of it.
- `node2.log`: `inbound peer connected` at 03:08:32 with no catch-up line at all — the
  primary, holding `failover1`, never scheduled a replay.

`failover1` was acknowledged by node2 while node1 was down and replayed from no log, so
node1 came back with its own two mutations and none of node2's. Phase 5's switchover then
handed the primary role to a node missing an acknowledged write, and the read found
nothing.

## Fix (`c4d0c015`)

The primary schedules the replay from the connection event itself
(`schedule_pair_catch_up_for_returning_peer`, called by the inbound peer handler), not
from a mode transition it never runs. `CatchUpGate::try_begin` makes the schedule
idempotent: a peer's connection arrives once per lane, and one replay per reconnection is
enough.

## Test

`a_reconnected_secondary_is_replayed_what_it_missed` drives the real seam
(`on_inbound_peer`) with the peer's write handler applying to its own storage, commits a
mutation to the primary while the peer has not seen it, then reconnects the peer. It fails
on the parent with "the primary never replayed what the reconnected secondary missed" and
passes with the fix.

`ferrosa-cluster`: 1,869 tests pass.

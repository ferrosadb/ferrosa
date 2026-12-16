---
crate: ferrosa-net
doc: roadmap
last_updated: 2026-12-16
---

# ferrosa-net — Roadmap

Sourced from the FMEA gaps ([fmea.md](fmea.md)), the in-code design notes, and
the dependency/usage review. There are no `TODO`/`FIXME` markers in `src/`, so
this roadmap is gap- and risk-driven rather than scraped from the code.

## Recently addressed

- **RPC hops on the replica path (2026-12-16, t_f19500d6).** The client counts
  reply bytes at its read loop instead of re-encoding each reply, and the
  server polls a `MutationForward` handler in its read loop and spawns only a
  handler still pending (NET-26). A data-lane request now skips the lane
  actor when the lane is connected, idle and has a free slot (NET-27).
  **Next:** measure grouped writes through the actor against direct writes;
  `MutationForward` to a group-capable peer still takes the actor path.
- **Send futures carried the dial path (2026-12-11, t_7cba4b23).** A future's
  size is its largest await point, so `PeerManager::send` (5032 B) and
  `ensure_peer` (3384 B) carried the peer dial and pool replacement inline,
  and so did every replica read and write future that awaits them, though a
  dial runs only on reconnect. Both cold paths are boxed: `send` 1760 B,
  `ensure_peer` 216 B (`send_future_stays_small` in `peer.rs`). **Next:**
  `send` is now mostly two by-value `Message`s (192 B each); the
  `async_trait` RPC handler boxes twice per inbound RPC.
- **Dead-client dispatch during reconnect (NET-11).** A dropped TCP connection
  now moves the lane to `Reconnecting` immediately, rejects new work
  transiently, and resumes `Connected` after a successful handshake. This is
  covered by the Fly/OpenRaft-style three-lane drop/reconnect regression in
  `pool.rs`.

## Now (highest value)

- **Exhaustive `MsgType` round-trip test** (FMEA NET-1). Today only the repair
  (`0x29..=0x2E`) and streaming (`0x36..=0x3A`) tags are pinned. Add a test that
  iterates *every* declared `MsgType` variant through `TryFrom<u8>` and back, so a
  newly-added discriminant cannot ship without a matching decoder arm. This is the
  cheapest fix for the crate's top failure mode (peers silently dropping frames).
- **Document the secure-internode deployment contract** (FMEA NET-8, NET-9).
  TLS and PSK are both off by default and there is no mutual TLS. Write the
  required `FERROSA_INTERNODE_TLS_CERT/KEY/CA` + `FERROSA_INTERNODE_REQUIRE_TLS` +
  `FERROSA_INTERNODE_PSK` configuration and surface it in the operator runbook so
  untrusted-network deployments don't silently run plaintext, anonymous mesh.

## Next

- **Answer "no handler registered" with an error reply (FMEA NET-5, NET-15).**
  `HandlerRegistry::dispatch` returns `None` both for a missing handler and for
  a handler that legitimately sends nothing, so the server cannot tell them
  apart and a request to an unregistered type still waits out its lane timeout.
  Distinguish the two and send `RpcErrorReply` for the missing-handler case.
- **Mutual TLS (client auth)** (FMEA NET-8). Both `build_tls_acceptor` and
  `build_tls_connector` use `with_no_client_auth`. Add an opt-in mTLS mode that
  verifies the peer certificate against the configured CA, so TLS authenticates
  *both* directions instead of only encrypting.
- **Track the handler-registration race to closure** (FMEA NET-5). The
  `rpc/handler.rs` test currently asserts the *bug* (a `RaftVote` arriving before
  registration is dropped). Once the `ferrosa-cluster` fix lands, flip the
  assertion to expect successful dispatch and remove the documented-bug comment.

## Later

- **Property-test frame and `Message` codec round-trips.** `proptest` is already a
  dev-dependency; add `decode(encode(m)) == m` coverage across the `Message` and
  `FrameHeader`/`TraceContext` space as a format-stability net independent of the
  integration tests.
- **Complete the Cap'n Proto v2 cutover.** Legacy bodies still ride inside a
  `LegacyPayload` envelope until peers negotiate the Cap'n Proto frame format.
  Once all peers negotiate v2, retire the legacy frame path behind a deprecation
  window.
- **Connection-pool observability pass.** Surface per-peer lane state
  (Connected/Reconnecting/Dormant) and stream-window saturation as first-class
  metrics/health-check fields, building on the existing `metrics` counters.

## Non-goals

- Raft/Accord/repair *semantics*, query planning, storage, and membership policy
  — those belong to `ferrosa-cluster` and above; this crate only frames,
  authenticates, prioritises, and delivers their messages.
- Cassandra internode wire compatibility — ferrosa intentionally runs its own
  internode protocol (CQL client compatibility is a separate concern).


### PostgreSQL table incarnation isolation (2026-10-26)

The canonical PostgreSQL MVCC Cap'n Proto payload carries `TableMetadata.id` as 16 UUID bytes on each row image and on the partition root (including relation-only metadata without row images). PostgreSQL readers reject missing/invalid UUIDs rather than infer an incarnation from the name. Existing fields retain their ordinals. This additive wire change requires coordinated PostgreSQL participant upgrades: old binaries ignore the new identity fields, and uncheckpointed legacy Accord metadata is not safely replayable without explicit provenance-aware migration.

## Now

- Validate scored full-text search end-to-end: engine, CQL projection, cluster merge, and memory RRF consumption.

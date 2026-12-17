---
crate: ferrosa-net
status: implemented
last_updated: 2026-10-03
executive_summary: >
  The internode transport for ferrosa: a custom framed TCP wire protocol with a
  44-byte header, a PSK-HMAC handshake, three priority lanes (Raft/Data/Bulk) per
  peer, and a cancel-safe actor-based connection pool with backoff/dormancy
  reconnect. Higher layers register typed RPC handlers; this crate moves bytes,
  authenticates peers, multiplexes by priority, propagates trace context, and
  keeps connections alive across peer IP churn. Near-leaf: depends only on
  ferrosa-common (for TaskPool).
---

# ferrosa-net — Architecture Overview

## Purpose & boundary

`ferrosa-net` is the **node-to-node transport substrate**. Its boundary is the
wire: it knows how to frame, authenticate, prioritise, and deliver `Message`s
between peers, and how to keep those connections alive — and nothing about Raft
semantics, query planning, storage, or cluster membership policy. Those live in
`ferrosa-cluster` and above, which plug in via the `HandlerRegistry` /
`RpcHandler` seam.

It is deliberately a **near-leaf**: its only in-workspace dependency is
`ferrosa-common`, from which it re-exports `task_pool::TaskPool`. (An internal
`ARCHITECTURE.md` reference doc states it has *no* `ferrosa-common` dependency;
that is wrong — see `Cargo.toml` and `src/task_pool.rs`.)

## Module map

| Module | Responsibility |
|--------|----------------|
| `codec` | Frame model: `FrameHeader` (44-byte), `Frame`, `Lane`, `MsgType`, `TraceContext`, `InternodeCodec` (tokio-util `Encoder`/`Decoder`), `WireFrameFormat` |
| `message` | `Message` enum + hand-rolled length-prefixed encode/decode for all `MsgType`s |
| `protocol` | Generated Cap'n Proto envelope (v2) + adapter types, capability/feature negotiation, `encode/decode_message_envelope`; the Accord consensus family (`AccordControlMessage`: applyV2/apply/preAccept/accept/commit/recover/read + replies) via `encode/decode_accord_envelope`; the PostgreSQL MVCC row-version family (`PgMvccRowChanges`/`PgMvccRowChange`/`PgMvccRow`/`PgMvccValue`) that `ferrosa-postgres`'s `row_change_codec` encodes the Accord write-set's before/after row images with; the forwarded Raft schema/membership family (`ForwardedRaftCommand` + its `Fwd*` children), which `ferrosa-cluster`'s `raft_forward_codec` encodes the `ClusterMembershipForward` body with under `CAP_RAFT_SCHEMA_CAPNP` |
| `accord_messages` | `AccordMessageType` discriminants (Accord payloads carried as opaque `Bytes`) |
| `handshake` | PSK-HMAC handshake (`initiate_handshake` / `accept_handshake`), `compute/verify_auth_token`, `HandshakePeer`; capability bits exchanged both ways (`CAP_RESULT_CURSOR_PAGE`, `CAP_PAIR_DISSOLVE`, `CAP_RAFT_SCHEMA_CAPNP`, `CAP_RAFT_SCHEMA_CHAR_WIDTH`, `CAP_PURGED_READ`, `CAP_RAFT_REPAIR_SNAPSHOT`, `CAP_ACCORD_DEADLINE`, `LOCAL_CAPABILITIES`) so a new message type is only sent to a peer that knows it. The former jsonb handshake capability bit (added for a jsonb DDL gate) was REMOVED with that gate — jsonb is a first-class data type, not a negotiated capability |
| `pool` | `PriorityPool`: 3 lanes per peer, connect/send/fire/shutdown, reconnect-host selection |
| `lane_actor` | Per-lane actor task, `LaneHandle`, `LaneCommand`, stream-window dispatch, reconnect/dormant driving |
| `lane_direct` | `DirectPath`: the stream window shared by a lane's actor and handles, and the data lane's direct send path (caller sends on the client itself; `RunToEnd` keeps a dropped request running) |
| `reconnect` | `LaneState`, backoff constants, `connect_with_retry_cancelable`, alive watcher, dormant counters |
| `rpc/server` | `RpcServer`: accept loop, acceptor handshake, dispatch (panic-catching `run_handler`; every request answered or failed via `ReplyRoute`), graceful drain, TLS acceptor |
| `rpc/client` | `RpcClient`: outbound connection, frame reader/writer loops, error-reply decoding, fails pending requests on close, bandwidth metrics |
| `rpc/write_batch` | `write_ready_frames`: the one writer both ends use. Encodes every frame already queued (at most `MAX_COALESCED_FRAMES` = 64, flushing early at `MAX_COALESCED_BYTES` = 64 KiB) and flushes once; never waits for a frame that is not queued |
| `bench_support` | Feature `bench-support` only: `CountedLane`, a data lane (real actor and RPC client) over an in-memory socket that counts writes, for `benches/lane_write_packing.rs` |
| `rpc/error_reply` | `RpcErrorReply` / `RemoteFailureKind`: the error-reply frame body (`FLAG_RPC_ERROR`), gated on `CAP_RPC_ERROR_REPLY` |
| `rpc/handler` | `HandlerRegistry` (`MsgType`→handler, dynamic), `RpcHandler` trait, `PingHandler` |
| `tls` | rustls (ring) `TlsAcceptor`/`TlsConnector` from PEM paths; `require_tls` enforcement |
| `stream_router` | Per-`request_id` dispatch for multi-message streaming RPCs; `is_registered` route-liveness predicate for callers' per-request state |
| `idle_timeout` | Producer-quiet watchdog for streaming consumers (heartbeats reset the deadline) |
| `peer` | Per-peer registry, liveness/heartbeat state |
| `skew` | Per-peer RTT + clock-skew tracking; feeds Accord `SkewMax` |
| `discovery` | `Discovery` trait + `SeedDiscovery` |
| `metrics` | Lane queue depth, in-flight RPCs, timeouts, dormant peers, bandwidth |
| `config` / `error` | `NetConfig` (env-driven), `NetError` (8-byte boxed `NetErrorKind`, so internode `Result`s return in registers), `bind_failure_diagnostic` |

## Wire frame layout

```
byte:  0      1      2      3      4..8        8..12      12..44
     ┌──────┬──────┬──────┬──────┬───────────┬──────────┬───────────────┐
     │ ver  │flags │ lane │ type │ stream_id │  length  │ trace_context │  body[length]
     └──────┴──────┴──────┴──────┴───────────┴──────────┴───────────────┘
       u8     u8     u8     u8      u32 BE      u32 BE       32 bytes
```

`HEADER_SIZE = 44`. `version` is `1` (Legacy) or `2` (Cap'n Proto envelope);
the codec is constructed per-connection with the negotiated `WireFrameFormat`
and rejects frames whose version does not match. `length` is bounded by
`max_frame_body_size` (default 256 MiB).

## Data flow (summary)

- **Connect**: `PriorityPool::connect` resolves the peer, builds a shared TLS
  connector, opens 3 `RpcClient`s (one per lane), each running its handshake,
  then spawns a `lane_actor` per lane. See [data-flow.md](data-flow.md).
- **Send**: a caller calls `pool.send(msg, lane)`; the `LaneHandle` reserves an
  mpsc slot (cancel-safe), the actor enforces the per-lane stream window and the
  process-wide Data-lane in-flight cap, then dispatches on the `RpcClient`.
  A dispatched request is a future the actor polls beside its mailbox
  (`StreamWindow`), not a task: a request crosses caller -> actor -> write
  loop, and its reply read loop -> actor -> caller (four hand-offs; six when
  each request had its own task and reported back through the mailbox). The
  actor stays the only owner of the window, health and connection state.
  Requests still in flight when the actor stops are finished on a task, and a
  panic in one request is answered as that request's error.
- **Receive**: `RpcServer` accepts, runs `accept_handshake`, then reads frames
  and routes each through `HandlerRegistry::dispatch`; streaming responses are
  fanned out by `StreamRouter` keyed on `request_id`.

## Key invariants

1. **No `Mutex` held across network `await`.** Lane state is owned exclusively by
   a single actor task; callers interact only via `LaneHandle` (mpsc). This is
   the crate's central cancel-safety guarantee (`lane_actor`).
2. **Frame version matches the negotiated format.** `InternodeCodec::decode`
   rejects a legacy frame on a Cap'n Proto connection and vice versa, rather than
   misparsing.
3. **`MsgType` byte tags must round-trip.** Every serialised discriminant must
   decode via `TryFrom<u8>`; a missing arm makes peers silently drop frames
   (regression-tested for the repair RPC tags `0x29..=0x2E`).
4. **Ordered streaming responses dispatch in wire order.** Chunk/heartbeat/done
   frames for one stream are processed in order; out-of-order dispatch trips the
   coordinator's contiguous-`seq` check (`MsgType::is_ordered_stream_response`).
5. **A dead client is never treated as connected.** The alive watcher transitions
   the lane to `Reconnecting` before starting backoff, so new RPCs fail
   transiently instead of being dispatched to a closed TCP writer; a successful
   handshake swaps the client back to `Connected`.
6. **Reconnect targets a re-resolvable hostname, not a frozen IP.** Lanes prefer
   the peer's advertised internode-broadcast hostname so a peer that restarts on
   a new container IP is reconnected (P3 fix in `pool::pick_reconnect_host`).
8. **Frames ready together share one socket write, and none waits.** The
   client write loop and the server response writer encode the frames already
   queued and flush once (`rpc/write_batch`). The batch ends when the queue is
   empty, so a lone frame is written at once; there is no timer. Order and
   bytes are those of per-frame sends. A stalled socket still blocks the
   writer after one batch, so the bounded channel behind it fills and applies
   backpressure. A failed request write closes the client connection, which
   fails the requests pending on it at once instead of at their lane timeouts.
   It holds through the lane actor: the actor hands queued requests to the
   writer before the writer runs (lane-actor tests
   `data_lane_requests_queued_together_share_a_socket_write` and
   `a_lone_data_lane_request_is_written_at_once`; bench
   `benches/lane_write_packing.rs`, 0.245 writes/frame at 8 senders, 0.164 at
   64).
9. **A frame that arrives alone costs one socket read; frames that arrive
   together share reads.** `InternodeCodec::decode` refills the read buffer's
   room to `READ_CHUNK` (64 KiB) when it needs more bytes and less than
   `MIN_READ_ROOM` (16 KiB) is left; `Framed` alone lets the room shrink to
   one byte. The refill runs only when no complete frame is buffered (no
   added wait, no timer) and changes nothing that is decoded: frames, the
   body limit, format errors and end of stream inside a frame are as before
   at every split of the bytes. The read buffer of one connection is at most
   `4 * (HEADER_SIZE + max_frame_body_size) + 2 * READ_CHUNK` bytes.
7. **Fail loud on bad auth / require_tls.** PSK mismatch rejects the handshake;
   `require_tls` with no cert errors at startup rather than silently running
   plaintext.

## Position in the dependency graph

Zstd region compression requires `zstd` >= 0.14.3 with patched native bindings.
The negotiated codec and region framing are unchanged.

Near-leaf. **Calls:** `ferrosa-common` (only). **Called by:** `ferrosa`,
`ferrosa-cluster`, `ferrosa-cql`, `ferrosa-graph`, `ferrosa-session`. See the
[root crate index](../../specs/crates.md) for the full graph.


### PostgreSQL table incarnation isolation (2026-10-26)

The canonical PostgreSQL MVCC Cap'n Proto payload carries `TableMetadata.id` as 16 UUID bytes on each row image and on the partition root (including relation-only metadata without row images). PostgreSQL readers reject missing/invalid UUIDs rather than infer an incarnation from the name. Existing fields retain their ordinals. This additive wire change requires coordinated PostgreSQL participant upgrades: old binaries ignore the new identity fields, and uncheckpointed legacy Accord metadata is not safely replayable without explicit provenance-aware migration.

Pair handoff has its own opaque `PairAuthority` message at tag `0x4C`, gated by
`CAP_PAIR_AUTHORITY` (`1 << 8`) in `LOCAL_CAPABILITIES`. The cluster layer bounds
and validates the versioned prepare/challenge/grant payload and persists pair
identity, generation and owner. Existing `RoleSwap` wire layout is unchanged;
current cluster handlers refuse its unversioned assignments. A sender that does
not observe the new capability fails handoff before withdrawing its writer.

## Scored full-text message pair (2026-12-06)

`CAP_FULLTEXT_SCORED` (bit 12) advertises support for
`FulltextSearchScoredRequest`/`FulltextSearchScoredResponse` (wire types
`0x6C`/`0x6D`). The request reuses the existing full-text request payload; the
response carries `(doc_key, BM25 score)` pairs. Senders must check the peer
capability before using the new types, because an unknown message type byte
drops the internode connection.

`CAP_FNF_READ` (bit 13) advertises that the node reads `fnf` data files
(ADR-022). The CQL layer refuses `sstable_format = 'fnf'` in `CREATE TABLE`
and `ALTER TABLE` unless every other node advertises it.

## Dead-peer detection on internode sockets (2026-12-10)

Both ends of an internode connection arm two kernel timers (`rpc::liveness`):
TCP keepalive (30 s idle, a probe every 10 s, 3 probes) closes an idle
connection to a peer that vanished without closing, and on Linux
`TCP_USER_TIMEOUT` (30 s) closes one whose sent data stays unacknowledged. The
dialing side also has the lane health probe; the accepting side has only these
timers. A socket that refuses the options still carries traffic and logs a
WARN. This adds the `socket2` dependency.

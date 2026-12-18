# ferrosa-net

> The internode transport: custom framed TCP wire protocol, PSK-HMAC handshake,
> three priority lanes per peer, and a cancel-safe actor-based connection pool.

## Replica write grouping

When both peers advertise `CAP_MUTATION_GROUP`, the data lane can send two
to eight already queued `MutationForward` requests in one stream. It never
waits to fill a group. A lone write or an older peer uses the existing
single-request format. Each group shares one frame limit and one deadline.
Reads, fire-and-forget traffic, Raft and bulk traffic stay separate.

The body uses a one-byte count and a big-endian u32 length per mutation.
The receiver validates the full envelope before dispatching borrowed slices.
Handlers run independently within a bounded join. All replies wait for the
slowest member. In request order, 1 means applied, 0 means the replica withheld
its acknowledgment (reported immediately as a timeout), and 2 carries an
encoded RPC error. The sender validates every result before accepting any
success. A transport failure affects the whole group. This protocol does
not provide atomic multi-write semantics.

## What this crate is

`ferrosa-net` owns the **wire protocol and peer lifecycle** for ferrosa's
node-to-node communication. It is *not* Cassandra wire-compatible — it is a
purpose-built internode protocol. Higher layers (`ferrosa-cluster`,
`ferrosa-cql`, `ferrosa-graph`, `ferrosa-session`, and the `ferrosa` binary)
register typed message handlers and send messages; this crate moves the bytes,
authenticates peers, multiplexes by priority, and keeps connections alive across
peer restarts.

It is a near-leaf in the dependency graph: it depends only on `ferrosa-common`
(for the shared `TaskPool`), not on any cluster/storage/query crate.

## What's implemented

- **Framed wire protocol** (`codec`) — a fixed-size frame header
  (`HEADER_SIZE = 44` bytes: `version(1) + flags(1) + lane(1) + msg_type(1) +
  stream_id(4) + length(4) + trace_context(32)`) followed by a length-prefixed
  body. `InternodeCodec` implements tokio-util `Encoder`/`Decoder`; it rejects
  oversized frames (`FrameTooLarge`), unknown lanes/message types, and
  version-mismatched frames.
- **Distributed trace propagation** — every frame carries a 32-byte
  `TraceContext` (`trace_id(16) + span_id(8) + flags(8)`); all-zero means no
  active trace.
- **Two frame formats** — `WireFrameFormat::Legacy` (v1) and
  `CapnpEnvelope` (v2). The Cap'n Proto envelope (`protocol`) carries typed
  cluster-control, recovery, bootstrap, and stream payloads plus a versioned
  capability/feature negotiation; legacy message bodies ride as an append-only
  `LegacyPayload` until peers negotiate the Cap'n Proto format.
- **Message model** (`message`) — the `Message` enum with hand-rolled
  length-prefixed encode/decode for lifecycle, Raft, mutation/read, repair,
  streaming, pair-mode, batchlog, index (incl. full-text scatter-gather and
  the keyed `IndexReadInPartition{Request,Response}` `0x66`/`0x67` pair,
  t_430c4188, and the streaming fulltext family
  `FulltextSearchStream{Request,Chunk,Heartbeat,Done,Cancel}` `0x3B`..=`0x3F`,
  t_4ae47a9f — the `fts_match` twin of the ADR-020 range-read stream whose
  Chunk/Heartbeat/Done frames are `is_ordered_stream_response`), Accord
  (incl. the additive multi-key `AccordPreAcceptV2` `0x7B` / `AccordApplyV2` `0x7C`
  codes — bincode is not self-describing, so multi-key transactions get new codes
  rather than extending the single-key payloads — and the additive region-REFERENCE
  Apply `AccordApplyV2Region` `0x7E`, whose body is a capnp index HEADER followed by
  ONE contiguous region of write-set payload bytes addressed by `(offset, length)`
  rather than inline; `encode_accord_apply_v2_region` /
  `decode_accord_apply_v2_region`; and `AccordDeadline` `0x7F`, the PreAccept, Accept
  or Commit of a write with a deadline, and its refusal), and bootstrap message types
  (`MsgType` discriminants `0x01`..=`0x83`). Optional trailing fields decode to
  `None` on pre-extension peers for backward compatibility.
- **PSK-HMAC handshake** (`handshake`) — `initiate_handshake` /
  `accept_handshake` exchange `Handshake`/`HandshakeAck`, verifying cluster name,
  protocol version, and an `HMAC-SHA256(psk, cluster_name|host_id|nonce)` auth
  token via the `hmac` crate's constant-time `verify_slice`. The handshake also
  exchanges CQL- and internode-broadcast addresses, **capability bits**: a
  trailing `u32` on BOTH `Handshake` and `HandshakeAck`
  (`NetConfig::advertised_capabilities`, default `LOCAL_CAPABILITIES`), so the
  initiator and the acceptor each learn the other's (`HandshakePeer::capabilities`,
  `PeerManager::peer_capabilities`). A pre-capability peer sends none (read as
  0) and ignores ours. `peer_capabilities` reports the NEWEST advertisement:
  the outbound pool's snapshot, taken when WE dialled, or the peer's most
  recent INBOUND handshake, recorded by the accept path
  (`InboundPeerCallback::on_inbound_peer` → `PeerManager::record_inbound_capabilities`).
  `CAP_INDEX_PARTITION_STREAM` (1<<10) gates `IndexReadInPartitionStreamRequest`
  (MsgType 0x6A, Stream family): the keyed index read answered with range-read
  stream frames. A peer without the bit is never sent 0x6A, because an unknown
  type byte drops the connection.
  An inbound handshake proves the peer runs that build NOW, so a peer that
  restarts with a newer build is visible without the observer restarting
  (t_d853fa2a); latest-wins keeps it fail-closed, because a peer on a build
  without the bit is still seen as lacking it. A feature that adds a message type or frame kind gates
  sending it on the peer's bit, because an older node drops the whole connection
  on an unknown type byte. Bits: `CAP_RPC_ERROR_REPLY` (1<<0) — the peer
  understands error-reply frames (`FLAG_RPC_ERROR`); `CAP_ACCORD_CAPNP` (1<<3) —
  the peer decodes the capnproto Accord Apply frame (`AccordApplyV2Capnp`, `0x7D`),
  so the coordinator sends it capnp and falls back to legacy bincode for any peer
  that has not advertised the bit; `CAP_ACCORD_APPLY_REGION` (1<<4) — the peer
  decodes the region-REFERENCE Apply frame (`AccordApplyV2Region`, `0x7E`), so the
  coordinator prefers it (one bulk region instead of a capnp struct per entry) and
  falls back to the inline capnp frame — then bincode — for any peer without the
  bit; `CAP_RAFT_SCHEMA_CAPNP` (1<<7) — the peer decodes the capnproto
  `ForwardedRaftCommand` frame a non-leader sends the leader inside
  `ClusterMembershipForward` (`0x82`), so a forwarded schema/membership op travels
  capnp and falls back to the shipped bincode body for any peer without the bit (a
  versioned magic on the body tells the receiver which it is);
  `CAP_RAFT_SCHEMA_CHAR_WIDTH` (1<<15) — the peer's `ForwardedRaftCommand` reader
  reads `FwdColumnMetadata.charWidth`; a forwarded command whose columns carry a
  `char_width` is framed only for a leader with this bit too, and sent as bincode
  to one without it (v0.41.4/v0.41.5 readers ignore the field). Bit 6 stays
  retired (it was `CAP_JSONB_V1`);
  `CAP_ACCORD_DEADLINE` (1<<18) — the peer serves `AccordDeadline` (`0x7F`), the
  PreAccept, Accept or Commit of a write with `USING DEADLINE`; there is no
  fallback frame, because an older build would vote without looking at the
  deadline, so the statement is refused instead;
  `CAP_CLUSTERING_ORDER_V2` (1<<16) — the peer merges replica rows in typed
  clustering order (clustering-order version 2); a replica streams a range read to
  a requester without it (0.38.10, or unknown) in raw clustering byte order, which
  is the order such a requester pairs equal rows in (t_f8252859, ferrosa-cluster
  CL-104);
  `CAP_PURGED_READ` (1<<9) — the peer serves `PurgedReadRequest` (`0x4D`), a
  whole-partition full read answered without what its own compaction would drop,
  so the coordinator sends it only to a peer with the bit and the plain
  `ReadRequest` to any other;
  `CAP_RAFT_REPAIR_SNAPSHOT` (1<<10) — the peer serves
  `RaftRepairSnapshotRequest` (`0x17`) / `RaftRepairSnapshotResponse` (`0x18`),
  opaque ferrosa-cluster bodies with which a quarantined Raft node pulls a
  committed snapshot covering its repair target (t_6f2ba27a). They travel on the
  snapshot (Bulk) lane;
  `CAP_SCHEMA_DROP_RECORD` (1<<17) — the peer serves `SchemaDropRecordRequest`
  (`0x19`) / `SchemaDropRecordResponse` (`0x1A`): whether it recorded a DROP of
  given types, indexes or functions. A peer without the bit is never asked and
  counts as unable to say, never as "no" (ferrosa-cluster CL-107);
  `CAP_SCHEMA_APPLIED` (1<<18) — the peer serves `SchemaAppliedRequest`
  (`0x1B`) / `SchemaAppliedResponse` (`0x1C`): it answers once it has applied a
  committed DDL. A DDL waits only for voters with the bit (ferrosa-cluster
  CL-120);
  `CAP_RESULT_CURSOR_PAGE`
  `CAP_PAIR_DISSOLVE` gates `PairDissolve` / `PairDissolveAck` (0x4A/0x4B),
  phase 1 of the operator downgrade from cluster to pair (t_47bbeb66).
  (1<<1) — the peer serves `ResultCursorPage` (`0x68`) /
  `ResultCursorPageReply` (`0x69`), opaque ferrosa-cql payloads forwarding a CQL
  result cursor's next page to the node that owns it.

  The same handshake also carries the peer's own topology: two presence-marked
  trailing optional strings with the sender's `data_center` and `rack`, written
  AFTER the capability `u32` so a peer that predates them still reads
  capabilities at its own offset (append-only in both directions). An empty
  DC/rack is advertised as ABSENT (`None`), never as `""` — an empty DC name is
  neither "known" nor "absent" and would record a peer in a data center that
  cannot exist. A peer that announces nothing (an older build, or no
  `FERROSA_DATA_CENTER` set) is treated as a local-DC peer, exactly as before, so
  a rolling upgrade never reclassifies live peers. Advertising DC/rack here is
  what lets a node learn its peers' real topology instead of assuming every peer
  shares its own.
- **Priority lanes + actor pool** (`pool`, `lane_actor`) — `PriorityPool` holds
  three TCP connections per peer, one per `Lane` (`Raft`, `Data`, `Bulk`). Each
  lane is owned by a dedicated actor task that processes `LaneCommand`s
  sequentially over an mpsc channel — eliminating the cancel-safety hazard of
  holding a `tokio::Mutex` across network `await`s. The Raft lane can run on its
  own OS thread/runtime so heartbeats are never starved by data-path saturation.
- **Reconnect / dormancy lifecycle** (`reconnect`, `lane_actor`) — on disconnect
  a lane immediately enters `Reconnecting` so new work is not dispatched to the
  dead RPC client, then retries with exponential backoff
  (`connect_with_retry_cancelable`, the fast phase); after
  `reconnect_fast_attempts()` (default `MAX_RECONNECT_ATTEMPTS` = 10) it counts
  an exhaustion, and after `DORMANT_AFTER_EXHAUSTIONS` it drops into the
  indefinite slow-retry phase (`Dormant`): one single-attempt probe per
  `slow_retry_interval()` (default 30 s, plus up to 25% jitter) until the peer
  returns or the lane is shut down, for an outage of any length. Both bounds are
  env-tunable (`FERROSA_NET_RECONNECT_FAST_ATTEMPTS`,
  `FERROSA_NET_RECONNECT_SLOW_INTERVAL_MS`; see `PROFILE.md`). Logging is
  edge-only: one line on losing the connection, one on entering slow-retry, one
  on recovery; per-attempt detail is DEBUG and counted in
  `total_reconnect_attempts()`. A lane remembers the node it was opened to and
  refuses a reconnect answered by a different host id (logged once per episode).
  The client records its death with `send_replace`, and the alive watcher checks
  the current value before waiting, so a connection that dies before the lane
  subscribes is not missed. Reconnects re-resolve the peer's advertised hostname
  so container IP churn is handled automatically. `NetError::LaneShutdown`
  means a pool's actors have exited (peer connection replaced); it is not
  reconnect exhaustion. A stopping lane closes its mailbox and empties it until
  no reserved slot is left, so a command posted as the lane stops gets that
  answer too. A listener that owns its `PeerManager` (the cluster
  `ModeController`) is passed through `PeerManager::with_weak_listener` and
  held weakly; `PeerManager::new` holds its listener strongly, for listeners
  nothing else owns. Events for a dropped owner are logged and discarded.
  `PeerManager` re-issues a request once on the current
  pool when the one it resolved was replaced mid-request. If the registered
  pool itself is dead, `PeerManager` deregisters it, re-dials once via
  `ensure_peer` (identity-checked), logs the failure and the recovery once
  each, and re-issues the request; if the dial fails the request errors and a
  pool-less placeholder keeps the peer's address, which the heartbeat loop
  re-dials (identity-checked, exponential backoff capped at the slow-retry
  interval, jittered) until the peer answers or is removed. `remove_peer` shuts
  the peer's pool down so its lane-actor tasks exit, and a re-dial that
  completes after removal is refused (`install_pool` guard).
- **RPC server + handler registry** (`rpc`) — `RpcServer` accepts inbound
  connections, runs the acceptor handshake, and dispatches frames through a
  thread-safe `HandlerRegistry` (`MsgType` → `Arc<dyn RpcHandler>`) that supports
  dynamic registration after start. Graceful drain via `CancellationToken` with a
  bounded wait. Every request is answered: a handler panic (caught at the
  dispatch boundary with `catch_unwind`), a response that fails to encode or
  exceeds the frame limit, a request body that fails to decode, and a request
  for a type with no registered handler yet (`NotReady`, so the requester can
  retry; NET-25) each get an
  **error-reply frame** (`FLAG_RPC_ERROR`, body `rpc::error_reply::RpcErrorReply`)
  on the request's `stream_id`, which the client surfaces as
  `NetError::RemoteHandlerFailed { msg_type, kind, detail }` and which releases
  the request's stream slot at once instead of at the lane timeout. Each failure
  logs ERROR with peer, `msg_type`, `stream_id` and detail, and counts in
  `ferrosa_net_rpc_handler_failures_total{kind}` (panics also in
  `ferrosa_net_rpc_handler_panics_total{msg_type}`). Error replies go only to
  peers whose Handshake advertised `CAP_RPC_ERROR_REPLY` (a trailing
  `capabilities: u32` field; older peers send none and decode as `0`), and never
  to fire-and-forget frames. During a rolling restart both directions are safe:
  an old server reads the Handshake prefix and ignores the trailing field, and
  because it never sends error replies, a new client's failed request falls
  back to the lane deadline. A panic on the inline ordered-stream path no longer
  takes the connection down. On the client, a connection that closes fails every
  request still pending on it immediately ("connection closed before the
  response arrived"), and an undecodable response fails its caller at once.
  Requests always carry a deadline: the lane timeout (`Raft` 1 s, `Data` 10 s,
  `Bulk` 60 s, or the caller's override) removes the slot if no reply comes.
- **TLS** (`tls`) — optional rustls `TlsAcceptor`/`TlsConnector` built from PEM
  cert/key/CA paths; `require_tls` fails startup loudly when no cert is
  configured (acceptor AND connector). This module is the process's single
  crypto-provider decision (`crypto_provider()`, currently `ring`): internode,
  CQL, PostgreSQL, Bolt, graph HTTP, SPARQL, the web console and Arrow Flight
  (ALPN `GRPC_ALPN` = `h2`) build their
  server config through `server_config_from_pem` / `optional_server_config`, so a
  provider swap (e.g. FIPS) is a one-line change here.
- **Streaming support** (`stream_router`, `idle_timeout`) — `StreamRouter`
  dispatches multi-message streaming RPCs keyed by `request_id`; the idle-timeout
  watchdog aborts a consumer only after the producer is quiet for longer than the
  timeout (heartbeats reset the deadline). `is_registered(request_id)` exposes
  route liveness as the lifecycle predicate for callers' per-request companion
  state (ferrosa-cluster's stream seq tracking keys create/drop off it: ids are
  monotonic and never reused, and a route is always registered before its
  request fires, so "no route" is terminal for that id). Data frames route
  fail-loud (`route` closes the route on a full buffer so a dropped chunk can
  never become a silent partial result); advisory frames route lossily
  (`route_lossy` drops the frame on a full buffer and KEEPS the route —
  heartbeats must never kill a healthy mid-window stream, t_a0f922a3).
- **Failure detection + skew** (`peer`, `skew`) — per-peer RTT and clock-skew
  tracking derived from heartbeats; the Accord protocol consumes `SkewMax`.
- **Discovery** (`discovery`) — `SeedDiscovery` over a `Discovery` trait.
- **Metrics** (`metrics`) — lane queue depth, in-flight RPCs, timeouts, dormant
  peer counts, bandwidth, inbound handler panics and unanswerable requests.

### Coalesced socket writes (2026-12-10)

`rpc/write_batch.rs`. The client write loop and the server response writer
used to flush every frame on its own: one `write` system call per request and
per response. They now encode every frame that is already queued and flush
once. A frame never waits for a later one (the batch ends when the queue is
empty; no timer), and a batch is bounded at 64 frames and 64 KiB. Bytes and
order on the wire are unchanged. A failed request write now closes the client
connection and logs at WARN, so requests pending on it fail at once.

Measured through the lane actor (2026-12-11) with
`benches/lane_write_packing.rs`: the real data-lane actor and RPC client over
an in-memory socket that counts writes, 250-byte `MutationForward` frames,
N closed-loop senders on a 4-worker runtime. Socket writes per frame:

| Senders | Packed (default) | `FERROSA_NET_WRITE_BATCH_MAX_FRAMES=1` |
|---|---|---|
| 1 | 1.000 | 1.000 |
| 8 | 0.245 (~4 frames/write) | 1.000 |
| 64 | 0.164 (~6 frames/write) | 1.000 |

Bytes per frame are 250 either way: packing changes write boundaries, not the
wire. Run it with
`cargo bench -p ferrosa-net --features bench-support --bench lane_write_packing`.
The `bench-support` feature exposes `bench_support::CountedLane` to the bench
and is never on in a production build. Lane-actor tests pin the behaviour:
`data_lane_requests_queued_together_share_a_socket_write` (16 queued requests,
fewer than 16 writes, bodies intact and in order) and
`a_lone_data_lane_request_is_written_at_once` (one write, zero elapsed time on
a paused clock).

### Lane requests polled by the actor (2026-12-10)

`lane_actor.rs`. The actor used to spawn a task per dispatched request, and
the task reported back through the actor's mailbox. The actor now polls each
dispatched request itself (`StreamWindow.rpcs`), which removes two task
hand-offs per request. Window, cap, queue-budget, health and reconnect
behaviour are unchanged. Cost to know about: a lane's request encoding now
runs on the actor task, one lane at a time, where it used to run on
per-request tasks. (The response re-encode that also ran there is gone; see
below.)

### Reply bytes counted at the read loop (2026-12-16)

`rpc/client.rs`. `send_with_timeout` re-encoded every decoded reply into a
fresh buffer only to add its length to `bytes_received`, and it counted after
`result?`, so error replies were never counted. The client read loop now adds
each reply frame's body length as the frame arrives. Pinned by
`reply_bytes_are_counted_as_received_including_error_replies`.

### Replica writes polled in the read loop (2026-12-16)

`rpc/server.rs`, `MsgType::completes_inline`. The server spawned one
data-runtime task per inbound frame. A `MutationForward` handler's storage
write is synchronous, so for it the task was only a spawn and a cross-thread
wake. The read loop now polls a `MutationForward` handler once with a no-op
waker and spawns it only if it is still pending (schema-arrival wait, full
response queue); the spawned task's first poll re-registers every waker, so a
waiting handler never stalls the connection. Remote reads and every other
data message keep a task each, because a read can be real CPU work and the
read loop would serialize one peer's reads; Raft keeps its own runtime. Tests:
`rpc::server::tests::inline_dispatch` (two writes run in the same task; a
waiting write does not hold up the next one, with a control that turns it red
when the pending handler is awaited in place; a `Ping` still gets a task of
its own). Risk: NET-26.

### Data-lane requests sent without the actor (2026-12-16)

`lane_direct.rs`. A request reached the client only through the lane actor:
the caller sent it over the actor's mailbox and the reply came back through
the actor and a second oneshot, a cross-runtime wake each way. A data-lane
`LaneHandle::send` now calls the client itself when the lane is connected and
not shut down, nothing is queued in the actor, a stream slot is free and the
process-wide data-lane cap admits it. Otherwise it goes through the actor as
before. The window is one counter (`DirectPath`) both paths take slots from.
What the actor guaranteed still holds: a request whose caller stops waiting
runs to its end on a task and keeps its slot (`RunToEnd`); a panic is answered
as an error; a slot freed while requests are queued wakes the actor; a failure
is reported to lane health, and a success is reported while health is not
clear, so a healthy lane sends the actor nothing.

Not on the direct path: the Raft and Bulk lanes, fire-and-forget, and a
`MutationForward` to a peer that accepts `MutationGroup`, which stays with the
actor so queued writes still group. Which of grouping and the direct path
costs less for writes has not been measured.

Tests: `rpc::server::tests::direct_send`. The red was
`a_data_request_completes_while_the_lane_actor_cannot_run` (the actor runs on a
runtime nothing drives; before, the request never completed). Each guard was
shown to fail with its mechanism removed: the wake
(`a_request_queued_behind_a_full_window_is_sent_when_the_slot_frees`),
run-to-end (`a_dropped_request_keeps_its_slot_until_it_ends`), health reports
(`a_lane_whose_peer_stopped_reading_is_condemned_without_a_restart`), the
shutdown check (`peer::tests::request_in_flight_across_pool_replacement_lands_on_new_pool`,
`dead_registered_pool_is_replaced_and_request_succeeds`) and the grouping
exclusion (`queued_mutations_share_one_stream_and_preserve_individual_failures`).
Risk: NET-27.

### Read buffer refill (2026-12-10)

`codec.rs` (`reserve_read_room`). `Framed` reads into the room its buffer has
left and tops that room up to one byte only, while every decoded frame takes
its bytes out of it. The room therefore shrank towards zero over each 8 KiB:
a frame was split across two reads about once per 8 KiB, a read that filled
its room was followed by one that found the socket empty, and a burst was
taken 8 KiB at a time. The decoder now refills the room to 64 KiB
(`READ_CHUNK`) whenever it needs more bytes and less than 16 KiB
(`MIN_READ_ROOM`) is left.

A frame that arrives alone always cost one read (there was never a header
read and a body read); it now costs exactly one. Measured on loopback, reads
that returned bytes, before and after: 64 x 1 KiB written at once 10 -> 2;
the same one at a time 73 -> 64; 512 x 24 B one at a time 516 -> 512; 512
replies to the client written at once 5 -> 1
(`rpc/read_buffering_tests.rs`).

Nothing about what is decoded changes: the frames, limits, errors and
end-of-stream behaviour are those of the decoder without the refill, at any
split of the bytes (`codec_read_tests.rs` decodes every stream both ways).
The refill runs only when no complete frame is buffered, so it never delays
one, and there is no timer. A connection's read buffer never exceeds
`4 * (HEADER_SIZE + max_frame_body_size) + 2 * READ_CHUNK`; an idle
connection that has decoded a frame holds 64 KiB where it held 8 KiB.

## Result sizes (t_6e068600)

`result_size_ratchets.rs` pins `Result<(), NetError>` at 8 B and
`Result<Message, NetError>` at the size of `Message` (the oversized Ok, at most
192 B), so the boxed `NetError` never widens a send or receive result.

## Public API (key entry points)

| Area | Types / functions |
|------|-------------------|
| Framing | `InternodeCodec`, `Frame`, `FrameHeader`, `Lane`, `MsgType`, `TraceContext`, `WireFrameFormat`, `HEADER_SIZE` |
| Messages | `Message`, `accord_messages::AccordMessageType` |
| Cap'n Proto envelope | `CapnpEnvelope`, `encode_message_envelope`, `decode_message_envelope`, `negotiate_capnp_capabilities`; Accord family: `AccordControlMessage`, `encode_accord_envelope`, `decode_accord_envelope`; PG MVCC row-version family (`PgMvccRowChanges`/`PgMvccRowChange`/`PgMvccRow`/`PgMvccValue`) consumed by `ferrosa-postgres`'s `row_change_codec`. `PgMvccValue.intervalValue @16` (`PgMvccInterval`) was appended for `Value::Interval`; an older peer decoding it gets a not-in-schema error, never a guessed value |
| Handshake | `initiate_handshake`, `accept_handshake`, `compute_auth_token`, `verify_auth_token`, `HandshakePeer` |
| Pool / lanes | `PriorityPool`, `LaneHandle`, `LaneOutcome`, `LaneStatusReport`, `spawn_lane_actor` |
| RPC | `RpcServer`, `RpcClient`, `HandlerRegistry`, `RpcHandler`, `PeerId`, `InboundPeerCallback`, `RpcErrorReply`, `RemoteFailureKind`, `NetErrorKind::RemoteHandlerFailed` |
| Config / errors | `NetConfig` (`from_lookup` → config + `ConfigIssue`s, `from_env`, `from_env_checked`), `NetError`, `NetErrorKind`, `bind_failure_diagnostic` |

`NetError` is one pointer (8 bytes): a boxed `NetErrorKind`. `Result<(), NetError>`
is 8 bytes and a `Result` with a register-sized `Ok` is at most 16, so it returns in
registers. Match with `err.kind()` (`NetErrorKind::Timeout(_)`); build with the
variant-named constructors (`NetError::Timeout(msg)`), `NetError::reconnecting()` /
`lane_shutdown()` / `overloaded()`, or `NetErrorKind::X { .. }.into()`. Display and
`{:?}` output are unchanged (pinned by `error::tests::display_golden`); the size is
pinned by `error::tests::net_error_is_small`.

`NetConfig` no longer drops a bad `FERROSA_*` value silently. Every rejected value is
a `ConfigIssue`: a typo (unparseable bind, non-numeric or zero timeout, a
non-boolean `FERROSA_INTERNODE_REQUIRE_TLS` — which used to read as `false` and
silently disable the TLS requirement) is **fatal** under `from_env_checked`, which
`ferrosa` uses at startup; a seed or broadcast hostname that does not resolve yet is
logged at WARN and startup continues (the binary retries seeds by name). An empty
value counts as unset.
| TLS | `tls::build_tls_acceptor`, `tls::build_tls_connector`, `tls::crypto_provider`, `tls::server_config_from_pem`, `tls::optional_server_config`, `tls::HTTP_ALPN`, `tls::GRPC_ALPN` |

## Dependencies

**Calls** (ferrosa crates this depends on):

- **`ferrosa-common`** — re-exports `ferrosa_common::task_pool::TaskPool` as the
  crate's `TaskPool` (`src/task_pool.rs`). This is the *only* in-workspace
  dependency.

External: `tokio`, `tokio-util`, `bytes`, `capnp`/`capnpc`, `rustls` +
`tokio-rustls` (PEM parsing via `rustls::pki_types`), `hmac` + `sha2`, `dashmap`, `parking_lot`,
`arc-swap`, `futures`, `uuid`, `rand`, `lz4_flex`, `snap`, `zstd` (>= 0.14.3), `tracing`.

**Called by** (crates that depend on this):

- **`ferrosa`** — runs the `RpcServer`, builds `NetConfig`, wires runtimes.
- **`ferrosa-cluster`** — registers Raft/repair/Accord handlers; reacts to peer
  events; uses `PriorityPool` for outbound RPC.
- **`ferrosa-cql`**, **`ferrosa-graph`**, **`ferrosa-session`** — send/receive
  internode messages via the pool and handler registry.

> Note: an internal `ARCHITECTURE.md` reference doc claimed `ferrosa-net` has **no**
> `ferrosa-common` dependency. That is **incorrect** — `Cargo.toml` and
> `src/task_pool.rs` show a real dependency on `ferrosa_common::task_pool`. The
> truth is documented here; the reference doc should be corrected.

## Tests

~157 in-crate unit tests across the modules, plus ~27 integration tests in
`tests/` (Cap'n Proto adapters/conformance/envelope framing/protocol,
end-to-end `integration.rs`, and `reconnect_backoff.rs`). No `#[ignore]`, no
`TODO`/`FIXME`/`unimplemented!` in `src/`.

Tests on tokio's paused clock must not wait on real sockets: a paused clock
jumps to the next timer whenever no task is runnable, and a task waiting on
the kernel for a loopback byte is not runnable, so under CPU load a dial loses
to its own virtual timeout (t_68b0a1df). The test-only `mem_net` module serves
TEST-NET-2 addresses (198.51.100.0/24) in memory: `RpcClient` dials them over a
`tokio::io::duplex` pipe, and `mem_net::MemListener` accepts them. The
slow-retry lane tests use it; the `peer.rs` outage tests still use loopback
with a real `RpcServer` (t_cfdc0f61).

`send_future_stays_small` (`peer.rs`) bounds the size of the
`PeerManager::send` and `ensure_peer` futures (2048 B and 512 B). Every replica
read and write holds one, so a dial or pool replacement inlined into them
again (5032 B and 3384 B before they were boxed, t_7cba4b23) fails the test.

## Specs

- [Architecture overview](specs/overview.md) — module map, invariants, position
- [Data flow](specs/data-flow.md) — frame / handshake / lane sequence diagram
- [FMEA / known issues](specs/fmea.md) — failure modes + gaps
- [Roadmap](specs/roadmap.md) — Now / Next / Later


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
and `ALTER TABLE` unless every other node advertises it, and a node default
of `fnf` is in force only while every other node does.

## Socket tunables

`tunables.rs` resolves the socket numbers once from the environment. The
server TOML sets them under `[internode]`, and a value that is set but
malformed aborts startup naming the variable (`tunables::validate_env`). A
blank value counts as unset.

| TOML key | Environment variable | Default | Controls |
|---|---|---|---|
| `write_batch_max_frames` | `FERROSA_NET_WRITE_BATCH_MAX_FRAMES` | 64 | frames per socket write (`1..=4096`) |
| `write_batch_max_bytes` | `FERROSA_NET_WRITE_BATCH_MAX_BYTES` | 65536 | bytes buffered before a write (`1024..=67108864`) |
| `read_chunk_bytes` | `FERROSA_NET_READ_CHUNK_BYTES` | 65536 | room a read buffer is refilled to (`1024..=16777216`) |
| `min_read_room_bytes` | `FERROSA_NET_MIN_READ_ROOM_BYTES` | a quarter of the chunk | least room offered to a read (at most the chunk) |
| `keepalive_idle_secs` | `FERROSA_NET_KEEPALIVE_IDLE_SECS` | 30 | idle time before the first probe |
| `keepalive_interval_secs` | `FERROSA_NET_KEEPALIVE_INTERVAL_SECS` | 10 | gap between probes |
| `keepalive_probes` | `FERROSA_NET_KEEPALIVE_PROBES` | 3 | unanswered probes before close |
| `unacked_send_deadline_secs` | `FERROSA_NET_UNACKED_SEND_DEADLINE_SECS` | 30 | unacknowledged-send deadline (Linux `TCP_USER_TIMEOUT`) |

### Peer lane wait accounting

The stream wait total and maximum measure elapsed time from before mailbox
reservation through dispatch. That includes queue reservation time, so do not
add the two counters. A request waiting for process capacity contributes once
when admitted. Failed attempts increment the cap-blocked counter. Reaching
the per-peer stream limit can prevent a process admission attempt entirely.

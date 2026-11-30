# node1 could not rejoin after restart; a peer that stopped reading wedged its lane

- Status: fixed on `fix/node-lane-revive-and-log-recovery`; node1 recovered live on 2026-11-30
- Board: t_0a6633c5
- Seen on: Ben's Mac 3-node dev cluster (ferrosa 0.36.1, `~/.ferrosa`), 2026-11-30
- Evidence: `ferrosa-suite/handoff/evidence/node1-dead-lane-20261130/`

Two defects were seen together. A stuck node1 was restarted, and the restart
then refused to start Raft at all. They are independent: the first made node1
unreachable, and the second kept it out.

## Defect 1: a peer that stops reading wedges the lane forever

### What was seen

- node2's log tail held 41,109 lines of `Data lane timeout` and 15,694 lines of
  `probing the connection` (all for `lane=Data`), and **zero** `lane probe
  succeeded` or `lane probe failed` lines. Health probes were started but never
  finished.
- node1 held 18 outbound connections to node3:17002 (`node1-sockets.txt`).
- Restarting the process was the only thing that cleared the lane.

### Root cause

`RpcClient::send_with_timeout` started its timeout only *after* the frame had
been queued for the connection's writer task:

```rust
self.tx.send(frame).await          // no deadline
tokio::time::timeout(timeout, resp_rx).await
```

The writer task's `sink.send(frame).await` had no deadline either.

A peer that keeps the TCP connection open but stops reading never closes it, so
the alive watcher never fires. The sequence is:

1. The peer's socket buffer fills.
2. The writer blocks.
3. The 256-frame writer queue fills behind it.
4. Every later `send_with_timeout` waits in `tx.send` forever.

As a result there is no timeout and no failure for `LaneHealth` to count, the
pending slot leaks, and the lane's health probe (itself an RPC) queues behind
the same writer and never finishes. That is why node2 shows probes started but
no probe outcomes.

### Fix

- **One deadline covers the whole request.** It is computed once in
  `send_with_timeout` and applies to queueing (`timeout_at(deadline,
  tx.send)`) and to the reply wait (`timeout_at(deadline, resp_rx)`). If a
  request was never written:
  - its pending slot is removed;
  - it returns `NetError::Timeout("… never written because the connection to
    … stopped draining")`;
  - it is counted in `ferrosa_net_rpc_write_stalls_total{lane}`.
- **The writer task now selects on `write_closing`.** When the lane condemns
  the connection, the task exits and releases the socket instead of staying
  parked in a write that will never finish.

### Tests (`ferrosa-net/src/rpc/server.rs`, `mod stalled_peer`)

These tests run on tokio's paused clock, over an in-memory relay that forwards
the client's bytes until told to stop and then never reads again.

- `a_send_to_a_peer_that_stopped_reading_fails_within_its_budget`
  - Setup: a positive control ping succeeds, then 1,024 sends go out with a
    500 ms budget.
  - Expected: every send is a `Timeout` within its budget, `pending_len()` is
    0, and the write-stall counter rises.
  - Red before the fix: the outer 600 s guard elapsed.
  - Negative control: re-taken on the final shape by removing only the
    enqueue deadline. The test failed again.
- `a_lane_whose_peer_stopped_reading_is_condemned_without_a_restart`
  - This is a regression guard at the lane level. It passed before the client
    fix too, because the lane's own stream window keeps fewer frames in flight
    than the writer queue holds, so it is labelled a guard, not a red.
  - It pins the end-to-end contract: the lane leaves `Connected`, and every
    request on it completes.

### What this does not explain (still open)

The Mac evidence is not a clean stalled-peer case:

- Some Data-lane RPCs from node2 to node1 were still succeeding.
- Each success resets `LaneHealth`'s verdict, so 15,694 probe cycles never
  escalated to a reconnect.
- node1 itself showed an Accord apply wedge:
  - 1,085 × `Apply target is absent from local state — refusing ApplyOK`;
  - many `Apply timed out after 10s waiting for ordered dependencies`;
  - `stream_request_handler` "walk made no progress".

Both are tracked as separate tasks (see Follow-ups).

## Defect 2: restart refused forever with "cannot establish replacement order"

### What was seen

After restart, node1 logged this on every start:

```
refusing Raft startup ... persisted snapshot cannot establish replacement order
for agent_memory.intentions ... verified committed-log recovery required
```

Peers logged `no handler registered msg_type=RaftAppendEntries` (2,545 times in
node1's 15:01Z log), because node1 never registered a Raft handler. Reads that
needed node1 failed, so the dev control listener crash-looped on `schema_version
table setup failed: read timeout`.

### Root cause (numbers from node1's own data)

| Item | Value |
|---|---|
| Persisted snapshot `last_log_id` | T34234 / **79386** |
| Committed index (`ferrosa-ctl raft log-inspect`) | T34246 / **80284** |
| `last_purged` | 78386; entries 78387..80284 all decode |
| Entries after the snapshot | **898**, under the `LogsSinceLast(1000)` policy |

1. `agent_memory.intentions` was dropped and recreated inside (79386, 80284].
   node1 applied that physically, so its engine holds the new incarnation.
2. The persisted snapshot was never rebuilt, because 1000 entries had not
   accumulated since it.
3. On restart, the snapshot named the old incarnation UUID.
4. `DropTable` is keyed by name, not incarnation, so replaying the log over the
   stale snapshot would have retired the new incarnation's data. Refusing was
   correct; the missing piece was the verified recovery the message asked for.
5. Peer repair (`RaftRepairSnapshotRequest`) was not an option: it was added
   after 0.36.1, and node2 and node3 run 0.36.1.

### Fix: verified committed-log recovery

When the persisted snapshot's tables conflict with the engine's incarnations,
`recover_from_persisted_snapshot` now runs
`order_against_local_incarnations`:

1. It streams the committed entries after the snapshot, one at a time
   (`CommittedLogReader::committed_entries_from`, a sled range iterator; the
   whole log is never loaded).
2. It requires the log to be contiguous. A hole refuses with `expected committed
   entry N, found M (a hole in the log)`.
3. It folds each entry into a scratch `FerrosStateMachine::new()` with no engine
   attached, so there are **no physical effects**: metadata only.
4. It stops at the first index R where every table names the incarnation the
   engine holds. That proves the local incarnation came from a committed entry
   this node already applied.
5. Raft starts from R and replays (R, committed] normally.

Any of the following keeps the original refusal, names the cause, and leaves
local data untouched:

- no log reader;
- a hole in the log;
- a decode error;
- a log that never creates the local incarnation.

The persisted snapshot is now read through a `BufReader`, with the payload
length checked against the file length. This takes one payload copy instead of
holding the whole file plus the decoded copy.

The recovered state is not written back to `state-machine.snapshot.bin`; the
next policy snapshot does that. This is deliberate: the recovery stays
read-only on disk.

### Tests (`ferrosa-cluster/src/raft/state_machine.rs`)

The fixture builds the live shape: snapshot, then `DropTable`, `CreateTable(new
id)`, and a later `CreateTable`, with a row flushed into the new incarnation and
a real `SledLogStore` holding the committed entries.

- `persisted_snapshot_behind_a_committed_replacement_recovers_from_the_committed_log`
  - Red first, with the exact live error text.
  - Now: `last_applied` is 4, the incarnation is the new one, the row
    survives, and entry 5 replays.
- `committed_log_that_never_creates_the_local_incarnation_still_refuses`
- `a_hole_in_the_committed_log_refuses_recovery`

## Live recovery (2026-11-30)

1. **Hotfix build.** The fix was cherry-picked onto v0.36.1 (`a86f9fb85`) as
   branch `hotfix/node1-log-recovery-v0.36.1` (`eac0546e7`), so the cluster
   never mixes 0.38 code into a 0.36.1 cluster. The three defect-2 tests pass on
   that base.
2. **Backups.** Data was copied twice, and nothing was deleted:
   - `node1.bak-20261130-pre-logrecovery-live` (APFS clone, taken while
     running);
   - `node1.bak-20261130-stopped-pre-swap` (APFS clone, taken with node1
     stopped; 11 GB).
   The old plist is at
   `handoff/com.ferrosa.node1.plist.bak-20261130-pre-logrecovery`.
3. **node1 only.** node1, node2 and node3 share `~/.ferrosa/bin/ferrosa`, so
   that file was **not** replaced. The hotfix went to
   `~/.ferrosa/bin/ferrosa-0.36.1-logrecovery-eac0546e7`, and only node1's
   plist points at it. node2 and node3 were not touched.
4. **Restart.** node1 was restarted at 15:52:44Z. The log shows:

   ```
   WARN persisted Raft snapshot lagged a committed table replacement this node
   already applied; verified committed-log recovery folded entries 79387..=80139
   into metadata (no physical effects replayed) and starts Raft from there
   snapshot_index=79386 recovered_through=…-80139 tables="agent_memory.intentions, …"
   INFO raft leader elected, swapping DDL path to Cluster
   ```

5. **Results.**
   - `no handler registered msg_type=RaftAppendEntries`: 2,545 in the 15:01Z
     log, 0 since.
   - node2 `Data lane timeout`: 904 in 15:00–15:10, then single digits.

## Follow-ups (on the board)

- LaneHealth: one successful RPC resets an in-flight probe verdict, so a
  half-broken lane probes forever without reconnecting.
- node1 Accord apply wedge: `Apply target is absent from local state`, ordered
  dependencies stuck at Committed.
- Persist the recovered snapshot (or force a policy snapshot) after a
  committed-log recovery, so the next restart does not repeat the fold.
- Upgrade node2 and node3, then move node1 back to the shared binary once a
  release carries this fix.

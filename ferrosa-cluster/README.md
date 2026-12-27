---
title: "ferrosa-cluster"
executive_summary:
  purpose: >-
    The cluster coordinator chooses replicas and decides when it has enough
    replies.
  critical_items:
    - >-
      A timed out request can already have changed a replica.
---

# ferrosa-cluster

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## When two replies suffice

For three replicas in one data center, a QUORUM write needs two
acknowledgements. If A and B reply, the coordinator can return success
while C is still writing. If the client times out after A replies, A may
already hold the mutation. Retrying an append could duplicate it.

```mermaid
flowchart TD
    N0["Coordinator"] --> N1["Replica A"]
    N0 --> N2["Replica B"]
    N0 --> N3["Replica C"]
    N1 --> N4["Quorum of two"]
    N2 --> N4
```

Start with `block_for` in [consistency.rs](src/consistency.rs), then follow
[write routing](src/write_path.rs). [Raft](src/ddl_path.rs) coordinates metadata changes.
[Accord](src/accord/) orders transactions. Neither a replica acknowledgement
nor a transaction decision confirms an object upload. [Fault histories](../ferrosa-jepsen/README.md)
record what clients observed during failures.

## A conditional write needs a decision

Two writers submit different updates with `IF value = 21`. Counting successful replies to two independent
writes cannot decide which writer saw the old value first.

Follow `route_lwt_via_accord` in the [CQL router](../ferrosa-cql/src/router.rs)
into the [Accord coordinator](src/accord/coordinator.rs). During PreAccept,
replicas report a timestamp and dependencies on other transactions. Watch
`CoordinatorDecision` as replies arrive.

| Decision | What happens next |
| --- | --- |
| `Pending` | Wait for more information. |
| `FastPathCommit` | Commit with the original proposed time. |
| `NeedAccept` | Seek agreement on the merged time and dependencies. |
| `SlowPathCommit` | Commit after the extra round of agreement. |

A decision still has to reach [apply](src/accord/apply.rs). When every
replica owns the same write set, the coordinator encodes it once. After
quorum, a background task finishes delivery in the same bounded window.
A replica that misses the payload can block later snapshots on that write.

If a client loses
the reply, check the transaction outcome before retrying an operation such
as an append. Applying the same append twice changes the result.

## Streaming across data centers

Each node has one [cluster coordinator](src/coordinator/mod.rs). Its
network handler routes incoming stream frames by request ID. CQL and
[Search](../ferrosa-search/src/multidc.rs) allocate IDs and receive
replies through that same coordinator.

For a fully replicated multi-DC index, Search supplies a request-specific
[replica placement](src/write_path.rs) for point reads, cursor pages and
range scans. The local Raft ring stays unchanged.

When an Accord Apply arrives before its Commit, the replica retains the
write set. The [overdue report](src/accord/state_machine.rs) measures all
pending writes against one clock reading. Equal arrival times are ordered
by transaction ID.

## When peers disagree about the schema

The [failure table](verification/fmea.md) connects observed faults to regression
tests. For a concrete upgrade problem, read CL-110 with [the row
layout](verification/row-column-layout.md). If an added column changes
positions, two peers can decode identical bytes under different names.

Recovery may preload a newer storage layout before replaying older ALTER and
index declarations. The `upgrade_replay_index_layout_preserves_value` regression
in [the Raft state machine tests](src/raft/state_machine.rs) covers an indexed
column introduced partway through that replay. It requires both successful
replay and correct index matches for the original stored row.

## Workspace connections

- **Direct dependencies** · [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-ctl](../ferrosa-ctl/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md), [ferrosa-search](../ferrosa-search/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Transactional CREATE recovery

For transactional CREATE, Raft fences cancellation against delivery. A sealed record binds
the original Accord ID, timestamp, dependencies, replica assignments and mutations. Recovery
requires every schema member and the original write participants. An unavailable participant
can keep the table private. Legacy reservations without a recovery record require
inspection.

---

Previous · [Why a row needs two keys](../ferrosa-common/README.md)

Next · [Peer traffic and timeouts](../ferrosa-net/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Replica row ownership

Accord apply moves a single decoded row handle into each mutation inline. Multi-row read
votes preserve row order. Conversion to the CDC event vector moves row handles and leaves
the immutable cell buffers shared.

## Scoped vector routing

The local ANN path requires direct storage or membership in the partition's
replica set at ONE or LOCAL_ONE. Higher consistency levels retain normal
replica coordination and reconciliation. Pair and unavailable states do not
use this optimization.

For QUORUM and LOCAL_QUORUM, a coordinator that owns the partition can
[verify the ordered winners](src/coordinator/read/scoped_ann.rs) against
replicas in parallel. Each vote covers the ordered row digests and column
layout. The regular keyed read rules determine the eligible replicas and
the required responses in each datacenter. The coordinator counts each
replica once. It can return its rows only after a matching quorum, including
a matching encoding for an empty result.

A divergent reply before quorum triggers paged reconciliation. A missing
index, an older peer or an unavailable result cannot supply a vote. If the
coordinator cannot establish agreement within two seconds, it uses the
ordinary read at the requested consistency. The two seconds bound the
attempt, not the full query. A blocking index read already running can
finish after the attempt expires. Requests above 1,024 winners, 65,536
dimensions or 512 KiB go directly to partition ranking.

Full-text stream cancellation propagates from the output receiver to
the merge, replica consumers and local walk. A silent replica no longer
has to emit a chunk before the coordinator can request cancellation.
The blocking local walk checks for closure at each matching key.

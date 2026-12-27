---
title: "ferrosa-net"
executive_summary:
  purpose: >-
    The internode transport carries requests, replies and failure signals
    between Ferrosa peers.
  critical_items:
    - >-
      A busy peer can miss a deadline even when its socket remains open.
---

# ferrosa-net

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Peer traffic and timeouts

A large transfer and a heartbeat can have the same destination and very
different deadlines. Put them behind one queue and the heartbeat can look late
even when the peer is healthy. Follow the [pool](src/pool.rs) into the [lane
actor](src/lane_actor.rs) to see where traffic separates and who owns
outstanding work when a caller stops waiting.

```mermaid
flowchart LR
    N0["Request"] --> N1["Lane actor"] --> N2["Peer connection"] --> N3["Remote handler"]
    N3 --> N4["Reply"]
```

Peers negotiate the frame format before dispatch. Compare the
[handshake](src/handshake.rs) and [codec](src/codec.rs) with the
[saved frames](tests/fixtures/capnp/README.md). CQL clients use a separate
protocol.

## Who owns a partially written frame?

Each of the Raft, Data and Bulk lanes has an actor that owns its connection
state. A caller sends a command through a `LaneHandle`. If the caller drops
its future while waiting, ownership of the socket stays with the actor.
That gives the transport one place to decide how to finish an exchange or
discard a connection. The application can still be uncertain about whether
the remote side processed the request.

## After a disconnect

[Reconnect tests](tests/reconnect_backoff.rs) exercise what happens after a
connection fails. The [RPC layer](src/rpc/) handles requests above the
transport. Check which side observed the timeout before diagnosing a failed
replica.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-graph](../ferrosa-graph/README.md), [ferrosa-postgres](../ferrosa-postgres/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sparql](../ferrosa-sparql/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Transactional CREATE recovery

A peer advertises `CAP_CREATE_RECOVERY` when it understands the private CREATE decision
records. A mixed group without this capability rejects transactional CREATE before reserving
the table.

---

Previous · [When two replies suffice](../ferrosa-cluster/README.md)

Next · [Reading a row during a flush](../ferrosa-storage/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

## Partition vector digests

Peers advertise bit 24 (`CAP_SCOPED_ANN_DIGEST`) during the handshake.
The cluster coordinator sends request 0x85 on the bulk lane only to a
supporting replica. The request carries a table, partition key, index,
vector and limit. Response 0x86 carries ordered row digests and the column
layout. A zero-byte reply means the replica could not answer. A valid
empty result encodes the empty list and layout. These messages leave the
older keyed index request and reply unchanged.

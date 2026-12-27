---
title: "ferrosa-cql"
executive_summary:
  purpose: >-
    The CQL server turns a Cassandra driver request into work on a Ferrosa
    node.
  critical_items:
    - >-
      A paging state can outlive a request. A stream identifier belongs to a
      connection.
---

# ferrosa-cql

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## From a stream number to a statement

A keyed lookup can finish before an earlier scan on the same connection.
The [connection handler](src/connection.rs) copies the request’s stream
identifier into the [response frame](src/frame.rs) so the driver can match
each reply to its query.

```mermaid
flowchart LR
    N0["Frame"] --> N1["Connection"] --> N2["Statement"] --> N3["Router"]
    N3 --> N4["Result frame"]
```

For `SELECT value FROM lab.readings WHERE sensor = 'west'`, QUERY sends
the text to the [parser](src/parser.rs). EXECUTE sends a prepared statement
identifier and bound values. The [router](src/router.rs) can use `sensor`
to select one partition. Without that restriction, the query can require a scan.

The [paging state](src/paging.rs) tells the next request where to resume.
That request can use a different stream identifier.

## Ranking vectors within a partition

For `ORDER BY embedding ANN OF ... LIMIT k`, the limit applies after ranking.
A full partition key with a vector index can use `ScopedVectorAnn` for
direct reads and local single-replica reads. It ranks the visible vectors of
that partition, then fetches only the winning clustering keys. EXPLAIN shows
`PartitionRank` when the plan needs ordinary reads. A runtime fallback does
not increment the index-hit counter. Ranking across pages preserves late
winners and uses clustering order for ties. Coordinated reads start with 128
rows and estimate subsequent pages from the observed payload, targeting
4 MiB with at most 1,024 rows per page. Individual row sizes can vary.

## Three requests that look like updates

A text query, a prepared execution and a conditional mutation can all change
the same cell. If the text query works and a bound value fails, start with
[prepared metadata](src/prepared.rs) and the values decoded from EXECUTE.
For a prepared insert, look for `route_prepared_insert_fast` in the router.
A breakpoint in the parser alone will miss executions that reuse the plan.

Add `IF value = 21` to the update in the [opening example](../README.md).
The result now has to say whether the condition held. Follow
`route_lwt_via_accord` to the [transaction coordinator](../ferrosa-cluster/README.md).
A successful protocol response can describe an update that did not apply.

## Where framing changes

The [handshake tests](tests/handshake.rs) cover protocol negotiation. The server
advertises v3, v4 and v5. Watch the point where v5 changes framing after the
startup response. Decoding the next message with the initial codec loses the
frame boundary.

## Workspace connections

- **Direct dependencies** · [ferrosa-cdc](../ferrosa-cdc/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-row-bridge](../ferrosa-row-bridge/README.md), [ferrosa-sched](../ferrosa-sched/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md), [ferrosa-udf](../ferrosa-udf/README.md)
- **Additional test dependencies** · [ferrosa-jsonb](../ferrosa-jsonb/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-ctl](../ferrosa-ctl/README.md), [ferrosa-flight](../ferrosa-flight/README.md), [ferrosa-loadgen](../ferrosa-loadgen/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Before the first connection](../ferrosa/README.md)

Next · [Routing before and after cluster formation](../ferrosa-session/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

`EXPLAIN` can also select `QuorumScopedVectorAnn` on an owning replica.
Inspect `ferrosa_ann_path_total` by outcome to distinguish local and quorum
hits from fallback reasons. `ferrosa_ann_partition_fallback_total` counts
queries that start paged ranking. `ferrosa_ann_paged_rows_total` counts
rows examined and `ferrosa_ann_paged_ranking_microseconds_total` includes
decoding and ranking. Divide the change in `ferrosa_ann_replica_microseconds_total`
by the change in `ferrosa_ann_replica_replies_total` over the same interval
for mean successful digest reply latency in microseconds.

### Cancelling reads

The v4 server advertises `FERROSA_CANCEL_READ=1` in SUPPORTED. A client
that echoes this in STARTUP can send a one-way OPTIONS frame on stream
-2 with a two-byte big-endian target stream ID. This opts into overload
responses at capacity so control frames stay readable. Keep the target
ID allocated until its original response arrives. A completed request
can win the race. Cancellation of a pending SELECT returns one ERROR
on the original stream. An unknown target has no effect.

Ordinary SELECT queries beginning with the SELECT keyword and prepared
SELECT executions can be interrupted outside transactions. Writes and
transaction control continue normally. Closing the connection cancels
these reads too. Cancellation is cooperative at async boundaries.

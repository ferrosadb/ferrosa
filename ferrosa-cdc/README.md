---
title: "ferrosa-cdc"
executive_summary:
  purpose: >-
    The change bus lets consumers observe a local write or a coordinated
    commit.
  critical_items:
    - >-
      A slow reader can lose events independently of other subscribers.
---

# ferrosa-cdc

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Which event did the subscriber see?

If the coordinator fails after one replica appends a mutation, a subscriber
to the [local stream](src/lib.rs) may see that append without knowing
whether the write reached quorum.

```mermaid
flowchart TD
    N0["Local append"] --> N1["WrittenOnNode"] --> N2["Bus"]
    N3["Coordinated commit"] --> N4["CommittedToCluster"] --> N2
    N2 --> N5["Subscriber"]
```

When a subscriber’s queue fills, the bus drops its oldest events. The
next receive reports `Lagged { skipped }`. [CQL subscription delivery](../ferrosa-cql/src/subscribe.rs)
reports the gap to the client.

The [server](../ferrosa/src/main.rs) installs a common bus on the engine.
Compare [commit-log publication](../ferrosa-storage/src/commitlog/) with
[coordinator publication](../ferrosa-cluster/src/write_path.rs) when a client
sees a local event first.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-storage](../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## The two streams

A subscription selects one stream. Open two subscriptions to follow both.

- `WrittenOnNode` reports local append events according to the commit-log
  sync policy. The append path skips this publication for batch entries.
- `CommittedToCluster` reports successful coordinated writes and Accord
  commits. The requested consistency level determines the acknowledgement
  threshold for an ordinary write.

The bus delivers events in publication order. Mutation timestamps travel with
events and can arrive out of order.

---

Previous · [Moving a row between groups](../ferrosa-view/README.md)

Next · [Subscription connections](../drivers/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

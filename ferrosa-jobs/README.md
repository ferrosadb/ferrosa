---
title: "ferrosa-jobs"
executive_summary:
  purpose: "Decide which job transitions and worker restarts are legal."
  critical_items:
    - "The caller must commit each decision against the state it read."
---

# ferrosa-jobs

Two workers claim one pending run. Both can compute the same transition.
Only a conditional storage commit can decide which worker owns the run.
[ferrosa-search](../ferrosa-search/src/connectors.rs) supplies the stored
status and stages the accepted change through its [deployment coordinator](../ferrosa-search/src/cluster.rs).

```mermaid
stateDiagram-v2
    Pending --> InProgress: Claim
    Pending --> Canceled: Cancel
    InProgress --> Canceling: Cancel
    InProgress --> Completed: Complete
    InProgress --> Error: Fail
    Canceling --> Canceled: Acknowledge cancellation
    Canceling --> Error: Fail
```

[Status::apply](src/lib.rs) rejects a second claim and every transition
out of a terminal state. The host chooses which transitions its protocol
can request.

## Connector clock

[The UTC clock](src/lib.rs) turns the minute and hour fields into bit
masks. It accepts numbers, lists, ranges and steps. The calendar fields
must allow every day. Five-field cron and six-field Quartz expressions
with zero seconds share the same calculation. A tick checks at most 25
hour slots, even after a long outage. It returns the latest due minute
only if it is newer than the stored cursor.

[The search coordinator](../ferrosa-search/src/connectors.rs) skips
unauthorized owners and connectors with an active run. It stages up to
16 due connectors per tick. A later tick picks up remaining work.

## Worker supervision

A child can be permanent, transient or temporary. A permanent child
qualifies for restart after any exit. A transient child qualifies after
an abnormal exit. A temporary child stays down.

| Strategy | Affected children |
| --- | --- |
| OneForOne | The failed child |
| OneForAll | The entire ordered group |
| RestForOne | The failed child and all later children |

The plan borrows the active child list. Stop siblings in reverse order,
then restart eligible children in start order. A temporary sibling stops
with the group and stays down. The plan computes ordering only. The host
must fence attempts, supervise processes and persist progress.

## Workspace connections

The crate depends on Serde. [ferrosa-search](../ferrosa-search/README.md)
uses the lifecycle for connector sync jobs and one-off tasks. A request
with `wait_for_completion=false` records a reindex task before returning
an ID. [WASM batches](../ferrosa-search/README.md#run-a-wasm-batch) use
the same task rows. Subscription replay, crash resumption
and dependency scheduling remain design work.

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

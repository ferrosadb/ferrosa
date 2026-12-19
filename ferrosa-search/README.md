---
title: "ferrosa-search"
executive_summary:
  purpose: >-
    Issue document writes and ranked searches through Ferrosa's HTTP listener.
  critical_items:
    - >-
      Search scans a bounded catalog on standalone nodes, pairs and Raft clusters.
---

# ferrosa-search

[Ferrosa internals](../README.md#contents) · [HTTP listener](../ferrosa/README.md#listeners--ports) · [Conformance tests](../bench/nmbrs/README.md#search-http-conformance)

## From a document to a ranked hit

A client sends `PUT /books/_doc/42` with a JSON document. The index mapping
determines which fields accept text, numbers, dates or booleans. A replacement
drops omitted fields. A partial update keeps them.

```mermaid
flowchart TD
    H["Graph HTTP listener"] --> A["Authentication and search access check"]
    A --> W["Validate mapping and document version"]
    W -.-> D["Standalone · local batch"]
    W -.-> L["Pair · primary"]
    L -.-> F["Read replica"]
    W -.-> T["Cluster · Accord"]
    T -.-> R["Partition replicas"]
    C["Catalog read for this request"] -.-> W
    A --> Q["Compile query and filters"]
    C -.-> Q
    Q --> R["Score matches and sort hits"]
    R -.-> P["Return the requested page"]
```

[Document writes](src/documents.rs) check both `if_seq_no` and
`if_primary_term` when supplied. The [storage adapter](src/store.rs)
stores each document and mapping in a separate row in
`ferrosa_search.records_v1`. One partition holds mappings and aliases.
Each index has a separate document partition. A new field and the document
that introduced it commit together.

## Ingest a document

Register a processor chain and select it on a single write or bulk request.

```http
PUT /_ingest/pipeline/names
{"processors":[{"lowercase":{"field":"name"}}]}

PUT /books/_doc/42?pipeline=names
{"name":"RIVER"}
```

[Pipeline execution](src/ingest.rs) runs before mapping validation. A bulk
request reuses one compiled chain. The same chain handles
`POST /_ingest/pipeline/names/_simulate` with a `docs` array of objects
containing `_source`. The current subset supports flat fields, lowercase,
uppercase, remove and a single named WORD or INT Grok capture. Unknown
processors fail registration. A chain has at most 32 processors.

## Connector jobs and search tasks

`PUT /_connector/feed` creates a connector definition. Posting
`{"id":"feed"}` to `/_connector/_sync_job` queues a run. An external worker
claims it with `PUT /_connector/_sync_job/{id}/_claim` and a
`worker_hostname`. A second claim conflicts. A cancellation request
can cancel pending work or mark a running job as canceling. The current
adapter accepts counters, check-ins and failure reports. It does not
fetch remote content or autonomously finish a run.

[Connector records](src/connectors.rs) and pipelines occupy a reserved
partition. The authenticated role owns each record. Search still requires
superuser access. The coordinator reads this partition for service requests
and writes that specify a pipeline. A connector cannot be deleted while
it has job records. Delete terminal jobs first.

## Schedule a connector

```http
PUT /_connector/feed/_scheduling
{"scheduling":{"full":{"enabled":true,"interval":"0 */5 * * * ?"}}}
```

Schedules require enforced authentication and a superuser login.
The listener checks the schedule each UTC minute. The example queues a
full sync every five minutes. The first field fixes seconds at zero.
The [clock](../ferrosa-jobs/README.md#connector-clock) also accepts
`*/5 * * * *`. Disable the schedule by sending the same interval with
`enabled` set to false. Existing jobs retain their state.

Each tick checks the owner's current login and superuser privileges.
An active job suppresses overlap. After downtime, the latest elapsed
minute produces one catch-up job. The coordinator submits the new row
and schedule cursor together. A read-only pair member cannot enqueue it.

## Query a one-off task

```http
POST /_reindex?wait_for_completion=false
{"source":{"index":"books"},"dest":{"index":"books-copy"}}
```

The response contains a `task` ID. Pass that value to `GET /_tasks/{id}`.
A pending task reports `completed: false`. After settlement, inspect
`response` or `error`. `GET /_tasks` and `GET /_cat/tasks?format=json`
list the caller’s active rows. A completed row stays queryable by ID
until its owner deletes it with `DELETE /_tasks/{id}`.

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Ledger
    participant Worker
    Client->>API: Submit background reindex
    API->>Ledger: Store pending task
    Ledger-->>API: Commit acknowledged
    API-->>Client: Task ID
    Worker->>Ledger: Read pending task and source
    Worker->>Ledger: Submit destination and result together
    Client->>API: Poll task by ID
    API->>Ledger: Read owned task
    API-->>Client: Status and result
```

[Execution](src/tasks.rs) uses the same [reindex](src/query.rs) as
the inline request. Omitting the parameter or setting it to true runs
inline. A listener admits four background requests. Each role can keep
256 task rows within the shared storage budget. Cancellation can win
before commit. A committed write cannot be undone by cancellation.

A client disconnect leaves the worker running. An interrupted node may
leave a pending row without a worker. Check the destination before
retrying an uncertain write. Automatic recovery of unfinished tasks is
pending. The current `_async_search` route returns a completed response.

## Batch writes and retries

The [NDJSON reader](src/documents.rs) consumes one header and its payload
at a time, up to 1,024 lines. A delete has no payload. Each bulk item gets
a status. A mapping error rejects that item. A malformed final header
rejects the request and discards every staged mutation.

```mermaid
sequenceDiagram
    participant Client
    participant Handler
    participant Catalog
    participant Accord
    Client->>Handler: POST /books/_bulk
    Handler->>Catalog: Load a bounded snapshot
    loop One action at a time
        Handler->>Catalog: Validate and stage the document
        Catalog-->>Handler: Item status
    end
    alt Invalid framing
        Handler-->>Client: HTTP 400, discard the batch
    else Complete cluster request
        Handler->>Accord: Commit reads and staged mutations
        Accord-->>Handler: Commit outcome
        Handler-->>Client: Results in request order
    end
```

The blocking worker and retry loop share the request through one `Arc`.
An aborted transaction can reuse the bytes. An uncertain commit cannot
safely replay a write. The [store](src/store.rs) keeps the row alive while
the size and mutation maps reference its clustering key. Partial updates
serialize the existing fields and patch into one storage cell before
moving the patch into the catalog.

[Query-based writes](src/query.rs) require an explicit query. A delete
marks matching documents as deleted. An update writes new versions without
running scripts. Reindexing copies live documents and mappings to a new
index. It leaves aliases on the source.

## Run a WASM batch

`POST /_jobs/_run` is a Ferrosa extension. It requires enforced authentication
and a login role with superuser privileges. Send a JSON object with `wasm`
containing a hex-encoded core WebAssembly binary and `records` containing
an array. Poll the returned task ID using the same role. A successful
response contains the emitted array in `response.records`.

The [guest ABI](../ferrosa-udf/README.md#one-off-job-abi) accepts at most
256 records and 16 KiB of encoded input or output. An optional `connector`
ID binds a single read of the caller's connector name, ID and target index.
Guests cannot open sockets, select another connector or access credentials.
A module that needs external side effects requires a separate host adapter.

## Request admission

The listener authenticates each request. Search checks superuser status and
password expiry before reading the catalog. A refresh must name one index
or alias. Flush and force merge are unsupported. Neither operation can
trigger storage maintenance through this listener.

## Find the owner of a document

`GET /_cat/master?format=json` returns the local node, the pair primary
or the elected Raft leader. A missing live leader returns 503.
`GET /_cat/nodes?format=json` lists local membership. A node can remain
a member while unreachable. Neither response exposes internode addresses.

`POST /books/_search_shards` resolves an alias before hashing the document
partition key. The [coordinator](src/cluster.rs) asks the write path for
the replicas responsible for that token. The [response](src/discovery.rs)
describes one logical shard. Its first copy carries the primary label.
In a Raft deployment that label does not confer write authority.

## Inspect work on one node

`GET /_cat/thread_pool/*?format=json` lists registered blocking pools on
the receiving node. Select pools by name or comma-separated patterns with
`*`. The [pool counters](../ferrosa-common/README.md#blocking-pool-counters)
report admission capacity as `size`, permits held as `active` and callers
waiting for a permit as `queue`. A permit holder may still be waiting
for a runtime thread. The response omits unavailable rejection counts.

`GET /_nodes/_local/usage/rest_actions` counts authorized attempts since
the listener started. The [action table](src/usage.rs) covers document
operations, bulk, count, search, point-in-time open and close, and both
local diagnostics. The counters include failed attempts and omit raw paths,
document IDs and query strings. A request to `/_nodes/_local/usage/_all`
returns the same supported counters.

## Page through a stable index

Open a point in time on one index or alias. Send every page and the close
request to the same coordinator with the same credentials.

```http
POST /books/_pit?keep_alive=1m

POST /_search
Content-Type: application/json

{"pit":{"id":"OPEN_RESPONSE_ID","keep_alive":"1m"},"size":7,"sort":["_shard_doc"]}
```

Use the returned `pit_id` on the next request. Copy the last hit’s entire
`sort` array into `search_after`. A snapshot ordinal breaks ties when two
documents have the same sort value. Inserts and deletes after open do
not change the snapshot. Close it with `DELETE /_pit` and a JSON body
containing the ID, for example `{"id":"OPEN_RESPONSE_ID"}`.

The [registry](src/pit.rs) holds up to 32 views and 64 MiB of encoded
index data per listener. Decoding and query execution require additional
memory. Each renewal stops at five minutes from open. Closing a view
removes its handle immediately. In-flight readers retain the bytes until
the last reader finishes. Open and lookup reclaim expired slots.

A restart, different owner, changed admission epoch or Raft term invalidates
the handle. After a 404, open a fresh view and restart pagination. A 429
means the listener has reached its slot or byte limit.

## Replication

The [HTTP handler](src/cluster.rs) reads the current deployment from
[SessionCore](../ferrosa-session/README.md) on every request. The schema
and partition keys stay the same when nodes join.

| Deployment | Reads | Writes |
| --- | --- | --- |
| Standalone | Local storage | Atomic commit-log batch |
| Pair | Local copy on either node | Primary only. The default `ALL` requires both nodes. |
| Raft cluster | Quorum of each partition’s replicas | One Accord transaction per request, including successful bulk items |

On first pair formation the [pair controller](../ferrosa-cluster/src/controller/pair.rs)
selects the lower host UUID as primary. Run [authenticated
`ferrosa-ctl add-node`](../ferrosa-ctl/README.md#add-a-replica-to-an-existing-node)
on the existing node to allocate a higher UUID for a fresh replica. The primary sends schema and catch-up data to the follower.
A missed heartbeat never promotes the follower. Fence the former primary before
using the existing operator promotion procedure. The controller refuses
promotion while it still considers the other member connected. The
[promotion test](../bench/nmbrs/cluster_search.py) restarts the survivor
after fencing the primary to clear that connection. Promotion retains RF 2.
An explicit `X-Ferrosa-Consistency: ONE` on the pair primary allows a write
without a second acknowledgement. A failure can then lose the unreplicated write.

In a cluster, Raft elects the schema leader. The request coordinator takes
an Accord snapshot, reads the partitions and stages changes. Each write
registers the snapshot barrier and commit marker alongside its data keys.
A later snapshot waits for earlier writes to apply.

Accord checks the read set at commit. After a confirmed abort the coordinator
waits a randomized interval and reads fresh versions. It returns HTTP 409
after eight conflicted attempts. An uncertain outcome returns HTTP 503
without an automatic retry.

### Two data centers

The default `ferrosa_search` keyspace uses `SimpleStrategy` with RF 3.
For two sites with three nodes each, configure `NetworkTopologyStrategy`
with three copies in each site. Each site elects its own Raft leader.
Two local votes form a Raft majority. A search write uses **one Accord
transaction** across all six replicas. The slow path needs four votes.
Three votes from one site alone cannot commit a write. The coordinator
contacts replicas directly, so one client request can send multiple
messages across the network between sites.

The [placement code](src/multidc.rs) uses the local token ring and remote
host IDs from the cluster peer registry. This preview requires full replication
at each configured site. The replica count must match the number of hosts
in each site. Finish bootstrap and data movement before serving traffic.
If the coordinator cannot resolve the full set, it returns HTTP 503.
A global quorum does not guarantee a majority in every data center.

`GET /_cluster/health` reports Raft voters, majority, leader and term under
`ferrosa.raft`. `ferrosa.accord` reports read, fast and slow quorum thresholds.
`ferrosa.reachable_by_dc` counts hosts the coordinator can reach.
The cross-DC relay counters cover the whole node. They measure relay
activity independently of the votes for a search write.

For a `match` query on a text field, the [query compiler](src/query.rs)
counts how many documents contain each term. The [BM25 scorer](../ferrosa-index/src/fulltext/scoring.rs)
uses those counts, term frequency and field length to rank the matches.
Aggregations run before pagination. A page of ten hits can describe a
hundred matching documents.

## First request

Enable search and require authentication on each node, then restart the server.

```toml
[cql]
auth_enabled = true

[graph]
enabled = true
bind = "127.0.0.1:7474"

[search]
enabled = true
```

Search shares the graph HTTP listener and its authentication, body limits
and TLS settings. The listener uses the CQL authentication policy. You can
also set `FERROSA_AUTH_ENABLED=true`, `FERROSA_GRAPH_ENABLED=true` and
`FERROSA_SEARCH_ENABLED=true`. Remove the deprecated `FERROSA_AUTH_DISABLED`
and `[cql].auth_disabled` overrides. They take precedence over the policy.

With authentication enabled, search requires HTTP Basic credentials for
a superuser whose password is current. Missing credentials return HTTP 401.
Use HTTPS outside loopback. With authentication disabled, anyone who can
reach the listener can read and write search data.

```sh
base=http://127.0.0.1:7474
curl -u ferrosa_admin -X PUT "$base/books" --json '{"mappings":{"properties":{"title":{"type":"text"}}}}'
curl -u ferrosa_admin -X PUT "$base/books/_doc/42" --json '{"title":"Blue river guide"}'
curl -u ferrosa_admin "$base/books/_search" --json '{"query":{"match":{"title":"river"}}}'
```

## Compatibility boundary

The [nmbrs workload](../bench/nmbrs/workloads/search_coverage.yaml) exercises
a subset of the Elasticsearch 8.17 REST API. Ferrosa reports its own identity.
Clients requiring Elasticsearch product identification can reject the server.

- Search is disabled by default. During a topology transition a request can return 503.
- Standalone and pair requests serialize locally to protect read-modify-write
  operations. Cluster requests use Accord conflict checks. Each search snapshot
  still holds the bounded catalog in memory. Completed writes are searchable
  immediately. Refresh has no additional work to do.
- The [v8 comparison](../bench/nmbrs/README.md#elasticsearch-v8-api-inventory)
  separates successful requests from errors. [Input validation](src/validation.rs)
  can reject requests for services Ferrosa does not implement.
- [HTTP projections](src/api.rs) support integer constants in SQL SELECT
  and ES|QL ROW expressions. Inline search templates accept literal JSON.
  Async submission executes to completion without a stored search handle.
  Term vectors report frequencies. Token positions and offsets are unavailable.
- The catalog holds at most 10,000 records and 64 MiB of serialized values.
  Mappings and deleted document versions count toward those limits.
  Deleting an index removes its records.
- The supported mappings are flat. Date ranges compare strings in lexical
  order. Sort supports one field. The query-string parser handles a subset
  of the syntax. Analyzer behavior and relevance scores can differ.
- Search owns its document data. Existing CQL and SQL tables are outside
  the search catalog.

## Workspace connections

- **Direct dependencies** · [ferrosa-udf](../ferrosa-udf/README.md), [ferrosa-jobs](../ferrosa-jobs/README.md), [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-session](../ferrosa-session/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md)

Next · [From a triple pattern to bindings](../ferrosa-sparql/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

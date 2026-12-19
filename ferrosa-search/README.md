---
title: "ferrosa-search"
executive_summary:
  purpose: >-
    Issue document writes and ranked searches through Ferrosa's HTTP listener.
  critical_items:
    - >-
      Search uses CQL point reads and streams document partitions across deployment modes.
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
    C["Mappings and sequence checkpoints"] -.-> W
    A --> Q["Compile query and filters"]
    C -.-> Q
    Q -.-> S["Stream one index through the CQL read path"]
    S --> K["Keep the best hits in a heap"]
    S --> G["Reduce aggregations"]
    K -.-> P["Return the requested page"]
    G -.-> P
```

[Document writes](src/documents.rs) check both `if_seq_no` and
`if_primary_term` when supplied. The [storage adapter](src/store.rs)
stores each document and mapping in a separate row in
`ferrosa_search.records_v1`. One partition holds mappings and aliases.
Each index has a separate document partition. A new field and the document
that introduced it commit together.

A [document lookup](src/scan.rs) reads one clustering key through
[the CQL write path](../ferrosa-cluster/src/write_path.rs). A bulk request
keeps its own changes so repeated IDs see earlier actions in the batch.
The mapping row records the next sequence number. The first write to an
older index scans its rows once to establish that checkpoint.

A search starts the CQL fragment stream at the document partition and
stops at the next key. The legacy range coordinator uses exclusive clustering
cursors. Both paths request quorum in a cluster. A count increments one
counter. A [ranked query](src/query.rs) keeps at most `from + size` hits.
Search returns the exact match count by default. With `track_total_hits: false`
the scan skips the counter and omits `hits.total`. Sorting and aggregations
still see every matching document. Numeric thresholds are unsupported.

BM25 reads field statistics before scoring. [Numeric aggregations](src/aggregation.rs)
keep one accumulator per field. Terms spill sorted counts to temporary
files, then merge equal keys before selecting the largest buckets.

## How many clauses must match?

The [query compiler](src/query.rs) resolves `minimum_should_match` once
before the scan. With five optional clauses, `75%` requires three matches.
`-25%` permits one miss and therefore requires four. The conditional rule
`2<-25% 9<-3` requires every clause up to two, allows a quarter of the
clauses to miss through nine, then allows three misses.

A Boolean query containing only `should` clauses still requires a match
when the threshold is zero. Add a required `filter` and those clauses
become optional by default. A `constant_score` filter assigns the same
boost to every match, including when that boost is zero.

For analyzed text, `zero_terms_query: "all"` matches every document when
analysis leaves no terms. The default matches none. Term, prefix and
wildcard queries support ASCII case folding with `case_insensitive`.
Backslashes quote wildcard characters. The [regression workload](../bench/nmbrs/README.md#query-regressions)
checks these rules against Elasticsearch 8.19.0.

## Searching a recipe

The [recipe examples](../bench/nmbrs/README.md#application-workloads)
store each ingredient as a separate string. An `and` match for two words
can find one in each ingredient. A phrase match requires both words in the
same ingredient. The reader analyzes one value at a time and counts each
term once per document for document frequency. A terms aggregation counts
a repeated tag once per recipe.

Text and keyword arrays preserve their original order and nulls in
`_source`. An empty array or an array containing only nulls does not satisfy
`exists`. Sorting requires a single value. Use numeric preparation time
for recipe pagination.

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
    Handler->>Catalog: Read mappings and sequence checkpoints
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
safely replay a write. The [store](src/store.rs) indexes each staged
row by its existing clustering bytes. Partial updates serialize the old
fields and the patch directly into a storage cell.

[Reindex](src/query.rs) copies live documents and mappings to a new index.
Aliases stay on the source. Update and delete by query stream a replacement
partition, preserving unchanged rows. An update advances versions without
running scripts. A delete retains the document version with an empty source.

The writer flushes each private partition at 256 rows or 1 MiB of payload,
whichever comes first. The last document can cross the byte threshold.
Standalone and pair deployments use CQL batches. Clusters use Accord.
A final commit validates the metadata snapshot and publishes the partition
key with the checkpoint. A conflict discards the private generation.

Reclamation runs after publication or a confirmed abort. A crash, failed
cleanup or uncertain commit can leave unreachable rows. Recovery does not
yet sweep these generations. Rewrites require space for both versions.
Upgrade all Search listeners together. Older listeners use index names
as partition keys and cannot resolve a new generation.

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
metadata per listener. Opening a view streams documents into a private
temporary file before snapshot validation. Each search reopens the file
with its own cursor. Budget local disk for each open copy. Closing the
view removes its handle immediately. The last reader releases the file.
Open and lookup reclaim expired slots. Renewal stops five minutes after open.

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

Search passes that placement to the node’s [CQL coordinator](../ferrosa-cluster/README.md#streaming-across-data-centers).
Point lookups and scans use the same replicas. The local Raft ring stays
unchanged while the coordinator routes replies from both sites.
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
  operations. Cluster requests validate the shared metadata
  partition with Accord, so writes to unrelated indexes can conflict.
  Completed writes are searchable
  immediately. Refresh has no additional work to do.
- The [v8 comparison](../bench/nmbrs/README.md#elasticsearch-v8-api-inventory)
  separates successful requests from errors. [Input validation](src/validation.rs)
  can reject requests for services Ferrosa does not implement.
- [HTTP projections](src/api.rs) support integer constants in SQL SELECT
  and ES|QL ROW expressions. Inline search templates accept literal JSON.
  Async submission executes to completion without a stored search handle.
  Term vectors report frequencies. Token positions and offsets are unavailable.
- Document count and serialized dataset size have no Search quota.
  The result window is 10,000 hits. Use a point in time and `search_after`
  for deeper pagination. Metadata and selected service records still load
  into memory. [Scale checks](../bench/nmbrs/README.md#search-scale) measure
  server RSS separately for loading, counting and ranking.
- The supported mappings are flat. Date ranges compare strings in lexical
  order. Sort supports one field. The query-string parser supports explicit `OR` between conjunctions and handles a subset
  of the syntax. Analyzer behavior and relevance scores can differ.
- Search owns its document data. Existing CQL and SQL tables are outside
  the search catalog.

The reader uses `futures` for CQL fragments and `tempfile` for disk-backed
views and sorted aggregation runs.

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

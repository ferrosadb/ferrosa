---
title: "ferrosa-search"
executive_summary:
  purpose: >-
    Issue document writes and ranked searches through Ferrosa's HTTP listener.
  critical_items:
    - >-
      This opt-in preview requires a standalone node. It scans a bounded catalog.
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
    W -.-> S["Storage engine · atomic batch"]
    S -->|accepted| C["In-memory catalog"]
    A --> Q["Compile query and filters"]
    C -.-> Q
    Q --> R["Score matches and sort hits"]
    R -.-> P["Return the requested page"]
```

[Document writes](src/documents.rs) check both `if_seq_no` and
`if_primary_term` when supplied. The [storage adapter](src/store.rs)
stores each document and mapping in a separate row in
`system_ferrosa_search.records_v1`. A mapping inferred from a new field
and the document that introduced it share one atomic batch. The in-memory
catalog changes only after the storage engine accepts the batch. Restart
rebuilds the catalog from the table after commit-log replay.

For a `match` query on a text field, the [query compiler](src/query.rs)
counts how many documents contain each term. The [BM25 scorer](../ferrosa-index/src/fulltext/scoring.rs)
uses those counts, term frequency and field length to rank the matches.
Aggregations run before pagination. A page of ten hits can describe a
hundred matching documents.

## First request

Enable search in the standalone server's configuration and restart it.

```toml
[graph]
enabled = true
bind = "127.0.0.1:7474"

[search]
enabled = true
```

The environment equivalents are `FERROSA_GRAPH_ENABLED=true` and
`FERROSA_SEARCH_ENABLED=true`. TOML takes precedence. Search shares graph
HTTP authentication, body limits and TLS. With authentication enabled, use
a superuser whose password is current. Use HTTPS when TLS is configured.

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

- Search is disabled by default. A configured seed list prevents startup
  with search enabled. Leaving standalone mode makes search return HTTP 503.
- Each request runs under one catalog lock. Searches scan documents in memory.
  Writes are immediately searchable. Refresh has no additional work to do.
- The catalog holds at most 10,000 records and 64 MiB of serialized values.
  Mappings and deleted document versions count toward those limits.
  Deleting an index removes its records.
- The supported mappings are flat. Date ranges compare strings in lexical
  order. Sort supports one field. The query-string parser handles a subset
  of the syntax. Analyzer behavior and relevance scores can differ.
- Search owns its document data. Existing CQL and SQL tables are outside
  the search catalog.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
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

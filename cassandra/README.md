---
title: "Vendored Apache Cassandra CQL examples"
executive_summary:
  purpose: >-
    The driver suite runs upstream CQL examples against Ferrosa.
  critical_items:
    - >-
      Keep the upstream revision with the examples.
---

# Vendored Apache Cassandra CQL examples

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Reading an upstream example as a test

A documented CQL example can depend on a keyspace or table created several
statements earlier. When one example fails, start with the first statement that
diverged. Otherwise a missing table can look like a dozen unrelated syntax
failures.

```mermaid
flowchart LR
    N0["CQL example"] --> N1["Python runner"] --> N2["Ferrosa"] --> N3["Observed response"]
```

Compare the [vendored statements](doc/modules/cassandra/examples/CQL/) with the
[driver test](../tests/drivers/python/test_cassandra_cql_examples.py). This
checks the client-facing language. The [on-disk
fixtures](../ferrosa-sstable/tests/fixtures/cassandra_snappy/README.md) exercise
a separate compatibility boundary.

## Upstream source and revision

`doc/modules/cassandra/examples/CQL/` holds the official CQL example snippets from
Apache Cassandra, used by `tests/drivers/python/test_cassandra_cql_examples.py` to
validate ferrosa's wire-level CQL compatibility by executing each statement
against a live node.

- **Source:** https://github.com/apache/cassandra (branch `cassandra-5.0`)
- **Commit:** ffe7f761b8a0bc170d7cacedc53c5e0607847d25
- **License:** Apache License 2.0 — https://github.com/apache/cassandra/blob/trunk/LICENSE.txt

Files are unmodified upstream examples vendored for offline/reproducible testing.
Refresh via a sparse checkout of that path.

---

Previous · [Where the expected reply comes from](../bench/nmbrs/README.md)

Next · [Giving each lab node its share](../scripts/cassandra-lab/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

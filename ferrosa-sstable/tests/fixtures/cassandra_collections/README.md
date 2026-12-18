---
title: "cassandra_collections fixture"
executive_summary:
  purpose: >-
    The fixture shows how Cassandra stores an assignment to a collection.
  critical_items:
    - >-
      Storage order can differ from declaration order.
---

# cassandra_collections fixture

[Ferrosa internals](../../../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Collection replacement and tombstones

Replace a set containing three entries with a set containing one. Writing just
the surviving entry leaves two stale members. A collection-level deletion marker
lets the reader distinguish a replacement from a single element update.

```mermaid
flowchart LR
    N0["Collection assignment"] --> N1["Deletion marker"] --> N2["Element cells"]
```

Compare the table declaration below with [the compatibility
test](../../cassandra_compat.rs). The physical column order differs from the
declaration order. A reader that assumes they match can attach valid bytes to
the wrong collection.

## Collection schema and bytes

Real Cassandra 5.0 (`nb-big` format, uncompressed) SSTable `Data.db` for:

```sql
CREATE TABLE test.collections (pk text PRIMARY KEY, l list<int>, s set<text>, m map<text,int>)
  WITH compression = {'enabled':'false'};
INSERT INTO test.collections (pk,l,s,m)
  VALUES ('row1',[10,20,30],{'a','b','c'},{'k1':1,'k2':2});
```

Storage column order is alphabetical: `l`, `m`, `s`. A plain collection INSERT
sets the row's `HAS_COMPLEX_DELETION` flag (each collection column carries a
complex `DeletionTime`). Used by `cassandra_compat.rs::read_real_cassandra_collections`
to prove ferrosa parses real Cassandra complex-column cells.

---

Previous · [Testing a rolling upgrade one frame at a time](../../../../ferrosa-net/tests/fixtures/capnp/README.md)

Next · [Finding a field by position](../cassandra_udt/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../../../LICENSE). See [NOTICE](../../../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

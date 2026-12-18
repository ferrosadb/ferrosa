---
title: "cassandra_udt fixture"
executive_summary:
  purpose: >-
    This fixture shows how a reader identifies fields in a user-defined type.
  critical_items:
    - >-
      The cell path contains the field position.
---

# cassandra_udt fixture

[Ferrosa internals](../../../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Finding a field by position

Street and ZIP code belong to one address, but a non-frozen address can store
each field separately. The reader needs to know which field it has reached
before it can interpret the value bytes. A ZIP code treated as text could look
like a corrupt street.

```mermaid
flowchart LR
    N0["Cell path"] --> N1["Field number"] --> N2["Declared type"] --> N3["Decoded value"]
```

Read the paths in [the fixture test](../../cassandra_compat.rs) against the type
declaration below. Compare them with [collection
cells](../cassandra_collections/README.md), where the path identifies an element
instead of a field number.

## Address schema and field paths

Real Cassandra 5.0 (`nb-big`, uncompressed) `Data.db` for a NON-FROZEN UDT column:

```sql
CREATE TYPE test.addr (street text, zip int);
CREATE TABLE test.udt_tbl (pk text PRIMARY KEY, a addr) WITH compression={'enabled':'false'};
INSERT INTO test.udt_tbl (pk, a) VALUES ('row1', {street:'main', zip:12345});
```

A non-frozen UDT is a COMPLEX column: each field is a cell whose cell-path is a
2-byte big-endian field position (`uvint(2)+[00 00]` = field 0, `uvint(2)+[00 01]`
= field 1), value length-prefixed. A plain INSERT sets HAS_COMPLEX_DELETION.
Used by cassandra_compat.rs::read_real_cassandra_udt.

---

Previous · [Collection replacement and tombstones](../cassandra_collections/README.md)

Next · [Why a file has one more offset than expected](../cassandra_snappy/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../../../LICENSE). See [NOTICE](../../../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

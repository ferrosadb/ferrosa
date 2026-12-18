---
title: "ferrosa-sparql"
executive_summary:
  purpose: >-
    The SPARQL endpoint matches RDF triples and formats the resulting variable
    bindings.
  critical_items:
    - >-
      Term identity affects which bindings can join.
---

# ferrosa-sparql

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## From a triple pattern to bindings

In `SELECT ?s WHERE { ?s <urn:station> <urn:west> }`, the predicate and object
are known. Each matching subject supplies a possible binding for `?s`. Add a
second pattern using the same variable and the two matches have to agree on the
subject.

```mermaid
flowchart LR
    N0["SPARQL"] --> N1["Algebra"] --> N2["Triple lookup"] --> N3["Bindings"] --> N4["Result format"]
```

Follow the [planner](src/planner.rs) into the [triple
store](src/triple_store.rs), then the [result writer](src/results.rs). An IRI
and a string literal can look identical when printed without their type. Losing
that distinction before matching changes which rows join. Changing the output
format should leave the bindings intact.

The [property path evaluator](src/property_path.rs) has to handle more than a
single edge. Compare [aggregate tests](tests/count_aggregate.rs) with [JSON
result tests](tests/json_results12.rs) to separate errors in matching from
errors in rendering.

## Workspace connections

- **Direct dependencies** · [ferrosa-cluster](../ferrosa-cluster/README.md), [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-net](../ferrosa-net/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)
- **Used by** · [ferrosa](../ferrosa/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Finding the next neighbor](../ferrosa-graph/README.md)

Next · [Sandbox limits on guest code](../ferrosa-udf/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

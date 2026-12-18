---
title: "ferrosa-loadgen"
executive_summary:
  purpose: >-
    The load generator checks whether a storage workload leaves the expected
    data behind.
  critical_items:
    - >-
      A high operation rate can hide a stale result.
---

# ferrosa-loadgen

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Separating fast writes from correct reads

Write tick 7, overwrite it, then delete it. A run that counts three successful
operations can still miss a bug that brings the first value back after
compaction. The load generator keeps an expected state so the last read can
catch that failure.

```mermaid
flowchart TD
    N0["Generated operations"] --> N1["Engine"] --> N2["Observed rows"]
    N0 --> N3["Ground truth"] --> N4["Comparison"]
    N2 --> N4
```

Follow [generation](src/generator.rs), [ground truth](src/ground_truth.rs) and
[integrity checks](src/integrity.rs). Keep the workload mix with the result. A
write-heavy run creates different compaction pressure from a read-heavy run even
at the same operation rate.

Compare [the local workload](tests/ucs_load_test.rs) and [the object-store
variant](tests/ucs_load_s3_test.rs). Record which storage path ran before
comparing results. The engine workload excludes client protocol costs.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-cql](../ferrosa-cql/README.md), [ferrosa-schema](../ferrosa-schema/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Diagnosing a failed CQL connection](../ferrosa-ctl/README.md)

Next · [Which tests ran in CI](../scripts/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

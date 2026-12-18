---
title: "ferrosa-worker"
executive_summary:
  purpose: >-
    This standalone executable defines how a command-line task and its result
    are encoded.
  critical_items:
    - >-
      IndexBuild is a stub. Use the index builder service for real builds.
---

# ferrosa-worker

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Why IndexBuild returns a failure

[main.rs](src/main.rs) decodes the JSON task descriptor. The `IndexBuild`
handler returns a failed `TaskResult` without writing a sidecar.

```mermaid
flowchart LR
    N0["Argument"] --> N1["TaskDescriptor"] --> N2["IndexBuild"] --> N3["Failure result"]
```

The [HTTP builder](../ferrosa-index-builder/README.md) runs remote index builds.

The [CLI tests](tests/cli_test.rs) exercise the process boundary. Keep standard
output available for the structured result and send diagnostic logs to standard
error.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Building beside the object store](../ferrosa-index-builder/README.md)

Next · [Moving a row between groups](../ferrosa-view/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

---
title: "ferrosa-view"
executive_summary:
  purpose: >-
    The view library computes how a change to a base row affects a materialized
    view.
  critical_items:
    - >-
      The library has no runtime consumer in this workspace.
---

# ferrosa-view

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Moving a row between groups

In a view keyed by region and sensor, move sensor west from region A to B.
Writing the new entry alone leaves a phantom in A. The transition requires both
the prior row and its replacement. If the new region is null, there is no
complete view key and only the removal remains.

```mermaid
flowchart LR
    N0["Prior key"] --> N1["Delete old entry"]
    N2["Next key"] --> N3["Insert new entry"]
```

Work through `compute_view_delta` in [delta.rs](src/delta.rs) after reading the
[validation rules](src/validate.rs). The function computes changes in memory. No
runtime crate currently consumes this library to maintain the view. Obtaining a
consistent before-image and committing both changes would be responsibilities of
the caller.

Read [the metadata types](src/metadata.rs) to see where a projected column comes
from. The delta calculation handles structural changes. A database still needs
to read the old row, order concurrent mutations and apply the result.

## Workspace connections

- **Direct dependencies** · [ferrosa-schema](../ferrosa-schema/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

---

Previous · [Why IndexBuild returns a failure](../ferrosa-worker/README.md)

Next · [Which event did the subscriber see?](../ferrosa-cdc/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

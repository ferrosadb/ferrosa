---
title: "ferrosa-index-builder"
executive_summary:
  purpose: >-
    The builder creates index files on another machine using shared object
    storage.
  critical_items:
    - >-
      Both processes need access to the same source generation.
---

# ferrosa-index-builder

[Ferrosa internals](../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Building beside the object store

An engine can hand off the expensive part of an index build once the input
components are reachable by the builder. A local path on the database node is
useless to a process on another machine. The shared object names identify the
input, and the index definition tells the worker how to interpret it.

```mermaid
flowchart LR
    N0["SSTable objects"] --> N1["Builder"] --> N2["LocalBackend"] --> N3["Sidecar objects"]
```

Read the [HTTP service](src/server.rs) and [build worker](src/worker.rs)
together. The remote process reuses the storage crate’s local implementation.
When debugging a missing index, separate failure to fetch the source, failure to
construct the sidecar and failure to make the output available to the engine.

The [worker](src/worker.rs) stages components in a temporary directory. Include
scratch space when sizing a worker. Remote capacity can remove CPU pressure from
the server while adding transfer and staging time.

## Workspace connections

- **Direct dependencies** · [ferrosa-common](../ferrosa-common/README.md), [ferrosa-index](../ferrosa-index/README.md), [ferrosa-sstable](../ferrosa-sstable/README.md), [ferrosa-storage](../ferrosa-storage/README.md)

[Cargo manifest](Cargo.toml) · [Source](src/)

## Who starts a build?

In push mode the engine sends a build request to the service with a bearer
token. Authentication happens before dispatch. If the service accepts the
request, inspect the build status in its response before assuming an artifact
exists.

In pull mode, the [manifest watcher](src/pull.rs) looks for files that lack
sidecars and enqueues the work itself. This is the path to inspect when the
engine’s index backend is off and an external builder owns the work.

| Route | Method | Body / Response |
|-------|--------|-----------------|
| `/internal/index/build` | POST | `BuildRequest` JSON in; `BuildResponse` JSON out, **always HTTP 200** for app-level outcomes |
| `/health` | GET | `{status, workers_active, jobs_completed, jobs_failed}` |

`BuildResponse.status` is `"completed"` or `"failed"`; the engine treats HTTP
5xx as a transport error and `status: "failed"` as an application error. A
`completed` vector/quantized build carries an `artifact_manifest_entry`; sidecar
builds carry `sidecar_s3_path` + `entries_built`.

---

Previous · [Filtering stale index hits](../ferrosa-index/README.md)

Next · [Why IndexBuild returns a failure](../ferrosa-worker/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../LICENSE). See [NOTICE](../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

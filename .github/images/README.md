---
title: "Linux glibc builder"
executive_summary:
  purpose: >-
    The Linux build image determines which glibc interfaces the linker can use.
  critical_items:
    - >-
      Verify the finished binary against the target runtime.
---

# Linux glibc builder

[Ferrosa internals](../../README.md#contents) · [Database documentation](https://www.ferrosa.ai/productdocs/database/getting-started.html)

## Why the builder matters on an older host

A binary can pass every test on the build host and fail before reaching main on
another machine. A reference to a newer glibc symbol is enough. The
[Containerfile](glibc.Containerfile) sets the environment that the linker sees,
so the builder is part of the release compatibility story.

```mermaid
flowchart LR
    N0["Pinned image"] --> N1["Linux build"] --> N2["Binary"] --> N3["Runtime check"]
```

Compare the image digest with the toolchain used by [CI](../workflows/ci.yml). A
successful compiler smoke test checks the image. Inspecting the resulting
executable checks the artifact that a user receives.

## Building for glibc 2.35

The release floor is glibc 2.35. Build the Ubuntu 22.04 toolchain image
from the repository root on a Linux builder with Podman and Skopeo.

```sh
podman build --platform linux/amd64 -f .github/images/glibc.Containerfile \
  -t localhost/ferrosa-glibc:ubuntu-22.04 .github/images
podman run --rm --network none localhost/ferrosa-glibc:ubuntu-22.04 \
  bash -ec 'getconf GNU_LIBC_VERSION; git --version; capnp --version; gcc --version'
skopeo copy --dest-compress --dest-compress-format gzip \
  containers-storage:localhost/ferrosa-glibc:ubuntu-22.04 dir:./glibc-layout
```

The base digest is pinned. Ubuntu packages follow signed indexes at build
time, so record the resulting image digest for every build. Publish through
the installer service image catalog with repository name `linux` and tag
`ubuntu-22.04-amd64`. The pull reference will be
`downloads.ferrosa.ai/linux@sha256:<published digest>`. Registry objects
are served under `/v2/linux/`. The `/linux/deb/` package archive is separate.

Before changing CI, pull the digest from the public origin on a clean runner,
repeat the smoke test, and verify the release binary's glibc floor. Then
replace the CI base and remove the package bootstrap together. The current
CI job uses the upstream base through a mirror until that verification passes.
The amd64 image cannot replace the arm64 release builder.

---

Previous · [Which tests ran in CI](../../scripts/README.md)

Next · [Where the expected reply comes from](../../bench/nmbrs/README.md)

---

Copyright (C) 2026, Ferrosa, Inc.

Licensed under the [Apache License, Version 2.0](../../LICENSE). See [NOTICE](../../NOTICE).

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

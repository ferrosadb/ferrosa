# Linux glibc builder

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

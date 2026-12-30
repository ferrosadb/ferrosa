#!/usr/bin/env bash
# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Offer a tarball built from this checkout as if it were the latest release.
#
# The setup tutorials run the installer exactly as a reader does. This writes
# OUT/prelude for `scripts/docs/doc_blocks.py run --prelude`, which makes the
# installer, the "latest release" answer, the tarball and SHA256SUMS come from
# this checkout. The installer itself is not told about any of it.
#
# Usage: docs-release-feed.sh ferrosa-<tag>-<target>.tar.gz OUT
set -euo pipefail

[[ $# -eq 2 ]] || { echo "usage: $0 ferrosa-<tag>-<target>.tar.gz OUT" >&2; exit 2; }
name="$(basename "$1")"
if [[ ! "$name" =~ ^ferrosa-(v.+)-(aarch64|x86_64)-.+\.tar\.gz$ ]]; then
  echo "ERROR: $name is not named ferrosa-<tag>-<target>.tar.gz" >&2
  exit 2
fi
tag="${BASH_REMATCH[1]}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mkdir -p "$2"
out="$(cd "$2" && pwd)"

cp "$1" "$out/$name"
cp "$root/install/install.sh" "$out/install.sh"
# The installer reads the tag from the address that "latest" redirects to.
mkdir -p "$out/tag"
echo "stands in for the page of release $tag" > "$out/tag/$tag"
if command -v sha256sum > /dev/null; then
  (cd "$out" && sha256sum "$name" > SHA256SUMS)
else
  (cd "$out" && shasum -a 256 "$name" > SHA256SUMS)
fi
releases="https://github.com/ferrosadb/ferrosa/releases/download/$tag"
cat > "$out/prelude" <<EOF
serve https://www.ferrosa.ai/install.sh install.sh
serve https://github.com/ferrosadb/ferrosa/releases/latest tag/$tag
serve $releases/$name $name
serve $releases/SHA256SUMS SHA256SUMS
EOF
echo "wrote $out/prelude for $tag"

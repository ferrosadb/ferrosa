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

# musl-build.sh — Build, verify, and strip static musl binaries.
# Matches CI's "Static Build (musl)" stage exactly.
set -euo pipefail

TARGET="x86_64-unknown-linux-musl"
RELEASE_DIR="target/$TARGET/release"

echo "=== Building musl static binaries ==="
cargo build --release --target "$TARGET" -p ferrosa -p ferrosa-ctl

echo "=== Verifying statically linked ==="
file "$RELEASE_DIR/ferrosa"
file "$RELEASE_DIR/ferrosa" | grep -qE "statically linked|static-pie linked|static"

echo "=== Stripping ==="
strip "$RELEASE_DIR/ferrosa" "$RELEASE_DIR/ferrosa-ctl"
echo "ferrosa:     $(du -h "$RELEASE_DIR/ferrosa" | cut -f1)"
echo "ferrosa-ctl: $(du -h "$RELEASE_DIR/ferrosa-ctl" | cut -f1)"

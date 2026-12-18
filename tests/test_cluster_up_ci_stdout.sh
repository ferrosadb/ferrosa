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

# Regression test: the CI cluster bootstrap's stdout is consumed as GITHUB_ENV.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="${SCRIPT_DIR}/../scripts/test-cluster-up-ci.sh"

grep -Eq '^        "\$\{REPO_ROOT\}" >&2$' "$SCRIPT" || {
    echo "docker build output must stay off stdout" >&2
    exit 1
}
pull_pattern="^        if docker pull \"\\\$image\" >&2; then$"
grep -Eq "$pull_pattern" "$SCRIPT" || {
    echo "docker pull output must stay off stdout" >&2
    exit 1
}
grep -Eq '^    up -d >&2$' "$SCRIPT" || {
    echo "docker compose output must stay off stdout" >&2
    exit 1
}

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

# Point this package at an Aeneas Lean backend.
#
# The backend is not vendored: it is the same release the extraction was produced with, so it comes
# from the host that has one and is gitignored here. Anything that builds this package -- a laptop,
# a CI job, a container -- runs this first.
#
# Usage: bootstrap.sh [path-to-aeneas-lean-backend]
#        defaults to $AENEAS_BACKEND, then ~/.local/aeneas/backends/lean
set -uo pipefail
cd "$(dirname "$0")" || exit 2

backend=${1:-${AENEAS_BACKEND:-$HOME/.local/aeneas/backends/lean}}
[ -f "$backend/lakefile.toml" ] || [ -f "$backend/lakefile.lean" ] || {
  echo "FAIL: no Lean backend at '$backend'"
  echo "      pass one: bootstrap.sh <path>   or set AENEAS_BACKEND"
  exit 2
}

rm -rf aeneas-backend
ln -s "$backend" aeneas-backend
echo "aeneas-backend -> $backend"

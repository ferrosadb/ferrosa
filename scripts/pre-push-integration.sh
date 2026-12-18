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

# pre-push-integration.sh — run the cluster integration tests if explicitly enabled.
#
# Gated by FERROSA_PRE_PUSH_INTEGRATION=1 because spinning up the 3-node Docker
# cluster + running --ignored tests takes 5-10 minutes.  Without the env var this
# script is a no-op (exit 0).
set -euo pipefail

if [ "${FERROSA_PRE_PUSH_INTEGRATION:-}" != "1" ]; then
  echo "[skipped: set FERROSA_PRE_PUSH_INTEGRATION=1 to run cluster integration]"
  exit 0
fi
exec ./scripts/test-with-cluster.sh --ci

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

#
# Per-crate docs reminder (pre-commit).
#
# Check for a README update alongside staged crate source changes.
# Default: WARN (non-blocking) — it is a reminder, since some changes (test-only,
# trivial internal refactors) genuinely need no doc update.
# Strict:  set FERROSA_CRATE_DOCS_STRICT=1 to make it BLOCK the commit.
#
# Bash 3.2 compatible (macOS system bash). No associative arrays.
#
# Testable: set CRATE_DOCS_STAGED_OVERRIDE to a newline-separated file list to
# bypass `git diff` (used by the unit test below the marker).

set -euo pipefail

staged="${CRATE_DOCS_STAGED_OVERRIDE-$(git diff --cached --name-only --diff-filter=ACMR)}"
[ -n "$staged" ] || exit 0

# Crates with a staged Rust source change, deduplicated.
code_crates="$(printf '%s\n' "$staged" | sed -n 's#^\([^/][^/]*\)/src/.*\.rs$#\1#p' | sort -u)"
[ -n "$code_crates" ] || exit 0

missing=""
while IFS= read -r crate; do
  [ -n "$crate" ] || continue
  # Only consider real workspace crates (a Cargo.toml at the crate root).
  [ -f "$crate/Cargo.toml" ] || continue
  # Did any doc for this crate get staged in the same commit?
  if ! printf '%s\n' "$staged" | grep -qE "^${crate}/README\.md$"; then
    missing="${missing}${crate}
"
  fi
done <<EOF
$code_crates
EOF

[ -n "$missing" ] || exit 0

printf '\n\033[1;33m⚠  per-crate docs reminder\033[0m — staged code changes with no staged doc update:\n\n'
printf '%s' "$missing" | while IFS= read -r crate; do
  [ -n "$crate" ] || continue
  printf '   • \033[1m%s\033[0m — update %s/README.md\n' \
    "$crate" "$crate"
done
printf '\nKeep each README current with the public API, dependencies and known limitations.\n'
printf 'Test-only or trivial internal changes can ignore this reminder.\n'

if [ "${FERROSA_CRATE_DOCS_STRICT:-0}" = "1" ]; then
  printf '\n\033[1;31mFERROSA_CRATE_DOCS_STRICT=1 → blocking.\033[0m Update the docs or `git commit --no-verify`.\n'
  exit 1
fi
exit 0

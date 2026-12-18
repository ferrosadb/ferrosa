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

# no-raw-clustering-compare.sh — fail on a raw byte comparison of clustering
# keys outside the one clustering comparator (t_8f93be9a).
#
# Storage used to order rows by raw clustering bytes, so signed numbers,
# floats, pre-1970 timestamps, decimals and multi-column text keys read back
# in the wrong order. The fix is ONE comparator,
# ferrosa-common/src/clustering_order.rs (`ClusteringComparator`); every
# site that orders clustering keys calls it. This guard keeps it that way: a
# `.cmp`, `<`, `>`, `<=`, `>=`, `is_sorted_by`, `binary_search_by`, `min_by`
# or `max_by` over clustering bytes anywhere else fails CI.
#
# There is no opt-out tag: a waiver here hid the index posting order bug
# (t_81752c74). Keys that really are opaque bytes order through
# `ClusteringComparator::from_types(["blob"])`, which says so in the code.
#
# Usage:
#   scripts/ci-gates/no-raw-clustering-compare.sh          # this repo
#   scripts/ci-gates/no-raw-clustering-compare.sh <dir>    # another tree
# Exit: 0 clean, 1 violations found, 2 usage/infrastructure error.
set -euo pipefail

ROOT="${1:-$(git rev-parse --show-toplevel)}"
[ -d "$ROOT" ] || { echo "no-raw-clustering-compare: $ROOT is not a directory" >&2; exit 2; }

# Crates whose code orders rows. Tests are covered too: a test that sorts
# clustering bytes by hand asserts the wrong order.
PATHS=(ferrosa-storage/src ferrosa-sstable/src ferrosa-cluster/src ferrosa-graph/src ferrosa-cql/src)
EXCLUDE='ferrosa-common/src/clustering_order'

S='[[:space:]]'
CK='clustering(_key|_bytes|_prefix)?'
PATTERNS=(
  # a.clustering.cmp(..) / a.clustering_key.cmp(..) / (..clustering).cmp
  "${CK}(\\.as_slice\\(\\))?\\)?\\.(cmp|partial_cmp)\\("
  # x.cmp(&y.clustering)
  "\\.(cmp|partial_cmp)\\(&?[a-z_.0-9]*\\.${CK}\\b"
  # a.clustering < b / a.clustering.as_slice() >= c
  "\\.${CK}(\\.as_slice\\(\\)|\\[\\.\\.\\])?${S}*(<|>|<=|>=)${S}"
  # x < row.clustering / cursor <= position.clustering_key
  "${S}(<|>|<=|>=)${S}+[&*]*[a-z_][a-z_0-9.]*\\.${CK}(\\.as_slice\\(\\))?([^a-z_(.]|$)"
  # ordering combinators over clustering bytes
  "(is_sorted_by|binary_search_by|partition_point|min_by|max_by)\\(.*\\.${CK}\\b.*(<|>|cmp)"
)

# Each hit is reported once even when several patterns match it.
declare -A seen=()
found=0
for pat in "${PATTERNS[@]}"; do
  set +e
  hits=$(git -C "$ROOT" grep -nE "$pat" -- "${PATHS[@]}" 2>&1)
  rc=$?
  set -e
  if [ $rc -gt 1 ]; then
    echo "no-raw-clustering-compare: git grep failed: $hits" >&2
    exit 2
  fi
  [ -z "$hits" ] && continue
  while IFS= read -r line; do
    file="${line%%:*}"
    case "$file" in
      *"$EXCLUDE"*) continue ;;
    esac
    # Comments are not code.
    body="${line#*:*:}"
    body="${body#"${body%%[![:space:]]*}"}"
    case "$body" in
      //*|\**) continue ;;
    esac
    [ -n "${seen[$line]+x}" ] && continue
    seen[$line]=1
    echo "$line"
    found=$((found + 1))
  done <<<"$hits"
done

if [ "$found" -gt 0 ]; then
  cat >&2 <<EOF
no-raw-clustering-compare: $found raw comparison(s) of clustering keys above.
Order clustering keys with ferrosa_common::ClusteringComparator (built from the
table's clustering column types), never by raw bytes: raw bytes put -1 after 1
(t_8f93be9a). Keys that are opaque bytes use
ClusteringComparator::from_types(["blob"]). There is no opt-out tag.
EOF
  exit 1
fi
echo "no-raw-clustering-compare: clean"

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

set -euo pipefail
cd "$(dirname "$0")"
psql_cmd=(psql -X -w -v ON_ERROR_STOP=1 -qtA -F '|')
"${psql_cmd[@]}" -f schema.sql
"${psql_cmd[@]}" -c "$(cat copy.sql)" < readings.csv
check_rows() {
  local rows
  rows=$("${psql_cmd[@]}" -f "$1")
  if [[ "$rows" != "$2" ]]; then
    printf '%s returned %s, expected %s\n' "$1" "$rows" "$2" >&2
    exit 1
  fi
}
check_rows query.sql $'east|2|14\nwest|1|9'
check_rows filter.sql $'1|east\n2|east'
check_rows top.sql $'east|14\neast|10'
check_rows band.sql $'1|normal\n2|high\n3|normal'
check_rows groups.sql 'east|2'
check_rows average.sql '2|14'
check_rows join.sql $'1|Boston\n2|Boston\n3|Reno'
check_rows upsert.sql '2|15'
check_rows rollback.sql $'20\n15'

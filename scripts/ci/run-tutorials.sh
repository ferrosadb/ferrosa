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

# Use an isolated, fresh server. The scaling runner exercises the two
# topology guides separately after this single-node fixture shuts down.
set -euo pipefail
cd "$(dirname "$0")/../../examples"
port=${FERROSA_CQL_PORT:-9042}
pgport=${FERROSA_PG_PORT:-15432}
flight=${FERROSA_FLIGHT_URI:-grpc://127.0.0.1:8815}

pass=0
fail=0
failed=()

shopt -s nullglob
tutorials=( */*.adoc )
(( ${#tutorials[@]} > 0 )) || exit 1
for guide in "${tutorials[@]}"; do
  dir=${guide%/*}
  name=$(basename "$dir")
  # Search is seven guides in one directory, driven by the nmbrs job
  # (`bench/nmbrs/elastic/tutorials.py`), which starts its own node and needs
  # no CQL fixture here.
  [ "$name" = "search" ] && continue
  [[ "$guide" == "$dir/$dir.adoc" ]] || { echo "::error::No runner for $guide"; exit 1; }
  [ "$name" = "theme" ] && continue
  [ "$name" = "cluster-setup" ] && continue
  [ "$name" = "cluster-scaling" ] && continue
  echo ""
  echo "=== $name ==="

  [[ -s "$dir/schema.cql" || ( ("$name" = postgres || "$name" = sql-cql-search) && -s "$dir/smoke-test.sh" ) ]] || { echo "::error::No executable fixture for $guide"; exit 1; }
  ok=true
  for f in schema.cql data.cql queries.cql; do
    if [ -f "$dir/$f" ]; then
      echo "  Running $f..."
      if ! cqlsh 127.0.0.1 "$port" -f "$dir/$f"; then
        echo "  FAIL: $dir/$f"
        ok=false
        break
      fi
    fi
  done

  if [[ "$name" = postgres || "$name" = sql-cql-search ]]; then
    PGPASSWORD=$(openssl rand -hex 24)
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then echo "::add-mask::$PGPASSWORD"; fi
    export PGUSER="example_${name//-/_}" PGHOST=127.0.0.1 PGPORT="$pgport" PGDATABASE=ferrosa PGPASSWORD
    cqlsh 127.0.0.1 "$port" -e "CREATE ROLE $PGUSER WITH PASSWORD = '$PGPASSWORD' AND LOGIN = true; GRANT ALL PERMISSIONS ON KEYSPACE public TO $PGUSER" || ok=false
  fi
  if [ -f "$dir/cypher-queries.sh" ]; then
    FERROSA_GRAPH_HOST=127.0.0.1 bash "$dir/cypher-queries.sh" || ok=false
  fi
  if [ "$name" = arrow-flight ]; then
    password=$(openssl rand -hex 24)
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then echo "::add-mask::$password"; fi
    cqlsh 127.0.0.1 "$port" -e "CREATE ROLE flight_reader WITH PASSWORD = '$password' AND LOGIN = true; GRANT SELECT ON KEYSPACE flight_demo TO flight_reader" || ok=false
    python "$dir/flight_demo.py" --flight "$flight" --user flight_reader --password "$password" --expect-rows 3 || ok=false
  fi
  if [ -f "$dir/smoke-test.sh" ]; then
    echo "  Running smoke-test.sh..."
    if ! (cd "$dir" && bash "./smoke-test.sh"); then
      echo "  FAIL: $dir/smoke-test.sh"
      ok=false
    fi
  fi

  if $ok; then
    echo "  => $name: PASS"
    pass=$((pass + 1))
  else
    echo "  => $name: FAIL"
    fail=$((fail + 1))
    failed+=("$name")
  fi
done

echo ""
echo "=============================="
echo "Example tests: $pass passed, $fail failed"
if [ ${#failed[@]} -gt 0 ]; then
  echo "Failed: ${failed[*]}"
fi
echo "=============================="
[ "$fail" -eq 0 ]
